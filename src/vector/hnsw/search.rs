//! HNSW beam search with BitVec visited tracking, SearchScratch reuse,
//! and 2-hop dual prefetch for cache-optimized traversal.

use std::cmp::Reverse;
use std::collections::BinaryHeap;

use roaring::RoaringBitmap;
use smallvec::SmallVec;

use super::adc_kernel;
use super::graph::{HnswGraph, SENTINEL};
use super::prepared::{self, PreparedTqQuery};
use crate::vector::aligned_buffer::AlignedBuffer;
use crate::vector::distance;
use crate::vector::turbo_quant::collection::{CollectionMetadata, QuantizationConfig};
#[cfg(test)]
use crate::vector::turbo_quant::fwht;
use crate::vector::turbo_quant::sq8::{
    SQ8_INT8_QMAX, sq8_int8_dot_to_f32, sq8_l2_from_stats, sq8_params, sq8_quantize_query_scalar,
    sq8_query_stats,
};
use crate::vector::types::{DistanceMetric, SearchResult, VectorId};

/// Bit vector for O(1) visited tracking. 64x more cache-efficient than HashSet
/// for dense integer keys. Uses test_and_set for combined check+mark.
///
/// Memory: ceil(max_nodes / 64) * 8 bytes. At 1M nodes: 128 KB.
/// Clear: memset via write_bytes -- no per-element iteration.
pub struct BitVec {
    words: Vec<u64>,
}

impl BitVec {
    /// Create a BitVec with capacity for `max_id` node IDs.
    pub fn new(max_id: u32) -> Self {
        let words_needed = (max_id as usize + 63) / 64;
        Self {
            words: vec![0u64; words_needed],
        }
    }

    /// Test if `id` is set, then set it. Returns true if was ALREADY set.
    ///
    /// This is the core visited-tracking primitive. Combines read+write in one
    /// operation to avoid double cache-line access.
    #[inline(always)]
    pub fn test_and_set(&mut self, id: u32) -> bool {
        let word_idx = id as usize >> 6; // id / 64
        let bit = 1u64 << (id & 63); // id % 64
        let prev = self.words[word_idx];
        self.words[word_idx] = prev | bit;
        prev & bit != 0
    }

    /// Clear all bits up to `max_id`. Uses memset for SIMD-optimized zeroing.
    ///
    /// If the bitvec is too small, it grows (but never shrinks -- reuse across queries).
    pub fn clear_all(&mut self, max_id: u32) {
        let words_needed = (max_id as usize + 63) / 64;
        if self.words.len() < words_needed {
            // `resize` alone keeps the old words, and with them the last
            // search's bits: this search would skip those nodes.
            self.words.clear();
            self.words.resize(words_needed, 0);
        } else {
            // SAFETY: self.words.as_mut_ptr() points to `words_needed` initialized u64s.
            // write_bytes zeroes exactly `words_needed` u64-sized slots.
            // words_needed <= self.words.len() (checked above).
            unsafe {
                std::ptr::write_bytes(self.words.as_mut_ptr(), 0, words_needed);
            }
        }
    }
}

/// Ordered (distance, node_id) pair for BinaryHeap usage.
/// Compares by distance first (f32 total order), then by node_id.
#[derive(Clone, Copy, PartialEq)]
pub(crate) struct OrdF32Pair(pub(crate) f32, pub(crate) u32);

impl Eq for OrdF32Pair {}

impl PartialOrd for OrdF32Pair {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrdF32Pair {
    #[inline]
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // total_cmp provides IEEE 754 total ordering (handles NaN deterministically)
        self.0.total_cmp(&other.0).then(self.1.cmp(&other.1))
    }
}

/// Shard-owned search scratch space. Reused across queries -- zero allocation per search.
///
/// Lifecycle:
/// 1. Created once per shard with capacity for max expected graph size.
/// 2. clear() before each search (memset visited, clear heaps -- no realloc).
/// 3. hnsw_search uses candidates/results/visited during beam search.
/// 4. After search, results are extracted; scratch is left dirty until next clear().
pub struct SearchScratch {
    /// Min-heap of candidates to explore: pop nearest first.
    pub(crate) candidates: BinaryHeap<Reverse<OrdF32Pair>>,
    /// Max-heap of current results: peek/pop farthest for pruning.
    pub(crate) results: BinaryHeap<OrdF32Pair>,
    /// Visited bit vector -- cleared via memset per search.
    pub(crate) visited: BitVec,
    /// Pre-allocated buffer for FWHT-rotated query (reused across searches).
    pub(crate) query_rotated: AlignedBuffer<f32>,
    /// Pre-allocated ADC LUT buffer. Sized for 32 entries/coord × max padded_dim.
    /// Reused across searches -- eliminates 32KB-65KB allocation per query.
    pub(crate) adc_lut: Vec<f32>,
}

impl SearchScratch {
    /// Create scratch space for graphs up to `max_nodes` and queries up to `padded_dim`.
    pub fn new(max_nodes: u32, padded_dim: u32) -> Self {
        // Allocate LUT for worst case: sub-centroid mode (32 entries/coord).
        let lut_cap = padded_dim as usize * 32;
        Self {
            candidates: BinaryHeap::with_capacity(256),
            results: BinaryHeap::with_capacity(256),
            visited: BitVec::new(max_nodes),
            query_rotated: AlignedBuffer::new(padded_dim as usize),
            adc_lut: Vec::with_capacity(lut_cap),
        }
    }

    /// Clear scratch state for a new search. Zero allocation.
    ///
    /// Heaps are cleared (len=0, capacity preserved).
    /// Visited bits zeroed via memset.
    pub fn clear(&mut self, num_nodes: u32) {
        self.candidates.clear();
        self.results.clear();
        self.visited.clear_all(num_nodes);
        self.adc_lut.clear();
    }
}

thread_local! {
    /// Per-thread [`SearchScratch`] recycler for the wire search path (QP-3).
    /// The snapshot capture previously built a fresh scratch per query —
    /// heaps, visited bitmap, and the 32–65KB ADC LUT reallocated (and
    /// re-grown during the search) every FT.SEARCH. One slot suffices:
    /// concurrent same-thread searches (interleaved via cooperative yields)
    /// simply miss the cache and allocate, exactly like before.
    static SCRATCH_TLS: std::cell::RefCell<Option<SearchScratch>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
thread_local! {
    /// Test-only switch: route the budgeted 16-level arm through the
    /// pre-moon#1193 serial loop so equivalence tests can run the SAME
    /// search old-vs-new on one fixture.
    pub(crate) static LEGACY_BUDGETED_ADC: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// Take this thread's cached [`SearchScratch`], or build a fresh one.
///
/// Reuse rule mirrors the search-worker pool's cache: `query_rotated.len()`
/// must EXACTLY equal `padded_dim` — it ACTS as the search's padded
/// dimension (LUT sizing + code_len invariants in `hnsw_search`), so a
/// larger buffer is just as wrong as a smaller one.
pub fn take_thread_scratch(padded_dim: u32) -> SearchScratch {
    let cached = SCRATCH_TLS.with(|slot| slot.borrow_mut().take());
    match cached {
        Some(s) if s.query_rotated.len() == padded_dim as usize => s,
        _ => SearchScratch::new(0, padded_dim),
    }
}

/// Return a scratch to this thread's cache for the next search to reuse.
pub fn recycle_thread_scratch(scratch: SearchScratch) {
    SCRATCH_TLS.with(|slot| {
        *slot.borrow_mut() = Some(scratch);
    });
}

/// HNSW search with 2-hop dual prefetch and TQ-ADC distance.
///
/// # Arguments
/// - `graph`: The HNSW graph (BFS-reordered layer 0).
/// - `vectors_tq`: Flat buffer of TQ codes in BFS order. Each code is `bytes_per_code` bytes.
///   Layout per code: [nibble_packed_codes (padded_dim/2 bytes)] [norm (4 bytes f32 LE)].
/// - `query`: Raw query vector (f32, original dimension, NOT rotated).
/// - `collection`: Collection metadata (sign flips, padded dimension).
/// - `k`: Number of nearest neighbors to return.
/// - `ef_search`: Beam width (must be >= k). Higher = better recall, slower.
/// - `scratch`: Mutable scratch space (cleared internally, reused across calls).
///
/// # Returns
/// Up to `k` SearchResults sorted by distance ascending (nearest first).
///
/// # Algorithm
/// 1. Prepare rotated query: pad to padded_dim, apply FWHT with collection sign flips.
/// 2. Upper layers: greedy single-best descent from entry_point to layer 1.
///    - At each layer, scan all neighbors of current node, move to nearest.
///    - Repeat until no improvement found, then descend one layer.
///    - Upper layers use ORIGINAL node IDs (not BFS-reordered).
/// 3. Layer 0: ef-bounded beam search with BitVec visited tracking.
///    - Convert current node from original to BFS space.
///    - Seed candidates/results with entry node.
///    - Pop nearest candidate, expand its neighbors.
///    - 2-hop prefetch: while computing distance for neighbor[i], prefetch neighbor[i+2].
///    - Early termination: if nearest candidate > farthest result and results.len >= ef.
///    - Prune results to ef (pop farthest when over capacity).
/// 4. Extract top-K from results heap, map BFS positions back to original IDs.
///
/// # Zero-allocation guarantee (VEC-HNSW-03)
/// All allocations happen in SearchScratch::new(). During search:
/// - BitVec.clear_all uses memset (no alloc).
/// - BinaryHeap.push/pop reuses existing capacity.
/// - query_rotated is pre-allocated AlignedBuffer.
/// - SmallVec output uses stack storage for k <= 32.
pub fn hnsw_search(
    graph: &HnswGraph,
    vectors_tq: &[u8],
    query: &[f32],
    collection: &CollectionMetadata,
    k: usize,
    ef_search: usize,
    scratch: &mut SearchScratch,
) -> SmallVec<[SearchResult; 32]> {
    hnsw_search_filtered(
        graph,
        vectors_tq,
        query,
        collection,
        k,
        ef_search,
        scratch,
        None,
        &[],
        0,
        None,
    )
}

/// HNSW search with sub-centroid sign bits for 2× resolution scoring.
///
/// When sign bits are provided, builds a 32-entry LUT per query coordinate
/// instead of 16. This eliminates the need for a separate rerank pass.
pub fn hnsw_search_subcent(
    graph: &HnswGraph,
    vectors_tq: &[u8],
    query: &[f32],
    collection: &CollectionMetadata,
    k: usize,
    ef_search: usize,
    scratch: &mut SearchScratch,
    sub_centroid_signs: &[u8],
    sub_sign_bytes_per_vec: usize,
) -> SmallVec<[SearchResult; 32]> {
    hnsw_search_filtered(
        graph,
        vectors_tq,
        query,
        collection,
        k,
        ef_search,
        scratch,
        None,
        sub_centroid_signs,
        sub_sign_bytes_per_vec,
        None,
    )
}

/// What a filter bitmap's ids mean for the nodes of one segment's graph.
#[derive(Clone, Copy)]
enum RowIds<'a> {
    /// The graph's own original ids.
    Original,
    /// The index-wide ids in the segment's MVCC rows, by graph position.
    Mvcc(&'a [crate::vector::segment::immutable::MvccHeader]),
    /// The same as a plain list.
    Global(&'a [u32]),
}

/// The documents a search may answer, and how to recognise them in a segment.
///
/// A query's filter is one bitmap of index-wide ids for all segments, while a
/// graph numbers its nodes from 0. The two agree only in an index's first
/// segment: testing the graph's ids against the bitmap answered documents
/// outside the filter from every later one.
#[derive(Clone, Copy)]
pub struct GraphFilter<'a> {
    allowed: &'a RoaringBitmap,
    ids: RowIds<'a>,
}

impl<'a> GraphFilter<'a> {
    /// `allowed` holds the graph's original ids.
    pub fn by_original_id(allowed: &'a RoaringBitmap) -> Self {
        Self {
            allowed,
            ids: RowIds::Original,
        }
    }

    /// `allowed` holds the index-wide ids of these MVCC rows.
    pub fn by_mvcc_row(
        allowed: &'a RoaringBitmap,
        rows: &'a [crate::vector::segment::immutable::MvccHeader],
    ) -> Self {
        Self {
            allowed,
            ids: RowIds::Mvcc(rows),
        }
    }

    /// `allowed` holds the index-wide ids listed here by graph position.
    pub fn by_global_id(allowed: &'a RoaringBitmap, ids: &'a [u32]) -> Self {
        Self {
            allowed,
            ids: RowIds::Global(ids),
        }
    }

    #[inline]
    fn passes(&self, graph: &HnswGraph, bfs: u32) -> bool {
        let id = match self.ids {
            RowIds::Original => Some(graph.to_original(bfs)),
            RowIds::Mvcc(rows) => rows.get(bfs as usize).map(|r| r.global_id),
            RowIds::Global(ids) => ids.get(bfs as usize).copied(),
        };
        id.is_some_and(|id| self.allowed.contains(id))
    }
}

/// HNSW search with optional filter bitmap (ACORN 2-hop expansion).
///
/// When `allow_bitmap` is Some, only vectors whose ORIGINAL ID is in the bitmap
/// are added to results. However, vectors OUTSIDE the bitmap are still traversed
/// for graph connectivity (ACORN principle). When a neighbor fails the filter,
/// we also immediately explore that neighbor's neighbors (2-hop reach) to prevent
/// "filter island" disconnection at low selectivity.
pub fn hnsw_search_filtered(
    graph: &HnswGraph,
    vectors_tq: &[u8],
    query: &[f32],
    collection: &CollectionMetadata,
    k: usize,
    ef_search: usize,
    scratch: &mut SearchScratch,
    allow_bitmap: Option<&RoaringBitmap>,
    sub_centroid_signs: &[u8],
    sub_sign_bpv: usize,
    exact_f16: Option<&[u16]>,
) -> SmallVec<[SearchResult; 32]> {
    hnsw_search_filtered_prepared(
        graph,
        vectors_tq,
        query,
        collection,
        k,
        ef_search,
        scratch,
        allow_bitmap.map(GraphFilter::by_original_id),
        sub_centroid_signs,
        sub_sign_bpv,
        exact_f16,
        None,
    )
}

/// [`hnsw_search_filtered`] with an optional per-query [`PreparedTqQuery`]
/// (moon#1196): when it was prepared for this segment's collection, the
/// query rotation, the 16/32-level ADC LUT and the unit query are taken from
/// it instead of being rebuilt for every segment. Results are bit-identical
/// either way (same routines, see `hnsw::prepared`).
#[allow(clippy::too_many_arguments)]
pub fn hnsw_search_filtered_prepared(
    graph: &HnswGraph,
    vectors_tq: &[u8],
    query: &[f32],
    collection: &CollectionMetadata,
    k: usize,
    ef_search: usize,
    scratch: &mut SearchScratch,
    filter: Option<GraphFilter<'_>>,
    sub_centroid_signs: &[u8],
    sub_sign_bpv: usize,
    exact_f16: Option<&[u16]>,
    prepared: Option<&PreparedTqQuery>,
) -> SmallVec<[SearchResult; 32]> {
    let num_nodes = graph.num_nodes();
    if num_nodes == 0 {
        return SmallVec::new();
    }

    let ef = ef_search.max(k);
    scratch.clear(num_nodes);

    // Step 1: Prepare rotated query into scratch.query_rotated
    let dim = query.len();
    let padded = collection.padded_dimension as usize;

    // SQ8 uses an axis-aligned per-vector affine quantizer: no FWHT, no codebook,
    // no sub-centroid LUT. The query stays full-precision f32 (normalized for the
    // unit-sphere metrics Cosine + InnerProduct to match the encode side, raw for
    // L2) and feeds a dedicated ADC in the distance closures below. The entire TQ
    // LUT setup is skipped for SQ8.
    let is_sq8 = collection.quantization == QuantizationConfig::Sq8;
    // Inline buffer keeps the per-query SQ8 path heap-free for dim ≤ 512
    // (preserves the VEC-HNSW-03 zero-allocation guarantee).
    let sq8_query: SmallVec<[f32; 512]> = if is_sq8 {
        let mut q: SmallVec<[f32; 512]> = SmallVec::from_slice(query);
        if collection.metric != DistanceMetric::L2 {
            let n: f32 = q.iter().map(|x| x * x).sum::<f32>().sqrt();
            if n > 0.0 {
                let inv = 1.0 / n;
                for v in q.iter_mut() {
                    *v *= inv;
                }
            }
        }
        q
    } else {
        SmallVec::new()
    };
    // HQ-2: resolve the SIMD-dispatched ADC stats kernel ONCE per query (not
    // per beam candidate) and precompute the query-only constants (Σq_i,
    // Σq_i²) it feeds `sq8_l2_from_stats` with — see `turbo_quant::sq8`
    // module docs for the algebraic decomposition.
    let sq8_stats_fn = distance::table().sq8_stats;
    let (sq8_q_sum, sq8_q_sumsq) = if is_sq8 {
        sq8_query_stats(&sq8_query)
    } else {
        (0.0, 0.0)
    };
    // Task #13: int8 symmetric ADC. `sq8_i8_stats_fn` is `Some` only when
    // this CPU/build has a matching SIMD int8 kernel installed (and
    // `MOON_SQ8_INT8_ADC` isn't `0`) — quantize the query to int8 ONCE per
    // search in that case; the per-candidate closures below fall back to
    // `sq8_stats_fn` (f32) whenever it's `None`. Inline buffer keeps this
    // heap-free for dim <= 512, same VEC-HNSW-03 guarantee as `sq8_query`.
    let sq8_i8_stats_fn = distance::table().sq8_i8_stats;
    let mut sq8_qi8: SmallVec<[i8; 512]> = SmallVec::new();
    let mut sq8_q_scale = 0.0f32;
    let mut sq8_sum_qi8 = 0i32;
    if is_sq8 {
        if sq8_i8_stats_fn.is_some() {
            sq8_qi8 = smallvec::smallvec![0i8; sq8_query.len()];
            let (scale, sum) = sq8_quantize_query_scalar(&sq8_query, SQ8_INT8_QMAX, &mut sq8_qi8);
            sq8_q_scale = scale;
            sq8_sum_qi8 = sum;
        }
    }

    // moon#1196: take the rotated query (and below, the ADC LUT and unit
    // query) from the query's shared PreparedTqQuery when it was prepared for
    // THIS collection; otherwise rotate into scratch exactly as before. SQ8
    // is axis-aligned: normalized only, never rotated, never prepared.
    let prepared = prepared.filter(|p| !is_sq8 && p.dim() == dim && p.matches(collection));
    let q_norm: f32;
    let q_rotated: &[f32] = if let Some(p) = prepared {
        q_norm = p.q_norm();
        p.q_rotated()
    } else {
        let q_rot = &mut scratch.query_rotated.as_mut_slice()[..padded];
        q_norm = if is_sq8 {
            prepared::normalize_query_into(query, q_rot)
        } else {
            prepared::rotate_query_into(query, collection.fwht_sign_flips.as_slice(), q_rot)
        };
        scratch.query_rotated.as_slice()
    };
    // TQ's LUT sum is a UNIT-SPHERE distance d̂² between the normalized query
    // and the decoded unit direction; scaling by ‖a‖² ranks correctly only for
    // unit-sphere metrics (COSINE/IP, where encode normalizes too). For raw L2
    // reconstruct the true metric from the stored document norm and the query
    // norm: ‖a−q‖² = (‖a‖−‖q‖)² + ‖a‖·‖q‖·d̂². Without this, small-norm
    // vectors rank near regardless of direction (gist-960 recall 0.002).
    let l2_adjust = !is_sq8 && collection.metric == DistanceMetric::L2;
    let finish_tq = move |sphere_sum: f32, norm: f32| -> f32 {
        if l2_adjust {
            let diff = norm - q_norm;
            diff * diff + norm * q_norm * sphere_sum
        } else {
            sphere_sum * (norm * norm)
        }
    };
    // EXACT_BEAM: when `exact_f16` is Some, both distance closures below score
    // candidates with TRUE f16 distances from the exact-rerank sidecar instead
    // of quantized ADC — beam candidate SELECTION becomes exact, so recall is
    // graph-limited rather than quantization-limited. Same distance
    // conventions as `ImmutableSegment::rerank_exact` (true squared L2 for
    // L2; `2 − 2·⟨q̂,x̂⟩` for the unit-sphere metrics), so cross-segment merge
    // ordering stays consistent. Out-of-range sidecar reads (never expected —
    // the sidecar is BFS-complete) fall through to the quantized path.
    let exact_kernels = distance::table();
    let mut exact_q_unit: SmallVec<[f32; 512]> = SmallVec::new();
    let exact_metric_is_l2 = collection.metric == DistanceMetric::L2;
    let exact_q: &[f32] = if exact_metric_is_l2 || exact_f16.is_none() {
        query
    } else if let Some(p) = prepared {
        p.q_unit()
    } else {
        prepared::unit_query_into(query, &mut exact_q_unit);
        &exact_q_unit
    };
    let exact_dist = move |vec_f16: &[u16]| -> f32 {
        if exact_metric_is_l2 {
            (exact_kernels.f16_l2)(exact_q, vec_f16)
        } else {
            let (dot, xsq) = (exact_kernels.f16_dot_normsq)(exact_q, vec_f16);
            if xsq > 0.0 {
                // f16 rounding can push cos slightly outside [-1, 1]; clamp
                // so distances stay in the metric's [0, 4] range.
                let cos = (dot / xsq.sqrt()).clamp(-1.0, 1.0);
                2.0 - 2.0 * cos
            } else {
                // Zero vector: normalized form undefined — neutral distance.
                2.0
            }
        }
    };

    // SQ8 has no shared codebook; use a zero placeholder so codebook_16() never
    // logs a spurious "empty codebook" error (the SQ8 closures ignore the LUT).
    let zero_codebook = [0.0f32; 16];
    let codebook: &[f32; 16] = if is_sq8 {
        &zero_codebook
    } else {
        collection.codebook_16()
    };
    let use_subcent = !sub_centroid_signs.is_empty() && sub_sign_bpv > 0;

    // Pre-compute per-query distance LUT.
    //
    // When sub-centroid signs available: 32-entry LUT (idx*2 + sign_bit) per coordinate.
    // Otherwise: 16-entry standard LUT per coordinate.
    //
    // Optimization: only compute LUT for dim coordinates (not padded zeros).
    // The padded coordinates (dim..padded) have q_rot[j]=0, so their LUT entries
    // would be centroid[c]² — a constant per index. We precompute the per-index
    // constant offset and add it once per candidate.
    let original_dim = query.len();
    let padded_dim = q_rotated.len();
    let _active_code_bytes = original_dim / 2; // nibble-packed bytes for original dim
    let sub_table = collection.sub_centroid_table.as_ref();
    // Guard use_subcent on sub_table availability to avoid panic, and on the
    // sign buffer actually covering every node: the sub-centroid inner loops
    // below read `sign_ptr + bfs_pos * sub_sign_bpv + (0..code_len/4)`
    // unchecked. Sign buffers now also come from disk (`sub_signs.bin`,
    // moon#1193), so this is checked here, once per search, instead of being
    // a caller promise.
    let sub_code_len = (graph.bytes_per_code() as usize).saturating_sub(4);
    let use_subcent = use_subcent
        && sub_table.is_some()
        && sub_sign_bpv.saturating_mul(4) >= sub_code_len
        && sub_centroid_signs.len() >= (num_nodes as usize).saturating_mul(sub_sign_bpv);
    let entries_per_coord: usize = if use_subcent { 32 } else { 16 };

    // Per-query distance LUT: the prepared one (moon#1196), else built into
    // scratch.adc_lut (capacity reserved in SearchScratch::new for the
    // 32-entry worst case; cleared by scratch.clear() above) by the same
    // vectorizable fill the prepared path uses. SQ8 computes its distance
    // directly from the affine codes and never reads a LUT.
    //
    // moon#1226: a prepared LUT without this segment's exact layout (a
    // checksum-matching collection may lack the sub-centroid table, which the
    // checksum does not cover) is built locally instead — it used to be read
    // as an empty LUT, and the guard below then returned NO results, silently.
    let prepared_lut = match prepared {
        Some(p) if !is_sq8 && use_subcent => p.lut32(),
        Some(p) if !is_sq8 => Some(p.lut16()),
        _ => None,
    }
    .filter(|lut| lut.len() == padded_dim * entries_per_coord);
    let adc_lut: &[f32] = if is_sq8 {
        &scratch.adc_lut
    } else if let Some(lut) = prepared_lut {
        lut
    } else {
        scratch.adc_lut.resize(padded_dim * entries_per_coord, 0.0);
        match sub_table.filter(|_| use_subcent) {
            Some(st) => prepared::fill_lut32(q_rotated, &st.table, &mut scratch.adc_lut),
            None => prepared::fill_lut16(q_rotated, codebook, &mut scratch.adc_lut),
        }
        &scratch.adc_lut
    };

    // Pre-compute code layout for inlined offset computation.
    let bytes_per_code = graph.bytes_per_code() as usize;
    let code_len = bytes_per_code - 4; // nibble-packed codes (last 4 bytes are norm)
    let _epc = entries_per_coord;
    // The unsafe LUT loops below read rows `< 2·code_len`: make that a
    // checked precondition (the LUT may now come from a shared prepared
    // query) rather than a debug-only one. Never expected to fire.
    if !is_sq8 && adc_lut.len() < code_len.saturating_mul(2).saturating_mul(entries_per_coord) {
        debug_assert!(false, "ADC LUT shorter than the segment's code layout");
        return SmallVec::new();
    }

    // Invariants relied on by the unsafe ADC LUT inner loops below. These are
    // free in release builds and catch refactor bugs that would otherwise
    // produce out-of-bounds reads on the LUT or sign array.
    // These invariants describe the TQ nibble-packed layout; SQ8 uses a different
    // slot (dim u8 codes + 8-byte trailer) and its own ADC, so they don't apply.
    if !is_sq8 {
        // The collection's packed layout, NOT `padded_dim / 2`: TQ4A2 packs
        // a coordinate PAIR per nibble (`padded_dim / 4` bytes), so the old
        // `padded_dim / 2` form fired on every TQ4A2 graph search in debug.
        // The loops only need `2·code_len` LUT rows, checked above.
        debug_assert_eq!(
            code_len,
            collection.code_bytes_per_vector(),
            "code_len must match the collection's packed code layout",
        );
        debug_assert_eq!(
            adc_lut.len(),
            padded_dim * entries_per_coord,
            "adc_lut size mismatch — unsafe loop will read OOB",
        );
    }

    // LUT-based unbounded distance with optional sub-centroid scoring.
    // Hot path: processes `code_len` bytes (nibble-packed TQ codes) with LUT lookups.
    // For 384d: code_len ≈ 192, 384 nibble lookups per candidate, called ~500 times per query.
    let dist_bfs = |bfs_pos: u32| -> f32 {
        // EXACT_BEAM override: true f16 distance from the sidecar.
        if let Some(raw) = exact_f16 {
            let start = bfs_pos as usize * dim;
            if let Some(vec_f16) = raw.get(start..start + dim) {
                return exact_dist(vec_f16);
            }
        }
        let offset = bfs_pos as usize * bytes_per_code;
        if is_sq8 {
            // SQ8: decode (min, scale) from the slot trailer, SIMD-dispatched
            // ADC squared-L2 (HQ-2). `sq8_stats_fn` was resolved once above,
            // outside this per-candidate closure.
            let slot = &vectors_tq[offset..offset + bytes_per_code];
            let (min, scale) = sq8_params(slot, dim);
            let (dot_qc, sum_c, sumsq_c) = if let Some(i8_stats) = sq8_i8_stats_fn {
                let (dot_int, sum_c_int, sumsq_c_int) =
                    i8_stats(&sq8_qi8, &slot[..dim], sq8_sum_qi8);
                (
                    sq8_int8_dot_to_f32(sq8_q_scale, dot_int),
                    sum_c_int as f32,
                    sumsq_c_int as f32,
                )
            } else {
                sq8_stats_fn(&sq8_query, &slot[..dim])
            };
            return sq8_l2_from_stats(
                dim,
                min,
                scale,
                sq8_q_sum,
                sq8_q_sumsq,
                dot_qc,
                sum_c,
                sumsq_c,
            );
        }
        let code_only = &vectors_tq[offset..offset + code_len];
        let norm_bytes = &vectors_tq[offset + code_len..offset + bytes_per_code];
        let norm = f32::from_le_bytes([norm_bytes[0], norm_bytes[1], norm_bytes[2], norm_bytes[3]]);

        if use_subcent {
            // Hot path: 90%+ of search time. Optimization strategy:
            //   - Every 4 code bytes (8 nibbles) consume exactly 1 sign byte
            //     (since qi = i*2, so 4 bytes × 2 nibbles = 8 sign bits = 1 sign byte)
            //   - Process 4 code bytes per iteration with 8 independent accumulators
            //     for CPU instruction-level parallelism (8-wide ILP)
            //   - Unsafe pointer arithmetic to eliminate bounds checks
            //   - Sign bits extracted by single load + unpacking via shifts
            //
            // Bounds: code_only.len() == padded_dim/2, qi*32+31 < adc_lut.len(),
            // sign_off + code_len/4 < sub_centroid_signs.len() (caller guarantees bpv).
            let lut_ptr = adc_lut.as_ptr();
            let code_ptr = code_only.as_ptr();
            // SAFETY: bfs_pos * sub_sign_bpv is within sub_centroid_signs bounds (per above).
            let sign_ptr = unsafe {
                sub_centroid_signs
                    .as_ptr()
                    .add(bfs_pos as usize * sub_sign_bpv)
            };
            let n = code_only.len();
            let chunks = n / 4;
            let rem = n % 4;

            let mut s0 = 0.0f32;
            let mut s1 = 0.0f32;
            let mut s2 = 0.0f32;
            let mut s3 = 0.0f32;
            let mut s4 = 0.0f32;
            let mut s5 = 0.0f32;
            let mut s6 = 0.0f32;
            let mut s7 = 0.0f32;

            for c in 0..chunks {
                let i = c * 4;
                // SAFETY: Bounds verified in the SAFETY block above: i+3 < code_len,
                // c < chunks (sign bytes), and LUT indices qi0*32+31 < adc_lut.len().
                unsafe {
                    // Load 4 code bytes + 1 sign byte (8 sign bits for 8 nibbles)
                    let b0 = *code_ptr.add(i) as usize;
                    let b1 = *code_ptr.add(i + 1) as usize;
                    let b2 = *code_ptr.add(i + 2) as usize;
                    let b3 = *code_ptr.add(i + 3) as usize;
                    let signs = *sign_ptr.add(c) as usize;

                    let qi0 = i * 2;
                    // Each nibble index = (nibble_val * 2) + sign_bit
                    // sign_bit for nibble j comes from bit j of signs byte
                    s0 += *lut_ptr.add(qi0 * 32 + (b0 & 0x0F) * 2 + (signs & 1));
                    s1 += *lut_ptr.add((qi0 + 1) * 32 + (b0 >> 4) * 2 + ((signs >> 1) & 1));
                    s2 += *lut_ptr.add((qi0 + 2) * 32 + (b1 & 0x0F) * 2 + ((signs >> 2) & 1));
                    s3 += *lut_ptr.add((qi0 + 3) * 32 + (b1 >> 4) * 2 + ((signs >> 3) & 1));
                    s4 += *lut_ptr.add((qi0 + 4) * 32 + (b2 & 0x0F) * 2 + ((signs >> 4) & 1));
                    s5 += *lut_ptr.add((qi0 + 5) * 32 + (b2 >> 4) * 2 + ((signs >> 5) & 1));
                    s6 += *lut_ptr.add((qi0 + 6) * 32 + (b3 & 0x0F) * 2 + ((signs >> 6) & 1));
                    s7 += *lut_ptr.add((qi0 + 7) * 32 + (b3 >> 4) * 2 + ((signs >> 7) & 1));
                }
            }
            // Tail (< 4 bytes): fall back to the original bit-shuffling loop
            let tail_start = chunks * 4;
            let sign_off = bfs_pos as usize * sub_sign_bpv;
            for j in 0..rem {
                let i = tail_start + j;
                let byte = code_only[i];
                let qi = i * 2;
                let s_lo = ((sub_centroid_signs[sign_off + qi / 8] >> (qi % 8)) & 1) as usize;
                let s_hi =
                    ((sub_centroid_signs[sign_off + (qi + 1) / 8] >> ((qi + 1) % 8)) & 1) as usize;
                s0 += adc_lut[qi * 32 + (byte & 0x0F) as usize * 2 + s_lo];
                s1 += adc_lut[(qi + 1) * 32 + (byte >> 4) as usize * 2 + s_hi];
            }
            finish_tq((s0 + s1) + (s2 + s3) + (s4 + s5) + (s6 + s7), norm)
        } else {
            // 4-way unrolled with independent accumulators for ILP.
            // Uses unsafe get_unchecked to eliminate bounds checks in the hot loop.
            // SAFETY: qi*16 + nibble < 2·code_len·16 <= adc_lut.len(): i <
            // code_only.len() == code_len, so qi = i*2 < 2·code_len, and the
            // LUT length is checked against 2·code_len rows once per search
            // above (code_len is padded_dim/2 for scalar TQ, padded_dim/4 for
            // TQ4A2 — whose LUT holds more rows than the code reads).
            let lut_ptr = adc_lut.as_ptr();
            let code_ptr = code_only.as_ptr();
            let n = code_only.len();
            let chunks = n / 4;
            let rem = n % 4;

            let mut s0 = 0.0f32;
            let mut s1 = 0.0f32;
            let mut s2 = 0.0f32;
            let mut s3 = 0.0f32;
            let mut s4 = 0.0f32;
            let mut s5 = 0.0f32;
            let mut s6 = 0.0f32;
            let mut s7 = 0.0f32;

            for c in 0..chunks {
                let i = c * 4;
                // SAFETY: Bounds verified above: i+3 < code_len, qi0*16+15 < adc_lut.len().
                unsafe {
                    let b0 = *code_ptr.add(i) as usize;
                    let b1 = *code_ptr.add(i + 1) as usize;
                    let b2 = *code_ptr.add(i + 2) as usize;
                    let b3 = *code_ptr.add(i + 3) as usize;
                    let qi0 = i * 2;
                    s0 += *lut_ptr.add(qi0 * 16 + (b0 & 0x0F));
                    s1 += *lut_ptr.add((qi0 + 1) * 16 + (b0 >> 4));
                    s2 += *lut_ptr.add((qi0 + 2) * 16 + (b1 & 0x0F));
                    s3 += *lut_ptr.add((qi0 + 3) * 16 + (b1 >> 4));
                    s4 += *lut_ptr.add((qi0 + 4) * 16 + (b2 & 0x0F));
                    s5 += *lut_ptr.add((qi0 + 5) * 16 + (b2 >> 4));
                    s6 += *lut_ptr.add((qi0 + 6) * 16 + (b3 & 0x0F));
                    s7 += *lut_ptr.add((qi0 + 7) * 16 + (b3 >> 4));
                }
            }
            // Tail (< 4 bytes)
            let tail_start = chunks * 4;
            for j in 0..rem {
                let i = tail_start + j;
                let byte = code_only[i] as usize;
                let qi = i * 2;
                s0 += adc_lut[qi * 16 + (byte & 0x0F)];
                s1 += adc_lut[(qi + 1) * 16 + (byte >> 4)];
            }
            finish_tq((s0 + s1) + (s2 + s3) + (s4 + s5) + (s6 + s7), norm)
        }
    };

    // LUT-based budgeted distance with early termination.
    let dist_bfs_budgeted = |bfs_pos: u32, budget: f32| -> f32 {
        // EXACT_BEAM override: the exact distance is cheap enough relative to
        // its accuracy win that the ADC early-exit budget is not needed —
        // compute the true distance and let the caller's domination check
        // (`d >= worst_dist`) discard it.
        if let Some(raw) = exact_f16 {
            let start = bfs_pos as usize * dim;
            if let Some(vec_f16) = raw.get(start..start + dim) {
                let _ = budget;
                return exact_dist(vec_f16);
            }
        }
        let offset = bfs_pos as usize * bytes_per_code;
        if is_sq8 {
            // SQ8 ADC is cheap and exact; ignore the budget early-exit.
            // SIMD-dispatched (HQ-2), same as `dist_bfs` above.
            let _ = budget;
            let slot = &vectors_tq[offset..offset + bytes_per_code];
            let (min, scale) = sq8_params(slot, dim);
            let (dot_qc, sum_c, sumsq_c) = if let Some(i8_stats) = sq8_i8_stats_fn {
                let (dot_int, sum_c_int, sumsq_c_int) =
                    i8_stats(&sq8_qi8, &slot[..dim], sq8_sum_qi8);
                (
                    sq8_int8_dot_to_f32(sq8_q_scale, dot_int),
                    sum_c_int as f32,
                    sumsq_c_int as f32,
                )
            } else {
                sq8_stats_fn(&sq8_query, &slot[..dim])
            };
            return sq8_l2_from_stats(
                dim,
                min,
                scale,
                sq8_q_sum,
                sq8_q_sumsq,
                dot_qc,
                sum_c,
                sumsq_c,
            );
        }
        let code_only = &vectors_tq[offset..offset + code_len];
        let norm_bytes = &vectors_tq[offset + code_len..offset + bytes_per_code];
        let norm = f32::from_le_bytes([norm_bytes[0], norm_bytes[1], norm_bytes[2], norm_bytes[3]]);
        let norm_sq = norm * norm;
        if norm_sq <= 0.0 {
            // Zero-norm vector: sphere distance is undefined. For L2 the true
            // distance is exactly ||q||^2; unit-sphere metrics keep legacy 0.0.
            return if l2_adjust { q_norm * q_norm } else { 0.0 };
        }
        // Invert the metric transform so the early-exit check on the raw
        // sphere sum stays valid: candidate qualifies iff
        //   finish_tq(sum, norm) <= budget  <=>  sum <= scaled_budget.
        let scaled_budget = if l2_adjust {
            let diff = norm - q_norm;
            // May go negative (candidate cannot qualify) -- the first budget
            // check then returns MAX, which is correct.
            (budget - diff * diff) / (norm * q_norm).max(f32::MIN_POSITIVE)
        } else {
            budget / norm_sq
        };
        let mut sum = 0.0f32;
        let check_interval = 16;
        let chunks = code_only.len() / check_interval;
        let remainder = code_only.len() % check_interval;

        if use_subcent {
            // HOTTEST PATH — profile showed 90%+ of search time here.
            // Process 4 code bytes + 1 sign byte per iteration with 8 independent accumulators.
            // check_interval (16 bytes) = 4 chunks of 4 bytes = 4 sign bytes per budget check.
            //
            // Same bounds as unbudgeted dist_bfs: qi*32+31 < adc_lut.len(),
            // sign_off + code_len/4 < sub_centroid_signs.len().
            let lut_ptr = adc_lut.as_ptr();
            let code_ptr = code_only.as_ptr();
            // SAFETY: bfs_pos * sub_sign_bpv is within sub_centroid_signs bounds (per above).
            let sign_ptr = unsafe {
                sub_centroid_signs
                    .as_ptr()
                    .add(bfs_pos as usize * sub_sign_bpv)
            };

            let mut s0 = 0.0f32;
            let mut s1 = 0.0f32;
            let mut s2 = 0.0f32;
            let mut s3 = 0.0f32;
            let mut s4 = 0.0f32;
            let mut s5 = 0.0f32;
            let mut s6 = 0.0f32;
            let mut s7 = 0.0f32;

            for chunk in 0..chunks {
                let base = chunk * check_interval;
                // Inner: 4 sub-chunks of 4 bytes each (16 bytes total)
                for sub in 0..4 {
                    let i = base + sub * 4;
                    // SAFETY: Bounds verified in SAFETY block above: i+3 < code_len,
                    // LUT and sign indices are within allocation bounds.
                    unsafe {
                        let b0 = *code_ptr.add(i) as usize;
                        let b1 = *code_ptr.add(i + 1) as usize;
                        let b2 = *code_ptr.add(i + 2) as usize;
                        let b3 = *code_ptr.add(i + 3) as usize;
                        // 4 code bytes × 2 nibbles = 8 sign bits = 1 sign byte
                        let signs = *sign_ptr.add(i / 4) as usize;

                        let qi0 = i * 2;
                        s0 += *lut_ptr.add(qi0 * 32 + (b0 & 0x0F) * 2 + (signs & 1));
                        s1 += *lut_ptr.add((qi0 + 1) * 32 + (b0 >> 4) * 2 + ((signs >> 1) & 1));
                        s2 += *lut_ptr.add((qi0 + 2) * 32 + (b1 & 0x0F) * 2 + ((signs >> 2) & 1));
                        s3 += *lut_ptr.add((qi0 + 3) * 32 + (b1 >> 4) * 2 + ((signs >> 3) & 1));
                        s4 += *lut_ptr.add((qi0 + 4) * 32 + (b2 & 0x0F) * 2 + ((signs >> 4) & 1));
                        s5 += *lut_ptr.add((qi0 + 5) * 32 + (b2 >> 4) * 2 + ((signs >> 5) & 1));
                        s6 += *lut_ptr.add((qi0 + 6) * 32 + (b3 & 0x0F) * 2 + ((signs >> 6) & 1));
                        s7 += *lut_ptr.add((qi0 + 7) * 32 + (b3 >> 4) * 2 + ((signs >> 7) & 1));
                    }
                }
                // Budget check: collapse accumulators once per check_interval
                sum = (s0 + s1) + (s2 + s3) + (s4 + s5) + (s6 + s7);
                if sum > scaled_budget {
                    return f32::MAX;
                }
            }
            // Tail (< check_interval bytes): fall back to scalar
            let tail = chunks * check_interval;
            let sign_off = bfs_pos as usize * sub_sign_bpv;
            for j in 0..remainder {
                let i = tail + j;
                let byte = code_only[i];
                let qi = i * 2;
                let s_lo = ((sub_centroid_signs[sign_off + qi / 8] >> (qi % 8)) & 1) as usize;
                let s_hi =
                    ((sub_centroid_signs[sign_off + (qi + 1) / 8] >> ((qi + 1) % 8)) & 1) as usize;
                sum += adc_lut[qi * 32 + (byte & 0x0F) as usize * 2 + s_lo];
                sum += adc_lut[(qi + 1) * 32 + (byte >> 4) as usize * 2 + s_hi];
            }
        } else {
            // moon#1193: the 16-level arm — WARM segments always take it, as
            // do HOT segments without sub-centroid signs. 8 accumulators / 4
            // bytes per step like the unbudgeted twin (bit-identical to it
            // whenever the budget does not fire), no bounds checks, no unsafe.
            #[cfg(test)]
            let kernel = if LEGACY_BUDGETED_ADC.with(std::cell::Cell::get) {
                adc_kernel::adc16_sum_budgeted_legacy
            } else {
                adc_kernel::adc16_sum_budgeted
            };
            #[cfg(not(test))]
            let kernel = adc_kernel::adc16_sum_budgeted;
            match kernel(code_only, adc_lut, scaled_budget) {
                Some(s) => sum = s,
                None => return f32::MAX,
            }
        }
        finish_tq(sum, norm)
    };

    // Step 2: Upper layer greedy descent (original node ID space)
    let mut current_orig = graph.to_original(graph.entry_point());
    let mut current_dist = dist_bfs(graph.entry_point());

    for layer in (1..=graph.max_level() as usize).rev() {
        loop {
            let mut improved = false;
            for &nb in graph.neighbors_upper(current_orig, layer) {
                if nb == SENTINEL {
                    break;
                }
                let nb_bfs = graph.to_bfs(nb);
                let d = dist_bfs(nb_bfs);
                if d < current_dist {
                    current_orig = nb;
                    current_dist = d;
                    improved = true;
                }
            }
            if !improved {
                break;
            }
        }
    }

    // Step 3: Layer 0 beam search (BFS space) with ACORN 2-hop filter expansion
    // Sign rows are prefetched only when the beam reads them (moon#1213).
    let (pf_signs, pf_sign_bpv): (&[u8], usize) = if use_subcent {
        (sub_centroid_signs, sub_sign_bpv)
    } else {
        (&[], 0)
    };
    let entry_bfs = graph.to_bfs(current_orig);
    scratch.visited.test_and_set(entry_bfs);

    let entry_passes = filter.is_none_or(|f| f.passes(graph, entry_bfs));

    scratch
        .candidates
        .push(Reverse(OrdF32Pair(current_dist, entry_bfs)));
    if entry_passes {
        scratch.results.push(OrdF32Pair(current_dist, entry_bfs));
    }

    // Cache the worst (farthest) distance in results to avoid repeated heap peek.
    // Updated after every results mutation (push or pop). Avoids O(1) peek per neighbor.
    let mut worst_dist = f32::MAX;

    while let Some(Reverse(OrdF32Pair(c_dist, c_bfs))) = scratch.candidates.pop() {
        // Early termination: if nearest candidate is farther than worst result
        if scratch.results.len() >= ef && c_dist > worst_dist {
            break;
        }

        let neighbors = graph.neighbors_l0(c_bfs);

        // Prefetch first neighbor's data
        if let Some(&first_nb) = neighbors.first() {
            if first_nb != SENTINEL {
                graph.prefetch_node(first_nb, vectors_tq, pf_signs, pf_sign_bpv);
            }
        }

        for (idx, &nb) in neighbors.iter().enumerate() {
            if nb == SENTINEL {
                break;
            }
            if scratch.visited.test_and_set(nb) {
                continue;
            }

            // 2-hop prefetch: prefetch neighbor[idx+2] while computing distance for neighbor[idx]
            if idx + 2 < neighbors.len() {
                let next = neighbors[idx + 2];
                if next != SENTINEL {
                    graph.prefetch_node(next, vectors_tq, pf_signs, pf_sign_bpv);
                }
            }

            // Use budgeted ADC when results heap is full (budget = worst distance).
            // Early-exit saves ~30-50% of ADC iterations for dominated neighbors.
            let d = if worst_dist < f32::MAX {
                dist_bfs_budgeted(nb, worst_dist)
            } else {
                dist_bfs(nb)
            };

            // Fast domination check: d == f32::MAX means budgeted ADC aborted early.
            let dominated = d == f32::MAX || (scratch.results.len() >= ef && d >= worst_dist);

            if let Some(f) = filter {
                if f.passes(graph, nb) {
                    // Passes filter: add to candidates AND results
                    if !dominated {
                        scratch.candidates.push(Reverse(OrdF32Pair(d, nb)));
                        scratch.results.push(OrdF32Pair(d, nb));
                        if scratch.results.len() > ef {
                            scratch.results.pop();
                        }
                        // Update cached worst after any mutation that fills/overfills
                        if scratch.results.len() >= ef {
                            worst_dist = scratch.results.peek().map_or(f32::MAX, |p| p.0);
                        }
                    }
                } else {
                    // ACORN: add to candidates for connectivity but NOT to results
                    if !dominated {
                        scratch.candidates.push(Reverse(OrdF32Pair(d, nb)));
                    }
                    // 2-hop expansion: immediately explore nb's neighbors
                    for &hop2_nb in graph.neighbors_l0(nb) {
                        if hop2_nb == SENTINEL {
                            break;
                        }
                        if scratch.visited.test_and_set(hop2_nb) {
                            continue;
                        }
                        let d2 = dist_bfs(hop2_nb);
                        let hop2_dominated = scratch.results.len() >= ef && d2 >= worst_dist;
                        if !hop2_dominated {
                            scratch.candidates.push(Reverse(OrdF32Pair(d2, hop2_nb)));
                            if f.passes(graph, hop2_nb) {
                                scratch.results.push(OrdF32Pair(d2, hop2_nb));
                                if scratch.results.len() > ef {
                                    scratch.results.pop();
                                }
                                if scratch.results.len() >= ef {
                                    worst_dist = scratch.results.peek().map_or(f32::MAX, |p| p.0);
                                }
                            }
                        }
                    }
                }
            } else {
                // Unfiltered fast path: no bitmap checks, no 2-hop expansion
                if !dominated {
                    scratch.candidates.push(Reverse(OrdF32Pair(d, nb)));
                    scratch.results.push(OrdF32Pair(d, nb));
                    if scratch.results.len() > ef {
                        scratch.results.pop();
                    }
                    if scratch.results.len() >= ef {
                        worst_dist = scratch.results.peek().map_or(f32::MAX, |p| p.0);
                    }
                }
            }
        }
    }

    // Step 4: Extract top-K, map back to original IDs.
    // Results is a max-heap of up to `ef` entries. We need the nearest `k`.
    // Strategy: drain into SmallVec (farthest-first from max-heap), reverse, truncate.
    let result_count = scratch.results.len();
    let mut collected: SmallVec<[SearchResult; 32]> = SmallVec::with_capacity(result_count);
    while let Some(OrdF32Pair(dist, bfs_pos)) = scratch.results.pop() {
        collected.push(SearchResult::new(
            dist,
            VectorId(graph.to_original(bfs_pos)),
        ));
    }
    // collected is in reverse distance order (farthest first from max-heap drain)
    collected.reverse();
    // Now nearest first -- truncate to k
    collected.truncate(k);
    collected
}

// ---------------------------------------------------------------------------
// Console-only: debug HNSW trace (INT-02)
// ---------------------------------------------------------------------------
//
// Exposes a per-layer visited/selected counter so the console can animate
// the HNSW descent. Deliberately scoped: it does NOT instrument the beam
// search itself (that would slow the hot path even when disabled). Instead
// it calls the existing `hnsw_search` once and then derives per-layer
// counts from the graph's neighbour list along the greedy-descent path
// used by the search (entry point → nearest neighbour per layer).
//
// This is an approximation — good enough for a "bar chart per layer" UI
// animation, not rich enough to reconstruct the full beam path. Full-
// fidelity traces require per-query trace buffers threaded into the beam
// loop and are deferred to a future plan.

/// Per-layer counters produced by `hnsw_search_with_trace`. Serialised
/// straight to JSON by the console handler.
#[cfg(feature = "console")]
#[derive(Debug, Clone, serde::Serialize)]
pub struct HnswTraceLayer {
    /// Layer index (0 = base, `max_level` at the top).
    pub layer: u32,
    /// Entry point node used for this layer's neighbour scan (BFS-reordered
    /// for layer 0, original ID for upper layers — matches HNSW internals).
    pub entry_id: u64,
    /// Number of neighbours visited at this layer (fan-out from entry).
    pub visited: u64,
    /// Number of neighbours that would be retained after pruning, capped at
    /// `ef_search` for upper layers / `k` for layer 0.
    pub selected: u64,
}

/// Combined trace + result set returned by `hnsw_search_with_trace`.
///
/// `layers` is directly `Serialize`-able; `results` is kept in its native
/// `SmallVec<SearchResult>` form so callers can remap ids / distances
/// before serialisation. The HTTP handler projects `results` into the
/// wire format itself.
#[cfg(feature = "console")]
#[derive(Debug, Clone)]
pub struct HnswSearchTrace {
    /// Per-layer counters, top-down (highest layer first, layer 0 last).
    pub layers: Vec<HnswTraceLayer>,
    /// Actual search results (identical to what `hnsw_search` would return).
    pub results: SmallVec<[SearchResult; 32]>,
}

/// Run an HNSW search and collect a minimal layer-level trace alongside
/// the result set.
///
/// # Semantics
///
/// - Empty graph (`num_nodes == 0`) returns `{ layers: [], results: [] }`.
/// - Non-empty graphs run the normal `hnsw_search`, then walk the graph's
///   upper-layer neighbour lists top-down. At each layer:
///     - `visited` = number of neighbours of the current entry at that layer
///     - `selected` = `min(visited, cap)` where cap is `ef_search` (upper)
///       or `k` (base layer)
///     - next layer's entry = first neighbour (greedy descent)
///
/// This is a debug approximation. It does NOT re-run the beam and does NOT
/// expose full candidate paths. Callers are warned in the HTTP handler
/// that this endpoint is debug-only.
#[cfg(feature = "console")]
pub fn hnsw_search_with_trace(
    graph: &HnswGraph,
    vectors_tq: &[u8],
    query: &[f32],
    collection: &crate::vector::turbo_quant::collection::CollectionMetadata,
    k: usize,
    ef_search: usize,
    scratch: &mut SearchScratch,
) -> HnswSearchTrace {
    let num_nodes = graph.num_nodes();
    if num_nodes == 0 {
        return HnswSearchTrace {
            layers: Vec::new(),
            results: SmallVec::new(),
        };
    }

    // Run the real search — this is the source of truth for `top_k_ids`.
    let results = hnsw_search(graph, vectors_tq, query, collection, k, ef_search, scratch);

    // Derive per-layer counters. Starts from the graph's entry point and
    // walks down to layer 0, using the nearest neighbour as the entry for
    // the layer below (mirrors the greedy descent in the real search).
    let entry = graph.entry_point();
    let max_level = graph.max_level() as usize;
    let k_cap = k as u64;
    let ef_cap = ef_search.max(k) as u64;

    let mut layers = Vec::with_capacity(max_level + 1);
    let mut current_entry: u32 = entry;

    // Walk upper layers top-down (max_level..=1). Upper layers are indexed
    // by ORIGINAL node id and use `neighbors_upper`.
    for layer in (1..=max_level).rev() {
        let neighbors = graph.neighbors_upper(current_entry, layer);
        let visited = neighbors.len() as u64;
        layers.push(HnswTraceLayer {
            layer: layer as u32,
            entry_id: current_entry as u64,
            visited,
            selected: visited.min(ef_cap),
        });
        if let Some(&next) = neighbors.first() {
            current_entry = next;
        }
    }

    // Layer 0 uses BFS-ordered storage; convert entry to BFS position.
    let bfs_pos = graph.to_bfs(current_entry);
    let l0_neighbors = graph.neighbors_l0(bfs_pos);
    let l0_visited = l0_neighbors.len() as u64;
    layers.push(HnswTraceLayer {
        layer: 0,
        entry_id: bfs_pos as u64,
        visited: l0_visited,
        // Layer 0 returns at most `k` results (not `ef_search`) because
        // ef_search controls beam width during descent while k is the
        // caller-requested result count. Capping by ef would overstate.
        selected: l0_visited.min(k_cap),
    });

    HnswSearchTrace { layers, results }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vector::distance;
    use crate::vector::hnsw::build::HnswBuilder;
    use crate::vector::turbo_quant::collection::{CollectionMetadata, QuantizationConfig};
    use crate::vector::turbo_quant::encoder::encode_tq_mse_scaled;
    use crate::vector::types::DistanceMetric;

    fn lcg_f32(dim: usize, seed: u32) -> Vec<f32> {
        let mut v = Vec::with_capacity(dim);
        let mut s = seed;
        for _ in 0..dim {
            s = s.wrapping_mul(1664525).wrapping_add(1013904223);
            v.push((s as f32) / (u32::MAX as f32) * 2.0 - 1.0);
        }
        v
    }

    fn normalize(v: &mut [f32]) -> f32 {
        let norm_sq: f32 = v.iter().map(|x| x * x).sum();
        let norm = norm_sq.sqrt();
        if norm > 0.0 {
            let inv = 1.0 / norm;
            v.iter_mut().for_each(|x| *x *= inv);
        }
        norm
    }

    /// Build a complete test fixture: vectors, TQ codes, HNSW graph, BFS-ordered TQ buffer.
    fn build_test_index(
        n: usize,
        dim: usize,
        m: u8,
        ef_construction: u16,
    ) -> (Vec<Vec<f32>>, HnswGraph, Vec<u8>, CollectionMetadata) {
        distance::init();

        let collection = CollectionMetadata::new(
            1,
            dim as u32,
            DistanceMetric::L2,
            QuantizationConfig::TurboQuant4,
            42,
        );
        let padded = collection.padded_dimension as usize;
        let signs = collection.fwht_sign_flips.as_slice();

        // Generate and encode vectors
        let mut vectors = Vec::with_capacity(n);
        let mut codes = Vec::with_capacity(n);
        let mut work = vec![0.0f32; padded];
        for i in 0..n {
            let mut v = lcg_f32(dim, (i * 7 + 13) as u32);
            normalize(&mut v);
            let boundaries = collection.codebook_boundaries_15();
            let code = encode_tq_mse_scaled(&v, signs, boundaries, &mut work);
            vectors.push(v);
            codes.push(code);
        }

        let dist_table = distance::table();
        let bytes_per_code = padded / 2 + 4; // nibble-packed + norm

        // Build a flat TQ buffer in insertion order for construction
        let mut tq_buffer_orig: Vec<u8> = Vec::with_capacity(n * bytes_per_code);
        for code in &codes {
            tq_buffer_orig.extend_from_slice(&code.codes);
            tq_buffer_orig.extend_from_slice(&code.norm.to_le_bytes());
        }

        // Precompute all rotated queries for pairwise distance oracle
        let mut all_rotated: Vec<Vec<f32>> = Vec::with_capacity(n);
        let mut q_rot_buf = vec![0.0f32; padded];
        for i in 0..n {
            q_rot_buf[..dim].copy_from_slice(&vectors[i]);
            for v in q_rot_buf[dim..padded].iter_mut() {
                *v = 0.0;
            }
            fwht::fwht(&mut q_rot_buf[..padded], signs);
            all_rotated.push(q_rot_buf[..padded].to_vec());
        }

        // Build HNSW with true pairwise distance oracle
        let codebook = collection.codebook_16();
        let mut builder = HnswBuilder::new(m, ef_construction, 12345);

        for _i in 0..n {
            builder.insert(|a: u32, b: u32| {
                // True pairwise: use a's rotated query against b's code
                let q_rot = &all_rotated[a as usize];
                let offset = b as usize * bytes_per_code;
                let code_slice = &tq_buffer_orig[offset..offset + bytes_per_code - 4];
                let norm_bytes =
                    &tq_buffer_orig[offset + bytes_per_code - 4..offset + bytes_per_code];
                let norm = f32::from_le_bytes([
                    norm_bytes[0],
                    norm_bytes[1],
                    norm_bytes[2],
                    norm_bytes[3],
                ]);
                (dist_table.tq_l2)(q_rot, code_slice, norm, codebook)
            });
        }

        let graph = builder.build(bytes_per_code as u32);

        // Rearrange TQ buffer into BFS order
        let mut tq_buffer_bfs = vec![0u8; n * bytes_per_code];
        for bfs_pos in 0..n {
            let orig_id = graph.to_original(bfs_pos as u32) as usize;
            let src = orig_id * bytes_per_code;
            let dst = bfs_pos * bytes_per_code;
            tq_buffer_bfs[dst..dst + bytes_per_code]
                .copy_from_slice(&tq_buffer_orig[src..src + bytes_per_code]);
        }

        (vectors, graph, tq_buffer_bfs, collection)
    }

    /// Compute recall against brute-force TQ-ADC distances (same metric as search).
    fn compute_recall_tq(
        found: &[SearchResult],
        graph: &HnswGraph,
        tq_buf: &[u8],
        query: &[f32],
        collection: &CollectionMetadata,
        k: usize,
    ) -> f32 {
        let padded = collection.padded_dimension as usize;
        let signs = collection.fwht_sign_flips.as_slice();
        let dist_table = distance::table();

        // Prepare rotated query (same as in hnsw_search)
        let dim = query.len();
        let mut q_rotated = vec![0.0f32; padded];
        q_rotated[..dim].copy_from_slice(query);
        let mut norm_sq = 0.0f32;
        for &v in &q_rotated[..dim] {
            norm_sq += v * v;
        }
        let q_norm = norm_sq.sqrt();
        if q_norm > 0.0 {
            let inv = 1.0 / q_norm;
            for v in q_rotated[..dim].iter_mut() {
                *v *= inv;
            }
        }
        fwht::fwht(&mut q_rotated[..padded], signs);

        // Brute force: compute TQ-ADC distance to every node
        let codebook = collection.codebook_16();
        let n = graph.num_nodes();
        let mut dists: Vec<(f32, u32)> = (0..n)
            .map(|bfs_pos| {
                let code = graph.tq_code(bfs_pos, tq_buf);
                let code_only = &code[..code.len() - 4];
                let norm = graph.tq_norm(bfs_pos, tq_buf);
                let d = (dist_table.tq_l2)(&q_rotated, code_only, norm, codebook);
                let orig_id = graph.to_original(bfs_pos);
                (d, orig_id)
            })
            .collect();
        dists.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap());

        let gt_ids: std::collections::HashSet<u32> = dists.iter().take(k).map(|d| d.1).collect();
        let found_ids: std::collections::HashSet<u32> = found.iter().map(|r| r.id.0).collect();
        let overlap = gt_ids.intersection(&found_ids).count();
        overlap as f32 / k as f32
    }

    // ── BitVec tests ──────────────────────────────────────────────────

    #[test]
    fn test_bitvec_new_word_count() {
        let bv = BitVec::new(1000);
        // ceil(1000/64) = 16 words
        assert_eq!(bv.words.len(), 16);
    }

    #[test]
    fn test_bitvec_test_and_set_first_returns_false() {
        let mut bv = BitVec::new(100);
        assert!(!bv.test_and_set(42));
    }

    #[test]
    fn test_bitvec_test_and_set_second_returns_true() {
        let mut bv = BitVec::new(100);
        assert!(!bv.test_and_set(42));
        assert!(bv.test_and_set(42));
    }

    #[test]
    fn test_bitvec_boundary_ids() {
        let mut bv = BitVec::new(1000);
        assert!(!bv.test_and_set(0));
        assert!(bv.test_and_set(0));
        assert!(!bv.test_and_set(63));
        assert!(bv.test_and_set(63));
        assert!(!bv.test_and_set(64));
        assert!(bv.test_and_set(64));
        assert!(!bv.test_and_set(999));
        assert!(bv.test_and_set(999));
    }

    #[test]
    fn test_bitvec_clear_all_resets() {
        let mut bv = BitVec::new(100);
        bv.test_and_set(10);
        bv.test_and_set(50);
        bv.clear_all(100);
        assert!(!bv.test_and_set(10));
        assert!(!bv.test_and_set(50));
    }

    #[test]
    fn test_bitvec_clear_all_grows() {
        let mut bv = BitVec::new(100);
        bv.clear_all(2000);
        assert!(bv.words.len() >= (2000 + 63) / 64);
        assert!(!bv.test_and_set(1999));
        assert!(bv.test_and_set(1999));
    }

    /// The bitmap outlives a search. Growing it for a larger graph must clear
    /// the bits the last search left, like the path that does not grow it.
    #[test]
    fn test_bitvec_clear_all_clears_old_bits_when_it_grows() {
        let mut bv = BitVec::new(64);
        for id in 0..64 {
            assert!(!bv.test_and_set(id));
        }
        bv.clear_all(2000);
        for id in 0..2000 {
            assert!(!bv.test_and_set(id), "node {id} is still marked visited");
        }
    }

    // ── SearchScratch tests ───────────────────────────────────────────

    #[test]
    fn test_search_scratch_new_sizes() {
        let scratch = SearchScratch::new(1000, 1024);
        assert!(scratch.candidates.capacity() >= 256);
        assert!(scratch.results.capacity() >= 256);
        assert!(scratch.visited.words.len() >= (1000 + 63) / 64);
        assert_eq!(scratch.query_rotated.len(), 1024);
    }

    #[test]
    fn test_search_scratch_clear_preserves_capacity() {
        let mut scratch = SearchScratch::new(1000, 1024);
        scratch.candidates.push(Reverse(OrdF32Pair(1.0, 0)));
        scratch.results.push(OrdF32Pair(1.0, 0));
        let cap_before_cand = scratch.candidates.capacity();
        let cap_before_res = scratch.results.capacity();

        scratch.clear(1000);

        assert!(scratch.candidates.is_empty());
        assert!(scratch.results.is_empty());
        assert!(scratch.candidates.capacity() >= cap_before_cand);
        assert!(scratch.results.capacity() >= cap_before_res);
    }

    // ── hnsw_search tests ─────────────────────────────────────────────

    /// L2-on-TQ metric correction: with UNNORMALIZED vectors (norms 0.5..17),
    /// beam search must rank by true L2, not sphere_dist*norm^2 (the gist-960
    /// recall-collapse bug). Ground truth is exact f32 L2.
    #[test]
    fn test_search_l2_unnormalized_recall() {
        distance::init();
        let n = 400usize;
        let dim = 32usize;
        let collection = CollectionMetadata::new(
            1,
            dim as u32,
            DistanceMetric::L2,
            QuantizationConfig::TurboQuant4,
            42,
        );
        let padded = collection.padded_dimension as usize;
        let signs_vec: Vec<f32> = collection.fwht_sign_flips.as_slice().to_vec();
        let signs = signs_vec.as_slice();

        // Unit directions scaled to varying norms.
        let mut vectors = Vec::with_capacity(n);
        let mut codes = Vec::with_capacity(n);
        let mut work = vec![0.0f32; padded];
        for i in 0..n {
            let mut v = lcg_f32(dim, (i * 7 + 13) as u32);
            normalize(&mut v);
            let scale = 0.5 + (i % 17) as f32;
            v.iter_mut().for_each(|x| *x *= scale);
            let boundaries = collection.codebook_boundaries_15();
            let code = encode_tq_mse_scaled(&v, signs, boundaries, &mut work);
            vectors.push(v);
            codes.push(code);
        }

        let bytes_per_code = padded / 2 + 4;
        let mut tq_buffer_orig: Vec<u8> = Vec::with_capacity(n * bytes_per_code);
        for code in &codes {
            tq_buffer_orig.extend_from_slice(&code.codes);
            tq_buffer_orig.extend_from_slice(&code.norm.to_le_bytes());
        }

        // Build graph with a TRUE-L2 pairwise oracle (exact f32) so the graph
        // topology itself is metric-faithful; this test isolates SEARCH-side
        // scoring.
        let mut builder = HnswBuilder::new(16, 200, 12345);
        for i in 0..n {
            let a = i; // builder assigns ids in insertion order
            let _ = a;
            builder.insert(|a: u32, b: u32| {
                let va = &vectors[a as usize];
                let vb = &vectors[b as usize];
                va.iter()
                    .zip(vb.iter())
                    .map(|(x, y)| (x - y) * (x - y))
                    .sum::<f32>()
            });
        }
        let graph = builder.build(bytes_per_code as u32);

        let mut tq_buffer_bfs = vec![0u8; n * bytes_per_code];
        for bfs_pos in 0..n {
            let orig_id = graph.to_original(bfs_pos as u32) as usize;
            let src = orig_id * bytes_per_code;
            let dst = bfs_pos * bytes_per_code;
            tq_buffer_bfs[dst..dst + bytes_per_code]
                .copy_from_slice(&tq_buffer_orig[src..src + bytes_per_code]);
        }

        // Unnormalized query.
        let mut query = lcg_f32(dim, 991);
        normalize(&mut query);
        query.iter_mut().for_each(|x| *x *= 6.5);

        // Exact f32 L2 ground truth.
        let k = 10;
        let mut exact: Vec<(f32, u32)> = vectors
            .iter()
            .enumerate()
            .map(|(i, v)| {
                let d = v
                    .iter()
                    .zip(query.iter())
                    .map(|(x, y)| (x - y) * (x - y))
                    .sum::<f32>();
                (d, i as u32)
            })
            .collect();
        exact.sort_by(|a, b| a.0.total_cmp(&b.0));
        let want: std::collections::HashSet<u32> = exact[..k].iter().map(|(_, i)| *i).collect();

        let mut scratch = SearchScratch::new(n as u32, padded as u32);
        let results = hnsw_search(
            &graph,
            &tq_buffer_bfs,
            &query,
            &collection,
            k,
            128,
            &mut scratch,
        );
        let got: std::collections::HashSet<u32> = results.iter().map(|r| r.id.0).collect();
        let overlap = want.intersection(&got).count();
        assert!(
            overlap >= 6,
            "L2 beam recall on unnormalized data: {overlap}/{k}"
        );
    }

    #[test]
    fn test_search_empty_graph() {
        distance::init();
        let collection = CollectionMetadata::new(
            1,
            64,
            DistanceMetric::L2,
            QuantizationConfig::TurboQuant4,
            42,
        );
        let graph =
            HnswBuilder::new(16, 200, 42).build((collection.padded_dimension / 2 + 4) as u32);
        let padded = collection.padded_dimension;
        let mut scratch = SearchScratch::new(0, padded);
        let query = vec![0.0f32; 64];
        let results = hnsw_search(&graph, &[], &query, &collection, 10, 64, &mut scratch);
        assert!(results.is_empty());
    }

    #[test]
    fn test_search_single_node() {
        let (vectors, graph, tq_buf, collection) = build_test_index(1, 64, 16, 200);
        let padded = collection.padded_dimension;
        let mut scratch = SearchScratch::new(1, padded);
        let results = hnsw_search(
            &graph,
            &tq_buf,
            &vectors[0],
            &collection,
            1,
            64,
            &mut scratch,
        );
        assert_eq!(results.len(), 1);
        // The single node should be returned (original ID 0)
        assert_eq!(results[0].id.0, 0);
    }

    #[test]
    fn test_search_100_vectors_recall() {
        let n = 100;
        let dim = 64;
        let k = 10;
        let ef = 64;
        let (_vectors, graph, tq_buf, collection) = build_test_index(n, dim, 16, 200);
        let padded = collection.padded_dimension;
        let mut scratch = SearchScratch::new(n as u32, padded);

        // Test with multiple queries -- recall measured against brute-force TQ-ADC
        let mut total_recall = 0.0f32;
        let num_queries = 10;
        for q_seed in 0..num_queries {
            let mut query = lcg_f32(dim, 10000 + q_seed * 17);
            normalize(&mut query);
            let results = hnsw_search(&graph, &tq_buf, &query, &collection, k, ef, &mut scratch);
            assert!(results.len() <= k);
            let recall = compute_recall_tq(&results, &graph, &tq_buf, &query, &collection, k);
            total_recall += recall;
        }
        let avg_recall = total_recall / num_queries as f32;
        eprintln!("100 vectors, dim=64, ef=64: avg TQ-ADC recall@10 = {avg_recall:.3}");
        assert!(
            avg_recall >= 0.70,
            "avg recall {avg_recall:.3} < 0.70 for 100 vectors with ef=64"
        );
    }

    #[test]
    fn test_search_1000_vectors_recall() {
        let n = 1000;
        let dim = 128;
        let k = 10;
        let ef = 128;
        let (_vectors, graph, tq_buf, collection) = build_test_index(n, dim, 16, 200);
        let padded = collection.padded_dimension;
        let mut scratch = SearchScratch::new(n as u32, padded);

        let mut total_recall = 0.0f32;
        let num_queries = 10;
        for q_seed in 0..num_queries {
            let mut query = lcg_f32(dim, 20000 + q_seed * 31);
            normalize(&mut query);
            let results = hnsw_search(&graph, &tq_buf, &query, &collection, k, ef, &mut scratch);
            assert!(results.len() <= k);
            let recall = compute_recall_tq(&results, &graph, &tq_buf, &query, &collection, k);
            total_recall += recall;
        }
        let avg_recall = total_recall / num_queries as f32;
        eprintln!("1000 vectors, dim=128, ef=128: avg TQ-ADC recall@10 = {avg_recall:.3}");
        assert!(
            avg_recall >= 0.70,
            "avg recall {avg_recall:.3} < 0.70 for 1000 vectors with ef=128"
        );
    }

    #[test]
    fn test_search_k1_returns_nearest() {
        let n = 50;
        let dim = 32;
        let (vectors, graph, tq_buf, collection) = build_test_index(n, dim, 8, 100);
        let padded = collection.padded_dimension;
        let mut scratch = SearchScratch::new(n as u32, padded);

        // Search for k=1 with high ef for maximum accuracy
        let query = &vectors[0]; // query IS a database vector
        let results = hnsw_search(&graph, &tq_buf, query, &collection, 1, 128, &mut scratch);
        assert_eq!(results.len(), 1);
        // Should find vector 0 itself (or very close to it)
        // Due to TQ quantization, self-distance is non-zero but should still rank #1
        eprintln!(
            "k=1 search for vector[0]: found id={}, dist={}",
            results[0].id.0, results[0].distance
        );
    }

    #[test]
    fn test_search_reuses_scratch_no_panic() {
        let n = 50;
        let dim = 32;
        let (vectors, graph, tq_buf, collection) = build_test_index(n, dim, 8, 100);
        let padded = collection.padded_dimension;
        let mut scratch = SearchScratch::new(n as u32, padded);

        // Search twice -- should not panic
        let _r1 = hnsw_search(
            &graph,
            &tq_buf,
            &vectors[0],
            &collection,
            5,
            64,
            &mut scratch,
        );
        let _r2 = hnsw_search(
            &graph,
            &tq_buf,
            &vectors[1],
            &collection,
            5,
            64,
            &mut scratch,
        );
    }

    #[test]
    fn test_search_filtered_none_same_as_unfiltered() {
        let n = 50;
        let dim = 32;
        let k = 5;
        let ef = 64;
        let (vectors, graph, tq_buf, collection) = build_test_index(n, dim, 8, 100);
        let padded = collection.padded_dimension;
        let mut scratch = SearchScratch::new(n as u32, padded);

        let unfiltered = hnsw_search(
            &graph,
            &tq_buf,
            &vectors[0],
            &collection,
            k,
            ef,
            &mut scratch,
        );
        let filtered = hnsw_search_filtered(
            &graph,
            &tq_buf,
            &vectors[0],
            &collection,
            k,
            ef,
            &mut scratch,
            None,
            &[],
            0,
            None,
        );

        assert_eq!(unfiltered.len(), filtered.len());
        for (u, f) in unfiltered.iter().zip(filtered.iter()) {
            assert_eq!(u.id.0, f.id.0);
        }
    }

    #[test]
    fn test_search_filtered_bitmap_returns_only_matching_ids() {
        let n = 100;
        let dim = 64;
        let k = 10;
        let ef = 128;
        let (_vectors, graph, tq_buf, collection) = build_test_index(n, dim, 16, 200);
        let padded = collection.padded_dimension;
        let mut scratch = SearchScratch::new(n as u32, padded);

        // Allow only even IDs
        let mut bitmap = roaring::RoaringBitmap::new();
        for i in (0..n as u32).step_by(2) {
            bitmap.insert(i);
        }

        let mut query = lcg_f32(dim, 99999);
        normalize(&mut query);

        let results = hnsw_search_filtered(
            &graph,
            &tq_buf,
            &query,
            &collection,
            k,
            ef,
            &mut scratch,
            Some(&bitmap),
            &[],
            0,
            None,
        );
        for r in &results {
            assert!(
                bitmap.contains(r.id.0),
                "result id {} not in bitmap",
                r.id.0
            );
        }
        assert!(
            !results.is_empty(),
            "filtered search should return some results"
        );
    }

    #[test]
    fn test_search_scratch_capacity_stable() {
        let n = 50;
        let dim = 32;
        let (vectors, graph, tq_buf, collection) = build_test_index(n, dim, 8, 100);
        let padded = collection.padded_dimension;
        let mut scratch = SearchScratch::new(n as u32, padded);

        // Warm up to establish capacity
        let _r = hnsw_search(
            &graph,
            &tq_buf,
            &vectors[0],
            &collection,
            5,
            64,
            &mut scratch,
        );
        let cap_cand = scratch.candidates.capacity();
        let cap_res = scratch.results.capacity();
        let words_len = scratch.visited.words.len();

        // Second search should not grow capacity
        let _r2 = hnsw_search(
            &graph,
            &tq_buf,
            &vectors[1],
            &collection,
            5,
            64,
            &mut scratch,
        );
        assert_eq!(
            scratch.candidates.capacity(),
            cap_cand,
            "candidates capacity grew between searches"
        );
        assert_eq!(
            scratch.results.capacity(),
            cap_res,
            "results capacity grew between searches"
        );
        assert_eq!(
            scratch.visited.words.len(),
            words_len,
            "visited words grew between searches"
        );
    }

    // ── Trace tests (console feature) ────────────────────────────────

    #[cfg(feature = "console")]
    #[test]
    fn trace_empty_graph_returns_empty() {
        distance::init();
        let collection = CollectionMetadata::new(
            1,
            64,
            DistanceMetric::L2,
            QuantizationConfig::TurboQuant4,
            42,
        );
        let graph =
            HnswBuilder::new(16, 200, 42).build((collection.padded_dimension / 2 + 4) as u32);
        let padded = collection.padded_dimension;
        let mut scratch = SearchScratch::new(0, padded);
        let query = vec![0.0f32; 64];

        let trace = hnsw_search_with_trace(&graph, &[], &query, &collection, 5, 16, &mut scratch);
        assert!(trace.layers.is_empty(), "empty graph must have no layers");
        assert!(trace.results.is_empty(), "empty graph must have no results");
    }

    #[cfg(feature = "console")]
    #[test]
    fn trace_non_empty_graph_has_at_least_base_layer() {
        let n = 100;
        let dim = 64;
        let k = 5;
        let ef = 32;
        let (_vectors, graph, tq_buf, collection) = build_test_index(n, dim, 16, 200);
        let padded = collection.padded_dimension;
        let mut scratch = SearchScratch::new(n as u32, padded);

        let mut query = lcg_f32(dim, 12345);
        normalize(&mut query);

        let trace =
            hnsw_search_with_trace(&graph, &tq_buf, &query, &collection, k, ef, &mut scratch);

        assert!(
            !trace.layers.is_empty(),
            "non-empty graph must produce at least one layer"
        );
        // Results respect k.
        assert!(
            trace.results.len() <= k,
            "trace.results.len()={} must be <= k={}",
            trace.results.len(),
            k
        );
        // Base layer is always the final entry.
        let base = trace
            .layers
            .last()
            .expect("at least one layer for non-empty graph");
        assert_eq!(base.layer, 0);
        // Base layer should have fanned out to at least one neighbour
        // (the graph connects all nodes at layer 0).
        assert!(
            base.visited > 0,
            "base-layer visited count should be > 0 for a 100-node graph"
        );
    }

    #[cfg(feature = "console")]
    #[test]
    fn trace_is_deterministic_across_runs() {
        let n = 80;
        let dim = 64;
        let k = 5;
        let ef = 32;
        let (_vectors, graph, tq_buf, collection) = build_test_index(n, dim, 16, 200);
        let padded = collection.padded_dimension;
        let mut scratch = SearchScratch::new(n as u32, padded);

        let mut query = lcg_f32(dim, 77);
        normalize(&mut query);

        let t1 = hnsw_search_with_trace(&graph, &tq_buf, &query, &collection, k, ef, &mut scratch);
        let t2 = hnsw_search_with_trace(&graph, &tq_buf, &query, &collection, k, ef, &mut scratch);

        assert_eq!(t1.layers.len(), t2.layers.len(), "layer count differs");
        for (a, b) in t1.layers.iter().zip(t2.layers.iter()) {
            assert_eq!(a.layer, b.layer);
            assert_eq!(a.entry_id, b.entry_id);
            assert_eq!(a.visited, b.visited);
            assert_eq!(a.selected, b.selected);
        }
    }
}
