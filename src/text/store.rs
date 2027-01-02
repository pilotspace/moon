// TextStore and TextIndex -- per-shard text index registry.
//
// TextStore mirrors the VectorStore pattern: a HashMap of named TextIndex
// instances, each holding per-field analyzers, posting stores, term
// dictionaries, and BM25 field statistics. TextIndex.index_document()
// is the core indexing entry point called from auto_index_hset.

use bytes::Bytes;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::text::analyzer::{AnalysisCache, AnalyzerPipeline};
use crate::text::bm25::FieldStats;
#[cfg(feature = "text-index")]
use crate::text::doc_columns::DocSlices;
use crate::text::doc_columns::{DocKeys, DocLengths, DocU64s};
use crate::text::index_persist::TextIndexMeta;
use crate::text::posting::PostingStore;
use crate::text::term_dict::TermDictionary;
use crate::text::types::{BM25Config, TextFieldDef};
#[cfg(feature = "text-index")]
use crate::text::types::{NumericFieldDef, TagFieldDef};

// ── K4 (P0 fix) accounting constants ───────────────────────────────────────
//
// `TextIndex::resident_bytes()` used to be an O(n) full-recompute walk over
// every posting/term/TAG/NUMERIC entry, called unconditionally every 100ms
// from the shard eviction tick (`persistence_tick.rs`) regardless of whether
// `maxmemory` is even set -- measured 6.4ms/call at 50K docs, 21.3ms at
// 200K, recurring P99 spikes for every command on that shard. These
// constants back an O(1) incremental accumulator instead (mirroring
// `ColdIndex`'s `COLD_ENTRY_OVERHEAD` pattern): fixed per-entry/per-
// occurrence approximations updated at every mutation site rather than
// walked on every read. Not exact -- `hashbrown`'s SwissTable layout and
// `RoaringBitmap`'s compressed container format are implementation details
// -- but monotonic, matching `Database::entry_overhead` (WS6) and
// `TermDictionary::resident_bytes`'s established convention.

/// Fixed per-entry `HashMap`/`BTreeMap` bucket-overhead constant.
const MAP_ENTRY_OVERHEAD: usize = 48;
/// Fixed approximate cost of one bit set in a `RoaringBitmap`. Not
/// `RoaringBitmap::serialized_size()` -- compressed bitmap size is
/// non-linear/non-additive across arbitrary insert/remove patterns and
/// cannot be delta-tracked in O(1) (same reasoning as `PostingStore`'s
/// `POSTING_OCCURRENCE_COST`). Only used by the TAG/NUMERIC accounting
/// helpers, which are `text-index`-only.
#[cfg(feature = "text-index")]
const ROARING_BIT_APPROX_COST: usize = 3;
/// Fixed approximate cost of a brand-new (empty) `RoaringBitmap` container.
#[cfg(feature = "text-index")]
/// Hard cap on distinct values per NUMERIC field (see `numeric_bitmap_insert`).
#[cfg(feature = "text-index")]
const NUMERIC_CARDINALITY_LIMIT: usize = 10_000_000;

// Only reachable from the NUMERIC bitmap accounting, which is itself behind
// `text-index`. The tokio CI leg builds without that feature, where this is
// genuinely dead — scope the allow to exactly that configuration rather than
// silencing it everywhere.
#[cfg_attr(not(feature = "text-index"), allow(dead_code))]
const EMPTY_BITMAP_BASE_COST: usize = 8;

/// Modifier for a query term — controls expansion strategy (D-16).
///
/// Exact terms use direct HashMap TermDictionary lookup (unchanged path).
/// Fuzzy/Prefix terms expand via FST + HashMap dual-path (D-12).
///
/// Canonical definition lives here; Plan 02 will re-import from this location
/// into ft_text_search.rs rather than redefining it.
#[cfg(feature = "text-index")]
#[derive(Debug, Clone, PartialEq)]
pub enum TermModifier {
    /// Direct lookup — no expansion. Term is fully analyzed (stemmed).
    Exact,
    /// Levenshtein fuzzy match with edit distance 1–3 (D-03).
    /// Term is lowercased + NFKD but NOT stemmed (D-06).
    Fuzzy(u8),
    /// Prefix match (trailing asterisk syntax, D-07).
    /// Term is lowercased + NFKD but NOT stemmed (D-07).
    Prefix,
}

/// A BM25-scored search result from TextIndex::search_field().
pub struct TextSearchResult {
    /// Internal document ID.
    pub doc_id: u32,
    /// Original Redis key bytes.
    pub key: Bytes,
    /// Accumulated BM25 score (higher = more relevant).
    pub score: f32,
}

/// One TAG value indexed for a document: `(index into tag_fields, normalized value)`.
/// The value `Bytes` shares the `tag_indexes` map key's allocation (moon#1194).
#[cfg(feature = "text-index")]
pub type TagEntry = (u32, Bytes);

/// One NUMERIC value indexed for a document: `(index into numeric_fields, value)`.
#[cfg(feature = "text-index")]
pub type NumericEntry = (u32, ordered_float::OrderedFloat<f64>);

/// A single full-text search index with per-field BM25 data.
///
/// Created by FT.CREATE, populated by auto_index_hset on HSET commands.
/// Each TEXT field in the schema has its own analyzer, posting store,
/// term dictionary, and field statistics.
pub struct TextIndex {
    /// Index name (e.g., "article_idx").
    pub name: Bytes,
    /// Key prefixes for matching HSET keys to this index.
    pub key_prefixes: Vec<Bytes>,
    /// TEXT field definitions from the FT.CREATE schema.
    pub text_fields: Vec<TextFieldDef>,
    /// Per-index BM25 scoring parameters.
    pub bm25_config: BM25Config,
    /// Per-field analyzer pipelines (one per TEXT field).
    pub field_analyzers: Vec<AnalyzerPipeline>,
    /// Per-field inverted index posting stores.
    pub field_postings: Vec<PostingStore>,
    /// Per-field document statistics (num_docs, total_field_length).
    pub field_stats: Vec<FieldStats>,
    /// Per-field term dictionaries.
    pub field_term_dicts: Vec<TermDictionary>,
    /// Per-field FST maps for fuzzy/prefix expansion (one per TEXT field, parallel to field_term_dicts).
    /// None = no FST built yet (built at FT.COMPACT time). Exact queries unaffected when None (D-13).
    #[cfg(feature = "text-index")]
    pub fst_maps: Vec<Option<fst::Map<Vec<u8>>>>,
    /// Per-document field lengths: one `u32` per TEXT field per doc id (moon#1194:
    /// a dense column, not a `HashMap<u32, Vec<u32>>` entry + heap `Vec` per doc).
    pub doc_field_lengths: DocLengths,
    /// Key hash -> doc_id mapping (same pattern as VectorIndex).
    pub key_hash_to_doc_id: HashMap<u64, u32>,
    /// doc_id -> original Redis key bytes, plus the bitmap of ids that have a key
    /// (moon#1191: "resolvable" is one `&=`). A dense column (moon#1194).
    pub doc_id_to_key: DocKeys,
    /// One past the highest live doc_id (`0` when empty) — the id a new document takes when no
    /// freed id is available.
    next_doc_id: u32,
    /// Ids below `next_doc_id` that no document holds: exactly `[0, next_doc_id) \ live`. A new
    /// document takes the smallest ([`Self::alloc_doc_id`]), so the dense columns stay bounded by
    /// the peak live-document count instead of growing with every id ever handed out (moon#1221
    /// review: FT.INVALIDATE_RANGE → re-HSET cycles used to leave a hole per cycle, forever).
    free_doc_ids: roaring::RoaringBitmap,

    // ── Bi-temporal MVCC (v0.1.10 G-1, closing HYB-03 deferral) ──────────
    //
    // Mirrors the vector-store MVCC pattern: every doc inserted inside an
    // auto-index path records its commit LSN so `FT.SEARCH HYBRID AS_OF`
    // can exclude post-snapshot docs from the BM25 stream. Empty / lsn=0
    // entries mean "pre-MVCC document" and are always visible (backwards-
    // compatible with tests and non-AS_OF callers).
    /// `doc_id -> insert LSN` (monotonic LSN from `VectorStore::txn_manager_mut().allocate_lsn()`).
    /// Used by `search_field_as_of` + `search_field_or_as_of` to filter
    /// candidates to those committed at or before the requested AS_OF.
    pub doc_id_to_insert_lsn: DocU64s,
    /// `doc_id -> delete LSN`. Reserved for v0.2 logical-delete wiring so
    /// historical AS_OF queries can still see deleted docs. Present today
    /// so the visibility helper is future-proof.
    pub doc_id_to_delete_lsn: HashMap<u32, u64>,

    // ── TAG index (Plan 152-06, Phase 152) ────────────────────────────────
    //
    // TAG semantics bypass the BM25 analyzer entirely. Storage is a two-level
    // map: field_name -> (normalized tag_value -> doc_id bitmap). `doc_tag_entries`
    // tracks the per-doc tag list so per-field upserts can evict stale entries
    // without wiping untouched fields (partial HSET case, Blocker 4).
    /// TAG field definitions from the FT.CREATE schema (empty on TEXT-only indexes).
    #[cfg(feature = "text-index")]
    pub tag_fields: Vec<TagFieldDef>,
    /// `field_name -> (tag_value -> RoaringBitmap<doc_id>)`.
    /// Outer key is the canonical declared field name (from `TagFieldDef::field_name`).
    /// Inner key is the normalized tag value (ASCII-lowercased unless CASESENSITIVE).
    #[cfg(feature = "text-index")]
    pub tag_indexes: HashMap<Bytes, HashMap<Bytes, roaring::RoaringBitmap>>,
    /// `doc_id -> [(tag field index, normalized_value)]` entries currently
    /// indexed for that document. Used to revoke stale entries on per-field upsert.
    /// moon#1194: a dense column of exact-size slices (16 B slot + 40 B/value);
    /// the former `HashMap<u32, SmallVec<[(Bytes, Bytes); 8]>>` held 528 B inline
    /// per tagged doc while billing ~100 B.
    #[cfg(feature = "text-index")]
    pub doc_tag_entries: DocSlices<TagEntry>,

    // ── NUMERIC index (Plan 152-07, Phase 152) ────────────────────────────
    //
    // NUMERIC semantics bypass the BM25 analyzer entirely. Storage is a two-level
    // map: field_name -> BTreeMap<OrderedFloat<f64>, RoaringBitmap<doc_id>>.
    // `BTreeMap::range` resolves `[min max]` filters in O(log N) bucket seek.
    // `doc_numeric_entries` tracks the per-doc numeric values so per-field
    // upserts can evict stale entries without wiping untouched fields.
    /// NUMERIC field definitions from the FT.CREATE schema (empty on non-NUMERIC indexes).
    #[cfg(feature = "text-index")]
    pub numeric_fields: Vec<NumericFieldDef>,
    /// `field_name -> BTreeMap<OrderedFloat<f64>, RoaringBitmap<doc_id>>`.
    /// Outer key is the canonical declared field name. Inner BTreeMap yields
    /// O(log N) range scans via `BTreeMap::range`.
    #[cfg(feature = "text-index")]
    pub numeric_indexes: HashMap<
        Bytes,
        std::collections::BTreeMap<ordered_float::OrderedFloat<f64>, roaring::RoaringBitmap>,
    >,
    /// `doc_id -> [(numeric field index, parsed_value)]` entries currently
    /// indexed for that document. Used to revoke stale entries on per-field upsert.
    /// moon#1194: dense column of exact-size slices (16 B slot + 16 B/value).
    #[cfg(feature = "text-index")]
    pub doc_numeric_entries: DocSlices<NumericEntry>,

    /// Logical database this index was created in (WS5a db-scoped indexes —
    /// mirrors `IndexMeta::db_index` in `src/vector/store.rs`). Defaults to
    /// `0`: `TextStore::create_index` does not yet receive the connection's
    /// selected db (see `.planning/v0.6.0-release/WS5A-NOTES.md` gap
    /// report), so every text index is currently tagged db 0 —
    /// behavior-preserving with pre-WS5a global semantics.
    pub db_index: u8,
    /// Every schema field in declared order, vector fields included; empty for
    /// an index restored from an older sidecar. FT.INFO lists fields by it.
    pub field_order: Vec<Bytes>,
    /// How an `ON JSON` index reads a document; `None` for an index of hashes.
    pub json: Option<std::sync::Arc<crate::json::schema::JsonSchema>>,
    /// Created with `STOPWORDS 0`: every word is indexed.
    pub no_stop_words: bool,

    /// K4 (P0 fix): O(1) cached total for every `resident_bytes()`
    /// contributor EXCEPT `field_postings`/`field_term_dicts` (those already
    /// carry their own O(field_count) cached totals). Covers per-document
    /// bookkeeping (`doc_field_lengths`, `key_hash_to_doc_id`,
    /// `doc_id_to_key`, MVCC LSN maps) plus TAG/NUMERIC/FST sidecar
    /// contributions. Maintained incrementally by the `charge_*`/`revoke_*`
    /// helpers below at every mutation site -- never recomputed by a walk.
    /// See `resident_bytes_ground_truth` (`#[cfg(test)]`) for the equivalent
    /// full-walk formula this field must always match.
    resident_bytes_extra: usize,

    /// Kernel M4 (task #50): set to `true` when this index's term
    /// dictionaries (and, where present, FST maps) were reconstructed from
    /// the `.tfst` sidecar on boot instead of rebuilt from scratch by the
    /// keyspace rescan. Surfaced additively via `FT.INFO` so operators can
    /// see when the fast-boot path was actually taken vs silently falling
    /// back to a full rescan (missing/stale/corrupt sidecar).
    pub recovered_from_sidecar: bool,

    /// Per-document content checksum (`content_checksum` over the schema
    /// fields as they were indexed) — the `.tpost` validity stamp, mirroring
    /// the vector plane's `key_hash_to_vec_checksum`. Absent for docs indexed
    /// by a path that did not record one (treated as "changed" on reconcile).
    pub doc_id_to_content_checksum: DocU64s,
    /// Bumped by every mutator; `persisted_seq` trails it. Dirty when they
    /// differ. Both start at 0 so a fresh empty index is clean.
    mutation_seq: u64,
    persisted_seq: u64,
    /// Duty-cycle state for `TextStore::persist_dirty_postings`.
    ///
    /// Read only by the 1 s `text_postings_tick`, which is `text-index`-gated,
    /// so on a build without that feature nothing ever consults these. They are
    /// still written by the constructor, so the fields must exist; the allow is
    /// scoped to the configuration where they are genuinely unread.
    #[cfg_attr(not(feature = "text-index"), allow(dead_code))]
    last_encode_at: Option<std::time::Instant>,
    #[cfg_attr(not(feature = "text-index"), allow(dead_code))]
    last_encode_cost: std::time::Duration,
}

impl TextIndex {
    /// Create a new TextIndex for the given schema.
    ///
    /// Creates one AnalyzerPipeline, PostingStore, FieldStats, and
    /// TermDictionary per TEXT field. Analyzers use English stemming
    /// unless the field has `nostem: true`.
    #[cfg(feature = "text-index")]
    pub fn new(
        name: Bytes,
        key_prefixes: Vec<Bytes>,
        text_fields: Vec<TextFieldDef>,
        bm25_config: BM25Config,
    ) -> Self {
        let field_count = text_fields.len();
        let mut field_analyzers = Vec::with_capacity(field_count);
        let mut field_postings = Vec::with_capacity(field_count);
        let mut field_stats = Vec::with_capacity(field_count);
        let mut field_term_dicts = Vec::with_capacity(field_count);

        for field in &text_fields {
            field_analyzers.push(AnalyzerPipeline::new(
                rust_stemmers::Algorithm::English,
                field.nostem,
            ));
            field_postings.push(PostingStore::new());
            field_stats.push(FieldStats::new());
            field_term_dicts.push(TermDictionary::new());
        }

        Self {
            name,
            key_prefixes,
            text_fields,
            bm25_config,
            field_analyzers,
            field_postings,
            field_stats,
            field_term_dicts,
            #[cfg(feature = "text-index")]
            fst_maps: (0..field_count).map(|_| None).collect(),
            doc_field_lengths: DocLengths::new(field_count),
            key_hash_to_doc_id: HashMap::new(),
            doc_id_to_key: DocKeys::new(),
            next_doc_id: 0,
            free_doc_ids: roaring::RoaringBitmap::new(),
            doc_id_to_insert_lsn: DocU64s::new(),
            doc_id_to_delete_lsn: HashMap::new(),
            #[cfg(feature = "text-index")]
            tag_fields: Vec::new(),
            #[cfg(feature = "text-index")]
            tag_indexes: HashMap::new(),
            #[cfg(feature = "text-index")]
            doc_tag_entries: DocSlices::new(),
            #[cfg(feature = "text-index")]
            numeric_fields: Vec::new(),
            #[cfg(feature = "text-index")]
            numeric_indexes: HashMap::new(),
            #[cfg(feature = "text-index")]
            doc_numeric_entries: DocSlices::new(),
            db_index: 0,
            field_order: Vec::new(),
            json: None,
            no_stop_words: false,
            resident_bytes_extra: 0,
            recovered_from_sidecar: false,
            doc_id_to_content_checksum: DocU64s::new(),
            mutation_seq: 0,
            persisted_seq: 0,
            last_encode_at: None,
            last_encode_cost: std::time::Duration::ZERO,
        }
    }

    /// Apply `STOPWORDS 0`. Call before the first document.
    #[cfg(feature = "text-index")]
    pub fn set_no_stop_words(&mut self, yes: bool) {
        self.no_stop_words = yes;
        if yes {
            for analyzer in &mut self.field_analyzers {
                analyzer.keep_stop_words();
            }
        }
    }

    /// Rebuild an EMPTY index from its persisted (or replicated) definition —
    /// the one constructor every restore path shares, so TAG/NUMERIC fields
    /// cannot be forgotten by one of them again.
    #[cfg(feature = "text-index")]
    pub fn from_meta(meta: &TextIndexMeta) -> Self {
        let mut idx = Self::new_with_schema(
            meta.name.clone(),
            meta.key_prefixes.clone(),
            meta.text_fields.clone(),
            meta.tag_fields.clone(),
            meta.numeric_fields.clone(),
            meta.bm25_config,
        );
        // WS5a: carry the persisted db_index forward so a restart doesn't
        // silently re-home a restored text index to db 0.
        idx.db_index = meta.db_index;
        idx.field_order = meta.field_order.clone();
        idx.json = meta.json.clone();
        idx.set_no_stop_words(meta.no_stop_words);
        idx
    }

    /// Create a TextIndex with an explicit TAG + NUMERIC schema (Plan 152-06 / 07).
    ///
    /// This is the constructor used by `FT.CREATE` when the parsed schema
    /// includes TAG or NUMERIC fields. Text-only callers continue to use
    /// `new()` — the signature for `new()` is unchanged, so the 33 existing
    /// call sites compile untouched.
    ///
    /// The outer `tag_indexes` / `numeric_indexes` maps are seeded with one
    /// empty inner map / btree per declared TAG / NUMERIC field so
    /// `search_tag` / `search_numeric_range` on never-inserted fields returns
    /// empty-but-present rather than missing-key (determinism).
    #[cfg(feature = "text-index")]
    pub fn new_with_schema(
        name: Bytes,
        key_prefixes: Vec<Bytes>,
        text_fields: Vec<TextFieldDef>,
        tag_fields: Vec<TagFieldDef>,
        numeric_fields: Vec<NumericFieldDef>,
        bm25_config: BM25Config,
    ) -> Self {
        let mut idx = Self::new(name, key_prefixes, text_fields, bm25_config);
        // K4 (P0 fix): the outer per-field entry is seeded here (empty inner
        // map/btree) so `search_tag`/`search_numeric_range` on a
        // never-inserted field returns empty-but-present rather than
        // missing-key. `resident_bytes_ground_truth` walks `tag_indexes`/
        // `numeric_indexes` regardless of whether the inner container is
        // empty, so this seeding must be charged too -- otherwise every
        // schema-declared TAG/NUMERIC field undercounts by one field entry.
        for tag_def in &tag_fields {
            let is_new = !idx.tag_indexes.contains_key(&tag_def.field_name);
            idx.tag_indexes
                .entry(tag_def.field_name.clone())
                .or_default();
            if is_new {
                idx.resident_bytes_extra += tag_def.field_name.len() + MAP_ENTRY_OVERHEAD;
            }
        }
        idx.tag_fields = tag_fields;
        for num_def in &numeric_fields {
            let is_new = !idx.numeric_indexes.contains_key(&num_def.field_name);
            idx.numeric_indexes
                .entry(num_def.field_name.clone())
                .or_default();
            if is_new {
                idx.resident_bytes_extra += num_def.field_name.len() + MAP_ENTRY_OVERHEAD;
            }
        }
        idx.numeric_fields = numeric_fields;
        idx
    }

    /// Allocate (or fetch) the internal doc_id for this key_hash.
    ///
    /// Shared by `index_document`, `tag_index_document`, and (Plan 07)
    /// `numeric_index_document` so doc_ids are stable regardless of which
    /// method sees a key first. Removes the implicit ordering dependency
    /// that existed when each method managed `next_doc_id` independently
    /// (Blocker 7).
    #[cfg(feature = "text-index")]
    pub(crate) fn ensure_doc_id(&mut self, key_hash: u64, key: &[u8]) -> u32 {
        if let Some(&id) = self.key_hash_to_doc_id.get(&key_hash) {
            return id;
        }
        let id = self.alloc_doc_id();
        self.key_hash_to_doc_id.insert(key_hash, id);
        self.doc_id_to_key.insert(id, Bytes::copy_from_slice(key));
        self.charge_new_doc_key(key.len());
        id
    }

    /// The id for a genuinely NEW document: the smallest freed id, else `next_doc_id`.
    ///
    /// Reuse is safe because `remove_doc_by_doc_id` clears EVERY structure keyed by the id before
    /// it becomes free — postings (via the doc→terms reverse map), field lengths, key and key-hash
    /// entry, insert/delete LSNs, content checksum, TAG/NUMERIC entries and bitmaps — so the new
    /// document starts from exactly the state a never-used id has. Nothing outside the index holds
    /// a doc_id across commands (results carry keys; DFS carries df/N, not ids). Tie order between
    /// equal scores is `doc_id ASC`, as before; a reused id simply sorts where its number is.
    fn alloc_doc_id(&mut self) -> u32 {
        if let Some(id) = self.free_doc_ids.min() {
            self.free_doc_ids.remove(id);
            return id;
        }
        let id = self.next_doc_id;
        self.next_doc_id += 1;
        id
    }

    /// Return `doc_id` (already cleared from every structure, key included) to the free set. When
    /// it was the highest live id, `next_doc_id` drops to one past the new highest one, the free
    /// ids above it are forgotten, and the dense columns are cut back — so an index emptied by
    /// `FT.INVALIDATE_RANGE` gives its column memory back.
    fn release_doc_id(&mut self, doc_id: u32) {
        if doc_id.saturating_add(1) < self.next_doc_id {
            self.free_doc_ids.insert(doc_id);
            return;
        }
        let top = self.doc_id_to_key.live().max().map_or(0, |m| m + 1);
        self.free_doc_ids.remove_range(top..);
        self.next_doc_id = top;
        self.doc_id_to_key.truncate(top);
        self.doc_field_lengths.truncate(top);
        self.doc_id_to_insert_lsn.truncate(top);
        self.doc_id_to_content_checksum.truncate(top);
        #[cfg(feature = "text-index")]
        {
            self.doc_tag_entries.truncate(top);
            self.doc_numeric_entries.truncate(top);
        }
    }

    /// Ids below `next_doc_id` that no document holds (`[0, next_doc_id) \ live`).
    #[must_use]
    pub fn free_doc_ids(&self) -> &roaring::RoaringBitmap {
        &self.free_doc_ids
    }

    /// K4 (P0 fix): charge the bookkeeping cost of a genuinely NEW document
    /// entering `key_hash_to_doc_id` + `doc_id_to_key`. Callers gate this on
    /// "doc_id was just newly assigned" (never on an upsert of an existing
    /// key, since `HashMap::insert` on the same key is a same-size
    /// overwrite) so the charge fires exactly once per doc_id -- matching
    /// `remove_doc_by_doc_id`'s single unconditional uncharge, which reads
    /// the exact removed key length back from `doc_id_to_key.remove()`.
    fn charge_new_doc_key(&mut self, key_len: usize) {
        self.resident_bytes_extra += Self::doc_key_entry_cost(key_len);
    }

    /// Symmetric uncharge for [`Self::charge_new_doc_key`], called from
    /// `remove_doc_by_doc_id` with the exact key length of the removed
    /// entry. Sharing `doc_key_entry_cost` between charge and uncharge
    /// removes the risk of the two formulas drifting apart.
    fn uncharge_doc_key(&mut self, key_len: usize) {
        self.resident_bytes_extra = self
            .resident_bytes_extra
            .saturating_sub(Self::doc_key_entry_cost(key_len));
    }

    /// The `key_hash_to_doc_id` entry plus the key's bytes. The key's
    /// `doc_id_to_key` slot is billed with the column (`columns_footprint`).
    fn doc_key_entry_cost(key_len: usize) -> usize {
        std::mem::size_of::<u64>()
            + std::mem::size_of::<u32>()
            + MAP_ENTRY_OVERHEAD // key_hash_to_doc_id entry
            + key_len
    }

    /// Exact bytes of the dense per-document columns (`capacity × slot size`,
    /// moon#1194) — O(1), so `resident_bytes()` stays O(1). Per-doc heap
    /// contents (key bytes, TAG/NUMERIC entry slices) are billed incrementally
    /// in `resident_bytes_extra`.
    fn columns_footprint(&self) -> usize {
        // The free-id bitmap: ≤ 2 B per free id (roaring array containers; a bitmap container is
        // 1 bit per id). O(1) — the live count is the key-hash map's length.
        let free_ids =
            2 * (self.next_doc_id as usize).saturating_sub(self.key_hash_to_doc_id.len());
        let base = self.doc_id_to_key.footprint()
            + self.doc_field_lengths.footprint()
            + self.doc_id_to_insert_lsn.footprint()
            + self.doc_id_to_content_checksum.footprint()
            + free_ids;
        #[cfg(feature = "text-index")]
        let base = base + self.doc_tag_entries.footprint() + self.doc_numeric_entries.footprint();
        base
    }

    /// Return `true` if a document is visible at the requested `as_of_lsn`
    /// snapshot. `as_of_lsn == 0` always returns `true` (no temporal filter,
    /// backwards-compatible with pre-v0.1.10 callers).
    ///
    /// Visibility rule (mirrors the vector-store MVCC filter):
    ///
    /// ```text
    /// insert_lsn <= as_of_lsn  AND  (delete_lsn == 0 OR delete_lsn > as_of_lsn)
    /// ```
    ///
    /// Documents with no recorded `insert_lsn` (empty map entry) are treated
    /// as pre-MVCC and always visible — prevents false-negatives on the 22+
    /// call sites in unit tests that construct docs via `index_document`
    /// without an LSN.
    #[inline]
    pub fn is_doc_visible_at(&self, doc_id: u32, as_of_lsn: u64) -> bool {
        if as_of_lsn == 0 {
            return true;
        }
        let insert_lsn = self.doc_id_to_insert_lsn.get(&doc_id).copied().unwrap_or(0);
        // Pre-MVCC docs (insert_lsn == 0) are always visible in historical snapshots.
        if insert_lsn != 0 && insert_lsn > as_of_lsn {
            return false;
        }
        let delete_lsn = self.doc_id_to_delete_lsn.get(&doc_id).copied().unwrap_or(0);
        delete_lsn == 0 || delete_lsn > as_of_lsn
    }

    // ── `.tpost` persistence support ─────────────────────────────────────
    //
    // Design and contract: `docs/internal/text-postings-persistence.md`.

    #[inline]
    fn mark_dirty(&mut self) {
        self.mutation_seq = self.mutation_seq.wrapping_add(1);
    }

    /// Something changed since the last encode (or the index was never encoded).
    #[inline]
    #[must_use]
    pub fn is_dirty(&self) -> bool {
        self.mutation_seq != self.persisted_seq
    }

    #[inline]
    #[must_use]
    pub fn next_doc_id(&self) -> u32 {
        self.next_doc_id
    }

    /// Everything a query's answer depends on that is fixed at `FT.CREATE`
    /// time. Stored in the `.tpost` header; a mismatch means the definition
    /// changed under the file and the whole index is rebuilt.
    #[must_use]
    pub fn schema_hash(&self) -> u64 {
        use xxhash_rust::xxh64::Xxh64;
        let mut h = Xxh64::new(0);
        h.update(b"moon-tpost-schema-v1");
        h.update(&(self.name.len() as u32).to_le_bytes());
        h.update(&self.name);
        h.update(&[self.db_index]);
        h.update(&(self.key_prefixes.len() as u32).to_le_bytes());
        for p in &self.key_prefixes {
            h.update(&(p.len() as u32).to_le_bytes());
            h.update(p);
        }
        h.update(&self.bm25_config.k1.to_bits().to_le_bytes());
        h.update(&self.bm25_config.b.to_bits().to_le_bytes());
        h.update(&(self.text_fields.len() as u32).to_le_bytes());
        for f in &self.text_fields {
            h.update(&(f.field_name.len() as u32).to_le_bytes());
            h.update(&f.field_name);
            h.update(&f.weight.to_bits().to_le_bytes());
            h.update(&[f.nostem as u8, f.sortable as u8, f.noindex as u8]);
        }
        #[cfg(feature = "text-index")]
        {
            h.update(&(self.tag_fields.len() as u32).to_le_bytes());
            for t in &self.tag_fields {
                h.update(&(t.field_name.len() as u32).to_le_bytes());
                h.update(&t.field_name);
                h.update(&[
                    t.separator,
                    t.case_sensitive as u8,
                    t.sortable as u8,
                    t.noindex as u8,
                ]);
            }
            h.update(&(self.numeric_fields.len() as u32).to_le_bytes());
            for n in &self.numeric_fields {
                h.update(&(n.field_name.len() as u32).to_le_bytes());
                h.update(&n.field_name);
                h.update(&[n.sortable as u8, n.noindex as u8]);
            }
        }
        // How text becomes terms. Change it with the analyzer: a file built by
        // another one holds terms that a query no longer asks for.
        if !self.text_fields.is_empty() {
            h.update(b"analyzer-2");
        }
        // Only where set, so that files of older indexes stay valid.
        if self.no_stop_words {
            h.update(b"no-stop-words");
        }
        if let Some(schema) = &self.json {
            h.update(b"json");
            for f in &schema.fields {
                h.update(&(f.source.len() as u32).to_le_bytes());
                h.update(&f.source);
            }
        }
        h.digest()
    }

    /// Whether the schema declares any of `fields`.
    fn declares_any(&self, fields: &[Bytes]) -> bool {
        let named = |name: &Bytes| fields.iter().any(|f| f.eq_ignore_ascii_case(name));
        let text = self.text_fields.iter().any(|f| named(&f.field_name));
        #[cfg(feature = "text-index")]
        let text = text
            || self.tag_fields.iter().any(|f| named(&f.field_name))
            || self.numeric_fields.iter().any(|f| named(&f.field_name));
        text
    }

    /// The per-document validity stamp: xxh64 over the values of every
    /// schema field (TEXT, then TAG, then NUMERIC, in schema order) present
    /// in `args`, with an explicit absent marker per missing field.
    ///
    /// Called with the SAME field/value frames at index time
    /// (`record_content_checksum`) and, at boot, over the live hash
    /// (`TextRecoveryState::reconcile`). Equal ⇒ the postings were built from
    /// exactly these values. A partial `HSET`, an `HDEL`, or an extra schema
    /// field written later all change it, so the doc is re-indexed from the
    /// full hash — what a rebuild would have done. Never 0 (0 = "unknown").
    #[must_use]
    pub fn content_checksum(&self, args: &[crate::protocol::Frame]) -> u64 {
        use xxhash_rust::xxh64::Xxh64;
        let mut h = Xxh64::new(0);
        h.update(b"moon-tpost-doc-v1");
        let mut feed = |section: u8, ordinal: usize, name: &[u8]| match find_field_value(args, name)
        {
            Some(v) => {
                h.update(&[section, 1]);
                h.update(&(ordinal as u32).to_le_bytes());
                h.update(&(v.len() as u32).to_le_bytes());
                h.update(v);
            }
            None => {
                h.update(&[section, 0]);
                h.update(&(ordinal as u32).to_le_bytes());
            }
        };
        for (i, f) in self.text_fields.iter().enumerate() {
            feed(1, i, &f.field_name);
        }
        #[cfg(feature = "text-index")]
        {
            for (i, t) in self.tag_fields.iter().enumerate() {
                feed(2, i, &t.field_name);
            }
            for (i, n) in self.numeric_fields.iter().enumerate() {
                feed(3, i, &n.field_name);
            }
        }
        h.digest().max(1)
    }

    /// Stamp the doc for `key_hash` with `content_checksum(args)`. Call after
    /// the text/tag/numeric indexing of the same `args`; a no-op for a key the
    /// index does not track.
    ///
    /// A partial write keeps what the fields it does not name had indexed. The
    /// stamp would then vouch for `args` alone, and a boot that finds a hash of
    /// just those fields would keep the rest, deleted or not. Such a document
    /// gets no stamp: the boot derives it again.
    pub fn record_content_checksum(&mut self, key_hash: u64, args: &[crate::protocol::Frame]) {
        let Some(&doc_id) = self.key_hash_to_doc_id.get(&key_hash) else {
            return;
        };
        let sum = if self.holds_unnamed_field(doc_id, args) {
            0 // "unknown": clears the stamp
        } else {
            self.content_checksum(args)
        };
        self.doc_id_to_content_checksum.insert(doc_id, sum);
        self.mark_dirty();
    }

    /// Whether `doc_id` has anything indexed under a field `args` do not name.
    fn holds_unnamed_field(&self, doc_id: u32, args: &[crate::protocol::Frame]) -> bool {
        let unnamed = |name: &[u8]| find_field_value(args, name).is_none();
        let text = self
            .text_fields
            .iter()
            .enumerate()
            .any(|(i, f)| self.doc_field_lengths.get(doc_id, i) > 0 && unnamed(&f.field_name));
        #[cfg(feature = "text-index")]
        let text =
            text || self.doc_tag_entries.get(doc_id).is_some_and(|entries| {
                entries.iter().any(|(fi, _)| {
                    let field = self.tag_fields.get(*fi as usize);
                    field.is_none_or(|f| unnamed(&f.field_name))
                })
            }) || self.doc_numeric_entries.get(doc_id).is_some_and(|entries| {
                entries.iter().any(|(fi, _)| {
                    let field = self.numeric_fields.get(*fi as usize);
                    field.is_none_or(|f| unnamed(&f.field_name))
                })
            });
        text
    }

    /// Stored stamp for a tracked key, if any.
    #[must_use]
    pub fn stored_content_checksum(&self, key_hash: u64) -> Option<u64> {
        let doc_id = self.key_hash_to_doc_id.get(&key_hash)?;
        self.doc_id_to_content_checksum.get(doc_id).copied()
    }

    /// `field_stats` from first principles: `num_docs` = docs with terms in
    /// the field and `total_field_length` = Σ per-doc lengths, which is what
    /// `index_document` and `remove_doc_by_doc_id` keep incrementally.
    pub fn recompute_field_stats(&mut self) {
        for (f, stats) in self.field_stats.iter_mut().enumerate() {
            stats.num_docs = self.doc_field_lengths.count_nonzero(f);
            stats.total_field_length = self.doc_field_lengths.sum_field(f);
        }
    }

    /// Install a decoded `.tpost` into this EMPTY index. All-or-nothing:
    /// every piece is built into locals and validated against the live
    /// schema before anything is assigned; `Err` leaves `self` untouched so
    /// the caller can take the rebuild path.
    #[cfg(feature = "text-index")]
    pub fn install_recovered(
        &mut self,
        p: crate::text::postings_persist::PersistedTextIndex,
    ) -> Result<(), &'static str> {
        if !self.doc_id_to_key.is_empty() || self.next_doc_id != 0 {
            return Err("index is not empty");
        }
        if p.schema_hash != self.schema_hash() {
            return Err("schema hash mismatch");
        }
        if p.name != self.name || p.db_index != self.db_index {
            return Err("name or db mismatch");
        }
        if p.fields.len() != self.text_fields.len() {
            return Err("text field count mismatch");
        }
        if p.docs
            .iter()
            .any(|d| d.field_lengths.len() != self.text_fields.len())
        {
            return Err("doc field_lengths length mismatch");
        }

        let mut dicts = Vec::with_capacity(p.fields.len());
        let mut stores = Vec::with_capacity(p.fields.len());
        let mut fsts: Vec<Option<fst::Map<Vec<u8>>>> = Vec::with_capacity(p.fields.len());
        for (f, field) in p.fields.into_iter().enumerate() {
            let dict =
                TermDictionary::from_pairs(field.terms, field.next_id, field.fst_high_water_mark)
                    .ok_or("term dictionary invariants")?;
            let store =
                PostingStore::from_lists(field.postings).ok_or("posting store invariants")?;
            let fst = match field.fst_bytes {
                Some(bytes) => match fst::Map::new(bytes) {
                    Ok(map) => Some(map),
                    Err(e) => {
                        // Same policy as the `.tfst` loader: the FST is an
                        // accelerator, the dictionary is the truth.
                        tracing::warn!(
                            "text index {}[{}]: persisted FST failed to parse, continuing without it: {}",
                            String::from_utf8_lossy(&self.name),
                            f,
                            e
                        );
                        None
                    }
                },
                None => None,
            };
            dicts.push(dict);
            stores.push(store);
            fsts.push(fst);
        }
        for (doc_id, entries) in &p.tag_docs {
            let _ = doc_id;
            if entries
                .iter()
                .any(|(field, _)| !self.tag_fields.iter().any(|t| t.field_name == *field))
            {
                return Err("tag entry for a field not in the schema");
            }
        }
        for (doc_id, entries) in &p.numeric_docs {
            let _ = doc_id;
            if entries
                .iter()
                .any(|(field, _)| !self.numeric_fields.iter().any(|n| n.field_name == *field))
            {
                return Err("numeric entry for a field not in the schema");
            }
        }

        // The columns below get one slot per id up to the highest loaded one: refuse sparse ids
        // (`decode` already did; this guards a hand-built `PersistedTextIndex`), so install
        // allocates O(doc count), never O(a claimed id).
        let top = p
            .docs
            .iter()
            .map(|d| d.doc_id.saturating_add(1))
            .max()
            .unwrap_or(0);
        if !crate::text::postings_persist::doc_ids_dense_enough(
            top.max(p.next_doc_id),
            p.docs.len(),
        ) {
            return Err("doc ids too sparse");
        }

        // Validated — assign. `next_doc_id` is normalised to one past the highest loaded id and
        // every id below it that no document holds is free (a file written before freed ids were
        // reused may carry a higher counter and holes).
        let mut free = roaring::RoaringBitmap::new();
        free.insert_range(0..top);
        for d in &p.docs {
            free.remove(d.doc_id);
        }
        self.next_doc_id = top;
        self.free_doc_ids = free;
        for d in p.docs {
            let key_hash = xxhash_rust::xxh64::xxh64(&d.key, 0);
            self.key_hash_to_doc_id.insert(key_hash, d.doc_id);
            self.charge_new_doc_key(d.key.len());
            self.doc_id_to_key.insert(d.doc_id, d.key);
            self.doc_field_lengths.set(d.doc_id, &d.field_lengths);
            self.set_doc_insert_lsn(d.doc_id, d.insert_lsn);
            if d.content_checksum != 0 {
                self.doc_id_to_content_checksum
                    .insert(d.doc_id, d.content_checksum);
            }
        }
        self.field_term_dicts = dicts;
        self.field_postings = stores;
        for (f, fst) in fsts.into_iter().enumerate() {
            self.set_fst_map(f, fst);
        }
        for (doc_id, entries) in p.tag_docs {
            let mut next: Vec<TagEntry> = Vec::with_capacity(entries.len());
            for (field, value) in entries {
                // Validated above: every field is in the schema.
                let Some(fi) = self.tag_fields.iter().position(|t| t.field_name == field) else {
                    continue;
                };
                let stored = self.tag_bitmap_insert(&field, &value, doc_id);
                next.push((fi as u32, stored));
            }
            self.resident_bytes_extra += Self::tag_entries_cost(&next);
            self.doc_tag_entries.set(doc_id, next);
        }
        for (doc_id, entries) in p.numeric_docs {
            let mut next: Vec<NumericEntry> = Vec::with_capacity(entries.len());
            for (field, value) in entries {
                let Some(fi) = self
                    .numeric_fields
                    .iter()
                    .position(|n| n.field_name == field)
                else {
                    continue;
                };
                let of = ordered_float::OrderedFloat(value);
                if self.numeric_bitmap_insert(&field, of, doc_id) {
                    next.push((fi as u32, of));
                }
            }
            if !next.is_empty() {
                self.resident_bytes_extra += Self::numeric_entries_cost(&next);
                self.doc_numeric_entries.set(doc_id, next);
            }
        }
        self.recompute_field_stats();
        self.recovered_from_sidecar = true;
        // Freshly loaded == freshly persisted.
        self.persisted_seq = self.mutation_seq;
        Ok(())
    }

    /// Encode this index for `.tpost` and mark it clean. Returns the bytes
    /// and how long the encode took (feeds the duty cycle).
    #[cfg(feature = "text-index")]
    pub fn encode_for_persist(&mut self, now: std::time::Instant) -> Vec<u8> {
        let bytes = crate::text::postings_persist::encode_index(self);
        self.persisted_seq = self.mutation_seq;
        self.last_encode_cost = now.elapsed();
        self.last_encode_at = Some(now);
        bytes
    }

    /// Duty-cycle gate for the periodic flush: an index that took `c` to
    /// encode is not encoded again within `max(1 s, 100 × c)` — 1 % of the
    /// shard thread at most, however big the index. Shutdown bypasses this.
    #[cfg(feature = "text-index")]
    #[must_use]
    pub fn persist_due(&self, now: std::time::Instant) -> bool {
        if !self.is_dirty() {
            return false;
        }
        match self.last_encode_at {
            None => true,
            Some(at) => {
                let min_gap = (self.last_encode_cost * 100).max(std::time::Duration::from_secs(1));
                now.saturating_duration_since(at) >= min_gap
            }
        }
    }

    /// Record the insertion LSN for a doc_id after `index_document` allocates it.
    /// Callers on the auto-index path (src/shard/spsc_handler.rs) pass the same
    /// monotonic LSN they allocate for the paired vector-field MVCC row so
    /// AS_OF queries stay consistent across vector and text streams.
    #[inline]
    pub fn set_doc_insert_lsn(&mut self, doc_id: u32, lsn: u64) {
        if lsn != 0 {
            // Dense column: billed by capacity (`columns_footprint`).
            self.doc_id_to_insert_lsn.insert(doc_id, lsn);
        }
    }

    /// LSN-aware variant of [`Self::index_document`] — returns the assigned or
    /// reused doc_id AND records `insert_lsn` so AS_OF queries exclude the doc
    /// from pre-insert snapshots.
    ///
    /// `insert_lsn == 0` is a pre-MVCC fallback (e.g., non-HSET indexing paths
    /// or unit tests) and leaves the doc always-visible.
    pub fn index_document_with_lsn(
        &mut self,
        key_hash: u64,
        key: &[u8],
        args: &[crate::protocol::Frame],
        insert_lsn: u64,
    ) -> u32 {
        let mut cache = AnalysisCache::new();
        self.index_document_with_lsn_shared(key_hash, key, args, insert_lsn, &mut cache)
    }

    /// [`index_document_with_lsn`](Self::index_document_with_lsn) reading
    /// field analyses from — and leaving them in — `cache`, so the vector
    /// payload index for the same HSET does not analyze the same values
    /// again (moon#885).
    pub fn index_document_with_lsn_shared(
        &mut self,
        key_hash: u64,
        key: &[u8],
        args: &[crate::protocol::Frame],
        insert_lsn: u64,
        cache: &mut AnalysisCache,
    ) -> u32 {
        self.index_document_shared(key_hash, key, args, cache);
        let doc_id = *self
            .key_hash_to_doc_id
            .get(&key_hash)
            .expect("index_document populated key_hash_to_doc_id");
        self.set_doc_insert_lsn(doc_id, insert_lsn);
        doc_id
    }

    /// Index a document from HSET args.
    ///
    /// On an already indexed key this replaces the fields `args` names and
    /// keeps every other, as `HSET` does to the hash (and as
    /// `tag_index_document` / `numeric_index_document` do). Replaced fields'
    /// lengths are subtracted from field_stats first (prevents avgdl drift per
    /// Pitfall 2). A caller holding the WHOLE new value removes the document
    /// first.
    ///
    /// # Arguments
    /// * `key_hash` - xxh64 hash of the Redis key
    /// * `key` - Raw Redis key bytes
    /// * `args` - HSET arguments: [field1, value1, field2, value2, ...]
    pub fn index_document(&mut self, key_hash: u64, key: &[u8], args: &[crate::protocol::Frame]) {
        let mut cache = AnalysisCache::new();
        self.index_document_shared(key_hash, key, args, &mut cache);
    }

    /// [`index_document`](Self::index_document) with a shared
    /// [`AnalysisCache`]: each TEXT field's value is normalized and
    /// segmented once per HSET across the text plane and the vector payload
    /// index, and an English-stemmed field leaves its stems behind for the
    /// payload index to reuse.
    pub fn index_document_shared(
        &mut self,
        key_hash: u64,
        key: &[u8],
        args: &[crate::protocol::Frame],
        cache: &mut AnalysisCache,
    ) {
        #[cfg(not(feature = "text-index"))]
        let _ = &cache;
        let is_upsert = self.key_hash_to_doc_id.contains_key(&key_hash);
        let doc_id = if let Some(&existing_id) = self.key_hash_to_doc_id.get(&key_hash) {
            // Upsert: reuse existing doc_id
            // Remove old postings and adjust stats
            for field_idx in 0..self.text_fields.len() {
                if self.text_fields[field_idx].noindex
                    || find_field_bytes(args, &self.text_fields[field_idx].field_name).is_none()
                {
                    continue;
                }
                // Remove old postings for this doc
                self.field_postings[field_idx].remove_doc(existing_id);
                // Subtract old field length from stats
                let old_len = u64::from(self.doc_field_lengths.get(existing_id, field_idx));
                self.field_stats[field_idx].total_field_length = self.field_stats[field_idx]
                    .total_field_length
                    .saturating_sub(old_len);
            }
            existing_id
        } else {
            self.alloc_doc_id()
        };

        // Store key mapping. K4 (P0 fix): the bookkeeping charge fires only
        // on a genuinely new doc_id (`!is_upsert`) -- on upsert, both inserts
        // below overwrite the SAME key_hash/doc_id with byte-size-identical
        // content (same key, same doc_id), so charging again would double-count.
        self.key_hash_to_doc_id.insert(key_hash, doc_id);
        self.doc_id_to_key
            .insert(doc_id, Bytes::copy_from_slice(key));
        if !is_upsert {
            self.charge_new_doc_key(key.len());
        }

        // Initialize field lengths for this document
        let field_count = self.text_fields.len();
        let mut field_lengths: smallvec::SmallVec<[u32; 8]> =
            smallvec::smallvec![0u32; field_count];
        if is_upsert {
            for (field_idx, len) in field_lengths.iter_mut().enumerate() {
                *len = self.doc_field_lengths.get(doc_id, field_idx);
            }
        }

        // Index each TEXT field
        for field_idx in 0..field_count {
            if self.text_fields[field_idx].noindex {
                continue;
            }

            // Find field value in HSET args (pairwise: field_name, value, field_name, value, ...)
            let field_name = &self.text_fields[field_idx].field_name;
            let Some(value_bytes) = find_field_bytes(args, field_name) else {
                continue;
            };
            // What the field counted for before; a value skipped below is empty.
            let old_len = std::mem::take(&mut field_lengths[field_idx]);
            if old_len > 0 {
                let stats = &mut self.field_stats[field_idx];
                stats.num_docs = stats.num_docs.saturating_sub(1);
            }

            // Tokenize through the shared analysis (non-UTF8 values skip, as before).
            #[cfg(feature = "text-index")]
            let tokens = {
                let Some(analysis) = cache.get_or_segment(value_bytes) else {
                    continue;
                };
                self.field_analyzers[field_idx].terms_from(analysis)
            };
            #[cfg(not(feature = "text-index"))]
            let tokens = {
                let Ok(text) = std::str::from_utf8(value_bytes) else {
                    continue;
                };
                self.field_analyzers[field_idx]
                    .tokenize_with_positions(text)
                    .into_iter()
                    .map(|(term, pos)| (std::borrow::Cow::<str>::Owned(term), pos))
                    .collect::<Vec<_>>()
            };
            let token_count = tokens.len() as u32;
            field_lengths[field_idx] = token_count;

            // Term ids in token order (a first occurrence assigns the id), then
            // ONE posting insert per distinct term carrying all its positions:
            // no `Vec` per token, no insert-then-extend (moon#884, moon#1220).
            // The stable sort keeps each term's positions in token order, so
            // the postings end up exactly as per-token appends left them.
            let mut occurrences: Vec<(u32, u32)> = Vec::with_capacity(tokens.len());
            for (term, position) in &tokens {
                let term_id = self.field_term_dicts[field_idx].get_or_insert(term);
                occurrences.push((term_id, *position));
            }
            occurrences.sort_by_key(|&(term_id, _)| term_id);
            let mut positions: Vec<u32> = Vec::with_capacity(occurrences.len());
            for group in occurrences.chunk_by(|a, b| a.0 == b.0) {
                positions.clear();
                positions.extend(group.iter().map(|&(_, p)| p));
                self.field_postings[field_idx].add_term_positions(group[0].0, doc_id, &positions);
            }

            // Update field stats
            if token_count > 0 {
                self.field_stats[field_idx].num_docs += 1;
            }
            self.field_stats[field_idx].total_field_length += token_count as u64;
        }

        // Dense column: billed by capacity (`columns_footprint`, moon#1194).
        self.doc_field_lengths.set(doc_id, &field_lengths);
        self.mark_dirty();
    }

    /// Search a specific field for query terms with BM25 scoring.
    ///
    /// Uses RoaringBitmap AND intersection for implicit AND semantics (per D-02):
    /// all query terms must appear in a document for it to be a candidate.
    ///
    /// `global_df` and `global_n` override local posting list stats when provided.
    /// These are injected by the DFS pre-pass coordinator for multi-shard global IDF
    /// accuracy (per D-04). When `None`, local field statistics are used (single-shard path).
    ///
    /// Returns results sorted descending by BM25 score (ties: ascending doc_id),
    /// truncated to `top_k`.
    ///
    /// moon#1191: one scoring pass over the candidates (intersected rarest
    /// posting first) with hoisted IDF and doc-ordered TF cursors, a bounded
    /// top-k selection, and keys cloned only for the returned results.
    pub fn search_field(
        &self,
        field_idx: usize,
        query_terms: &[String],
        global_df: Option<&HashMap<String, u32>>,
        global_n: Option<u32>,
        top_k: usize,
    ) -> Vec<TextSearchResult> {
        self.search_field_where(field_idx, query_terms, global_df, global_n, top_k, |_| true)
    }

    /// [`Self::search_field`] over the candidates `keep` accepts (AS_OF).
    fn search_field_where(
        &self,
        field_idx: usize,
        query_terms: &[String],
        global_df: Option<&HashMap<String, u32>>,
        global_n: Option<u32>,
        top_k: usize,
        keep: impl Fn(u32) -> bool,
    ) -> Vec<TextSearchResult> {
        // AND: an out-of-range field or any term missing from the dictionary /
        // postings matches nothing (RESEARCH Pitfall 1).
        match crate::text::score::FieldScorer::exact(
            self,
            field_idx,
            query_terms,
            global_df,
            global_n,
        ) {
            Some(field) => crate::text::score::top_k_for_field(self, field, top_k, keep),
            None => Vec::new(),
        }
    }

    /// `set` restricted to documents that resolve to a key (`doc_id_to_key`).
    #[must_use]
    pub fn restrict_to_live(&self, mut set: roaring::RoaringBitmap) -> roaring::RoaringBitmap {
        set &= self.doc_id_to_key.live();
        set
    }

    /// Every document that resolves to a key — the `*` (match-all) set.
    #[must_use]
    pub fn live_docs(&self) -> &roaring::RoaringBitmap {
        self.doc_id_to_key.live()
    }

    /// Token length of `doc_id`'s `field_idx` field (`0` when unknown).
    #[inline]
    #[must_use]
    pub fn doc_field_len(&self, doc_id: u32, field_idx: usize) -> u32 {
        self.doc_field_lengths.get(doc_id, field_idx)
    }

    /// Collect document frequency for each term + total N for the DFS pre-pass.
    ///
    /// Returns `(Vec<(term, df)>, N)` where:
    /// - `df` is the number of documents in this shard containing the term
    /// - `N` is `field_stats[field_idx].num_docs` (total docs with this field on this shard)
    ///
    /// Used by the DFS Phase 1 scatter to aggregate global IDF weights before
    /// executing the actual search in Phase 2 (per D-04).
    pub fn doc_freq_for_terms(
        &self,
        field_idx: usize,
        terms: &[String],
    ) -> (Vec<(String, u32)>, u32) {
        if field_idx >= self.field_postings.len() {
            return (Vec::new(), 0);
        }

        let n = self.field_stats[field_idx].num_docs;
        let mut result = Vec::with_capacity(terms.len());

        for term in terms {
            let df = match self.field_term_dicts[field_idx].get(term) {
                Some(term_id) => self.field_postings[field_idx].doc_freq(term_id),
                None => 0,
            };
            result.push((term.clone(), df));
        }

        (result, n)
    }

    /// Build FST maps for all fields from current TermDictionary contents.
    ///
    /// Called at FT.COMPACT time. Replaces any existing FST maps atomically (D-14).
    /// After build, updates `fst_high_water_mark` so post-compaction terms can be
    /// identified for dual-path expansion (D-12).
    ///
    /// Build failures are logged as warnings but do not abort — FST is an
    /// acceleration structure; its absence only affects fuzzy/prefix queries.
    #[cfg(feature = "text-index")]
    pub fn build_fst(&mut self) {
        self.mark_dirty();
        for field_idx in 0..self.field_term_dicts.len() {
            match crate::text::fst_dict::build_fst_from_term_dict(&self.field_term_dicts[field_idx])
            {
                Ok(bytes) => match fst::Map::new(bytes) {
                    Ok(map) => {
                        self.set_fst_map(field_idx, Some(map));
                        // Update high water mark: terms with id >= this were added post-compaction.
                        self.field_term_dicts[field_idx].fst_high_water_mark =
                            self.field_term_dicts[field_idx].next_id();
                    }
                    Err(e) => tracing::warn!("FST load failed for field {field_idx}: {e}"),
                },
                Err(e) => tracing::warn!("FST build failed for field {field_idx}: {e}"),
            }
        }
    }

    /// K4 (P0 fix): replace `fst_maps[field_idx]` and re-sync its
    /// `resident_bytes_extra` contribution in one step. This is a "re-sync
    /// at structural event" (not a periodic walk): `fst::Map::as_fst().size()`
    /// is an O(1) read of the underlying byte-slice length, and this only
    /// runs at FST (re)build time (`build_fst`, `load_fst_sidecars`) --
    /// events that are already O(vocabulary) themselves, so folding in an
    /// O(1)-per-field recount adds no asymptotic cost.
    #[cfg(feature = "text-index")]
    fn set_fst_map(&mut self, field_idx: usize, map: Option<fst::Map<Vec<u8>>>) {
        if let Some(old) = &self.fst_maps[field_idx] {
            self.resident_bytes_extra = self
                .resident_bytes_extra
                .saturating_sub(old.as_fst().size());
        }
        if let Some(new_map) = &map {
            self.resident_bytes_extra += new_map.as_fst().size();
        }
        self.fst_maps[field_idx] = map;
    }

    /// Expand a single query term into matching term IDs via FST + HashMap fallback.
    ///
    /// Exact terms: direct TermDictionary lookup (unchanged path).
    /// Fuzzy/Prefix: FST expansion + post-compaction HashMap scan (D-12), both feeding ONE capped
    /// selection ([`crate::text::fst_dict::TopTerms`]): the top 50 by (df DESC, term bytes ASC)
    /// of their union, whichever path holds a term — so the kept terms depend only on the
    /// matching terms and their document frequencies, never on term-id assignment (moon#1218,
    /// moon#1221 review). Returned best first. No FST: the whole dictionary is scanned (D-13).
    #[cfg(feature = "text-index")]
    pub fn expand_terms(&self, field_idx: usize, text: &str, modifier: &TermModifier) -> Vec<u32> {
        use crate::text::fst_dict::{
            TopTerms, offer_fuzzy_dict, offer_fuzzy_fst, offer_prefix_dict, offer_prefix_fst,
        };
        const MAX_EXPANDED: usize = 50; // D-09

        let dict = &self.field_term_dicts[field_idx];
        let postings = &self.field_postings[field_idx];
        let fst_map = self.fst_maps[field_idx].as_ref();
        // Terms with id >= hwm were added after the FST was built (D-12); without an FST the
        // dictionary scan covers everything.
        let hwm = fst_map.map_or(0, |_| dict.fst_high_water_mark);
        match modifier {
            TermModifier::Exact => dict.get(text).map(|id| vec![id]).unwrap_or_default(),
            TermModifier::Fuzzy(dist) => {
                let mut top = TopTerms::new(MAX_EXPANDED);
                if let Some(fst_map) = fst_map {
                    offer_fuzzy_fst(fst_map, text, *dist, postings, &mut top);
                }
                offer_fuzzy_dict(dict, text, *dist, postings, hwm, &mut top);
                top.into_ids()
            }
            TermModifier::Prefix => {
                let mut top = TopTerms::new(MAX_EXPANDED);
                if let Some(fst_map) = fst_map {
                    offer_prefix_fst(fst_map, text, postings, &mut top);
                }
                offer_prefix_dict(dict, text, postings, hwm, &mut top);
                top.into_ids()
            }
        }
    }

    /// Search a field with OR union of expanded term IDs (fuzzy/prefix queries).
    ///
    /// Returns the union of docs matching ANY of the expanded_term_ids.
    /// Each doc is scored by the BEST-matching expanded term's BM25 (not sum, per D-05).
    ///
    /// This is the OR counterpart to `search_field()` which uses AND intersection.
    /// Called for fuzzy/prefix queries after `expand_terms()` produces expanded_term_ids.
    ///
    /// `global_df` is accepted for API symmetry but unused: expanded terms always
    /// score with their LOCAL posting df (`global_n` is honoured).
    #[cfg(feature = "text-index")]
    pub fn search_field_or(
        &self,
        field_idx: usize,
        expanded_term_ids: &[u32],
        global_df: Option<&HashMap<String, u32>>,
        global_n: Option<u32>,
        top_k: usize,
    ) -> Vec<TextSearchResult> {
        let _ = global_df;
        self.search_field_or_where(field_idx, expanded_term_ids, global_n, top_k, |_| true)
    }

    /// [`Self::search_field_or`] over the candidates `keep` accepts (AS_OF).
    #[cfg(feature = "text-index")]
    fn search_field_or_where(
        &self,
        field_idx: usize,
        expanded_term_ids: &[u32],
        global_n: Option<u32>,
        top_k: usize,
        keep: impl Fn(u32) -> bool,
    ) -> Vec<TextSearchResult> {
        match crate::text::score::FieldScorer::any_of(self, field_idx, expanded_term_ids, global_n)
        {
            Some(field) => crate::text::score::top_k_for_field(self, field, top_k, keep),
            None => Vec::new(),
        }
    }

    // ── TAG indexing (Plan 152-06) ─────────────────────────────────────────

    /// Index TAG fields from an HSET payload.
    ///
    /// Per-field upsert semantics (Blocker 4): only fields present in `args`
    /// have their prior entries revoked before re-inserting. Fields absent
    /// from the HSET payload preserve their previous tag assignments — this
    /// is what makes `HSET doc:1 priority low` not clobber a prior
    /// `HSET doc:1 status open priority high`.
    ///
    /// Safety caps:
    /// - `TAG_VALUE_MAX_LEN = 4096` bytes per HSET value (rejected with warn).
    /// - `TAG_VALUES_PER_FIELD_PER_DOC = 1024` distinct values per field per doc.
    ///
    /// Allocation profile: write-path, not dispatch hot-path. One
    /// `Bytes::copy_from_slice` per touched TAG field (bounded by
    /// TAG_VALUE_MAX_LEN); ASCII-lowercase fast-path avoids a second copy
    /// when the value is already lowercase.
    #[cfg(feature = "text-index")]
    pub fn tag_index_document(
        &mut self,
        key_hash: u64,
        key: &[u8],
        args: &[crate::protocol::Frame],
    ) {
        if self.tag_fields.is_empty() {
            return;
        }
        self.mark_dirty();

        const TAG_VALUE_MAX_LEN: usize = 4096;
        const TAG_VALUES_PER_FIELD_PER_DOC: usize = 1_024;

        let doc_id = self.ensure_doc_id(key_hash, key);

        // Determine which declared TAG fields the HSET payload touches.
        let mut touched: smallvec::SmallVec<[Bytes; 8]> = smallvec::SmallVec::new();
        for tag_def in &self.tag_fields {
            if tag_def.noindex {
                continue;
            }
            if find_field_value(args, &tag_def.field_name).is_some() {
                touched.push(tag_def.field_name.clone()); // Arc bump, not deep copy
            }
        }

        // Rebuild `doc_tag_entries[doc_id]`: keep untouched-field entries, drop touched-field entries.
        // K4 (P0 fix): uncharge the prior entry's cost ONLY when an entry
        // actually existed (`doc_tag_entries` never stores an empty Vec --
        // see the `!next.is_empty()` guard below -- so `Some(_)` always
        // means real, previously-charged content).
        let prior_opt = self.doc_tag_entries.take(doc_id);
        if let Some(prior_entries) = &prior_opt {
            self.resident_bytes_extra = self
                .resident_bytes_extra
                .saturating_sub(Self::tag_entries_cost(prior_entries));
        }
        let prior = prior_opt.map(Vec::from).unwrap_or_default();
        let mut next: Vec<TagEntry> = Vec::with_capacity(prior.len() + touched.len());
        for (fi, value) in prior {
            let Some(field) = self
                .tag_fields
                .get(fi as usize)
                .map(|t| t.field_name.clone())
            else {
                continue;
            };
            let is_touched = touched.iter().any(|f| f == &field);
            if is_touched {
                self.tag_bitmap_revoke(&field, &value, doc_id);
            } else {
                next.push((fi, value));
            }
        }

        // Insert fresh entries for each touched field.
        // K4 (P0 fix): clone the per-field def out of `self.tag_fields` up
        // front so the loop body is free to call `&mut self` accounting
        // helpers (`tag_bitmap_insert`) -- `for tag_def in &self.tag_fields`
        // would hold an immutable borrow of `self` alive for the whole loop.
        for i in 0..self.tag_fields.len() {
            let tag_def = self.tag_fields[i].clone();
            if tag_def.noindex {
                continue;
            }
            let Some(value_bytes_slice) = find_field_value(args, &tag_def.field_name) else {
                continue;
            };
            if value_bytes_slice.len() > TAG_VALUE_MAX_LEN {
                tracing::warn!(
                    field = ?tag_def.field_name,
                    len = value_bytes_slice.len(),
                    "TAG value exceeds 4 KiB — skipped"
                );
                continue;
            }

            // Bounded write-path allocation: one Bytes::copy_from_slice per touched
            // tag field. `Frame::BulkString` stores Bytes but `find_field_value`
            // yields `&[u8]` (cross-cutting refactor out of scope for gap closure).
            let value_bytes: Bytes = Bytes::copy_from_slice(value_bytes_slice);

            let mut seen: smallvec::SmallVec<[Bytes; 16]> = smallvec::SmallVec::new();
            let mut truncated = false;
            let mut cursor = 0usize;
            while cursor <= value_bytes.len() {
                let end = value_bytes[cursor..]
                    .iter()
                    .position(|b| *b == tag_def.separator)
                    .map(|p| cursor + p)
                    .unwrap_or(value_bytes.len());
                let chunk_len = end.saturating_sub(cursor);
                if chunk_len > 0 {
                    let normalized = normalize_tag_value(
                        &value_bytes,
                        cursor,
                        chunk_len,
                        tag_def.case_sensitive,
                    );
                    if !seen.iter().any(|s| s == &normalized) {
                        if seen.len() < TAG_VALUES_PER_FIELD_PER_DOC {
                            seen.push(normalized);
                        } else {
                            truncated = true;
                            break;
                        }
                    }
                }
                if end == value_bytes.len() {
                    break;
                }
                cursor = end + 1;
            }
            if truncated {
                tracing::warn!(
                    field = ?tag_def.field_name,
                    limit = TAG_VALUES_PER_FIELD_PER_DOC,
                    "TAG values truncated"
                );
            }

            let canonical_field = tag_def.field_name.clone(); // Arc bump
            for value in seen.into_iter() {
                // The entry shares the map key's allocation; this doc's raw
                // value copy is freed when the call returns (moon#1194).
                let stored = self.tag_bitmap_insert(&canonical_field, &value, doc_id);
                next.push((i as u32, stored));
            }
        }

        if !next.is_empty() {
            self.resident_bytes_extra += Self::tag_entries_cost(&next);
            self.doc_tag_entries.set(doc_id, next);
        }
    }

    /// K4 (P0 fix): insert `doc_id` into `tag_indexes[field][value]`,
    /// charging the O(1) fixed-cost delta for any newly-created field/value/
    /// doc-bit. Shared by `tag_index_document`'s insert loop.
    ///
    /// Returns the map's own key for `value`, so per-document entries share one
    /// allocation per distinct value. A NEW value is stored as its own copy:
    /// `value` may be a slice of the document's whole raw field value, which
    /// would otherwise stay pinned by the map key.
    #[cfg(feature = "text-index")]
    fn tag_bitmap_insert(&mut self, field: &Bytes, value: &Bytes, doc_id: u32) -> Bytes {
        let field_is_new = !self.tag_indexes.contains_key(field);
        let field_map = self.tag_indexes.entry(field.clone()).or_default();
        let existing = field_map.get_key_value(value).map(|(k, _)| k.clone());
        let value_is_new = existing.is_none();
        let stored = existing.unwrap_or_else(|| Bytes::copy_from_slice(value));
        let bm = field_map.entry(stored.clone()).or_default();
        let doc_is_new = bm.insert(doc_id);
        if doc_is_new {
            self.resident_bytes_extra += ROARING_BIT_APPROX_COST;
        }
        if value_is_new {
            self.resident_bytes_extra += value.len() + MAP_ENTRY_OVERHEAD + EMPTY_BITMAP_BASE_COST;
        }
        if field_is_new {
            self.resident_bytes_extra += field.len() + MAP_ENTRY_OVERHEAD;
        }
        stored
    }

    /// K4 (P0 fix): revoke `doc_id` from `tag_indexes[field][value]`,
    /// uncharging the O(1) fixed-cost delta symmetrically with
    /// `tag_bitmap_insert`. The outer per-field entry is never uncharged --
    /// it is never removed from `tag_indexes` either (matches
    /// `PostingStore`'s "entry survives empty" contract). Shared by both
    /// `tag_index_document`'s revoke loop and `remove_doc_by_doc_id`.
    #[cfg(feature = "text-index")]
    fn tag_bitmap_revoke(&mut self, field: &Bytes, value: &Bytes, doc_id: u32) {
        if let Some(field_map) = self.tag_indexes.get_mut(field) {
            if let Some(bm) = field_map.get_mut(value) {
                let was_present = bm.contains(doc_id);
                bm.remove(doc_id);
                if was_present {
                    self.resident_bytes_extra = self
                        .resident_bytes_extra
                        .saturating_sub(ROARING_BIT_APPROX_COST);
                }
                if bm.is_empty() {
                    field_map.remove(value);
                    self.resident_bytes_extra = self
                        .resident_bytes_extra
                        .saturating_sub(value.len() + MAP_ENTRY_OVERHEAD + EMPTY_BITMAP_BASE_COST);
                }
            }
        }
    }

    /// Exact heap bytes of one `doc_tag_entries[doc_id]` slice (moon#1194: its
    /// allocation request; the slot is billed with the column and the value
    /// bytes with the shared `tag_indexes` key). Pure function of the entries
    /// so it charges on insert and uncharges on removal symmetrically.
    #[cfg(feature = "text-index")]
    fn tag_entries_cost(entries: &[TagEntry]) -> usize {
        DocSlices::<TagEntry>::entries_bytes(entries)
    }

    /// LSN-aware wrapper around [`Self::search_field`] — only documents visible
    /// at `as_of_lsn` are ranked.
    ///
    /// Backwards-compatible: `as_of_lsn == 0` is a no-op passthrough and
    /// produces identical output to `search_field`.
    ///
    /// moon#1191: HEAD scored and sorted EVERY candidate (an oversample of
    /// `next_doc_id`), then post-filtered by visibility and truncated. Filtering
    /// the candidates before the bounded top-k selection yields exactly that
    /// list — the oversample always covered every candidate — at the cost of
    /// the visible candidates only (`g1_as_of_top_k_oversample_rescues_low_ranked_visible_doc`).
    pub fn search_field_as_of(
        &self,
        field_idx: usize,
        query_terms: &[String],
        global_df: Option<&HashMap<String, u32>>,
        global_n: Option<u32>,
        top_k: usize,
        as_of_lsn: u64,
    ) -> Vec<TextSearchResult> {
        if as_of_lsn == 0 {
            return self.search_field(field_idx, query_terms, global_df, global_n, top_k);
        }
        self.search_field_where(field_idx, query_terms, global_df, global_n, top_k, |d| {
            self.is_doc_visible_at(d, as_of_lsn)
        })
    }

    /// LSN-aware counterpart to [`Self::search_field_or`] (fuzzy/prefix OR path).
    /// See [`Self::search_field_as_of`] for the filter contract.
    #[cfg(feature = "text-index")]
    pub fn search_field_or_as_of(
        &self,
        field_idx: usize,
        expanded_term_ids: &[u32],
        global_df: Option<&HashMap<String, u32>>,
        global_n: Option<u32>,
        top_k: usize,
        as_of_lsn: u64,
    ) -> Vec<TextSearchResult> {
        if as_of_lsn == 0 {
            return self.search_field_or(field_idx, expanded_term_ids, global_df, global_n, top_k);
        }
        let _ = global_df;
        self.search_field_or_where(field_idx, expanded_term_ids, global_n, top_k, |d| {
            self.is_doc_visible_at(d, as_of_lsn)
        })
    }

    /// Look up documents tagged with a specific value on a specific field.
    ///
    /// Returns doc_ids in ascending order. Field resolution is
    /// case-insensitive: `@Status:{open}` on an index declaring `status`
    /// resolves correctly (Blocker 2). The value is normalized using the
    /// same rules used on insert (ASCII-lowercase unless CASESENSITIVE).
    #[cfg(feature = "text-index")]
    pub fn search_tag(&self, field: &Bytes, value: &Bytes) -> Vec<u32> {
        match self.tag_value_bitmap(field, value) {
            Some(bm) => bm.iter().collect(),
            None => Vec::new(),
        }
    }

    /// The doc-id bitmap behind [`Self::search_tag`] (same field resolution and
    /// value normalization), borrowed — query membership unions it directly
    /// instead of materializing a `Vec` (moon#1191).
    #[cfg(feature = "text-index")]
    pub fn tag_value_bitmap(
        &self,
        field: &Bytes,
        value: &Bytes,
    ) -> Option<&roaring::RoaringBitmap> {
        let (canonical_field, case_sensitive) = self
            .tag_fields
            .iter()
            .find(|f| f.field_name.eq_ignore_ascii_case(field.as_ref()))
            .map(|f| (&f.field_name, f.case_sensitive))?;
        let field_map = self.tag_indexes.get(canonical_field)?;
        if case_sensitive || value.iter().all(|b| !b.is_ascii_uppercase()) {
            return field_map.get(value);
        }
        let lowered: Vec<u8> = value.iter().map(u8::to_ascii_lowercase).collect();
        field_map.get(lowered.as_slice())
    }

    // ── NUMERIC indexing (Plan 152-07) ─────────────────────────────────────

    /// Index NUMERIC fields from an HSET payload.
    ///
    /// Per-field upsert semantics (mirrors `tag_index_document`): only fields
    /// present in `args` have their prior entries revoked before re-inserting.
    /// Fields absent from the HSET payload preserve their previous numeric
    /// assignments.
    ///
    /// Write-path guards (T-152-07-02):
    /// - Non-UTF8 value → skipped silently + `tracing::debug!`.
    /// - Non-numeric value → skipped silently + `tracing::debug!` (RediSearch-compatible).
    /// - NaN / ±Infinity → skipped silently + `tracing::debug!`. These would
    ///   corrupt BTreeMap ordering (NaN != NaN) or bloat range queries. Rust's
    ///   f64 parser accepts "NaN" / "Infinity" literals — the post-parse
    ///   `is_nan() || is_infinite()` guard is load-bearing.
    ///
    /// Safety cap (T-152-07-01):
    /// - `NUMERIC_CARDINALITY_LIMIT = 10_000_000` distinct values per field.
    ///   Reached = `tracing::warn!` rate-limited, new distinct values dropped.
    ///
    /// Allocation profile: write-path, not dispatch hot-path. One
    /// `Bytes::clone` (Arc bump) per touched NUMERIC field for canonical field
    /// name tracking; one `OrderedFloat<f64>` copy (16 B) per value. No heap
    /// allocation from `find_field_value` — it returns a borrowed `&[u8]`.
    #[cfg(feature = "text-index")]
    pub fn numeric_index_document(
        &mut self,
        key_hash: u64,
        key: &[u8],
        args: &[crate::protocol::Frame],
    ) {
        if self.numeric_fields.is_empty() {
            return;
        }

        self.mark_dirty();

        let doc_id = self.ensure_doc_id(key_hash, key);

        // Determine which declared NUMERIC fields the HSET payload touches.
        let mut touched: smallvec::SmallVec<[Bytes; 4]> = smallvec::SmallVec::new();
        for num_def in &self.numeric_fields {
            if num_def.noindex {
                continue;
            }
            if find_field_value(args, &num_def.field_name).is_some() {
                touched.push(num_def.field_name.clone());
            }
        }

        // Rebuild `doc_numeric_entries[doc_id]`: keep untouched-field entries, drop touched-field entries.
        // K4 (P0 fix): uncharge the prior entry's cost ONLY when an entry
        // actually existed (mirrors the TAG-side reasoning in
        // `tag_index_document` -- `doc_numeric_entries` never stores an
        // empty Vec, see the `!next.is_empty()` guard below).
        let prior_opt = self.doc_numeric_entries.take(doc_id);
        if let Some(prior_entries) = &prior_opt {
            self.resident_bytes_extra = self
                .resident_bytes_extra
                .saturating_sub(Self::numeric_entries_cost(prior_entries));
        }
        let prior = prior_opt.map(Vec::from).unwrap_or_default();
        let mut next: Vec<NumericEntry> = Vec::with_capacity(prior.len() + touched.len());
        for (fi, value) in prior {
            let Some(field) = self
                .numeric_fields
                .get(fi as usize)
                .map(|n| n.field_name.clone())
            else {
                continue;
            };
            let is_touched = touched.iter().any(|f| f == &field);
            if is_touched {
                self.numeric_bitmap_revoke(&field, &value, doc_id);
            } else {
                next.push((fi, value));
            }
        }

        // Insert fresh entries for each touched field.
        for i in 0..self.numeric_fields.len() {
            let num_def = self.numeric_fields[i].clone();
            if num_def.noindex {
                continue;
            }
            let Some(value_bytes) = find_field_value(args, &num_def.field_name) else {
                continue;
            };
            let value_str = match std::str::from_utf8(value_bytes) {
                Ok(s) => s,
                Err(_) => {
                    tracing::debug!(
                        field = ?num_def.field_name,
                        "non-UTF8 numeric value skipped"
                    );
                    continue;
                }
            };
            let parsed: f64 = match value_str.parse() {
                Ok(v) => v,
                Err(_) => {
                    tracing::debug!(
                        field = ?num_def.field_name,
                        raw = ?value_str,
                        "non-numeric value skipped"
                    );
                    continue;
                }
            };
            // T-152-07-02: NaN / ±Infinity guard.
            if parsed.is_nan() || parsed.is_infinite() {
                tracing::debug!(
                    field = ?num_def.field_name,
                    raw = ?value_str,
                    "NaN/Inf numeric value skipped"
                );
                continue;
            }
            let of = ordered_float::OrderedFloat(parsed);
            let canonical_field = num_def.field_name.clone();
            if self.numeric_bitmap_insert(&canonical_field, of, doc_id) {
                next.push((i as u32, of));
            }
        }

        if !next.is_empty() {
            self.resident_bytes_extra += Self::numeric_entries_cost(&next);
            self.doc_numeric_entries.set(doc_id, next);
        }
    }

    /// Insert `doc_id` under `field -> value`, charging the O(1) fixed-cost
    /// delta for any newly created field/value/doc bit — checked AFTER the
    /// cardinality cap so a dropped value is never charged. Returns `false`
    /// when the cap dropped it. Shared by `numeric_index_document` and
    /// `install_recovered` so the two cannot drift.
    #[cfg(feature = "text-index")]
    fn numeric_bitmap_insert(
        &mut self,
        field: &Bytes,
        value: ordered_float::OrderedFloat<f64>,
        doc_id: u32,
    ) -> bool {
        let field_is_new = !self.numeric_indexes.contains_key(field);
        let btree = self.numeric_indexes.entry(field.clone()).or_default();
        if !btree.contains_key(&value) && btree.len() >= NUMERIC_CARDINALITY_LIMIT {
            tracing::warn!(
                field = ?field,
                "numeric cardinality cap reached; dropping new value"
            );
            return false;
        }
        let value_is_new = !btree.contains_key(&value);
        let bm = btree.entry(value).or_default();
        let doc_is_new = !bm.contains(doc_id);
        bm.insert(doc_id);
        if doc_is_new {
            self.resident_bytes_extra += ROARING_BIT_APPROX_COST;
        }
        if value_is_new {
            self.resident_bytes_extra +=
                std::mem::size_of::<f64>() + MAP_ENTRY_OVERHEAD + EMPTY_BITMAP_BASE_COST;
        }
        if field_is_new {
            self.resident_bytes_extra += field.len() + MAP_ENTRY_OVERHEAD;
        }
        true
    }

    /// K4 (P0 fix): revoke `doc_id` from `numeric_indexes[field][value]`,
    /// uncharging the O(1) fixed-cost delta. Mirrors `tag_bitmap_revoke`;
    /// shared by `numeric_index_document`'s revoke loop and
    /// `remove_doc_by_doc_id`.
    #[cfg(feature = "text-index")]
    fn numeric_bitmap_revoke(
        &mut self,
        field: &Bytes,
        value: &ordered_float::OrderedFloat<f64>,
        doc_id: u32,
    ) {
        if let Some(btree) = self.numeric_indexes.get_mut(field) {
            if let Some(bm) = btree.get_mut(value) {
                let was_present = bm.contains(doc_id);
                bm.remove(doc_id);
                if was_present {
                    self.resident_bytes_extra = self
                        .resident_bytes_extra
                        .saturating_sub(ROARING_BIT_APPROX_COST);
                }
                if bm.is_empty() {
                    btree.remove(value);
                    self.resident_bytes_extra = self.resident_bytes_extra.saturating_sub(
                        std::mem::size_of::<f64>() + MAP_ENTRY_OVERHEAD + EMPTY_BITMAP_BASE_COST,
                    );
                }
            }
        }
    }

    /// Exact heap bytes of one `doc_numeric_entries[doc_id]` slice (moon#1194).
    /// Mirrors `tag_entries_cost`.
    #[cfg(feature = "text-index")]
    fn numeric_entries_cost(entries: &[NumericEntry]) -> usize {
        DocSlices::<NumericEntry>::entries_bytes(entries)
    }

    /// Resolve a NUMERIC range filter to sorted doc_ids.
    ///
    /// Uses `BTreeMap::range` — O(log N) seek + sequential bucket scan. The
    /// bound encoding matches RediSearch grammar:
    /// - `min_exclusive=false` (default) → `Included(min)`
    /// - `min_exclusive=true` (from `(min`) → `Excluded(min)`
    /// - `min = f64::NEG_INFINITY` → `Unbounded` (sentinel; `-inf` in query)
    /// - Symmetric for `max` / `max_exclusive` / `f64::INFINITY`.
    ///
    /// Field resolution is case-insensitive (`@Score:[1 10]` on an index
    /// declaring `score` resolves correctly).
    ///
    /// NaN bounds MUST be rejected at parse time (`parse_numeric_bound`); they
    /// never reach this function. Empty / unknown fields return empty Vec.
    #[cfg(feature = "text-index")]
    pub fn search_numeric_range(
        &self,
        field: &Bytes,
        min: f64,
        max: f64,
        min_exclusive: bool,
        max_exclusive: bool,
    ) -> Vec<u32> {
        self.numeric_range_bitmap(field, min, max, min_exclusive, max_exclusive)
            .iter()
            .collect()
    }

    /// The doc-id bitmap behind [`Self::search_numeric_range`] (moon#1191:
    /// query membership uses it directly instead of a materialized `Vec`).
    #[cfg(feature = "text-index")]
    pub fn numeric_range_bitmap(
        &self,
        field: &Bytes,
        min: f64,
        max: f64,
        min_exclusive: bool,
        max_exclusive: bool,
    ) -> roaring::RoaringBitmap {
        use std::ops::Bound::{Excluded, Included, Unbounded};

        // Case-insensitive field resolution (same discipline as search_tag).
        let canonical_field = match self
            .numeric_fields
            .iter()
            .find(|f| f.field_name.eq_ignore_ascii_case(field.as_ref()))
        {
            Some(f) => &f.field_name,
            None => return roaring::RoaringBitmap::new(),
        };

        let Some(btree) = self.numeric_indexes.get(canonical_field) else {
            return roaring::RoaringBitmap::new();
        };

        // `BTreeMap::range` PANICS by contract when start > end, or when start
        // == end with either bound excluded — and a panic on a shard thread
        // aborts the whole moon process (moon#664). Three of this function's
        // four callers validate their bounds first; `FT.HYBRID`'s
        // `FILTER NUMERIC <field> <min> <max>` checks only that each bound is
        // finite, never that they are ordered. Being total here catches that
        // caller and the next one: an impossible range has no members, which
        // is an empty result, not an abort.
        //
        // The comparison is in `OrderedFloat` space — the same total order the
        // BTreeMap itself uses — so it stays correct for the infinities and
        // cannot be fooled by a NaN that slipped past a parser.
        let lo_v = ordered_float::OrderedFloat(min);
        let hi_v = ordered_float::OrderedFloat(max);
        if lo_v > hi_v || (lo_v == hi_v && (min_exclusive || max_exclusive)) {
            return roaring::RoaringBitmap::new();
        }

        let lo = if min == f64::NEG_INFINITY {
            Unbounded
        } else if min_exclusive {
            Excluded(ordered_float::OrderedFloat(min))
        } else {
            Included(ordered_float::OrderedFloat(min))
        };
        let hi = if max == f64::INFINITY {
            Unbounded
        } else if max_exclusive {
            Excluded(ordered_float::OrderedFloat(max))
        } else {
            Included(ordered_float::OrderedFloat(max))
        };

        let mut result = roaring::RoaringBitmap::new();
        for (_k, bm) in btree.range((lo, hi)) {
            result |= bm;
        }
        result
    }

    /// Number of indexed documents.
    pub fn num_docs(&self) -> u32 {
        self.key_hash_to_doc_id.len() as u32
    }

    /// Total unique terms across all fields.
    pub fn num_terms(&self) -> usize {
        self.field_term_dicts.iter().map(|d| d.term_count()).sum()
    }

    /// Estimated total posting list memory in bytes.
    pub fn total_posting_bytes(&self) -> usize {
        self.field_postings
            .iter()
            .map(|p| p.estimated_bytes())
            .sum()
    }

    /// Approximate total resident bytes owned by this index: posting lists,
    /// term dictionaries (BM25 path), FST sidecars (fuzzy/prefix expansion),
    /// per-document bookkeeping maps (field lengths, key<->doc_id, MVCC
    /// LSNs), and TAG/NUMERIC secondary indexes.
    ///
    /// K4 accounting spine (kernel-m2-brief-2026-07-12 stage 2): the sole
    /// contributor to `TextStore::resident_bytes()`, which is folded into
    /// the shard's `store_memory.text` atomic (elastic memory budget
    /// used-term + MEMORY DOCTOR / Prometheus surfacing) -- previously
    /// hard-coded 0.
    ///
    /// K4 (P0 fix): O(1) cached read -- `field_postings`/`field_term_dicts`
    /// each carry their own O(field_count) cached total (already O(1) per
    /// field), and everything else is folded into `resident_bytes_extra`,
    /// maintained incrementally at every mutation site. This used to be an
    /// O(doc-count + vocabulary) walk called unconditionally every 100ms
    /// from the shard eviction tick, which does not scale with corpus size.
    /// See `resident_bytes_ground_truth` (`#[cfg(test)]`) for the equivalent
    /// full-walk formula this cached value must always match.
    ///
    /// Excluded as negligible/bounded, not doc-scaling: `AnalyzerPipeline`
    /// (one stemmer + stop-word set per field, built once at FT.CREATE),
    /// `FieldStats` (two scalars per field), `BM25Config` / `text_fields` /
    /// `key_prefixes` / `name` (schema metadata, O(field count)). Every
    /// `HashMap`/`BTreeMap` entry cost below uses the same fixed-overhead
    /// approximation as `TermDictionary::resident_bytes` and
    /// `graph::index::PropertyIndex::resident_bytes`'s `serialized_size()`
    /// convention -- a monotonic signal for the budget, not exact RSS.
    #[must_use]
    pub fn resident_bytes(&self) -> usize {
        let postings: usize = self
            .field_postings
            .iter()
            .map(PostingStore::estimated_bytes)
            .sum();
        let term_dicts: usize = self
            .field_term_dicts
            .iter()
            .map(TermDictionary::resident_bytes)
            .sum();
        postings + term_dicts + self.resident_bytes_extra + self.columns_footprint()
    }

    /// Ground-truth full recompute of `resident_bytes()`, using the exact
    /// same fixed-cost formulas as the incremental accumulators
    /// (`PostingStore::estimated_bytes_ground_truth`,
    /// `TermDictionary::resident_bytes_ground_truth`, and the TAG/NUMERIC/
    /// FST/bookkeeping formulas inlined below). Test-only: exists solely to
    /// assert the incremental accumulators never drift from a from-scratch
    /// recount after a mixed mutation sequence. Its only caller (`mod
    /// tests` below) is itself gated on `feature = "text-index"`, so this
    /// must match or it's dead code under a `text-index`-off test build.
    #[cfg(all(test, feature = "text-index"))]
    pub(crate) fn resident_bytes_ground_truth(&self) -> usize {
        let postings: usize = self
            .field_postings
            .iter()
            .map(PostingStore::estimated_bytes_ground_truth)
            .sum();
        let term_dicts: usize = self
            .field_term_dicts
            .iter()
            .map(TermDictionary::resident_bytes_ground_truth)
            .sum();

        #[cfg(feature = "text-index")]
        let fst: usize = self
            .fst_maps
            .iter()
            .filter_map(|m| m.as_ref())
            .map(|m| m.as_fst().size())
            .sum();
        #[cfg(not(feature = "text-index"))]
        let fst: usize = 0;

        // Dense columns (moon#1194): exact slot-array bytes, recomputed from
        // the capacities rather than read from a cache.
        let columns = self.columns_footprint();
        let key_hash_to_doc_id = self.key_hash_to_doc_id.len()
            * (std::mem::size_of::<u64>() + std::mem::size_of::<u32>() + MAP_ENTRY_OVERHEAD);
        let doc_id_to_key: usize = self.doc_id_to_key.values().map(Bytes::len).sum();
        let lsn_maps = self.doc_id_to_delete_lsn.len()
            * (std::mem::size_of::<u32>() + std::mem::size_of::<u64>() + MAP_ENTRY_OVERHEAD);

        #[cfg(feature = "text-index")]
        let tag: usize = self
            .tag_indexes
            .iter()
            .map(|(field, inner)| {
                field.len()
                    + MAP_ENTRY_OVERHEAD
                    + inner
                        .iter()
                        .map(|(v, bm)| {
                            v.len()
                                + MAP_ENTRY_OVERHEAD
                                + EMPTY_BITMAP_BASE_COST
                                + bm.len() as usize * ROARING_BIT_APPROX_COST
                        })
                        .sum::<usize>()
            })
            .sum::<usize>()
            + self
                .doc_tag_entries
                .iter()
                .map(|(_, entries)| Self::tag_entries_cost(entries))
                .sum::<usize>();
        #[cfg(not(feature = "text-index"))]
        let tag: usize = 0;

        #[cfg(feature = "text-index")]
        let numeric: usize = self
            .numeric_indexes
            .iter()
            .map(|(field, tree)| {
                field.len()
                    + MAP_ENTRY_OVERHEAD
                    + tree
                        .values()
                        .map(|bm| {
                            std::mem::size_of::<f64>()
                                + MAP_ENTRY_OVERHEAD
                                + EMPTY_BITMAP_BASE_COST
                                + bm.len() as usize * ROARING_BIT_APPROX_COST
                        })
                        .sum::<usize>()
            })
            .sum::<usize>()
            + self
                .doc_numeric_entries
                .iter()
                .map(|(_, entries)| Self::numeric_entries_cost(entries))
                .sum::<usize>();
        #[cfg(not(feature = "text-index"))]
        let numeric: usize = 0;

        postings
            + term_dicts
            + fst
            + columns
            + key_hash_to_doc_id
            + doc_id_to_key
            + lsn_maps
            + tag
            + numeric
    }

    /// [`Self::remove_doc_by_doc_id`] by key hash; `false` if not indexed.
    pub fn remove_document(&mut self, key_hash: u64) -> bool {
        let Some(&doc_id) = self.key_hash_to_doc_id.get(&key_hash) else {
            return false;
        };
        self.remove_doc_by_doc_id(doc_id);
        true
    }

    /// Hard-delete a document identified by `doc_id` from all inverted indexes.
    ///
    /// Removes:
    /// - BM25 posting entries for all TEXT fields.
    /// - Field-length accounting (num_docs, total_field_length) for all TEXT fields.
    /// - TAG bitmap entries (via `doc_tag_entries`).
    /// - NUMERIC BTreeMap entries (via `doc_numeric_entries`).
    /// - `doc_field_lengths`, `doc_id_to_key`, `key_hash_to_doc_id`.
    /// - MVCC LSN records (`doc_id_to_insert_lsn`, `doc_id_to_delete_lsn`).
    ///
    /// Does nothing if `doc_id` is not present in `doc_id_to_key` (idempotent).
    ///
    /// This is the building block used by `FT.INVALIDATE_RANGE` for force-push
    /// bulk-invalidation of stale recall (see INTEGRATION-PLAN.md §3.3).
    pub fn remove_doc_by_doc_id(&mut self, doc_id: u32) {
        // Guard: nothing to do if doc isn't tracked.
        if !self.doc_id_to_key.contains_key(&doc_id) {
            return;
        }

        // ── TEXT field removal ────────────────────────────────────────────────
        for field_idx in 0..self.text_fields.len() {
            if self.text_fields[field_idx].noindex {
                continue;
            }
            // Subtract field length from stats before clearing postings.
            let len64 = u64::from(self.doc_field_lengths.get(doc_id, field_idx));
            self.field_stats[field_idx].total_field_length = self.field_stats[field_idx]
                .total_field_length
                .saturating_sub(len64);
            if len64 > 0 {
                self.field_stats[field_idx].num_docs =
                    self.field_stats[field_idx].num_docs.saturating_sub(1);
            }
            self.field_postings[field_idx].remove_doc(doc_id);
        }

        // ── TAG field removal ─────────────────────────────────────────────────
        // K4 (P0 fix): shared `tag_bitmap_revoke`/`tag_entries_cost` helpers
        // -- same logic `tag_index_document`'s revoke loop uses -- so the two
        // call sites cannot drift apart.
        #[cfg(feature = "text-index")]
        if let Some(entries) = self.doc_tag_entries.take(doc_id) {
            self.resident_bytes_extra = self
                .resident_bytes_extra
                .saturating_sub(Self::tag_entries_cost(&entries));
            for (fi, value) in entries.iter() {
                if let Some(field) = self
                    .tag_fields
                    .get(*fi as usize)
                    .map(|t| t.field_name.clone())
                {
                    self.tag_bitmap_revoke(&field, value, doc_id);
                }
            }
        }

        // ── NUMERIC field removal ─────────────────────────────────────────────
        // K4 (P0 fix): shared `numeric_bitmap_revoke`/`numeric_entries_cost`.
        #[cfg(feature = "text-index")]
        if let Some(entries) = self.doc_numeric_entries.take(doc_id) {
            self.resident_bytes_extra = self
                .resident_bytes_extra
                .saturating_sub(Self::numeric_entries_cost(&entries));
            for (fi, value) in entries.iter() {
                if let Some(field) = self
                    .numeric_fields
                    .get(*fi as usize)
                    .map(|n| n.field_name.clone())
                {
                    self.numeric_bitmap_revoke(&field, value, doc_id);
                }
            }
        }

        // ── Metadata cleanup ──────────────────────────────────────────────────
        // K4 (P0 fix): uncharge using the ACTUAL removed Vec's length --
        // self-correcting even if field_count ever varied per doc (it
        // currently doesn't).
        // Dense columns: the slots read as empty until the id is reused (`release_doc_id` below).
        self.doc_field_lengths.clear(doc_id);
        // Remove from key_hash -> doc_id map (need to find the key_hash).
        if let Some(key) = self.doc_id_to_key.remove(&doc_id) {
            let key_hash = xxhash_rust::xxh64::xxh64(&key, 0);
            if self.key_hash_to_doc_id.get(&key_hash) == Some(&doc_id) {
                self.key_hash_to_doc_id.remove(&key_hash);
            } else {
                // Indexed under a hash other than xxh64(key) (unit tests only — every production
                // caller hashes the key). The id is about to be reused, so no stale hash may
                // still reach it.
                self.key_hash_to_doc_id.retain(|_, d| *d != doc_id);
            }
            self.uncharge_doc_key(key.len());
        }
        self.doc_id_to_insert_lsn.remove(&doc_id);
        self.doc_id_to_content_checksum.remove(&doc_id);
        self.mark_dirty();
        // `doc_id_to_delete_lsn` currently has no insertion call site anywhere
        // in the codebase (reserved for future v0.2 logical-delete wiring --
        // see the field's doc comment on `TextIndex`), so this `.remove()` is
        // always a no-op today. Written defensively symmetric so a future
        // insert-side wiring doesn't silently leak accounting.
        if self.doc_id_to_delete_lsn.remove(&doc_id).is_some() {
            self.resident_bytes_extra = self.resident_bytes_extra.saturating_sub(
                std::mem::size_of::<u32>() + std::mem::size_of::<u64>() + MAP_ENTRY_OVERHEAD,
            );
        }
        // Every structure keyed by `doc_id` is clear: the id may now be reused (moon#1221 review).
        self.release_doc_id(doc_id);
    }
}

#[cfg(feature = "text-index")]
thread_local! {
    /// Scratch buffer for ASCII-lowercase normalization of TAG values on the
    /// HSET write path. Reused across calls to avoid per-tag Vec allocation
    /// on the slow path. Retained capacity is bounded by the tag-value cap
    /// (4 KiB) so it does not leak a large buffer across shards.
    static TAG_SCRATCH: std::cell::RefCell<Vec<u8>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Normalize a TAG value slice for storage / lookup.
///
/// Fast path: if the slice is already ASCII-lowercase (or `case_sensitive`
/// is set), return a zero-copy `Bytes::slice` — no allocation. Slow path:
/// fill the per-thread TAG_SCRATCH buffer and return one `Bytes::copy_from_slice`.
#[cfg(feature = "text-index")]
fn normalize_tag_value(
    value_bytes: &Bytes,
    offset: usize,
    len: usize,
    case_sensitive: bool,
) -> Bytes {
    let slice = value_bytes.slice(offset..offset + len);
    if case_sensitive {
        return slice;
    }
    if slice.iter().all(|b| !b.is_ascii_uppercase()) {
        return slice;
    }
    TAG_SCRATCH.with(|cell| {
        let mut buf = cell.borrow_mut();
        buf.clear();
        buf.reserve(slice.len());
        for b in slice.iter() {
            buf.push(b.to_ascii_lowercase());
        }
        Bytes::copy_from_slice(&buf)
    })
}

/// Find a field value in HSET-style pairwise args.
///
/// Args layout: [field1, value1, field2, value2, ...]
/// Returns the raw bytes of the value for the matching field name.
fn find_field_value<'a>(args: &'a [crate::protocol::Frame], field_name: &[u8]) -> Option<&'a [u8]> {
    find_field_bytes(args, field_name).map(Bytes::as_ref)
}

/// `find_field_value` keeping the frame's `Bytes`, so the value can key an
/// [`AnalysisCache`] by identity as well as by content.
fn find_field_bytes<'a>(
    args: &'a [crate::protocol::Frame],
    field_name: &[u8],
) -> Option<&'a Bytes> {
    let mut i = 0;
    while i + 1 < args.len() {
        if let crate::protocol::Frame::BulkString(name) = &args[i] {
            if name.as_ref() == field_name {
                if let crate::protocol::Frame::BulkString(value) = &args[i + 1] {
                    return Some(value);
                }
            }
        }
        i += 2;
    }
    None
}

/// Per-shard registry of TextIndex instances.
///
/// Mirrors VectorStore: HashMap<Bytes, TextIndex> with prefix-based
/// key matching for auto-indexing.
pub struct TextStore {
    indexes: HashMap<Bytes, TextIndex>,
    /// Shard directory for persisting text index metadata sidecar.
    /// Set once during event loop init when persistence is enabled.
    persist_dir: Option<std::path::PathBuf>,
    /// Monotonic freshness counter for the FT text engine on this shard.
    ///
    /// Bumped (Release) after every successful mutating operation: `create_index`,
    /// `drop_index`, and document indexing via `index_document_with_lsn`,
    /// `tag_index_document`, `numeric_index_document`. Exposed by `FT.INFO`
    /// under `text_version_token`.
    ///
    /// Semantics:
    /// - Starts at 0 on shard boot; NOT restored from WAL (freshness hint only).
    /// - Monotonic within a single shard; no cross-shard atomicity.
    /// - Counter never wraps in practice (u64::MAX ≈ 1.8 × 10¹⁹ writes).
    /// - Failed writes do NOT bump the counter.
    version_token: AtomicU64,
    /// `key prefix -> index names`, kept in lock-step with `indexes` by
    /// `create_index`/`restore_index`/`drop_index`. Answers "which indexes
    /// cover this key?" in O(key length) instead of O(indexes) — see
    /// `crate::util::prefix_map`.
    prefix_map: crate::util::prefix_map::PrefixMap,
}

impl TextStore {
    /// Create an empty TextStore.
    pub fn new() -> Self {
        Self {
            indexes: HashMap::new(),
            persist_dir: None,
            version_token: AtomicU64::new(0),
            prefix_map: crate::util::prefix_map::PrefixMap::new(),
        }
    }

    /// Return the current FT text engine version token for this shard.
    ///
    /// Uses `Acquire` ordering so the caller observes all writes that preceded
    /// the most recent `bump_version` call on this shard.
    #[inline]
    pub fn version_token(&self) -> u64 {
        self.version_token.load(Ordering::Acquire)
    }

    /// Bump the FT text version token by 1 after a successful write.
    ///
    /// Uses `Release` ordering so that any subsequent `Acquire` load on any
    /// thread observes the completed write. Returns the new value.
    #[inline]
    pub fn bump_version(&self) -> u64 {
        self.version_token.fetch_add(1, Ordering::Release) + 1
    }

    /// Set the shard directory for index metadata persistence.
    /// Called once during event loop init when persistence is enabled.
    pub fn set_persist_dir(&mut self, dir: std::path::PathBuf) {
        self.persist_dir = Some(dir);
    }

    /// Persist current text index metadata to the sidecar file.
    /// No-op if persist_dir is not set (persistence disabled).
    ///
    /// `pub` so boot-time recovery can write the sidecar ONCE after
    /// `restore_index`-ing every definition, instead of once per index.
    pub fn save_index_meta_sidecar(&self) {
        if let Some(ref dir) = self.persist_dir {
            let metas = self.collect_index_metas();
            if let Err(e) = crate::text::index_persist::save_text_index_metadata(dir, &metas) {
                tracing::warn!("Failed to save text index metadata: {}", e);
            }
        }
    }

    /// Approximate total resident bytes across every text index on this
    /// shard (K4 accounting spine). Sum of `TextIndex::resident_bytes()`;
    /// see that method's doc comment for what is counted/excluded. `0` for
    /// an empty store -- called from the shard's 100ms tick and published
    /// into `store_memory.text`, which previously never left its
    /// hard-coded-0 initial value.
    pub fn resident_bytes(&self) -> usize {
        self.indexes.values().map(TextIndex::resident_bytes).sum()
    }

    /// Collect schema-only metadata from all text indexes for persistence.
    pub fn collect_index_metas(&self) -> Vec<TextIndexMeta> {
        self.indexes
            .values()
            .map(|idx| TextIndexMeta {
                name: idx.name.clone(),
                bm25_config: idx.bm25_config,
                key_prefixes: idx.key_prefixes.clone(),
                text_fields: idx.text_fields.clone(),
                db_index: idx.db_index,
                #[cfg(feature = "text-index")]
                tag_fields: idx.tag_fields.clone(),
                #[cfg(not(feature = "text-index"))]
                tag_fields: Vec::new(),
                #[cfg(feature = "text-index")]
                numeric_fields: idx.numeric_fields.clone(),
                #[cfg(not(feature = "text-index"))]
                numeric_fields: Vec::new(),
                field_order: idx.field_order.clone(),
                json: idx.json.clone(),
                no_stop_words: idx.no_stop_words,
            })
            .collect()
    }

    /// Create a new text index. Returns Err if the name already exists.
    pub fn create_index(&mut self, name: Bytes, index: TextIndex) -> Result<(), &'static str> {
        self.restore_index(name, index)?;
        self.save_index_meta_sidecar();
        Ok(())
    }

    /// Register an index definition WITHOUT rewriting the metadata sidecar.
    ///
    /// Boot-time recovery re-creates every persisted index from that very
    /// sidecar; going through `create_index` rewrote it (two `fsync`s via
    /// `atomic_write_durable`, and a full re-serialisation of every index
    /// registered so far — O(n²) bytes) once PER index. A store with 4,191
    /// text indexes spent its entire "restoring text index(es)" phase in
    /// those fsyncs. Recovery calls this for each definition and then
    /// [`Self::save_index_meta_sidecar`] once.
    pub fn restore_index(&mut self, name: Bytes, index: TextIndex) -> Result<(), &'static str> {
        if self.indexes.contains_key(&name) {
            return Err("Index already exists");
        }
        if index.key_prefixes.is_empty() {
            // Empty prefix list means match all keys.
            self.prefix_map.insert_match_all(&name);
        } else {
            self.prefix_map.insert(&name, &index.key_prefixes);
        }
        self.indexes.insert(name, index);
        // Bump version AFTER successful create (monotonicity-on-success contract).
        self.bump_version();
        Ok(())
    }

    /// Drop a text index by name. Returns true if it existed.
    ///
    /// NOTE (WS5a): NOT db-scoped — see [`Self::drop_index_for_db`].
    pub fn drop_index(&mut self, name: &[u8]) -> bool {
        let removed = match self.indexes.remove(name) {
            Some(index) => {
                self.prefix_map.remove(name, &index.key_prefixes);
                true
            }
            None => false,
        };
        if removed {
            self.save_index_meta_sidecar();
            // The `.tpost` goes with the definition — off-thread, and a
            // boot-time sweep catches a crash between the two writes.
            #[cfg(feature = "text-index")]
            if let Some(ref dir) = self.persist_dir {
                crate::text::persist_writer::writer()
                    .submit_delete(crate::text::postings_persist::postings_file_path(dir, name));
            }
            // Bump version AFTER successful drop (monotonicity-on-success contract).
            self.bump_version();
        }
        removed
    }

    /// Db-scoped variant of [`Self::drop_index`] (WS5a): refuses to drop an
    /// index owned by a different db.
    pub fn drop_index_for_db(&mut self, name: &[u8], db_index: u8) -> bool {
        match self.indexes.get(name) {
            Some(idx) if idx.db_index == db_index => self.drop_index(name),
            _ => false,
        }
    }

    /// FLUSHALL/FLUSHDB parity (persistence-review R3): reset every text
    /// index to an empty state (postings, term dicts, doc maps, TAG/NUMERIC
    /// indexes) while KEEPING the FT.CREATE schema — mirroring restart
    /// semantics. Without this, flushed hashes stayed matchable as ghost
    /// documents until the next restart.
    ///
    /// Clears indexes in EVERY logical db — the correct primitive for
    /// FLUSHALL. FLUSHDB must use [`Self::clear_all_contents_for_db`]
    /// instead (WS5a) — the two commands are not yet differentiated at the
    /// call sites, see the WS5a gap report.
    pub fn clear_all_contents(&mut self) {
        self.clear_contents_matching(|_| true);
    }

    /// Db-scoped variant of [`Self::clear_all_contents`] for FLUSHDB
    /// (WS5a): only resets indexes owned by `db_index`.
    pub fn clear_all_contents_for_db(&mut self, db_index: u8) {
        self.clear_contents_matching(|idx| idx.db_index == db_index);
    }

    #[cfg_attr(not(feature = "text-index"), allow(unused_variables))]
    fn clear_contents_matching(&mut self, predicate: impl Fn(&TextIndex) -> bool) {
        #[cfg(feature = "text-index")]
        {
            let mut any = false;
            for idx in self.indexes.values_mut() {
                if !predicate(idx) {
                    continue;
                }
                // Preserve db_index across the schema-only recreate -- a
                // fresh TextIndex::new_with_schema() defaults to db 0, which
                // would otherwise silently re-home the index to db 0 on
                // every FLUSH.
                let db_index = idx.db_index;
                let field_order = std::mem::take(&mut idx.field_order);
                let json = idx.json.take();
                let no_stop_words = idx.no_stop_words;
                *idx = TextIndex::new_with_schema(
                    idx.name.clone(),
                    idx.key_prefixes.clone(),
                    idx.text_fields.clone(),
                    idx.tag_fields.clone(),
                    idx.numeric_fields.clone(),
                    idx.bm25_config,
                );
                idx.db_index = db_index;
                idx.field_order = field_order;
                idx.json = json;
                idx.set_no_stop_words(no_stop_words);
                // The on-disk `.tpost` still holds the flushed docs: dirty
                // the empty index so the next flush overwrites it, rather
                // than leaving the next boot to load and then probe-delete
                // every one of them.
                idx.mark_dirty();
                any = true;
            }
            if any {
                self.bump_version();
            }
        }
        // Without the text-index feature no TextIndex constructor exists and
        // no documents can have been indexed — nothing to clear.
    }

    /// Get a read-only reference to a text index.
    ///
    /// NOTE (WS5a): NOT db-scoped — see [`Self::get_index_for_db`] and the
    /// WS5a gap report for the call-site migration.
    pub fn get_index(&self, name: &[u8]) -> Option<&TextIndex> {
        self.indexes.get(name)
    }

    /// Db-scoped variant of [`Self::get_index`] (WS5a).
    pub fn get_index_for_db(&self, name: &[u8], db_index: u8) -> Option<&TextIndex> {
        self.indexes
            .get(name)
            .filter(|idx| idx.db_index == db_index)
    }

    /// Get a mutable reference to a text index.
    ///
    /// NOTE (WS5a): NOT db-scoped — see [`Self::get_index_mut_for_db`].
    pub fn get_index_mut(&mut self, name: &[u8]) -> Option<&mut TextIndex> {
        self.indexes.get_mut(name)
    }

    /// Db-scoped variant of [`Self::get_index_mut`] (WS5a).
    pub fn get_index_mut_for_db(&mut self, name: &[u8], db_index: u8) -> Option<&mut TextIndex> {
        self.indexes
            .get_mut(name)
            .filter(|idx| idx.db_index == db_index)
    }

    /// Find all index names whose key_prefixes match the given key.
    ///
    /// NOTE (WS5a): NOT db-scoped — the HSET auto-index hook still calls
    /// this unscoped variant (see [`Self::find_matching_index_names_for_db`]
    /// and the WS5a gap report).
    ///
    /// O(key length) via the prefix map (an empty prefix list means "match
    /// all keys", an empty-string prefix likewise), never O(indexes).
    pub fn find_matching_index_names(&self, key: &[u8]) -> Vec<Bytes> {
        self.prefix_map.matching(key)
    }

    /// Db-scoped variant of [`Self::find_matching_index_names`] (WS5a).
    pub fn find_matching_index_names_for_db(&self, key: &[u8], db_index: u8) -> Vec<Bytes> {
        let mut matches = self.prefix_map.matching(key);
        matches.retain(|name| {
            self.indexes
                .get(name)
                .is_some_and(|index| index.db_index == db_index)
        });
        matches
    }

    /// The schema of an `ON JSON` index; `None` for an index of hashes.
    pub fn json_schema(
        &self,
        name: &[u8],
    ) -> Option<&std::sync::Arc<crate::json::schema::JsonSchema>> {
        self.indexes.get(name)?.json.as_ref()
    }

    /// Remove the document of `key` from every index database `db_index` owns
    /// (moon#1243). The key is gone from the keyspace, or its value is about to
    /// be indexed afresh.
    ///
    /// Free when the shard has no text index; otherwise one prefix lookup, and
    /// O(terms of the document) per index that holds it.
    pub fn remove_key_for_db(&mut self, key: &[u8], db_index: u8) {
        if self.indexes.is_empty() {
            return;
        }
        let names = self.find_matching_index_names_for_db(key, db_index);
        if names.is_empty() {
            return;
        }
        let key_hash = xxhash_rust::xxh64::xxh64(key, 0);
        let mut removed = false;
        for name in names {
            let Some(index) = self.indexes.get_mut(&name) else {
                continue;
            };
            removed |= index.remove_document(key_hash);
        }
        if removed {
            self.bump_version();
        }
    }

    /// Take `fields` of `key` out of every index of database `db_index`, and
    /// keep the rest of its document (`HDEL`). Same cost as writing them.
    pub fn remove_fields_for_db(&mut self, key: &[u8], fields: &[Bytes], db_index: u8) {
        use crate::protocol::Frame;
        if self.indexes.is_empty() || fields.is_empty() {
            return;
        }
        // An empty value is no terms, no tags and no number: writing it is
        // the removal, through the accounting the write path already has.
        let mut args: Vec<Frame> = Vec::with_capacity(fields.len() * 2);
        for field in fields {
            args.push(Frame::BulkString(field.clone()));
            args.push(Frame::BulkString(Bytes::new()));
        }
        let key_hash = xxhash_rust::xxh64::xxh64(key, 0);
        let mut changed = false;
        for name in self.find_matching_index_names_for_db(key, db_index) {
            let Some(index) = self.indexes.get_mut(&name) else {
                continue;
            };
            if !index.key_hash_to_doc_id.contains_key(&key_hash) || !index.declares_any(fields) {
                continue;
            }
            index.index_document(key_hash, key, &args);
            #[cfg(feature = "text-index")]
            {
                index.tag_index_document(key_hash, key, &args);
                index.numeric_index_document(key_hash, key, &args);
            }
            // No stamp while another field is still indexed: a boot derives
            // the document again.
            index.record_content_checksum(key_hash, &args);
            changed = true;
        }
        if changed {
            self.bump_version();
        }
    }

    /// List all index names (for FT._LIST).
    ///
    /// NOTE (WS5a): NOT db-scoped — see [`Self::index_names_for_db`].
    pub fn index_names(&self) -> Vec<Bytes> {
        self.indexes.keys().cloned().collect()
    }

    /// Db-scoped variant of [`Self::index_names`] (WS5a).
    pub fn index_names_for_db(&self, db_index: u8) -> Vec<Bytes> {
        self.indexes
            .iter()
            .filter(|(_, idx)| idx.db_index == db_index)
            .map(|(name, _)| name.clone())
            .collect()
    }

    /// Number of text indexes.
    pub fn index_count(&self) -> usize {
        self.indexes.len()
    }

    /// Save FST sidecar for a specific index. No-op if persist_dir not set.
    ///
    /// Called after `TextIndex::build_fst()` at FT.COMPACT time (D-11).
    ///
    /// Deprecated by [`Self::save_term_fst_sidecar_for_index`] (kernel M4,
    /// task #50), which persists the term dictionary the FST's ids were
    /// built against in the same atomic write -- kept only for the existing
    /// FST-only roundtrip unit tests below; production code should call the
    /// combined saver instead.
    #[cfg(feature = "text-index")]
    #[cfg(test)]
    pub fn save_fst_sidecar_for_index(&self, index_name: &[u8]) {
        if let Some(ref dir) = self.persist_dir {
            if let Some(idx) = self.indexes.get(index_name) {
                let fst_data: Vec<Option<&[u8]>> = idx
                    .fst_maps
                    .iter()
                    .map(|opt| opt.as_ref().map(|m| m.as_fst().as_bytes()))
                    .collect();
                if let Err(e) =
                    crate::text::index_persist::save_fst_sidecar(dir, index_name, &fst_data)
                {
                    tracing::warn!(
                        "Failed to save FST sidecar for {}: {}",
                        String::from_utf8_lossy(index_name),
                        e
                    );
                }
            }
        }
    }

    /// Save the combined term-dict + FST sidecar for a specific index.
    /// No-op if persist_dir not set. Called after `TextIndex::build_fst()`
    /// at FT.COMPACT time (kernel M4, task #50 -- supersedes the FST-only
    /// sidecar so the loaded FST's ids are always backed by a matching term
    /// dictionary).
    #[cfg(feature = "text-index")]
    pub fn save_term_fst_sidecar_for_index(&self, index_name: &[u8]) {
        let Some(ref dir) = self.persist_dir else {
            return;
        };
        let Some(idx) = self.indexes.get(index_name) else {
            return;
        };
        let fields: Vec<crate::text::index_persist::FieldTermFstSidecar> = idx
            .field_term_dicts
            .iter()
            .enumerate()
            .map(|(field_idx, dict)| {
                let terms: Vec<(String, u32)> =
                    dict.iter().map(|(t, &id)| (t.to_owned(), id)).collect();
                let fst_bytes = idx
                    .fst_maps
                    .get(field_idx)
                    .and_then(|m| m.as_ref())
                    .map(|m| m.as_fst().as_bytes().to_vec());
                crate::text::index_persist::FieldTermFstSidecar {
                    next_id: dict.next_id(),
                    fst_high_water_mark: dict.fst_high_water_mark,
                    terms,
                    fst_bytes,
                }
            })
            .collect();
        if let Err(e) = crate::text::index_persist::save_term_fst_sidecar(dir, index_name, &fields)
        {
            tracing::warn!(
                "Failed to save term-dict+FST sidecar for {}: {}",
                String::from_utf8_lossy(index_name),
                e
            );
        }
    }

    /// Load FST-only sidecars for all indexes (legacy, id-space UNSAFE).
    ///
    /// # Deliberately NOT called during startup/recovery — do not wire this in
    ///
    /// It was wired into shard recovery once (kernel-m2-brief-2026-07-12.md,
    /// K3 site 3) and reverted after adversarial review found it corrupts
    /// FUZZY/PREFIX search results. The failure chain:
    ///
    /// 1. `TermDictionary::get_or_insert` assigns `term_id`s sequentially by
    ///    first-encounter order.
    /// 2. After a restart, the auto-reindex rescan rebuilds every text
    ///    index's term dictionary from `DashTable` hash-iteration order,
    ///    which is **not reproducible** across restarts — the same corpus
    ///    can assign completely different `term_id`s to the same terms.
    /// 3. The `.fst` sidecar on disk bakes in the OLD generation's
    ///    `term_id`s, with no corpus fingerprint tying it to the specific
    ///    term-dict generation it was built from.
    /// 4. `fst_high_water_mark` stays `0`, so nothing stops `expand_terms`
    ///    from merging stale-FST ids that now collide with unrelated,
    ///    freshly-assigned ids from the new generation — silently wrong
    ///    search results, not even a detectable error.
    ///
    /// Fixed by [`Self::load_term_fst_sidecars`] (kernel M4, task #50),
    /// which persists AND restores the term dictionary itself before the
    /// keyspace rescan runs, so ids never drift out from under a loaded
    /// FST. This FST-only function is kept solely for its own pre-existing
    /// roundtrip unit tests and must stay uncalled in production.
    #[cfg(feature = "text-index")]
    #[cfg(test)]
    pub fn load_fst_sidecars(&mut self) {
        if let Some(ref dir) = self.persist_dir {
            let dir = dir.clone();
            let names: Vec<Bytes> = self.indexes.keys().cloned().collect();
            for name in names {
                match crate::text::index_persist::load_fst_sidecar(&dir, name.as_ref()) {
                    Ok(field_fsts) if !field_fsts.is_empty() => {
                        if let Some(idx) = self.indexes.get_mut(name.as_ref()) {
                            for (field_idx, fst_bytes_opt) in field_fsts.into_iter().enumerate() {
                                if field_idx < idx.fst_maps.len() {
                                    if let Some(bytes) = fst_bytes_opt {
                                        match fst::Map::new(bytes) {
                                            // K4 (P0 fix): route through set_fst_map so the
                                            // resident_bytes_extra accounting stays in sync
                                            // (same helper build_fst uses).
                                            Ok(map) => idx.set_fst_map(field_idx, Some(map)),
                                            Err(e) => tracing::warn!(
                                                "FST load failed for {}[{}]: {}",
                                                String::from_utf8_lossy(name.as_ref()),
                                                field_idx,
                                                e
                                            ),
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Ok(_) => {} // No sidecar — ok, fst_maps stay None
                    Err(e) => tracing::warn!(
                        "Failed to load FST sidecar for {}: {}",
                        String::from_utf8_lossy(name.as_ref()),
                        e
                    ),
                }
            }
        }
    }

    /// Load term-dict + FST sidecars for all indexes -- the SAFE loader
    /// (kernel M4, task #50).
    ///
    /// MUST be called after `create_index` has restored the index schemas
    /// from `text-indexes.meta` and BEFORE the keyspace auto-reindex rescan
    /// runs any `index_document` calls -- see `src/shard/event_loop.rs`'s
    /// recovery sequencing. Seeding `field_term_dicts` first makes the
    /// rescan's `TermDictionary::get_or_insert` calls resolve already-known
    /// terms to their PERSISTED ids (not fresh ones), and only ever assign
    /// brand-new ids (continuing from the persisted `next_id`) to terms that
    /// are genuinely new since the sidecar was written. That is what makes
    /// loading the FST alongside it safe: the FST's baked-in ids and the
    /// live term dictionary's ids are now the same id-space by construction.
    ///
    /// Fail-closed per index: any missing, truncated, corrupt,
    /// version-mismatched, or field-count-mismatched (schema changed since
    /// the sidecar was written) sidecar causes that index to be skipped
    /// entirely -- both the term dict AND the FST stay at their fresh-start
    /// state, identical to today's always-rescan behavior. Never partially
    /// apply a sidecar (e.g. seed the dict but skip a corrupt FST, or vice
    /// versa) -- that would silently reintroduce the id-space mismatch this
    /// function exists to prevent.
    // ── `.tpost` postings persistence ────────────────────────────────────
    //
    // `docs/internal/text-postings-persistence.md`. Encoding runs here, on
    // the shard thread (CPU only); every syscall runs on
    // `text::persist_writer`'s thread.

    /// Encode dirty indexes that are due (see `TextIndex::persist_due`) and
    /// hand the bytes to the writer, stopping once `budget` is spent (at
    /// least one index per call) or the writer is `MAX_PENDING_BYTES`
    /// behind. Returns how many indexes were encoded. The 1 s tick of both
    /// event-loop legs calls this.
    #[cfg(feature = "text-index")]
    pub fn persist_dirty_postings(&mut self, budget: std::time::Duration) -> usize {
        let Some(dir) = self.persist_dir.clone() else {
            return 0;
        };
        let writer = crate::text::persist_writer::writer();
        let started = std::time::Instant::now();
        let mut encoded = 0usize;
        for idx in self.indexes.values_mut() {
            if encoded > 0 && started.elapsed() >= budget {
                break;
            }
            let now = std::time::Instant::now();
            if !idx.persist_due(now) {
                continue;
            }
            if writer.pending_bytes() >= crate::text::persist_writer::MAX_PENDING_BYTES {
                break;
            }
            let bytes = idx.encode_for_persist(now);
            writer.submit_write(
                crate::text::postings_persist::postings_file_path(&dir, &idx.name),
                bytes,
            );
            encoded += 1;
        }
        encoded
    }

    /// Shutdown: encode EVERYTHING dirty (no duty cycle, no budget) and wait
    /// for the writer to land it. The error is the first write failure, if
    /// any — the caller logs it; the next boot rebuilds those indexes.
    #[cfg(feature = "text-index")]
    pub fn persist_all_postings_and_wait(
        &mut self,
        timeout: std::time::Duration,
    ) -> std::io::Result<usize> {
        let Some(dir) = self.persist_dir.clone() else {
            return Ok(0);
        };
        let writer = crate::text::persist_writer::writer();
        let mut encoded = 0usize;
        for idx in self.indexes.values_mut() {
            if !idx.is_dirty() {
                continue;
            }
            let bytes = idx.encode_for_persist(std::time::Instant::now());
            writer.submit_write(
                crate::text::postings_persist::postings_file_path(&dir, &idx.name),
                bytes,
            );
            encoded += 1;
        }
        writer.flush_blocking(timeout)?;
        Ok(encoded)
    }

    /// Boot: for every (empty, just-restored) index try its `.tpost`. Every
    /// failure is logged and leaves that index on the rebuild path; the
    /// caller records the returned `(name, doc_count)` pairs with
    /// `TextRecoveryState::mark_loaded`. `yield_every` lets the caller
    /// interleave `cooperative_yield` between batches: this loads at most
    /// that many indexes per call starting at `cursor` and returns the next
    /// cursor (`None` when done).
    #[cfg(feature = "text-index")]
    pub fn load_postings_files(
        &mut self,
        names: &[Bytes],
        cursor: usize,
        batch: usize,
        loaded: &mut Vec<(Bytes, usize)>,
    ) -> Option<usize> {
        let dir = self.persist_dir.clone()?;
        let end = cursor.saturating_add(batch).min(names.len());
        for name in &names[cursor..end] {
            let Some(idx) = self.indexes.get_mut(name) else {
                continue;
            };
            let bytes = match crate::text::postings_persist::read_postings_file(&dir, name) {
                Ok(Some(b)) => b,
                Ok(None) => continue,
                Err(e) => {
                    tracing::warn!(
                        "text index {}: .tpost unreadable, rebuilding from the keyspace: {e}",
                        String::from_utf8_lossy(name)
                    );
                    continue;
                }
            };
            let persisted = match crate::text::postings_persist::decode(&bytes) {
                Ok(p) => p,
                Err(e) => {
                    tracing::warn!(
                        "text index {}: .tpost rejected ({e}), rebuilding from the keyspace",
                        String::from_utf8_lossy(name)
                    );
                    continue;
                }
            };
            let doc_count = persisted.docs.len();
            match idx.install_recovered(persisted) {
                Ok(()) => loaded.push((name.clone(), doc_count)),
                Err(reason) => tracing::warn!(
                    "text index {}: .tpost does not match the live definition ({reason}), rebuilding from the keyspace",
                    String::from_utf8_lossy(name)
                ),
            }
        }
        (end < names.len()).then_some(end)
    }

    /// Delete `.tpost` files that belong to no index in this store (dropped
    /// between the definition write and the file delete, or written by an
    /// index that no longer exists). Boot-time, after the reconcile.
    #[cfg(feature = "text-index")]
    pub fn sweep_orphan_postings_files(&self) {
        let Some(ref dir) = self.persist_dir else {
            return;
        };
        let known: std::collections::HashSet<std::ffi::OsString> = self
            .indexes
            .keys()
            .filter_map(|n| {
                crate::text::postings_persist::postings_file_path(dir, n)
                    .file_name()
                    .map(|f| f.to_os_string())
            })
            .collect();
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let file_name = entry.file_name();
            if !file_name.to_string_lossy().ends_with(".tpost") || known.contains(&file_name) {
                continue;
            }
            tracing::info!(
                "sweeping orphan text postings file {}",
                entry.path().display()
            );
            crate::text::persist_writer::writer().submit_delete(entry.path());
        }
    }

    #[cfg(feature = "text-index")]
    pub fn load_term_fst_sidecars(&mut self) {
        let Some(ref dir) = self.persist_dir else {
            return;
        };
        let dir = dir.clone();
        let names: Vec<Bytes> = self.indexes.keys().cloned().collect();
        for name in names {
            let loaded = match crate::text::index_persist::load_term_fst_sidecar(
                &dir,
                name.as_ref(),
            ) {
                Ok(Some(fields)) => fields,
                Ok(None) => continue, // no sidecar -- fresh start, today's behavior
                Err(e) => {
                    tracing::warn!(
                        "Term-dict+FST sidecar for {} failed to load, falling back to full rescan: {}",
                        String::from_utf8_lossy(name.as_ref()),
                        e
                    );
                    continue;
                }
            };

            let Some(idx) = self.indexes.get_mut(name.as_ref()) else {
                continue;
            };
            if idx.recovered_from_sidecar {
                // Already populated from `.tpost`, which carries the same
                // dictionaries and FSTs: seeding again would replace live
                // ids with an older generation's.
                continue;
            }
            if loaded.len() != idx.field_term_dicts.len() {
                // Schema changed (field count differs) since the sidecar
                // was written -- stale, fail closed.
                tracing::warn!(
                    "Term-dict+FST sidecar for {} has {} field(s), index has {} -- stale sidecar, falling back to full rescan",
                    String::from_utf8_lossy(name.as_ref()),
                    loaded.len(),
                    idx.field_term_dicts.len()
                );
                continue;
            }

            // Build every field's TermDictionary BEFORE mutating anything on
            // `idx`, so a single bad field aborts the whole index cleanly
            // (all-or-nothing per index).
            let mut rebuilt_dicts = Vec::with_capacity(loaded.len());
            let mut ok = true;
            for field in &loaded {
                match TermDictionary::from_pairs(
                    field.terms.clone(),
                    field.next_id,
                    field.fst_high_water_mark,
                ) {
                    Some(dict) => rebuilt_dicts.push(dict),
                    None => {
                        ok = false;
                        break;
                    }
                }
            }
            if !ok || rebuilt_dicts.len() != loaded.len() {
                tracing::warn!(
                    "Term-dict+FST sidecar for {} is internally inconsistent -- falling back to full rescan",
                    String::from_utf8_lossy(name.as_ref())
                );
                continue;
            }

            for (field_idx, (dict, field)) in rebuilt_dicts.into_iter().zip(loaded).enumerate() {
                idx.field_term_dicts[field_idx] = dict;
                if let Some(fst_bytes) = field.fst_bytes {
                    match fst::Map::new(fst_bytes) {
                        Ok(map) => idx.set_fst_map(field_idx, Some(map)),
                        Err(e) => tracing::warn!(
                            "FST bytes for {}[{}] failed to parse despite a valid term-dict sidecar: {}",
                            String::from_utf8_lossy(name.as_ref()),
                            field_idx,
                            e
                        ),
                    }
                }
            }
            idx.recovered_from_sidecar = true;
        }
    }
}

#[cfg(test)]
#[cfg(feature = "text-index")]
mod tests {
    use super::*;

    /// Build a minimal TextIndex with a single TEXT field named "body"
    /// and index N documents. Used by multiple tests.
    fn make_index_with_docs(docs: &[(&str, &str)]) -> TextIndex {
        use crate::protocol::Frame;
        use crate::text::types::BM25Config;
        let field = TextFieldDef::new(Bytes::from_static(b"body"));
        let mut idx = TextIndex::new(
            Bytes::from_static(b"test_idx"),
            Vec::new(),
            vec![field],
            BM25Config::default(),
        );
        for (i, (key, text)) in docs.iter().enumerate() {
            let key_hash = i as u64;
            let args = vec![
                Frame::BulkString(Bytes::from_static(b"body")),
                Frame::BulkString(Bytes::copy_from_slice(text.as_bytes())),
            ];
            idx.index_document(key_hash, key.as_bytes(), &args);
        }
        idx
    }

    /// The prefix map behind `find_matching_index_names` must track every
    /// create/restore/drop exactly — a stale entry means an HSET silently
    /// skips (or double-feeds) an index. Checked against the brute-force
    /// `starts_with` walk it replaced, including the "no prefixes = match
    /// all" text-store rule.
    #[test]
    fn prefix_map_tracks_create_restore_and_drop() {
        fn idx(name: &str, prefixes: &[&str], db: u8) -> TextIndex {
            let mut i = TextIndex::new(
                Bytes::from(name.to_owned()),
                prefixes
                    .iter()
                    .map(|p| Bytes::from((*p).to_owned()))
                    .collect(),
                vec![TextFieldDef::new(Bytes::from_static(b"body"))],
                crate::text::types::BM25Config::default(),
            );
            i.db_index = db;
            i
        }
        fn brute(store: &TextStore, key: &[u8], db: Option<u8>) -> Vec<Bytes> {
            let mut v: Vec<Bytes> = store
                .indexes
                .iter()
                .filter(|(_, i)| db.is_none_or(|d| i.db_index == d))
                .filter(|(_, i)| {
                    i.key_prefixes.is_empty() || i.key_prefixes.iter().any(|p| key.starts_with(p))
                })
                .map(|(n, _)| n.clone())
                .collect();
            v.sort();
            v
        }
        let keys: [&[u8]; 6] = [b"doc:1", b"doc:x:9", b"user:1", b"", b"zzz", b"d"];
        let check = |store: &TextStore| {
            for key in keys {
                let mut got = store.find_matching_index_names(key);
                got.sort();
                assert_eq!(got, brute(store, key, None), "key {:?}", key);
                for db in [0u8, 1] {
                    let mut got = store.find_matching_index_names_for_db(key, db);
                    got.sort();
                    assert_eq!(got, brute(store, key, Some(db)), "key {:?} db {db}", key);
                }
            }
        };

        let mut store = TextStore::new();
        store
            .create_index(Bytes::from_static(b"a"), idx("a", &["doc:"], 0))
            .unwrap();
        store
            .restore_index(Bytes::from_static(b"b"), idx("b", &["doc:", "user:"], 1))
            .unwrap();
        store
            .create_index(Bytes::from_static(b"all"), idx("all", &[], 0))
            .unwrap();
        store
            .create_index(Bytes::from_static(b"deep"), idx("deep", &["doc:x:"], 0))
            .unwrap();
        check(&store);

        assert!(store.drop_index(b"b"));
        assert!(!store.drop_index(b"b"), "second drop is a no-op");
        check(&store);
        assert!(store.drop_index(b"all"));
        check(&store);
        assert!(
            store
                .restore_index(Bytes::from_static(b"a"), idx("a", &["other:"], 0))
                .is_err(),
            "duplicate name is refused and must not register its prefixes"
        );
        check(&store);
        assert!(store.find_matching_index_names(b"other:1").is_empty());
    }

    /// WS5a (db-scoped indexes): TextStore db-tagged variants mirror the
    /// VectorStore ones (`src/vector/store.rs` `mod ws5a_db_scoping`).
    mod ws5a_db_scoping {
        use super::*;

        fn make_text_index(name: &str, prefix: &str, db_index: u8) -> TextIndex {
            let field = TextFieldDef::new(Bytes::from_static(b"body"));
            let mut idx = TextIndex::new(
                Bytes::from(name.to_owned()),
                vec![Bytes::from(prefix.to_owned())],
                vec![field],
                crate::text::types::BM25Config::default(),
            );
            idx.db_index = db_index;
            idx
        }

        #[test]
        fn get_index_for_db_is_invisible_cross_db() {
            let mut store = TextStore::new();
            store
                .create_index(
                    Bytes::from_static(b"idx"),
                    make_text_index("idx", "doc:", 3),
                )
                .unwrap();

            assert!(store.get_index_for_db(b"idx", 3).is_some());
            assert!(store.get_index_for_db(b"idx", 0).is_none());
            // Legacy unscoped accessor keeps its historical (global) behavior.
            assert!(store.get_index(b"idx").is_some());
        }

        #[test]
        fn index_names_for_db_filters_by_owner() {
            let mut store = TextStore::new();
            store
                .create_index(Bytes::from_static(b"a"), make_text_index("a", "doc:", 0))
                .unwrap();
            store
                .create_index(Bytes::from_static(b"b"), make_text_index("b", "doc:", 1))
                .unwrap();

            assert_eq!(store.index_names_for_db(0), vec![Bytes::from_static(b"a")]);
            assert_eq!(store.index_names_for_db(1), vec![Bytes::from_static(b"b")]);
            assert_eq!(store.index_names().len(), 2);
        }

        #[test]
        fn find_matching_index_names_for_db_scopes_auto_index() {
            let mut store = TextStore::new();
            store
                .create_index(
                    Bytes::from_static(b"db0idx"),
                    make_text_index("db0idx", "doc:", 0),
                )
                .unwrap();
            store
                .create_index(
                    Bytes::from_static(b"db1idx"),
                    make_text_index("db1idx", "doc:", 1),
                )
                .unwrap();

            assert_eq!(
                store.find_matching_index_names_for_db(b"doc:1", 0),
                vec![Bytes::from_static(b"db0idx")]
            );
            assert_eq!(
                store.find_matching_index_names_for_db(b"doc:1", 1),
                vec![Bytes::from_static(b"db1idx")]
            );
            assert_eq!(store.find_matching_index_names(b"doc:1").len(), 2);
        }

        #[test]
        fn clear_all_contents_for_db_leaves_other_dbs_untouched_and_preserves_db_index() {
            let mut store = TextStore::new();
            store
                .create_index(
                    Bytes::from_static(b"db0idx"),
                    make_text_index("db0idx", "doc:", 0),
                )
                .unwrap();
            store
                .create_index(
                    Bytes::from_static(b"db1idx"),
                    make_text_index("db1idx", "doc:", 1),
                )
                .unwrap();

            store.clear_all_contents_for_db(0);

            // Definitions survive in both dbs, and db_index is preserved
            // across the schema-only recreate (not silently reset to 0).
            assert_eq!(store.index_count(), 2);
            assert_eq!(store.get_index(b"db0idx").unwrap().db_index, 0);
            assert_eq!(store.get_index(b"db1idx").unwrap().db_index, 1);
        }

        #[test]
        fn drop_index_for_db_refuses_cross_db_drop() {
            let mut store = TextStore::new();
            store
                .create_index(
                    Bytes::from_static(b"idx"),
                    make_text_index("idx", "doc:", 3),
                )
                .unwrap();

            assert!(!store.drop_index_for_db(b"idx", 0));
            assert_eq!(store.index_count(), 1);
            assert!(store.drop_index_for_db(b"idx", 3));
            assert_eq!(store.index_count(), 0);
        }
    }

    #[test]
    fn test_search_field_basic() {
        // doc 0: "machine vision", doc 1: "deep learning", doc 2: "machine learning deep"
        let idx = make_index_with_docs(&[
            ("doc:0", "machine vision"),
            ("doc:1", "deep learning"),
            ("doc:2", "machine learning deep"),
        ]);

        // "machine" AND "learning": only doc 2 should match
        // Terms go through the same stemmer as indexing (English Snowball)
        // "machine" -> "machin", "learning" -> "learn"
        let terms = vec!["machin".to_string(), "learn".to_string()];
        let results = idx.search_field(0, &terms, None, None, 10);

        assert_eq!(results.len(), 1, "Only doc:2 matches both terms");
        assert_eq!(results[0].key.as_ref(), b"doc:2");
        assert!(results[0].score > 0.0, "BM25 score must be positive");
    }

    #[test]
    fn test_search_field_score_ordering() {
        // doc 0: "machine" appears once, doc 1: "machine machine machine" (higher TF)
        let idx = make_index_with_docs(&[
            ("doc:0", "machine vision"),
            ("doc:1", "machine machine machine"),
        ]);

        let terms = vec!["machin".to_string()];
        let results = idx.search_field(0, &terms, None, None, 10);

        assert_eq!(results.len(), 2, "Both docs contain 'machine'");
        // doc:1 has higher TF -> higher BM25 -> should be first (descending sort)
        assert!(
            results[0].score >= results[1].score,
            "Results must be sorted descending by score"
        );
        assert_eq!(
            results[0].key.as_ref(),
            b"doc:1",
            "doc:1 with higher TF should rank first"
        );
    }

    #[test]
    fn test_search_field_global_idf() {
        // doc 0: "machine", doc 1: "machine learning"
        let idx = make_index_with_docs(&[("doc:0", "machine"), ("doc:1", "machine learning")]);

        let terms = vec!["machin".to_string()];

        // Without global override: use local stats (2 docs, df=2 for "machine")
        let local_results = idx.search_field(0, &terms, None, None, 10);
        assert_eq!(local_results.len(), 2);

        // With global_df override: simulate cross-shard context where "machin" has df=10 globally
        // and N=100 total docs across all shards
        let mut global_df = HashMap::new();
        global_df.insert("machin".to_string(), 10u32);
        let global_results = idx.search_field(0, &terms, Some(&global_df), Some(100), 10);
        assert_eq!(global_results.len(), 2);

        // Scores differ when global IDF is used (df=10/N=100 vs df=2/N=2)
        // Both sets return 2 results; just verify global path produces valid positive scores
        for r in &global_results {
            assert!(r.score >= 0.0, "Score must be non-negative");
        }
    }

    #[test]
    fn test_search_field_missing_term() {
        let idx = make_index_with_docs(&[("doc:0", "machine vision"), ("doc:1", "deep learning")]);

        // "xyznonexistent" is not in the index: AND semantics -> empty result
        let terms = vec!["xyznonexist".to_string()];
        let results = idx.search_field(0, &terms, None, None, 10);
        assert!(results.is_empty(), "Missing term must return empty Vec");

        // Two terms where one is missing: still empty
        let terms2 = vec!["machin".to_string(), "xyznonexist".to_string()];
        let results2 = idx.search_field(0, &terms2, None, None, 10);
        assert!(
            results2.is_empty(),
            "AND with missing term must return empty Vec"
        );
    }

    #[test]
    fn test_doc_freq_for_terms() {
        // doc 0: "machine vision", doc 1: "machine learning", doc 2: "deep learning"
        let idx = make_index_with_docs(&[
            ("doc:0", "machine vision"),
            ("doc:1", "machine learning"),
            ("doc:2", "deep learning"),
        ]);

        let terms = vec![
            "machin".to_string(),
            "learn".to_string(),
            "vision".to_string(),
        ];
        let (df_pairs, n) = idx.doc_freq_for_terms(0, &terms);

        assert_eq!(n, 3, "3 docs total");
        // Find each term's df
        let machin_df = df_pairs
            .iter()
            .find(|(t, _)| t == "machin")
            .map(|(_, df)| *df)
            .unwrap_or(0);
        let learn_df = df_pairs
            .iter()
            .find(|(t, _)| t == "learn")
            .map(|(_, df)| *df)
            .unwrap_or(0);
        let vision_df = df_pairs
            .iter()
            .find(|(t, _)| t == "vision")
            .map(|(_, df)| *df)
            .unwrap_or(0);

        assert_eq!(machin_df, 2, "'machine' appears in doc:0 and doc:1");
        assert_eq!(learn_df, 2, "'learning' appears in doc:1 and doc:2");
        assert_eq!(vision_df, 1, "'vision' appears only in doc:0");
    }

    #[test]
    fn test_build_fst_and_search_field_or() {
        // doc:0 "machine vision", doc:1 "deep learning", doc:2 "machine learning deep"
        let mut idx = make_index_with_docs(&[
            ("doc:0", "machine vision"),
            ("doc:1", "deep learning"),
            ("doc:2", "machine learning deep"),
        ]);

        // Build FST from current TermDictionary
        idx.build_fst();

        // fst_maps[0] should now be Some
        assert!(
            idx.fst_maps[0].is_some(),
            "FST map should be built after build_fst()"
        );

        // Expand "machin" (stemmed "machine") via expand_terms with Exact modifier
        let term_ids = idx.expand_terms(0, "machin", &TermModifier::Exact);
        assert_eq!(term_ids.len(), 1, "Exact 'machin' should find 1 term_id");

        // search_field_or with the expanded ids (OR: docs 0 and 2 both have "machin")
        let results = idx.search_field_or(0, &term_ids, None, None, 10);
        assert_eq!(
            results.len(),
            2,
            "OR search for 'machin' should match doc:0 and doc:2"
        );
        // All results should have positive scores
        for r in &results {
            assert!(r.score > 0.0, "BM25 score must be positive");
        }
    }

    #[test]
    fn test_expand_terms_exact() {
        let idx = make_index_with_docs(&[("doc:0", "machine vision")]);
        // "machin" is the stemmed form of "machine" stored in TermDictionary
        let ids = idx.expand_terms(0, "machin", &TermModifier::Exact);
        assert_eq!(ids.len(), 1, "Exact term lookup should return 1 id");

        // Non-existent term returns empty
        let missing = idx.expand_terms(0, "xyz_nonexistent", &TermModifier::Exact);
        assert!(missing.is_empty(), "Missing term should return empty Vec");
    }

    #[test]
    fn test_expand_terms_fuzzy_no_fst() {
        // When fst_maps is None, fuzzy should fall back to HashMap brute-force
        let idx = make_index_with_docs(&[("doc:0", "machine vision")]);
        // fst_maps[0] is None (no build_fst called)
        assert!(
            idx.fst_maps[0].is_none(),
            "fst_maps should be None initially"
        );

        // "machn" is edit-distance 1 from "machin" — brute-force should find it
        let ids = idx.expand_terms(0, "machn", &TermModifier::Fuzzy(1));
        assert!(
            !ids.is_empty(),
            "Fuzzy without FST should still find 'machin' via HashMap brute-force"
        );
    }

    #[test]
    fn test_fst_sidecar_roundtrip() {
        use crate::text::index_persist::{load_fst_sidecar, save_fst_sidecar};

        let tmp = tempfile::tempdir().expect("tempdir");

        // Build two mock field FSTs (just simple byte vecs for testing format)
        let field0_bytes = b"some_fst_bytes_field0";
        let field1_bytes: Option<&[u8]> = None; // field 1 has no FST

        let fst_data: Vec<Option<&[u8]>> = vec![Some(field0_bytes), field1_bytes];
        save_fst_sidecar(tmp.path(), b"test_idx", &fst_data).expect("save FST sidecar");

        let loaded = load_fst_sidecar(tmp.path(), b"test_idx").expect("load FST sidecar");
        assert_eq!(loaded.len(), 2, "Should have 2 field entries");
        assert!(loaded[0].is_some(), "Field 0 should have FST bytes");
        assert_eq!(
            loaded[0].as_deref().unwrap(),
            field0_bytes,
            "Field 0 FST bytes should match"
        );
        assert!(loaded[1].is_none(), "Field 1 should be None");
    }

    #[test]
    fn test_fst_sidecar_missing_returns_empty() {
        use crate::text::index_persist::load_fst_sidecar;

        let tmp = tempfile::tempdir().expect("tempdir");
        // No file written — load should return empty Vec (not error)
        let loaded = load_fst_sidecar(tmp.path(), b"nonexistent_idx").expect("load");
        assert!(loaded.is_empty(), "Missing sidecar should return empty Vec");
    }

    // ── Kernel M4 (task #50): term-dict + FST sidecar durability ─────────

    /// Build a fresh TextStore of the same shape `make_index_with_docs`
    /// builds directly on TextIndex, so both the "before crash" and
    /// "after restart" sides of the equivalence test share one schema.
    fn make_store_with_docs(persist_dir: &std::path::Path, docs: &[(&str, &str)]) -> TextStore {
        use crate::protocol::Frame;
        use crate::text::types::BM25Config;
        let mut store = TextStore::new();
        store.set_persist_dir(persist_dir.to_path_buf());
        let field = TextFieldDef::new(Bytes::from_static(b"body"));
        let idx = TextIndex::new(
            Bytes::from_static(b"test_idx"),
            Vec::new(),
            vec![field],
            BM25Config::default(),
        );
        store
            .create_index(Bytes::from_static(b"test_idx"), idx)
            .expect("create_index");
        let idx = store.get_index_mut(b"test_idx").expect("index exists");
        for (i, (key, text)) in docs.iter().enumerate() {
            let args = vec![
                Frame::BulkString(Bytes::from_static(b"body")),
                Frame::BulkString(Bytes::copy_from_slice(text.as_bytes())),
            ];
            idx.index_document(i as u64, key.as_bytes(), &args);
        }
        store
    }

    /// The core equivalence gate for task #50: an index recovered from the
    /// `.tfst` sidecar (term-dict seed + rescan) must answer FUZZY and
    /// PREFIX queries -- which exercise the FST, not just the HashMap
    /// brute-force path -- IDENTICALLY to a from-scratch rebuilt index over
    /// the same corpus.
    #[test]
    fn load_term_fst_sidecars_survives_restart_and_matches_rebuilt() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let docs: &[(&str, &str)] = &[
            ("doc:0", "machine vision"),
            ("doc:1", "deep learning"),
            ("doc:2", "machine learning deep"),
        ];

        // "Before crash": build the index, compact (builds FST), persist
        // the combined term-dict+FST sidecar -- mirrors FT.COMPACT.
        let mut before = make_store_with_docs(tmp.path(), docs);
        {
            let idx = before.get_index_mut(b"test_idx").expect("index exists");
            idx.build_fst();
        }
        before.save_term_fst_sidecar_for_index(b"test_idx");

        let expected_fuzzy = {
            let idx = before.get_index(b"test_idx").expect("index exists");
            idx.expand_terms(0, "machn", &TermModifier::Fuzzy(1))
        };
        let expected_prefix = {
            let idx = before.get_index(b"test_idx").expect("index exists");
            idx.expand_terms(0, "lear", &TermModifier::Prefix)
        };
        assert!(!expected_fuzzy.is_empty(), "fixture sanity: fuzzy matches");
        assert!(
            !expected_prefix.is_empty(),
            "fixture sanity: prefix matches"
        );

        // "After restart": schema-only empty index (as `create_index`
        // restores from `text-indexes.meta`), THEN load_term_fst_sidecars
        // (seeds term dicts + FST BEFORE any doc is re-indexed), THEN the
        // keyspace rescan re-indexes the same docs -- exactly the sequence
        // wired in `src/shard/event_loop.rs`.
        let mut after = TextStore::new();
        after.set_persist_dir(tmp.path().to_path_buf());
        let field = TextFieldDef::new(Bytes::from_static(b"body"));
        let empty_idx = TextIndex::new(
            Bytes::from_static(b"test_idx"),
            Vec::new(),
            vec![field],
            crate::text::types::BM25Config::default(),
        );
        after
            .create_index(Bytes::from_static(b"test_idx"), empty_idx)
            .expect("create_index");
        after.load_term_fst_sidecars();
        assert!(
            after.get_index(b"test_idx").unwrap().recovered_from_sidecar,
            "sidecar was valid -- recovered_from_sidecar must be true"
        );
        {
            use crate::protocol::Frame;
            let idx = after.get_index_mut(b"test_idx").expect("index exists");
            for (i, (key, text)) in docs.iter().enumerate() {
                let args = vec![
                    Frame::BulkString(Bytes::from_static(b"body")),
                    Frame::BulkString(Bytes::copy_from_slice(text.as_bytes())),
                ];
                idx.index_document(i as u64, key.as_bytes(), &args);
            }
        }

        let actual_fuzzy = {
            let idx = after.get_index(b"test_idx").expect("index exists");
            idx.expand_terms(0, "machn", &TermModifier::Fuzzy(1))
        };
        let actual_prefix = {
            let idx = after.get_index(b"test_idx").expect("index exists");
            idx.expand_terms(0, "lear", &TermModifier::Prefix)
        };

        let sorted = |mut v: Vec<u32>| {
            v.sort_unstable();
            v
        };
        assert_eq!(
            sorted(actual_fuzzy),
            sorted(expected_fuzzy),
            "FUZZY term-id expansion after sidecar-recovered restart must match a from-scratch rebuild"
        );
        assert_eq!(
            sorted(actual_prefix),
            sorted(expected_prefix),
            "PREFIX term-id expansion after sidecar-recovered restart must match a from-scratch rebuild"
        );

        // And the search results built on top of those ids must match too.
        let expected_results = {
            let idx = before.get_index(b"test_idx").expect("index exists");
            let ids = idx.expand_terms(0, "machn", &TermModifier::Fuzzy(1));
            let mut r = idx.search_field_or(0, &ids, None, None, 10);
            r.sort_by(|a, b| a.key.cmp(&b.key));
            r.into_iter().map(|r| r.key).collect::<Vec<_>>()
        };
        let actual_results = {
            let idx = after.get_index(b"test_idx").expect("index exists");
            let ids = idx.expand_terms(0, "machn", &TermModifier::Fuzzy(1));
            let mut r = idx.search_field_or(0, &ids, None, None, 10);
            r.sort_by(|a, b| a.key.cmp(&b.key));
            r.into_iter().map(|r| r.key).collect::<Vec<_>>()
        };
        assert_eq!(actual_results, expected_results);
    }

    /// No `.tfst` sidecar on disk (fresh index, or FT.COMPACT was never
    /// called) -- `load_term_fst_sidecars` must be a silent no-op, leaving
    /// `recovered_from_sidecar` false and the term dict empty (today's
    /// full-rescan behavior).
    #[test]
    fn load_term_fst_sidecars_missing_is_noop() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let mut store = TextStore::new();
        store.set_persist_dir(tmp.path().to_path_buf());
        let field = TextFieldDef::new(Bytes::from_static(b"body"));
        let idx = TextIndex::new(
            Bytes::from_static(b"test_idx"),
            Vec::new(),
            vec![field],
            crate::text::types::BM25Config::default(),
        );
        store
            .create_index(Bytes::from_static(b"test_idx"), idx)
            .expect("create_index");

        store.load_term_fst_sidecars();

        let idx = store.get_index(b"test_idx").expect("index exists");
        assert!(!idx.recovered_from_sidecar);
        assert_eq!(idx.field_term_dicts[0].term_count(), 0);
    }

    /// A sidecar written for a 1-field schema must NOT be applied to an
    /// index that now has 2 fields (schema changed since the sidecar was
    /// written) -- fail closed rather than silently misapplying ids to the
    /// wrong field.
    #[test]
    fn load_term_fst_sidecars_field_count_mismatch_falls_back() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let docs: &[(&str, &str)] = &[("doc:0", "machine vision")];
        let mut before = make_store_with_docs(tmp.path(), docs);
        {
            let idx = before.get_index_mut(b"test_idx").expect("index exists");
            idx.build_fst();
        }
        before.save_term_fst_sidecar_for_index(b"test_idx");

        let mut after = TextStore::new();
        after.set_persist_dir(tmp.path().to_path_buf());
        let idx = TextIndex::new(
            Bytes::from_static(b"test_idx"),
            Vec::new(),
            vec![
                TextFieldDef::new(Bytes::from_static(b"body")),
                TextFieldDef::new(Bytes::from_static(b"body2")),
            ],
            crate::text::types::BM25Config::default(),
        );
        after
            .create_index(Bytes::from_static(b"test_idx"), idx)
            .expect("create_index");

        after.load_term_fst_sidecars();

        let idx = after.get_index(b"test_idx").expect("index exists");
        assert!(
            !idx.recovered_from_sidecar,
            "field-count mismatch must fail closed, not partially apply"
        );
        assert_eq!(idx.field_term_dicts[0].term_count(), 0);
        assert_eq!(idx.field_term_dicts[1].term_count(), 0);
    }

    // ── v0.1.10 G-1: BM25 AS_OF MVCC filter ──────────────────────────────

    /// Doc with no recorded insert_lsn (pre-MVCC) is always visible.
    #[test]
    fn test_is_doc_visible_at_pre_mvcc_doc_always_visible() {
        let idx = make_index_with_docs(&[("doc:0", "alpha")]);
        // No insert_lsn recorded (via index_document, not index_document_with_lsn)
        assert!(
            idx.is_doc_visible_at(0, 0),
            "as_of_lsn=0 always visible (no filter)"
        );
        assert!(
            idx.is_doc_visible_at(0, 100),
            "pre-MVCC doc visible at any AS_OF"
        );
    }

    /// Doc inserted at lsn=50 is visible at AS_OF>=50 and invisible before.
    #[test]
    fn test_is_doc_visible_at_honours_insert_lsn() {
        let mut idx = make_index_with_docs(&[("doc:post", "alpha")]);
        // Retrieve the doc_id that index_document assigned, then record insert_lsn
        let key_hash = 0u64;
        let doc_id = *idx.key_hash_to_doc_id.get(&key_hash).expect("doc indexed");
        idx.set_doc_insert_lsn(doc_id, 50);

        assert!(!idx.is_doc_visible_at(doc_id, 49), "AS_OF before insert");
        assert!(idx.is_doc_visible_at(doc_id, 50), "AS_OF == insert");
        assert!(idx.is_doc_visible_at(doc_id, 99), "AS_OF after insert");
    }

    /// search_field_as_of with as_of_lsn=0 passes through unchanged (regression guard).
    #[test]
    fn test_search_field_as_of_zero_lsn_passthrough() {
        let idx =
            make_index_with_docs(&[("doc:0", "alpha"), ("doc:1", "alpha"), ("doc:2", "alpha")]);
        let terms = vec!["alpha".to_string()];
        let baseline = idx.search_field(0, &terms, None, None, 10);
        let as_of = idx.search_field_as_of(0, &terms, None, None, 10, 0);
        assert_eq!(
            baseline.len(),
            as_of.len(),
            "as_of_lsn=0 must not drop hits"
        );
        // Ensure the same set of keys is returned
        let mut baseline_keys: Vec<&[u8]> = baseline.iter().map(|r| r.key.as_ref()).collect();
        let mut as_of_keys: Vec<&[u8]> = as_of.iter().map(|r| r.key.as_ref()).collect();
        baseline_keys.sort();
        as_of_keys.sort();
        assert_eq!(baseline_keys, as_of_keys);
    }

    /// search_field_as_of excludes post-snapshot docs.
    #[test]
    fn test_search_field_as_of_excludes_post_snapshot() {
        let mut idx = make_index_with_docs(&[
            ("doc:pre:0", "alpha"),
            ("doc:pre:1", "alpha"),
            ("doc:post:0", "alpha"),
            ("doc:post:1", "alpha"),
        ]);
        // Pre-snapshot: inserted at lsn 10, 20
        idx.set_doc_insert_lsn(*idx.key_hash_to_doc_id.get(&0).unwrap(), 10);
        idx.set_doc_insert_lsn(*idx.key_hash_to_doc_id.get(&1).unwrap(), 20);
        // Snapshot LSN = 25
        // Post-snapshot: inserted at lsn 30, 40
        idx.set_doc_insert_lsn(*idx.key_hash_to_doc_id.get(&2).unwrap(), 30);
        idx.set_doc_insert_lsn(*idx.key_hash_to_doc_id.get(&3).unwrap(), 40);

        let terms = vec!["alpha".to_string()];
        let results = idx.search_field_as_of(0, &terms, None, None, 10, 25);

        let keys: std::collections::HashSet<&[u8]> =
            results.iter().map(|r| r.key.as_ref()).collect();
        assert!(
            keys.contains(b"doc:pre:0".as_ref()),
            "pre-snapshot doc visible"
        );
        assert!(
            keys.contains(b"doc:pre:1".as_ref()),
            "pre-snapshot doc visible"
        );
        assert!(
            !keys.contains(b"doc:post:0".as_ref()),
            "post-snapshot doc excluded"
        );
        assert!(
            !keys.contains(b"doc:post:1".as_ref()),
            "post-snapshot doc excluded"
        );
    }

    /// `index_document_with_lsn` returns the assigned doc_id AND records insert_lsn.
    #[test]
    fn test_index_document_with_lsn_records_lsn_and_returns_doc_id() {
        use crate::protocol::Frame;
        use crate::text::types::BM25Config;
        let field = TextFieldDef::new(Bytes::from_static(b"body"));
        let mut idx = TextIndex::new(
            Bytes::from_static(b"t"),
            Vec::new(),
            vec![field],
            BM25Config::default(),
        );
        let args = vec![
            Frame::BulkString(Bytes::from_static(b"body")),
            Frame::BulkString(Bytes::from_static(b"alpha")),
        ];
        let doc_id = idx.index_document_with_lsn(42, b"doc:x", &args, 77);
        assert_eq!(doc_id, 0, "first doc gets id 0");
        assert_eq!(
            idx.doc_id_to_insert_lsn.get(&0).copied(),
            Some(77),
            "insert_lsn recorded"
        );
        assert!(idx.is_doc_visible_at(0, 77));
        assert!(!idx.is_doc_visible_at(0, 76));
    }

    // ── K4 accounting spine: TextIndex/TextStore resident_bytes ──────────

    #[test]
    fn resident_bytes_zero_for_empty_index() {
        let idx = make_index_with_docs(&[]);
        assert_eq!(idx.resident_bytes(), 0);
    }

    #[test]
    fn resident_bytes_grows_with_indexed_docs() {
        let empty = make_index_with_docs(&[]);
        let indexed = make_index_with_docs(&[
            ("doc:1", "the quick brown fox jumps over the lazy dog"),
            ("doc:2", "a completely different sentence about cats"),
        ]);
        assert!(
            indexed.resident_bytes() > empty.resident_bytes(),
            "indexed docs must grow resident_bytes: empty={} indexed={}",
            empty.resident_bytes(),
            indexed.resident_bytes()
        );
    }

    /// RED-first (K4 stage 2 contract): an empty `TextStore` must report 0,
    /// and creating an index + indexing documents must strictly grow the
    /// store-level total -- the aggregate the elastic memory budget's
    /// used-term (`ShardStoreMemory::text`) now sees.
    #[test]
    fn text_store_resident_bytes_grows_after_indexing() {
        let mut store = TextStore::new();
        assert_eq!(store.resident_bytes(), 0, "empty store reports 0");

        let idx = make_index_with_docs(&[
            ("doc:1", "the quick brown fox jumps over the lazy dog"),
            ("doc:2", "a completely different sentence about cats"),
            ("doc:3", "yet another document with distinct vocabulary"),
        ]);
        store
            .create_index(Bytes::from_static(b"test_idx"), idx)
            .expect("create_index");

        assert!(
            store.resident_bytes() > 0,
            "store with an indexed document must report > 0"
        );
    }

    /// K4 (P0 fix): RED-first -- the O(1) incremental accumulator
    /// (`resident_bytes_extra` plus the per-field `PostingStore`/
    /// `TermDictionary` caches) must never drift from a from-scratch
    /// ground-truth recompute, across a mixed sequence of: indexing N docs
    /// across TEXT + TAG + NUMERIC fields, an upsert that changes all three,
    /// an FST build (structural resync event), a partial hard-delete, and
    /// draining the index back to empty.
    #[test]
    fn resident_bytes_matches_ground_truth_after_mixed_mutations() {
        use crate::protocol::Frame;
        use crate::text::types::{NumericFieldDef, TagFieldDef};

        let text_field = TextFieldDef::new(Bytes::from_static(b"body"));
        let tag_field = TagFieldDef {
            field_name: Bytes::from_static(b"status"),
            separator: b',',
            case_sensitive: false,
            sortable: false,
            noindex: false,
        };
        let numeric_field = NumericFieldDef {
            field_name: Bytes::from_static(b"score"),
            sortable: false,
            noindex: false,
        };
        let mut idx = TextIndex::new_with_schema(
            Bytes::from_static(b"mixed_idx"),
            Vec::new(),
            vec![text_field],
            vec![tag_field],
            vec![numeric_field],
            BM25Config::default(),
        );
        assert_eq!(idx.resident_bytes(), idx.resident_bytes_ground_truth());

        let make_args = |body: &str, status: &str, score: &str| {
            vec![
                Frame::BulkString(Bytes::from_static(b"body")),
                Frame::BulkString(Bytes::copy_from_slice(body.as_bytes())),
                Frame::BulkString(Bytes::from_static(b"status")),
                Frame::BulkString(Bytes::copy_from_slice(status.as_bytes())),
                Frame::BulkString(Bytes::from_static(b"score")),
                Frame::BulkString(Bytes::copy_from_slice(score.as_bytes())),
            ]
        };

        // K4 (P0 fix): use the REAL xxh64 hash of the key, not a synthetic
        // index -- `remove_doc_by_doc_id` recomputes `key_hash` from the
        // stored key bytes via `xxhash_rust::xxh64::xxh64` to evict
        // `key_hash_to_doc_id` (production callers, e.g. `spsc_handler.rs`,
        // always pass the real hash). A synthetic key_hash would desync that
        // recomputation from the map's actual key, silently leaking the
        // `key_hash_to_doc_id` entry while still uncharging it -- a test-only
        // trap, not a production accounting bug.
        let key_hash_of = |key: &str| xxhash_rust::xxh64::xxh64(key.as_bytes(), 0);

        let docs = [
            ("doc:1", "the quick brown fox", "open,urgent", "1.5"),
            ("doc:2", "a lazy dog sleeps", "closed", "2.0"),
            ("doc:3", "quick fox jumps again", "open", "3.5"),
        ];
        for (key, body, status, score) in docs {
            let key_hash = key_hash_of(key);
            let args = make_args(body, status, score);
            idx.index_document(key_hash, key.as_bytes(), &args);
            idx.tag_index_document(key_hash, key.as_bytes(), &args);
            idx.numeric_index_document(key_hash, key.as_bytes(), &args);
            assert_eq!(
                idx.resident_bytes(),
                idx.resident_bytes_ground_truth(),
                "drift after indexing {key}"
            );
        }

        // Upsert doc:1 -- new TEXT + TAG + NUMERIC content on the same key.
        let key_hash = key_hash_of("doc:1");
        let args = make_args("totally different body text", "closed", "9.9");
        idx.index_document(key_hash, b"doc:1", &args);
        idx.tag_index_document(key_hash, b"doc:1", &args);
        idx.numeric_index_document(key_hash, b"doc:1", &args);
        assert_eq!(idx.resident_bytes(), idx.resident_bytes_ground_truth());

        // FST build -- structural resync event, not a periodic walk.
        idx.build_fst();
        assert_eq!(idx.resident_bytes(), idx.resident_bytes_ground_truth());

        // Partial hard-delete: remove doc:2 by its assigned doc_id (1 --
        // insertion order, 0-based, matches `docs` above).
        idx.remove_doc_by_doc_id(1);
        assert_eq!(idx.resident_bytes(), idx.resident_bytes_ground_truth());

        // Drain the rest -- resident_bytes must settle back near zero,
        // matching ground truth exactly (entry-overhead floors survive,
        // matching PostingStore/TermDictionary's "entries never removed"
        // contract).
        idx.remove_doc_by_doc_id(0);
        idx.remove_doc_by_doc_id(2);
        assert_eq!(idx.resident_bytes(), idx.resident_bytes_ground_truth());
    }

    /// K4 (P0 fix): `resident_bytes()` must be a pure O(1) load with no
    /// iteration in the accessor -- enforced by construction here: called
    /// 100k times against a 5,000-doc index, well within a wall-clock budget
    /// that an O(n) walk (the reviewer measured 6.4ms/call at 50K docs)
    /// would blow through by orders of magnitude.
    #[test]
    fn resident_bytes_is_o1_not_a_walk() {
        let keys: Vec<String> = (0..5_000).map(|i| format!("doc:{i}")).collect();
        let docs: Vec<(&str, &str)> = keys
            .iter()
            .map(|k| {
                (
                    k.as_str(),
                    "the quick brown fox jumps over the lazy dog and keeps going",
                )
            })
            .collect();
        let idx = make_index_with_docs(&docs);

        let start = std::time::Instant::now();
        for _ in 0..100_000 {
            std::hint::black_box(idx.resident_bytes());
        }
        let elapsed = start.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(300),
            "100k reads of resident_bytes() took {elapsed:?} -- looks like a walk, not O(1)"
        );
    }
}

// Plan 152-06 TAG storage tests live in a sibling file so runtime code in
// store.rs + pre-existing BM25 tests stay under the 1500-LOC cap.
#[cfg(test)]
#[cfg(feature = "text-index")]
#[path = "store_tag_tests.rs"]
mod tag_tests;

// Plan 152-07 NUMERIC storage tests — same sibling-file pattern as TAG tests.
#[cfg(test)]
#[cfg(feature = "text-index")]
#[path = "store_numeric_tests.rs"]
mod numeric_tests;

// moon#1221 review: freed doc-id reuse — same sibling-file pattern.
#[cfg(test)]
#[cfg(feature = "text-index")]
#[path = "store_doc_id_tests.rs"]
mod doc_id_tests;
