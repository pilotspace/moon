//! FT.SEARCH with a SPARSE clause: sparse alone, or fused with a KNN.
//!
//! One implementation for every shard count. Each shard runs [`run_leg`] and
//! answers its best documents per stream, with their keys; [`fuse`] merges the
//! legs and ranks the whole. At `--shards 1` there is one leg.

use std::collections::HashMap;

use bytes::Bytes;

use super::execute::{RANGE_HARD_CAP, SearchRawResult, parse_sparse_query_blob, search_local_raw};
use super::parse::{
    extract_param_blob, parse_knn_filter, parse_knn_query, parse_limit_clause, parse_range_clause,
    parse_session_clause, parse_sparse_clause,
};
use crate::command::vector_search::{extract_bulk, session};
use crate::protocol::Frame;
use crate::storage::db::Database;
use crate::text::store::TextStore;
use crate::vector::filter::FilterExpr;
use crate::vector::fusion::RRF_K;
use crate::vector::store::VectorStore;

/// How many documents a SPARSE clause without a KNN answers.
const SPARSE_ONLY_K: usize = 10;

/// The KNN half of a fused query.
pub struct DenseQuery {
    pub field_name: Option<Bytes>,
    pub blob: Bytes,
}

/// A parsed FT.SEARCH with a SPARSE clause.
pub struct SparseQuery {
    pub index_name: Bytes,
    pub dense: Option<DenseQuery>,
    pub sparse_field: Bytes,
    pub sparse_pairs: Vec<(u32, f32)>,
    pub k: usize,
    pub filter: Option<FilterExpr>,
    /// Fused: the most a negated RRF score may be. Sparse alone: the least
    /// dot product.
    pub range: Option<f32>,
    pub session: Option<Bytes>,
    pub offset: usize,
    pub count: usize,
}

/// One shard's best documents per stream, best first: score and key.
pub struct SparseLeg {
    /// Distance, lower is better.
    dense: Vec<(f32, Bytes)>,
    /// Dot product, higher is better.
    sparse: Vec<(f32, Bytes)>,
}

/// The merged result, before `SESSION` and `LIMIT`.
pub struct Fused {
    /// Best first, with the score the reply shows.
    pub hits: Vec<(f32, Bytes)>,
    dense_count: usize,
    sparse_count: usize,
}

fn err(msg: &'static [u8]) -> Frame {
    Frame::Error(Bytes::from_static(msg))
}

/// Parse the arguments of an FT.SEARCH that has a SPARSE clause.
pub fn parse_sparse_search_args(args: &[Frame]) -> Result<SparseQuery, Frame> {
    let index_name = args
        .first()
        .and_then(extract_bulk)
        .ok_or_else(|| err(b"ERR invalid index name"))?;
    let query_str = args
        .get(1)
        .and_then(extract_bulk)
        .ok_or_else(|| err(b"ERR invalid query"))?;
    let (sparse_field, sparse_param) =
        parse_sparse_clause(args).ok_or_else(|| err(b"ERR SPARSE requires @field $blob"))?;
    let knn = parse_knn_query(&query_str);
    // An unreadable filter is an error, never an unfiltered search (moon#648).
    // Without a KNN the whole query string is the filter.
    let filter = match &knn {
        Some(_) => parse_knn_filter(args, &query_str)?,
        None => parse_knn_filter(args, &[&query_str[..], b"=>"].concat())?,
    };

    let (k, dense) = match knn {
        Some((k, field_name, param)) => {
            let blob = extract_param_blob(args, &param)
                .ok_or_else(|| err(b"ERR query vector parameter not found in PARAMS"))?;
            (k, Some(DenseQuery { field_name, blob }))
        }
        None => (SPARSE_ONLY_K, None),
    };
    let blob = extract_param_blob(args, &sparse_param)
        .ok_or_else(|| err(b"ERR sparse query parameter not found in PARAMS"))?;
    let sparse_pairs = parse_sparse_query_blob(&blob);
    if sparse_pairs.is_empty() {
        return Err(err(
            b"ERR invalid sparse query blob (must be pairs of u32+f32 LE)",
        ));
    }
    let (offset, count) = parse_limit_clause(args);
    Ok(SparseQuery {
        index_name,
        dense,
        sparse_field,
        sparse_pairs,
        k,
        filter,
        range: parse_range_clause(args),
        session: parse_session_clause(args),
        offset,
        count,
    })
}

/// Search both streams of `q` on this shard.
pub fn run_leg(
    store: &mut VectorStore,
    text_store: Option<&TextStore>,
    q: &SparseQuery,
    as_of_lsn: u64,
    db_index: u8,
) -> Result<SparseLeg, Frame> {
    let dense = match &q.dense {
        None => Vec::new(),
        Some(dense) => match search_local_raw(
            store,
            &q.index_name,
            &dense.blob,
            q.k,
            q.filter.as_ref(),
            dense.field_name.as_ref(),
            as_of_lsn,
            db_index,
            text_store,
        ) {
            SearchRawResult::Error(e) => return Err(e),
            SearchRawResult::Ok {
                results,
                key_hash_to_key,
            } => results
                .iter()
                .filter_map(|r| Some((r.distance, key_hash_to_key.get(&r.key_hash)?.clone())))
                .collect(),
        },
    };

    let idx = store
        .get_index_for_db(&q.index_name, db_index)
        .ok_or_else(|| err(b"Unknown Index name"))?;
    let sparse_store = idx
        .sparse_stores
        .get(&q.sparse_field)
        .ok_or_else(|| err(b"ERR sparse field not defined in index"))?;
    let allowed = match &q.filter {
        None => None,
        Some(f) => {
            if let Some(msg) = idx.payload_index.text_match_refusal(f) {
                return Err(err(msg));
            }
            let total = idx.segments.total_vectors();
            Some(super::payload_filter::evaluate_filter(
                idx, f, total, text_store, db_index,
            ))
        }
    };
    // Prefilter values are kept under the id of the document's dense vector,
    // so a filter cannot match a document that has none.
    let sparse = sparse_store
        .search(&q.sparse_pairs, q.k, as_of_lsn, |key_hash| {
            allowed.as_ref().is_none_or(|ids| {
                idx.key_hash_to_global_id
                    .get(&key_hash)
                    .is_some_and(|&id| ids.contains(id))
            })
        })
        .iter()
        .filter_map(|r| Some((r.distance, sparse_store.key(r.key_hash)?.clone())))
        .collect();
    Ok(SparseLeg { dense, sparse })
}

/// Merge the legs of every shard and apply `RANGE`.
///
/// Equal scores are ordered by key, so the answer does not depend on the
/// number of shards or on which of them coordinates.
pub fn fuse(legs: impl IntoIterator<Item = SparseLeg>, q: &SparseQuery) -> Fused {
    let (mut dense, mut sparse) = (Vec::new(), Vec::new());
    for leg in legs {
        dense.extend(leg.dense);
        sparse.extend(leg.sparse);
    }
    let best_first =
        |a: &(f32, Bytes), b: &(f32, Bytes)| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1));
    dense.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    dense.truncate(q.k);
    sparse.sort_unstable_by(best_first);
    sparse.truncate(q.k);
    let (dense_count, sparse_count) = (dense.len(), sparse.len());

    let mut hits = if q.dense.is_none() {
        sparse
    } else {
        let mut scores: HashMap<Bytes, f32> = HashMap::with_capacity(dense.len() + sparse.len());
        for stream in [dense, sparse] {
            for (rank, (_, key)) in stream.into_iter().enumerate() {
                *scores.entry(key).or_insert(0.0) += 1.0 / (RRF_K + rank as f32 + 1.0);
            }
        }
        let mut fused: Vec<(f32, Bytes)> = scores.into_iter().map(|(k, s)| (s, k)).collect();
        fused.sort_unstable_by(best_first);
        fused.truncate(q.k);
        fused
    };
    if let Some(threshold) = q.range {
        if q.dense.is_some() {
            hits.retain(|h| -h.0 <= threshold);
        } else {
            hits.retain(|h| h.0 >= threshold);
        }
        hits.truncate(RANGE_HARD_CAP);
    }
    Fused {
        hits,
        dense_count,
        sparse_count,
    }
}

/// `[total, key, ["__vec_score", s], …, "dense_hits", N, "sparse_hits", M]`:
/// the `LIMIT` page of `fused`, then how many documents each stream found.
pub fn build_reply(fused: Fused, q: &SparseQuery) -> Frame {
    crate::vector::metrics::increment_search();
    let total = fused.hits.len();
    let shown = total.saturating_sub(q.offset).min(q.count);
    let mut items = Vec::with_capacity(5 + shown * 2);
    items.push(Frame::Integer(total as i64));
    for (score, key) in fused.hits.into_iter().skip(q.offset).take(q.count) {
        items.push(Frame::BulkString(key));
        let mut buf = ryu::Buffer::new();
        let fields = vec![
            Frame::BulkString(Bytes::from_static(b"__vec_score")),
            Frame::BulkString(Bytes::copy_from_slice(buf.format(score).as_bytes())),
        ];
        items.push(Frame::Array(fields.into()));
    }
    items.push(Frame::BulkString(Bytes::from_static(b"dense_hits")));
    items.push(Frame::Integer(fused.dense_count as i64));
    items.push(Frame::BulkString(Bytes::from_static(b"sparse_hits")));
    items.push(Frame::Integer(fused.sparse_count as i64));
    Frame::Array(items.into())
}

/// The whole query at `--shards 1`.
pub(super) fn search_one_shard(
    store: &mut VectorStore,
    text_store: Option<&TextStore>,
    db: Option<&mut Database>,
    q: &SparseQuery,
    as_of_lsn: u64,
    db_index: u8,
) -> Frame {
    let leg = match run_leg(store, text_store, q, as_of_lsn, db_index) {
        Ok(leg) => leg,
        Err(e) => return e,
    };
    let mut fused = fuse([leg], q);
    if let (Some(session_key), Some(db)) = (&q.session, db)
        && !fused.hits.is_empty()
    {
        let keys: Vec<Bytes> = fused.hits.iter().map(|h| h.1.clone()).collect();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0.0, |d| d.as_secs_f64());
        let kept = session::claim_unseen_keys(
            db,
            usize::from(db_index),
            session_key,
            &keys,
            usize::MAX,
            now,
        );
        let mut kept = kept.into_iter();
        fused.hits.retain(|_| kept.next().unwrap_or(false));
    }
    build_reply(fused, q)
}
