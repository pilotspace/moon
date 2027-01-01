//! FT.SEARCH response builders and cross-shard merge helpers.
//!
//! Split from the monolithic `ft_search.rs` in Phase 152 (Plan 02.5). This file
//! owns Frame construction: single-shard `build_search_response`, hybrid
//! `build_hybrid_response`, graph-expansion `build_combined_response`, and the
//! `merge_search_results` coordinator function. Also hosts `parse_ft_search_args`
//! which returns an [`FtSearchArgs`] for cross-shard dispatch (closely coupled to
//! `merge_search_results`), plus the private `extract_score_from_fields` helper.
//!
//! No behavior change relative to the original `ft_search.rs` — pure relocation.

use bytes::Bytes;
use smallvec::SmallVec;

use crate::protocol::Frame;
use crate::vector::filter::FilterExpr;
use crate::vector::keymap::BucketedKeyMap;
use crate::vector::types::SearchResult;

use super::parse::{
    extract_param_blob, parse_knn_filter, parse_knn_query, parse_limit_clause, parse_range_clause,
    parse_session_clause,
};

/// Build FT.SEARCH response array with pagination.
/// Format: [total_matches, "doc:0", ["__vec_score", "0.5"], "doc:1", ["__vec_score", "0.8"], ...]
///
/// `total` (first element) is always the full number of matching results (before pagination).
/// Only the slice `results[offset..offset+count]` is included as document entries.
/// LIMIT 0 0 returns `[total]` with no documents (count-only mode).
///
/// Looks up the original Redis key via `key_hash_to_key` map (populated at insert time
/// in `auto_index_hset`). Falls back to `vec:<internal_id>` only if the mapping is missing
/// (e.g., legacy data restored from a snapshot without the key map).
pub(crate) fn build_search_response(
    results: &SmallVec<[SearchResult; 32]>,
    key_hash_to_key: &BucketedKeyMap<Bytes>,
    offset: usize,
    count: usize,
) -> Frame {
    let total = results.len() as i64;
    // NOTE: Vec/format! usage here is acceptable -- this is response building at end
    // of command path, not hot-path dispatch.
    let page: SmallVec<[&SearchResult; 32]> = results.iter().skip(offset).take(count).collect();
    let mut items = Vec::with_capacity(1 + page.len() * 2);
    items.push(Frame::Integer(total));

    for r in page {
        // Try to resolve original Redis key from key_hash; fallback to vec:<id>
        let doc_id = if r.key_hash != 0 {
            if let Some(orig_key) = key_hash_to_key.get(&r.key_hash) {
                orig_key.clone()
            } else {
                let mut buf = itoa::Buffer::new();
                let id_str = buf.format(r.id.0);
                let mut v = Vec::with_capacity(4 + id_str.len());
                v.extend_from_slice(b"vec:");
                v.extend_from_slice(id_str.as_bytes());
                Bytes::from(v)
            }
        } else {
            let mut buf = itoa::Buffer::new();
            let id_str = buf.format(r.id.0);
            let mut v = Vec::with_capacity(4 + id_str.len());
            v.extend_from_slice(b"vec:");
            v.extend_from_slice(id_str.as_bytes());
            Bytes::from(v)
        };
        items.push(Frame::BulkString(doc_id));

        // Score as nested array — use write! to pre-allocated buffer
        // ryu: shortest-roundtrip float formatting without Display's grisu
        // (1.4% of a matched-recall query).
        let mut fbuf = ryu::Buffer::new();
        let score_str = fbuf.format(r.distance).to_owned();
        let fields = vec![
            Frame::BulkString(Bytes::from_static(b"__vec_score")),
            Frame::BulkString(Bytes::from(score_str)),
        ];
        items.push(Frame::Array(fields.into()));
    }

    Frame::Array(items.into())
}

/// One document of a per-shard KNN reply: score, key, reply fields.
pub(crate) type KnnHit = (f32, Bytes, Frame);

/// The global top `k` of the per-shard KNN replies, best first.
///
/// Each reply is `[num_results, doc_id, [score_fields], …]`. A shard that
/// answered anything else makes the whole query that error (moon#1239):
/// skipping it would answer a page silently missing that shard's documents.
///
/// Equal scores are ordered by key, so the order does not depend on which
/// shard coordinated the query and `LIMIT` pages neither repeat nor skip a
/// document.
pub(crate) fn merge_knn_hits(shard_responses: &[Frame], k: usize) -> Result<Vec<KnnHit>, Frame> {
    let mut hits: Vec<KnnHit> = Vec::new();
    for resp in shard_responses {
        let items = match resp {
            Frame::Array(items) => items,
            Frame::Error(_) => return Err(resp.clone()),
            _ => {
                return Err(Frame::Error(Bytes::from_static(
                    b"ERR unexpected shard reply to a vector search",
                )));
            }
        };
        // items[0] = count, then pairs of (doc_id, fields_array)
        for pair in items.get(1..).unwrap_or_default().chunks_exact(2) {
            if let Frame::BulkString(doc_id) = &pair[0] {
                let score = extract_score_from_fields(&pair[1]);
                hits.push((score, doc_id.clone(), pair[1].clone()));
            }
        }
    }
    hits.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    hits.truncate(k);
    Ok(hits)
}

/// The reply for `hits`: their number, then the `LIMIT` page.
pub(crate) fn build_hits_page(hits: Vec<KnnHit>, offset: usize, count: usize) -> Frame {
    let total = hits.len();
    let shown = total.saturating_sub(offset).min(count);
    let mut items = Vec::with_capacity(1 + shown * 2);
    items.push(Frame::Integer(total as i64));
    for (_, doc_id, fields) in hits.into_iter().skip(offset).take(count) {
        items.push(Frame::BulkString(doc_id));
        items.push(fields);
    }
    Frame::Array(items.into())
}

/// Merge per-shard FT.SEARCH KNN replies into the global top `k`, paginated.
///
/// `total` is the number of merged results before pagination (at most `k`).
/// The first shard error is the reply; see [`merge_knn_hits`].
pub fn merge_search_results(
    shard_responses: &[Frame],
    k: usize,
    offset: usize,
    count: usize,
) -> Frame {
    match merge_knn_hits(shard_responses, k) {
        Ok(hits) => build_hits_page(hits, offset, count),
        Err(e) => e,
    }
}

/// Extract the numeric score from a fields array like ["__vec_score", "0.5"].
pub(super) fn extract_score_from_fields(fields: &Frame) -> f32 {
    if let Frame::Array(items) = fields {
        for pair in items.chunks(2) {
            if pair.len() == 2 {
                if let Frame::BulkString(key) = &pair[0] {
                    if key.as_ref() == b"__vec_score" {
                        if let Frame::BulkString(val) = &pair[1] {
                            if let Ok(s) = std::str::from_utf8(val) {
                                return s.parse().unwrap_or(f32::MAX);
                            }
                        }
                    }
                }
            }
        }
    }
    f32::MAX
}

/// A KNN FT.SEARCH parsed for the multi-shard scatter by
/// [`parse_ft_search_args`].
#[derive(Debug)]
pub struct FtSearchArgs {
    pub index_name: Bytes,
    /// The `@field` after `KNN <k>`; `None` searches the default vector field.
    pub field_name: Option<Bytes>,
    pub query_blob: Bytes,
    pub k: usize,
    /// The KNN prefilter, resolved by `parse_knn_filter` as at `--shards 1`.
    pub filter: Option<FilterExpr>,
    /// `RANGE <threshold>`: keep distances up to it.
    pub range: Option<f32>,
    /// `SESSION <key>`: leave out, then record, what the session has seen.
    pub session: Option<Bytes>,
    /// LIMIT offset and count. Default (no LIMIT): `0` / `usize::MAX`;
    /// `LIMIT 0 0` is count-only mode.
    pub offset: usize,
    pub count: usize,
}

/// Parse a KNN FT.SEARCH for the multi-shard scatter.
///
/// Used by connection handlers to extract search parameters before dispatching
/// to the coordinator's scatter_vector_search_remote. Returns Err(Frame::Error)
/// if args are malformed, or if a prefilter was supplied and cannot be
/// honoured as written: the ERR `--shards 1` answers (moon#648).
///
/// Every clause that decides which documents are answered is carried in
/// [`FtSearchArgs`]; one left out here is silently ignored at `--shards > 1`
/// (moon#1238: the inline prefilter; moon#1239: `@field`, `LIMIT`, `RANGE`,
/// `SESSION`).
pub fn parse_ft_search_args(args: &[Frame]) -> Result<FtSearchArgs, Frame> {
    if args.len() < 2 {
        return Err(Frame::Error(Bytes::from_static(
            b"ERR wrong number of arguments for 'FT.SEARCH' command",
        )));
    }

    let index_name = match crate::command::vector_search::extract_bulk(&args[0]) {
        Some(b) => b,
        None => return Err(Frame::Error(Bytes::from_static(b"ERR invalid index name"))),
    };

    let query_str = match crate::command::vector_search::extract_bulk(&args[1]) {
        Some(b) => b,
        None => return Err(Frame::Error(Bytes::from_static(b"ERR invalid query"))),
    };

    let (k, field_name, param_name) = match parse_knn_query(&query_str) {
        Some(parsed) => parsed,
        None => {
            // moon#728: this is the entry point a text-shaped query reaches at
            // `--shards > 1`; `ft_search/dispatch.rs` is the one it reaches at
            // one shard. Both consult the same predicate so they cannot drift.
            if let Some(refusal) =
                crate::command::vector_search::text_engine_absent_refusal(query_str.as_ref())
            {
                return Err(refusal);
            }
            return Err(Frame::Error(Bytes::from_static(
                b"ERR invalid KNN query syntax",
            )));
        }
    };

    // Judged before the PARAMS lookup, as at `--shards 1`.
    let filter = parse_knn_filter(args, &query_str)?;

    let query_blob = match extract_param_blob(args, &param_name) {
        Some(blob) => blob,
        None => {
            return Err(Frame::Error(Bytes::from_static(
                b"ERR query vector parameter not found in PARAMS",
            )));
        }
    };

    let (offset, count) = parse_limit_clause(args);
    Ok(FtSearchArgs {
        index_name,
        field_name,
        query_blob,
        k,
        filter,
        range: parse_range_clause(args),
        session: parse_session_clause(args),
        offset,
        count,
    })
}

/// Build FT.SEARCH hybrid response with dense_hits and sparse_hits metadata.
///
/// Format: `[total, doc_id, [score_fields], ..., "dense_hits", N, "sparse_hits", M]`
///
/// The metadata fields appear after all document entries so existing parsers
/// that stop at `total` document pairs remain backward-compatible.
pub(crate) fn build_hybrid_response(
    results: &[SearchResult],
    key_hash_to_key: &BucketedKeyMap<Bytes>,
    dense_count: usize,
    sparse_count: usize,
    offset: usize,
    count: usize,
) -> Frame {
    let total = results.len() as i64;
    let page: Vec<&SearchResult> = results.iter().skip(offset).take(count).collect();
    // 1 (total) + page*2 (doc+fields) + 4 (metadata: dense_hits key, value, sparse_hits key, value)
    let mut items = Vec::with_capacity(1 + page.len() * 2 + 4);
    items.push(Frame::Integer(total));

    for r in &page {
        // Resolve doc key
        let doc_id = if r.key_hash != 0 {
            if let Some(orig_key) = key_hash_to_key.get(&r.key_hash) {
                orig_key.clone()
            } else {
                let mut buf = itoa::Buffer::new();
                let id_str = buf.format(r.id.0);
                let mut v = Vec::with_capacity(4 + id_str.len());
                v.extend_from_slice(b"vec:");
                v.extend_from_slice(id_str.as_bytes());
                Bytes::from(v)
            }
        } else {
            let mut buf = itoa::Buffer::new();
            let id_str = buf.format(r.id.0);
            let mut v = Vec::with_capacity(4 + id_str.len());
            v.extend_from_slice(b"vec:");
            v.extend_from_slice(id_str.as_bytes());
            Bytes::from(v)
        };
        items.push(Frame::BulkString(doc_id));

        // Score field — use absolute value of RRF score for display
        let mut fbuf = ryu::Buffer::new();
        let score_str = fbuf.format(r.distance.abs()).to_owned();
        let fields = vec![
            Frame::BulkString(Bytes::from_static(b"__vec_score")),
            Frame::BulkString(Bytes::from(score_str)),
        ];
        items.push(Frame::Array(fields.into()));
    }

    // Append metadata: dense_hits and sparse_hits
    items.push(Frame::BulkString(Bytes::from_static(b"dense_hits")));
    items.push(Frame::Integer(dense_count as i64));
    items.push(Frame::BulkString(Bytes::from_static(b"sparse_hits")));
    items.push(Frame::Integer(sparse_count as i64));

    Frame::Array(items.into())
}

/// Extract (redis_key, vec_score) pairs from an FT.SEARCH response Frame.
///
/// Response format: [total, key1, [__vec_score, "0.5"], key2, [__vec_score, "0.8"], ...]
#[cfg(feature = "graph")]
pub(crate) fn extract_seeds_from_response(response: &Frame) -> Vec<(Bytes, f32)> {
    let items = match response {
        Frame::Array(items) => items,
        _ => return Vec::new(),
    };
    if items.len() < 3 {
        return Vec::new();
    }
    let mut seeds = Vec::new();
    let mut i = 1;
    while i + 1 < items.len() {
        let key = match &items[i] {
            Frame::BulkString(b) => b.clone(),
            _ => {
                i += 2;
                continue;
            }
        };
        let score = extract_score_from_fields(&items[i + 1]);
        seeds.push((key, score));
        i += 2;
    }
    seeds
}

/// Build combined FT.SEARCH response with both KNN and graph-expanded results.
///
/// Original KNN results get `__graph_hops` = "0".
/// Expanded graph results get `__vec_score` = "0" and `__graph_hops` = hop distance.
/// The total count includes both KNN and expanded results.
#[cfg(feature = "graph")]
pub(crate) fn build_combined_response(
    knn_response: &Frame,
    expanded: &[crate::command::vector_search::graph_expand::ExpandedResult],
) -> Frame {
    let knn_items = match knn_response {
        Frame::Array(items) => items,
        _ => return knn_response.clone(),
    };
    if knn_items.is_empty() {
        return knn_response.clone();
    }

    // Count original KNN results (pairs after the first Integer element).
    let knn_count = (knn_items.len().saturating_sub(1)) / 2;
    let total = (knn_count + expanded.len()) as i64;

    let mut items = Vec::with_capacity(1 + (knn_count + expanded.len()) * 2);
    items.push(Frame::Integer(total));

    // Re-emit KNN results with __graph_hops = "0" added.
    let mut i = 1;
    while i + 1 < knn_items.len() {
        items.push(knn_items[i].clone()); // doc key
        // Augment existing fields with __graph_hops
        let mut fields = match &knn_items[i + 1] {
            Frame::Array(f) => f.to_vec(),
            _ => Vec::new(),
        };
        fields.push(Frame::BulkString(Bytes::from_static(b"__graph_hops")));
        fields.push(Frame::BulkString(Bytes::from_static(b"0")));
        items.push(Frame::Array(fields.into()));
        i += 2;
    }

    // Append expanded graph results.
    for er in expanded {
        items.push(Frame::BulkString(er.key.clone()));
        let mut hop_buf = itoa::Buffer::new();
        let hop_str = hop_buf.format(er.graph_hops);
        let mut fbuf = ryu::Buffer::new();
        let score_str = fbuf.format(er.vec_score).to_owned();
        let fields = vec![
            Frame::BulkString(Bytes::from_static(b"__vec_score")),
            Frame::BulkString(Bytes::from(score_str)),
            Frame::BulkString(Bytes::from_static(b"__graph_hops")),
            Frame::BulkString(Bytes::from(hop_str.to_owned())),
        ];
        items.push(Frame::Array(fields.into()));
    }

    Frame::Array(items.into())
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::parse_ft_search_args;
    use crate::command::vector_search::ft_search::parse::{ERR_INVALID_FILTER, parse_knn_filter};
    use crate::protocol::Frame;
    use crate::vector::filter::FilterExpr;

    fn bulk(s: &str) -> Frame {
        Frame::BulkString(Bytes::copy_from_slice(s.as_bytes()))
    }

    /// `FT.SEARCH idx <query> <extra…> PARAMS 2 q blob`.
    fn args(query: &str, extra: &[&str]) -> Vec<Frame> {
        let mut a = vec![bulk("idx"), bulk(query)];
        a.extend(extra.iter().map(|s| bulk(s)));
        a.extend([bulk("PARAMS"), bulk("2"), bulk("q"), bulk("blob")]);
        a
    }

    /// moon#1238: the multi-shard parser resolves the prefilter exactly as
    /// `--shards 1` does (`ft_search/dispatch.rs`) — the same `FilterExpr`, or
    /// the same ERR — for the inline prefix, an explicit FILTER, both, and
    /// every shape the grammar refuses.
    #[test]
    fn multi_shard_args_resolve_the_prefilter_as_one_shard_does() {
        let cases: &[(&str, &[&str])] = &[
            ("*=>[KNN 5 @vec $q]", &[]),
            ("=>[KNN 5 @vec $q]", &[]),
            ("[KNN 5 @vec $q]", &[]),
            ("@lang:{fr}=>[KNN 5 @vec $q]", &[]),
            ("@year:[(2003 2007]=>[KNN 5 @vec $q]", &[]),
            ("@year:[2003 (2007]=>[KNN 5 @vec $q]", &[]),
            ("@lang:{fr} @year:[2004 +inf]=>[KNN 5 @vec $q]", &[]),
            // TextMatch: answered with `text-index`, refused without it —
            // either way the same at every shard count.
            ("@body:{red apple}=>[KNN 5 @vec $q]", &[]),
            ("*=>[KNN 5 @vec $q]", &["FILTER", "@lang:{fr}"]),
            ("@lang:{en}=>[KNN 5 @vec $q]", &["FILTER", "@lang:{fr}"]),
            ("@year:[abc def]=>[KNN 5 @vec $q]", &[]),
            ("@year:[2007 2003]=>[KNN 5 @vec $q]", &[]),
            ("lang:{fr}=>[KNN 5 @vec $q]", &[]),
            ("@lang:{fr} garbage=>[KNN 5 @vec $q]", &[]),
            // An unreadable FILTER must not fall through to the prefix.
            (
                "@lang:{fr}=>[KNN 5 @vec $q]",
                &["FILTER", "@year:[abc def]"],
            ),
        ];
        for (query, extra) in cases {
            let a = args(query, extra);
            let one_shard = parse_knn_filter(&a, query.as_bytes());
            match (one_shard, parse_ft_search_args(&a)) {
                (Ok(want), Ok(got)) => {
                    assert_eq!(
                        format!("{:?}", got.filter),
                        format!("{want:?}"),
                        "{query:?} {extra:?}"
                    );
                }
                (Err(want), Err(got)) => assert_eq!(got, want, "{query:?} {extra:?}"),
                (want, got) => {
                    panic!("{query:?} {extra:?}: --shards 1 {want:?}, multi-shard {got:?}")
                }
            }
        }
    }

    /// moon#1239: a clause and a prefix are both conditions; an unreadable one
    /// is the error whatever the other says.
    #[test]
    fn a_filter_clause_and_an_inline_prefix_are_combined() {
        let both = args("@lang:{en}=>[KNN 5 @vec $q]", &["FILTER", "@lang:{fr}"]);
        let got = parse_ft_search_args(&both).unwrap().filter;
        assert!(matches!(got, Some(FilterExpr::And(..))), "{got:?}");
        for (query, clause) in [
            ("@year:[abc def]=>[KNN 5 @vec $q]", "@lang:{fr}"),
            ("@lang:{fr}=>[KNN 5 @vec $q]", "@year:[abc def]"),
        ] {
            assert_eq!(
                parse_ft_search_args(&args(query, &["FILTER", clause])).unwrap_err(),
                Frame::Error(Bytes::from_static(ERR_INVALID_FILTER)),
            );
        }
    }

    /// moon#1239: what decides the answer reaches the scatter.
    #[test]
    fn every_clause_that_shapes_the_answer_is_carried() {
        let extra = ["LIMIT", "2", "3", "RANGE", "1.5", "SESSION", "s:1"];
        let got = parse_ft_search_args(&args("*=>[KNN 5 @alt $q]", &extra)).unwrap();
        assert_eq!(got.field_name.as_deref(), Some(&b"alt"[..]));
        assert_eq!((got.offset, got.count), (2, 3));
        assert_eq!(got.range, Some(1.5));
        assert_eq!(got.session.as_deref(), Some(&b"s:1"[..]));
    }

    /// The reproduction's shape: the prefix is a filter, not decoration.
    #[test]
    fn an_inline_prefilter_is_parsed_and_an_unreadable_one_is_an_error() {
        let got = parse_ft_search_args(&args("@lang:{fr}=>[KNN 5 @vec $q]", &[])).unwrap();
        assert!(
            matches!(
                &got.filter,
                Some(FilterExpr::TagEq { field, value }) if field == "lang" && value == "fr"
            ),
            "{:?}",
            got.filter
        );
        assert_eq!(got.k, 5);

        let unfiltered = parse_ft_search_args(&args("*=>[KNN 5 @vec $q]", &[])).unwrap();
        assert!(unfiltered.filter.is_none());

        let bad = parse_ft_search_args(&args("@year:[abc def]=>[KNN 5 @vec $q]", &[]));
        assert_eq!(
            bad.unwrap_err(),
            Frame::Error(Bytes::from_static(ERR_INVALID_FILTER))
        );

        // Same precedence as `--shards 1`: the filter is judged before the
        // PARAMS lookup, so a bad prefilter wins over a missing vector.
        let bad_and_missing = vec![bulk("idx"), bulk("@year:[abc def]=>[KNN 5 @vec $nope]")];
        assert_eq!(
            parse_ft_search_args(&bad_and_missing).unwrap_err(),
            Frame::Error(Bytes::from_static(ERR_INVALID_FILTER))
        );
    }
}
