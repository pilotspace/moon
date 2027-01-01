//! FT.SEARCH parser helpers.
//!
//! Split from the monolithic `ft_search.rs` in Phase 152 (Plan 02.5).
//! This is a pure refactor: no behavior change, no signature change, no
//! visibility change. All parser helpers (query string, clauses, filter
//! grammar) live here; dispatch + execution live in the sibling
//! `dispatch.rs` submodule.
//!
//! Module-level imports use `crate::` paths per CLAUDE.md Module Structure rule.

use bytes::Bytes;

use crate::command::vector_search::{extract_bulk, matches_keyword, parse_u32};
use crate::protocol::Frame;
use crate::vector::filter::FilterExpr;

use super::filter_grammar::{FilterTree, parse_filter_tree};

// -- KNN query string parsing --

/// Parse "*=>[KNN <k> @<field> $<param>]" query string.
/// Returns (k, field_name, param_name) on success.
///
/// `field_name` is `Some(name)` if the query contains `@field_name` (without the `@` prefix),
/// or `None` if the token after k starts with `$` directly (backward compat for queries
/// where @field is omitted or unrecognized).
pub(crate) fn parse_knn_query(query: &[u8]) -> Option<(usize, Option<Bytes>, Bytes)> {
    let s = std::str::from_utf8(query).ok()?;
    let knn_start = s.find("KNN ")?;
    let after_knn = &s[knn_start + 4..];

    // Parse k (first number after KNN)
    let k_end = after_knn.find(' ')?;
    let k: usize = after_knn[..k_end].trim().parse().ok()?;

    // Parse @field_name (optional — may be $param directly)
    let after_k = after_knn[k_end + 1..].trim_start();
    let (field_name, param_start) = if after_k.starts_with('@') {
        let field_end = after_k.find(' ').unwrap_or(after_k.len());
        let name = &after_k[1..field_end]; // strip @
        let remaining = if field_end < after_k.len() {
            after_k[field_end + 1..].trim_start()
        } else {
            ""
        };
        (Some(Bytes::from(name.to_owned())), remaining)
    } else {
        (None, after_k)
    };

    // Parse $param_name
    //
    // B3 fix: RediSearch DIALECT 2 allows an `AS <alias>` clause after the
    // param (e.g. `$vec AS score`). The closing `]` may also be glued onto
    // the alias rather than the param. Take only the first whitespace-bounded
    // token, then strip a trailing `]`.
    // What follows the bracket (`=>{$YIELD_DISTANCE_AS: d}`) is not the param.
    let param_str = param_start.split(']').next().unwrap_or("").trim();
    let param_token = param_str.split_whitespace().next().unwrap_or("");
    let param_token = param_token.trim_end_matches(']');
    if !param_token.starts_with('$') {
        return None;
    }
    let param_name = &param_token[1..];
    Some((k, field_name, Bytes::from(param_name.to_owned())))
}

/// Extract a named parameter blob from PARAMS section.
/// Format: ... PARAMS <count> <name1> <blob1> <name2> <blob2> ...
pub(crate) fn extract_param_blob(args: &[Frame], param_name: &[u8]) -> Option<Bytes> {
    // Find PARAMS keyword starting after index_name and query
    let mut i = 2;
    while i < args.len() {
        if matches_keyword(&args[i], b"PARAMS") {
            i += 1;
            if i >= args.len() {
                return None;
            }
            let count = parse_u32(&args[i])? as usize;
            i += 1;
            // Iterate through name/value pairs
            for _ in 0..count / 2 {
                if i + 1 >= args.len() {
                    return None;
                }
                let name = extract_bulk(&args[i])?;
                i += 1;
                let value = extract_bulk(&args[i])?;
                i += 1;
                if name.eq_ignore_ascii_case(param_name) {
                    return Some(value);
                }
            }
            return None;
        }
        i += 1;
    }
    None
}

// -- LIMIT parsing --

/// Parse LIMIT clause from FT.SEARCH args.
/// Scans args (starting after index_name and query) for "LIMIT" keyword,
/// then reads the next two args as offset and count (both usize).
///
/// Default: (0, usize::MAX) -- return all results (backward compatible).
/// LIMIT 0 0 is valid: returns total count only (no document entries).
pub(crate) fn parse_limit_clause(args: &[Frame]) -> (usize, usize) {
    let mut i = 2;
    while i < args.len() {
        if matches_keyword(&args[i], b"LIMIT") {
            i += 1;
            let offset = if i < args.len() {
                parse_usize(&args[i]).unwrap_or(0)
            } else {
                return (0, usize::MAX);
            };
            i += 1;
            let count = if i < args.len() {
                parse_usize(&args[i]).unwrap_or(usize::MAX)
            } else {
                return (offset, usize::MAX);
            };
            return (offset, count);
        }
        i += 1;
    }
    (0, usize::MAX)
}

/// Parse a frame as usize. Similar to parse_u32 but returns usize for pagination.
pub(crate) fn parse_usize(frame: &Frame) -> Option<usize> {
    match frame {
        Frame::BulkString(b) => std::str::from_utf8(b).ok()?.parse().ok(),
        Frame::Integer(n) => usize::try_from(*n).ok(),
        _ => None,
    }
}

// -- Filter parsing --

/// Parse FILTER clause from FT.SEARCH args.
/// Looks for "FILTER" keyword after the query string, parses the filter expression.
///
/// Supported syntax:
///   @field:{value}              -- tag equality
///   @field:[min max]            -- numeric range
///   @field:{value} @field2:[a b] -- implicit AND of multiple conditions
/// Outcome of parsing a filter expression.
///
/// This replaces an `Option<FilterExpr>` that conflated two very different
/// answers: "the caller asked for no filter" and "the caller asked for a filter
/// that cannot be read". Callers treated both as `None` and ran an UNFILTERED
/// search, so a prefilter this parser could not read silently returned MORE
/// rows than the caller scoped -- no error, no warning, no metric (moon#648).
///
/// A filter that has stopped filtering is indistinguishable from one that
/// legitimately matched everything, so the caller has no way to detect it. On a
/// scoped or multi-tenant store that is a confidentiality bug, not a recall bug.
#[derive(Debug)]
pub(crate) enum FilterParse {
    /// No FILTER clause and no inline prefix -- run unfiltered, as asked.
    Absent,
    Parsed(FilterExpr),
    /// A filter was supplied and could not be honoured as written. The caller
    /// MUST return this as an error rather than fall back to unfiltered.
    Invalid(&'static [u8]),
}

/// The wire error for a filter that cannot be honoured as written.
pub(crate) const ERR_INVALID_FILTER: &[u8] = b"ERR invalid FILTER expression";

impl FilterParse {
    /// A readable filter, or `Invalid` when it holds a full-text node
    /// (`@field:{multi word}`) that no index can answer in this process —
    /// the payload text index is off and nothing routes to BM25 (moon#1226:
    /// it matched no document, silently). Decided at parse time so every
    /// search path (sync, yielding, cache, cross-shard) refuses alike; see
    /// `vector::filter::text_match_refusal`.
    fn parsed(expr: FilterExpr) -> FilterParse {
        match crate::vector::filter::text_match_refusal::text_match_refusal_unscoped(&expr) {
            Some(msg) => FilterParse::Invalid(msg),
            None => FilterParse::Parsed(expr),
        }
    }

    fn from_tree(tree: Option<FilterTree>) -> FilterParse {
        match tree {
            Some(FilterTree::Expr(e)) => FilterParse::parsed(e),
            // `(*)`: the caller spelled "every document" as a filter.
            Some(FilterTree::All) => FilterParse::Absent,
            None => FilterParse::Invalid(ERR_INVALID_FILTER),
        }
    }

    /// Collapse to the `Option` the search path wants, or the error frame the
    /// dispatch layer must return instead.
    pub(crate) fn into_option(self) -> Result<Option<FilterExpr>, Frame> {
        match self {
            FilterParse::Absent => Ok(None),
            FilterParse::Parsed(e) => Ok(Some(e)),
            FilterParse::Invalid(msg) => Err(Frame::Error(Bytes::from_static(msg))),
        }
    }
}

pub(crate) fn parse_filter_clause(args: &[Frame]) -> FilterParse {
    // Find FILTER keyword in args (after index_name and query)
    let mut i = 2;
    while i < args.len() {
        if matches_keyword(&args[i], b"FILTER") {
            i += 1;
            if i >= args.len() {
                // FILTER with no argument is malformed, not absent.
                return FilterParse::Invalid(ERR_INVALID_FILTER);
            }
            let Some(filter_str) = extract_bulk(&args[i]) else {
                return FilterParse::Invalid(ERR_INVALID_FILTER);
            };
            return FilterParse::from_tree(parse_filter_tree(&filter_str));
        }
        i += 1;
    }
    FilterParse::Absent
}

/// Parse inline filter prefix from query string (RediSearch-compatible).
///
/// Extracts filter expressions from before the `=>` arrow in queries like:
///   `@category:{science}=>[KNN 3 @vec $q]`
///   `@ts:[1000 2000]=>[KNN 5 @vec $q]`
///   `@active:{true} @topic:{ml}=>[KNN 3 @vec $q]`
///
/// Returns `None` if query starts with `*=>` (no filter prefix).
pub(crate) fn parse_inline_filter(query: &[u8]) -> FilterParse {
    let Ok(s) = std::str::from_utf8(query) else {
        return FilterParse::Absent;
    };
    let Some(arrow_pos) = s.find("=>") else {
        return FilterParse::Absent;
    };
    let prefix = s[..arrow_pos].trim();
    // `*=>` and a bare `=>` are the documented ways to ask for no prefilter.
    if prefix.is_empty() || prefix == "*" {
        return FilterParse::Absent;
    }
    FilterParse::from_tree(parse_filter_tree(prefix.as_bytes()))
}

/// Parse an inline prefilter and, when it reads, evaluate it: the fuzz target's
/// way in. Evaluation is included because a range the parser lets through can
/// still panic `BTreeMap::range`.
#[cfg(feature = "fuzzing")]
pub fn fuzz_prefilter(query: &[u8], index: &crate::vector::filter::PayloadIndex, rows: u32) {
    if let FilterParse::Parsed(expr) = parse_inline_filter(query) {
        let _ = index.evaluate_bitmap(&expr, rows);
    }
}

/// The KNN prefilter of an `FT.SEARCH`: its `FILTER` clause AND its inline
/// `<prefilter>=>[KNN …]` prefix (moon#1239). Given both, a document has to
/// meet both; the prefix used to be ignored beside a clause, which answered
/// rows the query had excluded.
///
/// The single resolution for every shard count. Either one unreadable is the
/// ERR, judged clause first (moon#648).
pub(crate) fn parse_knn_filter(args: &[Frame], query: &[u8]) -> Result<Option<FilterExpr>, Frame> {
    let clause = parse_filter_clause(args).into_option()?;
    let inline = parse_inline_filter(query).into_option()?;
    Ok(match (clause, inline) {
        (Some(a), Some(b)) => Some(FilterExpr::And(Box::new(a), Box::new(b))),
        (a, b) => a.or(b),
    })
}

/// Parse SESSION clause from FT.SEARCH args.
/// Looks for "SESSION" keyword after the query string, returns the session key.
///
/// Syntax: FT.SEARCH idx query ... SESSION sess:conv1
pub fn parse_session_clause(args: &[Frame]) -> Option<Bytes> {
    let mut i = 2;
    while i < args.len() {
        if matches_keyword(&args[i], b"SESSION") {
            i += 1;
            if i >= args.len() {
                return None;
            }
            return extract_bulk(&args[i]);
        }
        i += 1;
    }
    None
}

/// Parse one numeric bound of a KNN-prefilter range: an optional leading `(`
/// (exclusive), then a finite number or ±inf. Returns `(value, exclusive)`.
///
/// FT.SEARCH has three numeric grammars -- this one, `text::query::parse_bound`,
/// and `ft_text_search::parse_numeric_bound`. Before moon#648 this one was a
/// bare `parse::<f64>()`, so it alone could not read `(300` and returned `None`
/// for the entire filter expression, which the caller then read as "no filter".
/// The three now agree on syntax; the layering rule (`text/` must not import
/// from `command/`) is why the code is not literally shared.
pub(super) fn parse_numeric_bound(s: &str) -> Option<(f64, bool)> {
    let (body, excl) = match s.strip_prefix('(') {
        Some(rest) => (rest, true),
        None => (s, false),
    };
    parse_plain_number(body).map(|v| (v, excl))
}

/// A finite number or a case-insensitive ±infinity sentinel. NaN is rejected:
/// it would make every `OrderedFloat` comparison downstream meaningless.
pub(super) fn parse_plain_number(s: &str) -> Option<f64> {
    if s.is_empty() {
        return None;
    }
    let lower = s.to_ascii_lowercase();
    let v = match lower.as_str() {
        "-inf" | "-infinity" => f64::NEG_INFINITY,
        "+inf" | "+infinity" | "inf" | "infinity" => f64::INFINITY,
        _ => s.parse::<f64>().ok()?,
    };
    if v.is_nan() { None } else { Some(v) }
}

/// The most conditions one KNN prefilter may AND together — the inline
/// `<prefilter>=>[KNN …]` prefix and the explicit `FILTER` clause alike, since
/// both are read by `parse_filter_tree`. One more is `ERR invalid FILTER
/// expression`, the reply for any filter that cannot be honoured as written.
///
/// An input limit, for parity with the limits `HybridFilter` already puts on
/// its own filters at parse time (depth 4, 16 leaves; `hybrid_filter.rs`) and
/// for a bounded evaluation cost: every condition resolves a bitmap over the
/// index's payload and is intersected with the rest, so the work one query can
/// ask for grows with the count. It counts leaves across the whole expression,
/// groups and alternatives included.
pub(crate) const MAX_KNN_FILTER_CONDITIONS: usize = 128;

// -- SPARSE clause parsing --

/// Parse SPARSE clause from FT.SEARCH args.
///
/// Syntax: `... SPARSE @field_name $param_name ...`
///
/// Returns `(field_name, param_name)` where field_name has the `@` stripped
/// and param_name has the `$` stripped.
pub(crate) fn parse_sparse_clause(args: &[Frame]) -> Option<(Bytes, Bytes)> {
    let mut i = 2;
    while i < args.len() {
        if matches_keyword(&args[i], b"SPARSE") {
            i += 1;
            if i >= args.len() {
                return None;
            }
            // Read @field_name
            let field_raw = extract_bulk(&args[i])?;
            let field_str = std::str::from_utf8(&field_raw).ok()?;
            let field_name = if let Some(stripped) = field_str.strip_prefix('@') {
                Bytes::from(stripped.to_owned())
            } else {
                field_raw
            };
            i += 1;
            if i >= args.len() {
                return None;
            }
            // Read $param_name
            let param_raw = extract_bulk(&args[i])?;
            let param_str = std::str::from_utf8(&param_raw).ok()?;
            let param_name = if let Some(stripped) = param_str.strip_prefix('$') {
                Bytes::from(stripped.to_owned())
            } else {
                param_raw
            };
            return Some((field_name, param_name));
        }
        i += 1;
    }
    None
}

/// Parse optional RANGE threshold from args.
/// Returns `Some(f32)` if RANGE keyword found with a valid float value.
/// Used by FT.SEARCH to post-filter results by distance/similarity threshold.
pub(crate) fn parse_range_clause(args: &[Frame]) -> Option<f32> {
    for i in 0..args.len().saturating_sub(1) {
        if matches_keyword(&args[i], b"RANGE") {
            if let Some(val_bytes) = extract_bulk(&args[i + 1]) {
                return std::str::from_utf8(&val_bytes).ok()?.parse::<f32>().ok();
            }
        }
    }
    None
}

/// Parse optional `EXPAND GRAPH depth:N` clause from FT.SEARCH args.
///
/// Returns `None` if no EXPAND clause, `Some(depth)` if present.
/// Accepts both `EXPAND GRAPH depth:N` and `EXPAND GRAPH N` syntax.
#[cfg(feature = "graph")]
pub(crate) fn parse_expand_clause(args: &[Frame]) -> Option<u32> {
    for i in 0..args.len() {
        if matches_keyword(&args[i], b"EXPAND") {
            if i + 1 < args.len() && matches_keyword(&args[i + 1], b"GRAPH") {
                if i + 2 < args.len() {
                    // Parse "depth:N" syntax
                    if let Some(depth_arg) = extract_bulk(&args[i + 2]) {
                        if let Some(stripped) = depth_arg.strip_prefix(b"depth:") {
                            if let Ok(s) = std::str::from_utf8(stripped) {
                                return s.parse::<u32>().ok();
                            }
                        }
                        // Also accept bare integer
                        return parse_u32(&args[i + 2]);
                    }
                }
            }
        }
    }
    None
}

/// Parse AS_OF <timestamp_ms> clause from FT.SEARCH args.
///
/// Returns the wall-clock timestamp (i64 Unix millis) if present.
/// Used with TemporalRegistry.lsn_at() to resolve to a snapshot LSN.
pub(crate) fn parse_as_of_clause(args: &[Frame]) -> Option<i64> {
    for i in 0..args.len().saturating_sub(1) {
        if matches_keyword(&args[i], b"AS_OF") {
            if let Some(val_bytes) = extract_bulk(&args[i + 1]) {
                return std::str::from_utf8(&val_bytes)
                    .ok()?
                    .trim()
                    .parse::<i64>()
                    .ok();
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_expr(s: &[u8]) -> Option<FilterExpr> {
        match parse_filter_tree(s)? {
            FilterTree::Expr(e) => Some(e),
            FilterTree::All => None,
        }
    }

    /// `n` conditions, cycling through every condition kind the grammar reads.
    fn conditions(n: usize) -> String {
        const KINDS: [&str; 5] = [
            "@lang:{fr}",
            "@year:[2000 +inf]",
            "@active:{true}",
            "@year:[(1999 2100]",
            "@loc:[2.35 48.85 10]",
        ];
        (0..n)
            .map(|i| KINDS[i % KINDS.len()])
            .collect::<Vec<_>>()
            .join(" ")
    }

    fn leaves(e: &FilterExpr) -> usize {
        match e {
            FilterExpr::And(a, b) => leaves(a) + leaves(b),
            _ => 1,
        }
    }

    fn is_invalid_filter(p: FilterParse) -> bool {
        match p.into_option() {
            Err(Frame::Error(msg)) => msg.as_ref() == ERR_INVALID_FILTER,
            _ => false,
        }
    }

    fn filter_clause(filter: &str) -> [Frame; 5] {
        [
            Frame::BulkString(Bytes::from_static(b"idx")),
            Frame::BulkString(Bytes::from_static(b"*=>[KNN 3 @vec $q]")),
            Frame::BulkString(Bytes::from_static(b"FILTER")),
            Frame::BulkString(Bytes::from(filter.to_owned())),
            Frame::BulkString(Bytes::from_static(b"DIALECT")),
        ]
    }

    #[test]
    fn a_prefilter_at_the_condition_limit_parses_every_condition() {
        for n in [
            1,
            2,
            MAX_KNN_FILTER_CONDITIONS - 1,
            MAX_KNN_FILTER_CONDITIONS,
        ] {
            let s = conditions(n);
            let e = parse_expr(s.as_bytes()).expect("within the limit");
            assert_eq!(leaves(&e), n, "{n} conditions");
            // Both entry points accept it.
            let inline = format!("{s}=>[KNN 3 @vec $q]");
            match parse_inline_filter(inline.as_bytes()) {
                FilterParse::Parsed(e) => assert_eq!(leaves(&e), n),
                other => panic!("inline, {n} conditions: {other:?}"),
            }
            match parse_filter_clause(&filter_clause(&s)) {
                FilterParse::Parsed(e) => assert_eq!(leaves(&e), n),
                other => panic!("FILTER, {n} conditions: {other:?}"),
            }
        }
    }

    #[test]
    fn a_prefilter_over_the_condition_limit_is_an_invalid_filter() {
        for n in [MAX_KNN_FILTER_CONDITIONS + 1, MAX_KNN_FILTER_CONDITIONS + 2] {
            let s = conditions(n);
            assert!(parse_expr(s.as_bytes()).is_none(), "{n} conditions");
            let inline = format!("{s}=>[KNN 3 @vec $q]");
            assert!(
                is_invalid_filter(parse_inline_filter(inline.as_bytes())),
                "inline, {n} conditions: ERR invalid FILTER expression"
            );
            assert!(
                is_invalid_filter(parse_filter_clause(&filter_clause(&s))),
                "FILTER, {n} conditions: ERR invalid FILTER expression"
            );
        }
        // Trailing whitespace after the last allowed condition is not a condition.
        let s = format!("{}   ", conditions(MAX_KNN_FILTER_CONDITIONS));
        assert!(parse_expr(s.as_bytes()).is_some());
    }
}
