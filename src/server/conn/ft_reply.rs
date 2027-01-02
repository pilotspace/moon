//! What `FT.SEARCH` answers about the documents it found.
//!
//! The search engines decide which keys match, how they score and in which
//! order. This layer, shared by both runtimes' handlers, adds what a client
//! asked to see of them: the `RETURN` fields, `SORTBY`, `NOCONTENT`,
//! `WITHSCORES`, the distance under its `AS` name, `VECTOR_RANGE`, and the
//! RESP3 map shape. It runs after the scatter-gather, on the merged result, so
//! one and many shards answer alike.
//!
//! A KNN query that uses none of these on a RESP2 connection is passed through
//! untouched.
//!
//! Without `RETURN` a document comes with every field it has, as in
//! RediSearch. Two forms keep Moon's leaner reply of scores only: a KNN query
//! that does not name its distance (`AS`), and `HYBRID` / `SPARSE`.
//!
//! Distances: Moon ranks `COSINE` and `IP` by squared distance on the unit
//! sphere, `2 - 2cos`, and answers that as `__vec_score`. Under the name the
//! query gave it, and against a `VECTOR_RANGE` radius, a distance is what
//! RediSearch means by it, `1 - cos`.
//!
//! The documents of an `ON JSON` index are read with `JSON.GET`: a name means
//! the path it was declared with, and a document without `RETURN` is one field
//! `$`.
//!
//! Not covered: `FT.SEARCH` inside `MULTI` or a script does not come through
//! here.

use std::cmp::Ordering;

use bytes::Bytes;

use crate::command::vector_search::{
    extract_bulk, ft_info_resp3, is_text_query, matches_keyword, parse_knn_query, parse_usize,
};
use crate::protocol::Frame;
use crate::server::conn::core::{ConnectionContext, ConnectionState};
use crate::shard::doc_fetch::{Reach, read_each};
use crate::workspace::workspace_key;

const VEC_SCORE: &[u8] = b"__vec_score";
const BM25_SCORE: &[u8] = b"__bm25_score";

/// Most documents one `VECTOR_RANGE` query considers.
const RANGE_CANDIDATES: usize = 10_000;

/// What to do with the engine's reply.
pub(in crate::server::conn) enum ReplyPlan {
    /// Nothing: answer it as it is.
    AsIs,
    /// `FT.INFO` on RESP3.
    InfoMap,
    Search(Box<SearchPlan>),
    /// `FT.AGGREGATE` without `GROUPBY`: the engine only finds the documents.
    #[cfg(feature = "text-index")]
    Rows(Box<super::ft_rows::RowsPlan>),
    /// `FT.AGGREGATE` with `GROUPBY`.
    #[cfg(feature = "text-index")]
    Groups {
        cursor: bool,
        resp3: bool,
    },
}

/// One `RETURN` entry: the field and the name it is answered under.
#[derive(Debug, PartialEq)]
struct Returned {
    field: Bytes,
    name: Bytes,
}

#[derive(Debug)]
enum Order {
    /// The engine's own.
    Engine,
    /// The engine's, backwards.
    Reversed,
    Field {
        field: Bytes,
        desc: bool,
    },
}

#[derive(Debug)]
pub(in crate::server::conn) struct SearchPlan {
    /// The arguments for the engine, without the clauses handled here.
    engine_args: Vec<Frame>,
    index: Bytes,
    returned: Option<Vec<Returned>>,
    /// No `RETURN`: answer every field.
    all_fields: bool,
    /// The vector field a KNN query searches; `None` is the index's first.
    vector_field: Option<Bytes>,
    no_content: bool,
    with_scores: bool,
    order: Order,
    /// The name the query gave the vector distance.
    distance_name: Option<Bytes>,
    /// `VECTOR_RANGE`: drop anything further away.
    radius: Option<f64>,
    /// `LIMIT`, when it must be applied here rather than in the engine.
    page: Option<(usize, usize)>,
    resp3: bool,
    /// How a JSON value is shown: see `json::schema::shown`.
    dialect: u32,
}

impl ReplyPlan {
    /// The arguments to run, when they differ from the client's.
    pub(in crate::server::conn) fn engine_args(&self) -> Option<&[Frame]> {
        match self {
            ReplyPlan::Search(p) => Some(&p.engine_args),
            #[cfg(feature = "text-index")]
            ReplyPlan::Rows(p) => Some(&p.engine_args),
            _ => None,
        }
    }

    /// The command to run, when it is not the client's.
    pub(in crate::server::conn) fn engine_command(&self) -> Option<&'static [u8]> {
        match self {
            #[cfg(feature = "text-index")]
            ReplyPlan::Rows(_) => Some(b"FT.SEARCH"),
            _ => None,
        }
    }
}

/// Read the client's command.
///
/// # Errors
/// The error frame for a clause that cannot be honoured as written.
pub(in crate::server::conn) fn plan(
    cmd: &[u8],
    args: &[Frame],
    db_index: usize,
    proto: u8,
) -> Result<ReplyPlan, Frame> {
    #[cfg(feature = "text-index")]
    if cmd.eq_ignore_ascii_case(b"FT.AGGREGATE") {
        use super::ft_rows::Planned;
        let resp3 = proto >= 3;
        return Ok(match super::ft_rows::plan(args, db_index, resp3)? {
            Planned::Rows(p) => ReplyPlan::Rows(p),
            Planned::Groups { cursor } => ReplyPlan::Groups { cursor, resp3 },
        });
    }
    #[cfg(not(feature = "text-index"))]
    let _ = db_index;
    if proto >= 3 && cmd.eq_ignore_ascii_case(b"FT.INFO") {
        return Ok(ReplyPlan::InfoMap);
    }
    if !cmd.eq_ignore_ascii_case(b"FT.SEARCH") {
        return Ok(ReplyPlan::AsIs);
    }
    Ok(match plan_search(args, proto >= 3)? {
        Some(p) => ReplyPlan::Search(Box::new(p)),
        None => ReplyPlan::AsIs,
    })
}

fn err(msg: &'static [u8]) -> Frame {
    Frame::Error(Bytes::from_static(msg))
}

fn bulk(b: &'static [u8]) -> Frame {
    Frame::BulkString(Bytes::from_static(b))
}

fn integer(n: usize) -> Frame {
    Frame::BulkString(Bytes::copy_from_slice(
        itoa::Buffer::new().format(n).as_bytes(),
    ))
}

fn plan_search(args: &[Frame], resp3: bool) -> Result<Option<SearchPlan>, Frame> {
    let (Some(index), Some(query)) = (
        args.first().and_then(extract_bulk),
        args.get(1).and_then(extract_bulk),
    ) else {
        return Ok(None);
    };

    let mut kept: Vec<Frame> = Vec::with_capacity(args.len());
    let mut returned = None;
    let mut sort: Option<(Bytes, bool)> = None;
    let mut limit = None;
    let mut dialect = 1;
    let (mut no_content, mut with_scores, mut fused) = (false, false, false);

    let mut i = 2;
    while let Some(arg) = args.get(i) {
        // How many arguments this clause spans, when it is left to the engine.
        let mut span = 1;
        let counted = || args.get(i + 1).and_then(parse_usize);
        if matches_keyword(arg, b"RETURN") {
            let n = counted().ok_or(err(b"ERR Bad arguments for RETURN"))?;
            let listed = args
                .get(i + 2..)
                .and_then(|rest| rest.get(..n))
                .ok_or(err(b"ERR Bad arguments for RETURN"))?;
            // `RETURN 0` asks for no field at all.
            returned = Some(parse_returned(listed)?);
            i += 2 + n;
            continue;
        } else if matches_keyword(arg, b"SORTBY") {
            let field = args
                .get(i + 1)
                .and_then(extract_bulk)
                .ok_or(err(b"ERR Bad arguments for SORTBY"))?;
            i += 2;
            let desc = args.get(i).is_some_and(|a| matches_keyword(a, b"DESC"));
            if desc || args.get(i).is_some_and(|a| matches_keyword(a, b"ASC")) {
                i += 1;
            }
            sort = Some((field, desc));
            continue;
        } else if matches_keyword(arg, b"NOCONTENT") {
            no_content = true;
            i += 1;
            continue;
        } else if matches_keyword(arg, b"WITHSCORES") {
            with_scores = true;
            i += 1;
            continue;
        } else if matches_keyword(arg, b"LIMIT") {
            let count = args.get(i + 2).and_then(parse_usize);
            if let (Some(offset), Some(count)) = (counted(), count) {
                limit = Some((offset, count));
                i += 3;
                continue;
            }
        } else if matches_keyword(arg, b"PARAMS") || matches_keyword(arg, b"FIELDS") {
            span = counted().unwrap_or(0).saturating_add(2);
        } else if matches_keyword(arg, b"TAGS") {
            span = 3;
        } else if matches_keyword(arg, b"DIALECT") {
            span = 2;
            dialect = counted().and_then(|n| u32::try_from(n).ok()).unwrap_or(1);
        } else if matches_keyword(arg, b"HYBRID") || matches_keyword(arg, b"SPARSE") {
            fused = true;
        } else if [
            &b"FILTER"[..],
            b"SESSION",
            b"RANGE",
            b"AS_OF",
            b"SCORER",
            b"LANGUAGE",
            b"EXPANDER",
            b"PAYLOAD",
            b"TIMEOUT",
            b"SLOP",
            b"SEPARATOR",
            b"FRAGS",
            b"LEN",
        ]
        .iter()
        .any(|k| matches_keyword(arg, k))
        {
            span = 2;
        }
        let end = i.saturating_add(span).min(args.len());
        kept.extend_from_slice(&args[i..end]);
        i = end;
    }

    let range = parse_vector_range(&query, args)?;
    let knn = range.is_some() || !is_text_query(&query);
    let distance_name = match &range {
        Some(r) => r.distance_name.clone(),
        None if knn => knn_distance_name(&query),
        None => None,
    };
    let all_fields =
        returned.is_none() && !no_content && !fused && (!knn || distance_name.is_some());
    if !resp3
        && !all_fields
        && returned.is_none()
        && sort.is_none()
        && !no_content
        && !with_scores
        && distance_name.is_none()
        && range.is_none()
    {
        return Ok(None);
    }

    let by_distance =
        |f: &Bytes| knn && (distance_name.as_ref() == Some(f) || f.as_ref() == VEC_SCORE);
    let order = match sort {
        None => Order::Engine,
        Some((f, false)) if by_distance(&f) => Order::Engine,
        Some((f, true)) if by_distance(&f) => Order::Reversed,
        // Fused results are cut to a page by rank before they get here.
        Some(_) if fused => return Err(err(b"ERR SORTBY is not supported with HYBRID or SPARSE")),
        Some((field, desc)) => Order::Field { field, desc },
    };
    let reorders = !matches!(order, Order::Engine);

    let mut page = None;
    let mut engine_query = query;
    let mut engine_limit = limit;
    let radius = range.as_ref().map(|r| r.radius);
    if let Some(r) = range {
        let (offset, count) = limit.unwrap_or((0, 10));
        // Nearest first, so the page needs no candidate beyond its own end.
        let k = if reorders || count == 0 {
            RANGE_CANDIDATES
        } else {
            offset.saturating_add(count).min(RANGE_CANDIDATES)
        };
        engine_query = r.as_knn(k);
        engine_limit = None;
        page = Some((offset, count));
    } else if reorders && limit.is_none_or(|(_, count)| count > 0) {
        // Order first, cut after: the engine must answer every match.
        page = Some(limit.unwrap_or((0, usize::MAX)));
        engine_limit = (!knn).then_some((0, i64::MAX as usize));
    }

    let vector_field = parse_knn_query(&engine_query).and_then(|(_, field, _)| field);

    let mut engine_args = Vec::with_capacity(kept.len() + 5);
    engine_args.push(args[0].clone());
    engine_args.push(Frame::BulkString(engine_query));
    engine_args.append(&mut kept);
    if let Some((offset, count)) = engine_limit {
        engine_args.extend([bulk(b"LIMIT"), integer(offset), integer(count)]);
    }
    Ok(Some(SearchPlan {
        engine_args,
        index,
        returned,
        all_fields,
        vector_field,
        no_content,
        with_scores,
        order,
        distance_name,
        radius,
        page,
        resp3,
        dialect,
    }))
}

/// The tokens `RETURN` counts: `field [AS name]`, repeated.
fn parse_returned(tokens: &[Frame]) -> Result<Vec<Returned>, Frame> {
    let bad = || err(b"ERR Bad arguments for RETURN");
    let mut out = Vec::new();
    let mut i = 0;
    while let Some(token) = tokens.get(i) {
        let field = extract_bulk(token).ok_or_else(bad)?;
        i += 1;
        let mut name = field.clone();
        if tokens.get(i).is_some_and(|t| matches_keyword(t, b"AS")) {
            name = tokens.get(i + 1).and_then(extract_bulk).ok_or_else(bad)?;
            i += 2;
        }
        out.push(Returned { field, name });
    }
    Ok(out)
}

/// `{ $YIELD_DISTANCE_AS: name; … }`, given what is between the braces.
fn yielded_name(attributes: &str) -> Option<Bytes> {
    attributes.split(';').find_map(|pair| {
        let (key, value) = pair.split_once(':')?;
        key.trim()
            .eq_ignore_ascii_case("$YIELD_DISTANCE_AS")
            .then(|| Bytes::copy_from_slice(value.trim().as_bytes()))
    })
}

/// The name a `[KNN k @field $blob … AS name]` query, or the attributes after
/// it, gives the distance.
fn knn_distance_name(query: &[u8]) -> Option<Bytes> {
    let s = std::str::from_utf8(query).ok()?;
    let start = s.to_ascii_uppercase().find("[KNN")?;
    let (clause, after) = s[start..].split_once(']')?;
    let mut words = clause.split_whitespace();
    while let Some(w) = words.next() {
        if w.eq_ignore_ascii_case("AS") {
            return words.next().map(|n| Bytes::copy_from_slice(n.as_bytes()));
        }
    }
    let attributes = after.trim_start().strip_prefix("=>")?;
    let attributes = attributes.trim_start().strip_prefix('{')?;
    yielded_name(attributes.split_once('}')?.0)
}

/// `@field:[VECTOR_RANGE radius $blob]` and the filter around it.
#[derive(Debug)]
struct VectorRange {
    field: String,
    blob: String,
    radius: f64,
    distance_name: Option<Bytes>,
    /// The rest of the query.
    filter: String,
}

impl VectorRange {
    /// The `k` nearest documents that pass the filter.
    fn as_knn(&self, k: usize) -> Bytes {
        Bytes::from(format!(
            "{}=>[KNN {k} @{} ${}]",
            self.filter, self.field, self.blob
        ))
    }
}

fn parse_vector_range(query: &[u8], args: &[Frame]) -> Result<Option<VectorRange>, Frame> {
    const KEYWORD: &str = "VECTOR_RANGE";
    let Ok(s) = std::str::from_utf8(query) else {
        return Ok(None);
    };
    // ASCII upper-casing keeps every byte offset.
    let Some(at) = s.to_ascii_uppercase().find(KEYWORD) else {
        return Ok(None);
    };
    // Only `@field:[VECTOR_RANGE` is the clause; elsewhere it is a word.
    let Some(head) = s[..at].trim_end().strip_suffix('[') else {
        return Ok(None);
    };
    let Some((before, field)) = head
        .trim_end()
        .strip_suffix(':')
        .and_then(|h| h.rsplit_once('@'))
    else {
        return Ok(None);
    };
    let bad = || err(b"ERR invalid VECTOR_RANGE clause");
    let (clause, mut after) = s[at + KEYWORD.len()..].split_once(']').ok_or_else(bad)?;
    let mut words = clause.split_whitespace();
    let (Some(radius), Some(blob), None) = (words.next(), words.next(), words.next()) else {
        return Err(bad());
    };
    let radius = match radius.strip_prefix('$') {
        Some(name) => param(args, name.as_bytes())
            .and_then(|b| std::str::from_utf8(&b).ok().map(str::to_owned))
            .ok_or_else(bad)?,
        None => radius.to_owned(),
    };
    let radius: f64 = radius.parse().map_err(|_| bad())?;
    if radius.is_nan() || radius < 0.0 {
        return Err(bad());
    }
    let mut distance_name = None;
    if let Some(attributes) = after.trim_start().strip_prefix("=>") {
        let (attributes, rest) = attributes
            .trim_start()
            .strip_prefix('{')
            .and_then(|a| a.split_once('}'))
            .ok_or_else(bad)?;
        distance_name = yielded_name(attributes);
        after = rest;
    }
    // What is left must stand as a filter by itself. An `|` or `-` that
    // applied to the clause dangles now, and the filter grammar refuses it.
    let mut filter = format!("{} {}", before.trim(), after.trim());
    let bare: String = filter
        .chars()
        .filter(|c| !c.is_whitespace() && !matches!(c, '(' | ')'))
        .collect();
    if bare.is_empty() || bare == "*" {
        filter = "*".to_owned();
    } else {
        filter = format!("({})", filter.trim());
    }
    Ok(Some(VectorRange {
        field: field.trim().to_owned(),
        blob: blob.strip_prefix('$').ok_or_else(bad)?.to_owned(),
        radius,
        distance_name,
        filter,
    }))
}

/// A text value from `PARAMS`; a number may arrive as an integer frame.
fn param(args: &[Frame], name: &[u8]) -> Option<Bytes> {
    let at = args
        .iter()
        .skip(2)
        .position(|a| matches_keyword(a, b"PARAMS"))?
        + 2;
    let n = args.get(at + 1).and_then(parse_usize)?;
    args.get(at + 2..)?
        .iter()
        .take(n)
        .collect::<Vec<_>>()
        .chunks_exact(2)
        .find(|pair| matches!(extract_bulk(pair[0]), Some(k) if k.as_ref() == name))
        .and_then(|pair| extract_bulk(pair[1]))
}

/// One found document.
struct Hit {
    key: Bytes,
    /// What the engine said about it: scores, highlighted fields.
    said: Vec<(Bytes, Frame)>,
    /// The `RETURN` values read from the hash, in `RETURN` order; without
    /// `RETURN`, its names and values in turn.
    read: Vec<Frame>,
    /// The vector distance in the client's terms.
    distance: Option<Frame>,
}

impl Hit {
    fn said(&self, name: &[u8]) -> Option<&Frame> {
        self.said.iter().find(|(n, _)| n == name).map(|(_, v)| v)
    }

    fn number(&self, name: &[u8]) -> Option<f64> {
        self.said(name).and_then(as_number)
    }
}

fn as_number(f: &Frame) -> Option<f64> {
    match f {
        Frame::BulkString(b) | Frame::SimpleString(b) => std::str::from_utf8(b).ok()?.parse().ok(),
        Frame::Integer(n) => Some(*n as f64),
        Frame::Double(d) => Some(*d),
        _ => None,
    }
}

/// Turn the engine's reply into the one the client asked for.
pub(in crate::server::conn) async fn finish(
    plan: ReplyPlan,
    reply: Frame,
    conn: &ConnectionState,
    ctx: &ConnectionContext,
) -> Frame {
    match plan {
        ReplyPlan::AsIs => reply,
        ReplyPlan::InfoMap => ft_info_resp3(reply),
        #[cfg(feature = "text-index")]
        ReplyPlan::Groups { cursor, resp3 } => super::ft_rows::finish_groups(reply, cursor, resp3),
        #[cfg(feature = "text-index")]
        ReplyPlan::Rows(plan) => {
            let Frame::Array(items) = reply else {
                return reply;
            };
            let (_, hits, _) = split_reply(items.to_vec());
            let keys = hits.into_iter().map(|h| h.key).collect();
            super::ft_rows::finish(*plan, keys, conn, ctx)
                .await
                .unwrap_or_else(|e| e)
        }
        ReplyPlan::Search(plan) => finish_search(&plan, reply, conn, ctx)
            .await
            .unwrap_or_else(|e| e),
    }
}

async fn finish_search(
    plan: &SearchPlan,
    reply: Frame,
    conn: &ConnectionState,
    ctx: &ConnectionContext,
) -> Result<Frame, Frame> {
    let Frame::Array(items) = reply else {
        return Ok(reply);
    };
    let (mut total, mut hits, tail) = split_reply(items.to_vec());

    if plan.distance_name.is_some() || plan.radius.is_some() {
        let halve = ranks_on_unit_sphere(plan, conn.selected_db);
        for hit in &mut hits {
            hit.distance = match hit.number(VEC_SCORE) {
                Some(d) if halve => {
                    let text = ryu::Buffer::new().format(d as f32 / 2.0).to_owned();
                    Some(Frame::BulkString(Bytes::from(text)))
                }
                _ => hit.said(VEC_SCORE).cloned(),
            };
        }
    }
    if let Some(radius) = plan.radius {
        // The engine measures in f32; compare there, or a document exactly on
        // the radius falls off it by a rounding.
        hits.retain(|h| {
            h.distance
                .as_ref()
                .and_then(as_number)
                .is_some_and(|d| d as f32 <= radius as f32)
        });
        total = hits.len();
    }

    let reach = reach(conn.selected_db, ctx);
    let keys_of = |hits: &[Hit]| -> Vec<Bytes> {
        hits.iter()
            .map(|h| workspace_key(conn.workspace_id.as_ref(), &h.key))
            .collect()
    };

    let schema = json_schema(&plan.index, conn.selected_db);

    match &plan.order {
        Order::Engine => {}
        Order::Reversed => hits.reverse(),
        Order::Field { field, desc } => {
            let mut shown: Vec<Frame> = Vec::new();
            let stored = if hits.iter().all(|h| h.said(field).is_some()) {
                Vec::new()
            } else if let Some(schema) = &schema {
                // Sorted by the plain value, shown as the dialect has it.
                let paths = [schema.resolve(field)];
                let rows = read_paths(&reach, &keys_of(&hits), &paths, &[1, plan.dialect]).await?;
                let (plain, as_shown) = rows
                    .into_iter()
                    .map(|row| {
                        let mut row = row.unwrap_or_default().into_iter();
                        let mut next = || row.next().unwrap_or(Frame::Null);
                        (next(), next())
                    })
                    .unzip();
                shown = as_shown;
                plain
            } else {
                let arg = [Frame::BulkString(field.clone())];
                read_each(&reach, b"HGET", &keys_of(&hits), &arg).await?
            };
            let numeric =
                stored.is_empty() || is_numeric_field(&plan.index, field, conn.selected_db);
            let keep = schema.is_some() && plan.all_fields;
            let mut keyed: Vec<(Option<SortKey>, Hit)> = hits
                .into_iter()
                .enumerate()
                .map(|(i, mut h)| {
                    let value = h.said(field).or_else(|| stored.get(i));
                    let sort_key = value.and_then(|v| SortKey::of(v, numeric));
                    if keep && let Some(v) = shown.get(i).filter(|v| **v != Frame::Null) {
                        h.said.push((field.clone(), v.clone()));
                    }
                    (sort_key, h)
                })
                .collect();
            keyed.sort_by(|a, b| SortKey::order(&a.0, &b.0, *desc));
            hits = keyed.into_iter().map(|(_, h)| h).collect();
        }
    }
    if let Some((offset, count)) = plan.page {
        hits = hits.into_iter().skip(offset).take(count).collect();
    }

    if plan.all_fields && !hits.is_empty() {
        let keys = keys_of(&hits);
        let cmd: &'static [u8] = match schema {
            Some(_) => b"JSON.GET",
            None => b"HGETALL",
        };
        let rows = read_each(&reach, cmd, &keys, &[]).await?;
        for (hit, row) in hits.iter_mut().zip(rows) {
            hit.read = match row {
                Frame::BulkString(text) if schema.is_some() => {
                    vec![bulk(b"$"), Frame::BulkString(as_shown(text, plan.dialect))]
                }
                Frame::Array(pairs) => pairs.to_vec(),
                Frame::Map(pairs) => pairs.into_iter().flat_map(|(k, v)| [k, v]).collect(),
                _ => Vec::new(),
            };
        }
        total -= drop_vanished(&reach, &mut hits, &keys).await?;
    }
    if let Some(returned) = plan.returned.as_ref().filter(|_| !plan.no_content) {
        let wanted: Vec<Frame> = returned
            .iter()
            .map(|r| Frame::BulkString(r.field.clone()))
            .collect();
        let only_distance = returned
            .iter()
            .all(|r| Some(&r.field) == plan.distance_name.as_ref());
        if !hits.is_empty() && !only_distance {
            let keys = keys_of(&hits);
            if let Some(schema) = &schema {
                let paths: Vec<Option<Bytes>> =
                    returned.iter().map(|r| schema.resolve(&r.field)).collect();
                let rows = read_paths(&reach, &keys, &paths, &[plan.dialect]).await?;
                for (hit, row) in hits.iter_mut().zip(rows) {
                    hit.read = row.unwrap_or_default();
                }
            } else {
                let rows = read_each(&reach, b"HMGET", &keys, &wanted).await?;
                for (hit, row) in hits.iter_mut().zip(rows) {
                    if let Frame::Array(values) = row {
                        hit.read = values.to_vec();
                    }
                }
            }
            total -= drop_vanished(&reach, &mut hits, &keys).await?;
        }
    }
    Ok(if plan.resp3 {
        as_map(plan, total, hits, tail)
    } else {
        as_list(plan, total, hits, tail)
    })
}

/// How this connection reads the documents of database `db_index`.
pub(super) fn reach(db_index: usize, ctx: &ConnectionContext) -> Reach<'_> {
    Reach {
        my_shard: ctx.shard_id,
        num_shards: ctx.num_shards,
        db_index,
        shard_databases: &ctx.shard_databases,
        dispatch_tx: &ctx.dispatch_tx,
        spsc_notifiers: &ctx.spsc_notifiers,
        cached_clock: &ctx.cached_clock,
    }
}

/// A whole JSON document as the field `$`.
fn as_shown(text: Bytes, dialect: u32) -> Bytes {
    if dialect < 3 {
        return text;
    }
    Bytes::from([b"[", text.as_ref(), b"]"].concat())
}

/// What each document has at each of `paths`, in order, as a reply of each of
/// `dialects` shows it, one dialect after the other:
/// `Null` for a path without a match, or a name that is none. `None` for a
/// document that is gone.
pub(super) async fn read_paths(
    reach: &Reach<'_>,
    keys: &[Bytes],
    paths: &[Option<Bytes>],
    dialects: &[u32],
) -> Result<Vec<Option<Vec<Frame>>>, Frame> {
    use crate::json::schema::shown;
    use serde_json::Value;

    let mut asked: Vec<Frame> = Vec::with_capacity(paths.len());
    for path in paths.iter().flatten() {
        let path = Frame::BulkString(path.clone());
        if !asked.contains(&path) {
            asked.push(path);
        }
    }
    let nothing = || Some(vec![Frame::Null; paths.len() * dialects.len()]);
    if asked.is_empty() {
        return Ok(keys.iter().map(|_| nothing()).collect());
    }
    let rows = read_each(reach, b"JSON.GET", keys, &asked).await?;
    Ok(rows
        .into_iter()
        .map(|row| {
            let Frame::BulkString(text) = row else {
                return None;
            };
            // One path answers its matches, several an object of them by path.
            let found = crate::json::parse(&text).unwrap_or(Value::Null);
            let wanted = dialects
                .iter()
                .flat_map(|d| paths.iter().map(move |p| (*d, p)));
            let row = wanted
                .map(|(dialect, path)| {
                    let path = path.as_ref().and_then(|p| std::str::from_utf8(p).ok());
                    let matched = match (&found, path) {
                        (_, None) => None,
                        (Value::Array(all), Some(_)) => Some(all),
                        (object, Some(path)) => object.get(path).and_then(Value::as_array),
                    };
                    matched
                        .and_then(|m| shown(m, dialect))
                        .map_or(Frame::Null, Frame::BulkString)
                })
                .collect();
            Some(row)
        })
        .collect())
}

/// Remove the documents that expired or were deleted since the search matched
/// them, and say how many. Only a document without any of the fields can be
/// one, so the usual page costs nothing here.
async fn drop_vanished(
    reach: &Reach<'_>,
    hits: &mut Vec<Hit>,
    keys: &[Bytes],
) -> Result<usize, Frame> {
    let blank: Vec<bool> = hits
        .iter()
        .map(|h| h.read.iter().all(|v| matches!(v, Frame::Null)))
        .collect();
    let suspects: Vec<Bytes> = keys
        .iter()
        .zip(&blank)
        .filter(|(_, blank)| **blank)
        .map(|(k, _)| k.clone())
        .collect();
    if suspects.is_empty() {
        return Ok(0);
    }
    let mut exists = read_each(reach, b"EXISTS", &suspects, &[])
        .await?
        .into_iter();
    let before = hits.len();
    let mut blank = blank.into_iter();
    hits.retain(|_| {
        !blank.next().unwrap_or(false) || !matches!(exists.next(), Some(Frame::Integer(0)))
    });
    Ok(before - hits.len())
}

/// `[total, key, [name, value, …], …, <trailing metadata>]` taken apart.
fn split_reply(items: Vec<Frame>) -> (usize, Vec<Hit>, Vec<Frame>) {
    let mut items = items.into_iter().peekable();
    let total = match items.next() {
        Some(Frame::Integer(n)) => usize::try_from(n).unwrap_or(0),
        _ => 0,
    };
    let mut hits = Vec::new();
    let mut tail = Vec::new();
    while let Some(key) = items.next() {
        match (key, items.next()) {
            (Frame::BulkString(key), Some(Frame::Array(fields))) => {
                let mut said = Vec::with_capacity(fields.len() / 2);
                let mut fields = fields.iter().cloned();
                while let (Some(name), Some(value)) = (fields.next(), fields.next()) {
                    if let Frame::BulkString(name) = name {
                        said.push((name, value));
                    }
                }
                hits.push(Hit {
                    key,
                    said,
                    read: Vec::new(),
                    distance: None,
                });
            }
            // `dense_hits N sparse_hits M` after a fused search.
            (name, value) => {
                tail.push(name);
                tail.extend(value);
            }
        }
    }
    (total, hits, tail)
}

/// Whether the searched field's engine distance is `2 - 2cos` rather than the
/// squared Euclidean distance a client expects as it is.
fn ranks_on_unit_sphere(plan: &SearchPlan, db: usize) -> bool {
    use crate::vector::types::DistanceMetric;
    let Ok(db) = u8::try_from(db) else {
        return false;
    };
    crate::shard::slice::with_shard(|s| {
        s.vector_store
            .get_index_for_db(&plan.index, db)
            .is_some_and(|idx| {
                let named = plan.vector_field.as_ref().and_then(|name| {
                    idx.meta
                        .vector_fields
                        .iter()
                        .find(|f| f.field_name.eq_ignore_ascii_case(name))
                });
                let metric = named.map_or(idx.meta.metric, |f| f.metric);
                metric != DistanceMetric::L2
            })
    })
}

/// The schema of the searched index, when it is `ON JSON`.
pub(super) fn json_schema(
    index: &Bytes,
    db: usize,
) -> Option<std::sync::Arc<crate::json::schema::JsonSchema>> {
    let db = u8::try_from(db).ok()?;
    crate::shard::slice::with_shard(|s| {
        s.text_store
            .get_index_for_db(index, db)
            .and_then(|idx| idx.json.clone())
    })
}

fn is_numeric_field(index: &Bytes, field: &Bytes, db: usize) -> bool {
    #[cfg(feature = "text-index")]
    {
        let Ok(db) = u8::try_from(db) else {
            return false;
        };
        crate::shard::slice::with_shard(|s| {
            s.text_store.get_index_for_db(index, db).is_some_and(|idx| {
                idx.numeric_fields
                    .iter()
                    .any(|f| f.field_name.eq_ignore_ascii_case(field))
            })
        })
    }
    #[cfg(not(feature = "text-index"))]
    {
        let _ = (index, field, db);
        false
    }
}

#[derive(Debug, PartialEq)]
enum SortKey {
    Number(f64),
    Text(Vec<u8>),
}

impl SortKey {
    fn of(value: &Frame, numeric: bool) -> Option<SortKey> {
        if numeric {
            return as_number(value)
                .filter(|n| !n.is_nan())
                .map(SortKey::Number);
        }
        match value {
            Frame::BulkString(b) => Some(SortKey::Text(b.to_ascii_lowercase())),
            _ => None,
        }
    }

    /// Documents without the field come last in either direction.
    fn order(a: &Option<SortKey>, b: &Option<SortKey>, desc: bool) -> Ordering {
        let (a, b) = match (a, b) {
            (Some(a), Some(b)) => (a, b),
            _ => return b.is_some().cmp(&a.is_some()),
        };
        let up = match (a, b) {
            (SortKey::Number(a), SortKey::Number(b)) => a.total_cmp(b),
            (SortKey::Text(a), SortKey::Text(b)) => a.cmp(b),
            (SortKey::Number(_), SortKey::Text(_)) => Ordering::Less,
            (SortKey::Text(_), SortKey::Number(_)) => Ordering::Greater,
        };
        if desc { up.reverse() } else { up }
    }
}

/// The name/value pairs answered for one document.
fn shown(plan: &SearchPlan, hit: &Hit) -> Vec<(Frame, Frame)> {
    let name = |b: &Bytes| Frame::BulkString(b.clone());
    let distance = plan
        .distance_name
        .as_ref()
        .and_then(|n| Some((n, hit.distance.as_ref()?)));
    let Some(returned) = &plan.returned else {
        let mut out: Vec<_> = hit.said.iter().map(|(n, v)| (name(n), v.clone())).collect();
        if let Some((n, v)) = distance.filter(|(n, _)| hit.said(n).is_none()) {
            out.push((name(n), v.clone()));
        }
        for pair in hit.read.chunks_exact(2) {
            let taken = out.iter().any(|(n, _)| *n == pair[0]);
            if !taken {
                out.push((pair[0].clone(), pair[1].clone()));
            }
        }
        return out;
    };
    let mut out = Vec::with_capacity(returned.len() + 1);
    for (i, r) in returned.iter().enumerate() {
        let value = match distance {
            Some((n, v)) if *n == r.field => Some(v),
            _ => hit
                .said(&r.field)
                .or_else(|| hit.read.get(i).filter(|v| !matches!(v, Frame::Null))),
        };
        if let Some(v) = value {
            out.push((name(&r.name), v.clone()));
        }
    }
    // Moon's own score fields stay for a query that has no other way to see
    // the score: the distance was not named, the relevance not asked for.
    for (n, v) in &hit.said {
        let asked = returned.iter().any(|r| r.field == *n);
        let keep = match n.as_ref() {
            VEC_SCORE => plan.distance_name.is_none(),
            BM25_SCORE => {
                !plan.with_scores
                    && !matches!(plan.order, Order::Field { .. })
                    && as_number(v).is_some_and(|s| s != 0.0)
            }
            other => other.starts_with(b"__"),
        };
        if keep && !asked {
            out.push((name(n), v.clone()));
        }
    }
    out
}

fn score_of(hit: &Hit) -> f64 {
    hit.number(BM25_SCORE).unwrap_or(0.0)
}

/// The RESP2 reply: `[total, key, (score), (fields), …]`.
fn as_list(plan: &SearchPlan, total: usize, hits: Vec<Hit>, tail: Vec<Frame>) -> Frame {
    let mut out = Vec::with_capacity(1 + hits.len() * 3 + tail.len());
    out.push(Frame::Integer(total as i64));
    for hit in hits {
        out.push(Frame::BulkString(hit.key.clone()));
        if plan.with_scores {
            let score = hit.said(BM25_SCORE).cloned();
            out.push(score.unwrap_or_else(|| bulk(b"0")));
        }
        if !plan.no_content {
            let fields: Vec<Frame> = shown(plan, &hit)
                .into_iter()
                .flat_map(|(n, v)| [n, v])
                .collect();
            out.push(Frame::Array(fields.into()));
        }
    }
    out.extend(tail);
    Frame::Array(out.into())
}

/// The RESP3 reply, as RediSearch shapes it.
fn as_map(plan: &SearchPlan, total: usize, hits: Vec<Hit>, tail: Vec<Frame>) -> Frame {
    let results: Vec<Frame> = hits
        .into_iter()
        .map(|hit| {
            let mut doc = vec![(bulk(b"id"), Frame::BulkString(hit.key.clone()))];
            if plan.with_scores {
                doc.push((bulk(b"score"), Frame::Double(score_of(&hit))));
            }
            if !plan.no_content {
                doc.push((bulk(b"extra_attributes"), Frame::Map(shown(plan, &hit))));
            }
            doc.push((bulk(b"values"), Frame::Array(Vec::new().into())));
            Frame::Map(doc)
        })
        .collect();
    let mut out = vec![
        (bulk(b"attributes"), Frame::Array(Vec::new().into())),
        (bulk(b"total_results"), Frame::Integer(total as i64)),
        (bulk(b"results"), Frame::Array(results.into())),
        (bulk(b"format"), bulk(b"STRING")),
        (bulk(b"warning"), Frame::Array(Vec::new().into())),
    ];
    let mut tail = tail.into_iter();
    while let (Some(n), Some(v)) = (tail.next(), tail.next()) {
        out.push((n, v));
    }
    Frame::Map(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(words: &[&str]) -> Vec<Frame> {
        words
            .iter()
            .map(|w| Frame::BulkString(Bytes::copy_from_slice(w.as_bytes())))
            .collect()
    }

    fn planned(words: &[&str]) -> SearchPlan {
        plan_search(&args(words), false).unwrap().unwrap()
    }

    fn sent(p: &SearchPlan) -> Vec<String> {
        p.engine_args
            .iter()
            .map(|f| String::from_utf8(extract_bulk(f).unwrap().to_vec()).unwrap())
            .collect()
    }

    #[test]
    fn a_plain_query_is_left_alone() {
        for q in [
            &[
                "i",
                "*=>[KNN 3 @v $b]",
                "PARAMS",
                "2",
                "b",
                "x",
                "LIMIT",
                "0",
                "2",
            ][..],
            &["i", "hello", "HYBRID", "VECTOR", "@v", "$b"],
            // Parameter values are data, whatever they spell.
            &["i", "*=>[KNN 3 @v $b]", "PARAMS", "2", "b", "NOCONTENT"],
        ] {
            assert!(plan_search(&args(q), false).unwrap().is_none(), "{q:?}");
        }
        assert!(plan_search(&args(&["i", "hello"]), true).unwrap().is_some());
    }

    #[test]
    fn a_redisvl_vector_query_keeps_the_engine_order_and_page() {
        let p = planned(&[
            "i",
            "(@u:{a})=>[KNN 10 @v $vector EF_RUNTIME $EF AS vector_distance]",
            "RETURN",
            "4",
            "u",
            "AS",
            "user",
            "vector_distance",
            "SORTBY",
            "vector_distance",
            "ASC",
            "DIALECT",
            "2",
            "LIMIT",
            "0",
            "10",
            "params",
            "2",
            "vector",
            "RETURN",
        ]);
        assert!(matches!(p.order, Order::Engine));
        assert_eq!(p.page, None);
        assert_eq!(p.distance_name.as_deref(), Some(&b"vector_distance"[..]));
        let user = &p.returned.as_ref().unwrap()[0];
        assert_eq!((&user.field[..], &user.name[..]), (&b"u"[..], &b"user"[..]));
        assert_eq!(
            sent(&p)[2..],
            [
                "DIALECT", "2", "params", "2", "vector", "RETURN", "LIMIT", "0", "10"
            ]
        );
    }

    #[test]
    fn sorting_by_a_field_pages_after_the_sort() {
        let text = planned(&["h", "@s:{x}", "SORTBY", "ts", "DESC", "LIMIT", "2", "5"]);
        assert_eq!(text.page, Some((2, 5)));
        assert_eq!(sent(&text)[2..], ["LIMIT", "0", "9223372036854775807"]);
        let knn = planned(&["h", "*=>[KNN 9 @v $b]", "SORTBY", "n", "LIMIT", "2", "5"]);
        assert_eq!((knn.page, sent(&knn).len()), (Some((2, 5)), 2));
        // A count needs no order.
        let count = planned(&["h", "*", "SORTBY", "n", "LIMIT", "0", "0"]);
        assert_eq!(
            (count.page, &sent(&count)[2..]),
            (None, &["LIMIT".to_owned(), "0".into(), "0".into()][..])
        );
    }

    #[test]
    fn a_range_query_becomes_a_filtered_knn() {
        let base = ["PARAMS", "4", "r", "0.2", "b", "x", "LIMIT", "5", "10"];
        for (query, want) in [
            (
                "@v:[VECTOR_RANGE $r $b]=>{$YIELD_DISTANCE_AS: d} (@u:{a})",
                "((@u:{a}))=>[KNN 15 @v $b]",
            ),
            (
                "(@u:{a} @v:[vector_range 0.2 $b]=>{$EPSILON: 1; $yield_distance_as: d})",
                "((@u:{a} ))=>[KNN 15 @v $b]",
            ),
            (
                "(@v:[VECTOR_RANGE $r $b]=>{$YIELD_DISTANCE_AS: d})",
                "*=>[KNN 15 @v $b]",
            ),
        ] {
            let mut a = vec!["i", query];
            a.extend(base);
            let p = planned(&a);
            assert_eq!(sent(&p)[1], want);
            assert_eq!(p.distance_name.as_deref(), Some(&b"d"[..]));
            assert_eq!((p.radius, p.page), (Some(0.2), Some((5, 10))));
        }
        for bad in [
            "@v:[VECTOR_RANGE $missing $b]",
            "@v:[VECTOR_RANGE -1 $b]",
            "@v:[VECTOR_RANGE 1 b]",
            "@v:[VECTOR_RANGE 1]",
            "@v:[VECTOR_RANGE 1 $b",
        ] {
            assert!(plan_search(&args(&["i", bad]), false).is_err(), "{bad}");
        }
        // The word in a text query is a word.
        assert!(planned(&["i", "@t:(vector_range)"]).radius.is_none());
    }

    #[test]
    fn malformed_clauses_are_errors() {
        for bad in [
            &["i", "a", "RETURN"][..],
            &["i", "a", "RETURN", "x"],
            &["i", "a", "RETURN", "2", "f"],
            &["i", "a", "RETURN", "18446744073709551615", "f"],
            &["i", "a", "RETURN", "2", "f", "AS"],
            &["i", "a", "SORTBY"],
        ] {
            assert!(plan_search(&args(bad), false).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn missing_values_sort_last_both_ways() {
        let n = |v: f64| Some(SortKey::Number(v));
        for (desc, want) in [
            (false, [n(-1.0), n(9.0), n(10.0), None]),
            (true, [n(10.0), n(9.0), n(-1.0), None]),
        ] {
            let mut keys = vec![None, n(10.0), n(-1.0), n(9.0)];
            keys.sort_by(|a, b| SortKey::order(a, b, desc));
            assert_eq!(keys, want);
        }
    }

    fn engine_reply() -> Frame {
        let fields = Frame::Array(args(&["__vec_score", "0.5", "__bm25_score", "2.5"]).into());
        Frame::Array(
            vec![
                Frame::Integer(7),
                bulk(b"d:1"),
                fields,
                bulk(b"dense_hits"),
                Frame::Integer(3),
            ]
            .into(),
        )
    }

    fn shaped(words: &[&str], resp3: bool) -> Frame {
        let p = plan_search(&args(words), resp3).unwrap().unwrap();
        let Frame::Array(items) = engine_reply() else {
            unreachable!()
        };
        let (total, mut hits, tail) = split_reply(items.to_vec());
        hits[0].read = vec![bulk(b"ann"), Frame::Null];
        hits[0].distance = Some(bulk(b"0.25"));
        if resp3 {
            as_map(&p, total, hits, tail)
        } else {
            as_list(&p, total, hits, tail)
        }
    }

    #[test]
    fn a_document_shows_what_was_asked_for() {
        let knn = "*=>[KNN 3 @v $b AS d]";
        let fields = |f: &Frame, at: usize| -> Vec<Frame> {
            let Frame::Array(a) = f else { panic!("{f:?}") };
            let Frame::Array(inner) = &a[at] else {
                panic!("{f:?}")
            };
            inner.to_vec()
        };
        // A field the document lacks is left out, the distance goes by its name.
        let r = shaped(
            &["i", knn, "RETURN", "3", "u", "gone", "d", "WITHSCORES"],
            false,
        );
        assert_eq!(fields(&r, 3), args(&["u", "ann", "d", "0.25"]));
        // An unnamed distance keeps Moon's name.
        let r = shaped(
            &["i", "*=>[KNN 3 @v $b]", "RETURN", "1", "u", "WITHSCORES"],
            false,
        );
        assert_eq!(fields(&r, 3), args(&["u", "ann", "__vec_score", "0.5"]));

        let Frame::Array(r) = shaped(&["i", knn, "NOCONTENT"], false) else {
            panic!()
        };
        assert_eq!(r.len(), 4, "total, key, and the fused-search counts");

        let Frame::Map(r) = shaped(&["i", knn, "RETURN", "1", "u", "WITHSCORES"], true) else {
            panic!()
        };
        assert_eq!(r[1], (bulk(b"total_results"), Frame::Integer(7)));
        let Frame::Array(results) = &r[2].1 else {
            panic!()
        };
        assert_eq!(
            results[0],
            Frame::Map(vec![
                (bulk(b"id"), bulk(b"d:1")),
                (bulk(b"score"), Frame::Double(2.5)),
                (
                    bulk(b"extra_attributes"),
                    Frame::Map(vec![(bulk(b"u"), bulk(b"ann"))])
                ),
                (bulk(b"values"), Frame::Array(Vec::new().into())),
            ])
        );
        assert_eq!(r[5], (bulk(b"dense_hits"), Frame::Integer(3)));
    }
}
