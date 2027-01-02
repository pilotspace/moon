//! `FT.AGGREGATE` without `GROUPBY`, and `FT.CURSOR`.
//!
//! Such a pipeline answers documents. It runs here, on the connection, in two
//! halves: the search engine says which documents match, exactly as it does
//! for `FT.SEARCH`, and their rows are then read from the shards that own them
//! a page at a time. A cursor therefore holds keys, not documents, however
//! much `LOAD` asks for; only a pipeline that has to see every row before it
//! can answer one (`SORTBY`) builds them all.
//!
//! A cursor is known to the whole process: a client may read it from any of
//! its connections. A document that is deleted before its page is read is left
//! out of it.

use std::collections::{HashMap, VecDeque};
use std::time::Instant;

use bytes::Bytes;
use parking_lot::Mutex;

use crate::command::vector_search::ft_aggregate::{
    AggregateArgs, CursorArgs, KEY_COLUMN, build_aggregate_response, columns, for_index,
    parse_aggregate_args,
};
use crate::command::vector_search::{extract_bulk, is_text_query, matches_keyword, parse_usize};
use crate::json::schema::JsonSchema;
use crate::protocol::Frame;
use crate::server::conn::core::{ConnectionContext, ConnectionState};
use crate::server::conn::ft_reply::{json_schema, reach, read_paths};
use crate::shard::doc_fetch::read_each;
use crate::text::aggregate::{
    AggregateRow, AggregateStep, AggregateValue, LoadField, execute_pipeline,
};
use crate::workspace::workspace_key;

/// Most open cursors. A client that abandons them must not grow the process.
const MAX_CURSORS: usize = 1024;
/// Most documents read at once.
const CHUNK: usize = 1000;
/// Marks the column that holds how `DIALECT 3` shows another one. The pipeline
/// compares plain values; no field a client names starts with this byte.
const SHOWN: u8 = 0;

fn err(msg: &'static [u8]) -> Frame {
    Frame::Error(Bytes::from_static(msg))
}

/// The rows still to be answered for one pipeline.
#[derive(Debug)]
pub(super) struct Rows {
    index: Bytes,
    db_index: usize,
    dialect: u32,
    /// Matched and not read yet.
    keys: VecDeque<Bytes>,
    columns: Vec<LoadField>,
    everything: bool,
    /// Rows a whole-set pipeline already made.
    ready: VecDeque<AggregateRow>,
    /// Applied to each chunk of rows: only filters, unless `whole`.
    pipeline: Vec<AggregateStep>,
    /// The pipeline must see every row at once.
    whole: bool,
    /// `LIMIT`, when it can be applied while reading.
    skip: usize,
    left: usize,
}

#[derive(Debug)]
pub(super) struct RowsPlan {
    pub(super) engine_args: Vec<Frame>,
    rows: Rows,
    cursor: Option<CursorArgs>,
    resp3: bool,
}

pub(super) enum Planned {
    Rows(Box<RowsPlan>),
    /// There is a `GROUPBY` of all matches: the engine runs all of it. `cursor`: the client
    /// asked for one; the groups are all in its first page.
    Groups {
        cursor: bool,
    },
}

/// How to run `FT.AGGREGATE args`.
///
/// # Errors
/// The error frame for arguments that cannot be honoured.

pub(super) fn plan(args: &[Frame], db_index: usize, resp3: bool) -> Result<Planned, Frame> {
    let AggregateArgs {
        index_name,
        query,
        mut pipeline,
        cursor,
        dialect,
    } = parse_aggregate_args(args)?;
    let of_rows = |s: &AggregateStep| {
        matches!(
            s,
            AggregateStep::SortBy { .. } | AggregateStep::Limit { .. }
        )
    };
    let group = pipeline
        .iter()
        .position(|s| matches!(s, AggregateStep::GroupBy { .. }));
    // Shards group what they hold. Where the rows are first cut or ordered as a
    // whole, they have to come together before that.
    if let Some(at) = group
        && !(is_text_query(&query) && pipeline[..at].iter().any(of_rows))
    {
        return Ok(Planned::Groups {
            cursor: cursor.is_some(),
        });
    }
    if !is_text_query(&query) {
        return Err(err(b"ERR FT.AGGREGATE does not support KNN queries"));
    }
    if let Ok(db) = u8::try_from(db_index) {
        crate::shard::slice::with_shard(|s| {
            if let Some(index) = s.text_store.get_index_for_db(&index_name, db) {
                pipeline = for_index(&pipeline, index);
            }
        });
    }
    let (columns, everything) = columns(&pipeline);
    // `LOAD` and filters, then at most one `LIMIT`, can be answered as the
    // documents are read.
    let stages: Vec<&AggregateStep> = pipeline
        .iter()
        .filter(|s| !matches!(s, AggregateStep::Load(_)))
        .collect();
    let filters = stages
        .iter()
        .take_while(|s| matches!(s, AggregateStep::Filter(_)))
        .count();
    let (whole, skip, left) = match stages.get(filters..) {
        Some([]) | None => (false, 0, usize::MAX),
        Some([AggregateStep::Limit { offset, count }]) => (false, *offset, *count),
        _ => (true, 0, usize::MAX),
    };
    if !whole {
        pipeline.retain(|s| matches!(s, AggregateStep::Filter(_)));
    }
    let word = |w: &'static [u8]| Frame::BulkString(Bytes::from_static(w));
    Ok(Planned::Rows(Box::new(RowsPlan {
        engine_args: vec![
            Frame::BulkString(index_name.clone()),
            Frame::BulkString(query),
            word(b"LIMIT"),
            word(b"0"),
            Frame::BulkString(Bytes::from(i64::MAX.to_string())),
        ],
        rows: Rows {
            index: index_name,
            db_index,
            dialect,
            keys: VecDeque::new(),
            columns,
            everything,
            ready: VecDeque::new(),
            pipeline,
            whole,
            skip,
            left,
        },
        cursor,
        resp3,
    })))
}

/// Answer the command from the keys the engine found.
pub(super) async fn finish(
    plan: RowsPlan,
    keys: Vec<Bytes>,
    conn: &ConnectionState,
    ctx: &ConnectionContext,
) -> Result<Frame, Frame> {
    let RowsPlan {
        mut rows,
        cursor,
        resp3,
        ..
    } = plan;
    rows.keys = keys.into();
    let page = rows
        .next(cursor.map_or(usize::MAX, |c| c.count), conn, ctx)
        .await?;
    let reply = page_reply(&page, resp3);
    let Some(args) = cursor else {
        return Ok(reply);
    };
    let id = if rows.is_done() {
        0
    } else {
        open(Cursor { rows, args })?
    };
    Ok(with_cursor(reply, id))
}

fn with_cursor(page: Frame, id: i64) -> Frame {
    Frame::Array(vec![page, Frame::Integer(id)].into())
}

/// A page of rows; a column a document does not have is left out of its row.
fn page_reply(rows: &[AggregateRow], resp3: bool) -> Frame {
    let reply = build_aggregate_response(rows);
    if resp3 { as_map(reply) } else { reply }
}

/// Groups with a cursor: one page, and the cursor that says it was the last.
pub(super) fn finish_groups(reply: Frame, cursor: bool, resp3: bool) -> Frame {
    if matches!(reply, Frame::Error(_)) {
        return reply;
    }
    let reply = if resp3 { as_map(reply) } else { reply };
    if cursor { with_cursor(reply, 0) } else { reply }
}

/// `[n, [name, value, …], …]` as RediSearch answers it on RESP3.
fn as_map(reply: Frame) -> Frame {
    let word = |w: &'static [u8]| Frame::BulkString(Bytes::from_static(w));
    let none = || Frame::Array(Vec::new().into());
    let Frame::Array(items) = reply else {
        return reply;
    };
    let mut items = items.iter().cloned();
    let total = items.next().unwrap_or(Frame::Integer(0));
    let results: Vec<Frame> = items
        .map(|row| {
            let mut fields = Vec::new();
            if let Frame::Array(row) = row {
                let mut row = row.iter().cloned();
                while let (Some(name), Some(value)) = (row.next(), row.next()) {
                    fields.push((name, value));
                }
            }
            Frame::Map(vec![
                (word(b"extra_attributes"), Frame::Map(fields)),
                (word(b"values"), none()),
            ])
        })
        .collect();
    Frame::Map(vec![
        (word(b"attributes"), none()),
        (word(b"format"), word(b"STRING")),
        (word(b"results"), Frame::Array(results.into())),
        (word(b"total_results"), total),
        (word(b"warning"), none()),
    ])
}

impl Rows {
    /// The forms to read a JSON value in: plain to compute with, and from
    /// `DIALECT 3` on also as it is shown.
    fn dialects(&self) -> &[u32] {
        const BOTH: [u32; 2] = [1, 3];
        &BOTH[..1 + usize::from(self.dialect >= 3)]
    }

    fn is_done(&self) -> bool {
        self.ready.is_empty() && (self.keys.is_empty() || self.left == 0)
    }

    /// The next `count` rows, or all that are left.
    async fn next(
        &mut self,
        count: usize,
        conn: &ConnectionState,
        ctx: &ConnectionContext,
    ) -> Result<Vec<AggregateRow>, Frame> {
        let schema = json_schema(&self.index, self.db_index);
        let schema = schema.as_deref();
        let mut out = Vec::new();
        if self.whole && !self.keys.is_empty() {
            let mut rows = Vec::with_capacity(self.keys.len());
            while !self.keys.is_empty() {
                rows.append(&mut self.read(CHUNK, schema, conn, ctx).await?);
            }
            self.ready = execute_pipeline(rows, &self.pipeline)
                .map_err(Frame::Error)?
                .into();
        }
        while out.len() < count && !self.is_done() {
            if let Some(row) = self.ready.pop_front() {
                out.push(row);
                continue;
            }
            // Unfiltered, a page needs no document beyond its own end.
            let needed = (count - out.len()).min(self.left);
            let take = needed.saturating_add(self.skip).clamp(1, CHUNK);
            let rows = self.read(take, schema, conn, ctx).await?;
            let rows = execute_pipeline(rows, &self.pipeline).map_err(Frame::Error)?;
            for row in rows {
                if self.skip > 0 {
                    self.skip -= 1;
                } else if self.left > 0 {
                    self.left -= 1;
                    self.ready.push_back(row);
                }
            }
        }
        for row in &mut out {
            if self.dialect >= 3 {
                show(row);
            }
            row.retain(|(_, value)| !matches!(value, AggregateValue::Null));
        }
        Ok(out)
    }

    /// Take the next `n` keys and read their rows.
    async fn read(
        &mut self,
        n: usize,
        schema: Option<&JsonSchema>,
        conn: &ConnectionState,
        ctx: &ConnectionContext,
    ) -> Result<Vec<AggregateRow>, Frame> {
        let keys: Vec<Bytes> = self.keys.drain(..n.min(self.keys.len())).collect();
        let stored: Vec<Bytes> = keys
            .iter()
            .map(|k| workspace_key(conn.workspace_id.as_ref(), k))
            .collect();
        let reach = reach(self.db_index, ctx);
        let is_key = |f: &LoadField| f.source.as_ref() == KEY_COLUMN;
        let read: Vec<&LoadField> = self.columns.iter().filter(|f| !is_key(f)).collect();

        // `None`: the document is gone.
        let mut values: Vec<Option<Vec<Frame>>> = match schema {
            _ if read.is_empty() => vec![Some(Vec::new()); keys.len()],
            Some(schema) => {
                let paths: Vec<_> = read.iter().map(|f| schema.resolve(&f.source)).collect();
                read_paths(&reach, &stored, &paths, self.dialects()).await?
            }
            None => {
                let names: Vec<Frame> = read
                    .iter()
                    .map(|f| Frame::BulkString(f.source.clone()))
                    .collect();
                read_each(&reach, b"HMGET", &stored, &names)
                    .await?
                    .into_iter()
                    .map(|row| match row {
                        Frame::Array(values) => Some(values.to_vec()),
                        _ => None,
                    })
                    .collect()
            }
        };
        let mut all: Vec<Vec<(Bytes, Frame)>> = vec![Vec::new(); keys.len()];
        if self.everything {
            let cmd: &'static [u8] = match schema {
                Some(_) => b"JSON.GET",
                None => b"HGETALL",
            };
            let documents = read_each(&reach, cmd, &stored, &[]).await?;
            for (row, document) in all.iter_mut().zip(documents) {
                *row = match document {
                    Frame::BulkString(text) => {
                        vec![(Bytes::from_static(b"$"), Frame::BulkString(text))]
                    }
                    Frame::Map(pairs) => pairs
                        .into_iter()
                        .filter_map(|(k, v)| Some((extract_bulk(&k)?, v)))
                        .collect(),
                    Frame::Array(pairs) => pairs
                        .chunks_exact(2)
                        .filter_map(|p| Some((extract_bulk(&p[0])?, p[1].clone())))
                        .collect(),
                    _ => Vec::new(),
                };
            }
        }
        // `HMGET` answers a missing hash with nulls, like one without the
        // fields, and a row of keys read nothing at all: ask about those.
        let blank: Vec<usize> = values
            .iter()
            .zip(&all)
            .enumerate()
            .filter(|(_, (v, all))| {
                all.is_empty() && v.iter().flatten().all(|v| matches!(v, Frame::Null))
            })
            .map(|(i, _)| i)
            .collect();
        if !blank.is_empty() {
            let suspects: Vec<Bytes> = blank.iter().map(|&i| stored[i].clone()).collect();
            let exists = read_each(&reach, b"EXISTS", &suspects, &[]).await?;
            for (i, exists) in blank.into_iter().zip(exists) {
                if matches!(exists, Frame::Integer(0)) {
                    values[i] = None;
                }
            }
        }

        let value = |f: Frame| match f {
            Frame::BulkString(b) => AggregateValue::Str(b),
            _ => AggregateValue::Null,
        };
        Ok(keys
            .into_iter()
            .zip(values)
            .zip(all)
            .filter_map(|((key, values), all)| {
                let mut values = values?.into_iter();
                let mut row: AggregateRow =
                    all.into_iter().map(|(name, v)| (name, value(v))).collect();
                for column in &self.columns {
                    let v = if is_key(column) {
                        AggregateValue::Str(key.clone())
                    } else {
                        values.next().map_or(AggregateValue::Null, value)
                    };
                    row.push((column.name.clone(), v));
                }
                for (column, v) in read.iter().zip(values) {
                    let name = [&[SHOWN], column.name.as_ref()].concat();
                    row.push((Bytes::from(name), value(v)));
                }
                Some(row)
            })
            .collect())
    }
}

/// Replace each column by how it is shown, where the two differ.
fn show(row: &mut AggregateRow) {
    let shown: Vec<(Bytes, AggregateValue)> = row
        .iter()
        .filter(|(name, _)| name.first() == Some(&SHOWN))
        .cloned()
        .collect();
    row.retain(|(name, _)| name.first() != Some(&SHOWN));
    for (name, value) in shown {
        if let Some((_, plain)) = row.iter_mut().find(|(n, _)| n == &name[1..]) {
            *plain = value;
        }
    }
}

struct Cursor {
    rows: Rows,
    args: CursorArgs,
}

/// Every open cursor and when it was last read. Touched by cursor commands
/// only, and never held across an `.await`.
static CURSORS: Mutex<Option<HashMap<i64, (Instant, Cursor)>>> = Mutex::new(None);

fn is_live((read_at, cursor): &(Instant, Cursor)) -> bool {
    read_at.elapsed() < cursor.args.max_idle
}

/// Free the cursors nobody read in time. Called once a second by one shard.
pub(crate) fn expire_cursors() {
    let mut guard = CURSORS.lock();
    if let Some(cursors) = guard.as_mut().filter(|c| !c.is_empty()) {
        cursors.retain(|_, entry| is_live(entry));
    }
}

/// Keep `cursor` and name it.
fn open(cursor: Cursor) -> Result<i64, Frame> {
    let mut guard = CURSORS.lock();
    let cursors = guard.get_or_insert_default();
    if cursors.len() >= MAX_CURSORS {
        cursors.retain(|_, entry| is_live(entry));
        if cursors.len() >= MAX_CURSORS {
            return Err(err(b"ERR too many open cursors"));
        }
    }
    loop {
        // Random, and small enough for a client that reads it as a double.
        let id = i64::from(rand::random::<u32>()) + 1;
        if let std::collections::hash_map::Entry::Vacant(slot) = cursors.entry(id) {
            slot.insert((Instant::now(), cursor));
            return Ok(id);
        }
    }
}

/// Take cursor `id` if it belongs to this index and is not too old.
fn take(id: i64, index: &[u8], db_index: usize) -> Option<Cursor> {
    let mut guard = CURSORS.lock();
    let cursors = guard.as_mut()?;
    let (_, cursor) = cursors.get(&id)?;
    if cursor.rows.index != index || cursor.rows.db_index != db_index {
        return None;
    }
    let entry = cursors.remove(&id)?;
    is_live(&entry).then_some(entry.1)
}

/// `FT.CURSOR READ index id [COUNT n]` and `FT.CURSOR DEL index id`.
pub(super) async fn cursor_command(
    args: &[Frame],
    conn: &ConnectionState,
    ctx: &ConnectionContext,
) -> Frame {
    read_or_delete(args, conn, ctx).await.unwrap_or_else(|e| e)
}

async fn read_or_delete(
    args: &[Frame],
    conn: &ConnectionState,
    ctx: &ConnectionContext,
) -> Result<Frame, Frame> {
    let [verb, index, id, rest @ ..] = args else {
        return Err(err(
            b"ERR wrong number of arguments for 'FT.CURSOR' command",
        ));
    };
    let index = extract_bulk(index).ok_or_else(|| err(b"ERR invalid index name"))?;
    let id = match id {
        Frame::Integer(n) => Some(*n),
        other => extract_bulk(other).and_then(|b| std::str::from_utf8(&b).ok()?.parse().ok()),
    };
    let id: i64 = id.ok_or_else(|| err(b"ERR Bad cursor ID"))?;

    if matches_keyword(verb, b"DEL") {
        return match take(id, &index, conn.selected_db) {
            Some(_) => Ok(Frame::SimpleString(Bytes::from_static(b"OK"))),
            None => Err(err(b"Cursor does not exist")),
        };
    }
    if !matches_keyword(verb, b"READ") {
        return Err(err(b"ERR Unknown subcommand"));
    }
    let count = match rest {
        [] => None,
        [word, n] if matches_keyword(word, b"COUNT") => Some(
            parse_usize(n)
                .filter(|n| *n > 0)
                .ok_or_else(|| err(b"ERR Bad value for COUNT"))?,
        ),
        _ => return Err(err(b"ERR syntax error")),
    };
    let missing = || {
        let mut msg = b"Cursor not found, id: ".to_vec();
        msg.extend_from_slice(itoa::Buffer::new().format(id).as_bytes());
        Frame::Error(Bytes::from(msg))
    };
    let mut cursor = take(id, &index, conn.selected_db).ok_or_else(missing)?;
    let still_there = crate::shard::slice::with_shard(|s| {
        u8::try_from(conn.selected_db)
            .is_ok_and(|db| s.text_store.get_index_for_db(&index, db).is_some())
    });
    if !still_there {
        return Err(missing());
    }
    let page = cursor
        .rows
        .next(count.unwrap_or(cursor.args.count), conn, ctx)
        .await?;
    let id = if cursor.rows.is_done() {
        0
    } else {
        // Under its own name: a client keeps the first one it was given.
        reopen(id, cursor);
        id
    };
    let page = page_reply(&page, conn.protocol_version >= 3);
    Ok(with_cursor(page, id))
}

/// Put a cursor back after a read.
fn reopen(id: i64, cursor: Cursor) {
    let mut guard = CURSORS.lock();
    guard
        .get_or_insert_default()
        .insert(id, (Instant::now(), cursor));
}
