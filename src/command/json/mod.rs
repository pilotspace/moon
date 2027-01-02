//! The `JSON.*` commands, with RedisJSON's replies.
//!
//! Every reply below, errors included, was recorded from Redis 8.12 with its
//! JSON module. Two reply styles run through all of them: a path starting
//! with `$` may select many values and answers a list, with nil where a value
//! has the wrong type, while the older `.a.b` form answers one value and turns
//! a missing path or wrong type into an error.
//!
//! A command parses the stored text, works on the tree and stores the new
//! text, so nothing is written until the whole command has succeeded.

use bytes::Bytes;
use serde_json::Value;

use crate::command::helpers::{err_wrong_args, extract_bytes};
use crate::json::path::Path;
use crate::protocol::Frame;
use crate::storage::Database;
use crate::storage::compact_value::RedisValueRef;
use crate::storage::entry::Entry;

mod json_read;
mod json_write;
#[cfg(test)]
mod tests;

pub use json_write::check_mset;

const WRONG_KEY_TYPE: &[u8] = b"Existing key has wrong Redis type";
const NO_KEY: &[u8] = b"ERR could not perform this operation on a key that doesn't exist";
const NO_PATH: &[u8] = b"ERR Path does not exist";
const SYNTAX: &[u8] = b"ERR syntax error";

/// Errors are replies here, as everywhere in dispatch.
type Reply<T = Frame> = Result<T, Frame>;

fn err<T>(message: &'static [u8]) -> Reply<T> {
    Err(Frame::Error(Bytes::from_static(message)))
}

fn err_of<T>(message: &impl std::fmt::Display) -> Reply<T> {
    Err(Frame::Error(Bytes::from(message.to_string())))
}

/// `name` and the argument counts it takes, the command name not counted.
struct Spec {
    name: &'static str,
    args: std::ops::RangeInclusive<usize>,
}

const ANY: usize = usize::MAX;

impl Spec {
    const fn new(name: &'static str, min: usize, max: usize) -> Self {
        Self {
            name,
            args: min..=max,
        }
    }

    fn check(&self, args: &[Frame]) -> Reply<()> {
        if self.args.contains(&args.len()) {
            Ok(())
        } else {
            Err(err_wrong_args(self.name))
        }
    }
}

type ReadFn = fn(&Database, &[Frame], u64) -> Reply;
type WriteFn = fn(&mut Database, &[Frame]) -> Reply;

static READS: [(Spec, ReadFn); 10] = [
    (Spec::new("JSON.GET", 1, ANY), json_read::get),
    (Spec::new("JSON.MGET", 2, ANY), json_read::mget),
    (Spec::new("JSON.TYPE", 1, 2), json_read::type_of),
    (Spec::new("JSON.OBJKEYS", 1, 2), json_read::objkeys),
    (Spec::new("JSON.OBJLEN", 1, 2), json_read::objlen),
    (Spec::new("JSON.ARRLEN", 1, 2), json_read::arrlen),
    (Spec::new("JSON.ARRINDEX", 3, 5), json_read::arrindex),
    (Spec::new("JSON.STRLEN", 1, 2), json_read::strlen),
    (Spec::new("JSON.RESP", 1, 2), json_read::resp),
    (Spec::new("JSON.DEBUG", 1, 3), json_read::debug),
];

static WRITES: [(Spec, WriteFn); 14] = [
    (Spec::new("JSON.SET", 3, 5), json_write::set),
    (Spec::new("JSON.MERGE", 3, 3), json_write::merge),
    (Spec::new("JSON.DEL", 1, 2), json_write::del),
    (Spec::new("JSON.FORGET", 1, 2), json_write::del),
    (Spec::new("JSON.MSET", 3, ANY), json_write::mset),
    (Spec::new("JSON.NUMINCRBY", 3, 3), json_write::numincrby),
    (Spec::new("JSON.NUMMULTBY", 3, 3), json_write::nummultby),
    (Spec::new("JSON.STRAPPEND", 2, 3), json_write::strappend),
    (Spec::new("JSON.ARRAPPEND", 3, ANY), json_write::arrappend),
    (Spec::new("JSON.ARRINSERT", 4, ANY), json_write::arrinsert),
    (Spec::new("JSON.ARRPOP", 1, 3), json_write::arrpop),
    (Spec::new("JSON.ARRTRIM", 4, 4), json_write::arrtrim),
    (Spec::new("JSON.CLEAR", 1, 2), json_write::clear),
    (Spec::new("JSON.TOGGLE", 2, 2), json_write::toggle),
];

/// Run a `JSON.*` command that only reads; `None` if `cmd` is not one.
pub fn dispatch_read(db: &Database, cmd: &[u8], args: &[Frame], now_ms: u64) -> Option<Frame> {
    let (spec, run) = READS
        .iter()
        .find(|(spec, _)| cmd.eq_ignore_ascii_case(spec.name.as_bytes()))?;
    Some(
        spec.check(args)
            .and_then(|()| run(db, args, now_ms))
            .unwrap_or_else(|error| error),
    )
}

/// Run any `JSON.*` command; `None` if `cmd` is not one.
pub fn dispatch(db: &mut Database, cmd: &[u8], args: &[Frame]) -> Option<Frame> {
    let now_ms = db.now_ms();
    if let Some(reply) = dispatch_read(db, cmd, args, now_ms) {
        return Some(reply);
    }
    let (spec, run) = WRITES
        .iter()
        .find(|(spec, _)| cmd.eq_ignore_ascii_case(spec.name.as_bytes()))?;
    Some(
        spec.check(args)
            .and_then(|()| run(db, args))
            .unwrap_or_else(|error| error),
    )
}

fn arg(args: &[Frame], i: usize) -> Reply<&Bytes> {
    args.get(i)
        .and_then(extract_bytes)
        .map_or_else(|| err(SYNTAX), Ok)
}

fn path_arg(args: &[Frame], i: usize) -> Reply<Path> {
    parse_path(arg(args, i)?)
}

fn parse_path(text: &[u8]) -> Reply<Path> {
    let text = std::str::from_utf8(text).or_else(|_| err(b"ERR JSON path is not valid UTF-8"))?;
    Path::parse(text).or_else(|e| err_of(&e))
}

/// The path at `i`, or the whole document in the older form.
fn path_or_root(args: &[Frame], i: usize) -> Reply<Path> {
    if i < args.len() {
        path_arg(args, i)
    } else {
        parse_path(b".")
    }
}

fn integer_arg(args: &[Frame], i: usize, default: i64) -> Reply<i64> {
    if i >= args.len() {
        return Ok(default);
    }
    std::str::from_utf8(arg(args, i)?)
        .ok()
        .and_then(|s| s.parse().ok())
        .map_or_else(|| err(b"ERR Couldn't parse as integer"), Ok)
}

fn parse_value(text: &[u8]) -> Reply<Value> {
    crate::json::parse(text).or_else(|e| err_of(&e))
}

/// The document's text at `key`, hot or spilled to disk.
pub(crate) fn document_text(db: &Database, key: &[u8], now_ms: u64) -> Reply<Option<Bytes>> {
    let text = match db.get_if_alive_any_plane(key, now_ms) {
        Some(entry) => match entry.as_redis_value() {
            RedisValueRef::Json(text) => Some(text.clone()),
            _ => return err(WRONG_KEY_TYPE),
        },
        None => None,
    };
    if text.is_some() {
        crate::admin::metrics_setup::record_keyspace_hit();
    } else {
        crate::admin::metrics_setup::record_keyspace_miss();
    }
    Ok(text)
}

fn read_document(db: &Database, key: &[u8], now_ms: u64) -> Reply<Option<Value>> {
    document_text(db, key, now_ms)?
        .map(|text| parse_value(&text))
        .transpose()
}

/// Whether `key` holds a document, for a command about to write it.
fn holds_document(db: &mut Database, key: &[u8]) -> Reply<bool> {
    let found = match db.get(key) {
        Some(entry) if entry.value.is_json() => true,
        Some(_) => return err(WRONG_KEY_TYPE),
        None => false,
    };
    // A document that exists on disk but cannot be read must not be replaced
    // by one built from nothing.
    if db.take_cold_fault().is_some() {
        return Err(Database::cold_fault_error());
    }
    Ok(found)
}

/// The document at `key`, for a command about to change it.
fn load(db: &mut Database, key: &[u8]) -> Reply<Option<Value>> {
    if !holds_document(db, key)? {
        return Ok(None);
    }
    match db.peek(key).map(Entry::as_redis_value) {
        Some(RedisValueRef::Json(text)) => parse_value(text).map(Some),
        _ => Ok(None),
    }
}

/// The text to store for `document`.
fn stored_text(document: &Value) -> Reply<Bytes> {
    crate::json::to_stored_text(document).map_or_else(|| err(b"ERR recursion limit exceeded"), Ok)
}

/// Store `document` at `key`, which keeps its expiry. `event` is the keyspace
/// event to publish. A document too deep to be read back is refused.
fn store(db: &mut Database, key: &[u8], document: &Value, event: &'static str) -> Reply<()> {
    store_text(db, key, stored_text(document)?, event);
    Ok(())
}

fn store_text(db: &mut Database, key: &[u8], text: Bytes, event: &'static str) {
    let mut entry = Entry::new_json(text);
    if let Some(expiry) = db.peek(key).map(Entry::expires_at_ms)
        && expiry > 0
    {
        entry.set_expires_at_ms(expiry);
    }
    db.set_looked_up(key, entry);
    db.journal_json_written(key);
    crate::notify::notify_keyspace_event(
        crate::notify::NotifyFlags::MODULE,
        event,
        key,
        db.db_index,
    );
}
