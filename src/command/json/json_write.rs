//! `JSON.*` commands that change a document.

use bytes::Bytes;
use indexmap::IndexMap;
use indexmap::map::Entry;
use serde_json::{Number, Value};

use super::{
    NO_KEY, Reply, SYNTAX, arg, err, holds_document, integer_arg, load, parse_value, path_arg,
    path_or_root, store, store_text, stored_text,
};
use crate::command::helpers::err_wrong_args;
use crate::json::path::{self, Path, Step};
use crate::json::to_text;
use crate::protocol::Frame;
use crate::storage::Database;

const NOT_ROOT: &[u8] = b"ERR new objects must be created at the root";
const NOT_ARRAY: &[u8] = b"ERR Path does not exist or not an array";

fn ok() -> Frame {
    Frame::SimpleString(Bytes::from_static(b"OK"))
}

/// Put `value` where `path` leads to nothing yet: a new member of an object.
/// `false` when that object does not exist.
fn add(doc: &mut Value, path: &Path, value: Value) -> Reply<bool> {
    if !path.is_static() {
        return err(b"ERR wrong static path");
    }
    if path.ends_in_index() {
        return err(b"ERR array index out of range");
    }
    let Some((parent, key)) = path.split_new_key() else {
        return Ok(false);
    };
    let Some(steps) = parent.select(doc).pop().map(|n| n.steps) else {
        return Ok(false);
    };
    match path::resolve_mut(doc, &steps) {
        Some(Value::Object(map)) => {
            map.insert(key.to_owned(), value);
            Ok(true)
        }
        _ => Ok(false),
    }
}

/// Set every value `path` selects, or add the one it names.
fn put(doc: &mut Value, path: &Path, value: Value) -> Reply<bool> {
    if path.is_root() {
        *doc = value;
        return Ok(true);
    }
    let places = path.places(doc);
    if places.is_empty() {
        return add(doc, path, value);
    }
    for steps in &places {
        if let Some(slot) = path::resolve_mut(doc, steps) {
            *slot = value.clone();
        }
    }
    Ok(true)
}

pub(super) fn set(db: &mut Database, args: &[Frame]) -> Reply {
    let key = arg(args, 0)?;
    let path = path_arg(args, 1)?;
    let (mut nx, mut xx) = (false, false);
    for i in 3..args.len() {
        let option = arg(args, i)?;
        if option.eq_ignore_ascii_case(b"NX") {
            nx = true;
        } else if option.eq_ignore_ascii_case(b"XX") {
            xx = true;
        } else {
            return err(SYNTAX);
        }
    }
    if (nx && xx) || (args.len() == 5) {
        return err(SYNTAX);
    }
    let value = parse_value(arg(args, 2)?)?;

    // Replacing the whole document needs nothing from the old one.
    if path.is_root() {
        let exists = holds_document(db, key)?;
        if (nx && exists) || (xx && !exists) {
            return Ok(Frame::Null);
        }
        store(db, key, &value, "json.set")?;
        return Ok(ok());
    }
    let Some(mut doc) = load(db, key)? else {
        return err(NOT_ROOT);
    };
    if (nx || xx) && path.first(&doc).is_some() == nx {
        return Ok(Frame::Null);
    }
    if !put(&mut doc, &path, value)? {
        return Ok(Frame::Null);
    }
    store(db, key, &doc, "json.set")?;
    Ok(ok())
}

/// One `key path value` of `JSON.MSET`, parsed.
type Assignment<'a> = (&'a Bytes, Path, Value);

fn assignments(args: &[Frame]) -> Reply<Vec<Assignment<'_>>> {
    if args.is_empty() || !args.len().is_multiple_of(3) {
        return Err(err_wrong_args("JSON.MSET"));
    }
    args.chunks(3)
        .map(|a| Ok((arg(a, 0)?, path_arg(a, 1)?, parse_value(arg(a, 2)?)?)))
        .collect()
}

/// Whether `JSON.MSET` could carry these arguments out, as far as they alone
/// tell. Asked before a command is split over shards.
///
/// # Errors
/// The reply the command gives instead.
pub fn check_mset(args: &[Frame]) -> Result<(), Frame> {
    assignments(args).map(|_| ())
}

pub(super) fn mset(db: &mut Database, args: &[Frame]) -> Reply {
    let list = assignments(args)?;
    for (key, path, _) in &list {
        if !holds_document(db, key)? && !path.is_root() {
            return err(NOT_ROOT);
        }
    }
    // Nothing is stored until every assignment has worked: an error must not
    // leave some of them behind.
    let mut all = true;
    let mut changed: IndexMap<&Bytes, Value> = IndexMap::new();
    for (key, path, value) in list {
        let doc = match changed.entry(key) {
            Entry::Occupied(known) => known.into_mut(),
            Entry::Vacant(new) => new.insert(load(db, key)?.unwrap_or_default()),
        };
        all &= put(doc, &path, value)?;
    }
    let texts = changed
        .iter()
        .map(|(key, doc)| Ok((*key, stored_text(doc)?)))
        .collect::<Reply<Vec<_>>>()?;
    for (key, text) in texts {
        store_text(db, key, text, "json.mset");
    }
    Ok(if all { ok() } else { Frame::Null })
}

pub(super) fn merge(db: &mut Database, args: &[Frame]) -> Reply {
    let key = arg(args, 0)?;
    let path = path_arg(args, 1)?;
    let patch = parse_value(arg(args, 2)?)?;
    let Some(mut doc) = load(db, key)? else {
        if !path.is_root() {
            return err(NOT_ROOT);
        }
        store(db, key, &patch, "json.merge")?;
        return Ok(ok());
    };
    let places = path.places(&doc);
    if places.is_empty() {
        if !add(&mut doc, &path, patch)? {
            return Ok(Frame::Null);
        }
    } else {
        for steps in &places {
            if let Some(value) = path::resolve_mut(&mut doc, steps) {
                crate::json::merge(value, patch.clone());
            }
        }
    }
    store(db, key, &doc, "json.merge")?;
    Ok(ok())
}

pub(super) fn del(db: &mut Database, args: &[Frame]) -> Reply {
    let key = arg(args, 0)?;
    let path = path_or_root(args, 1)?;
    if path.is_root() {
        return Ok(if holds_document(db, key)? {
            crate::command::key::del(db, &args[..1])
        } else {
            Frame::Integer(0)
        });
    }
    let Some(mut doc) = load(db, key)? else {
        return Ok(Frame::Integer(0));
    };
    let places = path.places(&doc);
    if !places.is_empty() {
        path::remove_all(&mut doc, &places);
        // As in Redis, a document with nothing left is gone.
        if matches!(&doc, Value::Object(m) if m.is_empty())
            || matches!(&doc, Value::Array(a) if a.is_empty())
        {
            crate::command::key::del(db, &args[..1]);
        } else {
            store(db, key, &doc, "json.del")?;
        }
    }
    Ok(length(places.len()))
}

/// What changing each selected value answered, in document order.
struct Changed<T> {
    answers: Vec<Option<T>>,
    legacy: bool,
}

impl Changed<Frame> {
    /// The older form answers for the last value changed.
    fn reply(self, none: &'static [u8]) -> Reply {
        if self.legacy {
            return self
                .answers
                .into_iter()
                .flatten()
                .next_back()
                .map_or_else(|| err(none), Ok);
        }
        let list: Vec<Frame> = self
            .answers
            .into_iter()
            .map(|a| a.unwrap_or(Frame::Null))
            .collect();
        Ok(Frame::Array(list.into()))
    }
}

/// Change every value `path` selects with `f`, which answers `None` for a
/// value of the wrong type. An error from `f` leaves the document as it was.
fn change<T>(
    db: &mut Database,
    key: &Bytes,
    path: &Path,
    event: &'static str,
    mut f: impl FnMut(&mut Value) -> Reply<Option<T>>,
) -> Reply<Changed<T>> {
    let Some(mut doc) = load(db, key)? else {
        return err(NO_KEY);
    };
    let places: Vec<Vec<Step>> = path.select(&doc).into_iter().map(|n| n.steps).collect();
    let mut answers = Vec::with_capacity(places.len());
    // An inner value comes after the one around it: going backwards, no
    // change can move a value still to be changed.
    for steps in places.iter().rev() {
        answers.push(match path::resolve_mut(&mut doc, steps) {
            Some(value) => f(value)?,
            None => None,
        });
    }
    answers.reverse();
    if answers.iter().any(Option::is_some) {
        store(db, key, &doc, event)?;
    }
    Ok(Changed {
        answers,
        legacy: path.is_legacy(),
    })
}

fn arithmetic(
    db: &mut Database,
    args: &[Frame],
    event: &'static str,
    whole: fn(i64, i64) -> Option<i64>,
    real: fn(f64, f64) -> f64,
) -> Reply {
    let path = path_arg(args, 1)?;
    let by = match crate::json::parse(arg(args, 2)?) {
        Ok(Value::Number(n)) => n,
        Ok(_) => return err(b"ERR bad input number"),
        Err(e) => return super::err_of(&format_args!("ERR {e}")),
    };
    let changed = change(db, arg(args, 0)?, &path, event, |value| {
        let Value::Number(n) = value else {
            return Ok(None);
        };
        let result = if let (Some(a), Some(b)) = (n.as_i64(), by.as_i64()) {
            whole(a, b).map(Number::from)
        } else {
            let sum = n.as_f64().zip(by.as_f64()).map(|(a, b)| real(a, b));
            match sum.and_then(Number::from_f64) {
                None => return err(b"ERR result is not a number"),
                some => some,
            }
        };
        let Some(result) = result else {
            return err(b"ERR numeric overflow");
        };
        *n = result.clone();
        Ok(Some(result))
    })?;
    if !changed.legacy {
        return Ok(Frame::BulkString(to_text(&changed.answers)));
    }
    match changed.answers.iter().flatten().next_back() {
        Some(n) => Ok(Frame::BulkString(to_text(n))),
        None => err(b"ERR Path does not exist or does not contains a number"),
    }
}

pub(super) fn numincrby(db: &mut Database, args: &[Frame]) -> Reply {
    arithmetic(db, args, "json.numincrby", i64::checked_add, |a, b| a + b)
}

pub(super) fn nummultby(db: &mut Database, args: &[Frame]) -> Reply {
    arithmetic(db, args, "json.nummultby", i64::checked_mul, |a, b| a * b)
}

fn length(n: usize) -> Frame {
    Frame::Integer(i64::try_from(n).unwrap_or(i64::MAX))
}

pub(super) fn strappend(db: &mut Database, args: &[Frame]) -> Reply {
    let (path, text) = if args.len() == 2 {
        (path_or_root(args, 2)?, arg(args, 1)?)
    } else {
        (path_arg(args, 1)?, arg(args, 2)?)
    };
    let Value::String(tail) = parse_value(text)? else {
        return err(b"WRONGTYPE wrong type of path value - expected string");
    };
    change(db, arg(args, 0)?, &path, "json.strappend", |value| {
        let Value::String(s) = value else {
            return Ok(None);
        };
        s.push_str(&tail);
        Ok(Some(length(s.len())))
    })?
    .reply(b"ERR Path does not exist or not a string")
}

fn values(args: &[Frame], from: usize) -> Reply<Vec<Value>> {
    (from..args.len())
        .map(|i| parse_value(arg(args, i)?))
        .collect()
}

pub(super) fn arrappend(db: &mut Database, args: &[Frame]) -> Reply {
    let path = path_arg(args, 1)?;
    let new = values(args, 2)?;
    change(db, arg(args, 0)?, &path, "json.arrappend", |value| {
        let Value::Array(items) = value else {
            return Ok(None);
        };
        items.extend_from_slice(&new);
        Ok(Some(length(items.len())))
    })?
    .reply(NOT_ARRAY)
}

pub(super) fn arrinsert(db: &mut Database, args: &[Frame]) -> Reply {
    let path = path_arg(args, 1)?;
    let index = integer_arg(args, 2, 0)?;
    let new = values(args, 3)?;
    change(db, arg(args, 0)?, &path, "json.arrinsert", |value| {
        let Value::Array(items) = value else {
            return Ok(None);
        };
        let at = if index < 0 {
            index.saturating_add(items.len() as i64)
        } else {
            index
        };
        let Some(at) = usize::try_from(at).ok().filter(|&at| at <= items.len()) else {
            return err(b"ERR index out of bounds");
        };
        items.splice(at..at, new.iter().cloned());
        Ok(Some(length(items.len())))
    })?
    .reply(NOT_ARRAY)
}

pub(super) fn arrpop(db: &mut Database, args: &[Frame]) -> Reply {
    let path = path_or_root(args, 1)?;
    let index = integer_arg(args, 2, -1)?;
    change(db, arg(args, 0)?, &path, "json.arrpop", |value| {
        let Value::Array(items) = value else {
            return Ok(None);
        };
        if items.is_empty() {
            return Ok(Some(Frame::Null));
        }
        let last = items.len() as i64 - 1;
        let at = if index < 0 {
            index.saturating_add(last + 1).max(0)
        } else {
            index.min(last)
        };
        let popped = items.remove(at as usize);
        Ok(Some(Frame::BulkString(to_text(&popped))))
    })?
    .reply(NOT_ARRAY)
}

pub(super) fn arrtrim(db: &mut Database, args: &[Frame]) -> Reply {
    let path = path_arg(args, 1)?;
    let (start, stop) = (integer_arg(args, 2, 0)?, integer_arg(args, 3, 0)?);
    change(db, arg(args, 0)?, &path, "json.arrtrim", |value| {
        let Value::Array(items) = value else {
            return Ok(None);
        };
        let len = items.len() as i64;
        let place = |i: i64| if i < 0 { i.saturating_add(len) } else { i };
        let (from, to) = (place(start).max(0), place(stop).min(len - 1));
        if from > to {
            items.clear();
        } else {
            items.truncate(to as usize + 1);
            items.drain(..from as usize);
        }
        Ok(Some(length(items.len())))
    })?
    .reply(NOT_ARRAY)
}

pub(super) fn toggle(db: &mut Database, args: &[Frame]) -> Reply {
    let path = path_arg(args, 1)?;
    let legacy = path.is_legacy();
    change(db, arg(args, 0)?, &path, "json.toggle", |value| {
        let Value::Bool(b) = value else {
            return Ok(None);
        };
        *b = !*b;
        Ok(Some(match (legacy, *b) {
            (true, true) => Frame::BulkString(Bytes::from_static(b"true")),
            (true, false) => Frame::BulkString(Bytes::from_static(b"false")),
            (false, b) => Frame::Integer(i64::from(b)),
        }))
    })?
    .reply(b"ERR Path does not exist or not a bool")
}

/// Empties containers and zeroes numbers; strings and booleans stay.
pub(super) fn clear(db: &mut Database, args: &[Frame]) -> Reply {
    let key = arg(args, 0)?;
    let path = path_or_root(args, 1)?;
    let Some(mut doc) = load(db, key)? else {
        return err(NO_KEY);
    };
    let mut cleared = 0;
    for steps in path.places(&doc) {
        match path::resolve_mut(&mut doc, &steps) {
            Some(Value::Array(items)) if !items.is_empty() => items.clear(),
            Some(Value::Object(map)) if !map.is_empty() => map.clear(),
            Some(Value::Number(n)) if n.as_f64() != Some(0.0) => *n = 0.into(),
            _ => continue,
        }
        cleared += 1;
    }
    if cleared > 0 {
        store(db, key, &doc, "json.clear")?;
    }
    Ok(Frame::Integer(cleared))
}
