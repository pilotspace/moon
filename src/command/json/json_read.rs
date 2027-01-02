//! `JSON.*` commands that only read.

use bytes::Bytes;
use serde_json::{Map, Value};

use super::{
    NO_KEY, NO_PATH, Reply, SYNTAX, arg, err, integer_arg, parse_path, parse_value, path_arg,
    path_or_root, read_document,
};
use crate::command::helpers::err_wrong_args;
use crate::json::path::Path;
use crate::json::{Layout, to_text};
use crate::protocol::Frame;
use crate::storage::Database;

pub(super) fn get(db: &Database, args: &[Frame], now_ms: u64) -> Reply {
    let mut layout = Layout::default();
    let mut paths = Vec::new();
    let mut i = 1;
    while i < args.len() {
        let word = arg(args, i)?;
        let option = [&b"INDENT"[..], b"NEWLINE", b"SPACE", b"FORMAT"]
            .iter()
            .position(|o| word.eq_ignore_ascii_case(o));
        i += 1;
        if word.eq_ignore_ascii_case(b"NOESCAPE") {
            continue;
        }
        let Some(option) = option else {
            paths.push(word);
            continue;
        };
        if i >= args.len() {
            return Err(err_wrong_args("JSON.GET"));
        }
        let value = arg(args, i)?;
        i += 1;
        match option {
            0 => layout.indent = value,
            1 => layout.newline = value,
            2 => layout.space = value,
            _ if value.eq_ignore_ascii_case(b"STRING") => {}
            _ => return err(b"ERR only FORMAT STRING is supported"),
        }
    }
    let parsed = paths
        .iter()
        .map(|p| parse_path(p))
        .collect::<Reply<Vec<Path>>>()?;
    let key = arg(args, 0)?;

    // The whole document, as stored.
    if layout.is_compact() && matches!(parsed.as_slice(), [] | [_]) {
        let root = parsed.first();
        if root.is_none_or(Path::is_root) {
            let text = super::document_text(db, key, now_ms)?;
            return Ok(match (text, root.is_none_or(Path::is_legacy)) {
                (None, _) => Frame::Null,
                (Some(text), true) => Frame::BulkString(text),
                (Some(text), false) => Frame::BulkString([&b"["[..], &text, b"]"].concat().into()),
            });
        }
    }

    let Some(doc) = read_document(db, key, now_ms)? else {
        return Ok(Frame::Null);
    };
    let as_list = |path: &Path| -> Value {
        path.select(&doc)
            .into_iter()
            .map(|n| n.value.clone())
            .collect()
    };
    let text = match parsed.as_slice() {
        [] => layout.print(&doc),
        [path] if path.is_legacy() => match path.first(&doc) {
            Some(value) => layout.print(value),
            None => return err(NO_PATH),
        },
        [path] => layout.print(&as_list(path)),
        many => {
            let all_legacy = many.iter().all(Path::is_legacy);
            let mut by_path = Map::new();
            for (name, path) in paths.iter().zip(many) {
                let value = if all_legacy {
                    match path.first(&doc) {
                        Some(value) => value.clone(),
                        None => return err(NO_PATH),
                    }
                } else {
                    as_list(path)
                };
                by_path.insert(String::from_utf8_lossy(name).into_owned(), value);
            }
            layout.print(&by_path)
        }
    };
    Ok(Frame::BulkString(text))
}

/// `value(s)` at `path`, as `JSON.MGET` and a search reply print them.
pub(super) fn print_selected(doc: &Value, path: &Path) -> Option<Bytes> {
    if path.is_legacy() {
        return path.first(doc).map(to_text);
    }
    let list: Vec<&Value> = path.select(doc).into_iter().map(|n| n.value).collect();
    Some(to_text(&list))
}

pub(super) fn mget(db: &Database, args: &[Frame], now_ms: u64) -> Reply {
    let Some((path, keys)) = args.split_last() else {
        return err(SYNTAX);
    };
    let path = path_arg(std::slice::from_ref(path), 0)?;
    let mut replies = Vec::with_capacity(keys.len());
    for i in 0..keys.len() {
        // A key of another type reads as absent, as in MGET.
        let doc = read_document(db, arg(keys, i)?, now_ms).unwrap_or_default();
        replies.push(
            doc.and_then(|doc| print_selected(&doc, &path))
                .map_or(Frame::Null, Frame::BulkString),
        );
    }
    Ok(Frame::Array(replies.into()))
}

/// What a command answers when its older-form path is not as it wants.
struct Refusals {
    /// The key does not exist and the path starts with `$`.
    no_key: &'static [u8],
    /// The path selects nothing; `None` answers nil.
    no_path: Option<&'static [u8]>,
    wrong_type: &'static [u8],
}

/// Answer `f` of what the path at argument 1 selects.
fn each(
    db: &Database,
    args: &[Frame],
    now_ms: u64,
    refusals: &Refusals,
    f: impl Fn(&Value) -> Option<Frame>,
) -> Reply {
    let path = path_or_root(args, 1)?;
    let Some(doc) = read_document(db, arg(args, 0)?, now_ms)? else {
        return if path.is_legacy() {
            Ok(Frame::Null)
        } else {
            err(refusals.no_key)
        };
    };
    if path.is_legacy() {
        return match path.first(&doc) {
            Some(value) => f(value).map_or_else(|| err(refusals.wrong_type), Ok),
            None => refusals.no_path.map_or(Ok(Frame::Null), err),
        };
    }
    let replies: Vec<Frame> = path
        .select(&doc)
        .iter()
        .map(|n| f(n.value).unwrap_or(Frame::Null))
        .collect();
    Ok(Frame::Array(replies.into()))
}

fn length(n: usize) -> Frame {
    Frame::Integer(i64::try_from(n).unwrap_or(i64::MAX))
}

pub(super) fn type_of(db: &Database, args: &[Frame], now_ms: u64) -> Reply {
    let path = path_or_root(args, 1)?;
    let Some(doc) = read_document(db, arg(args, 0)?, now_ms)? else {
        return Ok(Frame::Null);
    };
    let name =
        |v: &Value| Frame::BulkString(Bytes::from_static(crate::json::type_of(v).as_bytes()));
    if path.is_legacy() {
        return Ok(path.first(&doc).map_or(Frame::Null, name));
    }
    let names: Vec<Frame> = path.select(&doc).iter().map(|n| name(n.value)).collect();
    Ok(Frame::Array(names.into()))
}

pub(super) fn strlen(db: &Database, args: &[Frame], now_ms: u64) -> Reply {
    let refusals = Refusals {
        no_key: NO_KEY,
        no_path: Some(NO_PATH),
        wrong_type: b"WRONGTYPE wrong type of path value - expected string",
    };
    each(db, args, now_ms, &refusals, |v| {
        v.as_str().map(|s| length(s.len()))
    })
}

pub(super) fn arrlen(db: &Database, args: &[Frame], now_ms: u64) -> Reply {
    let refusals = Refusals {
        no_key: NO_KEY,
        no_path: Some(NO_PATH),
        wrong_type: b"ERR Path does not exist or not an array",
    };
    each(db, args, now_ms, &refusals, |v| {
        v.as_array().map(|a| length(a.len()))
    })
}

pub(super) fn objlen(db: &Database, args: &[Frame], now_ms: u64) -> Reply {
    let refusals = Refusals {
        no_key: b"ERR Path does not exist or not an object",
        no_path: None,
        wrong_type: b"WRONGTYPE wrong type of path value - expected object",
    };
    each(db, args, now_ms, &refusals, |v| {
        v.as_object().map(|o| length(o.len()))
    })
}

pub(super) fn objkeys(db: &Database, args: &[Frame], now_ms: u64) -> Reply {
    let refusals = Refusals {
        no_key: NO_KEY,
        no_path: None,
        wrong_type: b"ERR Path does not exist or not an object",
    };
    each(db, args, now_ms, &refusals, |v| {
        let keys: Vec<Frame> = v
            .as_object()?
            .keys()
            .map(|k| Frame::BulkString(Bytes::copy_from_slice(k.as_bytes())))
            .collect();
        Some(Frame::Array(keys.into()))
    })
}

pub(super) fn arrindex(db: &Database, args: &[Frame], now_ms: u64) -> Reply {
    let wanted = parse_value(arg(args, 2)?)?;
    let start = integer_arg(args, 3, 0)?;
    let end = integer_arg(args, 4, 0)?;
    let path = path_arg(args, 1)?;
    let Some(doc) = read_document(db, arg(args, 0)?, now_ms)? else {
        return err(NO_PATH);
    };
    let find = |v: &Value| {
        let items = v.as_array()?;
        let len = i64::try_from(items.len()).ok()?;
        let place = |i: i64| if i < 0 { (i + len).max(0) } else { i.min(len) };
        // An end of 0 means up to the last one.
        let end = if end == 0 { len } else { place(end) };
        let found = (place(start)..end)
            .find(|&i| usize::try_from(i).ok().and_then(|i| items.get(i)) == Some(&wanted));
        Some(Frame::Integer(found.unwrap_or(-1)))
    };
    if path.is_legacy() {
        return match path.first(&doc) {
            Some(v) => find(v).map_or_else(
                || err(b"WRONGTYPE wrong type of path value - expected array"),
                Ok,
            ),
            None => err(NO_PATH),
        };
    }
    let found: Vec<Frame> = path
        .select(&doc)
        .iter()
        .map(|n| find(n.value).unwrap_or(Frame::Null))
        .collect();
    Ok(Frame::Array(found.into()))
}

fn as_resp(value: &Value) -> Frame {
    let bulk = |s: &str| Frame::BulkString(Bytes::copy_from_slice(s.as_bytes()));
    match value {
        Value::Null => Frame::Null,
        Value::Bool(b) => {
            Frame::SimpleString(Bytes::from_static(if *b { b"true" } else { b"false" }))
        }
        Value::Number(n) => n
            .as_i64()
            .map_or_else(|| Frame::BulkString(to_text(n)), Frame::Integer),
        Value::String(s) => bulk(s),
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len() + 1);
            out.push(Frame::SimpleString(Bytes::from_static(b"[")));
            out.extend(items.iter().map(as_resp));
            Frame::Array(out.into())
        }
        Value::Object(map) => {
            let mut out = Vec::with_capacity(map.len() * 2 + 1);
            out.push(Frame::SimpleString(Bytes::from_static(b"{")));
            for (k, v) in map {
                out.push(bulk(k));
                out.push(as_resp(v));
            }
            Frame::Array(out.into())
        }
    }
}

pub(super) fn resp(db: &Database, args: &[Frame], now_ms: u64) -> Reply {
    let refusals = Refusals {
        no_key: NO_KEY,
        no_path: Some(NO_PATH),
        wrong_type: NO_PATH,
    };
    each(db, args, now_ms, &refusals, |v| Some(as_resp(v)))
}

pub(super) fn debug(db: &Database, args: &[Frame], now_ms: u64) -> Reply {
    let sub = arg(args, 0)?;
    if sub.eq_ignore_ascii_case(b"HELP") {
        let lines = [
            &b"MEMORY <key> [path] - reports memory usage"[..],
            b"HELP                - this message",
        ];
        let lines: Vec<Frame> = lines
            .iter()
            .map(|l| Frame::BulkString(Bytes::from_static(l)))
            .collect();
        return Ok(Frame::Array(lines.into()));
    }
    if !sub.eq_ignore_ascii_case(b"MEMORY") {
        return err(b"ERR unknown subcommand - try `JSON.DEBUG HELP`");
    }
    if args.len() < 2 {
        return Err(err_wrong_args("JSON.DEBUG"));
    }
    let args = &args[1..];
    if read_document(db, arg(args, 0)?, now_ms)?.is_none() {
        return Ok(if path_or_root(args, 1)?.is_legacy() {
            Frame::Integer(0)
        } else {
            Frame::Array(Vec::new().into())
        });
    }
    let refusals = Refusals {
        no_key: NO_KEY,
        no_path: Some(NO_PATH),
        wrong_type: NO_PATH,
    };
    // Documents are stored as text, so its length is what a value takes.
    each(db, args, now_ms, &refusals, |v| {
        Some(length(to_text(v).len()))
    })
}
