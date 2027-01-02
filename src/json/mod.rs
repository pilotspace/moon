//! JSON documents: paths ([`path`]), and reading and printing values the way
//! RedisJSON does.
//!
//! A document is stored as compact serialized text and parsed when a command
//! looks inside it. A whole-document read, by far the usual one, then costs
//! no parsing, and every layer that stores or moves a value carries bytes.

use std::cell::Cell;

use bytes::Bytes;
use serde::Serialize;
use serde_json::Value;

pub mod path;
pub mod schema;

/// What `TYPE` answers for a JSON key.
pub const TYPE_NAME: &str = "ReJSON-RL";

/// Parse text a client sent. Nesting beyond 128 levels is refused.
///
/// # Errors
/// The parser's message, which is also RedisJSON's reply.
pub fn parse(text: &[u8]) -> Result<Value, serde_json::Error> {
    serde_json::from_slice(text)
}

/// Deepest nesting [`parse`] reads.
const MAX_DEPTH: usize = 127;

/// The compact text of `value`, which is also how a document is stored.
#[must_use]
pub fn to_text(value: &impl Serialize) -> Bytes {
    Layout::default().print(value)
}

/// The text to store for a document, or `None` when it is nested so deeply
/// that nothing could read it back: no command, snapshot or replica.
#[must_use]
pub fn to_stored_text(document: &Value) -> Option<Bytes> {
    let (text, deepest) = Layout::default().print_measured(document);
    (deepest <= MAX_DEPTH).then_some(text)
}

/// Line breaks and indentation a client asked `JSON.GET` for.
#[derive(Debug, Default, Clone, Copy)]
pub struct Layout<'a> {
    pub indent: &'a [u8],
    pub newline: &'a [u8],
    pub space: &'a [u8],
}

impl Layout<'_> {
    #[must_use]
    pub fn is_compact(&self) -> bool {
        self.indent.is_empty() && self.newline.is_empty() && self.space.is_empty()
    }

    /// Print `value` with this layout.
    #[must_use]
    pub fn print(&self, value: &impl Serialize) -> Bytes {
        self.print_measured(value).0
    }

    /// [`Self::print`], and how deeply `value` is nested.
    fn print_measured(&self, value: &impl Serialize) -> (Bytes, usize) {
        let mut out = Vec::new();
        let deepest = Cell::new(0);
        let formatter = LayoutFormatter {
            layout: *self,
            depth: 0,
            deepest: &deepest,
            has_items: false,
        };
        let mut serializer = serde_json::Serializer::with_formatter(&mut out, formatter);
        // Writing maps with string keys to memory has no way to fail.
        let _ = value.serialize(&mut serializer);
        (out.into(), deepest.get())
    }
}

struct LayoutFormatter<'a> {
    layout: Layout<'a>,
    depth: usize,
    deepest: &'a Cell<usize>,
    has_items: bool,
}

impl LayoutFormatter<'_> {
    fn line<W: ?Sized + std::io::Write>(&self, w: &mut W) -> std::io::Result<()> {
        w.write_all(self.layout.newline)?;
        (0..self.depth).try_for_each(|_| w.write_all(self.layout.indent))
    }

    fn open<W: ?Sized + std::io::Write>(&mut self, w: &mut W, b: &[u8]) -> std::io::Result<()> {
        self.depth += 1;
        self.deepest.set(self.deepest.get().max(self.depth));
        self.has_items = false;
        w.write_all(b)
    }

    fn close<W: ?Sized + std::io::Write>(&mut self, w: &mut W, b: &[u8]) -> std::io::Result<()> {
        self.depth -= 1;
        if self.has_items {
            self.line(w)?;
        }
        self.has_items = true;
        w.write_all(b)
    }

    fn item<W: ?Sized + std::io::Write>(&self, w: &mut W, first: bool) -> std::io::Result<()> {
        if !first {
            w.write_all(b",")?;
        }
        self.line(w)
    }
}

impl serde_json::ser::Formatter for LayoutFormatter<'_> {
    /// `1e300`, as RedisJSON prints it, where serde_json has `1e+300`.
    fn write_f64<W: ?Sized + std::io::Write>(&mut self, w: &mut W, v: f64) -> std::io::Result<()> {
        w.write_all(ryu::Buffer::new().format_finite(v).as_bytes())
    }
    fn begin_array<W: ?Sized + std::io::Write>(&mut self, w: &mut W) -> std::io::Result<()> {
        self.open(w, b"[")
    }
    fn end_array<W: ?Sized + std::io::Write>(&mut self, w: &mut W) -> std::io::Result<()> {
        self.close(w, b"]")
    }
    fn begin_array_value<W: ?Sized + std::io::Write>(
        &mut self,
        w: &mut W,
        first: bool,
    ) -> std::io::Result<()> {
        self.item(w, first)
    }
    fn end_array_value<W: ?Sized + std::io::Write>(&mut self, _: &mut W) -> std::io::Result<()> {
        self.has_items = true;
        Ok(())
    }
    fn begin_object<W: ?Sized + std::io::Write>(&mut self, w: &mut W) -> std::io::Result<()> {
        self.open(w, b"{")
    }
    fn end_object<W: ?Sized + std::io::Write>(&mut self, w: &mut W) -> std::io::Result<()> {
        self.close(w, b"}")
    }
    fn begin_object_key<W: ?Sized + std::io::Write>(
        &mut self,
        w: &mut W,
        first: bool,
    ) -> std::io::Result<()> {
        self.item(w, first)
    }
    fn begin_object_value<W: ?Sized + std::io::Write>(&mut self, w: &mut W) -> std::io::Result<()> {
        w.write_all(b":")?;
        w.write_all(self.layout.space)
    }
    fn end_object_value<W: ?Sized + std::io::Write>(&mut self, _: &mut W) -> std::io::Result<()> {
        self.has_items = true;
        Ok(())
    }
}

/// The name `JSON.TYPE` gives a value.
#[must_use]
pub fn type_of(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(n) if n.is_f64() => "number",
        Value::Number(_) => "integer",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// RFC 7396: put `patch` over `target`, where a null removes a member.
pub fn merge(target: &mut Value, patch: Value) {
    let Value::Object(from) = patch else {
        *target = patch;
        return;
    };
    if !target.is_object() {
        *target = Value::Object(serde_json::Map::new());
    }
    let Value::Object(into) = target else {
        return;
    };
    // One pass: taking members out one at a time moves all that follow.
    if from.values().any(Value::is_null) {
        into.retain(|key, _| !from.get(key).is_some_and(Value::is_null));
    }
    for (key, value) in from {
        if !value.is_null() {
            merge(into.entry(key).or_insert(Value::Null), value);
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn text_keeps_key_order_and_numbers() {
        let text =
            br#"{"b":1,"a":[1.0,-0.0,1e5,12345678901234567890,0.1,1e300],"s":"\u0001\u00e9\/"}"#;
        assert_eq!(
            to_text(&parse(text).unwrap()),
            r#"{"b":1,"a":[1.0,-0.0,100000.0,12345678901234567890,0.1,1e300],"s":"\u0001é/"}"#
        );
    }

    #[test]
    fn nesting_is_limited() {
        let deep = |n: usize| [b"[".repeat(n), b"]".repeat(n)].concat();
        let deepest = parse(&deep(MAX_DEPTH)).unwrap();
        assert_eq!(to_stored_text(&deepest).unwrap(), deep(MAX_DEPTH));
        assert!(parse(&deep(MAX_DEPTH + 1)).is_err());
        assert!(to_stored_text(&json!([deepest])).is_none());
        assert!(parse(&deep(100_000)).is_err());
    }

    #[test]
    fn layout_matches_redisjson() {
        let layout = Layout {
            indent: b"_",
            newline: b"N",
            space: b"S",
        };
        assert_eq!(
            layout.print(&json!({"a": [1, {}], "b": []})),
            r#"{N_"a":S[N__1,N__{}N_],N_"b":S[]N}"#
        );
        assert_eq!(Layout::default().print(&json!({"a": [1]})), r#"{"a":[1]}"#);
    }

    #[test]
    fn merging_removes_nulls() {
        let mut doc = json!({"a": {"b": 1, "c": 2}});
        merge(
            &mut doc,
            json!({"a": {"b": null, "d": 3}, "n": {"x": null, "l": [null]}}),
        );
        assert_eq!(doc, json!({"a": {"c": 2, "d": 3}, "n": {"l": [null]}}));
        merge(&mut doc, json!([1]));
        assert_eq!(doc, json!([1]));
    }
}
