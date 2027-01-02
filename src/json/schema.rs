//! How an `FT.CREATE … ON JSON` index reads a document.
//!
//! The search engines index flat fields. A [`JsonSchema`] turns a document
//! into them: one value per declared path, under the path's alias, in the
//! `key field value …` shape a hash has. From there on a JSON document is
//! indexed and recovered by the same code as a hash.

use bytes::Bytes;
use serde_json::Value;

use super::path::Path;
use crate::protocol::Frame;

/// The separator of a TAG field declared without one. A JSON string is then
/// one tag, whatever it holds; several tags are an array. No JSON string holds
/// this byte: it never occurs in UTF-8.
pub const NO_SEPARATOR: u8 = 0xFF;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FieldKind {
    Text,
    Tag { separator: u8 },
    Numeric,
    Vector { dim: u32 },
}

#[derive(Debug, Clone)]
pub struct JsonField {
    /// The alias, or the path where none was given.
    pub name: Bytes,
    /// The path as written.
    pub source: Bytes,
    pub kind: FieldKind,
    path: Path,
}

impl JsonField {
    /// `None` when `source` is not a path.
    #[must_use]
    pub fn new(name: Bytes, source: Bytes, kind: FieldKind) -> Option<Self> {
        let path = Path::parse(std::str::from_utf8(&source).ok()?).ok()?;
        Some(Self {
            name,
            source,
            kind,
            path,
        })
    }
}

#[derive(Debug, Clone, Default)]
pub struct JsonSchema {
    pub fields: Vec<JsonField>,
}

impl JsonSchema {
    /// `[key, name, value, …]` with the indexed fields of `doc`. A path the
    /// document does not have, or has as `null`, is left out.
    ///
    /// `None` when a value cannot be what its field was declared as: such a
    /// document is not in the index at all, as in RediSearch.
    #[must_use]
    pub fn project(&self, key: &[u8], doc: &Value) -> Option<Vec<Frame>> {
        let mut args = Vec::with_capacity(1 + self.fields.len() * 2);
        args.push(Frame::BulkString(Bytes::copy_from_slice(key)));
        for field in &self.fields {
            let found = field.path.select(doc);
            let values: Vec<&Value> = found
                .iter()
                .map(|n| n.value)
                .filter(|v| !v.is_null())
                .collect();
            if let Some(value) = convert(field.kind, &values)? {
                args.push(Frame::BulkString(field.name.clone()));
                args.push(Frame::BulkString(value));
            }
        }
        Some(args)
    }

    /// The `$` path behind a name used in a query: an alias, or a path itself.
    #[must_use]
    pub fn resolve(&self, name: &[u8]) -> Option<Bytes> {
        let (source, legacy) = match self.fields.iter().find(|f| f.name == name) {
            Some(f) => (f.source.clone(), f.path.is_legacy()),
            None => {
                let text = std::str::from_utf8(name).ok()?;
                if !text.starts_with('$') || Path::parse(text).is_err() {
                    return None;
                }
                (Bytes::copy_from_slice(name), false)
            }
        };
        if !legacy {
            return Some(source);
        }
        if source.as_ref() == b"." {
            return Some(Bytes::from_static(b"$"));
        }
        let root: &[u8] = match source.first() {
            Some(b'.' | b'[') => b"$",
            _ => b"$.",
        };
        Some(Bytes::from([root, &source].concat()))
    }

    /// The path a field was declared with.
    #[must_use]
    pub fn source_of(&self, name: &[u8]) -> Option<&Bytes> {
        self.fields
            .iter()
            .find(|f| f.name == name)
            .map(|f| &f.source)
    }
}

/// The field value for what its path selected. `Some(None)`: nothing to index.
/// `None`: the wrong type.
#[allow(clippy::option_option)]
fn convert(kind: FieldKind, values: &[&Value]) -> Option<Option<Bytes>> {
    // A path that selects one array means its elements.
    let elements: Vec<&Value> = match values {
        [] => return Some(None),
        [Value::Array(a)] => a.iter().filter(|v| !v.is_null()).collect(),
        many => many.to_vec(),
    };
    match kind {
        FieldKind::Text => {
            let words: Option<Vec<&str>> = elements.iter().map(|v| v.as_str()).collect();
            Some(Some(Bytes::from(words?.join(" "))))
        }
        FieldKind::Tag { separator } => {
            let mut out = Vec::new();
            for (i, v) in elements.iter().enumerate() {
                if i > 0 {
                    out.push(separator);
                }
                match v {
                    Value::String(s) => out.extend_from_slice(s.as_bytes()),
                    Value::Bool(b) => out.extend_from_slice(if *b { b"true" } else { b"false" }),
                    _ => return None,
                }
            }
            Some(Some(Bytes::from(out)))
        }
        FieldKind::Numeric => {
            if !elements.iter().all(|v| v.is_number()) {
                return None;
            }
            // The numeric index holds one value per document. Several are not
            // indexed rather than indexed by an arbitrary one of them.
            match elements.as_slice() {
                [one] => Some(Some(super::to_text(one))),
                _ => Some(None),
            }
        }
        FieldKind::Vector { dim } => {
            if elements.len() != dim as usize {
                return None;
            }
            let mut out = Vec::with_capacity(elements.len() * 4);
            for v in elements {
                out.extend_from_slice(&(v.as_f64()? as f32).to_le_bytes());
            }
            Some(Some(Bytes::from(out)))
        }
    }
}

/// What a search reply shows for what a path matched: the first value as plain
/// text, or from `DIALECT 3` on all of them as a JSON array. `None` without a
/// match.
#[must_use]
pub fn shown(matched: &[Value], dialect: u32) -> Option<Bytes> {
    let first = matched.first()?;
    if dialect >= 3 {
        return Some(super::to_text(&matched));
    }
    Some(match first {
        Value::Null => Bytes::new(),
        Value::Bool(b) => Bytes::from_static(if *b { b"1" } else { b"0" }),
        Value::String(s) => Bytes::copy_from_slice(s.as_bytes()),
        other => super::to_text(other),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn field(name: &'static str, path: &'static str, kind: FieldKind) -> JsonField {
        JsonField::new(
            Bytes::from_static(name.as_bytes()),
            Bytes::from_static(path.as_bytes()),
            kind,
        )
        .expect("a path")
    }

    fn one(kind: FieldKind, doc: &Value) -> Option<Option<Vec<u8>>> {
        let schema = JsonSchema {
            fields: vec![field("f", "$.a", kind)],
        };
        let args = schema.project(b"k", doc)?;
        Some(match args.as_slice() {
            [_] => None,
            [_, _, Frame::BulkString(v)] => Some(v.to_vec()),
            other => panic!("{other:?}"),
        })
    }

    /// Each row was checked against Redis 8.12.
    #[test]
    fn values_become_fields_or_refuse_the_document() {
        use FieldKind::{Numeric, Tag, Text, Vector};
        let plain = Tag {
            separator: NO_SEPARATOR,
        };
        let some = |b: &[u8]| Some(Some(b.to_vec()));
        for (kind, doc, want) in [
            (plain, json!({"a": "x,y"}), some(b"x,y")),
            (plain, json!({"a": "x\0y"}), some(b"x\0y")),
            (plain, json!({"a": ["x,y", null, "z"]}), some(b"x,y\xFFz")),
            (
                Tag { separator: b',' },
                json!({"a": ["x", "z"]}),
                some(b"x,z"),
            ),
            (plain, json!({"a": true}), some(b"true")),
            (plain, json!({"a": null}), Some(None)),
            (plain, json!({"b": 1}), Some(None)),
            (plain, json!({"a": 5}), None),
            (plain, json!({"a": {"b": 1}}), None),
            (Text, json!({"a": "hi there"}), some(b"hi there")),
            (Text, json!({"a": ["hi", "there"]}), some(b"hi there")),
            (Text, json!({"a": 5}), None),
            (Numeric, json!({"a": 1.5}), some(b"1.5")),
            (Numeric, json!({"a": "1.5"}), None),
            (Numeric, json!({"a": [1, 2]}), Some(None)),
            (
                Vector { dim: 2 },
                json!({"a": [1, 0.5]}),
                some(&[0, 0, 128, 63, 0, 0, 0, 63]),
            ),
            (Vector { dim: 2 }, json!({"a": [1, 2, 3]}), None),
            (Vector { dim: 1 }, json!({"a": ["x"]}), None),
        ] {
            assert_eq!(one(kind, &doc), want, "{kind:?} {doc}");
        }
    }

    #[test]
    fn a_reply_shows_the_first_match_or_all_of_them() {
        for (matched, dialect, want) in [
            (json!(["t"]), 2, Some("t")),
            (json!([true]), 2, Some("1")),
            (json!([null]), 2, Some("")),
            (json!([["k", 2]]), 2, Some(r#"["k",2]"#)),
            (json!(["k", 2]), 2, Some("k")),
            (json!([{"q": 1.50}]), 2, Some(r#"{"q":1.5}"#)),
            (json!([]), 2, None),
            (json!([1.5]), 3, Some("[1.5]")),
            (json!(["k", 2]), 3, Some(r#"["k",2]"#)),
            (json!([]), 3, None),
        ] {
            let values = matched.as_array().expect("an array");
            let got = shown(values, dialect);
            assert_eq!(got.as_deref(), want.map(str::as_bytes), "{matched}");
        }
    }

    #[test]
    fn a_name_is_an_alias_or_a_path() {
        let schema = JsonSchema {
            fields: vec![
                field("f", "$.a.b", FieldKind::Numeric),
                field("old", "a.b", FieldKind::Numeric),
                field("dot", ".a", FieldKind::Numeric),
                field("root", ".", FieldKind::Numeric),
            ],
        };
        for (name, want) in [
            ("f", Some("$.a.b")),
            ("old", Some("$.a.b")),
            ("dot", Some("$.a")),
            ("root", Some("$")),
            ("$.c", Some("$.c")),
            ("$.c[", None),
            ("c", None),
        ] {
            let got = schema.resolve(name.as_bytes());
            assert_eq!(got.as_deref(), want.map(str::as_bytes), "{name}");
        }
    }
}
