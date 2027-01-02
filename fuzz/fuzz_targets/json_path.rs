#![no_main]
use std::sync::LazyLock;

use libfuzzer_sys::fuzz_target;
use moon::json::path::{self, Path, Step};
use moon::json::schema::{self, FieldKind, JsonField, JsonSchema};
use serde_json::Value;

/// Fuzz the JSONPath grammar, its evaluation, and a search schema built on it.
///
/// Any client sends these paths, and a panic on a shard thread aborts the
/// whole process. The input picks tokens, not bytes, so that filters and
/// slices nest; see `ft_create_args` for why that matters.
///
/// Beyond not panicking: every selected value must be found again by the
/// steps reported for it, which is how the write commands change it.
const TOKENS: &[&str] = &[
    "$", ".", "..", "*", "a", "b", "l", "é", "['a']", "[\"b\"]", "['a','b']", "[0]", "[-1]",
    "[0,2]", "[1:]", "[:-1]", "[::2]", "[-9223372036854775808:9223372036854775807:1]", "[?(", ")]", "@[?",
    "@", "@.a", "@.b", "$.a", "==", "!=", "<", ">=", "=~", "&&", "||", "!", "(", ")", "1", "-1.5",
    "'x'", "\"x\"", "'(a'", "true", "null", "[", "]", "'", "\\", " ", ",", ":",
];

static DOC: LazyLock<Value> = LazyLock::new(|| {
    let text = br#"{"a":{"b":[1,2.5,{"a":"x"}],"l":[]},"b":[1,2,3],"l":[{"a":1},{"a":2,"b":"x"}],"\u00e9":null}"#;
    moon::json::parse(text).unwrap_or(Value::Null)
});

fn run(text: &str) {
    if let Ok(path) = Path::parse(text) {
        let found = path.select(&DOC);
        let mut copy = DOC.clone();
        for node in &found {
            let again = path::resolve_mut(&mut copy, &node.steps);
            assert_eq!(again.as_deref(), Some(node.value), "{text}");
        }
        let _ = path.first(&DOC);
        let _ = path.split_new_key();
        // Removing in one pass leaves what removing one at a time, from the
        // back, would.
        let places = path.places(&DOC);
        let mut slow = DOC.clone();
        for steps in places.iter().rev() {
            let Some((last, parent)) = steps.split_last() else {
                continue;
            };
            match (path::resolve_mut(&mut slow, parent), last) {
                (Some(Value::Object(map)), Step::Key(k)) => drop(map.shift_remove(k)),
                (Some(Value::Array(items)), Step::Index(i)) => drop(items.remove(*i)),
                _ => unreachable!("{text}"),
            }
        }
        path::remove_all(&mut copy, &places);
        assert_eq!(copy, slow, "{text}");
        let values: Vec<Value> = found.iter().map(|n| n.value.clone()).collect();
        let _ = schema::shown(&values, 2);
        let _ = schema::shown(&values, 3);
    }
    for kind in [
        FieldKind::Text,
        FieldKind::Tag { separator: b',' },
        FieldKind::Numeric,
        FieldKind::Vector { dim: 2 },
    ] {
        let source = bytes::Bytes::copy_from_slice(text.as_bytes());
        let Some(field) = JsonField::new(bytes::Bytes::from_static(b"f"), source, kind) else {
            return;
        };
        let _ = JsonSchema { fields: vec![field] }.project(b"k", &DOC);
    }
}

fuzz_target!(|data: &[u8]| {
    let mut text = String::new();
    for &b in data.iter().take(2048) {
        text.push_str(TOKENS[b as usize % TOKENS.len()]);
    }
    run(&text);
    if let Ok(text) = std::str::from_utf8(data) {
        run(text);
        let _ = moon::json::parse(data);
    }
});
