//! Replies recorded from Redis 8.12 with its JSON module, run against moon.

use bytes::Bytes;

use crate::command::dispatch;
use crate::protocol::Frame;
use crate::storage::Database;

fn run(db: &mut Database, line: &[&str]) -> Frame {
    let args: Vec<Frame> = line[1..]
        .iter()
        .map(|a| Frame::BulkString(Bytes::copy_from_slice(a.as_bytes())))
        .collect();
    match dispatch(db, line[0].as_bytes(), &args, &mut 0, 1) {
        crate::command::DispatchResult::Response(f) | crate::command::DispatchResult::Quit(f) => f,
    }
}

/// A reply in one line: `-` for nil, `(…)` for an array, `!` before an error.
fn show(frame: &Frame) -> String {
    match frame {
        Frame::BulkString(b) | Frame::SimpleString(b) => String::from_utf8_lossy(b).into_owned(),
        Frame::Integer(i) => format!(":{i}"),
        Frame::Null | Frame::NullArray => "-".into(),
        Frame::Error(e) => format!("!{}", String::from_utf8_lossy(e)),
        Frame::Array(items) => {
            let items: Vec<String> = items.iter().map(show).collect();
            format!("({})", items.join(" "))
        }
        other => format!("{other:?}"),
    }
}

/// Run `command arg …, => reply` pairs in order on one database.
fn check(script: &[(&[&str], &str)]) {
    let mut db = Database::new();
    for (line, want) in script {
        assert_eq!(show(&run(&mut db, line)), *want, "{line:?}");
    }
}

const DOC: &str = r#"{"a":1,"b":{"a":2},"c":{"a":"s"},"l":[1,2],"m":{"l":[3]},"t":true}"#;

#[test]
fn set_and_get() {
    check(&[
        (&["JSON.SET", "k", "$", DOC], "OK"),
        (&["JSON.GET", "k"], DOC),
        (&["JSON.GET", "k", "$"], &format!("[{DOC}]")),
        (&["JSON.GET", "k", ".b"], r#"{"a":2}"#),
        (&["JSON.GET", "k", "$..a"], r#"[1,2,"s"]"#),
        (&["JSON.GET", "k", "..a"], "1"),
        (&["JSON.GET", "k", ".a", ".t"], r#"{".a":1,".t":true}"#),
        (
            &["JSON.GET", "k", "$.a", ".t", ".no"],
            r#"{"$.a":[1],".t":[true],".no":[]}"#,
        ),
        (&["JSON.GET", "k", ".no"], "!ERR Path does not exist"),
        (&["JSON.GET", "k", ".a", ".no"], "!ERR Path does not exist"),
        (&["JSON.GET", "k", "$.no"], "[]"),
        (&["JSON.GET", "none", "$"], "-"),
        (
            &[
                "JSON.GET", "k", "INDENT", " ", "newline", "\n", "SPACE", "_", "$.l",
            ],
            "[\n [\n  1,\n  2\n ]\n]",
        ),
        (
            &["JSON.GET", "k", "$["],
            "!ERR invalid JSON path at position 2",
        ),
        (&["JSON.SET", "k", "$.a", "5", "NX"], "-"),
        (&["JSON.SET", "k", "$.a", "5", "XX"], "OK"),
        (&["JSON.SET", "k", "$.z", "5", "XX"], "-"),
        (&["JSON.SET", "k", "$.z", "5", "NX"], "OK"),
        (&["JSON.SET", "k", "$.q.r", "5"], "-"),
        (
            &["JSON.SET", "k", "$.l[9]", "5"],
            "!ERR array index out of range",
        ),
        (&["JSON.SET", "k", "$..q", "5"], "!ERR wrong static path"),
        (&["JSON.SET", "k", "$..a", "7"], "OK"),
        (&["JSON.GET", "k", "$..a"], "[7,7,7]"),
        (&["JSON.SET", "k", "$", "1", "NX"], "-"),
        (
            &["JSON.SET", "k", "$", "1", "NX", "XX"],
            "!ERR syntax error",
        ),
        (
            &["JSON.SET", "new", "$.a", "5"],
            "!ERR new objects must be created at the root",
        ),
        (&["JSON.SET", "new", "$", "5", "XX"], "-"),
        (
            &["JSON.SET", "new", "$", "{bad"],
            "!key must be a string at line 1 column 2",
        ),
        (
            &["JSON.SET", "new"],
            "!ERR wrong number of arguments for 'json.set' command",
        ),
        (&["EXISTS", "new"], ":0"),
        (&["TYPE", "k"], "ReJSON-RL"),
        (&["OBJECT", "ENCODING", "k"], "raw"),
    ]);
}

#[test]
fn other_types_are_left_alone() {
    check(&[
        (&["SET", "s", "x"], "OK"),
        (&["JSON.GET", "s"], "!Existing key has wrong Redis type"),
        (
            &["JSON.SET", "s", "$", "1"],
            "!Existing key has wrong Redis type",
        ),
        (&["JSON.DEL", "s"], "!Existing key has wrong Redis type"),
        (&["JSON.SET", "k", "$", "{\"a\":1}"], "OK"),
        (&["JSON.MGET", "k", "s", "none", "$.a"], "([1] - -)"),
        (&["JSON.MGET", "k", "none", ".b"], "(- -)"),
        (
            &["APPEND", "k", "x"],
            "!WRONGTYPE Operation against a key holding the wrong kind of value",
        ),
        (
            &["GET", "k"],
            "!WRONGTYPE Operation against a key holding the wrong kind of value",
        ),
        (
            &["HGET", "k", "a"],
            "!WRONGTYPE Operation against a key holding the wrong kind of value",
        ),
        (
            &["JSON.MSET", "k", "$", "2", "s", "$", "2"],
            "!Existing key has wrong Redis type",
        ),
        (&["JSON.GET", "k"], "{\"a\":1}"),
    ]);
}

#[test]
fn expiry_survives_changes() {
    let mut db = Database::new();
    for line in [
        &["JSON.SET", "k", "$", "{\"a\":1}"][..],
        &["EXPIRE", "k", "100"],
        &["JSON.NUMINCRBY", "k", "$.a", "1"],
        &["JSON.SET", "k", "$", "5"],
    ] {
        assert!(!matches!(run(&mut db, line), Frame::Error(_)), "{line:?}");
    }
    assert_eq!(show(&run(&mut db, &["TTL", "k"])), ":100");
}

#[test]
fn numbers() {
    check(&[
        (
            &[
                "JSON.SET",
                "k",
                "$",
                r#"{"i":9223372036854775807,"f":1.5,"n":3,"s":"x","h":1e308}"#,
            ],
            "OK",
        ),
        (&["JSON.NUMINCRBY", "k", ".n", "2"], "5"),
        (&["JSON.NUMINCRBY", "k", "$.n", "-1.5"], "[3.5]"),
        (&["JSON.NUMMULTBY", "k", ".n", "2"], "7.0"),
        (&["JSON.NUMINCRBY", "k", ".i", "1"], "!ERR numeric overflow"),
        (
            &["JSON.NUMMULTBY", "k", ".h", "10"],
            "!ERR result is not a number",
        ),
        (
            &["JSON.NUMINCRBY", "k", ".s", "1"],
            "!ERR Path does not exist or does not contains a number",
        ),
        (&["JSON.NUMINCRBY", "k", "$.s", "1"], "[null]"),
        (
            &["JSON.NUMINCRBY", "k", ".n", "x"],
            "!ERR expected value at line 1 column 1",
        ),
        (
            &["JSON.NUMINCRBY", "none", ".n", "1"],
            "!ERR could not perform this operation on a key that doesn't exist",
        ),
        // One refusal leaves every value as it was.
        (
            &["JSON.NUMINCRBY", "k", "$.*", "1"],
            "!ERR numeric overflow",
        ),
        (
            &["JSON.GET", "k"],
            r#"{"i":9223372036854775807,"f":1.5,"n":7.0,"s":"x","h":1e308}"#,
        ),
    ]);
}

#[test]
fn strings_and_booleans() {
    check(&[
        (
            &[
                "JSON.SET",
                "k",
                "$",
                r#"{"s":"hé","n":1,"t":true,"o":{"t":false}}"#,
            ],
            "OK",
        ),
        (&["JSON.STRLEN", "k", ".s"], ":3"),
        (&["JSON.STRLEN", "k", "$.*"], "(:3 - - -)"),
        (
            &["JSON.STRLEN", "k"],
            "!WRONGTYPE wrong type of path value - expected string",
        ),
        (&["JSON.STRLEN", "none"], "-"),
        (&["JSON.STRAPPEND", "k", ".s", "\"yz\""], ":5"),
        (&["JSON.STRAPPEND", "k", "$.*", "\"!\""], "(:6 - - -)"),
        (
            &["JSON.STRAPPEND", "k", ".s", "5"],
            "!WRONGTYPE wrong type of path value - expected string",
        ),
        (
            &["JSON.STRAPPEND", "k", "\"q\""],
            "!ERR Path does not exist or not a string",
        ),
        (&["JSON.TOGGLE", "k", ".t"], "false"),
        (&["JSON.TOGGLE", "k", "$..t"], "(:1 :1)"),
        (
            &["JSON.TOGGLE", "k", ".n"],
            "!ERR Path does not exist or not a bool",
        ),
        (
            &["JSON.GET", "k"],
            r#"{"s":"héyz!","n":1,"t":true,"o":{"t":true}}"#,
        ),
    ]);
}

#[test]
fn arrays() {
    check(&[
        (
            &["JSON.SET", "k", "$", r#"{"l":[1,2],"n":1,"m":{"l":[3]}}"#],
            "OK",
        ),
        (&["JSON.ARRAPPEND", "k", ".l", "3", "{\"q\":1}"], ":4"),
        (&["JSON.ARRAPPEND", "k", "..l", "9"], ":2"),
        (&["JSON.ARRAPPEND", "k", "$.n", "9"], "(-)"),
        (
            &["JSON.ARRAPPEND", "k", ".n", "9"],
            "!ERR Path does not exist or not an array",
        ),
        (&["JSON.ARRLEN", "k", "$..l"], "(:5 :2)"),
        (&["JSON.ARRLEN", "k", ".no"], "!ERR Path does not exist"),
        (&["JSON.ARRINDEX", "k", ".l", "3"], ":2"),
        (&["JSON.ARRINDEX", "k", ".l", "3", "0", "2"], ":-1"),
        (&["JSON.ARRINDEX", "k", ".l", "3", "-3", "-1"], ":2"),
        (&["JSON.ARRINDEX", "k", ".l", "{\"q\":1}"], ":3"),
        (&["JSON.ARRINDEX", "k", ".l", "3.0"], ":-1"),
        (&["JSON.ARRINSERT", "k", ".l", "1", "7", "8"], ":7"),
        (&["JSON.ARRINSERT", "k", "$.l", "-1", "6"], "(:8)"),
        (
            &["JSON.ARRINSERT", "k", ".l", "99", "6"],
            "!ERR index out of bounds",
        ),
        (&["JSON.GET", "k", ".l"], r#"[1,7,8,2,3,{"q":1},6,9]"#),
        (&["JSON.ARRPOP", "k", ".l"], "9"),
        (&["JSON.ARRPOP", "k", "$.l", "0"], "(1)"),
        (&["JSON.ARRPOP", "k", ".l", "-2"], r#"{"q":1}"#),
        (&["JSON.ARRPOP", "k", ".l", "99"], "6"),
        (&["JSON.ARRTRIM", "k", ".l", "1", "2"], ":2"),
        (&["JSON.GET", "k", ".l"], "[8,2]"),
        (&["JSON.ARRTRIM", "k", "$.l", "5", "9"], "(:0)"),
        (&["JSON.ARRPOP", "k", ".l"], "-"),
        (
            &["JSON.ARRPOP", "k"],
            "!ERR Path does not exist or not an array",
        ),
    ]);
}

#[test]
fn objects_and_types() {
    check(&[
        (&["JSON.SET", "k", "$", DOC], "OK"),
        (&["JSON.OBJKEYS", "k"], "(a b c l m t)"),
        (&["JSON.OBJKEYS", "k", "$.*"], "(- (a) (a) - (l) -)"),
        (
            &["JSON.OBJKEYS", "k", ".a"],
            "!ERR Path does not exist or not an object",
        ),
        (&["JSON.OBJKEYS", "k", ".no"], "-"),
        (&["JSON.OBJLEN", "k"], ":6"),
        (
            &["JSON.OBJLEN", "k", ".a"],
            "!WRONGTYPE wrong type of path value - expected object",
        ),
        (
            &["JSON.TYPE", "k", "$.*"],
            "(integer object object array object boolean)",
        ),
        (&["JSON.TYPE", "k"], "object"),
        (&["JSON.TYPE", "none"], "-"),
        (&["JSON.RESP", "k", ".b"], "({ a :2)"),
        (&["JSON.DEBUG", "MEMORY", "k", ".l"], ":5"),
        (&["JSON.DEBUG", "MEMORY", "none"], ":0"),
    ]);
}

#[test]
fn deleting_and_clearing() {
    check(&[
        (
            &[
                "JSON.SET",
                "k",
                "$",
                r#"{"a":{"b":{"a":1}},"l":[1,2,3,4],"n":5}"#,
            ],
            "OK",
        ),
        // The inner `a` goes with the outer one.
        (&["JSON.DEL", "k", "$..a"], ":1"),
        (&["JSON.DEL", "k", "$.l[3,0,1]"], ":3"),
        (&["JSON.GET", "k"], r#"{"l":[3],"n":5}"#),
        (&["JSON.CLEAR", "k", "$.*"], ":2"),
        (&["JSON.CLEAR", "k", "$.*"], ":0"),
        (&["JSON.GET", "k"], r#"{"l":[],"n":0}"#),
        (&["JSON.FORGET", "k", ".no"], ":0"),
        (&["JSON.DEL", "k"], ":1"),
        (&["EXISTS", "k"], ":0"),
        (&["JSON.DEL", "k"], ":0"),
    ]);
}

#[test]
fn merging_and_setting_many() {
    check(&[
        (&["JSON.MERGE", "k", "$", r#"{"a":{"b":1,"c":null}}"#], "OK"),
        (&["JSON.GET", "k"], r#"{"a":{"b":1,"c":null}}"#),
        (
            &["JSON.MERGE", "k", "$", r#"{"a":{"b":null,"d":2},"x":[1]}"#],
            "OK",
        ),
        (&["JSON.MERGE", "k", "$.new", r#"{"e":null}"#], "OK"),
        (
            &["JSON.GET", "k"],
            r#"{"a":{"c":null,"d":2},"x":[1],"new":{"e":null}}"#,
        ),
        (&["JSON.MERGE", "k", "$.x.y", "1"], "-"),
        (
            &["JSON.MERGE", "none", "$.x", "1"],
            "!ERR new objects must be created at the root",
        ),
        (&["JSON.MSET", "a", "$", "1", "b", "$", "{\"x\":1}"], "OK"),
        // A path with no place to go: the rest is still written.
        (&["JSON.MSET", "a", "$", "2", "b", "$.x.y", "1"], "-"),
        (&["JSON.GET", "a"], "2"),
        (
            &["JSON.MSET", "a", "$", "3", "none", "$.a", "1"],
            "!ERR new objects must be created at the root",
        ),
        (
            &["JSON.MSET", "a", "$", "3", "b", "$", "{"],
            "!EOF while parsing an object at line 1 column 1",
        ),
        (
            &["JSON.MSET", "a", "$"],
            "!ERR wrong number of arguments for 'json.mset' command",
        ),
        (&["JSON.GET", "a"], "2"),
    ]);
}

#[test]
fn dump_restores_the_document() {
    let mut db = Database::new();
    run(&mut db, &["JSON.SET", "k", "$", DOC]);
    let Frame::BulkString(payload) = run(&mut db, &["DUMP", "k"]) else {
        panic!("DUMP");
    };
    let args = [&b"copy"[..], b"0", &payload].map(|a| Frame::BulkString(Bytes::copy_from_slice(a)));
    let reply = dispatch(&mut db, b"RESTORE", &args, &mut 0, 1);
    assert!(matches!(
        reply,
        crate::command::DispatchResult::Response(Frame::SimpleString(_))
    ));
    assert_eq!(show(&run(&mut db, &["JSON.GET", "copy"])), DOC);
}

#[test]
fn a_document_never_gets_too_deep_to_read_back() {
    let nested = |n: usize| format!("{}{}", "[".repeat(n), "]".repeat(n));
    let (doc, leaf) = (nested(100), format!("${}", "[0]".repeat(99)));
    let (fits, too_deep) = (nested(27), nested(28));
    for (command, before) in [
        ("JSON.ARRAPPEND", None),
        ("JSON.ARRINSERT", Some("0")),
        ("JSON.SET", None),
        ("JSON.MERGE", None),
    ] {
        let mut db = Database::new();
        run(&mut db, &["JSON.SET", "k", "$", &doc]);
        // The last two replace the innermost array, the first two fill it.
        let one_more = if command.starts_with("JSON.ARR") {
            too_deep.clone()
        } else {
            nested(29)
        };
        let mut line = vec![command, "k", &leaf];
        line.extend(before);
        line.push(&one_more);
        assert_eq!(show(&run(&mut db, &line)), "!ERR recursion limit exceeded");
        assert_eq!(show(&run(&mut db, &["JSON.GET", "k"])), doc, "{command}");
        line.pop();
        line.push(&fits);
        assert!(!show(&run(&mut db, &line)).starts_with('!'), "{command}");
        let back = show(&run(&mut db, &["JSON.GET", "k", "$[0]"]));
        assert!(back.starts_with("[["), "{command}: {back}");
    }
}

#[test]
fn mset_stores_everything_or_nothing() {
    check(&[
        (&["JSON.SET", "b", "$", "[1]"], "OK"),
        (
            &["JSON.MSET", "a", "$", "1", "b", "$[9]", "1"],
            "!ERR array index out of range",
        ),
        (&["JSON.GET", "a"], "-"),
        (&["JSON.MSET", "b", "$", "[5]", "b", "$[0]", "[6]"], "OK"),
        (&["JSON.GET", "b"], "[[6]]"),
    ]);
}

#[test]
fn deleting_every_member_deletes_the_key() {
    check(&[
        (&["JSON.SET", "k", "$", r#"{"a":1,"b":{"c":2}}"#], "OK"),
        (&["JSON.DEL", "k", "$.b.c"], ":1"),
        (&["JSON.GET", "k"], r#"{"a":1,"b":{}}"#),
        (&["JSON.DEL", "k", "$.*"], ":2"),
        (&["EXISTS", "k"], ":0"),
        (&["JSON.SET", "k", "$", "[1]"], "OK"),
        (&["JSON.DEL", "k", "$[-5]"], ":1"),
        (&["EXISTS", "k"], ":0"),
    ]);
}
