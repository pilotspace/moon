//! Changing some fields of an indexed hash changes those fields in the
//! indexes, and no other.
//!
//! `HSET` took the document out of EVERY text field and put back only the
//! fields the command named, so writing any other field made the document
//! unfindable by text. An `HSET` of the vector alone also lost the values KNN
//! prefilters read. Removing one field (`HDEL`, `HGETDEL`, field expiry) left
//! it searchable.
//!
//! Each step below is followed by every query shape, at `--shards 1` and `4`.
//! The expected answers come from the fields the hash still holds.
//!
//! Red on `1f42e0f`: the first step, `HSET` of an undeclared field.
//!
//! Pin the binary: `MOON_BIN=<moon> cargo test --test ft_partial_update`.
#![cfg(feature = "text-index")]

mod common;

use std::process::Command;
use std::time::Duration;

/// 16 ASCII bytes: one FLOAT32 DIM 4 vector.
const VEC: &str = "000A000A000A000A";
const VEC2: &str = "001A001A001A001A";

/// Query, and the field it needs.
const QUERIES: [(&str, &str); 8] = [
    ("@body:common", "body"),
    ("@title:hello", "title"),
    ("@tag:{t}", "tag"),
    ("@n:[7 7]", "n"),
    ("*=>[KNN 99 @vec $q]", "vec"),
    ("@tag:{t}=>[KNN 99 @vec $q]", "tag"),
    ("@n:[7 7]=>[KNN 99 @vec $q]", "n"),
    ("@body:{common words}=>[KNN 99 @vec $q]", "body"),
];

fn spawn(dir: &std::path::Path, shards: usize) -> (common::ServerGuard, common::Conn) {
    std::fs::create_dir_all(dir).expect("create test dir");
    let bin = common::find_moon_binary();
    let (guard, port) = common::spawn_listening_guarded(|port| {
        Command::new(&bin)
            .args(["--port", &port.to_string()])
            .args(["--dir", &dir.to_string_lossy()])
            .args(["--shards", &shards.to_string()])
            .args(["--appendonly", "no", "--save", ""])
            .args(["--disk-free-min-pct", "0"])
            .stdout(common::server_stderr(dir))
            .stderr(common::server_stderr(dir))
            .spawn()
            .expect("spawn moon")
    });
    (guard, common::Conn::open(port))
}

fn create_index(c: &mut common::Conn) {
    let mut cmd = vec!["FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:"];
    cmd.extend(["SCHEMA", "body", "TEXT", "title", "TEXT", "tag", "TAG"]);
    cmd.extend(["n", "NUMERIC", "vec", "VECTOR", "HNSW", "6", "TYPE"]);
    cmd.extend(["FLOAT32", "DIM", "4", "DISTANCE_METRIC", "L2"]);
    let r = c.send(&cmd);
    assert!(r.starts_with("+OK"), "FT.CREATE: {r:?}");
}

/// The `d:` keys a query answers, sorted.
fn hits(c: &mut common::Conn, query: &str) -> Vec<String> {
    let mut cmd = vec!["FT.SEARCH", "idx", query, "LIMIT", "0", "99"];
    if query.contains("KNN") {
        cmd.extend(["PARAMS", "2", "q", VEC]);
    }
    let r = c.send(&cmd);
    assert!(r.starts_with('*'), "{query}: {r:?}");
    let mut keys: Vec<String> = r
        .split("\r\n")
        .filter(|l| l.starts_with("d:"))
        .map(str::to_owned)
        .collect();
    keys.sort();
    keys
}

/// `key` answers exactly the queries whose field is not in `gone`.
fn assert_found(c: &mut common::Conn, key: &str, gone: &[&str], ctx: &str) {
    for (query, field) in QUERIES {
        let found = hits(c, query).iter().filter(|k| *k == key).count();
        // No vector, no KNN.
        let lost = gone.contains(&field) || (query.contains("KNN") && gone.contains(&"vec"));
        assert_eq!(found, usize::from(!lost), "{ctx}: {query}");
    }
}

/// A name, the commands that take `KEY`, and the fields gone afterwards.
type Step = (
    &'static str,
    &'static [&'static [&'static str]],
    &'static [&'static str],
);

const STEPS: &[Step] = &[
    ("HSET undeclared", &[&["HSET", "KEY", "x", "1"]], &[]),
    ("HSET title", &[&["HSET", "KEY", "title", "hello"]], &[]),
    (
        "HSET title away",
        &[&["HSET", "KEY", "title", "bye"]],
        &["title"],
    ),
    ("HSET tag away", &[&["HSET", "KEY", "tag", "u"]], &["tag"]),
    ("HSET vector", &[&["HSET", "KEY", "vec", VEC2]], &[]),
    (
        "HSET vector and a field",
        &[&["HSET", "KEY", "vec", VEC2, "n", "8"]],
        &["n"],
    ),
    (
        "HSET in MULTI",
        &[&["MULTI"], &["HSET", "KEY", "x", "1"], &["EXEC"]],
        &[],
    ),
    ("HDEL body", &[&["HDEL", "KEY", "body"]], &["body"]),
    ("HDEL tag n", &[&["HDEL", "KEY", "tag", "n"]], &["tag", "n"]),
    ("HDEL vector", &[&["HDEL", "KEY", "vec"]], &["vec"]),
    (
        "HDEL then HSET another",
        &[&["HDEL", "KEY", "body"], &["HSET", "KEY", "x", "1"]],
        &["body"],
    ),
    (
        "HDEL then HSET vector",
        &[&["HDEL", "KEY", "tag"], &["HSET", "KEY", "vec", VEC2]],
        &["tag"],
    ),
    (
        "HDEL in MULTI",
        &[&["MULTI"], &["HDEL", "KEY", "title"], &["EXEC"]],
        &["title"],
    ),
    ("HDEL of an absent field", &[&["HDEL", "KEY", "nope"]], &[]),
    (
        "HGETDEL",
        &[&["HGETDEL", "KEY", "FIELDS", "1", "body"]],
        &["body"],
    ),
    (
        "HPEXPIREAT in the past",
        &[&["HPEXPIREAT", "KEY", "1", "FIELDS", "1", "tag"]],
        &["tag"],
    ),
];

#[test]
fn a_partial_update_changes_only_the_fields_it_names() {
    for shards in [1usize, 4] {
        let dir = common::unique_test_dir(&format!("ft-partial-s{shards}"));
        let (guard, mut c) = spawn(&dir, shards);
        create_index(&mut c);
        for (i, (name, cmds, gone)) in STEPS.iter().enumerate() {
            // Three keys a step, so each runs on more than one shard.
            for copy in ["a", "b", "c"] {
                let key = format!("d:{i}{copy}");
                let full = [
                    "HSET",
                    &key,
                    "body",
                    "common words",
                    "title",
                    "hello",
                    "tag",
                    "t",
                    "n",
                    "7",
                    "vec",
                    VEC,
                ];
                assert_eq!(c.send(&full), ":5\r\n");
                assert_found(
                    &mut c,
                    &key,
                    &[],
                    &format!("shards={shards} {name}: before"),
                );
                for cmd in *cmds {
                    let cmd: Vec<&str> = cmd
                        .iter()
                        .map(|a| if *a == "KEY" { key.as_str() } else { a })
                        .collect();
                    let r = c.send(&cmd);
                    assert!(!r.starts_with('-'), "{name}: {r:?}");
                }
                let ctx = format!("shards={shards} {name} {key}");
                assert_found(&mut c, &key, gone, &ctx);
                // Writing everything again restores it, once.
                assert!(c.send(&full).starts_with(':'));
                assert_found(&mut c, &key, &[], &format!("{ctx}: rewritten"));
            }
        }
        drop(c);
        drop(guard);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// An expired field leaves when the field sweep removes it, and stays gone
/// through a later write of another field.
#[test]
fn an_expired_field_leaves_the_indexes() {
    for shards in [1usize, 4] {
        let dir = common::unique_test_dir(&format!("ft-partial-ttl-s{shards}"));
        let (guard, mut c) = spawn(&dir, shards);
        create_index(&mut c);
        for field in ["body", "tag", "n"] {
            let key = format!("d:{field}");
            assert_eq!(
                c.send(&[
                    "HSET",
                    &key,
                    "body",
                    "common words",
                    "title",
                    "hello",
                    "tag",
                    "t",
                    "n",
                    "7",
                    "vec",
                    VEC,
                ]),
                ":5\r\n"
            );
            let r = c.send(&["HPEXPIRE", &key, "50", "FIELDS", "1", field]);
            assert!(r.contains(":1"), "HPEXPIRE {field}: {r:?}");
            assert_found(
                &mut c,
                &key,
                &[],
                &format!("shards={shards} {field}: before"),
            );
        }
        std::thread::sleep(Duration::from_millis(600));
        for field in ["body", "tag", "n"] {
            let key = format!("d:{field}");
            let ctx = format!("shards={shards} expired {field}");
            assert_found(&mut c, &key, &[field], &ctx);
            assert!(c.send(&["HSET", &key, "x", "1"]).starts_with(':'));
            assert_found(&mut c, &key, &[field], &format!("{ctx}, then HSET"));
        }
        drop(c);
        drop(guard);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
