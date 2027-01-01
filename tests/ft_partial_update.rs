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

const NO_AOF: [&str; 4] = ["--appendonly", "no", "--save", ""];
const AOF: [&str; 4] = ["--appendonly", "yes", "--appendfsync", "always"];

fn spawn(dir: &std::path::Path, shards: usize) -> (common::ServerGuard, common::Conn) {
    spawn_with(dir, shards, &NO_AOF)
}

fn spawn_with(
    dir: &std::path::Path,
    shards: usize,
    persistence: &[&str],
) -> (common::ServerGuard, common::Conn) {
    std::fs::create_dir_all(dir).expect("create test dir");
    let bin = common::find_moon_binary();
    let (guard, port) = common::spawn_listening_guarded(|port| {
        Command::new(&bin)
            .args(["--port", &port.to_string()])
            .args(["--dir", &dir.to_string_lossy()])
            .args(["--shards", &shards.to_string()])
            .args(persistence)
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
            assert_found(
                &mut c,
                &key,
                &[],
                &format!("shards={shards} {field}: before"),
            );
            let r = c.send(&["HPEXPIRE", &key, "50", "FIELDS", "1", field]);
            assert!(r.contains(":1"), "HPEXPIRE {field}: {r:?}");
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

/// A document gets its first vector after its other fields, or again after
/// `HDEL`. Also with a schema that declares only the vector: KNN prefilters
/// read undeclared fields too.
#[test]
fn a_vector_written_last_is_found_through_every_prefilter() {
    for shards in [1usize, 4] {
        let dir = common::unique_test_dir(&format!("ft-late-vec-s{shards}"));
        let (guard, mut c) = spawn(&dir, shards);
        create_index(&mut c);
        let r = c.send(&[
            "FT.CREATE",
            "bare",
            "ON",
            "HASH",
            "PREFIX",
            "1",
            "d:",
            "SCHEMA",
            "vec",
            "VECTOR",
            "HNSW",
            "6",
            "TYPE",
            "FLOAT32",
            "DIM",
            "4",
            "DISTANCE_METRIC",
            "L2",
        ]);
        assert!(r.starts_with("+OK"), "FT.CREATE bare: {r:?}");
        let fields = [
            "body",
            "common words",
            "title",
            "hello",
            "tag",
            "t",
            "n",
            "7",
        ];
        for copy in ["a", "b", "c"] {
            let late = format!("d:late-{copy}");
            c.send(&[&["HSET", late.as_str()][..], &fields[..]].concat());
            assert_found(&mut c, &late, &["vec"], "no vector yet");
            assert_eq!(c.send(&["HSET", &late, "vec", VEC]), ":1\r\n");

            // The later command also changes one of the earlier fields.
            let moved = format!("d:moved-{copy}");
            c.send(&[&["HSET", moved.as_str()][..], &fields[..]].concat());
            c.send(&["HSET", &moved, "vec", VEC, "n", "8"]);

            let again = format!("d:again-{copy}");
            c.send(&[&["HSET", again.as_str()][..], &fields[..], &["vec", VEC]].concat());
            c.send(&["HDEL", &again, "vec", "tag"]);
            c.send(&["HSET", &again, "vec", VEC]);

            // The key is gone before anything searched for it.
            let gone = format!("d:gone-{copy}");
            c.send(&[&["HSET", gone.as_str()][..], &fields[..]].concat());
            c.send(&["HSET", &gone, "vec", VEC]);
            c.send(&["DEL", &gone]);

            let ctx = format!("shards={shards} {copy}");
            assert_found(&mut c, &late, &[], &ctx);
            assert_found(&mut c, &moved, &["n"], &ctx);
            assert_found(&mut c, &again, &["tag"], &ctx);
            for (query, _) in QUERIES {
                assert!(!hits(&mut c, query).contains(&gone), "{ctx}: {query}");
            }
        }
        let r = c.send(&[
            "FT.SEARCH",
            "bare",
            "@tag:{t}=>[KNN 99 @vec $q]",
            "LIMIT",
            "0",
            "99",
            "PARAMS",
            "2",
            "q",
            VEC,
        ]);
        let found = r.split("\r\n").filter(|l| l.starts_with("d:")).count();
        assert_eq!(found, 6, "shards={shards}: late and moved: {r:?}");
        drop(c);
        drop(guard);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Each vector field numbers its vectors itself, and prefilter values are kept
/// under the first field's numbers. `A` has no second vector, so the two
/// numberings differ from the first document on.
#[test]
fn a_prefilter_on_a_second_vector_field_matches_by_document() {
    for shards in [1usize, 4] {
        let dir = common::unique_test_dir(&format!("ft-second-vec-s{shards}"));
        let (guard, mut c) = spawn(&dir, shards);
        let mut cmd = vec!["FT.CREATE", "two", "ON", "HASH", "PREFIX", "1", "d:"];
        cmd.extend(["SCHEMA", "tag", "TAG"]);
        for name in ["v1", "v2"] {
            cmd.extend([name, "VECTOR", "HNSW", "6", "TYPE", "FLOAT32"]);
            cmd.extend(["DIM", "4", "DISTANCE_METRIC", "L2"]);
        }
        let r = c.send(&cmd);
        assert!(r.starts_with("+OK"), "FT.CREATE: {r:?}");
        c.send(&["HSET", "d:{x}A", "tag", "red", "v1", VEC]);
        c.send(&["HSET", "d:{x}B", "tag", "blue", "v1", VEC, "v2", VEC]);
        // More near misses than the first round of candidates holds.
        for i in 0..40 {
            let key = format!("d:{{x}}{i}");
            c.send(&["HSET", &key, "tag", "green", "v1", VEC, "v2", VEC]);
        }
        c.send(&["HSET", "d:{x}far", "tag", "rare", "v1", VEC, "v2", VEC2]);
        for (tag, want) in [("red", ""), ("blue", "d:{x}B"), ("rare", "d:{x}far")] {
            let query = format!("@tag:{{{tag}}}=>[KNN 2 @v2 $q]");
            let r = c.send(&["FT.SEARCH", "two", &query, "PARAMS", "2", "q", VEC]);
            assert!(r.starts_with('*'), "{query}: {r:?}");
            let found: Vec<&str> = r.split("\r\n").filter(|l| l.starts_with("d:")).collect();
            let want: Vec<&str> = [want].into_iter().filter(|w| !w.is_empty()).collect();
            assert_eq!(found, want, "shards={shards} {query}");
        }
        drop(c);
        drop(guard);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Newest modification time of a `.tpost` file under `dir`.
fn newest_tpost(dir: &std::path::Path) -> Option<std::time::SystemTime> {
    let entries = std::fs::read_dir(dir).ok()?.flatten();
    entries
        .filter_map(|e| {
            let path = e.path();
            if path.is_dir() {
                newest_tpost(&path)
            } else if path.extension().is_some_and(|x| x == "tpost") {
                e.metadata().ok()?.modified().ok()
            } else {
                None
            }
        })
        .max()
}

/// A crash keeps deleted values deleted. The saved postings of a document say
/// which values they were built from, and the boot keeps them when the hash
/// still has exactly those. After a partial write they named only the written
/// fields, so a hash left with just those fields got its deleted ones back.
///
/// Red on `1d8eb0a2`.
#[test]
fn a_crash_does_not_bring_deleted_fields_back() {
    for shards in [1, 4] {
        let dir = common::unique_test_dir("ft-partial-crash");
        let (mut guard, mut c) = spawn_with(&dir, shards, &AOF);
        create_index(&mut c);
        // One hash tag: every key is in the same shard's file.
        let keys = ["d:{a}hdel", "d:{a}del", "d:{a}empty", "d:{a}kept"];
        for key in keys {
            let mut set = vec!["HSET", key, "body", "common words", "title", "hello"];
            set.extend(["tag", "t", "n", "7", "vec", VEC]);
            assert!(c.send(&set).starts_with(':'));
        }
        for key in ["d:{a}hdel", "d:{a}del", "d:{a}kept"] {
            assert!(c.send(&["HSET", key, "tag", "t"]).starts_with(':'));
        }
        assert!(c.send(&["HDEL", "d:{a}empty", "tag"]).starts_with(":1"));

        // Saved from here on, and one more write makes sure it is.
        let written = std::time::SystemTime::now();
        assert!(c.send(&["HSET", "d:{a}x", "tag", "other"]).starts_with(':'));
        let give_up = std::time::Instant::now() + Duration::from_secs(20);
        while newest_tpost(&dir).is_none_or(|t| t <= written) {
            assert!(std::time::Instant::now() < give_up, "no .tpost written");
            std::thread::sleep(Duration::from_millis(5));
        }

        // The next save is at least a second away.
        let r = c.pipeline(&[
            &["HDEL", "d:{a}hdel", "body", "title", "n", "vec"],
            &["DEL", "d:{a}del", "d:{a}empty"],
            &["HSET", "d:{a}del", "tag", "t"],
            &["HSET", "d:{a}empty", "tag", ""],
        ]);
        assert_eq!(r, ":4\r\n:2\r\n:1\r\n:1\r\n");
        guard.kill_now();
        drop(c);

        let (_guard, mut c) = spawn_with(&dir, shards, &AOF);
        let give_up = std::time::Instant::now() + Duration::from_secs(20);
        // Each shard loads on its own, so ask what reaches them all.
        while c
            .send(&["FT.SEARCH", "idx", "@title:hello"])
            .starts_with("-LOADING")
        {
            assert!(std::time::Instant::now() < give_up, "still loading");
            std::thread::sleep(Duration::from_millis(20));
        }
        // The saved postings may answer before the boot has checked them.
        let gone = ["body", "title", "n", "vec"];
        while hits(&mut c, "@title:hello") != ["d:{a}kept"] && std::time::Instant::now() < give_up {
            std::thread::sleep(Duration::from_millis(50));
        }
        let ctx = format!("shards={shards}");
        assert_found(&mut c, "d:{a}hdel", &gone, &format!("{ctx} HDEL"));
        assert_found(&mut c, "d:{a}del", &gone, &format!("{ctx} DEL, HSET"));
        let all = ["body", "title", "tag", "n", "vec"];
        assert_found(&mut c, "d:{a}empty", &all, &format!("{ctx} emptied"));
        assert_found(&mut c, "d:{a}kept", &[], &format!("{ctx} kept"));
    }
}
