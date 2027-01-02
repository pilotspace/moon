//! Every command that changes a hash changes its search document, however the
//! command is run.
//!
//! The index hooks went by command name and knew `HSET` (and, on one of the
//! runtimes, `HMSET`). `HSETNX`, `HINCRBY` and `HINCRBYFLOAT` left the old
//! value searchable and the new one not; `RENAME`, `COPY` and `MOVE` left the
//! destination out of the indexes; a script's `HSET` and `HDEL` were not seen
//! at all.
//!
//! Each case runs plain, pipelined, in `MULTI` and from a script, at
//! `--shards 1` and `4`, and on a replica.
//!
//! Red on `50dcdb6`.
//!
//! Pin the binary: `MOON_BIN=<moon> cargo test --test ft_every_hash_write`.
#![cfg(feature = "text-index")]

mod common;

use std::path::Path;
use std::process::Command;
#[cfg(feature = "runtime-monoio")]
use std::time::{Duration, Instant};

/// 16 ASCII bytes: one FLOAT32 DIM 4 vector.
const VEC: &str = "000A000A000A000A";
const KNN: &str = "*=>[KNN 999 @vec $q]";
/// A prefilter on a field the vector's own write does not carry.
const KNN_ANCHOR: &str = "@title:anchor=>[KNN 999 @vec $q]";

type Cmd = &'static [&'static str];

struct Case {
    name: &'static str,
    setup: &'static [Cmd],
    cmds: &'static [Cmd],
    /// Queries that find `KEY` afterwards.
    finds: &'static [&'static str],
    /// Queries that do not.
    misses: &'static [&'static str],
}

const fn case(
    name: &'static str,
    setup: &'static [Cmd],
    cmds: &'static [Cmd],
    finds: &'static [&'static str],
    misses: &'static [&'static str],
) -> Case {
    Case {
        name,
        setup,
        cmds,
        finds,
        misses,
    }
}

const DOC: Cmd = &[
    "HSET", "KEY", "title", "anchor", "tag", "red", "n", "5", "vec", VEC,
];
const SRC: Cmd = &[
    "HSET", "SRC", "title", "anchor", "tag", "red", "n", "5", "vec", VEC,
];
const OLD: Cmd = &["HSET", "KEY", "title", "old", "tag", "blue"];

const WHOLE: &[&str] = &["@n:[5 5]", "@title:anchor", "@tag:{red}", KNN, KNN_ANCHOR];
const OLD_GONE: &[&str] = &["@title:old", "@tag:{blue}"];

const CASES: &[Case] = &[
    case("HSET", &[], &[DOC], WHOLE, &[]),
    case(
        "HMSET",
        &[OLD],
        &[&["HMSET", "KEY", "title", "anchor", "n", "5", "vec", VEC]],
        &["@n:[5 5]", "@title:anchor", "@tag:{blue}", KNN, KNN_ANCHOR],
        &["@title:old"],
    ),
    case(
        "HSETNX of a new field",
        &[&["HSET", "KEY", "title", "anchor"]],
        &[
            &["HSETNX", "KEY", "tag", "red"],
            &["HSETNX", "KEY", "vec", VEC],
        ],
        &["@title:anchor", "@tag:{red}", KNN, KNN_ANCHOR],
        &[],
    ),
    case(
        "HSETNX of a field that exists",
        &[DOC],
        &[
            &["HSETNX", "KEY", "tag", "blue"],
            &["HSETNX", "KEY", "title", "old"],
        ],
        WHOLE,
        OLD_GONE,
    ),
    case(
        "HINCRBY",
        &[DOC],
        &[&["HINCRBY", "KEY", "n", "2"]],
        &["@n:[7 7]", "@title:anchor", "@tag:{red}", KNN, KNN_ANCHOR],
        &["@n:[5 5]"],
    ),
    case(
        "HINCRBY of a new key",
        &[],
        &[&["HINCRBY", "KEY", "n", "3"], &["HINCRBY", "KEY", "n", "2"]],
        &["@n:[5 5]"],
        &["@n:[3 3]"],
    ),
    case(
        "HINCRBYFLOAT",
        &[DOC],
        &[&["HINCRBYFLOAT", "KEY", "n", "0.5"]],
        &["@n:[5.5 5.5]", "@title:anchor", KNN_ANCHOR],
        &["@n:[5 5]"],
    ),
    case(
        "HINCRBY of a hash with a field TTL",
        &[DOC, &["HEXPIRE", "KEY", "900", "FIELDS", "1", "tag"]],
        &[&["HINCRBY", "KEY", "n", "2"]],
        &["@n:[7 7]", "@tag:{red}", KNN_ANCHOR],
        &["@n:[5 5]"],
    ),
    case(
        "HDEL",
        &[DOC],
        &[&["HDEL", "KEY", "tag", "n"]],
        &["@title:anchor", KNN_ANCHOR],
        &["@tag:{red}", "@n:[5 5]"],
    ),
    case(
        "HDEL of the vector",
        &[DOC],
        &[&["HDEL", "KEY", "vec"]],
        &["@title:anchor", "@tag:{red}", "@n:[5 5]"],
        &[KNN],
    ),
    case("RENAME", &[SRC], &[&["RENAME", "SRC", "KEY"]], WHOLE, &[]),
    case(
        "RENAME over a document",
        &[SRC, OLD],
        &[&["RENAME", "SRC", "KEY"]],
        WHOLE,
        OLD_GONE,
    ),
    case(
        "RENAMENX",
        &[SRC],
        &[&["RENAMENX", "SRC", "KEY"]],
        WHOLE,
        &[],
    ),
    case("COPY", &[SRC], &[&["COPY", "SRC", "KEY"]], WHOLE, &[]),
    case(
        "COPY REPLACE",
        &[SRC, OLD],
        &[&["COPY", "SRC", "KEY", "REPLACE"]],
        WHOLE,
        OLD_GONE,
    ),
    case(
        "RENAME then a change",
        &[SRC],
        &[&["RENAME", "SRC", "KEY"], &["HINCRBY", "KEY", "n", "2"]],
        &["@n:[7 7]", "@title:anchor", KNN_ANCHOR],
        &["@n:[5 5]"],
    ),
    case(
        "a write, then DEL",
        &[DOC],
        &[&["HINCRBY", "KEY", "n", "2"], &["DEL", "KEY"]],
        &[],
        &["@n:[7 7]", "@n:[5 5]", "@title:anchor", KNN],
    ),
];

const WAYS: [&str; 4] = ["plain", "pipeline", "multi", "script"];

fn spawn(dir: &Path, shards: usize) -> (common::ServerGuard, common::Conn, u16) {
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
    (guard, common::Conn::open(port), port)
}

fn create_index(c: &mut common::Conn) {
    let mut cmd = vec!["FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:"];
    cmd.extend(["SCHEMA", "title", "TEXT", "tag", "TAG", "n", "NUMERIC"]);
    cmd.extend(["vec", "VECTOR", "HNSW", "6", "TYPE", "FLOAT32", "DIM", "4"]);
    cmd.extend(["DISTANCE_METRIC", "L2"]);
    let r = c.send(&cmd);
    assert!(r.starts_with("+OK"), "FT.CREATE: {r:?}");
}

/// How often `key` is in the answer, or the error.
fn count(c: &mut common::Conn, query: &str, key: &str) -> Result<usize, String> {
    let mut cmd = vec!["FT.SEARCH", "idx", query, "LIMIT", "0", "999"];
    if query.contains("KNN") {
        cmd.extend(["PARAMS", "2", "q", VEC]);
    }
    let r = c.send(&cmd);
    if !r.starts_with('*') {
        return Err(r);
    }
    Ok(r.split("\r\n").filter(|l| *l == key).count())
}

/// The queries of `case` that answer wrongly for `key`.
fn wrong(c: &mut common::Conn, case: &Case, key: &str) -> Vec<String> {
    let wanted = case.finds.iter().map(|q| (q, 1));
    wanted
        .chain(case.misses.iter().map(|q| (q, 0)))
        .filter_map(|(q, want)| {
            let got = count(c, q, key);
            (got != Ok(want)).then(|| format!("{q}: {got:?}, not {want}"))
        })
        .collect()
}

fn run(c: &mut common::Conn, way: &str, cmds: &[Vec<&str>], keys: [&str; 2]) {
    let replies = match way {
        "plain" => cmds.iter().map(|cmd| c.send(cmd)).collect::<String>(),
        "pipeline" => {
            let refs: Vec<&[&str]> = cmds.iter().map(Vec::as_slice).collect();
            c.pipeline(&refs)
        }
        "multi" => {
            assert_eq!(c.send(&["MULTI"]), "+OK\r\n");
            for cmd in cmds {
                assert_eq!(c.send(cmd), "+QUEUED\r\n");
            }
            c.send(&["EXEC"])
        }
        _ => {
            let calls: Vec<String> = cmds
                .iter()
                .map(|cmd| format!("redis.call('{}')", cmd.join("','")))
                .collect();
            let script = format!("{} return 1", calls.join(" "));
            c.send(&["EVAL", &script, "2", keys[0], keys[1]])
        }
    };
    let failed = replies.split("\r\n").any(|l| l.starts_with('-'));
    assert!(!failed, "{way} {cmds:?}: {replies:?}");
}

/// Run every case every way, calling `check` after each.
fn every_case(
    c: &mut common::Conn,
    ctx: &str,
    mut check: impl FnMut(&mut common::Conn, &Case, &str, &str),
) {
    for (i, case) in CASES.iter().enumerate() {
        for way in WAYS {
            // Two hash tags, so that more than one shard owns a case.
            for copy in ["a", "b"] {
                let key = format!("d:{{{i}{way}{copy}}}");
                let src = format!("x:{{{i}{way}{copy}}}");
                let named = |cmds: &[Cmd]| -> Vec<Vec<String>> {
                    let name = |a: &&str| match *a {
                        "KEY" => key.clone(),
                        "SRC" => src.clone(),
                        a => a.to_owned(),
                    };
                    cmds.iter().map(|c| c.iter().map(name).collect()).collect()
                };
                let (setup, cmds) = (named(case.setup), named(case.cmds));
                for cmd in &setup {
                    let cmd: Vec<&str> = cmd.iter().map(String::as_str).collect();
                    let r = c.send(&cmd);
                    assert!(!r.starts_with('-'), "{}: {r:?}", case.name);
                }
                let cmds: Vec<Vec<&str>> = cmds
                    .iter()
                    .map(|cmd| cmd.iter().map(String::as_str).collect())
                    .collect();
                run(c, way, &cmds, [&key, &src]);
                check(c, case, &key, &format!("{ctx} {way} {}", case.name));
            }
        }
    }
}

#[test]
fn every_hash_write_reaches_the_indexes_however_it_is_run() {
    for shards in [1usize, 4] {
        let dir = common::unique_test_dir(&format!("ft-hash-write-s{shards}"));
        let (guard, mut c, _) = spawn(&dir, shards);
        create_index(&mut c);
        let mut bad = Vec::new();
        every_case(&mut c, &format!("shards={shards}"), |c, case, key, ctx| {
            let wrong = wrong(c, case, key);
            if !wrong.is_empty() {
                bad.push(format!("{ctx}: {}", wrong.join("; ")));
            }
        });
        assert!(bad.is_empty(), "{} wrong:\n{}", bad.len(), bad.join("\n"));
        drop(c);
        drop(guard);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

// Only the monoio build replicates.
#[cfg(feature = "runtime-monoio")]
#[test]
fn a_replica_indexes_every_hash_write() {
    let dir = common::unique_test_dir("ft-hash-write-replica");
    let (master_guard, mut master, port) = spawn(&dir.join("m"), 1);
    let (replica_guard, mut replica, _) = spawn(&dir.join("r"), 1);
    create_index(&mut master);
    assert_eq!(
        replica.send(&["REPLICAOF", "127.0.0.1", &port.to_string()]),
        "+OK\r\n"
    );
    let deadline = Instant::now() + Duration::from_secs(20);
    while !replica
        .send(&["INFO", "replication"])
        .contains("master_link_status:up")
        || replica.send(&["FT.INFO", "idx"]).starts_with('-')
    {
        assert!(Instant::now() < deadline, "the replica did not sync");
        std::thread::sleep(Duration::from_millis(50));
    }
    let mut keys = Vec::new();
    every_case(&mut master, "replica", |_, case, key, ctx| {
        let at = CASES.iter().position(|c| c.name == case.name);
        keys.push((at.expect("a case"), key.to_owned(), ctx.to_owned()));
    });
    master.send(&["SET", "last", "1"]);
    while replica.send(&["GET", "last"]) != "$1\r\n1\r\n" {
        assert!(Instant::now() < deadline, "the replica did not catch up");
        std::thread::sleep(Duration::from_millis(20));
    }
    let bad: Vec<String> = keys
        .iter()
        .map(|(case, key, ctx)| (ctx, wrong(&mut replica, &CASES[*case], key)))
        .filter(|(_, wrong)| !wrong.is_empty())
        .map(|(ctx, wrong)| format!("{ctx}: {}", wrong.join("; ")))
        .collect();
    assert!(bad.is_empty(), "{} wrong:\n{}", bad.len(), bad.join("\n"));
    drop((master, replica, master_guard, replica_guard));
    let _ = std::fs::remove_dir_all(&dir);
}

/// `MOVE` and `COPY … DB n` write another database, whose indexes are its own.
#[test]
fn a_hash_that_arrives_from_another_database_is_indexed() {
    let dir = common::unique_test_dir("ft-hash-write-db");
    let (guard, mut c, _) = spawn(&dir, 1);
    create_index(&mut c);
    let case = case("arrival", &[], &[], WHOLE, &[]);
    for (key, script) in [("d:a", false), ("d:b", true)] {
        for cmd in [&["MOVE", key, "0"][..], &["COPY", key, key, "DB", "0"]] {
            c.send(&["DEL", key]);
            assert_eq!(c.send(&["SELECT", "1"]), "+OK\r\n");
            c.send(&["DEL", key]);
            let mut doc = DOC.to_vec();
            doc[1] = key;
            assert_eq!(c.send(&doc), ":4\r\n");
            let r = if script {
                let body = format!("return redis.call('{}')", cmd.join("','"));
                c.send(&["EVAL", &body, "1", key])
            } else {
                c.send(cmd)
            };
            assert_eq!(r, ":1\r\n", "{cmd:?}");
            assert_eq!(c.send(&["SELECT", "0"]), "+OK\r\n");
            let wrong = wrong(&mut c, &case, key);
            assert!(wrong.is_empty(), "{cmd:?} script={script}: {wrong:?}");
        }
    }
    drop((c, guard));
    let _ = std::fs::remove_dir_all(&dir);
}

/// What an aborted transaction wrote leaves the indexes with the keyspace.
#[test]
fn an_aborted_write_leaves_the_indexes() {
    let dir = common::unique_test_dir("ft-hash-write-abort");
    let (guard, mut c, _) = spawn(&dir, 1);
    create_index(&mut c);
    let case = case("abort", &[], &[], WHOLE, &["@n:[7 7]", "@title:old"]);
    let script = "redis.call('HSET', KEYS[1], 'title', 'old') return 1";
    for (key, cmd) in [
        ("d:a", &["HINCRBY", "d:a", "n", "2"][..]),
        ("d:b", &["HMSET", "d:b", "title", "old"]),
        ("d:c", &["EVAL", script, "1", "d:c"]),
    ] {
        let mut doc = DOC.to_vec();
        doc[1] = key;
        assert_eq!(c.send(&doc), ":4\r\n");
        assert_eq!(c.send(&["TXN", "BEGIN"]), "+OK\r\n");
        let r = c.send(cmd);
        assert!(!r.starts_with('-'), "{cmd:?}: {r:?}");
        assert_eq!(c.send(&["TXN", "ABORT"]), "+OK\r\n");
        let wrong = wrong(&mut c, &case, key);
        assert!(wrong.is_empty(), "{cmd:?}: {wrong:?}");
    }
    drop((c, guard));
    let _ = std::fs::remove_dir_all(&dir);
}
