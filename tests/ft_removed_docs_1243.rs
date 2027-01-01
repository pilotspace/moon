//! moon#1243: a document must leave every search result the moment its key
//! leaves the keyspace, by whatever route, with no restart.
//!
//! `DEL`/`UNLINK` used to reach only the vector index, and expiry, eviction,
//! overwrites, `RENAME` and scripts reached neither. Each route below removes
//! one document at `--shards 1` and `4` and compares TEXT, TAG, NUMERIC, KNN
//! and `FT.AGGREGATE` answers with what the keyspace says is left.
//!
//! Red on `1f42e0f`: the first route (`DEL`) still answers the deleted key.
//!
//! Pin the binary: `MOON_BIN=<moon> cargo test --test ft_removed_docs_1243`.
#![cfg(feature = "text-index")]

mod common;

use std::process::Command;
use std::time::{Duration, Instant};

const SHARD_COUNTS: [usize; 2] = [1, 4];
/// 16 ASCII bytes: one FLOAT32 DIM 4 vector.
const VEC: &str = "000A000A000A000A";

fn spawn(
    dir: &std::path::Path,
    shards: usize,
    extra: &[&str],
) -> (common::ServerGuard, common::Conn) {
    std::fs::create_dir_all(dir).expect("create test dir");
    let bin = common::find_moon_binary();
    let (guard, port) = common::spawn_listening_guarded(|port| {
        Command::new(&bin)
            .args(["--port", &port.to_string()])
            .args(["--dir", &dir.to_string_lossy()])
            .args(["--shards", &shards.to_string()])
            .args(["--appendonly", "no", "--save", ""])
            .args(["--disk-free-min-pct", "0"])
            .args(extra)
            .stdout(common::server_stderr(dir))
            .stderr(common::server_stderr(dir))
            .spawn()
            .expect("spawn moon")
    });
    (guard, common::Conn::open(port))
}

fn create_index(c: &mut common::Conn) {
    let r = c.send(&[
        "FT.CREATE",
        "idx",
        "ON",
        "HASH",
        "PREFIX",
        "1",
        "d:",
        "SCHEMA",
        "body",
        "TEXT",
        "tag",
        "TAG",
        "n",
        "NUMERIC",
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
    assert!(r.starts_with("+OK"), "FT.CREATE: {r:?}");
    // No vector field: the vector store does not know this one exists.
    let r = c.send(&[
        "FT.CREATE",
        "textonly",
        "ON",
        "HASH",
        "PREFIX",
        "1",
        "d:",
        "SCHEMA",
        "body",
        "TEXT",
    ]);
    assert!(r.starts_with("+OK"), "FT.CREATE textonly: {r:?}");
}

fn put(c: &mut common::Conn, key: &str) {
    let r = c.send(&[
        "HSET",
        key,
        "body",
        "common words",
        "tag",
        "t",
        "n",
        "7",
        "vec",
        VEC,
    ]);
    assert!(r.starts_with(':'), "HSET {key}: {r:?}");
}

/// The `d:` keys of a reply, sorted, and its leading count.
fn hits(reply: &str) -> (i64, Vec<String>) {
    let mut lines = reply.split("\r\n");
    assert!(
        lines.next().is_some_and(|l| l.starts_with('*')),
        "not a result: {reply:?}"
    );
    let total = lines.next().and_then(|l| l.strip_prefix(':')).unwrap_or("");
    let total = total.parse().unwrap_or_else(|_| panic!("{reply:?}"));
    let mut keys: Vec<String> = reply
        .split("\r\n")
        .filter(|l| l.starts_with("d:"))
        .map(str::to_owned)
        .collect();
    keys.sort();
    (total, keys)
}

/// Every query shape answers exactly `live` (sorted).
fn assert_live(c: &mut common::Conn, live: &[String], ctx: &str) {
    let knn = ["PARAMS", "2", "q", VEC];
    let queries: [(&str, &str, &[&str]); 5] = [
        ("idx", "@body:common", &["LIMIT", "0", "1000"]),
        ("textonly", "@body:common", &["LIMIT", "0", "1000"]),
        ("idx", "@tag:{t}", &["LIMIT", "0", "1000"]),
        ("idx", "@n:[7 7]", &["LIMIT", "0", "1000"]),
        ("idx", "*=>[KNN 1000 @vec $q]", &knn),
    ];
    for (index, query, rest) in queries {
        let mut cmd = vec!["FT.SEARCH", index, query];
        cmd.extend_from_slice(rest);
        let (total, keys) = hits(&c.send(&cmd));
        assert_eq!(keys, live, "{ctx}: {index} {query}");
        assert_eq!(total, live.len() as i64, "{ctx}: count of {index} {query}");
    }
    let agg = c.send(&[
        "FT.AGGREGATE",
        "textonly",
        "@body:common",
        "GROUPBY",
        "1",
        "@tag",
        "REDUCE",
        "COUNT",
        "0",
        "AS",
        "cnt",
    ]);
    // One row, `[@tag, t, cnt, N]`, or none.
    let want = match live.len() {
        0 => "*1\r\n:0\r\n".to_owned(),
        n => {
            let n = n.to_string();
            format!("\r\n$3\r\ncnt\r\n${}\r\n{n}\r\n", n.len())
        }
    };
    assert!(
        agg.starts_with('*') && agg.ends_with(&want),
        "{ctx}: FT.AGGREGATE must count {}: {agg:?}",
        live.len()
    );
}

/// One route out of the keyspace: a name, and the commands that take `KEY`.
type Route = (&'static str, &'static [&'static [&'static str]]);

const ROUTES: &[Route] = &[
    ("DEL", &[&["DEL", "KEY"]]),
    ("UNLINK", &[&["UNLINK", "KEY"]]),
    ("DEL in MULTI", &[&["MULTI"], &["DEL", "KEY"], &["EXEC"]]),
    (
        "DEL in a script",
        &[&["EVAL", "return redis.call('DEL', KEYS[1])", "1", "KEY"]],
    ),
    (
        "HDEL of every field",
        &[&["HDEL", "KEY", "body", "tag", "n", "vec"]],
    ),
    ("SET over the hash", &[&["SET", "KEY", "a string now"]]),
    ("RENAME out of the prefix", &[&["RENAME", "KEY", "{KEY}x"]]),
    ("MOVE to another database", &[&["MOVE", "KEY", "1"]]),
    ("EXPIRE in the past", &[&["EXPIRE", "KEY", "-1"]]),
];

#[test]
fn a_removed_document_leaves_every_result_at_once() {
    for shards in SHARD_COUNTS {
        let dir = common::unique_test_dir(&format!("ft1243-routes-s{shards}"));
        let (guard, mut c) = spawn(&dir, shards, &[]);
        create_index(&mut c);
        // Two documents per route, so each runs on more than one shard.
        let mut live: Vec<String> = (0..ROUTES.len() * 2 + 6)
            .map(|i| format!("d:{i:02}"))
            .collect();
        for k in &live {
            put(&mut c, k);
        }
        assert_live(&mut c, &live, &format!("shards={shards} before"));
        for (name, cmds) in ROUTES {
            for _ in 0..2 {
                let key = live.remove(0);
                for cmd in *cmds {
                    let cmd: Vec<String> = cmd.iter().map(|a| a.replace("KEY", &key)).collect();
                    let cmd: Vec<&str> = cmd
                        .iter()
                        // `KEYS[1]` in the script text is not the placeholder.
                        .map(|a| {
                            if a.starts_with("return") {
                                cmds[0][1]
                            } else {
                                a
                            }
                        })
                        .collect();
                    let r = c.send(&cmd);
                    assert!(!r.starts_with('-'), "{name} {key}: {r:?}");
                }
                assert_live(&mut c, &live, &format!("shards={shards} {name} {key}"));
            }
        }
        // A spanning delete: one command, documents on several shards.
        let (a, b, d) = (live.remove(0), live.remove(0), live.remove(0));
        assert_eq!(c.send(&["DEL", &a, &b, &d]), ":3\r\n");
        assert_live(&mut c, &live, &format!("shards={shards} spanning DEL"));
        // GETDEL refuses a hash, so the document is still there.
        assert!(c.send(&["GETDEL", &live[0]]).starts_with("-WRONGTYPE"));
        assert_live(&mut c, &live, &format!("shards={shards} GETDEL"));
        drop(c);
        drop(guard);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// The search right after the deadline already leaves the documents out: no
/// sweep has to run first, so many more are due than one sweep can reap.
#[test]
fn an_expired_document_leaves_every_result_at_its_deadline() {
    const EXPIRING: usize = 300;
    for shards in SHARD_COUNTS {
        let dir = common::unique_test_dir(&format!("ft1243-ttl-s{shards}"));
        let (guard, mut c) = spawn(&dir, shards, &[]);
        create_index(&mut c);
        let keep: Vec<String> = (0..5).map(|i| format!("d:keep{i}")).collect();
        let gone: Vec<String> = (0..EXPIRING).map(|i| format!("d:gone{i}")).collect();
        for k in keep.iter().chain(&gone) {
            put(&mut c, k);
        }
        let at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_millis() as u64
            + 1_500;
        let at_s = at.to_string();
        let cmds: Vec<[&str; 3]> = gone.iter().map(|k| ["PEXPIREAT", k, &at_s]).collect();
        let cmds: Vec<&[&str]> = cmds.iter().map(|c| &c[..]).collect();
        let r = c.pipeline(&cmds);
        assert_eq!(r.matches(":1\r\n").count(), EXPIRING, "{r:?}");
        let mut all: Vec<String> = keep.iter().chain(&gone).cloned().collect();
        all.sort();
        assert_live(
            &mut c,
            &all,
            &format!("shards={shards} before the deadline"),
        );
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_millis() as u64;
        assert!(now < at, "the deadline passed during setup");
        // Deadlines are judged on the shard's cached clock, as for `GET`; an
        // idle shard refreshes it every 10 ms (`shard::idle_park`).
        std::thread::sleep(Duration::from_millis(at - now + 20));
        assert_live(&mut c, &keep, &format!("shards={shards} at the deadline"));
        drop(c);
        drop(guard);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A key that comes back is a new document: nothing of the old one may match.
#[test]
fn a_recreated_key_keeps_nothing_of_its_old_document() {
    let recreate: [Route; 4] = [
        ("DEL", &[&["DEL", "d:1"]]),
        ("DEL in MULTI", &[&["MULTI"], &["DEL", "d:1"], &["EXEC"]]),
        ("SET then DEL", &[&["SET", "d:1", "x"], &["DEL", "d:1"]]),
        ("expiry", &[&["PEXPIRE", "d:1", "20"]]),
    ];
    for shards in SHARD_COUNTS {
        let dir = common::unique_test_dir(&format!("ft1243-again-s{shards}"));
        let (guard, mut c) = spawn(&dir, shards, &[]);
        create_index(&mut c);
        for (name, cmds) in recreate {
            put(&mut c, "d:1");
            for cmd in cmds {
                let r = c.send(cmd);
                assert!(!r.starts_with('-'), "{name}: {r:?}");
            }
            if name == "expiry" {
                // No search in between: the HSET itself meets the dead key.
                std::thread::sleep(Duration::from_millis(45));
            }
            assert_eq!(c.send(&["HSET", "d:1", "tag", "fresh"]), ":1\r\n", "{name}");
            let ctx = format!("shards={shards} {name}");
            for old in ["@body:common", "@tag:{t}", "@n:[7 7]"] {
                let (n, keys) = hits(&c.send(&["FT.SEARCH", "idx", old]));
                assert_eq!((n, keys), (0, vec![]), "{ctx}: {old}");
            }
            let knn = [
                "FT.SEARCH",
                "idx",
                "*=>[KNN 9 @vec $q]",
                "PARAMS",
                "2",
                "q",
                VEC,
            ];
            assert_eq!(hits(&c.send(&knn)), (0, vec![]), "{ctx}: KNN");
            let (n, keys) = hits(&c.send(&["FT.SEARCH", "idx", "@tag:{fresh}"]));
            assert_eq!(
                (n, keys),
                (1, vec!["d:1".to_owned()]),
                "{ctx}: new document"
            );
            assert_eq!(c.send(&["DEL", "d:1"]), ":1\r\n");
        }
        drop(c);
        drop(guard);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Eviction drops keys no command names: results follow the keyspace.
#[test]
fn an_evicted_document_leaves_every_result() {
    for shards in SHARD_COUNTS {
        let dir = common::unique_test_dir(&format!("ft1243-evict-s{shards}"));
        let (guard, mut c) = spawn(&dir, shards, &["--disk-offload", "disable"]);
        create_index(&mut c);
        for i in 0..200 {
            put(&mut c, &format!("d:{i}"));
        }
        assert!(
            c.send(&["CONFIG", "SET", "maxmemory-policy", "allkeys-random"])
                .starts_with("+OK")
        );
        assert!(
            c.send(&["CONFIG", "SET", "maxmemory", "1"])
                .starts_with("+OK")
        );
        let started = Instant::now();
        let live = loop {
            let mut live: Vec<String> = (0..200).map(|i| format!("d:{i}")).collect();
            live.retain(|k| c.send(&["EXISTS", k]) == ":1\r\n");
            if live.len() < 200 {
                break live;
            }
            assert!(
                started.elapsed() < Duration::from_secs(20),
                "nothing evicted"
            );
            std::thread::sleep(Duration::from_millis(50));
        };
        let _ = c.send(&["CONFIG", "SET", "maxmemory", "0"]);
        let mut live: Vec<String> = live
            .into_iter()
            .filter(|k| c.send(&["EXISTS", k]) == ":1\r\n")
            .collect();
        live.sort();
        assert_live(&mut c, &live, &format!("shards={shards} eviction"));
        drop(c);
        drop(guard);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A hash spilled to the cold tier left RAM, not the keyspace: it stays
/// searchable, and leaves the results when it is deleted or expires there.
#[test]
fn a_spilled_document_stays_until_it_is_deleted_or_expires() {
    for shards in SHARD_COUNTS {
        let dir = common::unique_test_dir(&format!("ft1243-spill-s{shards}"));
        let (guard, mut c) = spawn(&dir, shards, &["--disk-offload", "enable"]);
        create_index(&mut c);
        let pad = "x".repeat(4096);
        let all: Vec<String> = (0..200).map(|i| format!("d:{i}")).collect();
        for k in &all {
            let r = c.send(&[
                "HSET",
                k,
                "body",
                "common words",
                "tag",
                "t",
                "n",
                "7",
                "vec",
                VEC,
                "pad",
                &pad,
            ]);
            assert_eq!(r, ":5\r\n", "HSET {k}");
        }
        let (gone, rest) = all.split_at(40);
        let deadline = Instant::now() + Duration::from_secs(4);
        for k in &gone[..20] {
            assert_eq!(c.send(&["PEXPIRE", k, "4000"]), ":1\r\n");
        }
        let policy = ["CONFIG", "SET", "maxmemory-policy", "allkeys-lru"];
        assert!(c.send(&policy).starts_with("+OK"));
        assert!(
            c.send(&["CONFIG", "SET", "maxmemory", "1"])
                .starts_with("+OK")
        );
        // Written to disk, and not one key lost: spilled, not evicted.
        let spilled = |c: &mut common::Conn| {
            let info = c.send(&["INFO"]);
            let line = info
                .lines()
                .find(|l| l.starts_with("spill_batches_flushed:"));
            line.is_some_and(|l| !l.trim_end().ends_with(":0"))
        };
        while !spilled(&mut c) {
            assert!(Instant::now() < deadline, "nothing spilled");
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(c.send(&["DBSIZE"]), ":200\r\n");
        let _ = c.send(&["CONFIG", "SET", "maxmemory", "0"]);
        let mut want: Vec<String> = all.clone();
        want.sort();
        assert!(
            Instant::now() < deadline,
            "the deadline passed during setup"
        );
        assert_live(&mut c, &want, &format!("shards={shards} spilled"));

        for k in &gone[20..] {
            assert_eq!(c.send(&["DEL", k]), ":1\r\n", "DEL {k}");
        }
        // Overwritten while only the cold tier holds the hash.
        let (strings, rest) = rest.split_at(20);
        for k in strings {
            assert_eq!(c.send(&["SET", k, "now a string"]), "+OK\r\n", "SET {k}");
        }
        let left = deadline.saturating_duration_since(Instant::now());
        std::thread::sleep(left + Duration::from_millis(50));
        let mut want = rest.to_vec();
        want.sort();
        assert_live(
            &mut c,
            &want,
            &format!("shards={shards} spilled, then gone"),
        );
        drop(c);
        drop(guard);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
