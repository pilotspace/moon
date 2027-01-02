//! What agent libraries (RedisVL, LangChain, Mem0) need from `FT.*`, over the
//! wire and at every shard count: document fields and order in the reply, the
//! RESP3 shapes, an index over documents that already exist, and a schema that
//! reads back as it was declared.
//!
//! `scripts/agent-libs/run.sh` runs the libraries themselves; this file pins
//! the wire behaviour they rely on without needing Python.
//!
//! Pin the binary: `MOON_BIN=<moon> cargo test --test ft_agent_library_replies`.
#![cfg(feature = "text-index")]

mod common;

use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

const SHARD_COUNTS: [usize; 2] = [1, 4];
/// 16 ASCII bytes: one FLOAT32 DIM 4 vector.
const QUERY_VEC: &str = "000A000A000A000A";

/// Document `i`'s vector. The first 78 are in order of distance from
/// [`QUERY_VEC`], each step far above the precision reranking keeps.
fn nth_vector(i: usize) -> String {
    let step = |n: usize| char::from(b'0' + n as u8);
    format!("00{}A00{}A000A000A", step(i % 78), step(i / 78))
}

fn start(dir: &Path, shards: usize, aof: &str) -> (common::ServerGuard, common::Conn) {
    std::fs::create_dir_all(dir).expect("create test dir");
    let bin = common::find_moon_binary();
    let (guard, port) = common::spawn_listening_guarded(|port| {
        Command::new(&bin)
            .args(["--port", &port.to_string()])
            .args(["--dir", &dir.to_string_lossy()])
            .args(["--shards", &shards.to_string()])
            .args(["--appendonly", aof, "--appendfsync", "always"])
            .args(["--save", "", "--disk-free-min-pct", "0"])
            .stdout(common::server_stderr(dir))
            .stderr(common::server_stderr(dir))
            .spawn()
            .expect("spawn moon")
    });
    (guard, common::Conn::open(port))
}

/// Run `body` on a fresh server at each shard count.
fn at_every_shard_count(tag: &str, body: impl Fn(&mut common::Conn, usize)) {
    for shards in SHARD_COUNTS {
        let dir = common::unique_test_dir(&format!("agentlib-{tag}-s{shards}"));
        let (guard, mut c) = start(&dir, shards, "no");
        body(&mut c, shards);
        drop(c);
        drop(guard);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

const SCHEMA: &str = "user TAG n NUMERIC SORTABLE vec VECTOR FLAT 6 TYPE FLOAT32 DIM 4 \
                      DISTANCE_METRIC L2 note TEXT WEIGHT 1 label TAG SEPARATOR ; CASESENSITIVE";

fn create(c: &mut common::Conn) {
    let mut cmd: Vec<&str> = "FT.CREATE idx ON HASH PREFIX 1 d: SCORE 1.0 SCHEMA"
        .split(' ')
        .collect();
    cmd.extend(SCHEMA.split_whitespace());
    assert_eq!(c.send(&cmd), "+OK\r\n");
}

/// `d:<i>` is the `i`-th nearest; `n` counts the other way.
fn seed(c: &mut common::Conn, docs: usize) {
    for i in 0..docs {
        let (key, n, vec) = (format!("d:{i}"), (docs - i).to_string(), nth_vector(i));
        let user = ["41", "42"][i % 2];
        let note = ["good morning", "good night"][i % 2];
        let r = c.send(&[
            "HSET", &key, "user", user, "n", &n, "vec", &vec, "note", note, "label", "A;b",
        ]);
        assert!(r.starts_with(':'), "HSET {key}: {r:?}");
    }
}

/// A reply's payload lines, without the RESP framing.
fn words(reply: &str) -> Vec<&str> {
    reply
        .split("\r\n")
        .filter(|l| !l.is_empty() && !l.starts_with(['*', '$', '%']))
        .collect()
}

fn search<'a>(query: &'a str, rest: &'a str) -> Vec<&'a str> {
    let mut cmd = vec!["FT.SEARCH", "idx", query];
    cmd.extend(rest.split_whitespace());
    cmd
}

#[test]
fn replies_hold_the_fields_order_and_distance_asked_for() {
    at_every_shard_count("fields", |c, shards| {
        create(c);
        seed(c, 9);
        let knn = "(@user:{42})=>[KNN 3 @vec $q AS dist]";
        let params = format!("PARAMS 2 q {QUERY_VEC}");
        let cases: &[(&str, String, &[&str])] = &[
            // A numeric-looking TAG value is a tag; the missing field is left out.
            (
                knn,
                format!("{params} RETURN 2 user gone SORTBY dist LIMIT 0 2"),
                &[":3", "d:1", "user", "42", "d:3", "user", "42"],
            ),
            // The nearest three, in another order, cut after sorting.
            (
                knn,
                format!("RETURN 1 n SORTBY n ASC LIMIT 1 2 params 2 q {QUERY_VEC}"),
                &[":3", "d:3", "n", "6", "d:1", "n", "8"],
            ),
            (
                knn,
                format!("{params} NOCONTENT SORTBY dist DESC"),
                &[":3", "d:5", "d:3", "d:1"],
            ),
            // `n` reaches 9 with 10 absent: numeric order, newest first.
            (
                "@note:(morning | nothing)",
                "RETURN 3 n AS age SORTBY n DESC LIMIT 0 2".into(),
                &[":5", "d:0", "age", "9", "d:2", "age", "7"],
            ),
            (
                "-@user:{42} @n:[(1 5]",
                "NOCONTENT SORTBY n".into(),
                &[":2", "d:6", "d:4"],
            ),
            ("@label:{A}", "LIMIT 0 0".into(), &[":9"]),
            ("@label:{a}", "LIMIT 0 0".into(), &[":0"]),
        ];
        for (query, rest, want) in cases {
            let got = c.send(&search(query, rest));
            assert_eq!(words(&got), *want, "shards={shards}: {query} {rest}");
        }
        // Without RETURN a document comes whole.
        let got = c.send(&search("@n:[9 9]", "LIMIT 0 1"));
        for field in ["d:0", "user", "41", "note", "good morning", "label", "A;b"] {
            assert!(words(&got).contains(&field), "shards={shards}: {got:?}");
        }
        // A clause that cannot be read is an error, not ignored.
        for bad in ["RETURN 3 n", "SORTBY", "RETURN x"] {
            let got = c.send(&search("*", bad));
            assert!(got.starts_with("-ERR"), "{bad}: {got:?}");
        }
    });
}

#[test]
fn a_vector_range_keeps_what_is_inside_the_radius() {
    at_every_shard_count("range", |c, shards| {
        create(c);
        seed(c, 12);
        let params = format!("PARAMS 2 q {QUERY_VEC}");
        let all = c.send(&search(
            "*=>[KNN 12 @vec $q AS d]",
            &format!("{params} RETURN 1 d SORTBY d"),
        ));
        let all = words(&all);
        // [":12", key, "d", distance, …]: the sixth distance is the radius.
        let radius = all[3 + 5 * 3];
        let query =
            format!("@vec:[VECTOR_RANGE {radius} $q]=>{{$YIELD_DISTANCE_AS: d}} (@user:{{41}})");
        let got = c.send(&search(
            &query,
            &format!("{params} RETURN 1 user SORTBY d LIMIT 0 10"),
        ));
        assert_eq!(
            words(&got),
            [
                ":3", "d:0", "user", "41", "d:2", "user", "41", "d:4", "user", "41"
            ],
            "shards={shards}"
        );
    });
}

/// redis-py 8 speaks RESP3 by default and reads these as maps.
#[test]
fn resp3_answers_are_maps() {
    at_every_shard_count("resp3", |c, shards| {
        create(c);
        seed(c, 3);
        assert!(c.send(&["HELLO", "3"]).starts_with('%'));
        let got = c.send(&search("@user:{42}", "RETURN 1 n SORTBY n"));
        assert!(got.starts_with("%5\r\n"), "shards={shards}: {got:?}");
        let want = "$13\r\ntotal_results\r\n:1\r\n$7\r\nresults\r\n*1\r\n%3\r\n$2\r\nid\r\n\
                    $3\r\nd:1\r\n$16\r\nextra_attributes\r\n%1\r\n$1\r\nn\r\n$1\r\n2\r\n";
        assert!(got.contains(want), "shards={shards}: {got:?}");
        let info = c.send(&["FT.INFO", "idx"]);
        assert!(info.starts_with('%'), "shards={shards}: {info:?}");
        let want = "$5\r\nlabel\r\n$4\r\ntype\r\n$3\r\nTAG\r\n$9\r\nSEPARATOR\r\n$1\r\n;\r\n\
                    $5\r\nflags\r\n*1\r\n$13\r\nCASESENSITIVE\r\n";
        assert!(info.contains(want), "shards={shards}: {info:?}");
    });
}

/// Mem0 re-creates its index every time it opens and keeps the documents.
#[test]
fn an_index_covers_documents_older_than_itself() {
    at_every_shard_count("older", |c, shards| {
        seed(c, 30);
        assert!(c.send(&["HSET", "other:1", "user", "42"]).starts_with(':'));
        assert!(c.send(&["SET", "d:text", "not a hash"]).starts_with('+'));
        for round in 0..2 {
            create(c);
            let got = c.send(&search("@user:{42}", "LIMIT 0 0"));
            assert_eq!(got, "*1\r\n:15\r\n", "shards={shards} round={round}");
            let knn = c.send(&search(
                "(@user:{42})=>[KNN 2 @vec $q AS d]",
                &format!("PARAMS 2 q {QUERY_VEC} NOCONTENT"),
            ));
            assert_eq!(words(&knn), [":2", "d:1", "d:3"], "shards={shards}");
            // redis-py before 6 sends the empty word.
            assert_eq!(c.send(&["FT.DROPINDEX", "idx", ""]), "+OK\r\n");
        }
        assert_eq!(c.send(&["EXISTS", "d:1"]), ":1\r\n", "documents stay");
    });
}

/// Documents written right behind `FT.CREATE`, in the same pipeline, are met by
/// their own write and by the walk over older documents. Each has one row, and
/// a partial write to an older document does not hide its other fields.
#[test]
fn a_write_during_the_walk_is_indexed_once() {
    for shards in SHARD_COUNTS {
        let dir = common::unique_test_dir(&format!("agentlib-race-s{shards}"));
        let (guard, mut conn) = start(&dir, shards, "yes");
        let c = &mut conn;
        let create = "FT.CREATE idx ON HASH PREFIX 1 d: SCHEMA user TAG vec VECTOR HNSW 6 TYPE \
                      FLOAT32 DIM 4 DISTANCE_METRIC L2";
        let create: Vec<&str> = create.split_whitespace().collect();
        assert!(c.send(&["HSET", "d:old", "user", "42"]).starts_with(':'));
        let docs: Vec<(String, String)> = (0..700)
            .map(|i| (format!("d:{i}"), nth_vector(i)))
            .collect();
        let writes: Vec<[&str; 6]> = docs
            .iter()
            .map(|(k, v)| ["HSET", k, "user", "41", "vec", v])
            .collect();
        let mut batch: Vec<&[&str]> = vec![&create, &["HSET", "d:old", "vec", QUERY_VEC]];
        batch.extend(writes.iter().map(|w| &w[..]));
        assert!(!c.pipeline(&batch).contains('-'), "shards={shards}");
        let deadline = Instant::now() + Duration::from_secs(10);
        while info_words(c, "indexing")[1] != ":0" {
            assert!(Instant::now() < deadline, "still indexing");
        }
        let old = c.send(&search(
            "@user:{42}=>[KNN 2 @vec $q AS d]",
            &format!("PARAMS 2 q {QUERY_VEC} NOCONTENT"),
        ));
        assert_eq!(words(&old), [":1", "d:old"], "shards={shards}");
        assert_eq!(info_words(c, "num_docs")[1], ":701", "shards={shards}");
        // FT.COMPACT, which writes the row count out, acts on one shard only.
        if shards == 1 {
            assert!(c.send(&["FT.COMPACT", "idx"]).starts_with('+'));
            let deadline = Instant::now() + Duration::from_secs(10);
            let rows = loop {
                if let Some(rows) = rows_ever(&dir) {
                    break rows;
                }
                assert!(Instant::now() < deadline, "no manifest");
                std::thread::sleep(Duration::from_millis(50));
            };
            assert_eq!(rows, 701, "rows ever made");
        }
        drop(conn);
        drop(guard);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// How many vector rows shard 0's index has made, deleted ones included.
fn rows_ever(dir: &Path) -> Option<u64> {
    let index = std::fs::read_dir(dir.join("shard-0"))
        .ok()?
        .flatten()
        .find(|e| e.file_name().to_string_lossy().starts_with("idx-"))?;
    let manifest = std::fs::read_to_string(index.path().join("manifest.json")).ok()?;
    let (_, rest) = manifest.split_once("\"next_global_id\":")?;
    rest.split(',').next()?.trim().parse().ok()
}

fn info_words(c: &mut common::Conn, from: &str) -> Vec<String> {
    let reply = c.send(&["FT.INFO", "idx"]);
    let all = words(&reply);
    let at = all.iter().position(|w| *w == from).expect("key in FT.INFO");
    all[at..].iter().map(|w| (*w).to_owned()).collect()
}

/// RedisVL compares the schema it finds with the one it wants, in order, and
/// refuses a cache whose index differs.
#[test]
fn the_declared_schema_survives_a_restart() {
    let want: Vec<&str> = "attributes \
        identifier user attribute user type TAG SEPARATOR , \
        identifier n attribute n type NUMERIC SORTABLE \
        identifier vec attribute vec type VECTOR algorithm FLAT data_type FLOAT32 \
        dim :4 distance_metric L2 \
        identifier note attribute note type TEXT WEIGHT 1 \
        identifier label attribute label type TAG SEPARATOR ; CASESENSITIVE"
        .split_whitespace()
        .collect();
    for shards in SHARD_COUNTS {
        let dir = common::unique_test_dir(&format!("agentlib-schema-s{shards}"));
        let (mut guard, mut c) = start(&dir, shards, "yes");
        create(&mut c);
        seed(&mut c, 5);
        assert_eq!(info_words(&mut c, "attributes"), want, "shards={shards}");
        drop(c);
        guard.kill_now();
        let (guard, mut c) = start(&dir, shards, "yes");
        let deadline = Instant::now() + Duration::from_secs(20);
        // PING answers before the last shard has its indexes back.
        loop {
            let info = c.send(&["FT.INFO", "idx"]);
            if !info.starts_with('-') && !info.contains("shards_missing_index") {
                break;
            }
            assert!(Instant::now() < deadline, "still loading: {info}");
            std::thread::sleep(Duration::from_millis(50));
        }
        let back = info_words(&mut c, "attributes");
        assert_eq!(back, want, "after restart, shards={shards}");
        let prefixes = info_words(&mut c, "prefixes");
        assert_eq!(prefixes[1], "d:");
        let got = c.send(&search(
            "(@user:{42})=>[KNN 2 @vec $q AS d]",
            &format!("PARAMS 2 q {QUERY_VEC} RETURN 1 n SORTBY d"),
        ));
        assert_eq!(words(&got), [":2", "d:1", "n", "4", "d:3", "n", "2"]);
        drop(c);
        drop(guard);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A filter's ids span the index while a graph numbers its own nodes: every
/// segment after the first answered documents outside the filter.
#[test]
fn a_filter_holds_in_every_compacted_segment() {
    at_every_shard_count("segments", |c, shards| {
        let cmd = "FT.CREATE idx ON HASH PREFIX 1 d: SCHEMA user TAG n NUMERIC vec VECTOR HNSW 8 \
                   TYPE FLOAT32 DIM 4 DISTANCE_METRIC L2 COMPACT_THRESHOLD 100";
        let cmd: Vec<&str> = cmd.split_whitespace().collect();
        assert_eq!(c.send(&cmd), "+OK\r\n");
        // Nearest documents last, so they are in a later segment.
        for i in (0..900).rev() {
            let (key, n, vec) = (format!("d:{i}"), i.to_string(), nth_vector(i));
            let user = ["41", "42", "43"][i % 3];
            let r = c.send(&["HSET", &key, "user", user, "n", &n, "vec", &vec]);
            assert!(r.starts_with(':'), "{r:?}");
        }
        assert!(c.send(&["FT.COMPACT", "idx"]).starts_with('+'));
        for (filter, keep) in [
            ("@user:{42}", (|n| n % 3 == 1) as fn(usize) -> bool),
            ("@n:[500 700]", |n| (500..=700).contains(&n)),
            ("-@user:{42}", |n| n % 3 != 1),
        ] {
            let got = c.send(&search(
                &format!("{filter}=>[KNN 10 @vec $q AS d]"),
                &format!("PARAMS 2 q {QUERY_VEC} NOCONTENT"),
            ));
            let keys: Vec<usize> = words(&got)
                .iter()
                .filter_map(|w| w.strip_prefix("d:")?.parse().ok())
                .collect();
            assert_eq!(keys.len(), 10, "shards={shards} {filter}: {got:?}");
            assert!(
                keys.iter().all(|&n| keep(n)),
                "shards={shards} {filter}: {keys:?}"
            );
        }
    });
}
