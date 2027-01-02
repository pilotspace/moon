//! SPARSE fields are indexed, and a SPARSE clause is answered from them.
//!
//! No write path filled the sparse index, so a sparse search found nothing and
//! a fused one ranked by the dense vector alone. At `--shards 4` the clause was
//! dropped, and `* SPARSE …` was an error.
//!
//! Each step below changes some documents, here and in a model of them, and
//! then compares every query shape with the ranking the model gives, at
//! `--shards 1` and `4`.
//!
//! Red on `5eadc212`: the first step.
//!
//! Pin the binary: `MOON_BIN=<moon> cargo test --test ft_sparse_search`.
#![cfg(feature = "text-index")]

mod common;

use std::collections::BTreeMap;
use std::process::Command;
use std::time::Duration;

/// `32 + n` as a little-endian f32. ASCII for `n < 32`, so it can be sent as
/// text.
fn f32_le(n: usize) -> String {
    assert!(n < 32);
    String::from_utf8((32.0 + n as f32).to_le_bytes().to_vec()).expect("ascii")
}

/// A sparse vector: weight `32 + n` in dimension 5, and a constant in 9.
fn sparse(n: usize) -> String {
    format!("\x05\0\0\0{}\x09\0\0\0{}", f32_le(n), f32_le(0))
}

#[derive(Clone, Default)]
struct Doc {
    dense: Option<usize>,
    sparse: Option<usize>,
    tag: &'static str,
}

type Model = BTreeMap<String, Doc>;

fn spawn(dir: &std::path::Path, shards: usize) -> (common::ServerGuard, common::Conn, u16) {
    std::fs::create_dir_all(dir).expect("create test dir");
    let bin = common::find_moon_binary();
    let (guard, port) = common::spawn_listening_guarded(|port| {
        Command::new(&bin)
            .args(["--port", &port.to_string()])
            .args(["--dir", &dir.to_string_lossy()])
            .args(["--shards", &shards.to_string()])
            .args(["--appendonly", "yes", "--appendfsync", "always"])
            .args(["--disk-free-min-pct", "0"])
            .stdout(common::server_stderr(dir))
            .stderr(common::server_stderr(dir))
            .spawn()
            .expect("spawn moon")
    });
    let mut c = common::Conn::open(port);
    while c.send(&["FT._LIST"]).starts_with("-LOADING") {
        std::thread::sleep(Duration::from_millis(20));
    }
    (guard, c, port)
}

fn create_index(c: &mut common::Conn, name: &str) {
    let mut cmd = vec!["FT.CREATE", name, "ON", "HASH", "PREFIX", "1", "d:"];
    cmd.extend(["SCHEMA", "body", "TEXT", "tag", "TAG", "vec", "VECTOR"]);
    cmd.extend(["HNSW", "6", "TYPE", "FLOAT32", "DIM", "1"]);
    cmd.extend(["DISTANCE_METRIC", "L2", "sp", "SPARSE", "DIM", "100"]);
    assert_eq!(c.send(&cmd), "+OK\r\n");
}

fn put(c: &mut common::Conn, model: &mut Model, key: &str, doc: Doc) {
    let (dense, sp) = (doc.dense.map(f32_le), doc.sparse.map(sparse));
    let mut cmd = vec!["HSET", key, "body", "word", "tag", doc.tag];
    if let Some(v) = &dense {
        cmd.extend(["vec", v]);
    }
    if let Some(v) = &sp {
        cmd.extend(["sp", v]);
    }
    let r = c.send(&cmd);
    assert!(r.starts_with(':'), "{r:?}");
    model.insert(key.to_owned(), doc);
}

/// 30 documents; some have no dense vector, some no sparse one.
fn fill(c: &mut common::Conn, model: &mut Model) {
    for i in 0..30 {
        let doc = Doc {
            dense: (i % 5 != 0).then_some(i),
            sparse: (i % 7 != 0).then_some(i * 11 % 31),
            tag: if i % 2 == 0 { "even" } else { "odd" },
        };
        put(c, model, &format!("d:{i}"), doc);
    }
}

/// The keys of a stream, best first. A higher score is better.
fn ranked(model: &Model, k: usize, score: impl Fn(&Doc) -> Option<f64>) -> Vec<String> {
    let mut all: Vec<(f64, &String)> = model
        .iter()
        .filter_map(|(key, d)| Some((score(d)?, key)))
        .collect();
    all.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(b.1)));
    all.into_iter()
        .take(k)
        .map(|(_, key)| key.clone())
        .collect()
}

fn rrf(streams: [&[String]; 2], k: usize) -> Vec<String> {
    let mut scores: BTreeMap<&String, f32> = BTreeMap::new();
    for stream in streams {
        for (rank, key) in stream.iter().enumerate() {
            *scores.entry(key).or_default() += 1.0 / (61.0 + rank as f32);
        }
    }
    let mut all: Vec<_> = scores.into_iter().collect();
    all.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(b.0)));
    all.into_iter()
        .take(k)
        .map(|(key, _)| key.clone())
        .collect()
}

fn search(c: &mut common::Conn, query: &str, extra: &[&str]) -> Vec<String> {
    let (q, sq) = (f32_le(0), sparse(0));
    let mut cmd = vec!["FT.SEARCH", "idx", query];
    cmd.extend(extra);
    cmd.extend(["PARAMS", "4", "q", &q, "sq", &sq]);
    let r = c.send(&cmd);
    assert!(r.starts_with('*'), "{query} {extra:?}: {r:?}");
    r.split("\r\n")
        .filter(|l| l.starts_with("d:"))
        .map(str::to_owned)
        .collect()
}

const SPARSE: [&str; 3] = ["SPARSE", "@sp", "$sq"];

/// Every query shape against the model.
fn check(c: &mut common::Conn, model: &Model, ctx: &str) {
    let dot = |d: &Doc| d.sparse.map(|n| 32.0 * (32.0 + n as f64));
    let near = |d: &Doc| d.dense.map(|n| -(n as f64));
    let sparse10 = ranked(model, 10, dot);
    assert_eq!(search(c, "*", &SPARSE), sparse10, "{ctx}: sparse alone");

    for k in [5, 99] {
        let want = rrf([&ranked(model, k, near), &ranked(model, k, dot)], k);
        let query = format!("*=>[KNN {k} @vec $q]");
        assert_eq!(search(c, &query, &SPARSE), want, "{ctx}: {query}");
    }

    // A prefilter needs the document's dense vector (`sparse_query`).
    let odd = |d: &Doc| d.tag == "odd" && d.dense.is_some();
    let dot_odd = |d: &Doc| dot(d).filter(|_| odd(d));
    let want = ranked(model, 10, dot_odd);
    assert_eq!(search(c, "@tag:{odd}", &SPARSE), want, "{ctx}: filtered");
    let near_odd = |d: &Doc| near(d).filter(|_| odd(d));
    let want = rrf([&ranked(model, 6, near_odd), &ranked(model, 6, dot_odd)], 6);
    let got = search(c, "@tag:{odd}=>[KNN 6 @vec $q]", &SPARSE);
    assert_eq!(got, want, "{ctx}: fused and filtered");

    // Three streams, of which only the sparse one counts.
    let mut hybrid = vec!["HYBRID", "VECTOR", "@vec", "$q"];
    hybrid.extend(SPARSE);
    hybrid.extend([
        "FUSION", "RRF", "WEIGHTS", "0", "0", "1", "LIMIT", "0", "10",
    ]);
    assert_eq!(search(c, "word", &hybrid), sparse10, "{ctx}: HYBRID");
}

fn edit(model: &mut Model, key: &str, f: impl FnOnce(&mut Doc)) {
    f(model.get_mut(key).expect("a document"));
}

#[test]
fn sparse_search_follows_the_hashes() {
    for shards in [1, 4] {
        let dir = common::unique_test_dir(&format!("ft-sparse-s{shards}"));
        let (mut guard, mut c, _) = spawn(&dir, shards);
        let mut m = Model::new();
        create_index(&mut c, "idx");
        fill(&mut c, &mut m);
        check(&mut c, &m, &format!("shards={shards} filled"));

        let steps: [(&str, Vec<&str>); 9] = [
            ("another field", vec!["HSET", "d:1", "x", "1"]),
            ("DEL", vec!["DEL", "d:3"]),
            ("HDEL sparse", vec!["HDEL", "d:4", "sp"]),
            ("HDEL dense", vec!["HDEL", "d:8", "vec"]),
            ("not a sparse vector", vec!["HSET", "d:9", "sp", "junk"]),
            ("overwritten", vec!["SET", "d:11", "string"]),
            ("RENAME", vec!["RENAME", "d:12", "d:112"]),
            (
                "script",
                vec![
                    "EVAL",
                    "return redis.call('HDEL',KEYS[1],'sp')",
                    "1",
                    "d:13",
                ],
            ),
            ("expired", vec!["PEXPIRE", "d:16", "1"]),
        ];
        for (name, cmd) in steps {
            let r = c.send(&cmd);
            if name == "RENAME" && r.starts_with('-') {
                continue; // the two keys are on different shards
            }
            assert!(!r.starts_with('-'), "{name}: {r:?}");
            match name {
                "DEL" => drop(m.remove("d:3")),
                "HDEL sparse" => edit(&mut m, "d:4", |d| d.sparse = None),
                "HDEL dense" => edit(&mut m, "d:8", |d| d.dense = None),
                "not a sparse vector" => edit(&mut m, "d:9", |d| d.sparse = None),
                "overwritten" => drop(m.remove("d:11")),
                "RENAME" => {
                    let doc = m.remove("d:12").expect("a document");
                    m.insert("d:112".to_owned(), doc);
                }
                "script" => edit(&mut m, "d:13", |d| d.sparse = None),
                "expired" => {
                    std::thread::sleep(Duration::from_millis(20));
                    m.remove("d:16");
                }
                _ => {}
            }
            check(&mut c, &m, &format!("shards={shards} {name}"));
        }
        // Replaced, alone and with everything else.
        assert_eq!(c.send(&["HSET", "d:2", "sp", &sparse(31)]), ":0\r\n");
        edit(&mut m, "d:2", |d| d.sparse = Some(31));
        let doc = Doc {
            dense: Some(30),
            sparse: Some(30),
            tag: "odd",
        };
        put(&mut c, &mut m, "d:3", doc);
        check(&mut c, &m, &format!("shards={shards} replaced"));

        // A JSON document in the place of a hash is not in an index of hashes.
        assert_eq!(c.send(&["JSON.SET", "{d:8}", "$", "{}"]), "+OK\r\n");
        assert_eq!(c.send(&["COPY", "{d:8}", "d:8", "REPLACE"]), ":1\r\n");
        assert!(m.remove("d:8").is_some_and(|d| d.sparse.is_some()));
        check(&mut c, &m, &format!("shards={shards} now JSON"));

        common::sigkill(guard.as_mut());
        drop((c, guard));
        let (mut guard, mut c, _) = spawn(&dir, shards);
        check(&mut c, &m, &format!("shards={shards} after a crash"));

        // An index made over documents that exist.
        assert_eq!(c.send(&["FT.DROPINDEX", "idx"]), "+OK\r\n");
        create_index(&mut c, "idx");
        check(&mut c, &m, &format!("shards={shards} created later"));

        assert_eq!(c.send(&["FLUSHALL"]), "+OK\r\n");
        m.clear();
        check(&mut c, &m, &format!("shards={shards} flushed"));
        fill(&mut c, &mut m);
        check(&mut c, &m, &format!("shards={shards} filled again"));
        guard.kill_now();
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[test]
fn the_clauses_around_a_sparse_search_apply() {
    for shards in [1, 4] {
        let dir = common::unique_test_dir(&format!("ft-sparse-clauses-s{shards}"));
        let (guard, mut c, _) = spawn(&dir, shards);
        let mut m = Model::new();
        create_index(&mut c, "idx");
        fill(&mut c, &mut m);
        for query in ["*", "*=>[KNN 10 @vec $q]"] {
            let all = search(&mut c, query, &SPARSE);
            let page = [&SPARSE[..], &["LIMIT", "3", "4"]].concat();
            assert_eq!(search(&mut c, query, &page), all[3..7], "{query}: LIMIT");
            let session = [&SPARSE[..], &["SESSION", query]].concat();
            assert_eq!(search(&mut c, query, &session), all, "{query}: SESSION");
            let again = search(&mut c, query, &session);
            assert!(again.is_empty(), "{query}: seen before: {again:?}");
        }
        // Dot products run from 1,088 (weight 32) up; RANGE is the least.
        let range = [&SPARSE[..], &["RANGE", "2900"]].concat();
        let want = ranked(&m, 10, |d| {
            let dot = 32.0 * (32.0 + d.sparse? as f64) + 1024.0;
            (dot >= 2900.0).then_some(dot)
        });
        assert!((1..10).contains(&want.len()), "{want:?}");
        assert_eq!(search(&mut c, "*", &range), want, "RANGE");

        for (query, extra, error) in [
            ("*", ["SPARSE", "@nope", "$sq"], "sparse field not defined"),
            ("*", ["SPARSE", "@sp", "$nope"], "sparse query parameter"),
            ("free text", SPARSE, "invalid FILTER"),
        ] {
            let mut cmd = vec!["FT.SEARCH", "idx", query];
            cmd.extend(extra);
            let sq = sparse(0);
            cmd.extend(["PARAMS", "2", "sq", &sq]);
            let r = c.send(&cmd);
            assert!(
                r.starts_with("-ERR") && r.contains(error),
                "{extra:?}: {r:?}"
            );
        }
        // A name the saved definition could not hold.
        let long = "x".repeat(65_536);
        let r = c.send(&[
            "FT.CREATE",
            "long",
            "ON",
            "HASH",
            "SCHEMA",
            &long,
            "SPARSE",
            "vec",
            "VECTOR",
            "FLAT",
            "6",
            "TYPE",
            "FLOAT32",
            "DIM",
            "4",
            "DISTANCE_METRIC",
            "L2",
        ]);
        assert!(r.contains("field name is too long"), "{r:?}");
        // An aborted transaction leaves the sparse vector it found.
        // It can only write documents of the connection's own shard.
        let written = m.keys().filter(|key| {
            assert_eq!(c.send(&["TXN", "BEGIN"]), "+OK\r\n");
            let r = c.send(&["HSET", key, "sp", &sparse(31)]);
            assert_eq!(c.send(&["TXN", "ABORT"]), "+OK\r\n");
            r == ":0\r\n"
        });
        assert!(written.count() > 0, "no transaction wrote anything");
        check(&mut c, &m, &format!("shards={shards} aborted"));
        drop((c, guard));
        let _ = std::fs::remove_dir_all(&dir);
    }
}

// Only the monoio build replicates.
#[cfg(feature = "runtime-monoio")]
#[test]
fn a_replica_answers_sparse_searches() {
    let dir = common::unique_test_dir("ft-sparse-replica");
    let (master_guard, mut master, port) = spawn(&dir.join("m"), 1);
    let (replica_guard, mut replica, _) = spawn(&dir.join("r"), 1);
    let mut m = Model::new();
    create_index(&mut master, "idx");
    fill(&mut master, &mut m);
    let port = port.to_string();
    assert_eq!(replica.send(&["REPLICAOF", "127.0.0.1", &port]), "+OK\r\n");
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let mut wait = |master: &mut common::Conn, mark: &str| {
        master.send(&["SET", "mark", mark]);
        while !replica.send(&["GET", "mark"]).contains(mark)
            || replica.send(&["FT.INFO", "idx"]).starts_with('-')
        {
            assert!(std::time::Instant::now() < deadline, "no sync: {mark}");
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    wait(&mut master, "full");
    master.send(&["HSET", "d:1", "sp", &sparse(31)]);
    edit(&mut m, "d:1", |d| d.sparse = Some(31));
    master.send(&["DEL", "d:2"]);
    m.remove("d:2");
    wait(&mut master, "stream");
    check(&mut replica, &m, "replica");
    drop((master, replica, master_guard, replica_guard));
    let _ = std::fs::remove_dir_all(&dir);
}
