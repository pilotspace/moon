//! KNN finds every document after compactions and merges, also across a crash.
//!
//! Two bugs, both red on `1f42e0f`:
//! * LSNs restart at boot, and a merge kept the copy of a key with the higher
//!   one: the dead copy from before the crash beat the live one.
//! * The visited bitmap kept the last search's bits when it grew for a larger
//!   graph, so the first search of that graph skipped nodes.
//!
//! Pin the binary: `MOON_BIN=<moon> cargo test --test ft_vectors_after_compaction`.
#![cfg(feature = "text-index")]

mod common;

use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

fn spawn(dir: &Path) -> (common::ServerGuard, common::Conn) {
    std::fs::create_dir_all(dir).expect("create test dir");
    let bin = common::find_moon_binary();
    let (guard, port) = common::spawn_listening_guarded(|port| {
        Command::new(&bin)
            .args(["--port", &port.to_string()])
            .args(["--dir", &dir.to_string_lossy()])
            .args(["--shards", "1", "--disk-free-min-pct", "0"])
            .args(["--appendonly", "yes", "--appendfsync", "always"])
            .stdout(common::server_stderr(dir))
            .stderr(common::server_stderr(dir))
            .spawn()
            .expect("spawn moon")
    });
    let mut c = common::Conn::open(port);
    let give_up = Instant::now() + Duration::from_secs(20);
    while c.send(&["FT._LIST"]).starts_with("-LOADING") {
        assert!(Instant::now() < give_up, "still loading");
        std::thread::sleep(Duration::from_millis(20));
    }
    (guard, c)
}

fn create_index(c: &mut common::Conn) {
    let mut cmd = vec!["FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:"];
    cmd.extend(["SCHEMA", "vec", "VECTOR", "HNSW", "6", "TYPE", "FLOAT32"]);
    cmd.extend(["DIM", "4", "DISTANCE_METRIC", "L2"]);
    let r = c.send(&cmd);
    assert!(r.starts_with("+OK"), "FT.CREATE: {r:?}");
}

/// Four FLOAT32 in 16 ASCII bytes, different for every `i` and `round`.
fn vector(i: usize, round: usize) -> String {
    let n = i * 10 + round;
    let part = |m: usize| format!("{:03}A", n * m % 1000);
    [part(1), part(7), part(13), part(29)].concat()
}

fn put(c: &mut common::Conn, docs: std::ops::Range<usize>, round: usize) {
    for i in docs {
        let r = c.send(&["HSET", &format!("d:{i}"), "vec", &vector(i, round)]);
        assert!(r.starts_with(':'), "HSET: {r:?}");
    }
}

fn compact(c: &mut common::Conn) {
    assert!(c.send(&["FT.COMPACT", "idx"]).starts_with("+OK"));
}

/// Which of the first `n` documents one KNN search over everything misses.
fn missing(c: &mut common::Conn, n: usize) -> Vec<usize> {
    let mut cmd = vec!["FT.SEARCH", "idx", "*=>[KNN 999 @vec $q]"];
    let q = vector(3, 0);
    cmd.extend(["PARAMS", "2", "q", &q, "LIMIT", "0", "999"]);
    let r = c.send(&cmd);
    assert!(r.starts_with('*'), "FT.SEARCH: {r:?}");
    let found: std::collections::HashSet<&str> = r.split("\r\n").collect();
    (0..n)
        .filter(|i| !found.contains(format!("d:{i}").as_str()))
        .collect()
}

fn segments(c: &mut common::Conn) -> usize {
    let info = c.send(&["FT.INFO", "idx"]);
    let mut lines = info.split("\r\n");
    lines.find(|l| *l == "immutable_segments");
    let n = lines.next().and_then(|l| l.strip_prefix(':'));
    n.and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("no immutable_segments: {info:?}"))
}

/// Whether a manifest under `dir` names a segment.
fn segment_saved(dir: &Path) -> bool {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return false;
    };
    entries.flatten().any(|e| {
        let path = e.path();
        if path.is_dir() {
            return segment_saved(&path);
        }
        path.file_name().is_some_and(|f| f == "manifest.json")
            && std::fs::read_to_string(&path).is_ok_and(|m| {
                let m: String = m.split_whitespace().collect();
                m.contains("\"segment_ids\":[") && !m.contains("\"segment_ids\":[]")
            })
    })
}

fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let give_up = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < give_up, "timed out: {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_merge_after_a_crash_keeps_every_rewritten_document() {
    const DOCS: usize = 60;
    let dir = common::unique_test_dir("ft-merge-crash");
    let (mut guard, mut c) = spawn(&dir);
    create_index(&mut c);
    // Several rounds, so that the saved copies carry high LSNs.
    for round in 0..5 {
        put(&mut c, 0..DOCS, round);
    }
    compact(&mut c);
    wait_for("the segment to be saved", || segment_saved(&dir));
    guard.kill_now();
    drop(c);

    let (_guard, mut c) = spawn(&dir);
    put(&mut c, 0..DOCS / 2, 5);
    compact(&mut c);
    assert_eq!(segments(&mut c), 2, "nothing to merge");
    // Half of the saved segment is dead: searches start a merge, and a later
    // one installs it.
    wait_for("the merge", || {
        missing(&mut c, DOCS);
        segments(&mut c) == 1
    });
    assert_eq!(missing(&mut c, DOCS), [0usize; 0], "lost by the merge");
}

#[test]
fn the_first_search_of_a_larger_segment_finds_everything() {
    let dir = common::unique_test_dir("ft-first-search");
    let (_guard, mut c) = spawn(&dir);
    create_index(&mut c);
    put(&mut c, 0..40, 0);
    compact(&mut c);
    assert_eq!(missing(&mut c, 40), [0usize; 0], "small segment");
    put(&mut c, 40..240, 0);
    compact(&mut c);
    assert_eq!(missing(&mut c, 240), [0usize; 0], "first search after it");
}
