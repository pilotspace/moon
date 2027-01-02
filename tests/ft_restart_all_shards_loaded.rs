//! A search after a restart is refused with `-LOADING` or answers with every
//! shard's documents; never with those of the shards that finished first.
//!
//! Each shard checked only its own loading state, but `FT.*` reads all of
//! them. Here one shard owns nearly all documents and loads last, so the
//! others are ready long before it.
//!
//! Red on `3adf0bc`.
//!
//! Pin the binary: `MOON_BIN=<moon> cargo test --test ft_restart_all_shards_loaded`.
#![cfg(feature = "text-index")]

mod common;

use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

/// 16 ASCII bytes: one FLOAT32 DIM 4 vector.
const VEC: &str = "000A000A000A000A";
/// Documents on the slow shard, and spread over all of them.
const SLOW: usize = 6_000;
const SPREAD: usize = 40;
const DOCS: usize = SLOW + SPREAD;

fn spawn(dir: &Path) -> (common::ServerGuard, u16) {
    let bin = common::find_moon_binary();
    common::spawn_listening_guarded(|port| {
        Command::new(&bin)
            .args(["--port", &port.to_string()])
            .args(["--dir", &dir.to_string_lossy()])
            .args(["--shards", "4", "--disk-free-min-pct", "0"])
            .args(["--appendonly", "yes", "--appendfsync", "always"])
            .stdout(common::server_stderr(dir))
            .stderr(common::server_stderr(dir))
            .spawn()
            .expect("spawn moon")
    })
}

fn fill(c: &mut common::Conn) {
    let mut schema = vec!["FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:"];
    schema.extend(["SCHEMA", "title", "TEXT", "n", "NUMERIC", "vec", "VECTOR"]);
    schema.extend(["HNSW", "6", "TYPE", "FLOAT32", "DIM", "4"]);
    schema.extend(["DISTANCE_METRIC", "L2"]);
    // A connection to a shard that is just starting is told to wait.
    while c.send(&["DBSIZE"]).starts_with("-LOADING") {
        std::thread::sleep(Duration::from_millis(10));
    }
    // The first index of a new server waits for no other shard.
    assert_eq!(c.send(&schema), "+OK\r\n");
    let keys: Vec<String> = (0..SLOW)
        .map(|i| format!("d:{{slow}}{i}"))
        .chain((0..SPREAD).map(|i| format!("d:{i}")))
        .collect();
    for batch in keys.chunks(500) {
        let cmds: Vec<[&str; 8]> = batch
            .iter()
            .map(|k| ["HSET", k, "title", "common words", "n", "7", "vec", VEC])
            .collect();
        let cmds: Vec<&[&str]> = cmds.iter().map(|c| &c[..]).collect();
        assert!(!c.pipeline(&cmds).contains('-'));
    }
}

#[test]
fn no_search_answers_before_every_shard_has_loaded() {
    let dir = common::unique_test_dir("ft-restart-loaded");
    std::fs::create_dir_all(&dir).expect("create test dir");
    let (mut guard, port) = spawn(&dir);
    fill(&mut common::Conn::open(port));
    guard.kill_now();

    // A restart may finish loading before the searches, or the transactions,
    // have met it, when this process is not scheduled. Then look again.
    let (mut refused, mut aborted) = (0, 0);
    for _ in 0..10 {
        let (mut guard, port) = spawn(&dir);
        watch_restart(port, &mut refused, &mut aborted);
        guard.kill_now();
        if refused > 0 && aborted > 0 {
            break;
        }
    }
    assert!(
        refused > 0 && aborted > 0,
        "every restart was too fast to test anything: {refused} {aborted}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Search from the moment the server accepts connections until every shard
/// answers; each answer must be complete. Counts the refused searches and the
/// transactions one of them aborted.
fn watch_restart(port: u16, refused: &mut i32, aborted: &mut i32) {
    // Connections are spread over the shards.
    let mut conns: Vec<common::Conn> = (0..12).map(|_| common::Conn::open(port)).collect();
    let total = format!("*1\r\n:{DOCS}\r\n");
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut answered = 0;
    while answered < conns.len() {
        assert!(Instant::now() < deadline, "search never finished loading");
        answered = 0;
        for c in &mut conns {
            for query in ["common", "@n:[7 7]"] {
                let r = c.send(&["FT.SEARCH", "idx", query, "LIMIT", "0", "0"]);
                if r.starts_with("-LOADING") {
                    *refused += 1;
                    continue;
                }
                assert_eq!(r, total, "{query}, after {refused} refusals");
                answered += usize::from(query == "common");
            }
            // A command refused inside MULTI fails the transaction. This is
            // the one that can be: a loading shard refuses MULTI itself.
            if c.send(&["MULTI"]) == "+OK\r\n" {
                if c.send(&["FT.SEARCH", "idx", "common"])
                    .starts_with("-LOADING")
                {
                    let r = c.send(&["EXEC"]);
                    assert!(r.starts_with("-EXECABORT"), "{r:?}");
                    *aborted += 1;
                } else {
                    c.send(&["DISCARD"]);
                }
            }
            let info = c.send(&["FT.INFO", "idx"]);
            assert!(
                info.starts_with("-LOADING") || !info.contains("shards_missing_index"),
                "{info}"
            );
        }
    }
}
