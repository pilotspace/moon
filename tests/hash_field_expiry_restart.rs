//! A hash field whose deadline has passed is missing, and stays missing after
//! `kill -9` and on a replica.
//!
//! `HINCRBY`, `HINCRBYFLOAT` and `HSETNX` used such a field until the expiry
//! sweep removed it. The sweep was not logged for a field, so a replay and a
//! replica still held it: an acknowledged write made after the sweep was applied
//! to the old value and removed with the old deadline. A replica that was late
//! also judged by its own clock a write its master had made in time. A hash whose LAST field
//! expired was not logged either: after the restart `SET ... NX` or `LPUSH` on
//! its name found the hash again and was lost.
//!
//! Each key is checked against what the live server answers just before.
//! `MOON_BIN=<moon> cargo test --test hash_field_expiry_restart -- --include-ignored`
//! (the replica test needs a monoio binary: a tokio one is never a master).
#![cfg(any(feature = "runtime-monoio", feature = "runtime-tokio"))]
#![allow(clippy::unwrap_used)]

mod common;

use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use common::{Conn, ServerGuard, find_moon_binary, server_stderr, spawn_listening_guarded};

fn start(dir: &Path, shards: usize, aof: &str) -> (ServerGuard, u16) {
    std::fs::create_dir_all(dir).unwrap();
    let dir = dir.to_path_buf();
    spawn_listening_guarded(|port| {
        Command::new(find_moon_binary())
            .args(["--port", &port.to_string()])
            .args(["--shards", &shards.to_string()])
            .args(["--appendonly", aof, "--appendfsync", "always"])
            .args(["--disk-free-min-pct", "0", "--dir"])
            .arg(&dir)
            .stdout(Stdio::null())
            .stderr(server_stderr(&dir))
            .spawn()
            .expect("spawn moon (build it first, or set MOON_BIN)")
    })
}

/// How long the deadline is past when the write comes: before the sweep, which
/// runs every 100 ms, mostly has run, and after.
const WAITS_MS: [u64; 2] = [15, 400];

/// Writes after the deadline of field `f`. `K` is the key.
const WRITES: &[&str] = &[
    "HINCRBY K f 9",
    "HINCRBYFLOAT K f 1.5",
    "HSETNX K f 9",
    "HSET K f 9",
    "HSET K h 9",
    "HPERSIST K FIELDS 1 f",
    "HPEXPIRE K 500000 FIELDS 1 f",
    "HPEXPIREAT K 99999999999999 FIELDS 1 f",
    "HGETDEL K FIELDS 1 f",
    "HGETEX K PERSIST FIELDS 1 f",
    "HDEL K f",
    "SET K new NX",
    "LPUSH K new",
    "SADD K new",
];

fn send(c: &mut Conn, key: &str, line: &str) -> String {
    let parts: Vec<&str> = line
        .split(' ')
        .map(|w| if w == "K" { key } else { w })
        .collect();
    c.send(&parts)
}

/// Runs every write on a key with an expired field, alone and next to a live
/// one, and returns the keys.
fn expire_then_write(c: &mut Conn) -> Vec<String> {
    let mut keys = Vec::new();
    for wait in WAITS_MS {
        let mut batch = Vec::new();
        for (i, line) in WRITES.iter().enumerate() {
            for other in [false, true] {
                let key = format!("h:{wait}:{i}:{other}");
                send(c, &key, "HSET K f 1");
                if other {
                    send(c, &key, "HSET K g 1");
                }
                assert_eq!(send(c, &key, "HPEXPIRE K 10 FIELDS 1 f"), "*1\r\n:1\r\n");
                batch.push((key, *line));
            }
        }
        std::thread::sleep(Duration::from_millis(wait));
        for (key, line) in batch {
            let reply = send(c, &key, line);
            if line.starts_with("HINCRBY K") {
                assert_eq!(reply, ":9\r\n", "{key}: {line}");
            }
            keys.push(key);
        }
    }
    // A refused condition on an absolute deadline must not be applied later.
    for (i, line) in [
        "HPEXPIREAT K 99999999999999 NX FIELDS 1 f",
        "HEXPIREAT K 90000000000 GT FIELDS 1 f",
    ]
    .iter()
    .enumerate()
    {
        let key = format!("refused:{i}");
        send(c, &key, "HSET K f 1");
        send(c, &key, "HPEXPIREAT K 99999999999998 FIELDS 1 f");
        assert_eq!(send(c, &key, line), "*1\r\n:-2\r\n", "{line}");
        keys.push(key);
    }
    for (i, line) in ["HPEXPIRE K 0 FIELDS 1 f", "HGETEX K PXAT 1 FIELDS 1 f"]
        .iter()
        .enumerate()
    {
        let key = format!("emptied:{i}");
        send(c, &key, "HSET K f 1");
        send(c, &key, line);
        assert_eq!(send(c, &key, "LPUSH K new"), ":1\r\n", "after {line}");
        keys.push(key);
    }
    keys
}

/// Writes made before the deadline, then waits until it has passed.
fn write_then_expire(c: &mut Conn) -> Vec<String> {
    let mut keys = Vec::new();
    for (i, line) in WRITES.iter().enumerate() {
        let key = format!("t:{i}");
        send(c, &key, "HSET K f 1");
        send(c, &key, "HSET K g 1");
        send(c, &key, "HPEXPIRE K 200 FIELDS 1 f");
        let reply = send(c, &key, line);
        if line.starts_with("HINCRBY K") {
            assert_eq!(reply, ":10\r\n", "{key}: {line}");
        }
        keys.push(key);
    }
    std::thread::sleep(Duration::from_millis(300));
    keys
}

/// What a client can see of `key`. The deadline only of a field that is there:
/// `HPEXPIRETIME` still shows that of an expired one.
fn seen(c: &mut Conn, key: &str) -> String {
    let has_f = send(c, key, "HEXISTS K f") == ":1\r\n";
    [
        "TYPE K",
        "HGET K f",
        "HGET K g",
        "HGET K h",
        "HPEXPIRETIME K FIELDS 1 f",
        "GET K",
        "LRANGE K 0 -1",
        "SMEMBERS K",
    ]
    .map(|line| match line {
        "HPEXPIRETIME K FIELDS 1 f" if !has_f => "no f".to_owned(),
        _ => send(c, key, line),
    })
    .join(" ")
    .replace("\r\n", " ")
}

fn survives_a_crash(shards: usize) {
    let dir = common::unique_test_dir(&format!("moon-hfe-crash-{shards}"));
    let (mut server, port) = start(&dir, shards, "yes");
    let mut c = Conn::open(port);
    let keys = expire_then_write(&mut c);
    // Until the sweep has run everywhere.
    std::thread::sleep(Duration::from_millis(400));
    let before: Vec<String> = keys.iter().map(|k| seen(&mut c, k)).collect();
    server.kill_now();
    let (_server, port) = start(&dir, shards, "yes");
    let mut c = Conn::open(port);
    std::thread::sleep(Duration::from_millis(400));
    let wrong: Vec<String> = keys
        .iter()
        .zip(&before)
        .filter_map(|(k, b)| {
            let after = seen(&mut c, k);
            (after != *b).then(|| format!("{k}\n  before {b}\n  after  {after}"))
        })
        .collect();
    assert!(
        wrong.is_empty(),
        "changed by kill -9:\n{}",
        wrong.join("\n")
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
#[ignore = "spawns a real moon server"]
fn writes_after_a_field_expired_survive_a_crash() {
    survives_a_crash(1);
}

#[test]
#[ignore = "spawns a real moon server"]
fn writes_after_a_field_expired_survive_a_crash_four_shards() {
    survives_a_crash(4);
}

#[test]
#[ignore = "spawns two real moon servers; the master needs the monoio runtime"]
fn writes_around_a_deadline_reach_a_replica() {
    replicates("step", false);
}

/// The replica gets every write only after the deadline has passed.
#[cfg(unix)]
#[test]
#[ignore = "spawns two real moon servers; the master needs the monoio runtime"]
fn writes_around_a_deadline_reach_a_late_replica() {
    replicates("late", true);
}

fn signal(server: &ServerGuard, name: &str) {
    let sent = Command::new("kill")
        .args([name, &server.id().to_string()])
        .status();
    assert!(sent.is_ok_and(|s| s.success()), "kill {name}");
}

fn replicates(tag: &str, late: bool) {
    let dirs = ["m", "r"].map(|t| common::unique_test_dir(&format!("moon-hfe-{tag}-{t}")));
    let (_m, master) = start(&dirs[0], 1, "no");
    let (r_server, replica) = start(&dirs[1], 1, "no");
    let mut m = Conn::open(master);
    let mut r = Conn::open(replica);
    let reply = r.send(&["REPLICAOF", "127.0.0.1", &master.to_string()]);
    assert!(reply.starts_with('+'), "REPLICAOF answered {reply:?}");
    let wait_for = |what: &str, cond: &mut dyn FnMut() -> bool| {
        let t = Instant::now();
        while !cond() {
            assert!(t.elapsed() < Duration::from_secs(20), "timed out: {what}");
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    wait_for("the link", &mut || {
        r.send(&["INFO", "replication"])
            .contains("master_link_status:up")
    });
    if late {
        signal(&r_server, "-STOP");
    }
    let mut keys = expire_then_write(&mut m);
    keys.extend(write_then_expire(&mut m));
    if late {
        signal(&r_server, "-CONT");
    }
    std::thread::sleep(Duration::from_millis(400));
    m.send(&["SET", "last", "1"]);
    wait_for("the stream", &mut || {
        r.send(&["GET", "last"]) == "$1\r\n1\r\n"
    });
    let wrong: Vec<String> = keys
        .iter()
        .filter_map(|k| {
            // `HPEXPIRETIME` on its own shows a field the replica was not told
            // to drop.
            let full = |c: &mut Conn| {
                let t = send(c, k, "HPEXPIRETIME K FIELDS 1 f");
                format!("{} {t:?}", seen(c, k))
            };
            let (a, b) = (full(&mut m), full(&mut r));
            (a != b).then(|| format!("{k}\n  master  {a}\n  replica {b}"))
        })
        .collect();
    assert!(
        wrong.is_empty(),
        "the replica differs:\n{}",
        wrong.join("\n")
    );
    for d in &dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}
