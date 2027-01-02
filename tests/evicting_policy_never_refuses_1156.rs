//! moon#1156: under `allkeys-lru` a write is never refused for memory, with
//! disk offload on, during a write flood and after it.
//!
//! The load rewrites keys that eviction has already spilled: each rewrite
//! leaves a dead slot in a spill file, whose bookkeeping is charged to
//! `maxmemory` and which no eviction can free. Past half the budget every
//! write used to answer `-OOM`; a full spill queue refused writes too.
//!
//! ```text
//! MOON_BIN=/path/to/moon cargo test --test evicting_policy_never_refuses_1156 -- --include-ignored
//! ```

#![cfg(all(unix, any(feature = "runtime-monoio", feature = "runtime-tokio")))]

mod common;

use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const CLIENTS: u64 = 4;
const PIPELINE: usize = 64;
const KEYS: u64 = 300_000;
const LOAD: Duration = Duration::from_secs(20);

fn start_moon(port: u16, dir: &std::path::Path, shards: usize) -> Child {
    Command::new(common::find_moon_binary())
        .args(["--port", &port.to_string()])
        .args(["--shards", &shards.to_string()])
        .args(["--appendonly", "yes", "--appendfsync", "everysec"])
        .args(["--maxmemory", "16mb", "--maxmemory-policy", "allkeys-lru"])
        .args(["--disk-free-min-pct", "0"])
        .arg("--dir")
        .arg(dir)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn moon (build it first, or set MOON_BIN)")
}

/// `HSET` on random keys of a keyspace several times `maxmemory` until `end`.
/// Returns `(replies, refused, first refusal)`.
fn load(port: u16, mut seed: u64, end: Instant) -> (usize, usize, String) {
    let s = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    let mut r = BufReader::new(s.try_clone().expect("clone"));
    let mut w = s;
    let (mut n, mut refused, mut first) = (0usize, 0usize, String::new());
    let mut line = String::new();
    while Instant::now() < end {
        let mut out = String::new();
        for _ in 0..PIPELINE {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let key = format!("session:{:0>64}", seed % KEYS);
            out += &format!(
                "*4\r\n$4\r\nHSET\r\n${}\r\n{key}\r\n$1\r\nf\r\n$6\r\n{:06}\r\n",
                key.len(),
                seed % 1_000_000
            );
        }
        w.write_all(out.as_bytes()).expect("send");
        for _ in 0..PIPELINE {
            line.clear();
            assert!(r.read_line(&mut line).expect("reply") > 0, "disconnected");
            n += 1;
            if !line.starts_with(':') {
                if refused == 0 {
                    first.clone_from(&line);
                }
                refused += 1;
            }
        }
    }
    (n, refused, first)
}

fn never_refuses(shards: usize) {
    let dir = tempfile::tempdir().expect("tempdir");
    let (_server, port) =
        common::spawn_listening_guarded(|port| start_moon(port, dir.path(), shards));
    let end = Instant::now() + LOAD;
    let clients: Vec<_> = (1..=CLIENTS)
        .map(|i| std::thread::spawn(move || load(port, i << 32 | 0x9e37, end)))
        .collect();
    let mut total = 0;
    for c in clients {
        let (n, refused, first) = c.join().expect("client");
        assert_eq!(
            refused, 0,
            "{refused} of {n} writes refused, first: {first}"
        );
        total += n;
    }
    assert!(total > 50_000, "fixture: only {total} writes");
    // Admitting every write must not unbind memory: past the budget the
    // bookkeeping stops growing (victims are dropped, not spilled). It can
    // reach the budget plus one entry per key that was in the cold index.
    let info = common::Conn::open(port).send(&["INFO", "memory"]);
    let used: u64 = info
        .lines()
        .find_map(|l| l.strip_prefix("used_memory:"))
        .and_then(|v| v.trim().parse().ok())
        .expect("used_memory");
    assert!(
        used < 5 * (16 << 20),
        "used_memory {used} after {total} writes"
    );
    // And on every shard once the load is gone.
    let mut c = common::Conn::open(port);
    for i in 0..200 {
        let reply = c.send(&["SET", &format!("after:{i}"), "v"]);
        assert!(reply.starts_with("+OK"), "after the load: {reply}");
    }
}

/// Reading through a spilled dataset leaves dead slots too (each read promotes
/// its key). No write is at stake, so no key may be dropped for them.
#[test]
#[ignore = "spawns real servers"]
fn reading_cold_keys_drops_none() {
    const N: usize = 250_000;
    let dir = tempfile::tempdir().expect("tempdir");
    let (_server, port) = common::spawn_listening_guarded(|port| start_moon(port, dir.path(), 1));
    let mut c = common::Conn::open(port);
    let value = "v".repeat(100);
    let keys: Vec<String> = (0..N).map(|i| format!("doc:{i:0>40}")).collect();
    for chunk in keys.chunks(250) {
        let cmds: Vec<[&str; 3]> = chunk.iter().map(|k| ["SET", k, &value]).collect();
        let refs: Vec<&[&str]> = cmds.iter().map(|c| &c[..]).collect();
        let replies = c.pipeline(&refs);
        assert!(!replies.contains('-'), "{replies}");
    }
    let evicted = |c: &mut common::Conn| -> u64 {
        c.send(&["INFO", "stats"])
            .lines()
            .find_map(|l| l.strip_prefix("evicted_keys:"))
            .and_then(|v| v.trim().parse().ok())
            .expect("evicted_keys")
    };
    let before = evicted(&mut c);
    let mut missing = 0;
    for _ in 0..2 {
        for chunk in keys.chunks(250) {
            let cmds: Vec<[&str; 2]> = chunk.iter().map(|k| ["GET", k]).collect();
            let refs: Vec<&[&str]> = cmds.iter().map(|c| &c[..]).collect();
            missing += c.pipeline(&refs).matches("$-1").count();
        }
    }
    println!(
        "{before} evicted by the load, {} by the reads",
        evicted(&mut c) - before
    );
    assert_eq!(evicted(&mut c), before, "reads evicted keys");
    assert_eq!(missing as u64, 2 * before, "two passes over the keys");
}

#[test]
#[ignore = "spawns real servers"]
fn allkeys_lru_never_refuses_a_write_s1() {
    never_refuses(1);
}

#[test]
#[ignore = "spawns real servers"]
fn allkeys_lru_never_refuses_a_write_s4() {
    never_refuses(4);
}
