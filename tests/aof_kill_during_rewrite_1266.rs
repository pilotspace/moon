//! moon#1266, the fold window: a `kill -9` at any point of an AOF rewrite
//! loses no acknowledged write and applies none twice.
//!
//! Writers `INCR` their own counters, one command per round trip, while the
//! server is killed at points spread over a rewrite: before the snapshot,
//! while the base is written, around the manifest flip, and just after. After
//! each restart a counter must be exactly what its writer saw acknowledged,
//! or one more (the command in flight at the kill).
//!
//! ```text
//! MOON_BIN=/path/to/moon cargo test --test aof_kill_during_rewrite_1266 -- --include-ignored
//! ```

#![cfg(all(unix, any(feature = "runtime-monoio", feature = "runtime-tokio")))]

mod common;

use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const WRITERS: usize = 4;
const KEYS: usize = 16;
/// Enough keys for a rewrite to take a few hundred milliseconds.
const PRELOAD: usize = 400_000;

fn start_moon(port: u16, dir: &std::path::Path, shards: usize) -> Child {
    start_moon_gated(port, dir, shards, None)
}

/// `gate`: every AOF data fsync waits while this file exists.
fn start_moon_gated(
    port: u16,
    dir: &std::path::Path,
    shards: usize,
    gate: Option<&std::path::Path>,
) -> Child {
    Command::new(common::find_moon_binary())
        .args(["--port", &port.to_string()])
        .args(["--shards", &shards.to_string()])
        .args(["--appendonly", "yes", "--appendfsync", "everysec"])
        .args(["--auto-aof-rewrite-percentage", "0"])
        .args(["--disk-free-min-pct", "0"])
        .arg("--dir")
        .arg(dir)
        .envs(gate.map(|g| ("MOON_TEST_AOF_SYNC_GATE", g)))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn moon (build it first, or set MOON_BIN)")
}

fn ready(port: u16) -> common::Conn {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            let mut c = common::Conn::open(port);
            if c.send(&["INFO", "persistence"]).contains("loading:0") {
                return c;
            }
        }
        assert!(Instant::now() < deadline, "server on {port} never answered");
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn preload(port: u16) {
    let s = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    let mut r = BufReader::new(s.try_clone().expect("clone"));
    let mut w = s;
    let v = "x".repeat(100);
    let mut line = String::new();
    for batch in 0..PRELOAD / 1000 {
        let mut out = String::new();
        for i in 0..1000 {
            let k = format!("pre:{}", batch * 1000 + i);
            out += &format!(
                "*3\r\n$3\r\nSET\r\n${}\r\n{k}\r\n${}\r\n{v}\r\n",
                k.len(),
                v.len()
            );
        }
        w.write_all(out.as_bytes()).expect("preload");
        for _ in 0..1000 {
            line.clear();
            r.read_line(&mut line).expect("reply");
            assert_eq!(line, "+OK\r\n");
        }
    }
}

fn rewrite_running(c: &mut common::Conn) -> bool {
    c.send(&["INFO", "persistence"])
        .contains("aof_rewrite_in_progress:1")
}

fn start_rewrite(c: &mut common::Conn) {
    let reply = c.send(&["BGREWRITEAOF"]);
    assert!(reply.starts_with('+'), "BGREWRITEAOF: {reply}");
}

/// Each writer increments its counters round-robin until the server dies and
/// returns the last acknowledged value of each, and the one counter whose
/// increment may have run unacknowledged.
fn writer(port: u16, id: usize, mut seen: Vec<u64>) -> (Vec<u64>, usize) {
    let s = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    s.set_nodelay(true).expect("nodelay");
    let mut r = BufReader::new(s.try_clone().expect("clone"));
    let mut w = s;
    let mut line = String::new();
    let mut k = KEYS - 1;
    loop {
        k = (k + 1) % KEYS;
        let key = format!("ctr:{id}:{k}");
        let cmd = format!("*2\r\n$4\r\nINCR\r\n${}\r\n{key}\r\n", key.len());
        line.clear();
        if w.write_all(cmd.as_bytes()).is_err() || !matches!(r.read_line(&mut line), Ok(1..)) {
            break;
        }
        let Some(n) = line.strip_prefix(':').and_then(|n| n.trim().parse().ok()) else {
            if line.ends_with("\r\n") {
                panic!("INCR answered {line:?}");
            }
            break;
        };
        seen[k] = n;
    }
    (seen, k)
}

fn kill_during_rewrite(shards: usize) {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut server, mut port) =
        common::spawn_listening_guarded(|port| start_moon(port, dir.path(), shards));
    let mut c = ready(port);
    preload(port);
    // How long a rewrite of this dataset takes, with the same writers.
    let mut acked = vec![vec![0u64; KEYS]; WRITERS];
    let mut took = Duration::ZERO;
    let mut inside = 0usize;
    for percent in [
        None,
        Some(5),
        Some(30),
        Some(60),
        Some(85),
        Some(95),
        Some(105),
    ] {
        let writers: Vec<_> = acked
            .iter()
            .enumerate()
            .map(|(id, seen)| {
                let seen = seen.clone();
                std::thread::spawn(move || writer(port, id, seen))
            })
            .collect();
        std::thread::sleep(Duration::from_millis(50));
        let begun = Instant::now();
        start_rewrite(&mut c);
        match percent {
            None => {
                while rewrite_running(&mut c) {
                    assert!(begun.elapsed() < Duration::from_secs(60), "rewrite hangs");
                    std::thread::sleep(Duration::from_millis(2));
                }
                took = begun.elapsed();
            }
            Some(p) => {
                std::thread::sleep((took * p / 100).saturating_sub(begun.elapsed()));
                inside += usize::from(rewrite_running(&mut c));
            }
        }
        server.kill_now();
        let mut in_flight = Vec::new();
        for (seen, w) in acked.iter_mut().zip(writers) {
            let (acked, k) = w.join().expect("writer");
            *seen = acked;
            in_flight.push(k);
        }
        common::wait_for_port_down(port);
        (server, port) =
            common::spawn_listening_guarded(|port| start_moon(port, dir.path(), shards));
        c = ready(port);
        for (id, seen) in acked.iter_mut().enumerate() {
            for (k, n) in seen.iter_mut().enumerate() {
                let reply = c.send(&["GET", &format!("ctr:{id}:{k}")]);
                let got: u64 = reply
                    .lines()
                    .nth(1)
                    .and_then(|v| v.trim().parse().ok())
                    .unwrap_or(0);
                assert!(
                    got == *n || (k == in_flight[id] && got == *n + 1),
                    "killed at {percent:?} % of a {took:?} rewrite: ctr:{id}:{k} was \
                     acknowledged at {n}, and is {got} after the restart"
                );
                *n = got;
            }
        }
        assert!(
            c.send(&["DBSIZE"])
                .trim_start_matches(':')
                .trim()
                .parse::<usize>()
                .expect("n")
                >= PRELOAD
        );
    }
    assert!(inside >= 2, "only {inside} kills hit a {took:?} rewrite");
}

#[test]
#[ignore = "spawns real servers"]
fn a_kill_during_a_rewrite_loses_nothing_s1() {
    kill_during_rewrite(1);
}

#[test]
#[ignore = "spawns real servers"]
fn a_kill_during_a_rewrite_loses_nothing_s4() {
    kill_during_rewrite(4);
}

/// Replies wait for the writer until the rewrite's snapshot, never for the
/// disk: with every AOF fsync held, writes go on through a rewrite request.
fn writes_go_on_while_the_disk_is_slow(shards: usize) {
    let dir = tempfile::tempdir().expect("tempdir");
    let gate = dir.path().join("hold-fsync");
    let (_server, port) = common::spawn_listening_guarded(|port| {
        start_moon_gated(port, dir.path(), shards, Some(&gate))
    });
    let mut c = ready(port);
    for i in 0..1000 {
        assert!(c.send(&["SET", &format!("k{i}"), "v"]).starts_with("+OK"));
    }
    std::fs::write(&gate, b"").expect("gate");
    start_rewrite(&mut c);
    let begun = Instant::now();
    while begun.elapsed() < Duration::from_secs(2) {
        let sent = Instant::now();
        for i in 0..50 {
            assert!(c.send(&["INCR", &format!("n{i}")]).starts_with(':'));
        }
        assert!(
            sent.elapsed() < Duration::from_secs(1),
            "50 writes took {:?} while an fsync was held",
            sent.elapsed()
        );
    }
    assert!(
        rewrite_running(&mut c),
        "fixture: the gate holds the rewrite"
    );
    std::fs::remove_file(&gate).expect("ungate");
    while rewrite_running(&mut c) {
        assert!(begun.elapsed() < Duration::from_secs(60), "rewrite hangs");
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
#[ignore = "spawns real servers"]
fn a_slow_disk_does_not_stall_writes_at_a_rewrite_s1() {
    writes_go_on_while_the_disk_is_slow(1);
}

#[test]
#[ignore = "spawns real servers"]
fn a_slow_disk_does_not_stall_writes_at_a_rewrite_s4() {
    writes_go_on_while_the_disk_is_slow(4);
}
