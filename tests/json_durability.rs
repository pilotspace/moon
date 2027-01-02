//! JSON documents outlive a crash, a snapshot, eviction to disk and a resync,
//! on one shard and on four.
//!
//! Pin the binary: `MOON_BIN=<moon> cargo test --test json_durability`.
#![cfg(any(feature = "runtime-monoio", feature = "runtime-tokio"))]

mod common;

use std::process::Command;
use std::time::{Duration, Instant};

const DOCS: usize = 40;

fn spawn(
    dir: &std::path::Path,
    shards: usize,
    extra: &[&str],
) -> (common::ServerGuard, common::Conn, u16) {
    std::fs::create_dir_all(dir).expect("create test dir");
    let bin = common::find_moon_binary();
    let (guard, port) = common::spawn_listening_guarded(|port| {
        Command::new(&bin)
            .args(["--port", &port.to_string()])
            .args(["--dir", &dir.to_string_lossy()])
            .args(["--shards", &shards.to_string()])
            .args(["--disk-free-min-pct", "0"])
            .args(extra)
            .stdout(common::server_stderr(dir))
            .stderr(common::server_stderr(dir))
            .spawn()
            .expect("spawn moon")
    });
    (guard, common::Conn::open(port), port)
}

fn doc(i: usize) -> String {
    format!(
        r#"{{"n":{i},"tags":["a","b{i}"],"pad":"{}"}}"#,
        "é".repeat(20)
    )
}

fn write(c: &mut common::Conn) {
    for i in 0..DOCS {
        let key = format!("doc:{i}");
        assert_eq!(c.send(&["JSON.SET", &key, "$", &doc(i)]), "+OK\r\n");
        assert_eq!(c.send(&["JSON.NUMINCRBY", &key, "$.n", "0.5"]), {
            let n = format!("[{}.5]", i);
            format!("${}\r\n{n}\r\n", n.len())
        });
        c.send(&["JSON.ARRAPPEND", &key, "$.tags", "\"new\""]);
        if i % 4 == 0 {
            c.send(&["JSON.DEL", &key, "$.pad"]);
        }
        if i % 5 == 0 {
            c.send(&["EXPIRE", &key, "1000"]);
        }
    }
    assert_eq!(c.send(&["JSON.DEL", "doc:39"]), ":1\r\n");
}

fn verify(c: &mut common::Conn, ctx: &str) {
    for i in 0..DOCS {
        let key = format!("doc:{i}");
        let got = c.send(&["JSON.GET", &key]);
        if i == 39 {
            assert_eq!(got, "$-1\r\n", "{ctx}: {key}");
            continue;
        }
        let pad = if i % 4 == 0 {
            String::new()
        } else {
            format!(r#","pad":"{}""#, "é".repeat(20))
        };
        let want = format!(r#"{{"n":{i}.5,"tags":["a","b{i}","new"]{pad}}}"#);
        assert_eq!(
            got,
            format!("${}\r\n{want}\r\n", want.len()),
            "{ctx}: {key}"
        );
        assert_eq!(c.send(&["TYPE", &key]), "+ReJSON-RL\r\n", "{ctx}: {key}");
        let ttl = c.send(&["TTL", &key]);
        assert_eq!(ttl != ":-1\r\n", i % 5 == 0, "{ctx}: {key} TTL {ttl:?}");
    }
}

fn wait_for(c: &mut common::Conn, section: &str, line: &str) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !c.send(&["INFO", section]).contains(line) {
        assert!(Instant::now() < deadline, "no {line} in INFO {section}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn survives_a_crash_and_a_log_rewrite() {
    const AOF: [&str; 4] = ["--appendonly", "yes", "--appendfsync", "always"];
    for shards in [1, 4] {
        let dir = common::unique_test_dir("json_aof");
        let (mut guard, mut c, _) = spawn(&dir, shards, &AOF);
        write(&mut c);
        guard.kill_now();
        let (mut guard, mut c, _) = spawn(&dir, shards, &AOF);
        verify(&mut c, "after a crash");
        let reply = c.send(&["BGREWRITEAOF"]);
        assert!(reply.starts_with('+'), "{reply}");
        std::thread::sleep(Duration::from_millis(500));
        wait_for(&mut c, "persistence", "aof_rewrite_in_progress:0");
        wait_for(&mut c, "persistence", "aof_last_bgrewrite_status:ok");
        guard.kill_now();
        let (_guard, mut c, _) = spawn(&dir, shards, &AOF);
        verify(&mut c, "after a rewrite");
    }
}

#[test]
fn survives_through_a_snapshot() {
    const NO_AOF: [&str; 4] = ["--appendonly", "no", "--save", ""];
    for shards in [1, 4] {
        let dir = common::unique_test_dir("json_rdb");
        let (mut guard, mut c, _) = spawn(&dir, shards, &NO_AOF);
        write(&mut c);
        let before = c.send(&["LASTSAVE"]);
        std::thread::sleep(Duration::from_millis(1100));
        c.send(&["BGSAVE"]);
        let deadline = Instant::now() + Duration::from_secs(30);
        while c.send(&["LASTSAVE"]) == before {
            assert!(Instant::now() < deadline, "BGSAVE never finished");
            std::thread::sleep(Duration::from_millis(50));
        }
        guard.kill_now();
        let (_guard, mut c, _) = spawn(&dir, shards, &NO_AOF);
        verify(&mut c, "after a snapshot");
    }
}

#[test]
fn survives_eviction_to_disk() {
    for shards in [1, 4] {
        let dir = common::unique_test_dir("json_cold");
        let off = dir.join("off");
        std::fs::create_dir_all(&off).expect("offload dir");
        let args = [
            "--appendonly",
            "yes",
            "--maxmemory",
            "8388608",
            "--maxmemory-policy",
            "allkeys-lru",
            "--disk-offload",
            "enable",
            "--disk-offload-dir",
            off.to_str().expect("utf-8 path"),
        ];
        let (mut guard, mut c, _) = spawn(&dir, shards, &args);
        write(&mut c);
        let pad = "F".repeat(600);
        for batch in 0..32 {
            let keys: Vec<String> = (0..500).map(|i| format!("fill:{batch}:{i}")).collect();
            let cmds: Vec<[&str; 3]> = keys.iter().map(|k| ["SET", k, &pad]).collect();
            let cmds: Vec<&[&str]> = cmds.iter().map(|c| &c[..]).collect();
            c.pipeline(&cmds);
        }
        std::thread::sleep(Duration::from_millis(500));
        assert!(
            common::reaches_disk(&off, "doc:"),
            "no document was evicted to disk"
        );
        verify(&mut c, "evicted");
        // Changing an evicted document brings it back whole.
        assert_eq!(c.send(&["JSON.SET", "doc:1", "$.n", "1.5"]), "+OK\r\n");
        guard.kill_now();
        let (_guard, mut c, _) = spawn(&dir, shards, &args);
        verify(&mut c, "evicted, after a crash");
    }
}

// Only the monoio build replicates.
#[cfg(feature = "runtime-monoio")]
#[test]
fn reaches_a_replica() {
    for shards in [1, 4] {
        let dir = common::unique_test_dir("json_repl");
        let (_m, mut master, port) = spawn(&dir.join("m"), shards, &["--appendonly", "no"]);
        // One document through the full copy, the rest through the stream.
        master.send(&["JSON.SET", "first", "$", "{\"a\":[1,2.0]}"]);
        // A replica has one shard, whatever its master has.
        let (_r, mut replica, _) = spawn(&dir.join("r"), 1, &["--appendonly", "no"]);
        let reply = replica.send(&["REPLICAOF", "127.0.0.1", &port.to_string()]);
        assert_eq!(reply, "+OK\r\n");
        wait_for(&mut replica, "replication", "master_link_status:up");
        write(&mut master);
        let deadline = Instant::now() + Duration::from_secs(20);
        while replica.send(&["JSON.GET", "doc:38", "$.tags[2]"]) != "$7\r\n[\"new\"]\r\n"
            || replica.send(&["EXISTS", "doc:39"]) != ":0\r\n"
        {
            assert!(Instant::now() < deadline, "the stream never arrived");
            std::thread::sleep(Duration::from_millis(50));
        }
        std::thread::sleep(Duration::from_millis(300));
        verify(&mut replica, "replica");
        assert_eq!(
            replica.send(&["JSON.GET", "first"]),
            "$13\r\n{\"a\":[1,2.0]}\r\n"
        );
    }
}
