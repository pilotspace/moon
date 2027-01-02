//! moon#1314: after a failed AOF write, moon must stop acknowledging writes
//! it cannot log, say so in `INFO`, and recover by itself once a rewrite can
//! write a clean generation.
//!
//! The write failure is real: the server runs under `ulimit -f` with SIGXFSZ
//! ignored, so `write(2)` on the AOF answers `EFBIG` once a file reaches the
//! limit — the case the disk-free guard cannot see.
//!
//! - `a_write_fault_refuses_writes_*`: the dataset alone is over the limit,
//!   so no rewrite can succeed. Writes are refused with `-MISCONF` from the
//!   failure on, reads still answer, `aof_last_write_status` is `err`, and
//!   after a kill -9 every acknowledged write but the ones whose own flush
//!   failed are there (redis acknowledges those too: `everysec` replies do
//!   not wait for the write's outcome).
//! - `a_write_fault_heals_*`: the log outgrows the limit but the dataset is
//!   small, so the rewrite the server requests succeeds. Writes are accepted
//!   again with no operator action, and survive a kill -9.
//! - `a_failed_rewrite_is_retried_*`: the dataset is over the limit when the
//!   log hits it, so the first requested rewrite FAILS. The keys then expire,
//!   which makes room: a later attempt must succeed and let writes in again
//!   with no operator action.
//!
//! ```text
//! MOON_BIN=/path/to/moon cargo test --test aof_write_fault_1314 -- --include-ignored
//! ```

#![cfg(all(unix, any(feature = "runtime-monoio", feature = "runtime-tokio")))]

mod common;

use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// `ulimit -f` in 512-byte blocks: 1 MiB per file.
const LIMIT_BLOCKS: &str = "2048";

fn start_moon(port: u16, dir: &std::path::Path, shards: usize, limit: &str) -> Child {
    Command::new("sh")
        .args([
            "-c",
            "trap '' XFSZ; ulimit -f \"$1\"; shift; exec \"$@\"",
            "sh",
            limit,
        ])
        .arg(common::find_moon_binary())
        .args(["--port", &port.to_string()])
        .args(["--shards", &shards.to_string()])
        .args(["--appendonly", "yes", "--appendfsync", "everysec"])
        .args(["--auto-aof-rewrite-percentage", "0"])
        .args(["--disk-free-min-pct", "0", "--disk-offload", "disable"])
        .arg("--dir")
        .arg(dir)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn moon (build it first, or set MOON_BIN)")
}

fn ready(port: u16) -> common::Conn {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
            let mut c = common::Conn::open(port);
            if c.send(&["INFO", "persistence"]).contains("loading:0") {
                return c;
            }
        }
        assert!(Instant::now() < deadline, "server on {port} never answered");
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn restart(
    mut server: common::ServerGuard,
    port: u16,
    dir: &std::path::Path,
    shards: usize,
) -> (common::ServerGuard, common::Conn) {
    server.kill_now();
    common::wait_for_port_down(port);
    let (server, port) =
        common::spawn_listening_guarded(|port| start_moon(port, dir, shards, "unlimited"));
    (server, ready(port))
}

/// An error that tells the client its write is not in the log: refused up
/// front, or (while a rewrite starts, when replies wait for their record) the
/// write whose own record failed.
fn not_logged(reply: &str) -> bool {
    reply.starts_with("-MISCONF Errors writing to the AOF file")
        || reply.starts_with("-ERR AOF fsync failed; write not durable")
}

/// 1000 incompressible bytes, so the base a rewrite writes is as large as the
/// data.
fn noise(seed: &mut u64) -> String {
    (0..1000)
        .map(|_| {
            *seed ^= *seed << 13;
            *seed ^= *seed >> 7;
            *seed ^= *seed << 17;
            char::from(b'!' + (*seed % 90) as u8)
        })
        .collect()
}

fn refuses_writes(shards: usize) {
    let dir = tempfile::tempdir().expect("tempdir");
    let (server, port) =
        common::spawn_listening_guarded(|port| start_moon(port, dir.path(), shards, LIMIT_BLOCKS));
    let mut c = ready(port);
    std::thread::sleep(Duration::from_millis(300));
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    let mut value = || noise(&mut seed);
    let first = value();
    let mut acked = Vec::new();
    let mut refused_since = None::<Instant>;
    // Per fault, the last write acknowledged before it: only that one's own
    // flush can have failed after its reply.
    let mut at_risk = Vec::new();
    // Write until refused for 7 s without a break: longer than the retry of a
    // failed rewrite, so the dataset itself no longer fits.
    while refused_since.is_none_or(|t| t.elapsed() < Duration::from_secs(7)) {
        assert!(
            acked.len() < 3000 * shards,
            "writes were acknowledged long after the AOF stopped growing"
        );
        let key = format!("k{}", acked.len());
        let v = if acked.is_empty() {
            first.clone()
        } else {
            value()
        };
        let reply = c.send(&["SET", &key, &v]);
        if reply.starts_with("+OK") {
            acked.push(key);
            refused_since = None;
            continue;
        }
        assert!(not_logged(&reply), "{reply}");
        if refused_since.is_none() {
            refused_since = Some(Instant::now());
            at_risk.extend(acked.last().cloned());
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    for cmd in [
        &["SET", "after", "v"][..],
        &["DEL", "k0"],
        &["INCR", "n"],
        &["HSET", "h", "f", "v"],
    ] {
        let reply = c.send(cmd);
        assert!(reply.starts_with("-MISCONF"), "{cmd:?}: {reply}");
    }
    // Neither a transaction nor a script gets around it.
    for cmd in [&["MULTI"][..], &["GET", "k0"], &["SET", "{k0}after", "v"]] {
        let reply = c.send(cmd);
        assert!(reply.starts_with('+'), "{cmd:?}: {reply}");
    }
    let reply = c.send(&["EXEC"]);
    assert!(reply.starts_with("-EXECABORT"), "{reply}");
    let set = "return redis.call('SET', KEYS[1], 'v')";
    let reply = c.send(&["EVAL", set, "1", "{k0}after"]);
    assert!(reply.contains("MISCONF"), "{reply}");
    assert!(c.send(&["EXISTS", "{k0}after"]).starts_with(":0"));
    let get = "return redis.call('GET', KEYS[1])";
    assert!(c.send(&["EVAL", get, "1", "k0"]).contains(&first));
    assert!(c.send(&["GET", "k0"]).contains(&first), "reads must answer");
    let info = c.send(&["INFO", "persistence"]);
    assert!(info.contains("aof_last_write_status:err"), "{info}");

    let (_server, mut c) = restart(server, port, dir.path(), shards);
    let missing: Vec<&String> = acked
        .iter()
        .filter(|k| !c.send(&["EXISTS", k]).starts_with(":1"))
        .collect();
    assert!(
        missing.iter().all(|k| at_risk.contains(k)),
        "{} of {} acknowledged writes lost: {missing:?}",
        missing.len(),
        acked.len()
    );
    assert!(c.send(&["SET", "after", "v"]).starts_with("+OK"));
}

fn heals(shards: usize) {
    const KEYS: usize = 40;
    let dir = tempfile::tempdir().expect("tempdir");
    let (server, port) =
        common::spawn_listening_guarded(|port| start_moon(port, dir.path(), shards, LIMIT_BLOCKS));
    let mut c = ready(port);
    std::thread::sleep(Duration::from_millis(300));
    let pad = "v".repeat(1000);
    let mut last: Vec<String> = vec![String::new(); KEYS];
    let (mut refused, mut healed) = (0usize, 0usize);
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut i = 0usize;
    // Until the log hit the limit and recovered twice.
    while healed < 2 {
        assert!(
            Instant::now() < deadline,
            "no recovery: {refused} refused, {healed} healed after {i} writes"
        );
        let k = i % KEYS;
        let value = format!("{i}:{pad}");
        let reply = c.send(&["SET", &format!("k{k}"), &value]);
        if reply.starts_with("+OK") {
            last[k] = value;
            healed += usize::from(refused > 0);
            refused = 0;
            i += 1;
        } else {
            assert!(not_logged(&reply), "{reply}");
            refused += 1;
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    let info = c.send(&["INFO", "persistence"]);
    assert!(info.contains("aof_last_write_status:ok"), "{info}");
    let (_server, mut c) = restart(server, port, dir.path(), shards);
    for (k, want) in last.iter().enumerate() {
        let got = c.send(&["GET", &format!("k{k}")]);
        assert!(
            got.contains(want.as_str()),
            "k{k}: want {:.12}, got {got:.20}",
            want
        );
    }
}

fn retries_a_failed_rewrite(shards: usize) {
    const TTL_MS: u64 = 12_000;
    let dir = tempfile::tempdir().expect("tempdir");
    let (server, port) =
        common::spawn_listening_guarded(|port| start_moon(port, dir.path(), shards, LIMIT_BLOCKS));
    let mut c = ready(port);
    std::thread::sleep(Duration::from_millis(300));
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    let mut refused_since = None::<Instant>;
    let mut n = 0usize;
    // Refused for 3 s without a break: the requested rewrite ran, and failed.
    let filled = Instant::now();
    while refused_since.is_none_or(|t| t.elapsed() < Duration::from_secs(3)) {
        assert!(
            filled.elapsed() < Duration::from_secs(60),
            "the log never stayed at the limit: {n} written"
        );
        let key = format!("k{n}");
        let ttl = TTL_MS.to_string();
        let reply = c.send(&["SET", &key, &noise(&mut seed), "PX", &ttl]);
        if reply.starts_with("+OK") {
            n += 1;
            refused_since = None;
        } else {
            assert!(not_logged(&reply), "{reply}");
            refused_since.get_or_insert_with(Instant::now);
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    let info = c.send(&["INFO", "persistence"]);
    assert!(info.contains("aof_last_bgrewrite_status:err"), "{info}");
    assert!(info.contains("aof_last_write_status:err"), "{info}");

    // The keys expire, and the retry comes every 5 s.
    let wait = Instant::now();
    loop {
        let reply = c.send(&["SET", "after", "v"]);
        if reply.starts_with("+OK") {
            break;
        }
        assert!(not_logged(&reply), "{reply}");
        assert!(
            wait.elapsed() < Duration::from_secs(40),
            "the failed rewrite was never retried"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    let info = c.send(&["INFO", "persistence"]);
    assert!(info.contains("aof_last_bgrewrite_status:ok"), "{info}");
    assert!(info.contains("aof_last_write_status:ok"), "{info}");
    let (_server, mut c) = restart(server, port, dir.path(), shards);
    assert!(c.send(&["GET", "after"]).contains("v"));
}

#[test]
#[ignore = "spawns real servers"]
fn a_failed_rewrite_is_retried_s1() {
    retries_a_failed_rewrite(1);
}

#[test]
#[ignore = "spawns real servers"]
fn a_failed_rewrite_is_retried_s4() {
    retries_a_failed_rewrite(4);
}

#[test]
#[ignore = "spawns real servers"]
fn a_write_fault_refuses_writes_s1() {
    refuses_writes(1);
}

#[test]
#[ignore = "spawns real servers"]
fn a_write_fault_refuses_writes_s4() {
    refuses_writes(4);
}

#[test]
#[ignore = "spawns real servers"]
fn a_write_fault_heals_s1() {
    heals(1);
}

#[test]
#[ignore = "spawns real servers"]
fn a_write_fault_heals_s4() {
    heals(4);
}
