//! Backup/restore workflow test.
//!
//! Validates: BGSAVE → copy snapshot → restore on fresh node → data parity.
//! Compares DBSIZE and every value (DEBUG DIGEST not yet implemented in Moon).
//!
//! The file to copy is `shard-<n>/shard-<n>.rrdshard` under `--dir`. BGSAVE does
//! not write a redis-style `dump.rdb`.

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpStream;
    use std::process::{Command, Stdio};
    use std::thread;
    use std::time::Duration;

    fn send_command(addr: &str, cmd: &str) -> String {
        let mut stream = TcpStream::connect(addr).expect("connect");
        stream.set_read_timeout(Some(Duration::from_secs(5))).ok();
        stream
            .write_all(format!("{}\r\n", cmd).as_bytes())
            .expect("write");
        stream.flush().ok();
        let reader = BufReader::new(&stream);
        let mut resp = String::new();
        for line in reader.lines() {
            match line {
                Ok(l) => {
                    resp.push_str(&l);
                    resp.push('\n');
                    if l.starts_with('+') || l.starts_with('-') || l.starts_with(':') {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
        resp
    }

    fn wait_until_listening(addr: &str) {
        for _ in 0..100 {
            if TcpStream::connect(addr).is_ok() {
                return;
            }
            thread::sleep(Duration::from_millis(100));
        }
        panic!("no server accepted connections on {addr} within 10 s");
    }

    /// GET through the inline protocol: the payload line of the bulk reply.
    fn get(addr: &str, key: &str) -> Option<String> {
        let stream = TcpStream::connect(addr).expect("connect");
        stream.set_read_timeout(Some(Duration::from_secs(5))).ok();
        (&stream)
            .write_all(format!("GET {key}\r\n").as_bytes())
            .expect("write");
        let mut lines = BufReader::new(&stream).lines();
        let header = lines.next()?.ok()?;
        if header == "$-1" || !header.starts_with('$') {
            return None;
        }
        lines.next()?.ok()
    }

    #[test]
    #[ignore] // Requires built moon binary
    fn backup_restore_parity() {
        let dir1 = tempfile::tempdir().unwrap();
        let dir2 = tempfile::tempdir().unwrap();

        // Start primary server
        let mut primary = Command::new("./target/release/moon")
            .args([
                "--port",
                "16500",
                "--shards",
                "1",
                "--dir",
                dir1.path().to_str().unwrap(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("start primary");

        wait_until_listening("127.0.0.1:16500");

        // Write data
        for i in 0..100 {
            send_command(
                "127.0.0.1:16500",
                &format!("SET backup_key_{} value_{}", i, i),
            );
        }

        let before = send_command("127.0.0.1:16500", "DBSIZE");

        // Trigger BGSAVE and poll for the shard snapshot (renamed into place
        // once complete)
        send_command("127.0.0.1:16500", "BGSAVE");
        let rdb_src = dir1.path().join("shard-0/shard-0.rrdshard");
        let poll_deadline = std::time::Instant::now() + Duration::from_secs(10);
        while std::time::Instant::now() < poll_deadline {
            if rdb_src.exists() {
                break;
            }
            thread::sleep(Duration::from_millis(100));
        }
        assert!(
            rdb_src.exists(),
            "the snapshot was not created within timeout"
        );

        // Copy the snapshot to the same place under an empty restore dir
        let rdb_dst = dir2.path().join("shard-0/shard-0.rrdshard");
        std::fs::create_dir_all(rdb_dst.parent().unwrap()).expect("create shard dir");
        std::fs::copy(&rdb_src, &rdb_dst).expect("copy snapshot");

        // Stop primary
        send_command("127.0.0.1:16500", "SHUTDOWN NOSAVE");
        let _ = primary.wait();

        // Start restore server from the copied snapshot
        let mut restore = Command::new("./target/release/moon")
            .args([
                "--port",
                "16501",
                "--shards",
                "1",
                "--dir",
                dir2.path().to_str().unwrap(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("start restore");

        wait_until_listening("127.0.0.1:16501");

        let after = send_command("127.0.0.1:16501", "DBSIZE");
        let wrong: Vec<u32> = (0..100)
            .filter(|i| {
                get("127.0.0.1:16501", &format!("backup_key_{i}")) != Some(format!("value_{i}"))
            })
            .collect();

        // Cleanup
        send_command("127.0.0.1:16501", "SHUTDOWN NOSAVE");
        let _ = restore.wait();

        // Verify parity
        assert_eq!(before.trim(), ":100", "the primary must hold all 100 keys");
        assert_eq!(
            before.trim(),
            after.trim(),
            "DBSIZE mismatch: primary={} restore={}",
            before.trim(),
            after.trim()
        );
        assert!(
            wrong.is_empty(),
            "restored keys with a wrong value: {wrong:?}"
        );
    }
}
