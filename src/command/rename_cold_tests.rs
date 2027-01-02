//! `RENAME` / `RENAMENX` of keys that live in the cold tier.
//!
//! Both used to check the source with `exists`, which counts a cold key, and
//! then unwrap `remove`, which returns only a hot entry: one RENAME of a
//! spilled key panicked the shard and aborted the server.

use bytes::Bytes;

use super::{rename, renamenx};
use crate::command::keyspace::move_cmd::move_cold_tests::{
    cold_db, in_flight_db, is_ioerr, string_of,
};
use crate::protocol::Frame;
use crate::storage::Database;
use crate::storage::entry::{Entry, current_time_ms};

type Cmd = fn(&mut Database, &[Frame]) -> Frame;

fn ok() -> Frame {
    Frame::SimpleString(Bytes::from_static(b"OK"))
}

/// Each command with the reply of a rename that happened.
fn both() -> [(&'static str, Cmd, Frame); 2] {
    [
        ("RENAME", rename as Cmd, ok()),
        ("RENAMENX", renamenx as Cmd, Frame::Integer(1)),
    ]
}

fn args(src: &'static str, dst: &'static str) -> [Frame; 2] {
    [
        Frame::BulkString(Bytes::from_static(src.as_bytes())),
        Frame::BulkString(Bytes::from_static(dst.as_bytes())),
    ]
}

fn is_no_such_key(f: &Frame) -> bool {
    matches!(f, Frame::Error(e) if e.as_ref() == b"ERR no such key")
}

fn in_cold_index(db: &Database, key: &[u8]) -> bool {
    db.cold_index
        .as_ref()
        .is_some_and(|ci| ci.lookup(key).is_some())
}

fn expired(value: &'static [u8]) -> Entry {
    let mut e = Entry::new_string(Bytes::from_static(value));
    e.set_expires_at_ms(current_time_ms() - 1_000);
    e
}

#[test]
fn a_spilled_source_is_renamed_with_its_value() {
    for (name, cmd, renamed) in both() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut db = cold_db(dir.path(), 5, &[("k", "cold-v"), ("n", "neighbour")]);
        assert_eq!(cmd(&mut db, &args("k", "k2")), renamed, "{name}");
        assert_eq!(
            string_of(&mut db, b"k2").as_deref(),
            Some(&b"cold-v"[..]),
            "{name}"
        );
        assert!(!db.exists(b"k") && !in_cold_index(&db, b"k"), "{name}");
        assert_eq!(
            string_of(&mut db, b"n").as_deref(),
            Some(&b"neighbour"[..]),
            "{name}"
        );
    }
}

#[test]
fn an_in_flight_source_is_renamed_with_its_value() {
    for (name, cmd, renamed) in both() {
        let mut db = in_flight_db(b"k", b"inflight-v");
        assert_eq!(cmd(&mut db, &args("k", "k2")), renamed, "{name}");
        assert_eq!(
            string_of(&mut db, b"k2").as_deref(),
            Some(&b"inflight-v"[..]),
            "{name}"
        );
        assert!(!db.exists(b"k"), "{name}");
        assert!(
            !db.spill_inflight_is_newest(b"k", 7),
            "{name}: the spill's completion cannot publish the old name again"
        );
    }
}

/// The hot copy overwrote the spilled one, then expired: the key is gone, and
/// neither the expired value nor the one it replaced may be renamed.
#[test]
fn an_expired_source_over_a_cold_copy_is_a_missing_key() {
    for (name, cmd, _) in both() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut db = cold_db(dir.path(), 5, &[("k", "old")]);
        db.set(b"k", expired(b"new"));
        assert!(in_cold_index(&db, b"k"), "fixture: {name}");
        let reply = cmd(&mut db, &args("k", "k2"));
        assert!(is_no_such_key(&reply), "{name} answered {reply:?}");
        assert!(!db.exists(b"k2"), "{name}");
    }
}

#[test]
fn renamenx_onto_a_cold_destination_answers_0_and_keeps_both() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut db = cold_db(dir.path(), 5, &[("k", "src-v"), ("d", "dst-v")]);
    assert_eq!(renamenx(&mut db, &args("k", "d")), Frame::Integer(0));
    assert_eq!(string_of(&mut db, b"k").as_deref(), Some(&b"src-v"[..]));
    assert_eq!(string_of(&mut db, b"d").as_deref(), Some(&b"dst-v"[..]));
}

#[test]
fn renamenx_onto_an_expired_destination_over_a_cold_copy_renames() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut db = cold_db(dir.path(), 5, &[("k", "src-v"), ("d", "old")]);
    db.set(b"d", expired(b"new"));
    assert!(in_cold_index(&db, b"d"), "fixture");
    assert_eq!(renamenx(&mut db, &args("k", "d")), Frame::Integer(1));
    assert_eq!(string_of(&mut db, b"d").as_deref(), Some(&b"src-v"[..]));
    assert!(!in_cold_index(&db, b"d"), "the replaced copy is gone");
}

#[test]
fn rename_replaces_a_cold_destination() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut db = cold_db(dir.path(), 5, &[("k", "src-v"), ("d", "dst-v")]);
    assert_eq!(rename(&mut db, &args("k", "d")), ok());
    assert_eq!(string_of(&mut db, b"d").as_deref(), Some(&b"src-v"[..]));
    assert!(!db.exists(b"k"));
}

#[test]
fn an_unreadable_cold_source_answers_ioerr_and_keeps_both_keys() {
    for (name, cmd, _) in both() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut db = cold_db(dir.path(), 5, &[("k", "cold-v")]);
        std::fs::remove_file(dir.path().join("data").join("heap-000005.mpf")).expect("rm file");
        db.set(b"d", Entry::new_string(Bytes::from_static(b"dst-v")));
        let reply = cmd(&mut db, &args("k", "d"));
        assert!(is_ioerr(&reply), "{name} answered {reply:?}");
        assert!(in_cold_index(&db, b"k"), "{name}: the source stays indexed");
        assert_eq!(
            string_of(&mut db, b"d").as_deref(),
            Some(&b"dst-v"[..]),
            "{name}"
        );
        assert!(
            db.take_cold_fault().is_none(),
            "{name}: the fault was answered here, not left for the next command"
        );
    }
}

#[test]
fn a_missing_source_is_still_no_such_key() {
    for (name, cmd, _) in both() {
        let reply = cmd(&mut Database::new(), &args("k", "k2"));
        assert!(is_no_such_key(&reply), "{name} answered {reply:?}");
    }
}
