//! A hash field past its deadline is missing for a write, whether the sweep has
//! removed it yet or not.
//!
//! Reads hid such a field; `HINCRBY`, `HINCRBYFLOAT` and `HSETNX` used its old
//! value, and what they wrote was removed with the old deadline up to a sweep
//! later. Each case runs before and after the sweep and must answer and leave
//! the same.

use bytes::Bytes;

use crate::command::{DispatchResult, dispatch};
use crate::persistence::replay::clock::{observe_log_ts, pin_replay_clock_ms};
use crate::protocol::Frame;
use crate::storage::Database;

fn run(db: &mut Database, line: &str) -> Frame {
    let mut words = line
        .split(' ')
        .map(|w| Bytes::copy_from_slice(w.as_bytes()));
    let cmd = words.next().expect("a command name");
    let args: Vec<Frame> = words.map(Frame::BulkString).collect();
    match dispatch(db, &cmd, &args, &mut 0, 16) {
        DispatchResult::Response(f) | DispatchResult::Quit(f) => f,
    }
}

/// `K` holds `f`, whose deadline has just passed, and `g` if `other`.
fn expired(other: bool) -> Database {
    let mut db = Database::new();
    db.refresh_now();
    run(&mut db, "HSET K f 1");
    if other {
        run(&mut db, "HSET K g 2");
    }
    run(&mut db, "PEXPIRE K 9000000");
    run(&mut db, "HPEXPIRE K 1000 FIELDS 1 f");
    let now = db.now_ms();
    db.set_cached_now_ms_for_test(now + 1_000);
    db
}

fn sweep(db: &mut Database) {
    crate::server::expiration::expire_cycle_direct(db, &mut |_| {});
}

fn left(db: &mut Database) -> String {
    let f = run(db, "HGET K f");
    let g = run(db, "HGET K g");
    let ttl = run(db, "HPTTL K FIELDS 1 f");
    let key_ttl = run(db, "PEXPIRETIME K") != Frame::Integer(-1);
    format!("{f:?} {g:?} field ttl {ttl:?} key ttl {key_ttl}")
}

#[test]
fn a_write_finds_an_expired_field_missing_before_the_sweep_too() {
    const LINES: &[&str] = &[
        "HINCRBY K f 9",
        "HINCRBYFLOAT K f 1.5",
        "HSETNX K f 9",
        "HGETDEL K FIELDS 1 f",
        "HPERSIST K FIELDS 1 f",
        "HPEXPIRE K 50000 FIELDS 1 f",
        "HPEXPIRE K 50000 XX FIELDS 1 f",
        "HPEXPIRE K 0 FIELDS 1 f",
        "HGETEX K PERSIST FIELDS 1 f",
    ];
    for other in [true, false] {
        for line in LINES {
            let mut early = expired(other);
            let mut late = expired(other);
            sweep(&mut late);
            assert_eq!(run(&mut early, line), run(&mut late, line), "{line}");
            // What was written outlives the sweep that was still due.
            sweep(&mut early);
            assert_eq!(left(&mut early), left(&mut late), "{line}, other={other}");
            assert_eq!(
                early.estimated_memory(),
                late.estimated_memory(),
                "{line}, other={other}: memory"
            );
        }
    }
}

/// A field that is still alive keeps its value and its deadline.
#[test]
fn a_live_field_is_still_counted_on() {
    let mut db = expired(true);
    run(&mut db, "HPEXPIRE K 50000 FIELDS 1 g");
    assert_eq!(run(&mut db, "HINCRBY K g 3"), Frame::Integer(5));
    assert_eq!(run(&mut db, "HSETNX K g 3"), Frame::Integer(0));
    assert_ne!(
        run(&mut db, "HPTTL K FIELDS 1 g"),
        Frame::Array(vec![Frame::Integer(-1)].into())
    );
}

/// The last field deleted by a past deadline takes the key with it.
#[test]
fn no_empty_hash_is_left_by_a_past_deadline() {
    for line in [
        "HPEXPIRE K 0 FIELDS 1 f",
        "HPEXPIREAT K 1 FIELDS 1 f",
        "HGETEX K PXAT 1 FIELDS 1 f",
    ] {
        let mut db = Database::new();
        db.refresh_now();
        run(&mut db, "HSET K f 1");
        run(&mut db, line);
        assert_eq!(run(&mut db, "EXISTS K"), Frame::Integer(0), "{line}");
    }
}

/// A refused condition keeps the field, even if the deadline is past.
#[test]
fn a_past_deadline_deletes_only_if_its_condition_holds() {
    for (line, deletes) in [
        ("HPEXPIREAT K 1 GT FIELDS 1 g", false),
        ("HPEXPIREAT K 1 XX FIELDS 1 g", false),
        ("HPEXPIREAT K 1 NX FIELDS 1 g", true),
        ("HPEXPIREAT K 1 LT FIELDS 1 g", true),
    ] {
        let mut db = expired(true);
        let code = if deletes { 2 } else { -2 };
        assert_eq!(
            run(&mut db, line),
            Frame::Array(vec![Frame::Integer(code)].into())
        );
        let gone = Frame::Integer(i64::from(!deletes));
        assert_eq!(run(&mut db, "HEXISTS K g"), gone, "{line}");
    }
}

/// A hash whose last field expired is reported removed, so that it is logged:
/// a replay that still finds it refuses whatever took its place.
#[test]
fn the_sweep_reports_a_hash_it_removes() {
    let removed = |db: &mut Database| {
        let mut keys = Vec::new();
        crate::server::expiration::expire_cycle_direct(db, &mut |k| keys.push(k.to_vec()));
        keys
    };
    assert_eq!(removed(&mut expired(false)), [b"K".to_vec()]);
    assert!(removed(&mut expired(true)).is_empty());
}

/// A record with a known time is judged by it. One from a log without times may
/// have been written before the deadline, so it still finds the field.
#[test]
fn a_replay_judges_a_field_by_the_time_of_the_record() {
    let mut db = expired(true);
    let _pin = pin_replay_clock_ms(db.now_ms());
    assert_eq!(run(&mut db, "HINCRBY K f 9"), Frame::Integer(10));
    let mut db = expired(true);
    assert!(observe_log_ts(db.now_ms()));
    assert_eq!(run(&mut db, "HINCRBY K f 9"), Frame::Integer(9));
}

/// The records that `line` is logged and replicated as.
fn logged(db: &mut Database, line: &str) -> Vec<String> {
    let reply = run(db, line);
    let words = line
        .split(' ')
        .map(|w| Frame::BulkString(Bytes::copy_from_slice(w.as_bytes())));
    let frame = Frame::Array(words.collect::<Vec<_>>().into());
    crate::persistence::aof::serialize_effect_for_log(&frame, &reply)
        .iter()
        .map(|r| {
            let text = String::from_utf8_lossy(r);
            let words: Vec<&str> = text.split("\r\n").skip(2).step_by(2).collect();
            words.join(" ")
        })
        .collect()
}

/// The reply does not say that an expired field was dropped, so the log does.
#[test]
fn a_dropped_field_is_logged_before_the_write() {
    for line in ["HINCRBY K f 9", "HINCRBYFLOAT K f 1.5", "HSETNX K f 9"] {
        assert_eq!(logged(&mut expired(true), line), ["HDEL K f", line]);
        assert_eq!(logged(&mut expired(false), line), ["DEL K", line]);
        // A drop that was not logged does not turn up in the next record.
        run(&mut expired(true), line);
        let other = line.replace(" f ", " g ");
        assert_eq!(logged(&mut expired(true), &other), [other.as_str()]);
    }
}

/// A replica that is late finds the deadline of a write its master made in time
/// already passed. It does what it is told, and hides the field by its clock.
#[test]
fn a_late_replica_does_not_drop_a_field_by_itself() {
    let codes = |n| Frame::Array(vec![Frame::Integer(n)].into());
    for (line, reply, left) in [
        ("HINCRBY K f 9", Frame::Integer(10), None),
        ("HSETNX K f 9", Frame::Integer(0), None),
        ("HPERSIST K FIELDS 1 f", codes(1), Some("1")),
        (
            "HPEXPIREAT K 99999999999999 FIELDS 1 f",
            codes(1),
            Some("1"),
        ),
        ("HPEXPIREAT K 5 FIELDS 1 f", codes(1), None),
    ] {
        let mut db = expired(true);
        {
            let _master = crate::replication::apply::master_stream_scope_for_test();
            assert_eq!(run(&mut db, line), reply, "{line}");
        }
        let want = left.map_or(Frame::Null, |v: &str| {
            Frame::BulkString(Bytes::copy_from_slice(v.as_bytes()))
        });
        assert_eq!(run(&mut db, "HGET K f"), want, "{line}");
    }
}

/// The sweep names the fields it took from a hash that stays.
#[test]
fn the_sweep_reports_the_fields_it_removes() {
    let mut db = expired(true);
    let mut got = Vec::new();
    crate::server::expiration::expire_cycle_direct_scaled(
        &mut db,
        &mut |k, fields| got.push((k.to_vec(), fields.to_vec())),
        1,
    );
    assert_eq!(got, [(b"K".to_vec(), vec![Bytes::from_static(b"f")])]);
}
