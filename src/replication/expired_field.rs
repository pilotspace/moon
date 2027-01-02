//! Which expired hash field a write dropped, for the log.
//!
//! `HINCRBY`, `HINCRBYFLOAT` and `HSETNX` take a field past its deadline for
//! missing (`Database::drop_expired_hash_field`), and their reply does not say
//! so. A replica that judged by its own clock took the field for alive, or for
//! expired when the master had still counted on from it, and stayed different
//! for good. So the drop is logged ahead of the write, as redis does (`HDEL`,
//! or `DEL` when no live field was left), and a replica drops a field only
//! when told.
//!
//! The note is made while the command runs and taken by
//! `aof::serialize_effect_for_log`, which runs on the same thread before any
//! other command does. A write that is not logged leaves its note behind, so
//! each of the three commands forgets it first.

use std::cell::RefCell;

use bytes::Bytes;

thread_local! {
    static DROPPED: RefCell<Option<Bytes>> = const { RefCell::new(None) };
}

/// Start of a command that may drop a field.
#[inline]
pub(crate) fn forget() {
    DROPPED.with(|d| {
        if d.borrow().is_some() {
            *d.borrow_mut() = None;
        }
    });
}

/// The running command dropped `field` of the hash at `key`, or the whole key.
pub(crate) fn note_dropped(key: &[u8], field: Option<&[u8]>) {
    use crate::replication::reason_del::{serialize_del, serialize_hdel};
    let record = match field {
        Some(f) => serialize_hdel(key, &[Bytes::copy_from_slice(f)]),
        None => serialize_del(key),
    };
    DROPPED.with(|d| *d.borrow_mut() = Some(record));
}

/// The record that goes ahead of the write `cmd`, if it dropped a field.
#[inline]
pub(crate) fn take_record(cmd: &[u8]) -> Option<Bytes> {
    let drops = match cmd.len() {
        6 => cmd.eq_ignore_ascii_case(b"HSETNX"),
        7 => cmd.eq_ignore_ascii_case(b"HINCRBY"),
        12 => cmd.eq_ignore_ascii_case(b"HINCRBYFLOAT"),
        _ => false,
    };
    if drops {
        DROPPED.with(|d| d.borrow_mut().take())
    } else {
        None
    }
}
