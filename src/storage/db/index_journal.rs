//! Which keys the search indexes still have to forget (moon#1243).
//!
//! The vector and text indexes (`FT.*`) live next to the keyspace, not in it,
//! so a hash that leaves the keyspace has to be taken out of them by someone.
//! Naming the commands that remove keys does not work: besides `DEL` and
//! `UNLINK` a hash also goes by expiry (active, lazy, on the write path, in
//! the cold tier), eviction, `HDEL` of its last field, `RENAME`, `MOVE`, an
//! overwriting `SET`, and any of those inside a script or issued by another
//! shard's thread through the shared write plane. Each missing name was a
//! document that stayed searchable until a restart.
//!
//! So the record is made where a hash physically leaves the table, in this
//! database, under the lock the writer already holds. The shard that owns the
//! indexes reads it back (`shard::index_sync`) after its own writes, on its
//! expiry tick, and — the one that makes results exact — before every `FT.*`
//! command it serves.
//!
//! A record is a hint, not a verdict: the reader looks the key up again, so a
//! key that was removed and re-created, or only moved to the cold tier, keeps
//! its document.
//!
//! Expiry needs one more thing. A key past its deadline is logically gone at
//! once but stays in the table until a sweep reaps it (on a replica, until the
//! master says so). [`Database::due_for_index`] hands out the keys whose
//! deadline has passed since the last time it was asked; the deadline index is
//! ordered, so that is a range read, not a scan.
//!
//! Writes are recorded too, when no hook can index them from the command: an
//! `HINCRBY` does not name the new value, a `RENAME` does not name any value,
//! and a write inside a script runs no hook at all. See [`Written`].
//!
//! Nothing is recorded until [`arm_index_journal`] is called, which a shard
//! does when it restores an index or serves its first `FT.*` command.

use std::cell::Cell;
use std::collections::BTreeSet;
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, Ordering};

use super::{Database, expiry_index};
use crate::protocol::Frame;
use crate::storage::compact_key::CompactKey;
use crate::storage::entry::Entry;

/// Raised once, never lowered: some shard of this process has used `FT.*`.
static ARMED: AtomicBool = AtomicBool::new(false);

thread_local! {
    /// This thread recorded something since [`take_recorded_here`]. Lets the
    /// write path skip the database lock when there is nothing to do.
    static RECORDED_HERE: Cell<bool> = const { Cell::new(false) };
}

/// Start recording. Idempotent; one relaxed load once armed.
#[inline]
pub(crate) fn arm_index_journal() {
    if !ARMED.load(Ordering::Relaxed) {
        ARMED.store(true, Ordering::Relaxed);
    }
}

/// Whether removals are being recorded.
#[inline]
pub(crate) fn index_journal_armed() -> bool {
    ARMED.load(Ordering::Relaxed)
}

/// Whether this thread recorded something since the last call.
#[inline]
pub(crate) fn take_recorded_here() -> bool {
    RECORDED_HERE.with(|c| c.replace(false))
}

/// A write the indexes still have to follow. Like a removal it is a hint: the
/// reader indexes what the key holds by then.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Written {
    pub(crate) key: CompactKey,
    /// The one field written or deleted; `None` when the whole value arrived.
    pub(crate) field: Option<CompactKey>,
}

/// One database's pending index work. See the module docs.
#[derive(Default)]
pub(super) struct IndexJournal {
    /// Keys whose hash left the table, oldest first.
    removed: Vec<CompactKey>,
    /// Writes no index hook covers, oldest first.
    written: Vec<Written>,
    /// Hot deadlines up to and including this one were already handed out.
    due_through_ms: u64,
    /// `(deadline, key)` of hashes moved to the cold tier with a TTL. They
    /// are not in the hot deadline index, and the cold sweep runs once a
    /// minute.
    tiered_deadlines: BTreeSet<(u64, CompactKey)>,
}

impl IndexJournal {
    /// The table was emptied; `FLUSHDB` clears the indexes itself.
    pub(super) fn clear(&mut self) {
        *self = Self::default();
    }

    /// A deadline was indexed. One at or below the mark would never be handed
    /// out (the writer's cached clock can trail the clock the mark was set by).
    #[inline]
    pub(super) fn note_deadline(&mut self, ts: u64) {
        if ts <= self.due_through_ms {
            self.due_through_ms = ts.saturating_sub(1);
        }
    }
}

impl Database {
    /// `old` is leaving the table under `key`, or being overwritten.
    #[inline]
    pub(super) fn journal_removed(&mut self, key: &[u8], old: &Entry) {
        if index_journal_armed() && old.value.is_indexable() {
            self.journal_key(key);
        }
    }

    /// A cold-tier copy of `key` was dropped; its type is not known here.
    #[inline]
    pub(super) fn journal_removed_cold(&mut self, key: &[u8]) {
        if index_journal_armed() {
            self.journal_key(key);
        }
    }

    /// Fields left the hash under `key` by expiry or `HGETDEL`, which no
    /// index hook sees: the reader re-derives the document.
    #[inline]
    pub(in crate::storage) fn journal_removed_fields(&mut self, key: &[u8]) {
        if index_journal_armed() {
            self.journal_key(key);
        }
    }

    /// The JSON document under `key` was written. Unlike an `HSET`, whose
    /// fields its callers index, the reader derives the document again from
    /// the keyspace, so this covers every way a JSON command can be run.
    #[inline]
    pub(crate) fn journal_json_written(&mut self, key: &[u8]) {
        if index_journal_armed() {
            self.journal_key(key);
        }
    }

    /// `field` of the hash under `key` was written or deleted by a command
    /// whose callers cannot index it from its arguments.
    #[inline]
    pub(crate) fn journal_field_written(&mut self, key: &[u8], field: &[u8]) {
        if index_journal_armed() {
            self.journal_written(key, Some(field));
        }
    }

    /// A whole value arrived under `key` from somewhere else (`RENAME`,
    /// `COPY`, `MOVE`), so the command does not say what it holds.
    #[inline]
    pub(crate) fn journal_value_arrived(&mut self, key: &[u8]) {
        if index_journal_armed() && self.data.get(key).is_some_and(|e| e.value.is_indexable()) {
            self.journal_written(key, None);
        }
    }

    /// Record what a hash command run by a script changed: scripts run none of
    /// the hooks a connection's write does. `cmd` succeeded.
    #[inline]
    pub(crate) fn journal_script_write(&mut self, cmd: &[u8], args: &[Frame]) {
        if index_journal_armed() {
            self.journal_script_hash_write(cmd, args);
        }
    }

    #[cold]
    fn journal_script_hash_write(&mut self, cmd: &[u8], args: &[Frame]) {
        let Some((Frame::BulkString(key), rest)) = args.split_first() else {
            return;
        };
        let step = if cmd.eq_ignore_ascii_case(b"HDEL") {
            1
        } else if [&b"HSET"[..], b"HMSET", b"HSETNX"]
            .iter()
            .any(|c| cmd.eq_ignore_ascii_case(c))
        {
            2
        } else {
            if cmd.eq_ignore_ascii_case(b"RESTORE") {
                self.journal_value_arrived(key);
            }
            return;
        };
        for field in rest.iter().step_by(step) {
            if let Frame::BulkString(field) = field {
                self.journal_written(key, Some(field));
            }
        }
    }

    fn journal_written(&mut self, key: &[u8], field: Option<&[u8]>) {
        RECORDED_HERE.with(|c| c.set(true));
        let repeated = self.index_journal.written.last().is_some_and(|w| {
            w.key.as_bytes() == key && w.field.as_ref().map(CompactKey::as_bytes) == field
        });
        if !repeated {
            self.index_journal.written.push(Written {
                key: CompactKey::from(key),
                field: field.map(CompactKey::from),
            });
        }
    }

    pub(super) fn journal_key(&mut self, key: &[u8]) {
        RECORDED_HERE.with(|c| c.set(true));
        if self
            .index_journal
            .removed
            .last()
            .is_none_or(|k| k.as_bytes() != key)
        {
            self.index_journal.removed.push(CompactKey::from(key));
        }
    }

    /// `key` left hot RAM for the cold tier, not the keyspace: withdraw the
    /// record its removal just made and watch its deadline instead.
    pub(crate) fn journal_tiered(&mut self, key: &[u8], ttl_ms: Option<u64>) {
        if self
            .index_journal
            .removed
            .pop_if(|k| k.as_bytes() == key)
            .is_some()
            && let Some(ttl) = ttl_ms
        {
            self.index_journal
                .tiered_deadlines
                .insert((ttl, CompactKey::from(key)));
        }
    }

    /// The tiered copy of `key` is about to go: stop watching its deadline.
    /// Call while its TTL can still be read. One load when nothing is watched.
    #[inline]
    pub(super) fn forget_tiered_deadline(&mut self, key: &[u8]) {
        if self.index_journal.tiered_deadlines.is_empty() {
            return;
        }
        let in_flight = self.spill_inflight.get(key).and_then(|p| p.ttl_ms);
        let landed = self.cold_index.as_ref().and_then(|ci| ci.lookup(key));
        for ttl in [in_flight, landed.and_then(|loc| loc.ttl_ms)]
            .into_iter()
            .flatten()
        {
            self.index_journal
                .tiered_deadlines
                .remove(&(ttl, CompactKey::from(key)));
        }
    }

    /// Run `f`, which moves a value between tiers and removes nothing, and
    /// drop the records it made.
    pub(super) fn without_index_removals(&mut self, f: impl FnOnce(&mut Self)) {
        let before = self.index_journal.removed.len();
        f(self);
        self.index_journal.removed.truncate(before);
    }

    /// Withdraw every record of `key`: the caller rebuilds its documents.
    pub(crate) fn forget_index_removal(&mut self, key: &[u8]) {
        self.index_journal.removed.retain(|k| k.as_bytes() != key);
        self.index_journal
            .written
            .retain(|w| w.key.as_bytes() != key);
    }

    /// Whether [`Self::take_index_removals`] or [`Self::take_index_writes`]
    /// would hand out anything.
    pub(crate) fn has_index_work(&self, now_ms: u64) -> bool {
        let j = &self.index_journal;
        !j.removed.is_empty()
            || !j.written.is_empty()
            || j.tiered_deadlines.first().is_some_and(|d| d.0 < now_ms)
            || self.due_for_index(now_ms).next().is_some()
            || self
                .cold_index
                .as_ref()
                .is_some_and(|ci| !ci.expired_unindexed.is_empty())
    }

    /// Hand out the keys to check against the indexes: every recorded removal
    /// and every key whose deadline passed since the last call.
    pub(crate) fn take_index_removals(&mut self, now_ms: u64) -> Vec<CompactKey> {
        let mut keys = std::mem::take(&mut self.index_journal.removed);
        keys.extend(self.due_for_index(now_ms).cloned());
        let j = &mut self.index_journal;
        j.due_through_ms = j.due_through_ms.max(now_ms);
        // A cold copy is alive through its deadline (`now_ms <= ttl`).
        while j.tiered_deadlines.first().is_some_and(|d| d.0 < now_ms) {
            keys.extend(j.tiered_deadlines.pop_first().map(|d| d.1));
        }
        if let Some(ci) = self.cold_index.as_mut() {
            let swept = std::mem::take(&mut ci.expired_unindexed);
            keys.extend(swept.iter().map(|k| CompactKey::from(k.as_ref())));
        }
        keys
    }

    /// Hand out the recorded writes, oldest first.
    pub(crate) fn take_index_writes(&mut self) -> Vec<Written> {
        std::mem::take(&mut self.index_journal.written)
    }

    /// Put back writes a bounded caller did not get to.
    pub(crate) fn restore_index_writes(&mut self, writes: impl Iterator<Item = Written>) {
        self.index_journal.written.extend(writes);
    }

    /// Put back keys a bounded caller did not get to.
    pub(crate) fn restore_index_removals(&mut self, keys: impl Iterator<Item = CompactKey>) {
        self.index_journal.removed.extend(keys);
    }

    /// Hot keys whose deadline is in `(due_through_ms, now_ms]`.
    fn due_for_index(&self, now_ms: u64) -> impl Iterator<Item = &CompactKey> {
        let from = self.index_journal.due_through_ms.saturating_add(1);
        // `range` panics on an inverted range (the clock stepped back).
        let to = now_ms.saturating_add(1).max(from);
        let lo = expiry_index::lookup(from, b"");
        let hi = expiry_index::lookup(to, b"");
        self.expiry_index
            .range::<dyn expiry_index::ExpiryLookup, _>((
                Bound::Included(&lo as &dyn expiry_index::ExpiryLookup),
                Bound::Excluded(&hi as &dyn expiry_index::ExpiryLookup),
            ))
            .map(|p| &p.key)
    }

    /// Exchange two slots' journals back after `SWAPDB` moved the contents:
    /// an index belongs to a slot. Both deadline marks restart, since the
    /// deadlines did move.
    pub(crate) fn swap_index_journals(a: &mut Database, b: &mut Database) {
        std::mem::swap(&mut a.index_journal, &mut b.index_journal);
        std::mem::swap(
            &mut a.index_journal.tiered_deadlines,
            &mut b.index_journal.tiered_deadlines,
        );
        a.index_journal.due_through_ms = 0;
        b.index_journal.due_through_ms = 0;
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::storage::entry::current_time_ms;

    fn hash(db: &mut Database, key: &[u8]) {
        let map = db.get_or_create_hash(key).unwrap();
        map.insert(Bytes::from_static(b"f"), Bytes::from_static(b"v"));
    }

    fn taken(db: &mut Database, now_ms: u64) -> Vec<Vec<u8>> {
        db.take_index_removals(now_ms)
            .iter()
            .map(|k| k.as_bytes().to_vec())
            .collect()
    }

    #[test]
    fn every_way_out_of_the_table_is_recorded_for_hashes_only() {
        arm_index_journal();
        let now = current_time_ms();
        let mut db = Database::new();
        for k in [&b"h1"[..], b"h2", b"h3", b"h4"] {
            hash(&mut db, k);
        }
        db.set_string(b"s", Bytes::from_static(b"x"));
        let _ = take_recorded_here();
        db.remove(b"s");
        assert!(!db.has_index_work(now), "a string has no document");
        assert!(!take_recorded_here());

        db.remove(b"h1");
        db.unlink(b"h2");
        db.remove_lazily(b"h3");
        db.set_string(b"h4", Bytes::from_static(b"now a string"));
        assert!(take_recorded_here());
        assert!(db.has_index_work(now));
        assert_eq!(taken(&mut db, now), [b"h1", b"h2", b"h3", b"h4"]);
        assert!(!db.has_index_work(now), "handed out once");
    }

    #[test]
    fn a_scripts_hash_writes_are_recorded_by_field() {
        arm_index_journal();
        let now = current_time_ms();
        let mut db = Database::new();
        let args = |parts: &[&'static str]| -> Vec<Frame> {
            let bulk = |p: &&'static str| Frame::BulkString(Bytes::from_static(p.as_bytes()));
            parts.iter().map(bulk).collect()
        };
        db.journal_script_write(b"hset", &args(&["h", "a", "1", "b", "2"]));
        db.journal_script_write(b"HDEL", &args(&["h", "b", "c"]));
        db.journal_script_write(b"SET", &args(&["h", "x"]));
        assert!(db.has_index_work(now));
        let fields: Vec<Vec<u8>> = db
            .take_index_writes()
            .iter()
            .map(|w| w.field.as_ref().unwrap().as_bytes().to_vec())
            .collect();
        // `b` twice in a row is one record.
        assert_eq!(fields, [b"a", b"b", b"c"]);

        // A value no index covers is not worth a record.
        db.set_string(b"s", Bytes::from_static(b"x"));
        db.journal_value_arrived(b"s");
        assert!(!db.has_index_work(now));
        hash(&mut db, b"h");
        db.journal_value_arrived(b"h");
        assert_eq!(db.take_index_writes().len(), 1);
    }

    #[test]
    fn a_passed_deadline_is_handed_out_once_and_before_any_sweep() {
        arm_index_journal();
        let now = current_time_ms();
        let mut db = Database::new();
        for (k, ttl) in [(&b"a"[..], now + 50), (b"b", now + 60), (b"c", now + 99)] {
            hash(&mut db, k);
            assert!(db.set_expiry(k, ttl));
        }
        assert!(!db.has_index_work(now + 49));
        assert_eq!(taken(&mut db, now + 60), [b"a", b"b"]);
        assert!(!db.has_index_work(now + 60));
        // A deadline indexed at or below the mark lowers it, so the key is
        // still handed out (and `b`, above it, again: records are hints).
        hash(&mut db, b"late");
        assert!(db.set_expiry(b"late", now + 55));
        assert_eq!(taken(&mut db, now + 60), [&b"late"[..], b"b"]);
        // The clock stepping back is not a panic and hands out nothing.
        assert!(!db.has_index_work(now));
    }

    #[test]
    fn a_tiered_hash_is_not_a_removal_until_its_deadline() {
        arm_index_journal();
        let now = current_time_ms();
        let mut db = Database::new();
        hash(&mut db, b"k");
        db.remove(b"k");
        db.journal_tiered(b"k", Some(now + 10));
        assert!(!db.has_index_work(now + 10));
        assert_eq!(taken(&mut db, now + 11), [b"k"]);
    }

    #[test]
    fn deleting_a_tiered_hash_records_it_and_drops_its_deadline_watch() {
        arm_index_journal();
        let now = current_time_ms();
        let mut db = Database::new();
        hash(&mut db, b"k");
        db.remove(b"k");
        db.journal_tiered(b"k", Some(now + 10));
        // Left RAM, not on disk yet: the in-flight record is the only copy.
        db.spill_inflight_mark(
            Bytes::from_static(b"k"),
            crate::storage::db::PendingSpill {
                req_id: 1,
                value_type: crate::persistence::kv_page::ValueType::Hash,
                value_bytes: Bytes::from_static(b"v"),
                ttl_ms: Some(now + 10),
            },
        );
        assert!(!db.has_index_work(now));
        db.remove(b"k");
        assert_eq!(taken(&mut db, now), [b"k"]);
        assert!(!db.has_index_work(now + 11), "no watch left");
    }

    #[test]
    fn promoting_a_hash_still_in_flight_drops_its_deadline_watch() {
        arm_index_journal();
        let now = current_time_ms();
        let mut db = Database::new();
        hash(&mut db, b"k");
        assert!(db.set_expiry(b"k", now + 60_000));
        let value_bytes = crate::storage::tiered::kv_serde::serialize_collection(
            &db.get(b"k").unwrap().value.as_redis_value(),
        )
        .unwrap();
        db.remove(b"k");
        db.journal_tiered(b"k", Some(now + 60_000));
        db.spill_inflight_mark(
            Bytes::from_static(b"k"),
            crate::storage::db::PendingSpill {
                req_id: 1,
                value_type: crate::persistence::kv_page::ValueType::Hash,
                value_bytes: value_bytes.into(),
                ttl_ms: Some(now + 60_000),
            },
        );
        assert_eq!(db.index_journal.tiered_deadlines.len(), 1);
        assert!(db.promote_inflight_if_present(b"k", now));
        assert!(db.index_journal.tiered_deadlines.is_empty());
        assert!(!db.has_index_work(now), "a promotion removes nothing");
        db.remove(b"k");
        assert_eq!(taken(&mut db, now), [b"k"]);
        assert!(!db.has_index_work(now + 60_001), "no watch left");
    }

    #[test]
    fn overwriting_a_hash_still_in_flight_records_it() {
        arm_index_journal();
        let now = current_time_ms();
        let mut db = Database::new();
        db.spill_inflight_mark(
            Bytes::from_static(b"k"),
            crate::storage::db::PendingSpill {
                req_id: 1,
                value_type: crate::persistence::kv_page::ValueType::Hash,
                value_bytes: Bytes::from_static(b"v"),
                ttl_ms: None,
            },
        );
        db.set_string(b"k", Bytes::from_static(b"now a string"));
        assert_eq!(taken(&mut db, now), [b"k"]);
        // A plain new key replaces nothing.
        db.set_string(b"new", Bytes::from_static(b"x"));
        assert!(!db.has_index_work(now));
    }
}
