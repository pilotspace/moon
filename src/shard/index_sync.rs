//! Takes documents out of the vector and text indexes when their key leaves
//! the keyspace (moon#1243).
//!
//! `Database` records which hashes left it and which deadlines passed
//! (`storage::db::index_journal`, which also says why this is not a list of
//! command names). This module is the reader, on the shard that owns the
//! indexes. It runs at three points:
//!
//! - [`before_ft_command`]: ahead of every `FT.*` command, on every shard the
//!   command reaches. This is what makes results exact — no search can see a
//!   document whose key is gone or past its deadline.
//! - [`after_local_write`]: behind each local write, so a removal is applied
//!   before the next write can re-create the key.
//! - [`run_tick`]: on the expiry cadence, so a server nobody searches does not
//!   accumulate records.
//!
//! The same records carry the writes no command hook can index (`HINCRBY`,
//! `RENAME`, anything inside a script): see [`settle_write_group`].
//!
//! Each record is checked against the keyspace first: see [`settle`].
//!
//! The same points complete documents that got their first vector after their
//! other fields: see [`fill_first_vectors`].

use crate::protocol::Frame;
use crate::shard::slice::ShardSlice;
use crate::shard::spsc_handler::{auto_hdel_fields, auto_index_hset_public, fill_missing_payload};
use crate::shard::write_hooks::{
    HookKind, hash_as_hset_args, hook_kind, named_fields_as_args, reindex_key_from_keyspace,
    wrote_named_fields,
};
use crate::storage::compact_key::CompactKey;
use crate::storage::db::{Written, arm_index_journal, take_recorded_here};
use crate::storage::entry::current_time_ms;

/// Keys settled between two looks at the clock in [`run_tick`].
const TICK_CHUNK: usize = 16;
/// Wall-clock budget of one [`run_tick`] per database.
const TICK_BUDGET: std::time::Duration = std::time::Duration::from_millis(1);

/// How a removed key stands in the keyspace now.
enum Standing {
    /// Absent, expired, or of a type no index covers.
    Gone,
    /// In the cold tier or on its way there; the document is still right.
    Tiered,
    /// There again: written since the removal, or a JSON write.
    Recreated,
}

fn standing(db: &crate::storage::Database, key: &[u8], now_ms: u64) -> Standing {
    match db.peek_if_alive(key, now_ms) {
        Some(e) if e.value.is_indexable() => Standing::Recreated,
        Some(_) => Standing::Gone,
        None if db.cold_contains_alive(key, now_ms) => Standing::Tiered,
        None => Standing::Gone,
    }
}

/// Remove `key`'s documents from every index of database `db_index`.
fn drop_documents(s: &mut ShardSlice, key: &[u8], db_index: usize) {
    s.vector_store
        .mark_deleted_for_key_for_db(key, db_index as u8);
    s.text_store.remove_key_for_db(key, db_index as u8);
}

/// Bring one recorded key's documents in line with the keyspace.
///
/// A re-created hash is re-derived whole: its old document may hold fields the
/// new hash does not have.
fn settle(s: &mut ShardSlice, key: &[u8], db_index: usize, now_ms: u64) {
    let databases = std::sync::Arc::clone(&s.databases);
    let guard = databases.read(db_index);
    match standing(&guard, key, now_ms) {
        Standing::Tiered => {}
        Standing::Gone => {
            drop(guard);
            drop_documents(s, key, db_index);
        }
        Standing::Recreated => reindex_key_from_keyspace(
            &mut s.vector_store,
            &mut s.text_store,
            &guard,
            key,
            db_index,
        ),
    }
}

/// Complete documents whose first vector arrived after other fields: KNN
/// prefilters look a field up under the vector's id, and the `HSET` that made
/// the vector only carried its own fields.
fn fill_first_vectors(s: &mut ShardSlice, budget: Option<std::time::Duration>) {
    if !s.vector_store.has_first_vectors() {
        return;
    }
    let databases = std::sync::Arc::clone(&s.databases);
    let pending = s.vector_store.take_first_vectors();
    let floor = pending.len() / 4;
    let started = std::time::Instant::now();
    let mut pending = pending.into_iter().enumerate();
    for (i, (db_index, key)) in pending.by_ref() {
        let key = key.as_bytes();
        // A key gone since is settled as a removal.
        let args = hash_as_hset_args(&databases.read(db_index as usize), key);
        if let Some(args) = args {
            fill_missing_payload(&mut s.vector_store, key, &args, db_index);
        }
        if i >= floor
            && i % TICK_CHUNK == 0
            && budget.is_some_and(|limit| started.elapsed() >= limit)
        {
            break;
        }
    }
    s.vector_store
        .restore_first_vectors(pending.map(|(_, doc)| doc));
}

/// Apply every outstanding removal of database `db_index`. Call before an
/// `FT.*` command runs on this shard; the caller holds no database guard.
pub(crate) fn before_ft_command(s: &mut ShardSlice, db_index: usize) {
    arm_index_journal();
    crate::shard::index_backfill::first_slice(s);
    if db_index >= s.databases.db_count() {
        return;
    }
    let now_ms = current_time_ms();
    settle_recorded(s, db_index, now_ms);
    // After the above: indexing a recorded write can add a first vector.
    fill_first_vectors(s, None);
}

fn settle_recorded(s: &mut ShardSlice, db_index: usize, now_ms: u64) {
    // The shared guard first: a search that has nothing to settle must not
    // turn another shard's fast-path read away.
    if !s.databases.read(db_index).has_index_work(now_ms) {
        return;
    }
    let (keys, writes) = take_recorded(s, db_index, now_ms);
    if s.vector_store.is_empty() && s.text_store.index_count() == 0 {
        return;
    }
    for key in &keys {
        settle(s, key.as_bytes(), db_index, now_ms);
    }
    settle_writes(s, writes, &keys, db_index, now_ms);
}

fn take_recorded(s: &ShardSlice, db_index: usize, now_ms: u64) -> (Vec<CompactKey>, Vec<Written>) {
    let mut db = s.databases.write(db_index);
    (db.take_index_removals(now_ms), db.take_index_writes())
}

/// Index recorded writes, except of keys already derived whole (`settled`).
fn settle_writes(
    s: &mut ShardSlice,
    writes: Vec<Written>,
    settled: &[CompactKey],
    db_index: usize,
    now_ms: u64,
) {
    if writes.is_empty() {
        return;
    }
    let settled: std::collections::BTreeSet<&CompactKey> = settled.iter().collect();
    for group in writes.chunk_by(same_hash) {
        let derived = settled.contains(&group[0].key);
        settle_write_group(s, group, derived, db_index, now_ms);
    }
}

/// Neighbouring field writes of one hash are indexed as one `HSET`.
fn same_hash(a: &Written, b: &Written) -> bool {
    a.key == b.key && a.field.is_some() && b.field.is_some()
}

/// Bring what `group` (one [`same_hash`] run) wrote in line with the keyspace.
/// `derived`: the key's documents were just derived whole, if it was hot.
fn settle_write_group(
    s: &mut ShardSlice,
    group: &[Written],
    derived: bool,
    db_index: usize,
    now_ms: u64,
) {
    let key = group[0].key.as_bytes();
    let db_tag = db_index as u8;
    if s.vector_store
        .find_matching_index_names_for_db(key, db_tag)
        .is_empty()
        && s.text_store
            .find_matching_index_names_for_db(key, db_tag)
            .is_empty()
    {
        return;
    }
    let databases = std::sync::Arc::clone(&s.databases);
    if !databases.read(db_index).is_hot(key) {
        // Spilled since the write: the indexes still owe the value it took
        // to the cold tier. A key that is gone is recorded as a removal.
        let mut db = databases.write(db_index);
        if !db.promote_cold_if_present(key, now_ms) {
            let _ = db.take_cold_fault();
            return;
        }
    } else if derived {
        return;
    }
    let db = databases.read(db_index);
    let fields: smallvec::SmallVec<[&[u8]; 8]> = group
        .iter()
        .filter_map(|w| w.field.as_ref().map(CompactKey::as_bytes))
        .collect();
    if fields.is_empty() {
        reindex_key_from_keyspace(&mut s.vector_store, &mut s.text_store, &db, key, db_index);
        return;
    }
    let Some((held, absent)) = named_fields_as_args(&db, key, &fields) else {
        return;
    };
    drop(db);
    if absent.len() > 1 {
        auto_hdel_fields(&mut s.vector_store, &mut s.text_store, &absent, db_tag);
    }
    if held.len() > 1 {
        let _ = auto_index_hset_public(&mut s.vector_store, &mut s.text_store, key, &held, db_tag);
    }
}

/// Apply what the write `cmd args..` just removed from database `db_index`.
/// Call after every local write, before its other index hooks, holding no
/// database guard. One thread-local load when it removed no hash.
#[inline]
pub(crate) fn after_local_write(
    s: &mut ShardSlice,
    cmd: &[u8],
    args: &[Frame],
    db_index: usize,
    reply: &Frame,
) {
    if take_recorded_here() {
        settle_write(s, cmd, args, db_index, reply);
    }
}

/// Whether the hash `HSET` wrote holds no field but those `args` name.
fn names_every_field(s: &ShardSlice, args: &[Frame], db_index: usize) -> bool {
    fn name(field: &Frame) -> Option<&[u8]> {
        match field {
            Frame::BulkString(b) => Some(b),
            _ => None,
        }
    }
    let Some((Frame::BulkString(key), named)) = args.split_first() else {
        return true;
    };
    hash_as_hset_args(&s.databases.read(db_index), key).is_none_or(|hash| {
        let named: std::collections::HashSet<&[u8]> =
            named.iter().step_by(2).filter_map(name).collect();
        hash[1..]
            .iter()
            .step_by(2)
            .all(|field| name(field).is_some_and(|f| named.contains(f)))
    })
}

#[cold]
#[inline(never)]
fn settle_write(s: &mut ShardSlice, cmd: &[u8], args: &[Frame], db_index: usize, reply: &Frame) {
    let now_ms = current_time_ms();
    let (keys, writes) = take_recorded(s, db_index, now_ms);
    if s.vector_store.is_empty() && s.text_store.index_count() == 0 {
        return;
    }
    // The hooks that run next index this key themselves, from the command.
    let indexed_next = match (reply, hook_kind(cmd), args.first()) {
        (Frame::Error(_), ..) => None,
        (_, HookKind::Hset, _) if !wrote_named_fields(cmd, reply) => None,
        (_, kind @ (HookKind::Hset | HookKind::Restore), Some(Frame::BulkString(k))) => {
            Some((kind, k))
        }
        _ => None,
    };
    for key in &keys {
        let key = key.as_bytes();
        match indexed_next {
            Some((HookKind::Hset, k)) if k.as_ref() == key => {
                if names_every_field(s, args, db_index) {
                    // An expired hash re-created by this HSET: nothing of the
                    // old document may survive, and the hook adds all there is.
                    drop_documents(s, key, db_index);
                } else {
                    // The hash lives on with other fields, which this HSET
                    // does not carry (one of its fields expired, or it came
                    // back from the cold tier). Re-derive it after the hook.
                    s.databases
                        .write(db_index)
                        .restore_index_removals(std::iter::once(key.into()));
                }
            }
            // RESTORE re-derives the whole document, and keeps the previous
            // vector visible to `AS_OF` (moon#1285).
            Some((_, k)) if k.as_ref() == key => {}
            _ => settle(s, key, db_index, now_ms),
        }
    }
    settle_writes(s, writes, &keys, db_index, now_ms);
}

/// Work off recorded removals in the background, across all databases.
///
/// Bounded per database by [`TICK_BUDGET`], but never less than a quarter of
/// what is pending, so the backlog cannot outgrow four ticks' removals.
pub(crate) fn run_tick() {
    if !crate::storage::db::index_journal_armed() {
        return;
    }
    crate::shard::slice::with_shard(tick);
}

fn tick(s: &mut ShardSlice) {
    let now_ms = current_time_ms();
    let indexed = !s.vector_store.is_empty() || s.text_store.index_count() != 0;
    for db_index in 0..s.databases.db_count() {
        if !s.databases.read(db_index).has_index_work(now_ms) {
            continue;
        }
        let (keys, writes) = take_recorded(s, db_index, now_ms);
        if !indexed {
            continue;
        }
        let floor = keys.len() / 4;
        let started = std::time::Instant::now();
        let mut keys = keys.into_iter().enumerate();
        for (i, key) in keys.by_ref() {
            settle(s, key.as_bytes(), db_index, now_ms);
            if i >= floor && i % TICK_CHUNK == 0 && started.elapsed() >= TICK_BUDGET {
                break;
            }
        }
        if keys.len() > 0 {
            s.databases
                .write(db_index)
                .restore_index_removals(keys.map(|(_, k)| k));
        }
        let floor = writes.len() / 4;
        let (started, mut done) = (std::time::Instant::now(), 0);
        for (i, group) in writes.chunk_by(same_hash).enumerate() {
            settle_write_group(s, group, false, db_index, now_ms);
            done += group.len();
            if done >= floor && i % TICK_CHUNK == 0 && started.elapsed() >= TICK_BUDGET {
                break;
            }
        }
        if done < writes.len() {
            s.databases
                .write(db_index)
                .restore_index_writes(writes.into_iter().skip(done));
        }
    }
    fill_first_vectors(s, Some(TICK_BUDGET));
}

/// [`reindex_key_from_keyspace`] for a writer that replaced `key`'s value
/// itself (`RESTORE`, `TXN.ABORT`): also withdraws the removal that write
/// recorded, so the key is not derived a second time.
pub(crate) fn reindex_replaced_key(s: &mut ShardSlice, key: &[u8], db_index: usize) {
    if crate::storage::db::index_journal_armed() {
        s.databases.write(db_index).forget_index_removal(key);
    }
    let guard = s.databases.read(db_index);
    reindex_key_from_keyspace(
        &mut s.vector_store,
        &mut s.text_store,
        &guard,
        key,
        db_index,
    );
}

#[cfg(test)]
#[cfg(feature = "text-index")]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::command::vector_search::ft_create;
    use crate::shard::slice::test_support::make_init;
    use crate::shard::write_hooks::run_post_write_hooks;
    use crate::storage::db::HashTtlCond;

    fn bulks(parts: &[&str]) -> Vec<Frame> {
        let bulk = |p: &&str| Frame::BulkString(Bytes::copy_from_slice(p.as_bytes()));
        parts.iter().map(bulk).collect()
    }

    fn hset(s: &mut ShardSlice, args: &[&str]) {
        {
            let mut db = s.databases.write(0);
            let map = db.get_or_create_hash(args[0].as_bytes()).unwrap();
            for pair in args[1..].chunks_exact(2) {
                let owned = |p: &str| Bytes::copy_from_slice(p.as_bytes());
                map.insert(owned(pair[0]), owned(pair[1]));
            }
        }
        run_post_write_hooks(s, b"HSET", &bulks(args), 0, &Frame::Integer(1));
    }

    fn slice_with_index() -> ShardSlice {
        arm_index_journal();
        let mut s = ShardSlice::new(make_init(0, 1));
        let mut schema = vec!["idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA"];
        schema.extend(["body", "TEXT", "n", "NUMERIC", "vec", "VECTOR", "HNSW", "6"]);
        schema.extend(["TYPE", "FLOAT32", "DIM", "4", "DISTANCE_METRIC", "L2"]);
        let r = ft_create(&mut s.vector_store, &mut s.text_store, &bulks(&schema), 0);
        assert!(matches!(r, Frame::SimpleString(_)), "{r:?}");
        s
    }

    fn hincrby(s: &mut ShardSlice, key: &str) {
        let args = bulks(&[key, "n", "2"]);
        let r = crate::command::hash::hincrby(&mut s.databases.write(0), &args);
        assert!(matches!(r, Frame::Integer(_)), "{r:?}");
    }

    /// The document's vector id, and whether `n` is indexed under it.
    fn vector_doc(s: &ShardSlice, key: &str) -> Option<(u32, bool)> {
        let idx = s.vector_store.get_index(b"idx").unwrap();
        let key_hash = xxhash_rust::xxh64::xxh64(key.as_bytes(), 0);
        let gid = *idx.key_hash_to_global_id.get(&key_hash)?;
        Some((gid, idx.payload_index.holds(b"n", gid)))
    }

    /// A counter on a document must not store its vector again each time.
    #[test]
    fn a_field_write_indexes_that_field_and_not_the_vector() {
        let mut s = slice_with_index();
        hset(
            &mut s,
            &["d:1", "body", "common", "vec", "000A000A000A000A"],
        );
        let (gid, has_n) = vector_doc(&s, "d:1").unwrap();
        assert!(!has_n);
        hincrby(&mut s, "d:1");
        before_ft_command(&mut s, 0);
        assert_eq!(vector_doc(&s, "d:1"), Some((gid, true)));
    }

    /// The write is still owed when its key has moved to the cold tier.
    #[test]
    fn a_field_written_just_before_its_key_was_spilled_is_indexed() {
        let mut s = slice_with_index();
        hset(
            &mut s,
            &["d:1", "body", "common", "vec", "000A000A000A000A"],
        );
        hincrby(&mut s, "d:1");
        {
            let mut db = s.databases.write(0);
            let value = crate::storage::tiered::kv_serde::serialize_collection(
                &db.get(b"d:1").unwrap().value.as_redis_value(),
            )
            .unwrap();
            db.remove(b"d:1");
            db.journal_tiered(b"d:1", None);
            db.spill_inflight_mark(
                Bytes::from_static(b"d:1"),
                crate::storage::db::PendingSpill {
                    req_id: 1,
                    value_type: crate::persistence::kv_page::ValueType::Hash,
                    value_bytes: value.into(),
                    ttl_ms: None,
                },
            );
        }
        before_ft_command(&mut s, 0);
        assert!(vector_doc(&s, "d:1").is_some_and(|(_, has_n)| has_n));
    }

    /// One tick may leave work behind, but never loses it.
    #[test]
    fn every_recorded_write_is_indexed_within_a_few_ticks() {
        let mut s = slice_with_index();
        let keys: Vec<String> = (0..500).map(|i| format!("d:{i}")).collect();
        for key in &keys {
            hset(&mut s, &[key, "body", "common", "vec", "000A000A000A000A"]);
            hincrby(&mut s, key);
        }
        let now_ms = current_time_ms();
        for _ in 0..40 {
            tick(&mut s);
        }
        assert!(!s.databases.read(0).has_index_work(now_ms));
        for key in &keys {
            assert!(vector_doc(&s, key).is_some_and(|(_, n)| n), "{key}");
        }
    }

    /// The field sweep can remove a field between two commands, so the next
    /// one to see its record may be an `HSET` of another field. That `HSET`
    /// must not be taken for a re-creation of the key.
    #[test]
    fn an_hset_right_after_a_field_expired_keeps_the_document() {
        arm_index_journal();
        let mut s = ShardSlice::new(make_init(0, 1));
        let mut schema = vec!["idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA"];
        schema.extend(["body", "TEXT", "tag", "TAG", "vec", "VECTOR", "HNSW", "6"]);
        schema.extend(["TYPE", "FLOAT32", "DIM", "4", "DISTANCE_METRIC", "L2"]);
        let r = ft_create(&mut s.vector_store, &mut s.text_store, &bulks(&schema), 0);
        assert!(matches!(r, Frame::SimpleString(_)), "{r:?}");

        let vec = "000A000A000A000A";
        hset(&mut s, &["d:1", "body", "common", "tag", "t", "vec", vec]);
        {
            let mut db = s.databases.write(0);
            let deadline = current_time_ms() + 5;
            let set = db.hash_set_field_ttl(b"d:1", b"tag", deadline, HashTtlCond::Always);
            assert!(matches!(set, Ok(1)));
            db.reap_expired_fields_one_hash_at(b"d:1", deadline + 1, usize::MAX);
        }
        hset(&mut s, &["d:1", "x", "1"]);

        let key_hash = xxhash_rust::xxh64::xxh64(b"d:1", 0);
        for when in ["at once", "settled"] {
            let vectors = s.vector_store.get_index(b"idx").unwrap();
            let gid = vectors.key_hash_to_global_id.get(&key_hash).copied();
            assert!(gid.is_some_and(|g| vectors.payload_index.holds(b"body", g)));
            let text = s.text_store.get_index(b"idx").unwrap();
            assert_eq!(text.field_stats[0].num_docs, 1, "{when}: text");
            if when == "settled" {
                let held = gid.is_some_and(|g| vectors.payload_index.holds(b"tag", g));
                assert!(!held, "the expired field is gone");
            }
            before_ft_command(&mut s, 0);
        }
    }
}
