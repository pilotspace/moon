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
//! Each record is checked against the keyspace first: see [`settle`].
//!
//! The same points complete documents that got their first vector after their
//! other fields: see [`fill_first_vectors`].

use crate::protocol::Frame;
use crate::shard::slice::ShardSlice;
use crate::shard::spsc_handler::fill_missing_payload;
use crate::shard::write_hooks::{
    HookKind, hash_as_hset_args, hook_kind, reindex_key_from_keyspace,
};
use crate::storage::db::{arm_index_journal, take_recorded_here};
use crate::storage::entry::current_time_ms;

/// Keys settled between two looks at the clock in [`run_tick`].
const TICK_CHUNK: usize = 16;
/// Wall-clock budget of one [`run_tick`] per database.
const TICK_BUDGET: std::time::Duration = std::time::Duration::from_millis(1);

/// How a removed key stands in the keyspace now.
enum Standing {
    /// Absent, expired, or no longer a hash.
    Gone,
    /// In the cold tier or on its way there; the document is still right.
    Tiered,
    /// A hash again, written since the removal.
    Recreated,
}

fn standing(db: &crate::storage::Database, key: &[u8], now_ms: u64) -> Standing {
    match db.peek_if_alive(key, now_ms) {
        Some(e) if e.value.is_hash() => Standing::Recreated,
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
    if db_index >= s.databases.db_count() {
        return;
    }
    fill_first_vectors(s, None);
    let now_ms = current_time_ms();
    // The shared guard first: a search that has nothing to settle must not
    // turn another shard's fast-path read away.
    if !s.databases.read(db_index).has_index_removals(now_ms) {
        return;
    }
    let keys = s.databases.write(db_index).take_index_removals(now_ms);
    if s.vector_store.is_empty() && s.text_store.index_count() == 0 {
        return;
    }
    for key in keys {
        settle(s, key.as_bytes(), db_index, now_ms);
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

#[cold]
#[inline(never)]
fn settle_write(s: &mut ShardSlice, cmd: &[u8], args: &[Frame], db_index: usize, reply: &Frame) {
    let now_ms = current_time_ms();
    let keys = s.databases.write(db_index).take_index_removals(now_ms);
    if s.vector_store.is_empty() && s.text_store.index_count() == 0 {
        return;
    }
    // The hooks that run next index this key themselves, from the command.
    let indexed_next = match (reply, hook_kind(cmd), args.first()) {
        (Frame::Error(_), ..) => None,
        (_, kind @ (HookKind::Hset | HookKind::Restore), Some(Frame::BulkString(k))) => {
            Some((kind, k))
        }
        _ => None,
    };
    for key in keys {
        let key = key.as_bytes();
        match indexed_next {
            // An expired hash re-created by this HSET: nothing of the old
            // document may survive, and HSET only adds the fields it names.
            Some((HookKind::Hset, k)) if k.as_ref() == key => drop_documents(s, key, db_index),
            // RESTORE re-derives the whole document, and keeps the previous
            // vector visible to `AS_OF` (moon#1285).
            Some((_, k)) if k.as_ref() == key => {}
            _ => settle(s, key, db_index, now_ms),
        }
    }
}

/// Work off recorded removals in the background, across all databases.
///
/// Bounded per database by [`TICK_BUDGET`], but never less than a quarter of
/// what is pending, so the backlog cannot outgrow four ticks' removals.
pub(crate) fn run_tick() {
    if !crate::storage::db::index_journal_armed() {
        return;
    }
    crate::shard::slice::with_shard(|s| {
        fill_first_vectors(s, Some(TICK_BUDGET));
        let now_ms = current_time_ms();
        let indexed = !s.vector_store.is_empty() || s.text_store.index_count() != 0;
        for db_index in 0..s.databases.db_count() {
            if !s.databases.read(db_index).has_index_removals(now_ms) {
                continue;
            }
            let keys = s.databases.write(db_index).take_index_removals(now_ms);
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
        }
    });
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
