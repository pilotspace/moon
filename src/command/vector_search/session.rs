//! Session-scoped FT.SEARCH deduplication.
//!
//! Tracks which document keys have already been returned in a conversation session
//! using a standard sorted set (session key). On each search:
//! 1. Filter out results whose Redis keys are already in the session sorted set
//! 2. Record newly returned keys with timestamp scores via ZADD-equivalent
//!
//! The session key is a normal sorted set — DEL clears it, EXPIRE sets TTL.

use bytes::Bytes;
use smallvec::SmallVec;
use std::collections::HashMap;

use crate::storage::db::Database;
use crate::vector::keymap::BucketedKeyMap;
use crate::vector::types::SearchResult;

/// Filter search results, removing any whose Redis key already exists in the
/// session sorted set's member map.
///
/// - `results`: raw search results from the vector engine
/// - `session_members`: the member->score map from the session sorted set
/// - `key_hash_to_key`: mapping from key_hash to the original Redis key
///
/// Returns a new SmallVec containing only results not yet seen in this session.
/// Allocation of the result SmallVec is acceptable — this is end-of-command-path.
pub fn filter_session_results(
    results: &SmallVec<[SearchResult; 32]>,
    session_members: &HashMap<Bytes, f64>,
    key_hash_to_key: &BucketedKeyMap<Bytes>,
) -> SmallVec<[SearchResult; 32]> {
    if session_members.is_empty() {
        return results.clone();
    }
    let mut filtered = SmallVec::with_capacity(results.len());
    for r in results {
        // Resolve the key_hash to the original Redis key
        if let Some(redis_key) = key_hash_to_key.get(&r.key_hash) {
            if session_members.contains_key(redis_key) {
                continue; // already returned in this session
            }
        }
        filtered.push(*r);
    }
    filtered
}

/// Filter search results against the session sorted set stored under
/// `session_key` in `db`, borrowing it in place (moon#1196).
///
/// FT.SEARCH … SESSION used to `clone()` the session's whole member map
/// (`HashMap<Bytes, f64>`) on every query just to probe `k` keys against it;
/// `record_session_results` grows that set by up to `k` members per query,
/// so the per-query cost grew linearly with the session's age. This probes
/// the live set through the read-only accessor (no clone, no encoding
/// promotion) and returns an owned `SmallVec` that holds no borrow of `db`,
/// so the caller can take `&mut db` for recording afterwards.
///
/// A missing, expired or wrong-typed session key filters nothing — the same
/// outcome as the old snapshot path (whose `Err`/`None` arms produced an
/// empty map).
///
/// moon#1226: this copies `results` — on the no-session path a pure clone.
/// A caller that owns its results should call [`retain_unseen_in_db`], which
/// filters them in place and copies nothing; every FT.SEARCH … SESSION path
/// does (dense, hybrid and sparse). This borrowed form is kept for callers
/// that only hold a reference.
pub fn filter_session_results_in_db(
    results: &SmallVec<[SearchResult; 32]>,
    db: &Database,
    session_key: &[u8],
    key_hash_to_key: &BucketedKeyMap<Bytes>,
) -> SmallVec<[SearchResult; 32]> {
    let mut out = results.clone();
    retain_unseen_in_db(&mut out, db, session_key, key_hash_to_key);
    out
}

/// A result buffer the session filter shrinks in place: the dense path's
/// `SmallVec` and the hybrid / sparse paths' fused `Vec` (moon#1242).
pub trait ResultBuffer {
    /// Keep only the results `keep` accepts, in order, in this buffer.
    fn retain_results(&mut self, keep: impl FnMut(&SearchResult) -> bool);
}

impl ResultBuffer for Vec<SearchResult> {
    fn retain_results(&mut self, keep: impl FnMut(&SearchResult) -> bool) {
        self.retain(keep);
    }
}

impl ResultBuffer for SmallVec<[SearchResult; 32]> {
    fn retain_results(&mut self, mut keep: impl FnMut(&SearchResult) -> bool) {
        self.retain(|r| keep(r));
    }
}

/// [`filter_session_results_in_db`] IN PLACE (moon#1226): drop every result
/// whose key the session set under `session_key` already holds. No copy and
/// no allocation — a missing, expired or wrong-typed session key leaves
/// `results` untouched, and the survivors keep their order.
pub fn retain_unseen_in_db(
    results: &mut impl ResultBuffer,
    db: &Database,
    session_key: &[u8],
    key_hash_to_key: &BucketedKeyMap<Bytes>,
) {
    let Ok(Some(set)) = db.get_sorted_set_ref_if_alive(session_key, db.now_ms()) else {
        return;
    };
    results.retain_results(|r| {
        !key_hash_to_key
            .get(&r.key_hash)
            .is_some_and(|redis_key| set.score(redis_key).is_some())
    });
}

/// Record newly returned results into the session sorted set.
///
/// For each result, resolves key_hash to Redis key and inserts into the session
/// sorted set with the given timestamp as score. This mimics ZADD without going
/// through command dispatch.
///
/// - `results`: the filtered results that will be returned to the client
/// - `db`: mutable Database reference for sorted set access
/// - `session_key`: the session sorted set key
/// - `key_hash_to_key`: mapping from key_hash to the original Redis key
/// - `timestamp`: f64 epoch seconds to use as the sorted set score
pub fn record_session_results(
    results: &[SearchResult],
    db: &mut Database,
    session_key: &[u8],
    key_hash_to_key: &BucketedKeyMap<Bytes>,
    timestamp: f64,
) {
    if results.is_empty() {
        return;
    }

    // Collect keys to record first, then do the sorted set mutation
    let keys_to_record: SmallVec<[Bytes; 32]> = results
        .iter()
        .filter_map(|r| key_hash_to_key.get(&r.key_hash).cloned())
        .collect();
    record_keys(keys_to_record, db, session_key, timestamp);
}

/// Keep the keys `session_key` has not seen, at most `limit`, and record them
/// in it: the multi-shard form of [`retain_unseen_in_db`] followed by
/// [`record_session_results`] (moon#1239). Runs on the shard that owns the
/// session key, in one step, so two searches of one session cannot both be
/// given the same document. Returns, per key, whether it was kept.
pub fn claim_unseen_keys(
    db: &mut Database,
    db_index: usize,
    session_key: &[u8],
    keys: &[Bytes],
    limit: usize,
    timestamp: f64,
) -> Vec<bool> {
    let mut left = limit;
    let kept: Vec<bool> = {
        let seen = db
            .get_sorted_set_ref_if_alive(session_key, db.now_ms())
            .ok()
            .flatten();
        keys.iter()
            .map(|k| {
                let keep = left > 0 && seen.as_ref().is_none_or(|s| s.score(k).is_none());
                left -= usize::from(keep);
                keep
            })
            .collect()
    };
    let fresh: SmallVec<[Bytes; 32]> = keys
        .iter()
        .zip(&kept)
        .filter(|(_, keep)| **keep)
        .map(|(k, _)| k.clone())
        .collect();
    crate::persistence::snapshot_cow::capture_write_pre_image(db, db_index, session_key);
    record_keys(fresh, db, session_key, timestamp);
    kept
}

/// Insert `keys` into the session sorted set; a wrong-typed key records none.
fn record_keys(keys: SmallVec<[Bytes; 32]>, db: &mut Database, session_key: &[u8], timestamp: f64) {
    if keys.is_empty() {
        return;
    }

    // get_or_create_sorted_set returns (&mut HashMap<Bytes,f64>, &mut BPTree)
    // We need to handle the case where the key exists but is wrong type
    let (members, tree) = match db.get_or_create_sorted_set(session_key) {
        Ok(pair) => pair,
        Err(_) => return, // wrong type — silently skip (don't crash on user error)
    };

    // moon#788: this recorder grows a sorted set through a raw `&mut`. It
    // charged nothing, so a long-lived search session was invisible to
    // `used_memory` and to the `--maxmemory` gate.
    let mut mem_charge: usize = 0;
    let table_before = crate::storage::db::zset_table_bytes(members, tree);
    for key in keys {
        // Only insert if not already present (idempotent)
        if !members.contains_key(&key) {
            mem_charge += crate::storage::db::zset_member_cost(&key);
            members.insert(key.clone(), timestamp);
            tree.insert(ordered_float::OrderedFloat(timestamp), key);
        }
    }
    let table_after = crate::storage::db::zset_table_bytes(members, tree);
    // `members`/`tree`'s borrow of `db` ends above.
    db.charge_memory(mem_charge);
    db.adjust_memory(table_before, table_after);
}
