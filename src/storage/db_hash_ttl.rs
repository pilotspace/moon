//! Active-expiry helpers for `HashWithTtl` entries (phase 197).
//!
//! This module extends `Database` with methods for reaping expired hash fields
//! during the active-expiry tick.  Read-path lazy filtering is handled by
//! `HashRef::WithTtl` in `db_read.rs` and the updated `get_hash_ref_if_alive`
//! in `db.rs`.

use bytes::Bytes;
use smallvec::SmallVec;

use super::compact_value::RedisValueRef;
use super::entry::RedisValue;
use crate::storage::Database;

/// Outcome of reaping expired fields from a single `HashWithTtl` entry.
#[derive(Debug, PartialEq, Eq)]
pub enum ReapOutcome {
    /// Some fields were removed; the hash still exists with live fields.
    FieldsRemoved,
    /// All TTLs were drained; hash downgraded to plain `Hash`.
    Downgraded,
    /// All fields expired; the hash key must be deleted by the caller.
    KeyDeleted,
    /// No expired fields found; nothing changed.
    NoOp,
}

impl Database {
    /// Reap expired fields from the `HashWithTtl` entry at `key`.
    ///
    /// Returns a [`ReapOutcome`] telling the caller what happened:
    ///
    /// - [`ReapOutcome::KeyDeleted`] — caller **must** call `db.remove(key)`
    ///   immediately; the entry is left in a logically-empty state.
    /// - [`ReapOutcome::Downgraded`] — the last TTL sidecar entry was removed
    ///   and the encoding was converted back to a plain `Hash`.
    /// - [`ReapOutcome::FieldsRemoved`] — at least one expired field was
    ///   removed, but live TTL'd fields remain.
    /// - [`ReapOutcome::NoOp`] — key missing, wrong type, or no expired fields.
    ///
    /// # Complexity
    /// O(E) where E is the number of entries in the `ttls` BTreeMap.
    /// `SmallVec` avoids heap allocation for the common case of ≤8 expired
    /// fields per tick.
    pub fn reap_expired_fields_one_hash(&mut self, key: &[u8]) -> ReapOutcome {
        self.reap_expired_fields_one_hash_at(key, self.now_ms(), usize::MAX)
    }

    /// [`Self::reap_expired_fields_one_hash`] with the clock and the per-call
    /// field budget supplied by the caller (moon#543).
    ///
    /// `now_ms` is explicit because the active sweep MUST reap against the
    /// same instant its index head-peek used. With two clocks the sweep could
    /// pop a pair it believes is due, have the reap answer `NoOp` against a
    /// staler `self.now_ms()`, re-arm the same still-due pair, and spin on it
    /// for the whole tick budget.
    ///
    /// `max_fields` caps how many expired fields leave in one call so a
    /// single enormous hash cannot stall the shard event loop; the caller
    /// re-arms the (still-due) pair and resumes.
    pub fn reap_expired_fields_one_hash_at(
        &mut self,
        key: &[u8],
        now_ms: u64,
        max_fields: usize,
    ) -> ReapOutcome {
        self.reap_expired_fields_into(key, now_ms, max_fields, &mut SmallVec::new())
    }

    /// [`Self::reap_expired_fields_one_hash_at`], leaving the names of the
    /// fields it took in `to_remove` for the caller to log.
    pub(crate) fn reap_expired_fields_into(
        &mut self,
        key: &[u8],
        now_ms: u64,
        max_fields: usize,
        to_remove: &mut SmallVec<[Bytes; 8]>,
    ) -> ReapOutcome {
        // --- Pass 1: immutable scan to collect expired field names ----------
        // We clone the field names so we can drop the immutable borrow before
        // the mutable pass.
        *to_remove = match self.data().get(key) {
            Some(entry) => match entry.value.as_redis_value() {
                RedisValueRef::HashWithTtl { ttls, .. } => ttls
                    .iter()
                    .filter(|(_, t)| **t <= now_ms)
                    .map(|(f, _)| f.clone())
                    .take(max_fields)
                    .collect(),
                _ => return ReapOutcome::NoOp,
            },
            None => return ReapOutcome::NoOp,
        };

        if to_remove.is_empty() {
            return ReapOutcome::NoOp;
        }

        // --- Pass 2: mutable removal -----------------------------------------
        // `get_mut` performs lazy expiry on the whole-key TTL and returns
        // `None` if the key is absent.  For HashWithTtl the whole-key TTL is
        // never set (field TTLs live in the ttls sidecar), so this is safe.
        let entry = match self.get_mut(key) {
            Some(e) => e,
            None => return ReapOutcome::NoOp,
        };
        let rv = match entry.value.as_redis_value_mut() {
            Some(v) => v,
            None => return ReapOutcome::NoOp,
        };

        // Perform removals and determine the post-removal state.
        // We do this in a scoped block so that the mutable borrows of `fields`
        // and `ttls` (via the match arm) are dropped before we potentially
        // reassign `*rv` for the downgrade case.
        enum PostReap {
            KeyDeleted,
            NeedDowngrade(std::collections::HashMap<Bytes, Bytes>),
            FieldsRemoved,
            NoOp,
        }

        // moon#861: the reap frees real, billed bytes — the field entries, the
        // sidecar entries, and on a downgrade the sidecar box. None of it was
        // credited, so a hash whose fields expired one by one left `used_memory`
        // permanently above the truth (`recalculate_memory` is a load-time
        // healer only). Accumulated here, settled once the `rv` borrow ends.
        //
        // This holds on the `KeyDeleted` path too. `remove_hot` credits
        // `entry_overhead` recomputed from the value AS IT STANDS, and by then
        // the maps are empty — it credits the shell (key + both boxes + 128),
        // never the fields this sweep just dropped. Skipping the credit here
        // stranded 384 B per 2-field key, caught by
        // `reap_key_deleted_does_not_double_credit`.
        let mut credit: usize = 0;
        let action = match rv {
            RedisValue::HashWithTtl {
                fields,
                ttls,
                min_expiry_ms,
            } => {
                for f in to_remove.iter() {
                    if let Some(v) = fields.remove(f.as_ref()) {
                        credit += crate::storage::db::hash_field_cost(f.as_ref(), &v);
                    }
                    if ttls.remove(f.as_ref()).is_some() {
                        credit += crate::storage::db::hash_ttl_field_cost(f.as_ref());
                    }
                }
                if fields.is_empty() {
                    PostReap::KeyDeleted
                } else if ttls.is_empty() {
                    credit += crate::storage::db::hash_ttl_sidecar_box_cost();
                    PostReap::NeedDowngrade(std::mem::take(fields))
                } else {
                    // All reaped TTLs were <= now_ms, so the old min is gone.
                    // Recompute unconditionally — we cannot know which TTL was
                    // the minimum without scanning.
                    *min_expiry_ms = ttls.values().copied().min().unwrap_or(u64::MAX);
                    PostReap::FieldsRemoved
                }
            }
            _ => PostReap::NoOp,
        };

        let outcome = match action {
            PostReap::KeyDeleted => ReapOutcome::KeyDeleted,
            PostReap::NeedDowngrade(m) => {
                // `rv` borrow from the previous match is gone; reassign safely.
                *rv = RedisValue::Hash(Box::new(m));
                ReapOutcome::Downgraded
            }
            PostReap::FieldsRemoved => ReapOutcome::FieldsRemoved,
            PostReap::NoOp => ReapOutcome::NoOp,
        };
        if credit > 0 {
            self.credit_memory(credit);
        }
        if matches!(
            outcome,
            ReapOutcome::FieldsRemoved | ReapOutcome::Downgraded
        ) {
            self.journal_removed_fields(key);
        }
        outcome
    }
}
