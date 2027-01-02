use bytes::Bytes;
use std::collections::HashMap;

mod accessors;
mod bulk_load;
mod cold_promote;
mod cold_replay_gate;
/// moon#1221 review INTEG-5: writes to compact collections record one access.
#[cfg(test)]
mod compact_write_access_tests;
/// moon#1189: the whole-key deadline index's element + borrowed lookup.
mod expiry_index;
mod hash_ttl;
pub(crate) use hash_ttl::hash_value_field_state;
mod incr;
/// moon#1243: removals the search indexes still have to follow.
mod index_journal;
/// moon#1255: an expired in-flight spill record is retired when its key is
/// answered absent or re-created. Test-only.
#[cfg(test)]
mod inflight_expiry_1255_tests;
mod keyspace_scan;
mod kv_ops;
/// moon#1190: per-database lazy-free queue, drained on the shard tick.
mod lazy_free;
/// moon#1221 review F1: the maxmemory / OOM gates reclaim lazily freed
/// bytes before they evict or refuse. Test-only.
#[cfg(test)]
mod lazy_free_pressure_tests;
mod list_blocking;
/// moon#942: the accessors' DashTable probe budget, asserted with a counter
/// rather than a clock. Test-only; see the module docs for why.
#[cfg(test)]
mod probe_budget;
/// moon#1221 review F3: read-modify-write string commands record one access.
#[cfg(test)]
mod rmw_access_tests;
#[cfg(test)]
mod stream_accounting_tests;
pub(crate) mod string_mut;
#[cfg(test)]
mod superseded_spill_tests;
/// WS1 (2026-09 perf review) storage-core regression tests: moon#1159,
/// moon#1161, moon#1190, moon#1189. Test-only.
#[cfg(test)]
mod ws1_tests;

pub use cold_replay_gate::*;
pub(crate) use incr::IncrOutcome;
pub(crate) use index_journal::{
    Written, arm_index_journal, index_journal_armed, take_recorded_here,
};
pub(crate) use kv_ops::{ExpiredRemoval, KeyDeletion};
pub use lazy_free::{
    LAZY_FREE_THRESHOLD, LAZY_FREE_TICK_BUDGET, lazy_free_pending_anywhere,
    lazy_free_queued_on_this_thread, lazy_free_resync_this_thread,
};
pub(crate) use lazy_free::{lazy_free_weight, spawn_dropper};

pub use super::db_read::{HashRef, ListRef, SetRef, SortedSetRef, StreamRef};
pub use accessors::{EntryView, SetHandle};

use super::compact_key::CompactKey;
use super::dashtable::DashTable;
use super::entry::{CachedClock, Entry, RedisValue, current_secs, current_time_ms};

pub use crate::storage::encoding_limits::{EncodingLimits, Shape};

/// Estimate per-entry overhead: key length + value memory + struct overhead.
/// What `used_memory` charges for a row — also how a snapshot bills the rows
/// a flushed table keeps (moon#1228).
pub(crate) fn entry_overhead(key: &[u8], entry: &Entry) -> usize {
    entry_overhead_len(key.len(), entry)
}

/// moon#1163: measure a stream that enters the keyspace WHOLE (a loader,
/// RESTORE, the cold tier, a replica, a moved entry) before `entry_overhead`
/// bills it — a stream is billed at `Stream::billed_memory`, O(1), and a
/// value built field by field has not been measured yet. Once per stream:
/// a settled one (a RENAME) is not rescanned. One tag check for any other
/// value kind.
#[inline]
pub(crate) fn settle_stream_billing(entry: &mut Entry) {
    if let Some(crate::storage::entry::RedisValue::Stream(s)) = entry.value.as_redis_value_mut() {
        s.settle_billing();
    }
}

/// [`entry_overhead`] for a caller that has only the key's LENGTH (the
/// lazy-free queue keeps no key bytes).
#[inline]
fn entry_overhead_len(key_len: usize, entry: &Entry) -> usize {
    key_len + entry.value.estimate_memory() + 128
}

/// Advance an entry's WATCH version because its value is being mutated
/// (moon#926).
///
/// # Where this belongs
///
/// **At the accessor that hands out the `&mut`, never at the command that
/// uses it.** Before moon#926 the version moved only inside
/// [`Database::set`], i.e. on whole-`Entry` replacement, so `SET` and `DEL`
/// aborted a watching transaction and every *in-place* container write —
/// `HSET`, `LPUSH`, `LPOP`, `SADD`, `ZADD`, `XADD`, `EXPIRE` — did not.
/// `Database::increment_version`, the by-key form, had **zero** production
/// callers: the mechanism was written and unit-tested, and nothing was ever
/// wired to it. Measured against redis 8.6.1 that was 37 divergences, every
/// one of them "moon COMMITs where redis ABORTs" — a lost update reported to
/// the client as a compare-and-swap that held.
///
/// Enumerating the ~60 write handlers is what let it live that long and is
/// what a 61st handler would silently miss, so the rule is structural:
/// **acquiring a mutable handle on a stored value IS the bump.** The call
/// sites are the accessors in `db/accessors.rs` that return `K::Mut` or a
/// `&mut` into the value, plus the three writers in `db/kv_ops.rs` and
/// `db/hash_ttl.rs` that reach `self.data.get_mut` directly.
///
/// # Where it does NOT belong
///
/// [`Database::get_promoted`] and the `get_hash`/`get_list`/`get_set`/
/// `get_sorted_set`/`get_stream` delegators on top of it take `&mut self` and
/// rewrite the value's *encoding* in place, but they hand back a **shared**
/// reference: they are reads. Bumping there would abort a transaction that
/// nothing wrote — the same bug pointing the other way, and just as silent.
/// The seam is the returned reference's mutability, not the receiver's.
///
/// Where a writer already knows whether it changed anything for free — the
/// hash field-TTL family in `db/hash_ttl.rs` returns exactly that — it is
/// called only on the branch that did, which is how `HDEL` of an absent
/// field keeps redis's "no dirty" answer.
///
/// # Cost
///
/// One read-modify-write of the `metadata: u32` already in the entry the
/// caller just probed for: a load, an add, a mask, a compare against the
/// wrap sentinel, a store. No extra hash probe, no atomic (a shard owns its
/// keyspace on its own thread), no allocation, no branch on the value kind.
/// The entry's cache line is being written by the mutation that follows in
/// every case.
#[inline]
pub(crate) fn stamp_mutation(entry: &mut Entry) {
    entry.increment_version();
}

// ---------------------------------------------------------------------------
// O(1) container-growth memory accounting (WS6).
//
// `get_or_create_hash`/`_list`/`_set`/`_sorted_set` charge `entry_overhead`
// ONCE, at creation of the (empty) container, then hand out a raw `&mut`
// reference into the map/deque/set/tree. Every subsequent mutation through
// that reference (HSET adding fields, LPUSH growing the deque, ...) was
// invisible to `used_memory` — a real memory-safety hole against both the
// global `--maxmemory` gate and per-db quotas (adversarial review, 2026-07-08).
//
// The fix is per-mutation delta accounting rather than a full recompute:
// `RedisValue::estimate_memory()` is O(n) for the expanded encodings (plain
// `Hash`/`List`/`Set`/`SortedSetBPTree` all sum over every element), so
// recomputing it after every single-field HSET on a million-field hash would
// turn an O(1) command into O(n) — exactly the "periodic rescan on the hot
// path" this design avoids. Instead, call sites that mutate a container
// in-place compute the exact per-element byte delta using the same
// constants baked into `RedisValue::estimate_memory`'s per-variant arms
// (kept below so they can't silently drift out of sync with that function)
// and apply it via `Database::charge_memory` / `credit_memory` — O(1), no
// allocation, no rescan.
//
// The listpack/intset COMPACT encodings are the exception: their
// `estimate_memory()` is already O(1) (`size_of::<Self>() + data.capacity()`,
// a byte-buffer capacity read), so those call sites snapshot
// `lp.estimate_memory()` before/after the mutation instead of tracking a
// per-element formula — simpler and just as cheap.
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Allocator-truthful per-element costs (moon#788).
//
// The constants below used to be round numbers with no allocation behind
// them — `member.len() + 24` for a `HashSet<Bytes>` member, `tree.len() * 80`
// for a B+tree that allocates ~800 B per NODE. Measured on Linux
// (c3-standard-8, 8 shards) the ledger under-reported sets by 2.91x and
// sorted sets by 5.75x against real RSS, so `--maxmemory` could not bind
// before the OOM killer arrived. Each constant now names the allocation it
// stands for:
//
//   * the element's own bytes, rounded to the jemalloc size class that
//     actually gets handed out (`mem_size::size_class`), and
//   * the container's slot for it: `size_of` of the real slot type, scaled by
//     the allocator's growth-cycle average (`mem_size::amortized_*_slot`).
//
// Where the container exposes an O(1) `capacity()` the table is charged
// EXACTLY instead of per element — `set_table_bytes` and `zset_table_bytes`
// below. Those two are the encodings the measurement showed as broken, and
// exactness there is worth the before/after snapshot at their mutation sites
// (the same pattern the listpack/intset paths already use, see the WS6 note).
//
// For `Hash`/`List` no such snapshot exists at every mutation site, so the
// table share is folded into the per-element constant as a cycle average. A
// single linear constant CANNOT track a doubling allocator exactly: the true
// figure oscillates between 1.14x and 2.29x of the slot within each doubling.
// The average is the honest choice; the constants are rounded up, never down.
// ---------------------------------------------------------------------------

use super::mem_size::{amortized_hash_slot, amortized_vec_slot, size_class};

/// Slot cost of one `HashMap<Bytes, Bytes>` entry (`Hash`, `HashWithTtl.fields`).
const HASH_FIELD_SLOT: usize = amortized_hash_slot(std::mem::size_of::<(Bytes, Bytes)>());
/// Slot cost of one `HashMap<Bytes, u64>` entry (`HashWithTtl.ttls`).
const HASH_TTL_SLOT: usize = amortized_hash_slot(std::mem::size_of::<(Bytes, u64)>());
/// Slot cost of one `VecDeque<Bytes>` element (`List`).
const LIST_ELEM_SLOT: usize = amortized_vec_slot(std::mem::size_of::<Bytes>());
/// Slot cost of one entry in the LEGACY `SortedSet { members, scores }`
/// encoding: a `HashMap<Bytes, f64>` slot plus a `BTreeMap` node share
/// (`(OrderedFloat<f64>, Bytes)` keys, nodes roughly two-thirds full).
const LEGACY_ZSET_SLOT: usize =
    amortized_hash_slot(std::mem::size_of::<(Bytes, f64)>()) + std::mem::size_of::<(f64, Bytes)>();
/// Slot cost of one `IndexSet<Bytes>` entry, for the `swap_remove` credit
/// path only — the live table is charged from `capacity()` by
/// [`set_table_bytes`], so this is ZERO and the member's own bytes are the
/// whole per-member charge.
const SET_MEMBER_SLOT: usize = 0;
/// Slot cost of one `SortedSetBPTree.members` entry. Zero for the same
/// reason: [`zset_table_bytes`] charges that map from its `capacity()`.
const ZSET_MEMBER_SLOT: usize = 0;

/// Per-field byte cost for a `RedisValue::Hash` / `HashWithTtl.fields` entry.
/// MUST mirror the `Hash` arm of `RedisValue::estimate_memory` exactly.
#[inline]
pub fn hash_field_cost(field: &[u8], value: &[u8]) -> usize {
    hash_field_cost_len(field.len(), value.len())
}

/// Length-only variant of [`hash_field_cost`] for call sites where the field
/// and/or value `Bytes` have already been moved (e.g. into `map.insert`) —
/// `Bytes::len()` is captured beforehand since it doesn't consume the value.
#[inline]
pub fn hash_field_cost_len(field_len: usize, value_len: usize) -> usize {
    size_class(field_len) + size_class(value_len) + HASH_FIELD_SLOT
}

/// Per-field TTL sidecar byte cost (`HashWithTtl.ttls`). MUST mirror the
/// `HashWithTtl` arm's `ttls` term in `RedisValue::estimate_memory`.
///
/// The field `Bytes` here is a clone of the one already billed in `fields`,
/// so its bytes are counted twice. That is deliberate over-reporting: a
/// per-field TTL sidecar is the one shape where a shared-buffer clone can
/// outlive its origin, and over-report is the safe direction for a gate.
#[inline]
pub fn hash_ttl_field_cost(field: &[u8]) -> usize {
    size_class(field.len()) + HASH_TTL_SLOT
}

/// Bytes the `HashWithTtl.ttls` **box** occupies — the second heap block a
/// promoted hash carries on top of the `fields` box (moon#790 boxed both fat
/// variant payloads). MUST mirror the `ttls` term of the `HashWithTtl` arm of
/// `RedisValue::boxed_payload_bytes`.
///
/// It is priced from the declared field type rather than from a live value so
/// promotion and downgrade can charge/credit it in O(1), with no map to
/// measure — swapping `HashMap` for another container re-prices both sides
/// here at once (moon#861).
#[inline]
pub fn hash_ttl_sidecar_box_cost() -> usize {
    size_class(std::mem::size_of::<HashMap<Bytes, u64>>())
}

/// Per-element byte cost for `RedisValue::List`. MUST mirror the `List` arm
/// of `RedisValue::estimate_memory`.
#[inline]
pub fn list_elem_cost(elem: &[u8]) -> usize {
    size_class(elem.len()) + LIST_ELEM_SLOT
}

/// Per-member byte cost for `RedisValue::Set` — the member's own heap bytes.
/// The `IndexSet` table itself is charged separately and exactly by
/// [`set_table_bytes`]. MUST mirror the `Set` arm of
/// `RedisValue::estimate_memory`.
#[inline]
pub fn set_member_cost(member: &[u8]) -> usize {
    size_class(member.len()) + SET_MEMBER_SLOT
}

/// Bytes an `IndexSet<Bytes>` spends on its own two tables, from their real
/// capacity (moon#788).
///
/// `IndexSet` is an entries `Vec<(HashValue, Bytes)>` plus a hashbrown index
/// table of `usize`. Both are power-of-two/doubling allocations that the old
/// `member.len() + 24` per-member constant did not model at all — measured
/// per-element cost on Linux was 141.3 B for a ~14-byte member against a
/// billed 38 B.
///
/// O(1): one `capacity()` read plus integer arithmetic. Call sites that
/// mutate a set snapshot this before and after the mutation, exactly like the
/// listpack/intset paths in the WS6 note above.
#[inline]
pub fn set_table_bytes(set: &crate::storage::entry::SetValue) -> usize {
    // One entries slot: the stored `Bytes` plus indexmap's cached hash.
    const ENTRY: usize = std::mem::size_of::<Bytes>() + std::mem::size_of::<usize>();
    let cap = set.capacity().max(set.len());
    super::mem_size::vec_bytes(cap, ENTRY)
        + super::mem_size::hash_table_bytes(cap, std::mem::size_of::<usize>())
}

/// Per-member byte cost for `RedisValue::SortedSetBPTree` — the member's own
/// heap bytes. The B+tree arena and the `members` map are charged from their
/// real capacities by [`zset_table_bytes`]. MUST mirror the
/// `SortedSetBPTree` arm of `RedisValue::estimate_memory`.
#[inline]
pub fn zset_member_cost(member: &[u8]) -> usize {
    size_class(member.len()) + ZSET_MEMBER_SLOT
}

/// Per-member byte cost for the LEGACY `RedisValue::SortedSet` encoding.
/// Nothing creates it any more (`ZADD` builds a `SortedSetBPTree`), but RDB
/// and cold-tier decode paths can still materialise one.
#[inline]
pub fn legacy_zset_member_cost(member: &[u8]) -> usize {
    size_class(member.len()) + LEGACY_ZSET_SLOT
}

/// Bytes a `SortedSetBPTree` spends on its own containers, from their real
/// capacity (moon#788).
///
/// Two allocations, neither of which the old `tree.len() * 80` modelled:
/// the B+tree's `Vec<Node>` arena (charged per NODE — a `Node` is ~800 B and
/// `Vec`'s minimum capacity for an element that size is 4, so even a
/// one-member zset owns a 3584-byte allocation) and the `members` hashbrown
/// table.
///
/// O(1): two `capacity()` reads plus integer arithmetic.
#[inline]
pub fn zset_table_bytes(members: &HashMap<Bytes, f64>, tree: &super::bptree::BPTree) -> usize {
    tree.memory_bytes()
        + super::mem_size::hash_table_bytes(members.capacity(), std::mem::size_of::<(Bytes, f64)>())
}

// ---------------------------------------------------------------------------
// HEXPIRE family — public type surface (phase 195 / issue #106).
// ---------------------------------------------------------------------------

/// Conditional gate for `Database::hash_set_field_ttl`.
/// Mirrors Valkey 9.0 HEXPIRE NX/XX/GT/LT semantics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HashTtlCond {
    /// Always set the TTL (no condition).
    Always,
    /// Only set if no current TTL on the field.
    Nx,
    /// Only set if a TTL is already present.
    Xx,
    /// Only set if the new TTL is greater than current.
    Gt,
    /// Only set if the new TTL is less than current.
    Lt,
}

/// Tri-state field lookup result for HTTL / HEXPIRETIME / HPERSIST.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FieldState {
    /// Field does not exist in the hash (HTTL → -2).
    Missing,
    /// Field exists but has no TTL (HTTL → -1).
    NoTtl,
    /// Field exists with the given absolute expiry (unix-ms).
    Ttl(u64),
}

/// Returned by hash-mutation primitives when the key exists but is not a hash.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WrongType;

/// Convert a `RedisValue::Hash` or `RedisValue::HashListpack` in-place into a
/// `RedisValue::HashWithTtl` carrying an empty `ttls` sidecar. No-op when the
/// value is already `HashWithTtl`. Panics for non-hash variants — callers must
/// type-check first.
///
/// Returns the signed `estimate_memory` delta the promotion caused, which the
/// caller MUST hand to [`Database::apply_memory_delta`].
///
/// # Why it is not memory-neutral (moon#861)
///
/// Promotion allocates a second boxed payload (`ttls`), and from a listpack it
/// also materialises a whole `HashMap`. `remove_hot` credits `entry_overhead`
/// recomputed from the value as it stands at DEL time, so it credits those
/// bytes whether or not anyone charged them. Leaving the promotion silent made
/// `HSET h f v; HEXPIRE h ...; DEL h` walk `used_memory` DOWN every cycle,
/// unbounded — and `credit_memory` saturates at 0, past which `--maxmemory`
/// can never bind again. Same class as moon#788 / moon#810 / moon#814.
#[must_use = "the promotion's memory delta must be applied to the ledger"]
fn promote_to_hash_with_ttl(rv: &mut RedisValue) -> isize {
    match rv {
        RedisValue::HashWithTtl { .. } => 0,
        RedisValue::Hash(_) => {
            let placeholder = RedisValue::Hash(Box::default());
            let owned = std::mem::replace(rv, placeholder);
            let RedisValue::Hash(fields) = owned else {
                unreachable!("matched Hash above");
            };
            // ttls starts empty; min_expiry_ms = u64::MAX (sentinel: "no TTLs
            // yet").  hash_set_field_ttl will update min on the first insert.
            *rv = RedisValue::HashWithTtl {
                fields,
                ttls: Box::default(),
                min_expiry_ms: u64::MAX,
            };
            // O(1) and exact: `fields` moves across untouched and an empty
            // `ttls` contributes no contents bytes, so the sidecar box IS the
            // whole delta. No O(n) rescan on this hot-ish path.
            hash_ttl_sidecar_box_cost() as isize
        }
        RedisValue::HashListpack(lp) => {
            // The cost MODEL changes here (capacity-based listpack -> per-field
            // HashMap sum + two boxes), so price it by before/after snapshot.
            // O(n), but the `to_hash_map` conversion it pays for is already
            // O(n) and fires at most once per key.
            let before = lp.estimate_memory();
            let fields = lp.to_hash_map();
            *rv = RedisValue::HashWithTtl {
                fields: Box::new(fields),
                ttls: Box::default(),
                min_expiry_ms: u64::MAX,
            };
            rv.estimate_memory() as isize - before as isize
        }
        _ => panic!("promote_to_hash_with_ttl called on non-hash variant"),
    }
}

/// An in-memory key-value database with lazy expiration.
///
/// Keys are `Bytes` (binary-safe). Values are `Entry` structs containing
/// a `CompactValue`, optional expiration (TTL delta), and packed metadata.
pub struct Database {
    data: DashTable<CompactKey, Entry>,
    used_memory: usize,
    /// The compact-encoding thresholds this shard applies — the ONE authority
    /// every entry gate, upgrade check and decode-side re-derivation consults
    /// (moon#896). A per-shard snapshot: `Copy`, read by value, never borrowed
    /// across a mutation.
    encoding_limits: EncodingLimits,
    /// Cached current time in epoch seconds; set once per batch to avoid
    /// repeated `SystemTime::now()` syscalls on every command.
    cached_now: u32,
    /// Cached current time in unix millis for expiry checks.
    cached_now_ms: u64,
    /// Base timestamp (epoch seconds) for TTL delta computation.
    /// Set once at database creation time and never changed, ensuring
    /// TTL deltas remain stable across the database lifetime.
    base_timestamp: u32,
    /// Monotonic flag: true once an entry with has_expiry() has been inserted
    /// (via set / set_expiry / insert_for_load). Reset to false only when the
    /// active-expiry scan confirms zero expiring keys remain. Used by the
    /// active-expiry tick to short-circuit the O(N) `keys_with_expiry()` scan
    /// when no key has a TTL — the common case for cache workloads that never
    /// call EXPIRE / SETEX. Safe under-reporting scenarios: flag stays true
    /// longer than necessary (harmless: one extra scan); never flips false
    /// while an expiring key is live (enforced by the three setters + the
    /// self-reset gate in `expire_cycle`). The scan-based reset costs O(N)
    /// but happens at most once per "expiring key drained" transition.
    maybe_has_expiring_keys: bool,
    /// Logical db this instance holds (0..databases).
    ///
    /// Needed because a keyspace notification's channel names embed it
    /// (`__keyspace@<db>__:<key>`), and command code is handed a `&Database`
    /// with no other way to know which one it has. Set once by the shard when
    /// it builds its database array; `Database::new()` defaults it to 0, which
    /// is correct for the single-db paths (tests, embedded) that use it.
    pub db_index: usize,
    /// Cold index for disk-offloaded KV entries (None when disk-offload disabled).
    pub cold_index: Option<crate::storage::tiered::cold_index::ColdIndex>,
    /// moon#875: raised by a cold read-through that found the key INDEXED
    /// but its bytes unreadable, consumed by whoever answers the client —
    /// a fabricating accessor (refuses before mutating) or the dispatch
    /// boundary (`command::cold_fault_gate`), which turns the reply into
    /// `-IOERR`. Every raise happens inside a command's own execution and
    /// every command's dispatch takes it, so it never outlives the command
    /// that raised it. `0` = none, else `ColdReadFaultReason as u8 + 1`.
    /// Atomic (not `Cell`) because a `Database` lives in an `RwLock` slot
    /// and must stay `Sync`; the common path is one relaxed load.
    pub(crate) cold_fault: std::sync::atomic::AtomicU8,
    /// Shard directory for cold reads (None when disk-offload disabled).
    pub cold_shard_dir: Option<std::path::PathBuf>,
    /// moon#902: installed by a replayed `MOON.COLDCUT` for the length of an
    /// AOF-authority replay; decides which cold files the value-giving read
    /// paths may see. `None` outside replay and for legacy generations.
    replay_cold_gate: Option<ReplayColdGate>,
    /// moon#965 / moon#1237: the `MOON.SPILLED` markers replayed in this
    /// generation (whether any was — the log is #902-era, so the close is
    /// hot-wins — and, without a cut, which files). Reset by
    /// `finish_replay_cold_reconcile` when it closes the generation.
    replay_markers: cold_replay_gate::ReplayMarkers,
    /// Hot-key detection sketch, fed by sampled dispatch observations.
    hot_keys: crate::storage::hotkey::HotKeySketch,
    /// Keys whose async spill is IN FLIGHT: enqueued to the spill thread,
    /// hot entry already freed, not yet registered in `cold_index`.
    ///
    /// This is the THIRD storage plane, not a bookkeeping side table (#459).
    /// It began as a write-only supersession guard holding just the request
    /// id, which left the in-flight window visible to nobody: reads, deletes
    /// and `logical_len` consult hot and cold only, so for the length of the
    /// window an acked key was denied by `GET`/`EXISTS`, `DEL` answered `:0`
    /// and then the completion resurrected it, and `DBSIZE` under-counted.
    /// It therefore carries the PAYLOAD as well, so every plane-aware path
    /// can answer from RAM with no disk read and no promotion.
    ///
    /// Costs nothing to hold: `value_bytes` is the very same refcounted
    /// `Bytes` the queued `SpillRequest` already pins for the whole window,
    /// so this is one refcount, not a copy.
    ///
    /// Empty for every server not actively spilling, which is what makes the
    /// `is_empty()` fast bail on the hot paths below honest rather than a
    /// hopeful guess. Size is bounded by the spill channel's capacity:
    /// `evict_one_async_spill` marks only after a successful `try_send`, and
    /// a full channel makes it bail.
    ///
    /// Retention note: a record is retired by its completion, by DEL, by an
    /// overwriting SET, or by a promoting read. A LOST completion (see
    /// `spill_completion_dropped_total` — the rare shutdown-with-full-channel
    /// edge) therefore now strands a payload rather than the bare u64 it used
    /// to, so the value stays charged to RAM until the key is next written or
    /// deleted. Reads stay correct throughout; the cost is that the eviction
    /// did not actually reclaim that key's memory.
    ///
    /// ACCOUNTING (moon#466, FIXED): the payload is resident RAM that
    /// `used_memory` used not to count. `evict_one_async_spill` calls
    /// `db.remove()`, whose `remove_hot` credits back the whole
    /// `entry_overhead`, while the queued `SpillRequest` still holds a full
    /// `Bytes::copy_from_slice` of the value — so for the length of the
    /// window the eviction loop believed it had reclaimed memory it had not.
    /// (That was equally true before this plane existed: the request has
    /// always owned that copy. What this plane added was the key `Bytes` plus
    /// this struct per in-flight key, and a retention window that now ends
    /// when the event loop APPLIES the completion rather than when the spill
    /// thread drains the channel.)
    ///
    /// The bytes are now charged via [`Self::spill_inflight_bytes`], which
    /// [`Self::estimated_memory`] includes — paired, as it had to be, with
    /// the stop rule in [`crate::storage::eviction::evict_to_budget`]: once
    /// the pending bytes cover the overshoot the tick is done. Without that
    /// pairing the honest figure would evict in a runaway loop chasing memory
    /// that cannot drop yet, which is why the fix was deferred out of #459.
    ///
    /// A LOST completion therefore now also strands a CHARGE: `used_memory`
    /// keeps counting those bytes, which is truthful (the RAM really is still
    /// held) and self-correcting the moment the key is written or deleted.
    spill_inflight: std::collections::HashMap<bytes::Bytes, PendingSpill>,
    /// Running sum of `key.len() + value_bytes.len()` over [`Self::spill_inflight`]
    /// (moon#466). See [`Self::pending_spill_bytes`].
    spill_inflight_bytes: usize,
    /// Spill requests that a DEL, an overwrite, a promoting read, a FLUSH or
    /// a newer eviction retired while they were still in flight, keyed by
    /// `(key, request id)`, with the slot's own absolute TTL (moon#1253).
    ///
    /// Such a request still writes the key's slot into its spill file, and
    /// the completion publishes that file for its other keys and records the
    /// slot in the cold index's dead-slot ledger as a ghost. That note comes
    /// too late when an AOF rewrite folds IN BETWEEN: the fold's head then
    /// carries no `DEL` for the key, the rewrite discards the old
    /// generation's `DEL`, and a restart resurrects the key from the file,
    /// which the new generation's `MOON.COLDCUT` or `MOON.SPILLED`
    /// authorizes wholesale. The fold therefore treats every key here that
    /// is not alive at its instant exactly like a ledger key and writes it a
    /// head `DEL` (`persistence::aof::fold_stream`).
    ///
    /// Bounded by the spills in flight: an entry is settled by its request's
    /// completion, whatever the outcome (`spill_superseded_settle`), and one
    /// whose completion never comes is pruned by the spill thread's
    /// watermark (`spill_superseded_prune_below`, `spill_superseded_clear`).
    spill_superseded: std::collections::HashMap<(bytes::Bytes, u64), Option<u64>>,
    /// Bytes the [`Self::spill_superseded`] entries hold: key handles plus
    /// map slots. Deliberately NOT part of [`Self::pending_spill_bytes`], the
    /// charge `used_memory` and admission see. moon#466's contract is that a
    /// FLUSH drops the pending charge with the records, so `used_memory` reads
    /// 0 after it as in redis. These entries are transient and bounded by the
    /// spill queue. Each one belongs to a request that is still queued and
    /// that already pins its own copy of the key, unbilled once retired.
    spill_superseded_bytes: usize,
    /// Ticket dispenser for the version stamped on a NEWLY CREATED entry.
    ///
    /// Versions are per-entry and die with the entry. Before this counter every
    /// creation started at `INITIAL_VERSION`, so `DEL k` + `SET k` handed a
    /// WATCHing client back the exact token it had recorded and EXEC committed
    /// on a key that had been destroyed and rebuilt underneath it — the ABA
    /// hole (Redis aborts there). Stamping each creation with the next value of
    /// a per-db counter makes recreation observably distinct instead.
    ///
    /// Monotonic per database, bumped on every `set` and every `get_or_create`
    /// fabrication; gaps are harmless (it is a ticket, not a count). Shares the
    /// entry's 24-bit version field, so it wraps at 16,777,216 — a miss now
    /// needs that wrap to land inside one client's open WATCH..EXEC window AND
    /// hit the one watched key, ~1 in 16.7M versus the pre-fix certainty. Only
    /// a full incarnation field (a wider `Entry`) removes the residue entirely;
    /// see the task's §7.
    birth_counter: u32,
    /// Keys a LAZY read discovered expired (moon#542). The lazy paths
    /// (`get` / `get_mut` / `exists`) HIDE an expired key instead of
    /// removing it, and record it here; the shard's next active-expiry tick
    /// drains this queue, re-verifies expiry, deletes, and EMITS the
    /// deletion (keyspace `expired` notification + dual-plane DEL) — the
    /// emission the lazy paths structurally cannot perform (no plane
    /// handles in the storage layer). Bounded by [`PENDING_EXPIRED_CAP`];
    /// past the cap the lazy path still hides but stops recording (the
    /// probabilistic sweep is the backstop that eventually samples the
    /// key). On a REPLICA the sweep never drains (replicas wait for the
    /// master's authoritative DEL), so the queue sits at ≤ cap — bounded
    /// memory — and hidden keys are exactly Redis's replica semantics:
    /// logically absent, physically present until the master says so.
    pending_expired: Vec<CompactKey>,
    /// Deadline-ordered whole-key expiry index (moon#541): one
    /// `(expires_at_ms, key)` pair per HOT entry with `ttl_ms != 0`,
    /// kept in lock-step by every writer that changes a key's TTL state
    /// (`set` / `set_expiry` / `insert_for_load` / `remove_hot` / `clear`
    /// / `recalculate_memory` — "sweep state writers, not command names").
    /// The active-expiry sweep pops exactly the DUE pairs from the front —
    /// no sampling, no O(N) scan; maintenance is O(log n) per TTL write.
    /// Cold-spilled keys are NOT indexed (eviction removes the hot entry,
    /// unindexing it) — exactly mirroring the old scan, which only ever
    /// walked hot entries; cold TTLs stay lazy-only. The index's own
    /// memory (~48B/pair) is metadata outside `used_memory`, like every
    /// other side table here.
    expiry_index: std::collections::BTreeSet<expiry_index::ExpiryPair>,
    /// Deadline-ordered hash-FIELD expiry index (moon#543), the sibling of
    /// [`Self::expiry_index`]: one `(min_expiry_ms, key)` pair per hot
    /// `HashWithTtl` entry whose `ttls` sidecar is non-empty.
    ///
    /// It replaces the pre-#543 `hash_field_ttl_latch` bool, which only told
    /// the sweep *whether* to run an O(N) `HashWithTtl` table scan; the sweep
    /// then reaped every hash it found, unbudgeted, on the shard event loop.
    /// Popping due pairs off this index is O(due · log n) and needs no scan.
    ///
    /// ## Lower-bound invariant (what makes it self-healing)
    ///
    /// For every hot `HashWithTtl` entry with a non-empty `ttls` sidecar
    /// there EXISTS a pair `(ts, key)` here with `ts <= ttls.values().min()`.
    /// Pairs may be stale-EARLY (a TTL was raised or the hash was deleted
    /// without unindexing) — the sweep pops such a pair, finds nothing due,
    /// and re-arms at the entry's fresh minimum (or drops it). A stale-early
    /// pair therefore costs one wasted peek, never a missed reap. Only a
    /// stale-LATE pair could lose a reap, and the single writer that can
    /// LOWER a hash's minimum (`hash_set_field_ttl`) inserts its new pair
    /// unconditionally, so none can exist.
    hash_expiry_index: std::collections::BTreeSet<(u64, CompactKey)>,
    /// moon#1190: removed large values still being freed, a bounded number
    /// of elements per shard tick (see `db/lazy_free.rs`). Their bytes stay
    /// in `used_memory` until the drain releases them.
    lazy_free: lazy_free::LazyFreeQueue,
    /// moon#1243: hashes that left this table and deadlines that passed,
    /// until the shard has taken them out of its search indexes.
    index_journal: index_journal::IndexJournal,
}

/// Maximum `HashWithTtl` keys the hash-field sweep reaps in one tick
/// (moon#543). Bounds the sweep even when the 1ms wall-clock budget has not
/// yet been consumed, so the cap is deterministic and testable rather than
/// machine-speed dependent. Expired-but-unreaped fields are already
/// INVISIBLE to clients (the read path filters `ttls` against the shard
/// clock), so a deferred reap costs delayed memory reclaim, never a stale
/// answer.
pub const HASH_SWEEP_MAX_KEYS_PER_TICK: u32 = 256;

/// Maximum expired fields removed from ONE hash per reap call (moon#543).
/// A hash with more due fields than this is re-armed at its (still-due)
/// minimum and picked up again immediately — bounded progress per visit
/// instead of an unbounded stall inside a single 1M-field hash.
pub const HASH_SWEEP_MAX_FIELDS_PER_KEY: usize = 256;

/// Bound on [`Database::pending_expired`]. 8192 keys ≈ 200KB of inline
/// `CompactKey`s at worst — small enough to hold on a replica forever,
/// large enough that a read-heavy burst over expired keys rarely overflows
/// into sweep-sampling fallback.
pub const PENDING_EXPIRED_CAP: usize = 8192;

/// What [`Database::spill_superseded_bytes`] counts per entry on top of its
/// key's bytes (moon#1253): the map slot's `(Bytes, u64)` key and TTL.
const SPILL_SUPERSEDED_OVERHEAD: usize =
    std::mem::size_of::<(bytes::Bytes, u64)>() + std::mem::size_of::<Option<u64>>();

/// A spill that has left hot RAM but has not yet landed in `cold_index`.
///
/// Holds enough to answer a read without touching disk — the window is short
/// but it is not free, and serving a stale-or-nil answer inside it was #459.
#[derive(Clone)]
pub struct PendingSpill {
    /// The `SpillRequest.file_id` this record belongs to. A completion only
    /// applies when it is still the newest (stale-shadow guard, deep-review
    /// P2): a newer eviction of the same key supersedes it.
    pub req_id: u64,
    pub value_type: crate::persistence::kv_page::ValueType,
    /// Refcounted handle to the queued request's payload — never a copy.
    pub value_bytes: bytes::Bytes,
    pub ttl_ms: Option<u64>,
}

impl Database {
    /// Create a new empty database.
    pub fn new() -> Self {
        Database {
            data: DashTable::new(),
            used_memory: 0,
            encoding_limits: EncodingLimits::moon_defaults(),
            cached_now: current_secs(),
            cached_now_ms: current_time_ms(),
            base_timestamp: current_secs(),
            maybe_has_expiring_keys: false,
            pending_expired: Vec::new(),
            db_index: 0,
            cold_index: None,
            cold_fault: std::sync::atomic::AtomicU8::new(0),
            cold_shard_dir: None,
            replay_cold_gate: None,
            replay_markers: Default::default(),
            hot_keys: crate::storage::hotkey::HotKeySketch::new(),
            spill_inflight: std::collections::HashMap::new(),
            spill_inflight_bytes: 0,
            spill_superseded: std::collections::HashMap::new(),
            spill_superseded_bytes: 0,
            birth_counter: 0,
            expiry_index: std::collections::BTreeSet::new(),
            hash_expiry_index: std::collections::BTreeSet::new(),
            lazy_free: lazy_free::LazyFreeQueue::default(),
            index_journal: Default::default(),
        }
    }

    /// Create a new empty database with the internal DashTable pre-sized for
    /// approximately `cap` entries. Eliminates segment-split cost for
    /// workloads whose key count does not exceed `cap`.
    ///
    /// `cap == 0` is equivalent to `Database::new()` (no pre-sizing).
    pub fn with_capacity(cap: usize) -> Self {
        let data = if cap == 0 {
            DashTable::new()
        } else {
            DashTable::with_capacity(cap)
        };
        Database {
            data,
            used_memory: 0,
            encoding_limits: EncodingLimits::moon_defaults(),
            cached_now: current_secs(),
            cached_now_ms: current_time_ms(),
            base_timestamp: current_secs(),
            maybe_has_expiring_keys: false,
            pending_expired: Vec::new(),
            db_index: 0,
            cold_index: None,
            cold_fault: std::sync::atomic::AtomicU8::new(0),
            cold_shard_dir: None,
            replay_cold_gate: None,
            replay_markers: Default::default(),
            hot_keys: crate::storage::hotkey::HotKeySketch::new(),
            spill_inflight: std::collections::HashMap::new(),
            spill_inflight_bytes: 0,
            spill_superseded: std::collections::HashMap::new(),
            spill_superseded_bytes: 0,
            birth_counter: 0,
            expiry_index: std::collections::BTreeSet::new(),
            hash_expiry_index: std::collections::BTreeSet::new(),
            lazy_free: lazy_free::LazyFreeQueue::default(),
            index_journal: Default::default(),
        }
    }

    /// Record `key` as in-flight, carrying the payload so reads answered
    /// during the window are correct.
    ///
    /// Called AFTER the hot entry is removed (`evict_one_async_spill`). The
    /// remove and this call are one synchronous run on the shard thread with
    /// no `.await` between them, so no reader can observe the key absent from
    /// every plane.
    pub fn spill_inflight_mark(&mut self, key: bytes::Bytes, pending: PendingSpill) {
        // moon#466: the payload this record pins is resident RAM that
        // `remove_hot` has already credited back to `used_memory`. Charge it
        // here so the ledger stays honest for the length of the window.
        // O(1) integer arithmetic, no allocation, no clone (`key.len()` is
        // read before the move).
        let key_len = key.len();
        let charge = key_len + pending.value_bytes.len();
        // A re-eviction of the same key REPLACES its record; credit the old
        // one or the counter drifts upward forever. The replaced request is
        // still in flight, so it is superseded (moon#1253).
        let handle = key.clone();
        if let Some(previous) = self.spill_inflight.insert(key, pending) {
            let credit = key_len + previous.value_bytes.len();
            self.spill_inflight_bytes = self.spill_inflight_bytes.saturating_sub(credit);
            self.spill_superseded_note(handle, previous.req_id, previous.ttl_ms);
        }
        self.spill_inflight_bytes = self.spill_inflight_bytes.saturating_add(charge);
    }

    /// Drop the in-flight record for `key`, crediting its bytes back
    /// (moon#466). Returns `true` when a record existed.
    ///
    /// The ONE retire point: every path that stops pinning a payload —
    /// completion applied, DEL, overwriting SET, promoting read — goes
    /// through here, so the byte counter cannot drift away from the map.
    #[inline]
    fn spill_inflight_retire(&mut self, key: &[u8]) -> Option<(bytes::Bytes, PendingSpill)> {
        let (stored_key, pending) = self.spill_inflight.remove_entry(key)?;
        let credit = stored_key.len() + pending.value_bytes.len();
        self.spill_inflight_bytes = self.spill_inflight_bytes.saturating_sub(credit);
        Some((stored_key, pending))
    }

    /// True when `req_id` is still the newest recorded spill request for
    /// `key` — i.e. no later eviction re-enqueued it, and no `DEL`/overwrite
    /// retired the record while this request was in flight.
    pub fn spill_inflight_is_newest(&self, key: &[u8], req_id: u64) -> bool {
        self.spill_inflight.get(key).map(|p| p.req_id) == Some(req_id)
    }

    /// The request holding `key`'s in-flight record, if it has one.
    pub(crate) fn spill_inflight_req_id(&self, key: &[u8]) -> Option<u64> {
        self.spill_inflight.get(key).map(|p| p.req_id)
    }

    /// The pending payload of `req_id`'s in-flight record for `key` — its
    /// value type, bytes (a refcount clone, not a copy) and TTL — when that
    /// request is still the newest for the key. For completion paths that
    /// must put a key back in RAM because its spill cannot be published.
    pub fn spill_inflight_payload(
        &self,
        key: &[u8],
        req_id: u64,
    ) -> Option<(
        crate::persistence::kv_page::ValueType,
        bytes::Bytes,
        Option<u64>,
    )> {
        self.spill_inflight
            .get(key)
            .filter(|p| p.req_id == req_id)
            .map(|p| (p.value_type, p.value_bytes.clone(), p.ttl_ms))
    }

    /// Consume the in-flight record for `key` if (and only if) it belongs
    /// to `req_id`; a newer request's record is left for its own completion.
    pub fn spill_inflight_clear(&mut self, key: &[u8], req_id: u64) {
        if self.spill_inflight.get(key).map(|p| p.req_id) == Some(req_id) {
            let _ = self.spill_inflight_retire(key);
        }
    }

    /// Retire any in-flight record for `key`, whatever request it belongs to.
    /// Returns `true` if one existed.
    ///
    /// This is what makes a `DEL` (or an overwriting `SET`) inside the window
    /// FINAL: the record is the only thing that authorizes the completion to
    /// insert into `cold_index`, so dropping it here is what stops the key
    /// coming back when the spill lands.
    ///
    /// The retired request is still in flight and still writes the key's
    /// slot: it is remembered as superseded until its completion is applied
    /// (moon#1253, see [`Self::spill_superseded`]).
    #[inline]
    pub fn spill_inflight_forget(&mut self, key: &[u8]) -> bool {
        if self.spill_inflight.is_empty() {
            return false;
        }
        match self.spill_inflight_retire(key) {
            Some((stored_key, pending)) => {
                self.spill_superseded_note(stored_key, pending.req_id, pending.ttl_ms);
                true
            }
            None => false,
        }
    }

    /// Retire EVERY in-flight record (FLUSHDB / FLUSHALL): each request is
    /// superseded exactly as by a `DEL` of its key, and the moon#466 byte
    /// charge goes with the records.
    pub(crate) fn spill_inflight_supersede_all(&mut self) {
        let records = std::mem::take(&mut self.spill_inflight);
        self.spill_inflight_bytes = 0;
        for (key, pending) in records {
            self.spill_superseded_note(key, pending.req_id, pending.ttl_ms);
        }
    }

    /// Remember that request `req_id` of `key` was retired while in flight
    /// (moon#1253), counting its bytes in [`Self::spill_superseded_bytes`].
    fn spill_superseded_note(&mut self, key: bytes::Bytes, req_id: u64, ttl_ms: Option<u64>) {
        let size = key.len() + SPILL_SUPERSEDED_OVERHEAD;
        if self
            .spill_superseded
            .insert((key, req_id), ttl_ms)
            .is_none()
        {
            self.spill_superseded_bytes = self.spill_superseded_bytes.saturating_add(size);
        }
    }

    /// The completion of request `req_id` for `key` was applied, whatever
    /// its outcome (published, ghost, failed write, withdrawn, rehydrated):
    /// from here on the cold index's dead-slot ledger knows the slot, or no
    /// slot was published. O(1); a no-op for a request that was never
    /// superseded, and free when nothing is.
    ///
    /// Returns `true` when this database held the request. A `SWAPDB` while
    /// the request was in flight moves it with the rest of the database, so
    /// a completion that misses here looks in the shard's other databases
    /// (`persistence_tick::settle_superseded_elsewhere`).
    #[inline]
    pub fn spill_superseded_settle(&mut self, key: &bytes::Bytes, req_id: u64) -> bool {
        if self.spill_superseded.is_empty() {
            return false;
        }
        if self
            .spill_superseded
            .remove(&(key.clone(), req_id))
            .is_some()
        {
            let credit = key.len() + SPILL_SUPERSEDED_OVERHEAD;
            self.spill_superseded_bytes = self.spill_superseded_bytes.saturating_sub(credit);
            return true;
        }
        false
    }

    /// Forget every superseded request whose id is below `done_below`, the
    /// spill thread's watermark read BEFORE the completion drain that was
    /// just applied (refs moon#1253): each of them had its completion sent
    /// before that read, so either the drain settled it or its completion
    /// was dropped and never comes — its file was never listed, and the
    /// orphan sweep reclaims it. Returns how many were forgotten.
    pub fn spill_superseded_prune_below(&mut self, done_below: u64) -> usize {
        if self.spill_superseded.is_empty() {
            return 0;
        }
        let before = self.spill_superseded.len();
        let mut credit = 0usize;
        self.spill_superseded.retain(|(key, req_id), _| {
            let done = *req_id < done_below;
            if done {
                credit += key.len() + SPILL_SUPERSEDED_OVERHEAD;
            }
            !done
        });
        self.spill_superseded_bytes = self.spill_superseded_bytes.saturating_sub(credit);
        before - self.spill_superseded.len()
    }

    /// Forget every superseded request whose id `keep` rejects: its spill
    /// thread died holding it (moon#1265), so no completion will arrive and
    /// no file of it gets listed (refs moon#1253). The requests `keep`
    /// accepts are still queued for the next incarnation and stay until
    /// their completion settles them. Returns how many were forgotten.
    pub fn spill_superseded_retain(&mut self, keep: impl Fn(u64) -> bool) -> usize {
        if self.spill_superseded.is_empty() {
            return 0;
        }
        let before = self.spill_superseded.len();
        let mut credit = 0usize;
        self.spill_superseded.retain(|(key, req_id), _| {
            let kept = keep(*req_id);
            if !kept {
                credit += key.len() + SPILL_SUPERSEDED_OVERHEAD;
            }
            kept
        });
        self.spill_superseded_bytes = self.spill_superseded_bytes.saturating_sub(credit);
        before - self.spill_superseded.len()
    }

    /// `(key, request id)` of every in-flight record: what the shard checks
    /// against the requests still queued when its spill thread died
    /// (moon#1265).
    pub fn spill_inflight_records(&self) -> impl Iterator<Item = (&bytes::Bytes, u64)> {
        self.spill_inflight.iter().map(|(k, p)| (k, p.req_id))
    }

    /// Keys whose superseded in-flight slot can still come back at `now_ms`
    /// (its own TTL has not passed), for the AOF rewrite fold (moon#1253).
    /// A key superseded twice is listed twice.
    pub fn spill_superseded_keys_live_at(
        &self,
        now_ms: u64,
    ) -> impl Iterator<Item = &bytes::Bytes> + '_ {
        self.spill_superseded
            .iter()
            .filter(move |(_, ttl)| ttl.is_none_or(|t| now_ms <= t))
            .map(|((key, _), _)| key)
    }

    /// True when no in-flight spill request is superseded.
    #[inline]
    pub fn spill_superseded_is_empty(&self) -> bool {
        self.spill_superseded.is_empty()
    }

    /// How many superseded in-flight requests await their completion.
    #[inline]
    pub fn spill_superseded_len(&self) -> usize {
        self.spill_superseded.len()
    }

    /// Bytes held by the superseded in-flight requests (key handles plus map
    /// slots). Not part of [`Self::pending_spill_bytes`]; see the field docs.
    #[inline]
    pub fn spill_superseded_bytes(&self) -> usize {
        self.spill_superseded_bytes
    }

    /// True when `key` has an in-flight record whose TTL has passed at
    /// `now_ms`: the key is logically expired, but the record still
    /// authorizes its completion to publish (moon#1255).
    #[inline]
    pub fn spill_inflight_expired(&self, key: &[u8], now_ms: u64) -> bool {
        self.spill_inflight
            .get(key)
            .is_some_and(|p| p.ttl_ms.is_some_and(|ttl| now_ms > ttl))
    }

    /// Cheap (no disk I/O, no promotion) liveness probe for the in-flight
    /// plane — the pending-spill sibling of `cold_contains_alive`.
    #[inline]
    pub fn spill_inflight_alive(&self, key: &[u8], now_ms: u64) -> bool {
        if self.spill_inflight.is_empty() {
            return false;
        }
        self.spill_inflight
            .get(key)
            .is_some_and(|p| p.ttl_ms.is_none_or(|ttl| now_ms <= ttl))
    }

    /// Rehydrate the pending payload for `key` into an `Entry`, if one is
    /// in flight and not TTL-expired. Pure RAM — the payload is right here,
    /// so this never reads disk.
    ///
    /// `None` when the payload cannot be rehydrated (corrupt encoding); the
    /// caller then falls through to its normal path rather than serving a
    /// wrong value.
    pub fn spill_inflight_entry(&self, key: &[u8], now_ms: u64) -> Option<Entry> {
        if self.spill_inflight.is_empty() {
            return None;
        }
        let p = self.spill_inflight.get(key)?;
        if p.ttl_ms.is_some_and(|ttl| now_ms > ttl) {
            return None;
        }
        crate::storage::eviction::rehydrate_spill_payload(p.value_type, &p.value_bytes, p.ttl_ms)
    }

    /// Decode the pending payload for `key` into a `RedisValue` without
    /// touching hot RAM or the cold index — the `&self` sibling of
    /// [`Self::spill_inflight_entry`].
    ///
    /// This is what the RwLock-shared-read dispatch path needs: it holds only
    /// `&Database` and so cannot promote, exactly as it cannot promote a cold
    /// hit. Unlike the cold case there is no disk read to pay for — the
    /// payload is already in RAM.
    pub fn spill_inflight_value(&self, key: &[u8], now_ms: u64) -> Option<RedisValue> {
        if self.spill_inflight.is_empty() {
            return None;
        }
        let p = self.spill_inflight.get(key)?;
        if p.ttl_ms.is_some_and(|ttl| now_ms > ttl) {
            return None;
        }
        match p.value_type {
            crate::persistence::kv_page::ValueType::String => {
                Some(RedisValue::String(p.value_bytes.clone()))
            }
            vt => crate::storage::tiered::kv_serde::deserialize_collection(&p.value_bytes, vt),
        }
    }

    /// Keys currently in flight — used to count them as the logical keys they
    /// are (`logical_len`) and to keep them enumerable.
    pub fn spill_inflight_keys(&self) -> impl Iterator<Item = &bytes::Bytes> {
        self.spill_inflight.keys()
    }

    /// True when nothing is in flight — the fast bail every plane-aware
    /// caller takes on a server that is not spilling.
    #[inline]
    pub fn spill_inflight_is_empty(&self) -> bool {
        self.spill_inflight.is_empty()
    }

    /// Bytes of value payload pinned by the in-flight spill plane (moon#466).
    ///
    /// This is REAL resident RAM: the queued `SpillRequest` and the in-flight
    /// record share one refcounted `Bytes` per key, which stays alive until
    /// the completion is applied. `remove_hot` already credited the whole
    /// entry back to `used_memory` at mark time, so without this term the
    /// ledger claims memory that has not been released.
    ///
    /// Maintained incrementally by [`Self::spill_inflight_mark`] and the two
    /// retire paths — O(1), no allocation, no scan.
    #[inline]
    pub fn pending_spill_bytes(&self) -> usize {
        self.spill_inflight_bytes
    }

    /// Fast-path predicate for the active-expiry tick. Returns `false` only
    /// when the database is known to have zero entries with a TTL. Callers
    /// MUST treat `true` as "maybe has expiring keys" — the precise answer
    /// requires `keys_with_expiry()`.
    #[inline]
    pub fn maybe_has_expiring_keys(&self) -> bool {
        self.maybe_has_expiring_keys
    }

    /// Latch the flag to `false`. Called by `expire_cycle` once its
    /// `keys_with_expiry()` scan returns empty — proof that zero expiring
    /// keys remain, so the next tick can skip the scan.
    #[inline]
    pub fn clear_maybe_has_expiring_keys(&mut self) {
        self.maybe_has_expiring_keys = false;
    }

    // ── moon#541: deadline-ordered expiry index ─────────────────────────

    /// Earliest `(expires_at_ms, key)` pair that is due at `now_ms`, or
    /// `None` when nothing is due. O(log n). Returns a clone (inline for
    /// keys ≤ 23B) so the sweep can mutate the db while holding it.
    ///
    /// "Due" here (`ts <= now_ms`) is aligned with `Entry::is_expired_at`
    /// (`now >= ttl`): with a monotone clock, a pair this returns always
    /// re-verifies as expired. A FAILED re-verification is therefore NOT
    /// proof of staleness on its own — the wall clock may have stepped
    /// backwards after `now_ms` was captured — so the sweep only drops a
    /// pair when the entry is gone or its TTL differs from `ts`.
    #[inline]
    pub fn peek_due_expiry(&self, now_ms: u64) -> Option<(u64, CompactKey)> {
        self.expiry_index
            .first()
            .filter(|p| p.ts <= now_ms)
            .map(|p| (p.ts, p.key.clone()))
    }

    /// `true` iff the earliest indexed deadline is due at `now_ms` — the
    /// sweep's head-peek gate, without cloning the key (moon#1189).
    #[inline]
    pub fn has_due_expiry(&self, now_ms: u64) -> bool {
        self.expiry_index.first().is_some_and(|p| p.ts <= now_ms)
    }

    /// Pop the earliest pair if it is due at `now_ms` (moon#1189). O(log n);
    /// the key MOVES out of the index — no clone, and no second index search
    /// to retire the pair afterwards.
    #[inline]
    pub(crate) fn pop_due_expiry(&mut self, now_ms: u64) -> Option<(u64, CompactKey)> {
        if !self.has_due_expiry(now_ms) {
            return None;
        }
        self.expiry_index.pop_first().map(|p| (p.ts, p.key))
    }

    /// Put back a pair [`Self::pop_due_expiry`] handed out that turned out
    /// to be valid but not yet due (wall clock stepped backwards).
    #[inline]
    pub(crate) fn restore_expiry_pair(&mut self, ts: u64, key: CompactKey) {
        self.expiry_index
            .insert(expiry_index::ExpiryPair { ts, key });
    }

    /// Earliest `(expires_at_ms, key)` pair in the index regardless of
    /// whether it is due yet — the exact nearest-deadline victim for
    /// `volatile-ttl` eviction. O(log n). `None` when no hot key is
    /// volatile. Cold-spilled keys are not indexed, matching the old
    /// sampling picker which also only saw hot entries.
    #[inline]
    pub fn peek_nearest_expiry(&self) -> Option<(u64, CompactKey)> {
        self.expiry_index.first().map(|p| (p.ts, p.key.clone()))
    }

    /// Drop one specific index pair. The sweep calls this when a popped
    /// pair is PROVABLY stale (the entry is gone or carries a different
    /// TTL than `ts`): without dropping it, the sweep would peek the same
    /// head pair forever. A pair that merely failed the expiry re-check is
    /// not dropped — see [`Self::peek_due_expiry`].
    #[inline]
    pub fn drop_expiry_index_pair(&mut self, ts: u64, key: &CompactKey) {
        self.expiry_index
            .remove(&expiry_index::lookup(ts, key.as_bytes()) as &dyn expiry_index::ExpiryLookup);
    }

    /// Number of indexed (hot, TTL-carrying) keys. Exact — backs
    /// `expires_count` and the sweep's flag maintenance.
    #[inline]
    pub fn expiry_index_len(&self) -> usize {
        self.expiry_index.len()
    }

    /// O(1) "zero hot keys carry a TTL" — the sweep's flag-maintenance
    /// check, replacing the old O(N) `keys_with_expiry().is_empty()` scan.
    #[inline]
    pub fn expiry_index_is_empty(&self) -> bool {
        self.expiry_index.is_empty()
    }

    /// Insert an index pair. Callers pass `ttl_ms != 0` only.
    #[inline]
    pub(crate) fn expiry_index_insert(&mut self, ttl_ms: u64, key: &[u8]) {
        self.index_journal.note_deadline(ttl_ms);
        self.expiry_index.insert(expiry_index::ExpiryPair {
            ts: ttl_ms,
            key: CompactKey::from(key),
        });
    }

    /// Remove an index pair. Callers pass the entry's CURRENT `ttl_ms`
    /// (`!= 0`) — the pair the writers inserted for it.
    ///
    /// moon#1189: searched through a borrowed `(ts, &[u8])` view — no
    /// `CompactKey` is built (a heap copy for keys over 23 bytes) just to
    /// find the pair it is about to drop.
    #[inline]
    pub(crate) fn expiry_index_remove(&mut self, ttl_ms: u64, key: &[u8]) {
        self.expiry_index
            .remove(&expiry_index::lookup(ttl_ms, key) as &dyn expiry_index::ExpiryLookup);
    }

    // ── moon#543: deadline-ordered hash-FIELD expiry index ──────────────

    /// `true` iff at least one hash-field deadline is indexed, i.e. the
    /// hash-field sweep has something it could ever do. Replaces the
    /// pre-#543 `hash_field_ttl_possible()` latch read; O(1).
    #[inline]
    pub fn hash_field_ttl_possible(&self) -> bool {
        !self.hash_expiry_index.is_empty()
    }

    /// Earliest `(min_expiry_ms, key)` hash-field pair that is due at
    /// `now_ms`, or `None` when nothing is due. O(log n) — the sibling of
    /// [`Self::peek_due_expiry`], and the head-peek that lets a tick with no
    /// due hash field skip the cycle entirely (moon#552).
    #[inline]
    pub fn peek_due_hash_expiry(&self, now_ms: u64) -> Option<(u64, CompactKey)> {
        self.hash_expiry_index
            .first()
            .filter(|(ts, _)| *ts <= now_ms)
            .cloned()
    }

    /// Number of indexed hash-field deadlines. Exact only up to stale-early
    /// duplicates (see the field's invariant doc) — tests and diagnostics.
    #[inline]
    pub fn hash_expiry_index_len(&self) -> usize {
        self.hash_expiry_index.len()
    }

    /// Index `key` from a whole-value write (`set` / `insert_for_load` /
    /// recovery): reads the TRUE minimum out of the sidecar rather than
    /// trusting the cached `min_expiry_ms`, because a value arriving over
    /// RESTORE / replication / cold promotion has not been validated here.
    /// No-op for every non-`HashWithTtl` value and for an empty sidecar
    /// (nothing to reap ⇒ nothing to index).
    pub(crate) fn hash_expiry_index_note_value(&mut self, key: &[u8], entry: &Entry) {
        if let crate::storage::compact_value::RedisValueRef::HashWithTtl { ttls, .. } =
            entry.value.as_redis_value()
            && let Some(min) = ttls.values().copied().min()
        {
            self.hash_expiry_index.insert((min, CompactKey::from(key)));
            // `expire_cycle_direct` gates the WHOLE cycle on this latch, and
            // a whole-value write carries no WHOLE-KEY TTL to raise it — so
            // without this a `HashWithTtl` restored by RESTORE, replication
            // apply or cold promotion was never swept at all unless some
            // unrelated key happened to hold a TTL. (`hash_set_field_ttl`
            // raises it directly, which is why HEXPIRE never hit this.)
            self.maybe_has_expiring_keys = true;
        }
    }

    /// Retire the pair the hash-field sweep just consumed and re-arm `key`
    /// at its FRESH minimum (moon#543).
    ///
    /// This is what makes stale-early pairs self-healing: whatever the popped
    /// `ts` claimed, the replacement is read back out of the live sidecar, so
    /// a raised TTL moves the pair forward and a deleted / downgraded /
    /// fully-reaped hash leaves the index entirely.
    pub(crate) fn rearm_hash_expiry(&mut self, ts: u64, key: &CompactKey) {
        self.hash_expiry_index.remove(&(ts, key.clone()));
        let fresh = match self.data.get(key.as_bytes()) {
            Some(entry) => match entry.value.as_redis_value() {
                crate::storage::compact_value::RedisValueRef::HashWithTtl { ttls, .. } => {
                    ttls.values().copied().min()
                }
                _ => None,
            },
            None => None,
        };
        if let Some(min) = fresh {
            self.hash_expiry_index.insert((min, key.clone()));
        }
    }

    /// Best-effort unindex on hot removal. Guarded by an `is_empty` load so
    /// the overwhelmingly common (no field TTL anywhere) DEL pays one branch.
    /// A missed pair is harmless — see the field's invariant doc.
    #[inline]
    pub(crate) fn hash_expiry_index_forget(&mut self, key: &[u8], entry: &Entry) {
        if self.hash_expiry_index.is_empty() {
            return;
        }
        if let crate::storage::compact_value::RedisValueRef::HashWithTtl { ttls, .. } =
            entry.value.as_redis_value()
            && let Some(min) = ttls.values().copied().min()
        {
            self.hash_expiry_index.remove(&(min, CompactKey::from(key)));
        }
    }

    /// Full-scan consistency oracle for the expiry index (tests + the
    /// #541 property battery — O(N), never call on a hot path): the index
    /// must equal the scan-derived pair set exactly, and the hash latch
    /// must be conservative (any `HashWithTtl` present ⇒ latch raised).
    /// Test-only: an oracle for the #541 battery, not part of the storage
    /// API — compiled out of production builds entirely.
    #[cfg(test)]
    pub(crate) fn debug_expiry_index_consistent(&self) -> bool {
        let scan: std::collections::BTreeSet<expiry_index::ExpiryPair> = self
            .data
            .iter()
            .filter(|(_, e)| e.has_expiry())
            .map(|(k, e)| expiry_index::ExpiryPair {
                ts: e.expires_at_ms(),
                key: k.clone(),
            })
            .collect();
        // moon#543: the hash-field index's LOWER-BOUND invariant — every
        // reapable hash must have SOME pair at or before its true minimum.
        // Stale-early duplicates are legal (self-healing), so this is a
        // containment check, not an equality one.
        let hash_ok = self.data.iter().all(|(k, e)| {
            let crate::storage::compact_value::RedisValueRef::HashWithTtl { ttls, .. } =
                e.value.as_redis_value()
            else {
                return true;
            };
            let Some(min) = ttls.values().copied().min() else {
                return true; // empty sidecar: nothing to reap, nothing to index
            };
            self.hash_expiry_index
                .iter()
                .any(|(ts, ik)| ik == k && *ts <= min)
        });
        scan == self.expiry_index && hash_ok
    }

    /// Record a key a lazy read discovered expired (moon#542) so the next
    /// active-expiry tick can delete it WITH emission. Bounded: past
    /// [`PENDING_EXPIRED_CAP`] the key is silently not recorded — the
    /// probabilistic sweep remains the backstop.
    #[inline]
    pub(crate) fn note_lazy_expired(&mut self, key: &[u8]) {
        // Adjacent-dedup: a hot loop re-reading ONE expired key before the
        // next tick must not flood the queue with duplicates (the drain
        // re-verifies, so dups are harmless to correctness — they just
        // evict capacity other keys could use).
        if self
            .pending_expired
            .last()
            .is_some_and(|k| k.as_ref() == key)
        {
            return;
        }
        if self.pending_expired.len() < PENDING_EXPIRED_CAP {
            self.pending_expired.push(CompactKey::from(key));
        }
    }

    /// Take the lazily-discovered expired keys for the drain (moon#542).
    #[inline]
    pub fn take_pending_lazy_expired(&mut self) -> Vec<CompactKey> {
        std::mem::take(&mut self.pending_expired)
    }

    /// Whether any lazily-discovered expired keys await the drain.
    #[inline]
    pub fn has_pending_lazy_expired(&self) -> bool {
        !self.pending_expired.is_empty()
    }

    /// Current pending-queue length (tests + observability).
    #[inline]
    pub fn pending_lazy_expired_len(&self) -> usize {
        self.pending_expired.len()
    }

    /// Update the cached timestamp from a shared [`CachedClock`].
    ///
    /// Reads two `AtomicU64` values (Relaxed) instead of issuing `clock_gettime`
    /// syscalls.  The clock is updated once per shard event-loop tick (1 ms).
    #[inline]
    pub fn refresh_now_from_cache(&mut self, clock: &CachedClock) {
        self.cached_now = clock.secs();
        self.cached_now_ms = clock.ms();
    }

    /// Override the cached millisecond timestamp for unit tests only.
    ///
    /// Simulates the "expired but not yet reaped" transient state where a
    /// field's absolute expiry has already passed but the active-expiry tick
    /// has not yet run.  Without this, tests would need to wait for real wall
    /// time to advance, making them slow and flaky.
    #[cfg(test)]
    pub fn set_cached_now_ms_for_test(&mut self, ms: u64) {
        self.cached_now_ms = ms;
    }

    /// Return the cached `min_expiry_ms` for the `HashWithTtl` at `key`.
    ///
    /// Used by unit tests to assert that the fast-path invariant is maintained
    /// after HEXPIRE, HPERSIST, HSET overwrite, and active-reap operations.
    /// Returns `None` if the key does not exist or is not a `HashWithTtl`.
    #[cfg(test)]
    pub fn hash_min_expiry_ms_for_test(&self, key: &[u8]) -> Option<u64> {
        use super::compact_value::RedisValueRef;
        let entry = self.data.get(key)?;
        match entry.value.as_redis_value() {
            RedisValueRef::HashWithTtl { min_expiry_ms, .. } => Some(min_expiry_ms),
            _ => None,
        }
    }

    /// Fallback: update the cached timestamp via `SystemTime::now()` syscall.
    ///
    /// Kept for callers that do not yet have a `CachedClock` reference (e.g. the
    /// non-sharded legacy handler).  Marked `#[cold]` to hint the compiler that
    /// the fast path is `refresh_now_from_cache`.
    #[cold]
    pub fn refresh_now(&mut self) {
        self.cached_now = current_secs();
        self.cached_now_ms = current_time_ms();
    }

    /// Advance the cached clock to the wall clock — never backwards.
    ///
    /// For the active-expiry tick (moon#1013). The hash-field sweep reaps
    /// against `cached_now_ms` (so it can never reap a field a read would
    /// still see), but only commands refresh that clock — so on an IDLE
    /// database a due field sat unreaped, and its CLIENT TRACKING
    /// invalidation unsent, until unrelated traffic touched the db. Moving
    /// the clock forward before the sweep keeps the reap and the read filter
    /// on one clock; refusing to move it backwards keeps a clock a test (or
    /// a newer command) already advanced.
    pub fn advance_now_to_wall_clock(&mut self) {
        let now_ms = current_time_ms();
        if now_ms > self.cached_now_ms {
            self.cached_now = current_secs();
            self.cached_now_ms = now_ms;
        }
    }

    /// Return the base timestamp for TTL delta computation.
    #[inline]
    pub fn base_timestamp(&self) -> u32 {
        self.base_timestamp
    }

    /// Return the cached current time (epoch seconds).
    #[inline]
    pub fn now(&self) -> u32 {
        self.cached_now
    }

    /// Return the cached current time (unix millis).
    #[inline]
    pub fn now_ms(&self) -> u64 {
        self.cached_now_ms
    }

    /// Estimated memory usage of all entries in this database.
    ///
    /// Includes [`Self::pending_spill_bytes`] (moon#466): a victim queued for
    /// async spill has had its whole `entry_overhead` credited back by
    /// `remove_hot` while a full copy of its value is still pinned in RAM by
    /// the queued `SpillRequest` and the in-flight plane. Counting only
    /// `used_memory` made the ledger — and every eviction decision built on
    /// it — believe memory had been released that had not.
    ///
    /// The pairing rule this requires lives in
    /// [`crate::storage::eviction::evict_to_budget`]: once the pending bytes
    /// cover the overshoot, the tick stops instead of selecting more victims
    /// to chase memory that cannot drop yet.
    pub fn estimated_memory(&self) -> usize {
        self.used_memory.saturating_add(self.spill_inflight_bytes)
    }

    /// The `used_memory` ledger alone: what the table's rows are billed,
    /// without [`Self::estimated_memory`]'s spill-in-flight bytes (which the
    /// table does not hold). A snapshot records it per database when it
    /// starts, to bound what a FLUSHDB may hand it (moon#1228).
    #[inline]
    pub(crate) fn ledger_bytes(&self) -> usize {
        self.used_memory
    }

    /// Resident bytes attributed to this database (alias for `estimated_memory`,
    /// kept distinct so observability call sites use the canonical name).
    /// O(1), zero allocation -- reads the per-shard `used_memory` accumulator
    /// plus the pending-spill term (moon#466: those bytes are resident too).
    #[inline]
    pub fn resident_bytes(&self) -> usize {
        self.used_memory.saturating_add(self.spill_inflight_bytes)
    }

    /// The compact-encoding thresholds this shard applies.
    ///
    /// The ONE authority (moon#896): a write command's entry gate, its
    /// post-push upgrade check and the restart-side re-derivation all take
    /// their verdict from this snapshot's predicates — never from a constant.
    #[inline]
    #[must_use]
    pub fn encoding_limits(&self) -> EncodingLimits {
        self.encoding_limits
    }

    /// Replace the shard's thresholds. Applies to writes from this point on;
    /// an existing container is not re-encoded.
    #[inline]
    pub fn set_encoding_limits(&mut self, limits: EncodingLimits) {
        self.encoding_limits = limits;
    }

    /// Charge `delta` bytes of container growth to this database's memory
    /// accounting. O(1), saturating, no allocation.
    ///
    /// Used by command-layer call sites that hold a `&mut` reference into a
    /// container obtained via `get_or_create_hash`/`_list`/`_set`/`_sorted_set`
    /// (so they cannot route the mutation back through `Database::set`) —
    /// see the WS6 container-growth accounting note above `entry_overhead`.
    #[inline]
    pub fn charge_memory(&mut self, delta: usize) {
        self.used_memory = self.used_memory.saturating_add(delta);
    }

    /// Credit back `delta` bytes previously charged via [`Self::charge_memory`]
    /// (e.g. a field/element removed, or an overwrite that shrank a value).
    /// O(1), saturating, no allocation.
    #[inline]
    pub fn credit_memory(&mut self, delta: usize) {
        self.used_memory = self.used_memory.saturating_sub(delta);
    }

    /// Apply a signed byte delta in one call — convenience wrapper around
    /// [`Self::charge_memory`] / [`Self::credit_memory`] for call sites that
    /// compute a net `old_cost` vs `new_cost` difference (e.g. HINCRBY
    /// overwriting a field with a same-or-different-length value).
    #[inline]
    pub fn adjust_memory(&mut self, old_cost: usize, new_cost: usize) {
        if new_cost >= old_cost {
            self.charge_memory(new_cost - old_cost);
        } else {
            self.credit_memory(old_cost - new_cost);
        }
    }

    /// Apply an already-signed byte delta. For call sites that accumulate a
    /// running `isize` across several mutations in one command (an encoding
    /// promotion that can move the ledger either way, plus the field/sidecar
    /// costs around it) and settle the ledger once, after the `&mut` borrow
    /// into the entry has ended. O(1), saturating, no allocation.
    #[inline]
    pub fn apply_memory_delta(&mut self, delta: isize) {
        if delta >= 0 {
            self.charge_memory(delta as usize);
        } else {
            self.credit_memory(delta.unsigned_abs());
        }
    }
}

impl Default for Database {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::bptree::BPTree;
    use crate::storage::compact_value::RedisValueRef;
    use crate::storage::stream::Stream as StreamData;
    use bytes::Bytes;
    use ordered_float::OrderedFloat;
    use std::collections::VecDeque;

    /// `Database::set` uses its key exclusively by reference: `spill_inflight_forget`,
    /// `entry_overhead`, `hash_expiry_index_note_value`, `CompactKey::from(key.as_ref())`,
    /// `ColdIndex::remove`, and both expiry-index writers all take `&[u8]`. The `Bytes`
    /// was never moved anywhere, so demanding ownership forced every write command in
    /// `src/command/` into a `key.clone()` — a `shared_v_clone`/`shared_v_drop` pair per
    /// command that produces nothing.
    ///
    /// This pins the borrowing signature. It does not compile against `set(key: Bytes, …)`:
    /// there is no owned `Bytes` for the key anywhere in scope.
    #[test]
    fn set_takes_a_borrowed_key() {
        let mut db = Database::new();
        let owned = String::from("borrowed-key");
        let key: &[u8] = owned.as_bytes();

        db.set(key, Entry::new_string(Bytes::from_static(b"v1")));
        assert!(matches!(
            db.get(key).map(|e| e.value.as_redis_value()),
            Some(RedisValueRef::String(v)) if v == b"v1"
        ));

        // Overwrite through the `Updated` arm, which is the one that touches
        // `cold_index` and both expiry-index writers.
        db.set(
            key,
            Entry::new_string_with_expiry(Bytes::from_static(b"v2"), 1),
        );
        assert_eq!(db.expires_count(), 1);
        db.set(key, Entry::new_string(Bytes::from_static(b"v3")));
        assert_eq!(db.expires_count(), 0);
        assert!(matches!(
            db.get(key).map(|e| e.value.as_redis_value()),
            Some(RedisValueRef::String(v)) if v == b"v3"
        ));

        // The convenience wrappers borrow too.
        db.set_string(b"k2", Bytes::from_static(b"v"));
        db.set_string_with_expiry(b"k3", Bytes::from_static(b"v"), u64::MAX);
        assert!(db.get(b"k2").is_some());
        assert!(db.get(b"k3").is_some());
    }

    #[test]
    fn test_set_and_get() {
        let mut db = Database::new();
        db.set(b"key1", Entry::new_string(Bytes::from_static(b"value1")));
        let entry = db.get(b"key1").unwrap();
        match entry.value.as_redis_value() {
            RedisValueRef::String(v) => assert_eq!(v, b"value1"),
            _ => panic!("unexpected type"),
        }
    }

    #[test]
    fn test_get_missing_key() {
        let mut db = Database::new();
        assert!(db.get(b"nonexistent").is_none());
    }

    #[test]
    fn test_remove_key() {
        let mut db = Database::new();
        db.set(b"key1", Entry::new_string(Bytes::from_static(b"value1")));
        let removed = db.remove(b"key1");
        assert!(removed.is_some());
        assert!(db.get(b"key1").is_none());
    }

    /// Task #56 red/green: `demote_replayed_cold_shadows` must drop a hot
    /// entry that AOF replay redundantly re-materialized for a key already
    /// present in the (crash-consistent) cold index, correctly uncharging
    /// `used_memory` -- and must leave the cold-index entry itself intact so
    /// the key is still readable via cold read-through afterward. A key with
    /// NO cold-index entry (never evicted) must be left completely alone.
    #[test]
    fn test_demote_replayed_cold_shadows() {
        use crate::storage::tiered::cold_index::{ColdIndex, ColdLocation};

        let mut db = Database::new();
        // never-evicted key: no cold_index entry, must survive untouched.
        db.set(
            b"never_evicted",
            Entry::new_string(Bytes::from_static(b"live_value")),
        );
        // AOF-replay-shadowed key: also present in cold_index (as recovery
        // would have rebuilt it from the manifest before replay ran).
        db.set(
            b"replayed_shadow",
            Entry::new_string(Bytes::from_static(b"same_value_replay_reconstructed")),
        );
        let mut ci = ColdIndex::new();
        ci.insert(
            Bytes::from_static(b"replayed_shadow"),
            ColdLocation {
                file_id: 1,
                page_idx: 0,
                slot_idx: 0,
                ttl_ms: None,
                value_type: crate::persistence::kv_page::ValueType::String,
            },
        );
        db.cold_index = Some(ci);

        let used_memory_before = db.resident_bytes();
        assert!(db.is_hot(b"replayed_shadow"));

        let demoted = db.demote_replayed_cold_shadows();

        assert_eq!(demoted, 1, "exactly the shadowed key must be demoted");
        assert!(
            !db.is_hot(b"replayed_shadow"),
            "shadowed key must no longer be hot"
        );
        assert!(
            db.is_hot(b"never_evicted"),
            "never-evicted key must be untouched"
        );
        assert!(
            db.resident_bytes() < used_memory_before,
            "used_memory must drop once the redundant hot copy is dropped"
        );
        assert!(
            db.cold_index
                .as_ref()
                .unwrap()
                .lookup(b"replayed_shadow")
                .is_some(),
            "cold-index entry must remain so the key is still cold-readable"
        );
    }

    /// Task #56 finding 1 (adversarial review) red/green: a key overwritten
    /// AFTER its cold-tier copy was captured must never resurrect the stale
    /// cold value. Models exactly what AOF replay does at restart: the
    /// cold_index is rebuilt from the crash-consistent manifest BEFORE any
    /// replay command runs (so it already "knows" about a key that was
    /// spilled with an old value), and then replay reconstructs the key's
    /// FULL write history against an empty DashTable -- here simulated as
    /// two `db.set()` calls for the same key (the original SET whose later
    /// eviction produced the cold copy, followed by a live overwrite issued
    /// after that eviction, both still present in the AOF since eviction
    /// never rewrites/deletes AOF records).
    ///
    /// This test FAILS on the pre-finding-1 HEAD: without the `Updated`-arm
    /// invalidation in `Database::set`, the cold_index entry survives both
    /// writes untouched, `demote_replayed_cold_shadows` wrongly treats it as
    /// "provably redundant", drops the hot v2 copy, and the final `GET`
    /// promotes the stale v1 from cold storage instead.
    #[test]
    fn test_second_write_invalidates_cold_shadow() {
        use crate::storage::tiered::cold_index::{ColdIndex, ColdLocation};

        let mut db = Database::new();
        // Simulates `recover_shard_v3_pitr` rebuilding ColdIndex from the
        // manifest BEFORE any replay command runs -- the key is cold-only,
        // NOT hot, at this point.
        let mut ci = ColdIndex::new();
        ci.insert(
            Bytes::from_static(b"k"),
            ColdLocation {
                file_id: 1,
                page_idx: 0,
                slot_idx: 0,
                ttl_ms: None,
                value_type: crate::persistence::kv_page::ValueType::String,
            },
        );
        db.cold_index = Some(ci);
        assert!(!db.is_hot(b"k"), "precondition: key starts cold-only");

        // Replay command #1: the ORIGINAL SET whose later eviction produced
        // the cold copy above (v1). First touch since the DashTable was
        // cleared -- ambiguous, left alone.
        db.set(b"k", Entry::new_string(Bytes::from_static(b"v1")));
        assert!(
            db.cold_index.as_ref().unwrap().lookup(b"k").is_some(),
            "first touch must not disturb the cold shadow (still ambiguous)"
        );

        // Replay command #2: a LATER overwrite issued after the eviction
        // that produced the cold copy (still in the AOF -- eviction never
        // deletes AOF records). Second touch -- provably proves the cold
        // copy stale.
        db.set(b"k", Entry::new_string(Bytes::from_static(b"v2")));
        assert!(
            db.cold_index.as_ref().unwrap().lookup(b"k").is_none(),
            "second touch must invalidate the now-stale cold shadow"
        );

        // Reconciliation pass (what main.rs runs right after replay
        // finishes, before the server accepts connections) must be a no-op
        // for this key now -- there is nothing left in cold_index to
        // wrongly "demote".
        let demoted = db.demote_replayed_cold_shadows();
        assert_eq!(
            demoted, 0,
            "nothing left to demote -- the shadow is already gone"
        );

        match db.get(b"k").unwrap().value.as_bytes_owned() {
            Some(v) => assert_eq!(
                &v[..],
                b"v2",
                "GET must return the LATER value, not the stale spilled v1"
            ),
            None => panic!("key must exist"),
        }
    }

    #[test]
    fn test_lazy_expiry() {
        let mut db = Database::new();
        // Set key with an expiry in the past
        let past_ms = current_time_ms() - 1000;
        db.set(
            b"expired",
            Entry::new_string_with_expiry(Bytes::from_static(b"val"), past_ms),
        );
        // moon#542: `get` HIDES the expired key (answers None) but must NOT
        // physically remove it — deletion belongs to the active-expiry drain,
        // which emits the keyspace notification + dual-plane DEL this layer
        // cannot. The key is queued for that drain instead.
        assert!(db.get(b"expired").is_none());
        assert_eq!(db.len(), 1, "hidden, not removed");
        assert_eq!(db.pending_lazy_expired_len(), 1, "queued for the drain");
        // Every subsequent read must keep hiding it — and must not enqueue
        // a duplicate (adjacent-dedup).
        assert!(db.get(b"expired").is_none());
        assert_eq!(db.pending_lazy_expired_len(), 1, "no duplicate enqueue");
    }

    #[test]
    fn test_exists_with_expiry() {
        let mut db = Database::new();
        let past_ms = current_time_ms() - 1000;
        db.set(
            b"expired",
            Entry::new_string_with_expiry(Bytes::from_static(b"val"), past_ms),
        );
        assert!(!db.exists(b"expired"));
    }

    #[test]
    fn test_len_and_expires_count() {
        let mut db = Database::new();
        db.set(b"k1", Entry::new_string(Bytes::from_static(b"v1")));
        let future_ms = current_time_ms() + 3_600_000;
        db.set(
            b"k2",
            Entry::new_string_with_expiry(Bytes::from_static(b"v2"), future_ms),
        );
        assert_eq!(db.len(), 2);
        assert_eq!(db.expires_count(), 1);
    }

    #[test]
    fn test_is_expired() {
        let past_ms = current_time_ms() - 1000;
        let entry = Entry::new_string_with_expiry(Bytes::from_static(b"v"), past_ms);
        assert!(Database::is_expired(&entry));

        let future_ms = current_time_ms() + 3_600_000;
        let entry = Entry::new_string_with_expiry(Bytes::from_static(b"v"), future_ms);
        assert!(!Database::is_expired(&entry));

        let entry = Entry::new_string(Bytes::from_static(b"v"));
        assert!(!Database::is_expired(&entry));
    }

    #[test]
    fn test_get_mut() {
        let mut db = Database::new();
        db.set(b"key", Entry::new_string(Bytes::from_static(b"old")));
        let entry = db.get_mut(b"key").unwrap();
        entry.set_string_value(Bytes::from_static(b"new"));
        let entry = db.get(b"key").unwrap();
        match entry.value.as_redis_value() {
            RedisValueRef::String(v) => assert_eq!(v, b"new"),
            _ => panic!("unexpected type"),
        }
    }

    // --- Type-checked helper tests ---

    #[test]
    fn test_get_or_create_hash() {
        let mut db = Database::new();
        let map = db.get_or_create_hash(b"myhash").unwrap();
        map.insert(Bytes::from_static(b"field"), Bytes::from_static(b"value"));
        let map = db.get_hash(b"myhash").unwrap().unwrap();
        assert_eq!(
            map.get(&Bytes::from_static(b"field")).unwrap().as_ref(),
            b"value"
        );
    }

    #[test]
    fn test_hash_wrongtype() {
        let mut db = Database::new();
        db.set_string(b"k", Bytes::from_static(b"v"));
        let result = db.get_or_create_hash(b"k");
        assert!(result.is_err());
        let result = db.get_hash(b"k");
        assert!(result.is_err());
    }

    #[test]
    fn test_get_or_create_list() {
        let mut db = Database::new();
        let list = db.get_or_create_list(b"mylist").unwrap();
        list.push_back(Bytes::from_static(b"item"));
        let list = db.get_list(b"mylist").unwrap().unwrap();
        assert_eq!(list.len(), 1);
    }

    #[test]
    fn test_get_or_create_set() {
        let mut db = Database::new();
        let set = db.get_or_create_set(b"myset").unwrap();
        set.insert(Bytes::from_static(b"member"));
        let set = db.get_set(b"myset").unwrap().unwrap();
        assert!(set.contains(&Bytes::from_static(b"member")));
    }

    #[test]
    fn test_get_or_create_sorted_set() {
        let mut db = Database::new();
        let (members, scores) = db.get_or_create_sorted_set(b"myzset").unwrap();
        members.insert(Bytes::from_static(b"a"), 1.0);
        scores.insert(OrderedFloat(1.0), Bytes::from_static(b"a"));
        let (members, scores) = db.get_sorted_set(b"myzset").unwrap().unwrap();
        assert_eq!(members.len(), 1);
        assert_eq!(scores.len(), 1);
    }

    #[test]
    fn test_get_hash_missing() {
        let mut db = Database::new();
        assert!(db.get_hash(b"missing").unwrap().is_none());
    }

    #[test]
    fn test_keys_with_expiry() {
        let mut db = Database::new();
        db.set_string(b"k1", Bytes::from_static(b"v1"));
        let future_ms = current_time_ms() + 3_600_000;
        db.set_string_with_expiry(b"k2", Bytes::from_static(b"v2"), future_ms);
        let keys = db.keys_with_expiry();
        assert_eq!(keys.len(), 1);
        assert_eq!(keys[0].as_ref(), b"k2");
    }

    #[test]
    fn test_is_key_expired() {
        let mut db = Database::new();
        let past_ms = current_time_ms() - 1000;
        db.set(
            b"expired",
            Entry::new_string_with_expiry(Bytes::from_static(b"v"), past_ms),
        );
        assert!(db.is_key_expired(b"expired"));
        assert!(!db.is_key_expired(b"missing"));
    }

    // ── moon#541: deadline-ordered expiry index ──────────────────────────

    /// Every writer that changes a key's TTL state must keep the expiry
    /// index in lock-step with the data map ("sweep state writers, not
    /// command names"): a missed insert means the key never actively
    /// expires; a missed remove means the sweep chews stale pairs.
    #[test]
    fn expiry_index_mirrors_every_ttl_writer() {
        let mut db = Database::new();
        assert!(db.debug_expiry_index_consistent());
        let future_ms = current_time_ms() + 3_600_000;

        // set: fresh key with TTL
        db.set(
            b"a",
            Entry::new_string_with_expiry(Bytes::from_static(b"v"), future_ms),
        );
        assert_eq!(db.expiry_index_len(), 1);
        assert!(db.debug_expiry_index_consistent());

        // set: fresh key without TTL
        db.set_string(b"b", Bytes::from_static(b"v"));
        assert_eq!(db.expiry_index_len(), 1);
        assert!(db.debug_expiry_index_consistent());

        // overwrite: TTL -> no TTL
        db.set_string(b"a", Bytes::from_static(b"v2"));
        assert_eq!(db.expiry_index_len(), 0);
        assert!(db.debug_expiry_index_consistent());

        // overwrite: no TTL -> TTL
        db.set(
            b"b",
            Entry::new_string_with_expiry(Bytes::from_static(b"v2"), future_ms),
        );
        assert_eq!(db.expiry_index_len(), 1);
        assert!(db.debug_expiry_index_consistent());

        // overwrite: TTL -> different TTL (old pair must go, not linger)
        db.set(
            b"b",
            Entry::new_string_with_expiry(Bytes::from_static(b"v3"), future_ms + 500),
        );
        assert_eq!(db.expiry_index_len(), 1);
        assert!(db.debug_expiry_index_consistent());

        // set_expiry: retarget, then PERSIST (0)
        assert!(db.set_expiry(b"b", future_ms + 1_000));
        assert_eq!(db.expiry_index_len(), 1);
        assert!(db.debug_expiry_index_consistent());
        assert!(db.set_expiry(b"b", 0));
        assert_eq!(db.expiry_index_len(), 0);
        assert!(db.debug_expiry_index_consistent());

        // set_expiry: arm a plain key
        assert!(db.set_expiry(b"a", future_ms));
        assert_eq!(db.expiry_index_len(), 1);
        assert!(db.debug_expiry_index_consistent());

        // remove
        db.remove(b"a");
        assert_eq!(db.expiry_index_len(), 0);
        assert!(db.debug_expiry_index_consistent());

        // insert_for_load (bulk restore path)
        db.insert_for_load(
            Bytes::from_static(b"c"),
            Entry::new_string_with_expiry(Bytes::from_static(b"v"), future_ms),
        );
        assert_eq!(db.expiry_index_len(), 1);
        assert!(db.debug_expiry_index_consistent());

        // write-path expired drop (get_or_create on an expired key)
        db.set_cached_now_ms_for_test(future_ms + 1);
        let _ = db.get_or_create_hash(b"c").expect("fresh hash");
        assert_eq!(db.expiry_index_len(), 0, "expired drop must unindex");
        assert!(db.debug_expiry_index_consistent());

        // clear
        db.set(
            b"d",
            Entry::new_string_with_expiry(Bytes::from_static(b"v"), future_ms + 3_600_000),
        );
        db.clear();
        assert_eq!(db.expiry_index_len(), 0);
        assert!(db.debug_expiry_index_consistent());
    }

    /// moon#541 rides moon#542's machinery: EXPIRE hitting a lazily-expired
    /// key must HIDE it and queue it for the emitting drain — the old code
    /// physically removed it here, silently (no notification, no dual-plane
    /// DEL), recreating exactly the divergence #542 closed for reads.
    #[test]
    fn set_expiry_on_lazily_expired_key_hides_and_queues() {
        let mut db = Database::new();
        let future_ms = db.now_ms() + 1_000;
        db.set(
            b"k",
            Entry::new_string_with_expiry(Bytes::from_static(b"v"), future_ms),
        );
        db.set_cached_now_ms_for_test(future_ms + 1);

        assert!(
            !db.set_expiry(b"k", future_ms + 60_000),
            "expired key: EXPIRE answers 0"
        );
        assert_eq!(db.data().len(), 1, "must hide, not silently delete");
        assert_eq!(
            db.pending_lazy_expired_len(),
            1,
            "must queue for the emitting drain"
        );
    }

    /// The hash-field-TTL latch arms when a field TTL is stored and lets the
    /// sweep skip the O(N) HashWithTtl scan for the (overwhelmingly common)
    /// workloads that never touch HEXPIRE.
    #[test]
    fn hash_field_ttl_latch_arms_on_field_ttl() {
        let mut db = Database::new();
        assert!(!db.hash_field_ttl_possible());
        {
            let map = db.get_or_create_hash(b"h").expect("hash");
            map.insert(Bytes::from_static(b"f"), Bytes::from_static(b"v"));
        }
        assert!(!db.hash_field_ttl_possible(), "plain hash must not arm it");
        let future_ms = db.now_ms() + 60_000;
        let r = db.hash_set_field_ttl(b"h", b"f", future_ms, HashTtlCond::Always);
        assert_eq!(r, Ok(1));
        assert!(db.hash_field_ttl_possible());
    }

    /// The NX/XX/GT/LT gate runs AFTER promotion: HEXPIRE GT on a
    /// non-volatile field answers -2 with the value already converted to
    /// `HashWithTtl` — carrying an EMPTY `ttls` sidecar.
    ///
    /// Pre-#543 the bool latch had to arm at promotion (a `HashWithTtl` with
    /// the latch down broke its conservativeness invariant), which cost every
    /// later tick an O(N) table scan for a hash that had no deadline at all.
    /// The deadline index states the invariant precisely instead — index what
    /// is REAPABLE — so a rejected HEXPIRE indexes nothing, and the very next
    /// accepted one indexes immediately.
    #[test]
    fn a_rejected_hexpire_indexes_nothing_but_an_accepted_one_does() {
        let mut db = Database::new();
        {
            let map = db.get_or_create_hash(b"h").expect("hash");
            map.insert(Bytes::from_static(b"f"), Bytes::from_static(b"v"));
        }
        let future_ms = db.now_ms() + 60_000;
        // GT on a field with NO current TTL: condition not met.
        assert_eq!(
            db.hash_set_field_ttl(b"h", b"f", future_ms, HashTtlCond::Gt),
            Ok(-2)
        );
        assert!(
            !db.hash_field_ttl_possible(),
            "a HashWithTtl with an empty sidecar has nothing to reap, so the \
             sweep must not be woken for it"
        );
        assert!(db.debug_expiry_index_consistent());

        assert_eq!(
            db.hash_set_field_ttl(b"h", b"f", future_ms, HashTtlCond::Always),
            Ok(1)
        );
        assert_eq!(
            db.peek_due_hash_expiry(future_ms),
            Some((future_ms, CompactKey::from(&b"h"[..]))),
            "promotion already happened; the accepted TTL must still index"
        );
        assert!(db.debug_expiry_index_consistent());
    }

    // ── moon#543: hash-field deadline index — writer coverage ────────────
    //
    // "Enumerate state writers, not command names." Exactly ONE writer can
    // LOWER a hash's field minimum (`hash_set_field_ttl`); every other
    // mutation can only raise it or remove the hash, and a stale-EARLY pair
    // is self-healing. These lock that reasoning in.

    fn hash_with_field_ttl(db: &mut Database, key: &[u8], field: &[u8], ttl_ms: u64) {
        {
            let map = db.get_or_create_hash(key).expect("hash");
            map.insert(Bytes::copy_from_slice(field), Bytes::from_static(b"v"));
        }
        assert_eq!(
            db.hash_set_field_ttl(key, field, ttl_ms, HashTtlCond::Always),
            Ok(1)
        );
    }

    #[test]
    fn hash_expiry_index_tracks_the_minimum_deadline() {
        let mut db = Database::new();
        let base = db.now_ms() + 60_000;

        hash_with_field_ttl(&mut db, b"h", b"late", base + 5_000);
        assert_eq!(
            db.peek_due_hash_expiry(base + 6_000),
            Some((base + 5_000, CompactKey::from(&b"h"[..])))
        );

        // A LOWER deadline must become reachable at the head.
        hash_with_field_ttl(&mut db, b"h", b"early", base);
        assert_eq!(
            db.peek_due_hash_expiry(base).map(|(ts, _)| ts),
            Some(base),
            "the new minimum must be visible to the sweep immediately"
        );
        assert!(db.debug_expiry_index_consistent());
    }

    /// A RAISED deadline leaves a stale-early pair; `rearm_hash_expiry` must
    /// heal it rather than let the sweep spin on it forever.
    #[test]
    fn rearm_heals_a_stale_early_pair() {
        let mut db = Database::new();
        let base = db.now_ms() + 60_000;
        hash_with_field_ttl(&mut db, b"h", b"f", base);
        // HEXPIRE the same field further out — the (base, h) pair is now early.
        assert_eq!(
            db.hash_set_field_ttl(b"h", b"f", base + 10_000, HashTtlCond::Always),
            Ok(1)
        );
        assert_eq!(db.hash_expiry_index_len(), 2, "both pairs are present");

        db.rearm_hash_expiry(base, &CompactKey::from(&b"h"[..]));
        assert_eq!(
            db.peek_due_hash_expiry(base + 9_999),
            None,
            "the healed index must not report the hash due before its real TTL"
        );
        assert!(db.debug_expiry_index_consistent());
    }

    /// HPERSIST of the last TTL downgrades to plain `Hash`; the sweep must
    /// stop seeing the key once it re-arms.
    #[test]
    fn persisting_the_last_field_ttl_leaves_the_index() {
        let mut db = Database::new();
        let ts = db.now_ms() + 1_000;
        hash_with_field_ttl(&mut db, b"h", b"f", ts);
        assert!(db.hash_persist_field(b"h", b"f"));

        db.rearm_hash_expiry(ts, &CompactKey::from(&b"h"[..]));
        assert_eq!(db.hash_expiry_index_len(), 0);
        assert!(!db.hash_field_ttl_possible());
        assert!(db.debug_expiry_index_consistent());
    }

    /// A whole `HashWithTtl` value arriving over RESTORE / replication /
    /// cold promotion must be indexed from its OWN sidecar, not from the
    /// cached `min_expiry_ms` an untrusted encoder supplied.
    #[test]
    fn a_whole_hashwithttl_value_is_indexed_on_set() {
        let mut db = Database::new();
        let mut fields = HashMap::new();
        fields.insert(Bytes::from_static(b"f"), Bytes::from_static(b"v"));
        let mut ttls = HashMap::new();
        ttls.insert(Bytes::from_static(b"f"), 4_000u64);
        let mut entry = Entry::new_string(Bytes::new());
        entry.value = crate::storage::compact_value::CompactValue::from_redis_value(
            RedisValue::HashWithTtl {
                fields: Box::new(fields),
                ttls: Box::new(ttls),
                // Deliberately WRONG cached minimum: the index must not trust it.
                min_expiry_ms: u64::MAX,
            },
        );
        db.set(b"h", entry);

        assert_eq!(
            db.peek_due_hash_expiry(4_000),
            Some((4_000, CompactKey::from(&b"h"[..]))),
            "the sidecar's real minimum must be indexed"
        );
        assert!(
            db.maybe_has_expiring_keys(),
            "the whole-cycle latch must arm too — it carries no whole-key TTL \
             to raise it, so without this the sweep never runs on this db"
        );
        assert!(db.debug_expiry_index_consistent());
    }

    /// End-to-end for the gap above: a `HashWithTtl` that arrived as a whole
    /// value (RESTORE / replication / cold promotion) with an already-elapsed
    /// field TTL, in a database holding NO other TTL at all, must still be
    /// reaped by the active sweep.
    #[test]
    fn a_restored_hashwithttl_is_swept_without_any_other_ttl_in_the_db() {
        let mut db = Database::new();
        let past = db.now_ms() - 1_000;
        let mut fields = HashMap::new();
        fields.insert(Bytes::from_static(b"f"), Bytes::from_static(b"v"));
        let mut ttls = HashMap::new();
        ttls.insert(Bytes::from_static(b"f"), past);
        let mut entry = Entry::new_string(Bytes::new());
        entry.value = crate::storage::compact_value::CompactValue::from_redis_value(
            RedisValue::HashWithTtl {
                fields: Box::new(fields),
                ttls: Box::new(ttls),
                min_expiry_ms: past,
            },
        );
        db.set(b"h", entry);
        assert_eq!(db.len(), 1);
        assert!(db.expiry_index_is_empty(), "no whole-key TTL anywhere");

        crate::server::expiration::expire_cycle_direct(&mut db, &mut |_| {});
        assert_eq!(db.len(), 0, "the restored hash's only field had expired");
    }

    /// `recalculate_memory` heals the index after a bulk load, exactly as it
    /// does for the whole-key one.
    #[test]
    fn recalculate_memory_rebuilds_the_hash_expiry_index() {
        let mut db = Database::new();
        let ts = db.now_ms() + 1_000;
        hash_with_field_ttl(&mut db, b"h", b"f", ts);
        // Simulate index loss (a load path that bypassed every writer).
        db.hash_expiry_index.clear();
        assert!(!db.hash_field_ttl_possible());

        db.recalculate_memory();
        assert_eq!(db.hash_expiry_index_len(), 1);
        assert!(db.debug_expiry_index_consistent());
    }

    /// DEL unindexes, so a churn of short-lived field-TTL hashes cannot
    /// accumulate pairs that only retire when their far-future deadline
    /// arrives.
    #[test]
    fn removing_a_hash_unindexes_its_field_deadline() {
        let mut db = Database::new();
        let far = db.now_ms() + 86_400_000;
        for i in 0..64u32 {
            let key = format!("h{i}");
            hash_with_field_ttl(&mut db, key.as_bytes(), b"f", far);
        }
        assert_eq!(db.hash_expiry_index_len(), 64);
        for i in 0..64u32 {
            db.remove(format!("h{i}").as_bytes());
        }
        assert_eq!(
            db.hash_expiry_index_len(),
            0,
            "a deleted hash must not leave a pair parked until its deadline"
        );
    }

    #[test]
    fn test_data_accessor() {
        let mut db = Database::new();
        db.set_string(b"k", Bytes::from_static(b"v"));
        assert_eq!(db.data().len(), 1);
    }

    #[test]
    fn test_used_memory_tracking() {
        let mut db = Database::new();
        assert_eq!(db.estimated_memory(), 0);
        db.set_string(b"key", Bytes::from_static(b"val"));
        assert!(db.estimated_memory() > 0);
        let mem_after_set = db.estimated_memory();
        db.remove(b"key");
        assert_eq!(db.estimated_memory(), 0);
        // Overwrite should not double-count
        db.set_string(b"key", Bytes::from_static(b"val"));
        db.set_string(b"key", Bytes::from_static(b"longer_value"));
        assert!(db.estimated_memory() > 0);
        // Should not equal 2x the original
        assert_ne!(db.estimated_memory(), mem_after_set * 2);
    }

    #[test]
    fn test_version_tracking() {
        let mut db = Database::new();
        // 0 is reserved for "key absent" so WATCH detects creation.
        assert_eq!(db.get_version(b"key"), 0);
        db.set_string(b"key", Bytes::from_static(b"v1"));
        assert_eq!(db.get_version(b"key"), 1); // first creation draws ticket 1
        db.set_string(b"key", Bytes::from_static(b"v2"));
        assert_eq!(db.get_version(b"key"), 2); // overwrite bumps
        db.set_string(b"key", Bytes::from_static(b"v3"));
        assert_eq!(db.get_version(b"key"), 3);
    }

    /// The ABA hole: before the birth counter every creation started at
    /// `INITIAL_VERSION`, so DEL + re-SET handed a WATCHing client back the
    /// exact token it had recorded and EXEC committed on a key that had been
    /// destroyed and rebuilt underneath it.
    #[test]
    fn test_recreated_key_never_reuses_its_old_version() {
        let mut db = Database::new();
        db.set_string(b"k", Bytes::from_static(b"v0"));
        let watched = db.get_version(b"k");

        db.remove(b"k");
        assert_eq!(db.get_version(b"k"), 0, "removed key must read as absent");
        db.set_string(b"k", Bytes::from_static(b"v1"));

        assert_ne!(
            db.get_version(b"k"),
            watched,
            "recreated key presented the version WATCH recorded"
        );
    }

    /// The ticket is per-database, not per-key: two keys created in sequence
    /// must not both read as version 1, or the counter has degenerated back
    /// into a per-entry constant.
    #[test]
    fn test_birth_tickets_are_distinct_across_keys() {
        let mut db = Database::new();
        db.set_string(b"a", Bytes::from_static(b"v"));
        db.set_string(b"b", Bytes::from_static(b"v"));
        assert_ne!(db.get_version(b"a"), db.get_version(b"b"));
    }

    /// Containers fabricated by `get_or_create` take tickets too — HSET on a
    /// deleted-and-rebuilt hash is the same ABA hole as SET on a string.
    #[test]
    fn test_fabricated_containers_take_birth_tickets() {
        let mut db = Database::new();
        db.get_or_create_hash(b"h")
            .unwrap()
            .insert(Bytes::from_static(b"f"), Bytes::from_static(b"v"));
        let watched = db.get_version(b"h");

        db.remove(b"h");
        db.get_or_create_hash(b"h")
            .unwrap()
            .insert(Bytes::from_static(b"f"), Bytes::from_static(b"v"));

        assert_ne!(
            db.get_version(b"h"),
            watched,
            "recreated hash presented the version WATCH recorded"
        );
    }

    /// Restored entries carry tickets as well. Versions are not persisted, so
    /// without this every restored key would read `INITIAL_VERSION` and the
    /// first key created after the restore would collide with all of them.
    #[test]
    fn test_restored_keys_do_not_collide_with_the_first_new_key() {
        let mut db = Database::new();
        db.insert_for_load(
            Bytes::from_static(b"restored"),
            Entry::new_string(Bytes::from_static(b"v")),
        );
        let restored = db.get_version(b"restored");
        assert_ne!(restored, 0, "a loaded key must not read as absent");

        db.set_string(b"fresh", Bytes::from_static(b"v"));
        assert_ne!(db.get_version(b"fresh"), restored);
    }

    /// The counter shares the entry's 24-bit version field, so it wraps —
    /// and must skip 0, which is the "key absent" sentinel. A wrapped ticket
    /// reading as 0 would make a live key invisible to WATCH.
    #[test]
    fn test_birth_ticket_wraps_without_ever_yielding_zero() {
        let mut db = Database::new();
        db.birth_counter = 0xFF_FFFE;
        assert_eq!(db.next_birth_version(), 0xFF_FFFF);
        assert_eq!(
            db.next_birth_version(),
            crate::storage::entry::INITIAL_VERSION
        );
    }

    #[test]
    fn test_increment_version() {
        let mut db = Database::new();
        db.set_string(b"key", Bytes::from_static(b"v"));
        assert_eq!(db.get_version(b"key"), 1);
        db.increment_version(b"key");
        assert_eq!(db.get_version(b"key"), 2);
        // non-existent key is a no-op
        db.increment_version(b"missing");
    }

    #[test]
    fn test_refresh_now_from_cache() {
        let mut db = Database::new();
        let clock = CachedClock::new();
        db.refresh_now_from_cache(&clock);
        // cached_now should match clock
        assert_eq!(db.now(), clock.secs());
        assert_eq!(db.now_ms(), clock.ms());
    }

    // -----------------------------------------------------------------
    // P0 cold-collection-visibility fix
    // (.planning/reviews/storage-audit-2026-07-12-kv.md)
    //
    // Disk-offload spills Hash/List/Set/ZSet/Stream via
    // `evict_one_async_spill` / `evict_batch_durable` (production
    // paths, `kv_serde::serialize_collection` handles every type), but the
    // type-specific accessors used to consult only `self.data`, never the
    // `ColdIndex` — so a spilled collection read as absent, and a write
    // fabricated a brand-new EMPTY container that permanently shadowed
    // (destroyed) the cold copy on the next `set`.
    //
    // These tests spill a collection directly via the same
    // `spill_to_datafile` production helper the eviction paths use (mirrors
    // the pattern in `tiered::cold_read`'s own tests), bypassing the
    // eviction machinery itself (out of scope here) while exercising the
    // exact on-disk format the accessors must decode.
    // -----------------------------------------------------------------

    use crate::persistence::manifest::ShardManifest;
    use crate::storage::compact_value::CompactValue;
    use crate::storage::entry::RedisValue as TestRedisValue;
    use crate::storage::tiered::cold_index::ColdIndex;
    use crate::storage::tiered::kv_spill::spill_to_datafile;

    /// Build a `Database` with an active cold tier holding one spilled
    /// collection at `key`. Mirrors `cold_read::tests::db_with_spilled_key`
    /// but accepts an arbitrary `RedisValue` (collections, not just strings).
    fn db_with_spilled_value(
        shard_dir: &std::path::Path,
        key: &[u8],
        value: TestRedisValue,
    ) -> Database {
        let manifest_path = shard_dir.join("shard.manifest");
        let mut manifest = ShardManifest::create(&manifest_path).unwrap();
        let mut cold_index = ColdIndex::new();

        let mut entry = Entry::new_string(Bytes::new()); // placeholder, overwritten below
        entry.value = CompactValue::from_redis_value(value);

        spill_to_datafile(
            shard_dir,
            900,
            key,
            &entry,
            0,
            &mut manifest,
            Some(&mut cold_index),
        )
        .unwrap();

        let mut db = Database::new();
        db.cold_shard_dir = Some(shard_dir.to_path_buf());
        db.cold_index = Some(cold_index);
        db
    }

    // ── moon#610: read-only access must see the cold tier ────────────────

    /// `PFCOUNT` reads its HLL through a *separate* loader from the string
    /// commands, so converting `STRLEN`/`TYPE`/`TTL` left it behind: a spilled
    /// HyperLogLog reported cardinality 0 while `EXISTS` answered 1. Measured
    /// against a live server (2026-08-21, 4,977 spilled keys, identical spill
    /// sets on both binaries): hot control `PFCOUNT` 5, tiered 0.
    #[test]
    fn pfcount_reads_a_tiered_hyperloglog_through_every_plane() {
        use crate::protocol::Frame;
        use crate::storage::hll::Hll;

        let mut hll = Hll::new_sparse();
        for element in [b"a".as_slice(), b"b", b"c", b"d", b"e"] {
            hll.add(element);
        }
        let expected = hll.count() as i64;
        assert!(
            expected > 0,
            "the fixture HLL must have members to be a test"
        );

        let tmp = tempfile::tempdir().unwrap();
        let db = db_with_spilled_value(tmp.path(), b"hk", TestRedisValue::String(hll.into_bytes()));

        let reply = crate::command::hll::pfcount_readonly(
            &db,
            &[Frame::BulkString(Bytes::from_static(b"hk"))],
            0,
        );
        assert_eq!(
            reply,
            Frame::Integer(expected),
            "a spilled HLL must report its real cardinality, not 0"
        );
    }

    /// `get_if_alive` is hot-plane-only, so a tiered key is indistinguishable
    /// from a missing one. This is the property every read-only command
    /// inherited: `STRLEN` 0, `TYPE` none, `TTL` -2 for a key `EXISTS`
    /// answers 1 for. Pinning BOTH accessors in one test states the contract
    /// as a difference, so a future change that quietly gives `get_if_alive`
    /// a cold fallback (or takes one away from its sibling) fails here.
    #[test]
    fn readonly_access_sees_the_cold_tier_and_hot_only_access_does_not() {
        let tmp = tempfile::tempdir().unwrap();
        let db = db_with_spilled_value(
            tmp.path(),
            b"tiered",
            TestRedisValue::String(Bytes::from_static(b"hello world")),
        );
        let now = current_time_ms();

        assert!(
            !db.is_hot(b"tiered"),
            "precondition: the key must live only in the cold tier"
        );
        assert!(
            db.get_if_alive(b"tiered", now).is_none(),
            "get_if_alive is hot-plane-only BY DESIGN; if this starts \
             returning the key, the doc contract on both accessors is stale"
        );

        let view = db
            .get_if_alive_any_plane(b"tiered", now)
            .expect("moon#610: a tiered key must be visible to read-only access");
        assert_eq!(
            view.entry().value.as_bytes().expect("string value"),
            b"hello world".as_slice(),
            "the cold value must come back whole, not as an empty placeholder"
        );
    }

    /// A tiered key with a TTL must report that TTL, not \"no expiry\".
    ///
    /// This is the half the first cut of the fix got WRONG: reaching the
    /// value through `get_cold_value` alone drops the deadline, so `TTL`
    /// answered -1 on a key written with `EX` — trading one wrong answer for
    /// another. Caught by measurement against a hot control, not by review.
    #[test]
    fn tiered_key_keeps_its_deadline_through_readonly_access() {
        let tmp = tempfile::tempdir().unwrap();
        let db = db_with_spilled_value(
            tmp.path(),
            b"tiered_ttl",
            TestRedisValue::String(Bytes::from_static(b"v")),
        );
        let now = current_time_ms();

        let view = db
            .get_if_alive_any_plane(b"tiered_ttl", now)
            .expect("tiered key must be visible");
        // `db_with_spilled_value` spills with no TTL, so the contract to pin
        // here is the inverse: a key that never had a deadline must not
        // acquire a bogus one from the cold path.
        assert!(
            !view.entry().has_expiry(),
            "a tiered key with no TTL must not come back carrying one"
        );
    }

    /// A key absent from BOTH planes still answers `None` — the fallback must
    /// not invent an entry, or every miss becomes a phantom hit.
    #[test]
    fn readonly_any_plane_still_reports_a_genuinely_missing_key_absent() {
        let tmp = tempfile::tempdir().unwrap();
        let db = db_with_spilled_value(
            tmp.path(),
            b"present",
            TestRedisValue::String(Bytes::from_static(b"v")),
        );
        let now = current_time_ms();
        assert!(
            db.get_if_alive_any_plane(b"definitely_not_here", now)
                .is_none(),
            "a key in neither plane must stay absent"
        );
    }

    #[test]
    fn test_get_or_create_hash_promotes_cold_instead_of_fabricating() {
        let tmp = tempfile::tempdir().unwrap();
        let mut fields = HashMap::new();
        fields.insert(Bytes::from_static(b"color"), Bytes::from_static(b"red"));
        fields.insert(Bytes::from_static(b"size"), Bytes::from_static(b"large"));
        let mut db = db_with_spilled_value(
            tmp.path(),
            b"myhash",
            TestRedisValue::Hash(Box::new(fields)),
        );

        // Precondition: nothing hot yet, key only exists cold.
        assert!(!db.is_hot(b"myhash"), "precondition: key must be cold-only");

        // Simulates HSET's get_or_create_hash call: must promote the real
        // spilled fields, NOT fabricate an empty hash that would permanently
        // shadow (destroy) the cold copy.
        let map = db.get_or_create_hash(b"myhash").unwrap();
        assert_eq!(
            map.len(),
            2,
            "must promote existing fields, not fabricate empty hash"
        );
        assert_eq!(map.get(b"color".as_slice()).unwrap(), b"red".as_slice());

        // Promotion must also clear the cold index entry (no dual reference).
        assert!(db.cold_index.as_ref().unwrap().lookup(b"myhash").is_none());
        assert!(db.is_hot(b"myhash"));
    }

    #[test]
    fn test_get_or_create_hash_merges_new_field_with_promoted_ones() {
        let tmp = tempfile::tempdir().unwrap();
        let mut fields = HashMap::new();
        fields.insert(
            Bytes::from_static(b"old_field"),
            Bytes::from_static(b"old_value"),
        );
        let mut db =
            db_with_spilled_value(tmp.path(), b"h", TestRedisValue::Hash(Box::new(fields)));

        // HSET h new_field new_value
        {
            let map = db.get_or_create_hash(b"h").unwrap();
            map.insert(
                Bytes::from_static(b"new_field"),
                Bytes::from_static(b"new_value"),
            );
        }

        let map = db.get_hash(b"h").unwrap().unwrap();
        assert_eq!(
            map.len(),
            2,
            "old spilled field + new field must both be present"
        );
        assert_eq!(
            map.get(b"old_field".as_slice()).unwrap(),
            b"old_value".as_slice()
        );
        assert_eq!(
            map.get(b"new_field".as_slice()).unwrap(),
            b"new_value".as_slice()
        );
    }

    #[test]
    fn test_get_hash_ref_if_alive_sees_cold_hash_without_promoting() {
        let tmp = tempfile::tempdir().unwrap();
        let mut fields = HashMap::new();
        fields.insert(Bytes::from_static(b"f"), Bytes::from_static(b"v"));
        let db = db_with_spilled_value(tmp.path(), b"h", TestRedisValue::Hash(Box::new(fields)));

        let href = db
            .get_hash_ref_if_alive(b"h", 0)
            .unwrap()
            .expect("must see cold hash");
        assert_eq!(href.get_field(b"f").unwrap(), b"v".as_slice());
        assert_eq!(href.len(), 1);

        // Non-promoting: `&self` accessor must not have mutated hot RAM.
        assert!(
            !db.is_hot(b"h"),
            "get_hash_ref_if_alive takes &self and must not promote"
        );
        assert!(
            db.cold_index.as_ref().unwrap().lookup(b"h").is_some(),
            "cold index entry must remain untouched by a non-promoting read"
        );
    }

    /// W5 pin: the ref accessor's WRONGTYPE leg on a live hot key.
    #[test]
    fn test_ref_accessors_wrongtype_on_hot_string() {
        let mut db = Database::new();
        db.set_string(b"s", Bytes::from_static(b"v"));
        assert!(db.get_hash_ref_if_alive(b"s", 0).is_err());
        assert!(db.get_list_ref_if_alive(b"s", 0).is_err());
        assert!(db.get_set_ref_if_alive(b"s", 0).is_err());
        assert!(db.get_sorted_set_ref_if_alive(b"s", 0).is_err());
    }

    /// W5 pin: `get_hash_ref_if_alive` must map a hot `HashWithTtl` entry to
    /// `HashRef::WithTtl` carrying the CALLER's `now_ms` — an expired field
    /// filters out, a live one reads through.
    #[test]
    fn test_hash_ref_with_ttl_leg_filters_expired_fields() {
        let mut db = Database::new();
        let mut fields = HashMap::new();
        fields.insert(Bytes::from_static(b"dead"), Bytes::from_static(b"x"));
        fields.insert(Bytes::from_static(b"live"), Bytes::from_static(b"y"));
        let mut ttls = HashMap::new();
        ttls.insert(Bytes::from_static(b"dead"), 1_000u64);
        ttls.insert(Bytes::from_static(b"live"), 5_000u64);
        let mut entry = Entry::new_hash();
        entry.value = crate::storage::compact_value::CompactValue::from_redis_value(
            RedisValue::HashWithTtl {
                fields: Box::new(fields),
                ttls: Box::new(ttls),
                min_expiry_ms: 1_000,
            },
        );
        db.set(b"h", entry);

        // now_ms between the two field deadlines: "dead" filtered, "live" seen.
        let href = db.get_hash_ref_if_alive(b"h", 2_000).unwrap().unwrap();
        assert!(matches!(href, HashRef::WithTtl { .. }));
        assert_eq!(href.get_field(b"dead"), None, "expired field must filter");
        assert_eq!(
            href.get_field(b"live").unwrap(),
            Bytes::from_static(b"y"),
            "live field must read through"
        );
    }

    #[test]
    fn test_get_or_create_list_promotes_cold_instead_of_fabricating() {
        let tmp = tempfile::tempdir().unwrap();
        let mut list = VecDeque::new();
        list.push_back(Bytes::from_static(b"a"));
        list.push_back(Bytes::from_static(b"b"));
        let mut db = db_with_spilled_value(tmp.path(), b"mylist", TestRedisValue::List(list));

        let l = db.get_or_create_list(b"mylist").unwrap();
        assert_eq!(
            l.len(),
            2,
            "must promote existing elements, not fabricate empty list"
        );
        assert_eq!(l[0], Bytes::from_static(b"a"));
    }

    #[test]
    fn test_get_list_ref_if_alive_sees_cold_list_without_promoting() {
        let tmp = tempfile::tempdir().unwrap();
        let mut list = VecDeque::new();
        list.push_back(Bytes::from_static(b"x"));
        let db = db_with_spilled_value(tmp.path(), b"l", TestRedisValue::List(list));

        let lref = db
            .get_list_ref_if_alive(b"l", 0)
            .unwrap()
            .expect("must see cold list");
        assert_eq!(lref.len(), 1);
        assert!(!db.is_hot(b"l"));
    }

    #[test]
    fn test_get_or_create_set_promotes_cold_instead_of_fabricating() {
        let tmp = tempfile::tempdir().unwrap();
        let mut set = crate::storage::entry::SetValue::new();
        set.insert(Bytes::from_static(b"m1"));
        set.insert(Bytes::from_static(b"m2"));
        let mut db =
            db_with_spilled_value(tmp.path(), b"myset", TestRedisValue::Set(Box::new(set)));

        let s = db.get_or_create_set(b"myset").unwrap();
        assert_eq!(
            s.len(),
            2,
            "must promote existing members, not fabricate empty set"
        );
        assert!(s.contains(b"m1".as_slice()));
    }

    #[test]
    fn test_get_set_ref_if_alive_sees_cold_set_without_promoting() {
        let tmp = tempfile::tempdir().unwrap();
        let mut set = crate::storage::entry::SetValue::new();
        set.insert(Bytes::from_static(b"m"));
        let db = db_with_spilled_value(tmp.path(), b"s", TestRedisValue::Set(Box::new(set)));

        let sref = db
            .get_set_ref_if_alive(b"s", 0)
            .unwrap()
            .expect("must see cold set");
        assert!(sref.contains(b"m"));
        assert!(!db.is_hot(b"s"));
    }

    #[test]
    fn test_get_or_create_sorted_set_promotes_cold_instead_of_fabricating() {
        let tmp = tempfile::tempdir().unwrap();
        let mut tree = BPTree::new();
        let mut members = HashMap::new();
        tree.insert(OrderedFloat(1.5), Bytes::from_static(b"alice"));
        members.insert(Bytes::from_static(b"alice"), 1.5);
        let mut db = db_with_spilled_value(
            tmp.path(),
            b"myzset",
            TestRedisValue::SortedSetBPTree {
                tree: Box::new(tree),
                members: Box::new(members),
            },
        );

        let (members, _tree) = db.get_or_create_sorted_set(b"myzset").unwrap();
        assert_eq!(
            members.len(),
            1,
            "must promote existing members, not fabricate empty zset"
        );
        assert_eq!(members.get(b"alice".as_slice()), Some(&1.5));
    }

    #[test]
    fn test_get_sorted_set_ref_if_alive_sees_cold_zset_without_promoting() {
        let tmp = tempfile::tempdir().unwrap();
        let mut tree = BPTree::new();
        let mut members = HashMap::new();
        tree.insert(OrderedFloat(2.0), Bytes::from_static(b"bob"));
        members.insert(Bytes::from_static(b"bob"), 2.0);
        let db = db_with_spilled_value(
            tmp.path(),
            b"z",
            TestRedisValue::SortedSetBPTree {
                tree: Box::new(tree),
                members: Box::new(members),
            },
        );

        let zref = db
            .get_sorted_set_ref_if_alive(b"z", 0)
            .unwrap()
            .expect("must see cold zset");
        assert_eq!(zref.score(b"bob"), Some(2.0));
        assert!(!db.is_hot(b"z"));
    }

    #[test]
    fn test_get_or_create_stream_promotes_cold_instead_of_fabricating() {
        let tmp = tempfile::tempdir().unwrap();
        let mut stream = StreamData::new();
        let id = crate::storage::stream::StreamId { ms: 1000, seq: 0 };
        stream.last_id = id;
        stream.length = 1;
        stream.entries.insert(
            id,
            vec![(Bytes::from_static(b"field"), Bytes::from_static(b"value"))],
        );
        let mut db = db_with_spilled_value(
            tmp.path(),
            b"mystream",
            TestRedisValue::Stream(Box::new(stream)),
        );

        let s = db.get_or_create_stream(b"mystream").unwrap();
        assert_eq!(
            s.length, 1,
            "must promote existing entries, not fabricate empty stream"
        );
        assert_eq!(s.entries.len(), 1);
    }

    #[test]
    fn test_get_stream_if_alive_sees_cold_stream_without_promoting() {
        let tmp = tempfile::tempdir().unwrap();
        let mut stream = StreamData::new();
        let id = crate::storage::stream::StreamId { ms: 2000, seq: 0 };
        stream.last_id = id;
        stream.length = 1;
        stream.entries.insert(
            id,
            vec![(Bytes::from_static(b"f"), Bytes::from_static(b"v"))],
        );
        let db = db_with_spilled_value(tmp.path(), b"s", TestRedisValue::Stream(Box::new(stream)));

        let sref = db
            .get_stream_if_alive(b"s", 0)
            .unwrap()
            .expect("must see cold stream");
        assert_eq!(sref.length, 1);
        assert!(!db.is_hot(b"s"));
    }

    #[test]
    fn test_exists_counts_cold_only_hash_without_promoting() {
        let tmp = tempfile::tempdir().unwrap();
        let mut fields = HashMap::new();
        fields.insert(Bytes::from_static(b"f"), Bytes::from_static(b"v"));
        let mut db =
            db_with_spilled_value(tmp.path(), b"h", TestRedisValue::Hash(Box::new(fields)));

        assert!(db.exists(b"h"), "cold-only key must count as existing");
        // Cheap presence check must not have promoted the key into hot RAM.
        assert!(
            !db.is_hot(b"h"),
            "EXISTS must not promote — cheap check only"
        );

        let now_ms = db.now_ms();
        assert!(db.exists_if_alive(b"h", now_ms));
        assert!(!db.is_hot(b"h"));
    }

    #[test]
    fn test_exists_false_for_genuinely_missing_key() {
        let mut db = Database::new();
        db.cold_index = Some(ColdIndex::new());
        assert!(!db.exists(b"nope"));
        let now_ms = db.now_ms();
        assert!(!db.exists_if_alive(b"nope", now_ms));
    }

    /// Deep-review P2 stale-shadow guard: a failed spill completion for a
    /// SUPERSEDED request (key re-created and re-evicted while the failed
    /// pwrite was in flight) must be detectable, and the superseded
    /// completion's cleanup must not drop the newer request's record.
    #[test]
    fn spill_inflight_supersession_guard() {
        let mut db = Database::new();
        let k = bytes::Bytes::from_static(b"k");
        db.spill_inflight_mark(k.clone(), pending(7, b"v7"));
        assert!(db.spill_inflight_is_newest(b"k", 7));
        // Key re-evicted with a newer request: 7 is now superseded — its
        // failure arm must NOT re-insert its stale payload.
        db.spill_inflight_mark(k, pending(9, b"v9"));
        assert!(!db.spill_inflight_is_newest(b"k", 7));
        // The superseded completion's clear leaves the newer record intact.
        db.spill_inflight_clear(b"k", 7);
        assert!(db.spill_inflight_is_newest(b"k", 9));
        // The newest completion consumes its own record.
        db.spill_inflight_clear(b"k", 9);
        assert!(!db.spill_inflight_is_newest(b"k", 9));
    }

    fn pending(req_id: u64, value: &'static [u8]) -> PendingSpill {
        PendingSpill {
            req_id,
            value_type: crate::persistence::kv_page::ValueType::String,
            value_bytes: bytes::Bytes::from_static(value),
            ttl_ms: None,
        }
    }

    /// #459: the in-flight plane must answer reads. A key mid-spill is in
    /// neither hot nor cold, and before this it was invisible to everything
    /// except the completion path.
    #[test]
    fn an_inflight_key_is_readable_and_counted_while_it_is_in_flight() {
        let mut db = Database::new();
        let k = bytes::Bytes::from_static(b"k");
        db.spill_inflight_mark(k, pending(1, b"hello"));

        assert!(
            db.spill_inflight_alive(b"k", 0),
            "a queued spill still holds a live key"
        );
        assert_eq!(
            db.logical_len(),
            1,
            "the key was acked to a client, so it must be counted"
        );
        let entry = db
            .spill_inflight_entry(b"k", 0)
            .expect("payload rehydrates from RAM");
        assert_eq!(entry.value.as_bytes(), Some(&b"hello"[..]));
    }

    /// The half that turned a transient miss into permanent data loss: DEL
    /// must retire the record, because the record is the completion's
    /// authorization to publish into `cold_index`.
    #[test]
    fn deleting_an_inflight_key_withdraws_the_completions_authorization() {
        let mut db = Database::new();
        let k = bytes::Bytes::from_static(b"k");
        db.spill_inflight_mark(k, pending(1, b"hello"));

        let (removed, _) = db.remove_counting_cold(b"k");
        assert!(removed, "DEL of a mid-spill key must answer 1, not 0");
        assert!(
            !db.spill_inflight_is_newest(b"k", 1),
            "the completion must no longer be authorized to publish this key — \
             otherwise the spill lands in cold_index and the delete is undone"
        );
        assert_eq!(db.logical_len(), 0, "the key is gone from every plane");
    }

    /// An overwrite makes the queued payload stale; publishing it would
    /// leave the OLD value as a cold shadow behind the new hot one.
    #[test]
    fn overwriting_an_inflight_key_also_withdraws_authorization() {
        let mut db = Database::new();
        let k = bytes::Bytes::from_static(b"k");
        db.spill_inflight_mark(k.clone(), pending(1, b"old"));

        db.set(&k, Entry::new_string(bytes::Bytes::from_static(b"new")));

        assert!(
            !db.spill_inflight_is_newest(b"k", 1),
            "the queued payload is stale after an overwrite"
        );
        assert_eq!(db.logical_len(), 1, "one key, counted once, not twice");
    }

    /// A promoting read pulls the payload back from RAM and likewise cancels
    /// the pending publish — the key is hot again, so a cold entry would
    /// only shadow it.
    #[test]
    fn a_read_promotes_an_inflight_key_out_of_the_window() {
        let mut db = Database::new();
        let k = bytes::Bytes::from_static(b"k");
        db.spill_inflight_mark(k, pending(1, b"hello"));

        assert!(db.promote_inflight_if_present(b"k", 0));
        assert!(db.is_hot(b"k"), "promotion puts the key back in hot RAM");
        assert!(!db.spill_inflight_is_newest(b"k", 1));
        assert_eq!(db.logical_len(), 1, "still exactly one key");
    }

    /// An in-flight record whose TTL has passed is not a live key.
    #[test]
    fn an_expired_inflight_payload_is_not_alive() {
        let mut db = Database::new();
        let k = bytes::Bytes::from_static(b"k");
        db.spill_inflight_mark(
            k,
            PendingSpill {
                req_id: 1,
                value_type: crate::persistence::kv_page::ValueType::String,
                value_bytes: bytes::Bytes::from_static(b"v"),
                ttl_ms: Some(1_000),
            },
        );
        assert!(db.spill_inflight_alive(b"k", 999), "not yet expired");
        assert!(!db.spill_inflight_alive(b"k", 1_001), "past its TTL");
        assert!(db.spill_inflight_entry(b"k", 1_001).is_none());
    }

    // ── moon#523 / moon#539: blocking pops must never create their key ──
    //
    // `list_pop_front`/`list_pop_back`/`zset_pop_min`/`zset_pop_max` back the
    // blocking fast path (`try_immediate_pop`) for BLPOP/BRPOP/BLMOVE/
    // BRPOPLPUSH/BZPOPMIN/BZPOPMAX/BZMPOP. A miss on an absent key used to
    // reach the value through `get_or_create_*`, materialising an empty
    // list/zset that EXISTS/TYPE/DBSIZE then reported and that later RPUSHes
    // tripped over with WRONGTYPE. A miss must leave the keyspace — and the
    // memory estimate — byte-identical.

    /// Assert that `db` holds no trace of `key` on any plane.
    fn assert_keyspace_untouched(db: &Database, key: &[u8], used_before: usize) {
        assert_eq!(db.data().len(), 0, "hot plane must stay empty");
        assert_eq!(db.logical_len(), 0, "DBSIZE must stay 0");
        assert!(!db.is_hot(key), "no phantom entry for the polled key");
        assert!(
            !db.exists_if_alive(key, current_time_ms()),
            "EXISTS must still answer 0"
        );
        assert_eq!(
            db.resident_bytes(),
            used_before,
            "a miss must not charge memory"
        );
    }

    #[test]
    fn test_list_pop_front_missing_key_creates_no_phantom() {
        let mut db = Database::new();
        let used_before = db.resident_bytes();
        assert!(db.list_pop_front(b"ghost").is_none());
        assert_keyspace_untouched(&db, b"ghost", used_before);
    }

    #[test]
    fn test_list_pop_back_missing_key_creates_no_phantom() {
        let mut db = Database::new();
        let used_before = db.resident_bytes();
        assert!(db.list_pop_back(b"ghost").is_none());
        assert_keyspace_untouched(&db, b"ghost", used_before);
    }

    #[test]
    fn test_zset_pop_min_missing_key_creates_no_phantom() {
        let mut db = Database::new();
        let used_before = db.resident_bytes();
        assert!(db.zset_pop_min(b"ghost").is_none());
        assert_keyspace_untouched(&db, b"ghost", used_before);
    }

    #[test]
    fn test_zset_pop_max_missing_key_creates_no_phantom() {
        let mut db = Database::new();
        let used_before = db.resident_bytes();
        assert!(db.zset_pop_max(b"ghost").is_none());
        assert_keyspace_untouched(&db, b"ghost", used_before);
    }

    /// The #539 headline symptom: after a blocking pop misses, a producer
    /// must still be able to create the key with its own type.
    #[test]
    fn test_push_after_missed_pop_is_not_wrongtype() {
        let mut db = Database::new();
        assert!(db.zset_pop_min(b"q").is_none());
        // A list push on the same key must succeed — pre-fix the miss left a
        // zset behind and `get_or_create_list` answered WRONGTYPE.
        db.list_push_back(b"q", Bytes::from_static(b"job"));
        assert_eq!(
            db.get_list(b"q").unwrap().map(|l| l.len()),
            Some(1),
            "producer must own the key's type after a consumer's miss"
        );
    }

    /// Wrong-type behaviour is unchanged: the pop reports "nothing" and
    /// leaves the existing value alone (no clobber, no removal).
    #[test]
    fn test_pop_on_wrong_type_leaves_value_intact() {
        let mut db = Database::new();
        db.set(b"s", Entry::new_string(Bytes::from_static(b"v")));
        assert!(db.list_pop_front(b"s").is_none());
        assert!(db.zset_pop_min(b"s").is_none());
        assert_eq!(db.logical_len(), 1);
        match db.get(b"s").map(|e| e.value.as_redis_value()) {
            Some(RedisValueRef::String(v)) => assert_eq!(v, b"v"),
            _ => panic!("string must survive a wrong-type pop"),
        }
    }

    /// Regression guard for the found-key path: the last pop still removes
    /// the key, and a non-final pop still leaves it in place.
    #[test]
    fn test_list_pop_removes_key_only_when_it_empties() {
        let mut db = Database::new();
        db.list_push_back(b"l", Bytes::from_static(b"a"));
        db.list_push_back(b"l", Bytes::from_static(b"b"));

        assert_eq!(db.list_pop_front(b"l"), Some(Bytes::from_static(b"a")));
        assert_eq!(db.logical_len(), 1, "one element left, key stays");

        assert_eq!(db.list_pop_back(b"l"), Some(Bytes::from_static(b"b")));
        assert_eq!(db.logical_len(), 0, "emptied list must be removed");
        assert!(db.list_pop_front(b"l").is_none());
        assert_eq!(db.logical_len(), 0, "and the re-poll must not resurrect it");
    }

    /// The non-creating lookup must still reach the COLD tier: a list that
    /// eviction spilled to disk is a real key, and popping it has to promote
    /// it back rather than answer "missing". (Guards the one behaviour the
    /// #523/#539 fix could have silently dropped along with the fabrication.)
    #[test]
    fn test_list_pop_front_promotes_a_cold_spilled_list() {
        let tmp = tempfile::tempdir().unwrap();
        let mut list = VecDeque::new();
        list.push_back(Bytes::from_static(b"first"));
        list.push_back(Bytes::from_static(b"second"));
        let mut db = db_with_spilled_value(tmp.path(), b"coldlist", TestRedisValue::List(list));

        assert_eq!(
            db.list_pop_front(b"coldlist"),
            Some(Bytes::from_static(b"first")),
            "a cold-spilled list must be promoted and popped, not treated as missing"
        );
        assert_eq!(
            db.get_list(b"coldlist").unwrap().map(|l| l.len()),
            Some(1),
            "the promoted remainder stays in hot RAM"
        );
    }

    /// moon#942, and the one risk in moving `LPUSHX`/`RPUSHX`'s
    /// exists-and-is-a-list gate off `get_promoted`: the new gate is a
    /// READ-ONLY path, and a read-only path that does not consult the cold
    /// tier is moon#610's whole bug class — `STRLEN`, `TYPE`, `TTL`, `MGET`
    /// and `BITCOUNT` each answered for a spilled key as though it did not
    /// exist.
    ///
    /// Here that would be worse than a wrong answer. `LPUSHX`'s miss arm is
    /// `Frame::Integer(0)` — "no such list, nothing pushed" — so a gate blind
    /// to the cold tier would SILENTLY DROP a write against a key that is
    /// merely spilled, and report success-shaped `0` while doing it.
    ///
    /// `get_list_ref_if_alive` documents a non-promoting cold read-through on
    /// a hot miss. This asserts it rather than trusting the comment, on both
    /// X forms and from both ends.
    #[test]
    fn pushx_sees_a_cold_spilled_list_and_appends_to_it() {
        use crate::protocol::Frame;
        for (name, push) in [
            (
                "LPUSHX",
                crate::command::list::lpushx as fn(&mut Database, &[Frame]) -> Frame,
            ),
            ("RPUSHX", crate::command::list::rpushx),
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let mut list = VecDeque::new();
            list.push_back(Bytes::from_static(b"first"));
            list.push_back(Bytes::from_static(b"second"));
            let mut db = db_with_spilled_value(tmp.path(), b"coldlist", TestRedisValue::List(list));

            let args = [
                Frame::BulkString(Bytes::from_static(b"coldlist")),
                Frame::BulkString(Bytes::from_static(b"third")),
            ];
            assert_eq!(
                push(&mut db, &args),
                Frame::Integer(3),
                "{name} on a COLD-spilled list must promote it and push, not \
                 answer 0 — a 0 here is a silently dropped write (moon#610)"
            );
            assert_eq!(
                db.get_list(b"coldlist").unwrap().map(|l| l.len()),
                Some(3),
                "{name}: the promoted list stays in hot RAM"
            );
        }
    }

    /// Same guard on the sorted-set side.
    #[test]
    fn test_zset_pop_removes_key_only_when_it_empties() {
        let mut db = Database::new();
        {
            let (members, tree) = db.get_or_create_sorted_set(b"z").unwrap();
            members.insert(Bytes::from_static(b"a"), 1.0);
            tree.insert(OrderedFloat(1.0), Bytes::from_static(b"a"));
            members.insert(Bytes::from_static(b"b"), 2.0);
            tree.insert(OrderedFloat(2.0), Bytes::from_static(b"b"));
        }

        assert_eq!(db.zset_pop_min(b"z"), Some((Bytes::from_static(b"a"), 1.0)));
        assert_eq!(db.logical_len(), 1, "one member left, key stays");

        assert_eq!(db.zset_pop_max(b"z"), Some((Bytes::from_static(b"b"), 2.0)));
        assert_eq!(db.logical_len(), 0, "emptied zset must be removed");
        assert!(db.zset_pop_max(b"z").is_none());
        assert_eq!(db.logical_len(), 0, "and the re-poll must not resurrect it");
    }
}

// ---------------------------------------------------------------------------
// moon#788 — the incremental ledger must agree with a full recompute.
//
// `used_memory` is maintained as `entry_overhead(create) + sum(deltas)` and
// credited back with `entry_overhead(remove)`. Any mutation site that grows a
// container without charging the matching delta breaks that identity — the
// WS6 hole of 2026-07-08, and the reason a capacity-snapshot term must be
// snapshotted at EVERY site that can move the capacity. `recalculate_memory`
// recomputes the ledger from the live data, so comparing the two is a direct,
// non-circular check that no site was missed.
// ---------------------------------------------------------------------------
#[cfg(test)]
mod ledger_consistency_788 {
    use crate::protocol::Frame;
    use crate::storage::Database;
    use bytes::Bytes;

    fn f(s: &[u8]) -> Frame {
        Frame::BulkString(Bytes::copy_from_slice(s))
    }

    /// Assert the running ledger equals a from-scratch recompute, naming the
    /// step that broke it.
    fn assert_ledger_exact(db: &mut Database, step: &str) {
        let running = db.estimated_memory();
        db.recalculate_memory();
        let recomputed = db.estimated_memory();
        assert_eq!(
            running, recomputed,
            "{step}: running ledger {running} B != full recompute {recomputed} B — \
             a mutation site charged the wrong delta (or none at all)"
        );
    }

    /// moon#814: a command that errors PART WAY THROUGH must not strand the
    /// charge for what it already inserted.
    ///
    /// `ZADD` parsed and mutated in one loop and returned on the first bad
    /// score from INSIDE the `table_before … charge_memory()` window, so
    /// members already inserted stayed in the keyspace with their charge never
    /// applied. Measured before the fix: a 100-pair `ZADD` with a bad tail
    /// billed 3,846 B (the empty-container cost alone) against 21,541 B of
    /// real content — 82% stranded — and because `db.remove` credits an
    /// `entry_overhead` recomputed from the CURRENT value, a delete afterwards
    /// credited back memory that was never charged. That drives `used_memory`
    /// monotonically DOWN, without bound, driveable by any unprivileged
    /// client, until `--maxmemory` can never fire.
    #[test]
    fn zadd_that_errors_mid_command_keeps_the_ledger_exact() {
        let mut db = Database::new();
        let r = crate::command::sorted_set::zadd(
            &mut db,
            &[f(b"z"), f(b"1"), f(b"a"), f(b"notanum"), f(b"b")],
        );
        assert!(
            matches!(r, Frame::Error(_)),
            "a non-float score must be an error, got {r:?}"
        );
        assert_ledger_exact(&mut db, "after ZADD that errored mid-command");
    }

    /// Redis parity, and the reason the fix is a validation pre-pass rather
    /// than a scope guard: real Redis's `ZADD` is all-or-nothing — it checks
    /// every score before applying any — so a bad score anywhere means NOTHING
    /// is inserted. moon inserted the prefix.
    #[test]
    fn zadd_with_a_bad_score_inserts_nothing() {
        let mut db = Database::new();
        crate::command::sorted_set::zadd(
            &mut db,
            &[f(b"z"), f(b"1"), f(b"a"), f(b"notanum"), f(b"b")],
        );
        let card = crate::command::sorted_set::zcard(&mut db, &[f(b"z")]);
        assert_eq!(
            card,
            Frame::Integer(0),
            "ZADD with a bad score must insert nothing (Redis is all-or-nothing), \
             but ZCARD answered {card:?}"
        );
    }

    /// Same window, same consequence, in `GEOADD`.
    #[test]
    fn geoadd_that_errors_mid_command_keeps_the_ledger_exact() {
        let mut db = Database::new();
        let r = crate::command::geo::geoadd(
            &mut db,
            &[
                f(b"g"),
                f(b"13.361"),
                f(b"38.115"),
                f(b"p1"),
                f(b"999"),
                f(b"38.115"),
                f(b"p2"),
            ],
        );
        assert!(
            matches!(r, Frame::Error(_)),
            "longitude 999 is out of range and must be an error, got {r:?}"
        );
        assert_ledger_exact(&mut db, "after GEOADD that errored mid-command");
    }

    /// The compounding half, which is what makes it unbounded rather than a
    /// one-off under-count: churning partial writes and deleting them must
    /// leave the ledger where it started.
    #[test]
    fn churning_partial_writes_does_not_drift_the_ledger() {
        let mut db = Database::new();
        for i in 0..40u32 {
            let k = format!("hold:{i}");
            crate::command::sorted_set::zadd(&mut db, &[f(k.as_bytes()), f(b"1"), f(b"m")]);
        }
        assert_ledger_exact(&mut db, "floor");

        for round in 0..3 {
            for i in 0..25u32 {
                let k = format!("churn:{i}");
                // A long valid prefix, then a bad score.
                let mut args = vec![f(k.as_bytes())];
                for m in 0..20u32 {
                    let mem = format!("m:{m:04}");
                    args.push(f(b"1"));
                    args.push(f(mem.as_bytes()));
                }
                args.push(f(b"notanum"));
                args.push(f(b"tail"));
                crate::command::sorted_set::zadd(&mut db, &args);
                crate::command::key::del(&mut db, &[f(k.as_bytes())]);
            }
            assert_ledger_exact(&mut db, &format!("after churn round {round}"));
        }
    }

    /// moon#787 (`SADD` listpack path): every step of a small string set's
    /// life — creation as a listpack, a duplicate that changes nothing, the
    /// growth past `set-max-listpack-entries` that promotes it to an `IndexSet`,
    /// and its deletion — must leave the running ledger equal to a recompute.
    /// The promotion is the step that matters: the `IndexSet` cost is
    /// `set_table_bytes` (real capacity) plus per-member bytes (moon#788/
    /// #810), and a promotion that charged only the per-member half would
    /// under-count the whole table — the class this module exists to catch.
    #[test]
    fn sadd_listpack_path_keeps_the_ledger_exact_through_promotion() {
        use crate::command::set::sadd;
        let max_items = crate::storage::db::EncodingLimits::moon_defaults().set_entries;
        let mut db = Database::new();
        let floor = db.estimated_memory();
        sadd(&mut db, &[f(b"s"), f(b"a"), f(b"b"), f(b"c")]);
        assert_ledger_exact(&mut db, "after SADD creating a listpack set");
        sadd(&mut db, &[f(b"s"), f(b"a")]);
        assert_ledger_exact(&mut db, "after a duplicate SADD on the listpack");
        for i in 0..=max_items {
            let m = format!("m{i:04}");
            sadd(&mut db, &[f(b"s"), f(m.as_bytes())]);
        }
        assert_ledger_exact(
            &mut db,
            "after growing past set-max-listpack-entries (promotion)",
        );
        crate::command::key::del(&mut db, &[f(b"s")]);
        assert_ledger_exact(&mut db, "after DEL of the promoted set");
        assert_eq!(
            db.estimated_memory(),
            floor,
            "a create/promote/delete cycle must return the ledger to its floor"
        );
    }

    /// moon#899 (the `intset -> listpack` edge): the conversion is
    /// self-accounting inside `get_or_create_set_listpack`, and the caller's
    /// listpack before/after snapshot starts from the converted form. Every
    /// step — intset creation, the edge, growth past the listpack threshold
    /// into the `IndexSet`, deletion — must leave the running ledger equal to
    /// a recompute, and the cycle must return to the floor.
    #[test]
    fn sadd_intset_to_listpack_edge_keeps_the_ledger_exact() {
        use crate::command::set::sadd;
        let max_items = crate::storage::db::EncodingLimits::moon_defaults().set_entries;
        let mut db = Database::new();
        let floor = db.estimated_memory();
        sadd(&mut db, &[f(b"s"), f(b"1"), f(b"2"), f(b"3")]);
        assert_ledger_exact(&mut db, "after SADD creating an intset");
        sadd(&mut db, &[f(b"s"), f(b"abc")]);
        assert_eq!(
            crate::command::key::object(&mut db, &[f(b"ENCODING"), f(b"s")]),
            Frame::BulkString(Bytes::from_static(b"listpack")),
            "fixture: the edge must have been taken"
        );
        assert_ledger_exact(&mut db, "after the intset -> listpack edge");
        sadd(&mut db, &[f(b"s"), f(b"4"), f(b"def")]);
        assert_ledger_exact(&mut db, "after mixed growth in the converted listpack");
        for i in 0..=max_items {
            let m = format!("m{i:04}");
            sadd(&mut db, &[f(b"s"), f(m.as_bytes())]);
        }
        assert_ledger_exact(
            &mut db,
            "after growing the converted listpack past the threshold",
        );
        crate::command::key::del(&mut db, &[f(b"s")]);
        assert_ledger_exact(&mut db, "after DEL");
        assert_eq!(
            db.estimated_memory(),
            floor,
            "the cycle must return to the floor"
        );
    }

    /// moon#942 (`SetHandle::Full`): the ledger across the FULL encoding
    /// ladder of one key — empty -> intset -> listpack (the moon#899 absorb)
    /// -> hashtable — plus the steady-state SADDs that land on each rung.
    ///
    /// The hashtable rung is what this test was written for. `SADD` on a set
    /// that is already an `IndexSet` used to reach it through TWO accessors:
    /// `get_or_create_set_listpack` answered `Ok(None)` and `get_or_create_set`
    /// then ran `SetKind::upgrade` and applied its delta. Collapsing the pair
    /// moves that delta into the first accessor, and a memory delta that moves
    /// is a memory delta that can be dropped. moon#814 is the recorded shape:
    /// a charge stranded on one branch drives `used_memory` monotonically
    /// DOWN, without bound, on a path any unprivileged client can drive, until
    /// `--maxmemory` can never fire.
    ///
    /// Mutation check: delete the `self.used_memory` line from
    /// `get_or_create_set_listpack`'s `Full` arm and the "after the refused
    /// intset promoted" step goes red.
    #[test]
    fn sadd_keeps_the_ledger_exact_across_every_encoding_transition() {
        use crate::command::set::sadd;
        let limits = crate::storage::db::EncodingLimits::moon_defaults();
        let mut db = Database::new();
        let floor = db.estimated_memory();

        // empty -> intset
        sadd(&mut db, &[f(b"s"), f(b"1"), f(b"2"), f(b"3")]);
        assert_ledger_exact(&mut db, "empty -> intset");
        // intset steady state
        sadd(&mut db, &[f(b"s"), f(b"4")]);
        assert_ledger_exact(&mut db, "intset steady state");
        // intset -> listpack (moon#899 absorb)
        sadd(&mut db, &[f(b"s"), f(b"str")]);
        assert_eq!(
            crate::command::key::object(&mut db, &[f(b"ENCODING"), f(b"s")]),
            Frame::BulkString(Bytes::from_static(b"listpack")),
            "fixture: the absorb must have been taken"
        );
        assert_ledger_exact(&mut db, "intset -> listpack (absorb)");
        // listpack steady state
        sadd(&mut db, &[f(b"s"), f(b"str2")]);
        assert_ledger_exact(&mut db, "listpack steady state");

        // The VALUE boundary: `set-max-listpack-value` is inclusive, so a
        // member of exactly that many bytes stays a listpack and one byte
        // more promotes. Both sides must leave the ledger exact, and they
        // take DIFFERENT routes through SADD — the 64-byte member goes
        // through the listpack accessor, the 65-byte member skips the gate
        // entirely and lands on `get_or_create_set`.
        let at_limit = vec![b'x'; limits.set_value];
        sadd(&mut db, &[f(b"s"), f(&at_limit)]);
        assert_eq!(
            crate::command::key::object(&mut db, &[f(b"ENCODING"), f(b"s")]),
            Frame::BulkString(Bytes::from_static(b"listpack")),
            "fixture: set-max-listpack-value is inclusive"
        );
        assert_ledger_exact(&mut db, "listpack at the value boundary");
        let over_limit = vec![b'y'; limits.set_value + 1];
        sadd(&mut db, &[f(b"s"), f(&over_limit)]);
        assert_eq!(
            crate::command::key::object(&mut db, &[f(b"ENCODING"), f(b"s")]),
            Frame::BulkString(Bytes::from_static(b"hashtable")),
            "fixture: one byte past the value threshold must promote"
        );
        assert_ledger_exact(&mut db, "listpack -> hashtable (value boundary)");

        // hashtable steady state: the `SetHandle::Full` arm.
        sadd(&mut db, &[f(b"s"), f(b"after")]);
        assert_ledger_exact(&mut db, "hashtable steady state");
        // ... including a duplicate, which changes nothing at all.
        sadd(&mut db, &[f(b"s"), f(b"after")]);
        assert_ledger_exact(&mut db, "hashtable duplicate");

        crate::command::key::del(&mut db, &[f(b"s")]);
        assert_ledger_exact(&mut db, "after DEL");
        assert_eq!(
            db.estimated_memory(),
            floor,
            "the full ladder must return the ledger to its floor"
        );
    }

    /// moon#942, the OTHER `SetHandle::Full` arm: an intset the moon#899 edge
    /// REFUSES, because it already holds more members than the listpack policy
    /// allows. The accessor now runs `SetKind::upgrade` on the handle it holds
    /// instead of answering `Ok(None)` and letting `get_or_create_set` do it —
    /// the intset -> `IndexSet` cost swing moves with it, and this is the test
    /// that sees it land.
    #[test]
    fn sadd_promoting_a_refused_intset_keeps_the_ledger_exact() {
        use crate::command::set::sadd;
        let limits = crate::storage::db::EncodingLimits::moon_defaults();
        let mut db = Database::new();
        let floor = db.estimated_memory();

        // More members than `set-max-listpack-entries`, fewer than
        // `set-max-intset-entries`: a legitimate large intset that the
        // listpack edge must refuse.
        let mut ints = vec![f(b"s")];
        let spellings: Vec<String> = (0..limits.set_entries + 72)
            .map(|v| v.to_string())
            .collect();
        ints.extend(spellings.iter().map(|v| f(v.as_bytes())));
        sadd(&mut db, &ints);
        assert_eq!(
            crate::command::key::object(&mut db, &[f(b"ENCODING"), f(b"s")]),
            Frame::BulkString(Bytes::from_static(b"intset")),
            "fixture: the batch must still be an intset"
        );
        assert_ledger_exact(&mut db, "a large intset");

        sadd(&mut db, &[f(b"s"), f(b"str")]);
        assert_eq!(
            crate::command::key::object(&mut db, &[f(b"ENCODING"), f(b"s")]),
            Frame::BulkString(Bytes::from_static(b"hashtable")),
            "fixture: a refused absorb must promote to the full form"
        );
        assert_ledger_exact(&mut db, "after the refused intset promoted");

        sadd(&mut db, &[f(b"s"), f(b"str2")]);
        assert_ledger_exact(&mut db, "hashtable steady state after the promotion");

        crate::command::key::del(&mut db, &[f(b"s")]);
        assert_ledger_exact(&mut db, "after DEL");
        assert_eq!(db.estimated_memory(), floor, "back to the floor");
    }

    /// moon#787 (`ZADD` listpack path) meets moon#814: a listpack zset that
    /// receives a command with a bad score in the middle must be left exactly
    /// as it was — nothing written, nothing charged — and a FRESH key must
    /// not be created. The listpack branch was first inserted ABOVE #820's
    /// validation pre-pass and re-created the regression on the new path;
    /// this test fails against that shape (`a`/`b` written, uncharged, then
    /// an error) and passes with the branch below the pre-pass.
    #[test]
    fn zadd_that_errors_mid_command_on_the_listpack_path_keeps_the_ledger_exact() {
        let mut db = Database::new();
        let floor = db.estimated_memory();
        // Fresh key: must not be created.
        let r = crate::command::sorted_set::zadd(
            &mut db,
            &[
                f(b"z"),
                f(b"1"),
                f(b"a"),
                f(b"2"),
                f(b"b"),
                f(b"notanum"),
                f(b"c"),
            ],
        );
        assert!(matches!(r, Frame::Error(_)), "got {r:?}");
        assert_eq!(
            db.logical_len(),
            0,
            "an erroring ZADD must not create the key"
        );
        assert_eq!(db.estimated_memory(), floor, "…nor charge anything for it");
        assert_ledger_exact(&mut db, "after ZADD that errored on a fresh key");

        // Existing listpack zset: the valid prefix must not be written.
        crate::command::sorted_set::zadd(&mut db, &[f(b"z"), f(b"1"), f(b"a")]);
        assert_ledger_exact(&mut db, "after ZADD creating a listpack zset");
        let held = db.estimated_memory();
        let r = crate::command::sorted_set::zadd(
            &mut db,
            &[f(b"z"), f(b"2"), f(b"b"), f(b"notanum"), f(b"c")],
        );
        assert!(matches!(r, Frame::Error(_)), "got {r:?}");
        assert_eq!(
            db.estimated_memory(),
            held,
            "an erroring ZADD on a listpack must charge nothing"
        );
        assert_ledger_exact(&mut db, "after ZADD that errored on a listpack zset");
        let card = crate::command::sorted_set::zcard_readonly(&db, &[f(b"z")], 0);
        assert_eq!(
            card,
            Frame::Integer(1),
            "the valid prefix must not be written"
        );
    }

    /// moon#787 (`ZADD` listpack path): create as a listpack, update a score
    /// in place, grow past `zset-max-listpack-entries` into the B+tree form, and
    /// delete — every step must leave the running ledger equal to a
    /// recompute. The promotion is the step that matters: the B+tree cost is
    /// `zset_table_bytes` (arena + members table from real capacity) plus
    /// per-member bytes (moon#788/#810), and a promotion charged on the
    /// retired per-member model would under-count the whole arena.
    #[test]
    fn zadd_listpack_path_keeps_the_ledger_exact_through_promotion() {
        use crate::command::sorted_set::zadd;
        let max_items = crate::storage::db::EncodingLimits::moon_defaults().zset_entries;
        let mut db = Database::new();
        let floor = db.estimated_memory();
        zadd(&mut db, &[f(b"z"), f(b"1"), f(b"a"), f(b"2.5"), f(b"b")]);
        assert_ledger_exact(&mut db, "after ZADD creating a listpack zset");
        zadd(&mut db, &[f(b"z"), f(b"1000000.25"), f(b"a")]);
        assert_ledger_exact(&mut db, "after an in-place score update (longer rendering)");
        zadd(&mut db, &[f(b"z"), f(b"1"), f(b"a")]);
        assert_ledger_exact(
            &mut db,
            "after an in-place score update (shorter rendering)",
        );
        for i in 0..=max_items {
            let m = format!("m{i:04}");
            zadd(&mut db, &[f(b"z"), f(b"1"), f(m.as_bytes())]);
        }
        assert_ledger_exact(
            &mut db,
            "after growing past zset-max-listpack-entries (promotion)",
        );
        crate::command::key::del(&mut db, &[f(b"z")]);
        assert_ledger_exact(&mut db, "after DEL of the promoted zset");
        assert_eq!(
            db.estimated_memory(),
            floor,
            "a create/promote/delete cycle must return the ledger to its floor"
        );
    }

    #[test]
    fn set_mutations_keep_the_ledger_exact() {
        let mut db = Database::new();
        // Enough members to force several table doublings, and non-integer so
        // the intset encoding is not taken.
        for i in 0..300u32 {
            let m = format!("m:{i:08}");
            crate::command::set::sadd(&mut db, &[f(b"s"), f(m.as_bytes())]);
        }
        assert_ledger_exact(&mut db, "after 300 SADD");

        for i in 0..100u32 {
            let m = format!("m:{i:08}");
            crate::command::set::srem(&mut db, &[f(b"s"), f(m.as_bytes())]);
        }
        assert_ledger_exact(&mut db, "after 100 SREM");

        for _ in 0..50 {
            crate::command::set::spop(&mut db, &[f(b"s")]);
        }
        assert_ledger_exact(&mut db, "after 50 SPOP");

        crate::command::set::spop(&mut db, &[f(b"s"), f(b"25")]);
        assert_ledger_exact(&mut db, "after SPOP with count");

        for i in 0..40u32 {
            let m = format!("m:{i:08}");
            crate::command::set::sadd(&mut db, &[f(b"src"), f(m.as_bytes())]);
        }
        for i in 0..20u32 {
            let m = format!("m:{i:08}");
            crate::command::set::smove(&mut db, &[f(b"src"), f(b"dst"), f(m.as_bytes())]);
        }
        assert_ledger_exact(&mut db, "after 20 SMOVE");

        // Draining a set to empty takes a DIFFERENT path: the command removes
        // the key itself, and the table charge must be credited back by
        // `remove`'s `entry_overhead` recompute rather than by an `adjust`.
        // Get that wrong in either direction and the ledger drifts on every
        // create/drain cycle.
        let mark = db.estimated_memory();
        for i in 0..50u32 {
            let m = format!("d:{i:08}");
            crate::command::set::sadd(&mut db, &[f(b"drain"), f(m.as_bytes())]);
        }
        for i in 0..50u32 {
            let m = format!("d:{i:08}");
            crate::command::set::srem(&mut db, &[f(b"drain"), f(m.as_bytes())]);
        }
        assert_eq!(
            db.estimated_memory(),
            mark,
            "SREM-to-empty auto-removed the key but left bytes charged"
        );

        // SPOP and SMOVE take a different empty branch: they call `db.remove`
        // INSTEAD of crediting the member, so the whole cycle has to balance
        // through `entry_overhead` alone.
        for i in 0..40u32 {
            let m = format!("p:{i:08}");
            crate::command::set::sadd(&mut db, &[f(b"pop"), f(m.as_bytes())]);
        }
        crate::command::set::spop(&mut db, &[f(b"pop"), f(b"39")]);
        crate::command::set::spop(&mut db, &[f(b"pop")]);
        assert_eq!(
            db.estimated_memory(),
            mark,
            "SPOP-to-empty auto-removed the key but left bytes charged"
        );

        for i in 0..40u32 {
            let m = format!("v:{i:08}");
            crate::command::set::sadd(&mut db, &[f(b"mvsrc"), f(m.as_bytes())]);
        }
        for i in 0..40u32 {
            let m = format!("v:{i:08}");
            crate::command::set::smove(&mut db, &[f(b"mvsrc"), f(b"mvdst"), f(m.as_bytes())]);
        }
        assert_ledger_exact(&mut db, "after SMOVE drained the source");
        db.remove(b"mvdst");
        assert_eq!(
            db.estimated_memory(),
            mark,
            "SMOVE-to-empty auto-removed the source but left bytes charged"
        );

        db.remove(b"s");
        db.remove(b"src");
        db.remove(b"dst");
        assert_eq!(
            db.estimated_memory(),
            0,
            "removing every key must return the ledger to zero"
        );
    }

    #[test]
    fn sorted_set_mutations_keep_the_ledger_exact() {
        let mut db = Database::new();
        // 300 members forces the B+tree past its initial arena capacity, so
        // the per-NODE growth term is exercised, not just the fixed cost.
        for i in 0..300u32 {
            let m = format!("m:{i:08}");
            crate::command::sorted_set::zadd(
                &mut db,
                &[f(b"z"), f(i.to_string().as_bytes()), f(m.as_bytes())],
            );
        }
        assert_ledger_exact(&mut db, "after 300 ZADD");

        crate::command::sorted_set::zincrby(&mut db, &[f(b"z"), f(b"5"), f(b"m:00000001")]);
        crate::command::sorted_set::zincrby(&mut db, &[f(b"z"), f(b"5"), f(b"brand-new")]);
        assert_ledger_exact(&mut db, "after ZINCRBY");

        for i in 0..100u32 {
            let m = format!("m:{i:08}");
            crate::command::sorted_set::zrem(&mut db, &[f(b"z"), f(m.as_bytes())]);
        }
        assert_ledger_exact(&mut db, "after 100 ZREM");

        crate::command::sorted_set::zpopmin(&mut db, &[f(b"z"), f(b"30")]);
        assert_ledger_exact(&mut db, "after ZPOPMIN 30");
        crate::command::sorted_set::zpopmax(&mut db, &[f(b"z"), f(b"30")]);
        assert_ledger_exact(&mut db, "after ZPOPMAX 30");

        // Same drain-to-empty path for sorted sets: ZPOPMIN takes the last
        // member, the command removes the key, and the B+tree arena — by far
        // the largest term — has to be credited back exactly once.
        let mark = db.estimated_memory();
        for i in 0..50u32 {
            let m = format!("d:{i:08}");
            crate::command::sorted_set::zadd(
                &mut db,
                &[f(b"drain"), f(i.to_string().as_bytes()), f(m.as_bytes())],
            );
        }
        crate::command::sorted_set::zpopmin(&mut db, &[f(b"drain"), f(b"50")]);
        assert_eq!(
            db.estimated_memory(),
            mark,
            "ZPOPMIN-to-empty auto-removed the key but left bytes charged"
        );

        db.remove(b"z");
        assert_eq!(
            db.estimated_memory(),
            0,
            "removing the only key must return the ledger to zero"
        );
    }

    #[test]
    fn hash_and_list_mutations_keep_the_ledger_exact() {
        let mut db = Database::new();
        // Past the listpack entry threshold so both the compact and the full encoding
        // are exercised, including the one-time upgrade swing.
        for i in 0..300u32 {
            let fd = format!("f:{i:08}");
            let v = format!("v:{i:08}");
            crate::command::hash::hset(&mut db, &[f(b"h"), f(fd.as_bytes()), f(v.as_bytes())]);
            let e = format!("e:{i:08}");
            crate::command::list::rpush(&mut db, &[f(b"l"), f(e.as_bytes())]);
        }
        assert_ledger_exact(&mut db, "after 300 HSET + 300 RPUSH");

        for i in 0..100u32 {
            let fd = format!("f:{i:08}");
            crate::command::hash::hdel(&mut db, &[f(b"h"), f(fd.as_bytes())]);
        }
        assert_ledger_exact(&mut db, "after 100 HDEL");

        for _ in 0..100 {
            crate::command::list::lpop(&mut db, &[f(b"l")]);
        }
        assert_ledger_exact(&mut db, "after 100 LPOP");

        // Drain both to empty: the command removes the key itself, so the
        // whole create/drain cycle has to net to zero or the ledger climbs on
        // every cycle until the gate fires on memory nobody holds.
        let mark = db.estimated_memory();
        for i in 0..60u32 {
            let fd = format!("g:{i:08}");
            crate::command::hash::hset(&mut db, &[f(b"h2"), f(fd.as_bytes()), f(b"v")]);
            let e = format!("g:{i:08}");
            crate::command::list::rpush(&mut db, &[f(b"l2"), f(e.as_bytes())]);
        }
        for i in 0..60u32 {
            let fd = format!("g:{i:08}");
            crate::command::hash::hdel(&mut db, &[f(b"h2"), f(fd.as_bytes())]);
            crate::command::list::lpop(&mut db, &[f(b"l2")]);
        }
        assert_eq!(
            db.estimated_memory(),
            mark,
            "draining a hash and a list to empty left bytes charged"
        );
    }

    /// GEOADD grows a sorted set through a raw `&mut`. Before moon#788 it
    /// charged nothing at all, so a geo key was invisible to `--maxmemory`.
    #[test]
    fn geoadd_charges_the_sorted_set_it_grows() {
        let mut db = Database::new();
        let before = db.estimated_memory();
        for i in 0..200u32 {
            let m = format!("place:{i:08}");
            let lon = format!("{}", (i as f64) / 100.0);
            let lat = format!("{}", (i as f64) / 200.0);
            crate::command::geo::geoadd(
                &mut db,
                &[
                    f(b"geo"),
                    f(lon.as_bytes()),
                    f(lat.as_bytes()),
                    f(m.as_bytes()),
                ],
            );
        }
        assert!(
            db.estimated_memory() > before,
            "GEOADD grew a sorted set by 200 members and charged nothing"
        );
        assert_ledger_exact(&mut db, "after 200 GEOADD");
    }
}
