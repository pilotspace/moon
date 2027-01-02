use bytes::Bytes;
use ordered_float::OrderedFloat;
use rand::RngExt;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{SystemTime, UNIX_EPOCH};

use super::bptree::BPTree;
use super::compact_value::{CompactValue, RedisValueRef};
use super::intset::Intset;
use super::listpack::Listpack;
use super::stream::Stream as StreamData;

// ── Thread-local cached clock ───────────────────────────────────────────
//
// Shard event loops tick at ~1 ms and call `tl_clock_set(...)` once per tick.
// Hot-path callers of `current_secs()` / `current_time_ms()` (e.g. every
// `Entry::new_*` constructor) read from this thread-local Cell and avoid the
// `clock_gettime` vDSO call entirely. A value of 0 means "never set on this
// thread" -- fall back to the real syscall for tests and cold init paths.
//
// Correctness: monoio is thread-per-core, so each shard owns its thread and
// its own thread-local. Tokio multi-thread is also safe because every call
// site here produces timestamps whose staleness budget is >= 1 ms.

thread_local! {
    static TL_NOW_SECS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    static TL_NOW_MS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Update the per-thread cached clock. Call from shard event-loop ticks.
#[inline]
pub fn tl_clock_set(secs: u32, ms: u64) {
    TL_NOW_SECS.with(|c| c.set(secs));
    TL_NOW_MS.with(|c| c.set(ms));
}

/// RAII pin for the thread-local cached clock in tests; resets to 0 on drop
/// (panic-safe), restoring the syscall fallback. Single shared home so test
/// modules don't each carry their own copy or leak a pinned clock into the
/// next test on the same thread.
#[cfg(test)]
pub struct ClockPin;

#[cfg(test)]
impl ClockPin {
    pub fn set(secs: u32, ms: u64) -> Self {
        tl_clock_set(secs, ms);
        ClockPin
    }
}

#[cfg(test)]
impl Drop for ClockPin {
    fn drop(&mut self) {
        tl_clock_set(0, 0);
    }
}

#[cold]
fn current_secs_syscall() -> u32 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as u32
}

#[cold]
fn current_time_ms_syscall() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Return the current time as seconds since the Unix epoch, truncated to u32.
/// Reads the thread-local cache set by `tl_clock_set` -- no syscall on the
/// hot path. Falls back to `SystemTime::now()` only when the cache is zero
/// (tests, cold init). Wraps around in the year 2106 -- acceptable for
/// LRU/LFU relative comparisons.
#[inline]
pub fn current_secs() -> u32 {
    let cached = TL_NOW_SECS.with(|c| c.get());
    if cached != 0 {
        cached
    } else {
        current_secs_syscall()
    }
}

/// Return the current time as milliseconds since the Unix epoch.
/// Reads the thread-local cache set by `tl_clock_set`. See `current_secs`.
#[inline]
pub fn current_time_ms() -> u64 {
    let cached = TL_NOW_MS.with(|c| c.get());
    if cached != 0 {
        cached
    } else {
        current_time_ms_syscall()
    }
}

/// Shared cached clock updated once per shard event loop tick (1ms).
///
/// Stores seconds and milliseconds in two `AtomicU64` values behind `Arc`,
/// so cloning gives connection handlers a reference to the same shard clock.
/// Relaxed ordering is correct: expiry checks tolerate up to 1ms staleness,
/// and we avoid the cost of acquire/release fences on the hot path.
#[derive(Clone)]
pub struct CachedClock {
    secs: std::sync::Arc<std::sync::atomic::AtomicU64>,
    ms: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

impl CachedClock {
    pub fn new() -> Self {
        let now_secs = current_secs() as u64;
        let now_ms = current_time_ms();
        Self {
            secs: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(now_secs)),
            ms: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(now_ms)),
        }
    }

    /// Update the cached clock. Called once per shard tick (1ms).
    ///
    /// This function is the ONE place per shard that actually calls
    /// `clock_gettime`. It refreshes both the `Arc<AtomicU64>` used by
    /// cross-thread readers (e.g. `Database::refresh_now_from_cache`) AND
    /// the thread-local `TL_NOW_*` cells read by `current_secs` /
    /// `current_time_ms` on the hot path.
    #[inline]
    pub fn update(&self) {
        // One clock read serves both granularities — this runs every 1ms per
        // shard, so the second `SystemTime::now()` it used to make was a pure
        // duplicate `clock_gettime` (issue #373 idle-CPU work).
        let m = current_time_ms_syscall();
        let s = (m / 1000) as u32;
        self.secs
            .store(s as u64, std::sync::atomic::Ordering::Relaxed);
        self.ms.store(m, std::sync::atomic::Ordering::Relaxed);
        tl_clock_set(s, m);
    }

    /// Read cached seconds.
    #[inline]
    pub fn secs(&self) -> u32 {
        self.secs.load(std::sync::atomic::Ordering::Relaxed) as u32
    }

    /// Read cached milliseconds.
    #[inline]
    pub fn ms(&self) -> u64 {
        self.ms.load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl Default for CachedClock {
    fn default() -> Self {
        Self::new()
    }
}

/// The unordered-set value type behind `SET` keys.
///
/// `IndexSet`, not `HashSet`, for one reason: `SPOP` and `SRANDMEMBER` must
/// pick a member in O(1). A `HashSet` exposes no way to address the i-th
/// element, so both commands walked the whole set -- `SRANDMEMBER` on a
/// 100,000-member set ran at 506 ops/s against Redis's 129,032, because Redis
/// samples a random bucket (`dictGetRandomKey`) while moon materialized every
/// member to choose one. `IndexSet::get_index` makes that a single lookup.
///
/// The cost of the choice is that removal must use `swap_remove` (O(1),
/// reorders) rather than `shift_remove` (O(n), order-preserving). Redis set
/// iteration order is unspecified, so reordering is not observable behaviour --
/// but it does mean nothing may depend on set iteration order.
pub type SetValue = indexmap::IndexSet<Bytes>;

/// The heap block a **boxed payload** of a fat [`RedisValue`] variant occupies.
///
/// One definition of the rule, used by [`RedisValue::estimate_memory`] and by
/// the encoding-upgrade sites in the command layer, which hold the payload
/// after the enum it came out of is gone. Keeping both on this function is what
/// makes `used_memory` survive a change to any of those field types.
#[inline]
#[must_use]
pub fn boxed_payload_block<T: ?Sized>(payload: &T) -> usize {
    crate::storage::mem_size::size_class(std::mem::size_of_val(payload))
}

/// The type of value stored in a Redis key.
///
/// # Why the fat variants are boxed
///
/// [`CompactValue::from_redis_value`] stores every collection as a
/// `Box<RedisValue>`, so the allocation charged to a container key is
/// `size_of::<RedisValue>()` — the size of the *widest* variant — no matter
/// which variant the key actually holds. A `HashListpack` carrying 24 bytes
/// of payload was billed for the 128 bytes that `SortedSetBPTree` needed.
///
/// jemalloc's 64-bit small classes are 8, 16, 32, 48, 64, 80, 96, 112, 128, …
/// so what matters is the class the enum lands in: 128 sat exactly on the
/// 128-byte class. Boxing the five fat payloads brings the enum to 40 bytes
/// and the 48-byte class — **80 bytes saved on every container key**.
///
/// The boxes are on the *fields*, not on newtype wrappers around each struct
/// variant, so every existing `match` pattern still binds the same names and
/// `Box<T>` derefs to `T` at each use. It also costs no extra heap: two boxes
/// of 48 and 24 land in the 48 and 32 classes, exactly what one box of 72
/// would (the 80 class), and `HashWithTtl` is strictly cheaper this way
/// (48 + 48 = 96 against a single 104-byte box's 112 class). What it does cost
/// is one extra `malloc` when a collection is promoted out of its listpack
/// encoding — a cold, once-per-key event.
///
/// # What deliberately stays inline
///
/// `String(Bytes)` is the hot path and the one dimension moon already wins on
/// (0.83x vs Redis); boxing it would spend that win. The three listpack
/// variants and `SetIntset` are the compact encodings small collections live
/// in, where a second indirection is pure loss. `HashWithTtl::min_expiry_ms`
/// stays inline too, so the "has anything expired?" fast path still reads a
/// plain `u64` with no pointer chase. `test_hot_variants_stay_inline` pins all
/// of this at compile time.
#[derive(Debug, Clone)]
pub enum RedisValue {
    String(Bytes),
    // Full-size variants (existing)
    Hash(Box<HashMap<Bytes, Bytes>>),
    /// Hash with per-field TTL sidecar (phase 195 / issue #106).
    ///
    /// `fields` holds the field → value map (same as `Hash`); `ttls` is a
    /// sparse field → absolute-expiry-ms map. A field present in `fields` but
    /// absent in `ttls` has no expiration. Auto-promoted from `HashListpack`
    /// or `Hash` on first `HEXPIRE` / `HPEXPIRE` / `HEXPIREAT` / `HPEXPIREAT`
    /// call; auto-downgrades back to `Hash` when the last TTL is removed.
    HashWithTtl {
        fields: Box<HashMap<Bytes, Bytes>>,
        /// Sparse field → absolute-expiry-ms map.  Changed from `BTreeMap` to
        /// `HashMap` (O(1) lookup vs O(log N)) in perf/hash-with-ttl-fast-path.
        /// Ordered iteration is not a requirement — active-expiry sweeps all
        /// entries regardless, and the BTreeMap overhead showed up in profiles.
        ttls: Box<HashMap<Bytes, u64>>,
        /// Cached minimum expiry across all entries in `ttls`.
        ///
        /// Invariant: `min_expiry_ms == ttls.values().copied().min().unwrap_or(u64::MAX)`.
        ///
        /// When `cached_now_ms < min_expiry_ms` **no** field has expired, so
        /// read commands (HGET, HLEN, HGETALL, …) can skip the per-field TTL
        /// probe entirely and return results directly.  This is a pure
        /// in-memory optimisation — not persisted to RDB/AOF; recomputed from
        /// the `ttls` map on every decode.
        ///
        /// Use `u64::MAX` as the "no TTLs" sentinel so the hot-path compare
        /// `now_ms < min_expiry_ms` works without an Option unwrap.
        min_expiry_ms: u64,
    },
    List(VecDeque<Bytes>),
    Set(Box<SetValue>),
    SortedSet {
        members: Box<HashMap<Bytes, f64>>,
        scores: Box<BTreeMap<(OrderedFloat<f64>, Bytes), ()>>,
    },
    // Compact variants (new)
    HashListpack(Listpack),
    ListListpack(Listpack),
    SetListpack(Listpack),
    SetIntset(Intset),
    SortedSetBPTree {
        tree: Box<BPTree>,
        members: Box<HashMap<Bytes, f64>>,
    },
    SortedSetListpack(Listpack),
    Stream(Box<StreamData>),
    /// A JSON document, kept as its serialized text (see `crate::json`).
    Json(Bytes),
}

/// 40 bytes as measured: the widest inline payload is 32 (`String(Bytes)`,
/// `List(VecDeque<Bytes>)`, `SetIntset`) plus the 8-byte discriminant. It is
/// pinned at `<= 48` rather than `== 40` because what is actually being bought
/// is the jemalloc size class, and 40 and 48 are the same class — but 49 is
/// not, and the next stop above it is 64. See the type docs, and
/// `test_redis_value_fits_48_byte_size_class` for the runtime counterpart.
const _: () = assert!(std::mem::size_of::<RedisValue>() <= 48);

impl RedisValue {
    /// Return the Redis type name string for this value.
    pub fn type_name(&self) -> &'static str {
        match self {
            RedisValue::String(_) => "string",
            RedisValue::Hash(_) | RedisValue::HashListpack(_) | RedisValue::HashWithTtl { .. } => {
                "hash"
            }
            RedisValue::List(_) | RedisValue::ListListpack(_) => "list",
            RedisValue::Set(_) | RedisValue::SetListpack(_) | RedisValue::SetIntset(_) => "set",
            RedisValue::SortedSet { .. }
            | RedisValue::SortedSetBPTree { .. }
            | RedisValue::SortedSetListpack(_) => "zset",
            RedisValue::Stream(_) => "stream",
            RedisValue::Json(_) => crate::json::TYPE_NAME,
        }
    }

    /// Return the encoding name for OBJECT ENCODING command.
    pub fn encoding_name(&self) -> &'static str {
        match self {
            RedisValue::String(s) => {
                if crate::storage::numeric::canonical_i64(s).is_some() {
                    "int"
                } else {
                    "embstr"
                }
            }
            RedisValue::Hash(_) => "hashtable",
            // HashWithTtl reports as `hashtable` — auto-promoted from listpack
            // or Hash on first HEXPIRE; matches Valkey OBJECT ENCODING.
            RedisValue::HashWithTtl { .. } => "hashtable",
            RedisValue::HashListpack(_) => "listpack",
            RedisValue::List(_) => "linkedlist",
            RedisValue::ListListpack(_) => "listpack",
            RedisValue::Set(_) => "hashtable",
            RedisValue::SetListpack(_) => "listpack",
            RedisValue::SetIntset(_) => "intset",
            RedisValue::SortedSet { .. } => "skiplist",
            RedisValue::SortedSetBPTree { .. } => "skiplist",
            RedisValue::SortedSetListpack(_) => "listpack",
            RedisValue::Stream(_) => "stream",
            RedisValue::Json(_) => "raw",
        }
    }

    /// Bytes of heap the value's own **boxed payloads** occupy, on top of the
    /// `Box<RedisValue>` that [`CompactValue::estimate_memory`] charges once
    /// per container key.
    ///
    /// Boxing a fat variant's fields does not delete those fields — it moves
    /// them into a *second* block the allocator hands out separately. Charging
    /// only the outer box would let `used_memory` fall by 80 B on a key whose
    /// RSS did not move at all (`Set`), or rise by 48 B (`SortedSetBPTree`).
    /// That is the exact failure mode moon#788 exists to prevent: a ledger that
    /// drifts away from RSS makes `--maxmemory` unable to bind.
    ///
    /// Each term is `size_of_val` of the pointee, so it follows the declared
    /// field type: swapping `HashSet` for `IndexSet` (72 B, class 80) or
    /// growing `BPTree` re-prices the bill with no edit here.
    #[inline]
    pub(crate) fn boxed_payload_bytes(&self) -> usize {
        match self {
            RedisValue::Hash(map) => boxed_payload_block(&**map),
            RedisValue::HashWithTtl { fields, ttls, .. } => {
                boxed_payload_block(&**fields) + boxed_payload_block(&**ttls)
            }
            RedisValue::Set(set) => boxed_payload_block(&**set),
            RedisValue::SortedSet { members, scores } => {
                boxed_payload_block(&**members) + boxed_payload_block(&**scores)
            }
            RedisValue::SortedSetBPTree { tree, members } => {
                boxed_payload_block(&**tree) + boxed_payload_block(&**members)
            }
            RedisValue::Stream(s) => boxed_payload_block(&**s),
            // Deliberately unboxed: the hot string path and the compact
            // encodings small collections live in. Nothing extra to bill.
            RedisValue::String(_)
            | RedisValue::Json(_)
            | RedisValue::List(_)
            | RedisValue::HashListpack(_)
            | RedisValue::ListListpack(_)
            | RedisValue::SetListpack(_)
            | RedisValue::SetIntset(_)
            | RedisValue::SortedSetListpack(_) => 0,
        }
    }

    /// Estimate memory usage of this value in bytes.
    pub fn estimate_memory(&self) -> usize {
        self.boxed_payload_bytes() + self.contents_bytes()
    }

    /// Everything `estimate_memory` bills except the boxed payload blocks:
    /// the members, fields, tables and buffers the value itself owns.
    fn contents_bytes(&self) -> usize {
        match self {
            RedisValue::String(b) => b.len(),
            RedisValue::Json(text) => crate::storage::mem_size::size_class(text.len()),
            RedisValue::Hash(map) => map
                .iter()
                .map(|(k, v)| crate::storage::db::hash_field_cost(k, v))
                .sum(),
            RedisValue::HashWithTtl { fields, ttls, .. } => {
                let f: usize = fields
                    .iter()
                    .map(|(k, v)| crate::storage::db::hash_field_cost(k, v))
                    .sum();
                let t: usize = ttls
                    .iter()
                    .map(|(k, _)| crate::storage::db::hash_ttl_field_cost(k))
                    .sum();
                f + t
            }
            RedisValue::List(list) => list
                .iter()
                .map(|elem| crate::storage::db::list_elem_cost(elem))
                .sum(),
            // moon#788: the table an `IndexSet` allocates is charged from its
            // real capacity, not guessed per member — see `set_table_bytes`.
            RedisValue::Set(set) => {
                crate::storage::db::set_table_bytes(set)
                    + set
                        .iter()
                        .map(|member| crate::storage::db::set_member_cost(member))
                        .sum::<usize>()
            }
            RedisValue::SortedSet { members, .. } => members
                .iter()
                .map(|(member, _)| crate::storage::db::legacy_zset_member_cost(member))
                .sum(),
            RedisValue::HashListpack(lp)
            | RedisValue::ListListpack(lp)
            | RedisValue::SetListpack(lp)
            | RedisValue::SortedSetListpack(lp) => lp.estimate_memory(),
            RedisValue::SetIntset(is) => is.estimate_memory(),
            // moon#788: the BPTree arena is charged per NODE from the arena's
            // real capacity (`tree.memory_bytes()`), not `tree.len() * 80`
            // per entry — the old form left the fixed multi-kilobyte cost of
            // an almost-empty tree invisible to `used_memory`.
            RedisValue::SortedSetBPTree { tree, members } => {
                crate::storage::db::zset_table_bytes(members, tree)
                    + members
                        .iter()
                        .map(|(member, _)| crate::storage::db::zset_member_cost(member))
                        .sum::<usize>()
            }
            // moon#1163: the LEDGER's figure for the stream — what it was
            // charged, kept in lockstep with `used_memory` — so the credit on
            // removal always equals the charges (see `Stream::billed_memory`).
            // `Stream::estimate_memory` is the true size, by scan.
            RedisValue::Stream(s) => s.billed_memory(),
        }
    }
}

/// LFU initial counter value (per Redis convention).
pub(crate) const LFU_INIT_VAL: u8 = 5;

/// Probabilistic logarithmic increment for LFU counter (Morris counter).
pub fn lfu_log_incr(counter: u8, lfu_log_factor: u8) -> u8 {
    if counter == 255 {
        return 255;
    }
    let r: f64 = rand::rng().random();
    let base_val = (counter as f64 - LFU_INIT_VAL as f64).max(0.0);
    let p = 1.0 / (base_val * lfu_log_factor as f64 + 1.0);
    if r < p { counter + 1 } else { counter }
}

/// Time-based decay for LFU counter.
///
/// `last_access` is the full u32 epoch-seconds clock (same domain as
/// `current_secs()`). `saturating_sub` rather than `wrapping_sub`: around the
/// year-2106 clock wrap (or transient cross-thread cache skew) a "future"
/// last_access must yield zero decay, not a near-2^32 elapsed time that would
/// zero every counter.
pub fn lfu_decay(counter: u8, last_access: u32, lfu_decay_time: u64) -> u8 {
    lfu_decay_at(counter, last_access, lfu_decay_time, current_secs())
}

/// [`lfu_decay`] against a caller-supplied clock (`now` in the same epoch-
/// seconds domain as `last_access`) — for the read path, which already holds
/// the shard's cached clock and must not pay a thread-local read per key.
#[inline]
pub fn lfu_decay_at(counter: u8, last_access: u32, lfu_decay_time: u64, now: u32) -> u8 {
    if lfu_decay_time == 0 {
        return counter;
    }
    let elapsed_secs = now.saturating_sub(last_access) as u64;
    let elapsed_min = elapsed_secs / 60;
    let decay = (elapsed_min / lfu_decay_time).min(u8::MAX as u64) as u8;
    counter.saturating_sub(decay)
}

/// What a READ records on an entry for the eviction policy (moon#1161).
///
/// Derived from the published `maxmemory-policy` (see
/// `storage::eviction::access_tracking`): `*-lru` policies track recency,
/// `*-lfu` policies track a decayed Morris counter plus the time it was last
/// updated, and every other policy (`noeviction`, the default when an
/// operator sets `--maxmemory 0`; `*-random`; `volatile-ttl`) records
/// nothing, so a read there costs one relaxed load of the mode and a branch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessTracking {
    /// No policy reads access metadata: reads record nothing.
    Off,
    /// `allkeys-lru` / `volatile-lru`: reads refresh `last_access`.
    Lru,
    /// `allkeys-lfu` / `volatile-lfu`: reads decay + increment the counter
    /// (`lfu-log-factor`, `lfu-decay-time` minutes) and refresh `last_access`.
    Lfu { log_factor: u8, decay_time: u64 },
}

/// First version assigned to a newly created entry. Never 0: `get_version()`
/// returns 0 for a missing key, so WATCH distinguishes "key created between
/// WATCH and EXEC" from "key still absent" only if live entries never report 0.
pub const INITIAL_VERSION: u32 = 1;

/// Pack version (24 bits) and access_counter (8 bits) into a u32.
/// Layout: [version:24 | access_counter:8]
#[inline]
fn pack_metadata_u32(version: u32, access_counter: u8) -> u32 {
    ((version & 0xFF_FFFF) << 8) | (access_counter as u32)
}

/// A compact 32-byte entry in the database, wrapping a CompactValue with TTL and packed metadata.
///
/// Layout (repr(C)):
/// - `value: CompactValue` (16 bytes, offset 0) -- SSO for small strings, tagged heap pointer otherwise
/// - `ttl_ms: u64` (8 bytes, offset 16) -- 0 = no expiry, else absolute Unix milliseconds (u64
///   milliseconds reach year ~584 million; the field was widened u32→u64 for the year-2106
///   overflow fix, then W3 used the extra range to store milliseconds instead of seconds —
///   PEXPIRE/PEXPIREAT precision previously truncated to whole seconds, expiring keys up to
///   999ms EARLY and misreporting PTTL).
/// - `metadata: AtomicU32` (4 bytes, offset 24) -- packed [version:24 | counter:8]
/// - `last_access_secs: AtomicU32` (4 bytes, offset 28) -- full epoch-seconds LRU clock
///   (formerly alignment padding; repurposed so LRU/LFU/IDLETIME are exact
///   beyond the old 16-bit field's 18.2h wrap, at zero size cost). The freed
///   16 metadata bits widened `version` 8→24 bits, pushing the WATCH/EXEC ABA
///   window from 256 to 16.7M intervening writes.
///
/// NOTE: the size changed from 24 → 32 bytes when the TTL field was widened from u32 to u64.
/// Memory overhead per key increases by 8 bytes (1/3 overhead on a 100M-key dataset = ~800 MB).
/// The correctness gain (no silent TTL overflow, full ms fidelity) outweighs the cost for all
/// realistic key counts.
///
/// ## Why `metadata` and `last_access_secs` are atomics (moon#1161)
///
/// A READ must be able to record an access, and reads reach the entry through
/// `&Entry`: the inline GET and the whole `dispatch_read` family run under the
/// SHARED guard, and so do foreign shards' fast-path reads of this database.
/// `AtomicU32` has the size and alignment of `u32`, so the entry stays 32 B.
/// Every access is `Relaxed`: the fields are statistics — nothing is
/// published through them — and a plain `mov` on x86_64/aarch64.
///
/// The WATCH version shares `metadata` with the LFU counter. It is written
/// ONLY through `&mut self` (`set_version` / `increment_version`), which
/// cannot coexist with any `&self` borrow, so the read path's load-modify-
/// store of the counter byte always writes back the version it loaded.
/// Two concurrent `&self` recorders can lose one counter increment — harmless
/// for a probabilistic Morris counter, and never a torn version.
#[repr(C)]
#[derive(Debug)]
pub struct CompactEntry {
    pub value: CompactValue,
    /// Absolute expiry time in Unix milliseconds. 0 = no expiry.
    pub ttl_ms: u64,
    /// Packed metadata: [version:24 | access_counter:8]
    metadata: AtomicU32,
    /// Last access time, full epoch seconds (`current_secs()` domain).
    last_access_secs: AtomicU32,
}

const _: () = assert!(std::mem::size_of::<CompactEntry>() == 32);
const _: () = assert!(std::mem::align_of::<AtomicU32>() == std::mem::align_of::<u32>());

impl Clone for CompactEntry {
    #[inline]
    fn clone(&self) -> Self {
        CompactEntry {
            value: self.value.clone(),
            ttl_ms: self.ttl_ms,
            metadata: AtomicU32::new(self.metadata.load(Relaxed)),
            last_access_secs: AtomicU32::new(self.last_access_secs.load(Relaxed)),
        }
    }
}

/// Type alias for backward compatibility during migration.
pub type Entry = CompactEntry;

impl CompactEntry {
    // --- Accessor methods for packed metadata ---

    /// Get the version (24-bit, wraps to [`INITIAL_VERSION`], never 0).
    #[inline]
    pub fn version(&self) -> u32 {
        (self.metadata.load(Relaxed) >> 8) & 0xFF_FFFF
    }

    /// Get the last access time (full u32 epoch seconds).
    #[inline]
    pub fn last_access(&self) -> u32 {
        self.last_access_secs.load(Relaxed)
    }

    /// Get the LFU access counter (8-bit Morris counter).
    #[inline]
    pub fn access_counter(&self) -> u8 {
        (self.metadata.load(Relaxed) & 0xFF) as u8
    }

    /// Set the version (24-bit, truncated to lower 24 bits).
    #[inline]
    pub fn set_version(&mut self, v: u32) {
        let m = self.metadata.get_mut();
        *m = (*m & 0xFF) | ((v & 0xFF_FFFF) << 8);
    }

    /// Set the last access time (full u32 epoch seconds).
    #[inline]
    pub fn set_last_access(&mut self, t: u32) {
        *self.last_access_secs.get_mut() = t;
    }

    /// Set the LFU access counter.
    #[inline]
    pub fn set_access_counter(&mut self, c: u8) {
        let m = self.metadata.get_mut();
        *m = (*m & !0xFF) | (c as u32);
    }

    /// Record one access for the eviction policy THROUGH `&self` (moon#1161).
    ///
    /// Redis's `lookupKey` does exactly this on every read and write that is
    /// not `LOOKUP_NOTOUCH`: under an LFU policy it decays the counter by the
    /// idle minutes, applies one logarithmic increment and stamps the time;
    /// otherwise it stamps the LRU clock. Before moon#1161 no production read
    /// path recorded anything, so `allkeys-lru` evicted the least recently
    /// WRITTEN key and the canonical write-once/read-hot cache lost its
    /// hottest keys first (0.6% hot-key retention against redis's 100%).
    ///
    /// Cost: under `Lru`, one load of a field on the cache line the probe
    /// already pulled in (`ttl_ms` shares it) and — only when the second
    /// changed — one store, so a hot key is written at most once a second.
    /// `Lfu` adds the RNG draw of the Morris increment. `Off` is a branch.
    #[inline]
    pub fn note_access(&self, tracking: AccessTracking, now_secs: u32) {
        match tracking {
            AccessTracking::Off => {}
            AccessTracking::Lru => self.stamp_access(now_secs),
            AccessTracking::Lfu {
                log_factor,
                decay_time,
            } => self.note_access_lfu(now_secs, log_factor, decay_time),
        }
    }

    /// LRU stamp: store only when the second changed (keeps a hot key's
    /// cache line clean between ticks of the clock).
    #[inline]
    fn stamp_access(&self, now_secs: u32) {
        if self.last_access_secs.load(Relaxed) != now_secs {
            self.last_access_secs.store(now_secs, Relaxed);
        }
    }

    /// LFU update: decay by the time since the last update, one Morris
    /// increment, then stamp. See the type docs for why a plain
    /// load/modify/store of `metadata` cannot disturb the WATCH version.
    fn note_access_lfu(&self, now_secs: u32, log_factor: u8, decay_time: u64) {
        let m = self.metadata.load(Relaxed);
        let decayed = lfu_decay_at(m as u8, self.last_access(), decay_time, now_secs);
        let counter = lfu_log_incr(decayed, log_factor);
        let updated = (m & !0xFF) | u32::from(counter);
        if updated != m {
            self.metadata.store(updated, Relaxed);
        }
        self.stamp_access(now_secs);
    }

    /// The LFU counter as `OBJECT FREQ` reports it: decayed to `now_secs`,
    /// without recording an access (redis `LFUDecrAndReturn`).
    #[inline]
    pub fn lfu_frequency_at(&self, decay_time: u64, now_secs: u32) -> u8 {
        lfu_decay_at(
            self.access_counter(),
            self.last_access(),
            decay_time,
            now_secs,
        )
    }

    /// Next version after `v`: 24-bit wrap that skips 0 (the WATCH
    /// "key absent" sentinel — see [`INITIAL_VERSION`]).
    #[inline]
    pub fn bump_version(v: u32) -> u32 {
        let n = (v + 1) & 0xFF_FFFF;
        if n == 0 { INITIAL_VERSION } else { n }
    }

    /// Increment version (24-bit wrap, skips 0).
    #[inline]
    pub fn increment_version(&mut self) {
        self.set_version(Self::bump_version(self.version()));
    }

    // --- Expiry helpers ---
    // TTL is stored as absolute Unix milliseconds (u64). 0 = no expiry.

    /// Check if this entry is expired at the given time (unix millis).
    #[inline]
    pub fn is_expired_at(&self, now_ms: u64) -> bool {
        self.ttl_ms != 0 && now_ms >= self.ttl_ms
    }

    /// Check if this entry has an expiry set.
    #[inline]
    pub fn has_expiry(&self) -> bool {
        self.ttl_ms != 0
    }

    /// Get the absolute expiry time in milliseconds (for serialization/TTL commands).
    #[inline]
    pub fn expires_at_ms(&self) -> u64 {
        self.ttl_ms
    }

    /// Set the expiry from absolute milliseconds. Pass 0 to remove expiry.
    ///
    /// Full millisecond fidelity (W3): the value is stored as-is — the old
    /// `(ms / 1000)` truncation expired keys up to 999ms EARLY and made PTTL
    /// misreport. `0` remains the no-expiry sentinel, so a (nonsensical)
    /// literal `PEXPIREAT key 0` is "remove expiry", same as before.
    #[inline]
    pub fn set_expires_at_ms(&mut self, ms: u64) {
        self.ttl_ms = ms;
    }

    // --- Convenience value accessors ---

    /// Borrow the value as a RedisValueRef.
    #[inline]
    pub fn as_redis_value(&self) -> RedisValueRef<'_> {
        self.value.as_redis_value()
    }

    /// Get mutable access to the underlying heap RedisValue (None for inline SSO).
    #[inline]
    pub fn redis_value_mut(&mut self) -> Option<&mut RedisValue> {
        self.value.as_redis_value_mut()
    }

    /// Set a new string value, replacing the current value.
    pub fn set_string_value(&mut self, v: Bytes) {
        self.value = CompactValue::from_redis_value(RedisValue::String(v));
    }

    // --- Constructors ---

    /// Create a new string entry with no expiration.
    pub fn new_string(value: Bytes) -> CompactEntry {
        CompactEntry {
            value: CompactValue::from_redis_value(RedisValue::String(value)),
            ttl_ms: 0,
            metadata: AtomicU32::new(pack_metadata_u32(INITIAL_VERSION, LFU_INIT_VAL)),
            last_access_secs: AtomicU32::new(current_secs()),
        }
    }

    /// Create a JSON entry from a document's compact text.
    pub fn new_json(text: Bytes) -> CompactEntry {
        CompactEntry {
            value: CompactValue::from_redis_value(RedisValue::Json(text)),
            ttl_ms: 0,
            metadata: AtomicU32::new(pack_metadata_u32(INITIAL_VERSION, LFU_INIT_VAL)),
            last_access_secs: AtomicU32::new(current_secs()),
        }
    }

    /// Create a new string entry with an expiration time (unix millis).
    pub fn new_string_with_expiry(value: Bytes, expires_at_ms: u64) -> CompactEntry {
        CompactEntry {
            value: CompactValue::from_redis_value(RedisValue::String(value)),
            ttl_ms: expires_at_ms,
            metadata: AtomicU32::new(pack_metadata_u32(INITIAL_VERSION, LFU_INIT_VAL)),
            last_access_secs: AtomicU32::new(current_secs()),
        }
    }

    /// Create a new string entry from a borrowed slice, with no expiration.
    ///
    /// The `Bytes`-taking constructor makes a caller that holds only bytes —
    /// `itoa` output, a stack buffer, a slice of a larger value — allocate one
    /// just to hand it over, and `CompactValue` then copies out of it and drops
    /// it. INCR did exactly that, once per operation.
    pub fn new_string_from_slice(value: &[u8]) -> CompactEntry {
        CompactEntry {
            value: CompactValue::from_slice(value),
            ttl_ms: 0,
            metadata: AtomicU32::new(pack_metadata_u32(INITIAL_VERSION, LFU_INIT_VAL)),
            last_access_secs: AtomicU32::new(current_secs()),
        }
    }

    /// Create a new string entry from a borrowed slice with an expiration (unix millis).
    pub fn new_string_from_slice_with_expiry(value: &[u8], expires_at_ms: u64) -> CompactEntry {
        CompactEntry {
            value: CompactValue::from_slice(value),
            ttl_ms: expires_at_ms,
            metadata: AtomicU32::new(pack_metadata_u32(INITIAL_VERSION, LFU_INIT_VAL)),
            last_access_secs: AtomicU32::new(current_secs()),
        }
    }

    /// Create a new hash entry with an empty HashMap.
    pub fn new_hash() -> CompactEntry {
        CompactEntry {
            value: CompactValue::from_redis_value(RedisValue::Hash(Box::default())),
            ttl_ms: 0,
            metadata: AtomicU32::new(pack_metadata_u32(INITIAL_VERSION, LFU_INIT_VAL)),
            last_access_secs: AtomicU32::new(current_secs()),
        }
    }

    /// Create a new list entry with an empty VecDeque.
    pub fn new_list() -> CompactEntry {
        CompactEntry {
            value: CompactValue::from_redis_value(RedisValue::List(VecDeque::new())),
            ttl_ms: 0,
            metadata: AtomicU32::new(pack_metadata_u32(INITIAL_VERSION, LFU_INIT_VAL)),
            last_access_secs: AtomicU32::new(current_secs()),
        }
    }

    /// Create a new set entry with an empty HashSet.
    pub fn new_set() -> CompactEntry {
        CompactEntry {
            value: CompactValue::from_redis_value(RedisValue::Set(Box::default())),
            ttl_ms: 0,
            metadata: AtomicU32::new(pack_metadata_u32(INITIAL_VERSION, LFU_INIT_VAL)),
            last_access_secs: AtomicU32::new(current_secs()),
        }
    }

    /// Create a new sorted set entry with empty members and scores.
    pub fn new_sorted_set() -> CompactEntry {
        CompactEntry {
            value: CompactValue::from_redis_value(RedisValue::SortedSet {
                members: Box::default(),
                scores: Box::default(),
            }),
            ttl_ms: 0,
            metadata: AtomicU32::new(pack_metadata_u32(INITIAL_VERSION, LFU_INIT_VAL)),
            last_access_secs: AtomicU32::new(current_secs()),
        }
    }

    /// Create a new hash entry using compact listpack encoding.
    pub fn new_hash_listpack() -> CompactEntry {
        CompactEntry {
            value: CompactValue::from_redis_value(RedisValue::HashListpack(Listpack::new())),
            ttl_ms: 0,
            metadata: AtomicU32::new(pack_metadata_u32(INITIAL_VERSION, LFU_INIT_VAL)),
            last_access_secs: AtomicU32::new(current_secs()),
        }
    }

    /// Create a new list entry using compact listpack encoding.
    pub fn new_list_listpack() -> CompactEntry {
        CompactEntry {
            value: CompactValue::from_redis_value(RedisValue::ListListpack(Listpack::new())),
            ttl_ms: 0,
            metadata: AtomicU32::new(pack_metadata_u32(INITIAL_VERSION, LFU_INIT_VAL)),
            last_access_secs: AtomicU32::new(current_secs()),
        }
    }

    /// Create a new set entry using compact listpack encoding.
    pub fn new_set_listpack() -> CompactEntry {
        CompactEntry {
            value: CompactValue::from_redis_value(RedisValue::SetListpack(Listpack::new())),
            ttl_ms: 0,
            metadata: AtomicU32::new(pack_metadata_u32(INITIAL_VERSION, LFU_INIT_VAL)),
            last_access_secs: AtomicU32::new(current_secs()),
        }
    }

    /// Create a new set entry using compact intset encoding.
    pub fn new_set_intset() -> CompactEntry {
        CompactEntry {
            value: CompactValue::from_redis_value(RedisValue::SetIntset(Intset::new())),
            ttl_ms: 0,
            metadata: AtomicU32::new(pack_metadata_u32(INITIAL_VERSION, LFU_INIT_VAL)),
            last_access_secs: AtomicU32::new(current_secs()),
        }
    }

    /// Create a new sorted set entry using B+ tree encoding.
    pub fn new_sorted_set_bptree() -> CompactEntry {
        CompactEntry {
            value: CompactValue::from_redis_value(RedisValue::SortedSetBPTree {
                tree: Box::new(BPTree::new()),
                members: Box::default(),
            }),
            ttl_ms: 0,
            metadata: AtomicU32::new(pack_metadata_u32(INITIAL_VERSION, LFU_INIT_VAL)),
            last_access_secs: AtomicU32::new(current_secs()),
        }
    }

    /// Create a new sorted set entry using compact listpack encoding.
    pub fn new_sorted_set_listpack() -> CompactEntry {
        CompactEntry {
            value: CompactValue::from_redis_value(RedisValue::SortedSetListpack(Listpack::new())),
            ttl_ms: 0,
            metadata: AtomicU32::new(pack_metadata_u32(INITIAL_VERSION, LFU_INIT_VAL)),
            last_access_secs: AtomicU32::new(current_secs()),
        }
    }

    /// Create a new stream entry.
    pub fn new_stream() -> CompactEntry {
        CompactEntry {
            value: CompactValue::from_redis_value(RedisValue::Stream(Box::new(StreamData::new()))),
            ttl_ms: 0,
            metadata: AtomicU32::new(pack_metadata_u32(INITIAL_VERSION, LFU_INIT_VAL)),
            last_access_secs: AtomicU32::new(current_secs()),
        }
    }

    /// Update last_access for LRU tracking.
    pub fn touch_lru(&mut self) {
        self.set_last_access(current_secs());
    }

    /// Update last_access and probabilistically increment LFU counter.
    pub fn touch_lfu(&mut self, lfu_log_factor: u8) {
        self.set_last_access(current_secs());
        let new_counter = lfu_log_incr(self.access_counter(), lfu_log_factor);
        self.set_access_counter(new_counter);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The borrowed-slice constructors must agree with the owned-`Bytes` ones on
    /// EVERY length, especially across the 12-byte SSO boundary where one side
    /// inlines and the other heap-allocates. INCR builds its reply value from
    /// `itoa` bytes rather than a per-operation `String`, and an off-by-one here
    /// would either trip `inline_string`'s `debug_assert` or silently truncate.
    #[test]
    fn new_string_from_slice_matches_owned_across_the_sso_boundary() {
        // 0..=32 covers 12 (last inline), 13 (first heap) and the 20 bytes an
        // i64 can print to, with room to spare.
        for len in 0..=32usize {
            let raw: Vec<u8> = (0..len).map(|i| b'a' + (i % 26) as u8).collect();
            let owned = Entry::new_string(Bytes::from(raw.clone()));
            let borrowed = Entry::new_string_from_slice(&raw);
            assert_eq!(
                borrowed.value.as_bytes().map(|v| v.to_vec()),
                owned.value.as_bytes().map(|v| v.to_vec()),
                "len {len} diverged"
            );
            assert_eq!(borrowed.value.type_name(), "string", "len {len}");
            assert!(!borrowed.has_expiry(), "len {len}");
        }

        // Every i64 an INCR can produce, printed exactly as Redis prints it.
        for n in [
            0i64,
            -1,
            9,
            -9,
            999_999_999_999,   // 12 digits — last inline
            -999_999_999_999,  // 13 bytes with the sign — first heap
            1_000_000_000_000, // 13 digits
            i64::MAX,
            i64::MIN,
        ] {
            let printed = n.to_string();
            let owned = Entry::new_string(Bytes::from(printed.clone()));
            let borrowed = Entry::new_string_from_slice(printed.as_bytes());
            assert_eq!(
                borrowed.value.as_bytes().map(|v| v.to_vec()),
                owned.value.as_bytes().map(|v| v.to_vec()),
                "{n} diverged"
            );
        }
    }

    #[test]
    fn new_string_from_slice_with_expiry_keeps_the_deadline() {
        let exp_ms = current_time_ms() + 60_000;
        let short = Entry::new_string_from_slice_with_expiry(b"7", exp_ms);
        let long = Entry::new_string_from_slice_with_expiry(b"-9223372036854775808", exp_ms);
        for entry in [&short, &long] {
            assert!(entry.has_expiry());
            assert!(
                (entry.expires_at_ms() as i64 - exp_ms as i64).unsigned_abs() < 1000,
                "expiry round-trip drifted"
            );
            assert_eq!(entry.version(), INITIAL_VERSION);
            assert_eq!(entry.access_counter(), LFU_INIT_VAL);
        }
        assert_eq!(short.value.as_bytes(), Some(&b"7"[..]));
        assert_eq!(long.value.as_bytes(), Some(&b"-9223372036854775808"[..]));
    }

    #[test]
    fn test_new_string_no_expiry() {
        let entry = Entry::new_string(Bytes::from_static(b"hello"));
        assert!(!entry.has_expiry());
        assert_eq!(entry.ttl_ms, 0);
        assert_eq!(entry.value.type_name(), "string");
        assert_eq!(entry.version(), INITIAL_VERSION);
        assert_eq!(entry.access_counter(), LFU_INIT_VAL);
    }

    #[test]
    fn test_new_string_with_expiry() {
        let exp_ms = current_time_ms() + 60_000;
        let entry = Entry::new_string_with_expiry(Bytes::from_static(b"hello"), exp_ms);
        assert!(entry.has_expiry());
        assert!(entry.ttl_ms > 0);
        // Verify round-trip: expires_at_ms should be approximately exp_ms
        let recovered_ms = entry.expires_at_ms();
        // Allow 1 second tolerance due to integer division
        assert!((recovered_ms as i64 - exp_ms as i64).unsigned_abs() < 1000);
        assert_eq!(entry.version(), INITIAL_VERSION);
        assert_eq!(entry.access_counter(), LFU_INIT_VAL);
    }

    /// RED→GREEN (W3): TTLs must round-trip at millisecond fidelity.
    /// `CompactEntry` stored `(ms / 1000)` in a u64 — a `PEXPIREAT
    /// 10_000_500` key expired at 10_000_000 (up to 999ms EARLY, violating
    /// Redis's "key lives at least the requested TTL"), and PTTL read back
    /// the truncated value. The u64 is already paid for; store ms directly.
    #[test]
    fn ttl_millisecond_fidelity() {
        let exp_ms = 10_000_500u64;
        let mut entry = Entry::new_string(Bytes::from_static(b"v"));
        entry.set_expires_at_ms(exp_ms);
        assert_eq!(
            entry.expires_at_ms(),
            exp_ms,
            "PTTL must read back the exact expiry, not a second-truncated one"
        );
        assert!(
            !entry.is_expired_at(exp_ms - 300),
            "key expired 300ms early: sub-second TTL precision was truncated"
        );
        assert!(!entry.is_expired_at(exp_ms - 1));
        assert!(entry.is_expired_at(exp_ms));
    }

    #[test]
    fn test_new_hash() {
        let entry = Entry::new_hash();
        assert!(!entry.has_expiry());
        assert_eq!(entry.value.type_name(), "hash");
        assert_eq!(entry.version(), INITIAL_VERSION);
    }

    #[test]
    fn test_new_list() {
        let entry = Entry::new_list();
        assert!(!entry.has_expiry());
        assert_eq!(entry.value.type_name(), "list");
        assert_eq!(entry.version(), INITIAL_VERSION);
    }

    #[test]
    fn test_new_set() {
        let entry = Entry::new_set();
        assert!(!entry.has_expiry());
        assert_eq!(entry.value.type_name(), "set");
        assert_eq!(entry.version(), INITIAL_VERSION);
    }

    #[test]
    fn test_new_sorted_set() {
        let entry = Entry::new_sorted_set();
        assert!(!entry.has_expiry());
        assert_eq!(entry.value.type_name(), "zset");
        assert_eq!(entry.version(), INITIAL_VERSION);
    }

    #[test]
    fn test_type_name() {
        assert_eq!(
            RedisValue::String(Bytes::from_static(b"")).type_name(),
            "string"
        );
        assert_eq!(RedisValue::Hash(Box::default()).type_name(), "hash");
        assert_eq!(RedisValue::List(VecDeque::new()).type_name(), "list");
        assert_eq!(RedisValue::Set(Box::default()).type_name(), "set");
        assert_eq!(
            RedisValue::SortedSet {
                members: Box::default(),
                scores: Box::default()
            }
            .type_name(),
            "zset"
        );
    }

    #[test]
    fn test_estimate_memory_string() {
        let val = RedisValue::String(Bytes::from_static(b"hello"));
        assert_eq!(val.estimate_memory(), 5);
    }

    /// moon#788: this used to assert the literal `key(3) + val(3) + 64 = 70`,
    /// which was a restatement of the constant under test — it could only
    /// ever fail when someone edited the constant, never when the constant
    /// was WRONG, and the constant was wrong. Anchored on the real slot type
    /// instead: one live field costs at least a whole `(Bytes, Bytes)` plus
    /// the size classes the two buffers land in.
    #[test]
    fn test_estimate_memory_hash() {
        let mut map = HashMap::new();
        map.insert(Bytes::from_static(b"key"), Bytes::from_static(b"val"));
        let val = RedisValue::Hash(Box::new(map));
        let floor =
            crate::storage::mem_size::size_class(3) * 2 + std::mem::size_of::<(Bytes, Bytes)>();
        assert!(
            val.estimate_memory() >= floor,
            "one hash field billed {} B against {floor} B of real slot + buffers",
            val.estimate_memory()
        );
    }

    /// An empty container is not free: a boxed variant still holds the block
    /// its payload was moved into. `List` is unboxed, so it alone bills zero.
    #[test]
    fn test_estimate_memory_empty() {
        assert_eq!(
            RedisValue::Hash(Box::default()).estimate_memory(),
            boxed_payload_block(&HashMap::<Bytes, Bytes>::new())
        );
        assert_eq!(RedisValue::List(VecDeque::new()).estimate_memory(), 0);
        assert_eq!(
            RedisValue::Set(Box::default()).estimate_memory(),
            boxed_payload_block(&SetValue::new())
        );
    }

    #[test]
    fn test_lfu_log_incr_max() {
        assert_eq!(lfu_log_incr(255, 10), 255);
    }

    #[test]
    fn test_lfu_decay_zero_time() {
        assert_eq!(lfu_decay(100, current_secs(), 0), 100);
    }

    #[test]
    fn test_lfu_decay_recent() {
        // Just accessed, no decay expected
        assert_eq!(lfu_decay(100, current_secs(), 1), 100);
    }

    #[test]
    fn test_touch_lru() {
        let mut entry = Entry::new_string(Bytes::from_static(b"test"));
        let before = entry.last_access();
        entry.touch_lru();
        assert!(entry.last_access() >= before);
    }

    #[test]
    fn test_metadata_packing_roundtrip() {
        let mut entry = Entry::new_string(Bytes::from_static(b"test"));
        // Version is 24-bit: values beyond the old 8-bit range must survive.
        entry.set_version(123_456);
        assert_eq!(entry.version(), 123_456);
        // last_access is full u32 seconds — no 16-bit truncation.
        entry.set_last_access(1_754_000_000);
        assert_eq!(entry.last_access(), 1_754_000_000);
        // version preserved across last_access writes
        assert_eq!(entry.version(), 123_456);
        // Test access_counter
        entry.set_access_counter(42);
        assert_eq!(entry.access_counter(), 42);
        // Other fields preserved
        assert_eq!(entry.version(), 123_456);
        assert_eq!(entry.last_access(), 1_754_000_000);
    }

    #[test]
    fn test_increment_version_wraps_24bit_skipping_zero() {
        let mut entry = Entry::new_string(Bytes::from_static(b"test"));
        entry.set_version(0xFF_FFFF);
        assert_eq!(entry.version(), 0xFF_FFFF);
        // Wrap must skip 0: version 0 is the WATCH "key absent" sentinel, so a
        // live entry may never report it.
        entry.increment_version();
        assert_eq!(entry.version(), 1);
    }

    #[test]
    fn test_new_entries_start_at_version_one() {
        // WATCH creation-detection: get_version() returns 0 for a missing key,
        // so a freshly created entry must NOT also report 0.
        let entry = Entry::new_string(Bytes::from_static(b"test"));
        assert_ne!(entry.version(), 0);
    }

    #[test]
    fn test_lfu_decay_full_domain_via_entry() {
        // Regression: lfu_decay used to receive the 16-bit-truncated
        // last_access and subtract it from the full u32 clock, making the
        // decay value effectively random. With the full-width field, a key
        // idle 2h decays by exactly 120 (minutes) at lfu_decay_time=1.
        let now = current_secs();
        let mut entry = Entry::new_string(Bytes::from_static(b"test"));
        entry.set_last_access(now - 7200);
        assert_eq!(lfu_decay(200, entry.last_access(), 1), 200 - 120);
        // A key idle long enough saturates to 0 rather than wrapping.
        entry.set_last_access(now - 40_000);
        assert_eq!(lfu_decay(200, entry.last_access(), 1), 0);
    }

    #[test]
    fn test_last_access_survives_long_idle() {
        // Regression: an 18.2h+ idle time must not wrap (OBJECT IDLETIME).
        let now = current_secs();
        let mut entry = Entry::new_string(Bytes::from_static(b"test"));
        entry.set_last_access(now - 100_000); // ~27.8h
        assert_eq!(now - entry.last_access(), 100_000);
    }

    /// `CompactValue::from_redis_value` stores every collection as a
    /// `Box<RedisValue>`, so `size_of::<RedisValue>()` is billed against EVERY
    /// container key regardless of which variant it holds — a 24-byte
    /// `HashListpack` paid for the widest variant in the enum.
    ///
    /// jemalloc's 64-bit small classes are 8, 16, 32, 48, 64, 80, 96, 112,
    /// 128, … so the number that matters is which class the enum lands in.
    /// At 128 it sat exactly on the 128-byte class; the fat variants have to
    /// be boxed to reach the 48-byte one, for 80 B/key.
    #[test]
    fn test_redis_value_fits_48_byte_size_class() {
        let sz = std::mem::size_of::<RedisValue>();
        assert!(
            sz <= 48,
            "size_of::<RedisValue>() is {sz}; it must be <= 48 so every \
             container key allocates from jemalloc's 48-byte class, not \
             the 128-byte one"
        );
    }

    /// The hot-path variants must stay INLINE. `String` is the path moon
    /// already WINS on (0.83x vs Redis) — boxing it would spend that win —
    /// and the three listpack encodings plus `SetIntset` are the compact
    /// representations small collections live in, where a second
    /// indirection is pure loss. Binding each payload to its exact,
    /// unboxed type makes this a COMPILE-time guarantee, not a runtime one.
    #[test]
    fn test_hot_variants_stay_inline() {
        let s = RedisValue::String(Bytes::from_static(b"v"));
        match &s {
            RedisValue::String(b) => {
                let _unboxed: &Bytes = b;
            }
            _ => unreachable!(),
        }

        let lp = RedisValue::HashListpack(Listpack::new());
        match &lp {
            RedisValue::HashListpack(l)
            | RedisValue::ListListpack(l)
            | RedisValue::SetListpack(l)
            | RedisValue::SortedSetListpack(l) => {
                let _unboxed: &Listpack = l;
            }
            _ => unreachable!(),
        }

        let is = RedisValue::SetIntset(Intset::new());
        match &is {
            RedisValue::SetIntset(i) => {
                let _unboxed: &Intset = i;
            }
            _ => unreachable!(),
        }

        let l = RedisValue::List(VecDeque::new());
        match &l {
            RedisValue::List(v) => {
                let _unboxed: &VecDeque<Bytes> = v;
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn test_is_expired_at() {
        let now_ms = current_time_ms();

        // Entry expired in the past
        let past_ms = now_ms - 1000;
        let entry = Entry::new_string_with_expiry(Bytes::from_static(b"v"), past_ms);
        assert!(entry.is_expired_at(now_ms));

        // Entry expires in the future
        let future_ms = now_ms + 60_000;
        let entry = Entry::new_string_with_expiry(Bytes::from_static(b"v"), future_ms);
        assert!(!entry.is_expired_at(now_ms));

        // Entry with no expiry
        let entry = Entry::new_string(Bytes::from_static(b"v"));
        assert!(!entry.is_expired_at(now_ms));
    }

    #[test]
    fn test_compact_entry_size() {
        assert_eq!(std::mem::size_of::<CompactEntry>(), 32);
    }

    #[test]
    fn test_cached_clock_initial_values() {
        let clock = CachedClock::new();
        // Should be within 1 second of real time
        let real_secs = current_secs();
        assert!((clock.secs() as i64 - real_secs as i64).abs() <= 1);
        let real_ms = current_time_ms();
        assert!((clock.ms() as i64 - real_ms as i64).abs() <= 1000);
    }

    #[test]
    fn test_cached_clock_update() {
        let clock = CachedClock::new();
        let before = clock.ms();
        std::thread::sleep(std::time::Duration::from_millis(5));
        clock.update();
        let after = clock.ms();
        assert!(after >= before);
    }

    #[test]
    fn test_cached_clock_clone_shares_state() {
        let clock1 = CachedClock::new();
        let clock2 = clock1.clone();
        std::thread::sleep(std::time::Duration::from_millis(5));
        clock1.update();
        // Both see the same value because they share Arc
        assert_eq!(clock1.ms(), clock2.ms());
        assert_eq!(clock1.secs(), clock2.secs());
    }
}

// ---------------------------------------------------------------------------
// moon#788 — the ledger must cover the allocation the container really made.
//
// `used_memory` gates `--maxmemory` and the per-db quotas. On Linux
// (c3-standard-8, 8 shards, 50k keys, exact command streams) it under-reported
// sets by 5.30x per element and sorted sets by 15.1x per key against real RSS,
// while Redis tracked itself to within 1.01-1.07x on the same workloads.
//
// Every floor below is GROUND TRUTH taken from the container itself —
// `size_of` of the real slot type, `capacity()` of the real table,
// `node_capacity()` of the real arena — never from the constants under test.
// ---------------------------------------------------------------------------
#[cfg(test)]
mod accounting_788 {
    use super::*;
    use crate::storage::bptree::NODE_BYTES;
    use crate::storage::db::{hash_field_cost, hash_ttl_field_cost, list_elem_cost};
    use crate::storage::mem_size::size_class;

    fn member(i: usize) -> Bytes {
        Bytes::from(format!("m:{i:012}"))
    }

    /// A `BPTree` allocates whole `Node` slots — one leaf holding a single
    /// member occupies an entire ~800-byte slot, and `Vec`'s minimum capacity
    /// for an element that size is four of them. The estimator charged
    /// `tree.len() * 80`, per ENTRY, so the fixed cost of the arena was
    /// invisible to `used_memory` at every cardinality.
    #[test]
    fn zset_estimate_covers_the_real_btree_arena() {
        for n in [1usize, 10, 100, 1000] {
            let mut tree = BPTree::new();
            let mut members: HashMap<Bytes, f64> = HashMap::new();
            for i in 0..n {
                let m = member(i);
                tree.insert(OrderedFloat(i as f64), m.clone());
                members.insert(m, i as f64);
            }
            let arena = tree.node_capacity() * NODE_BYTES;
            let member_bytes: usize = members.keys().map(|m| size_class(m.len())).sum();
            let floor = arena + member_bytes;
            let got = RedisValue::SortedSetBPTree {
                tree: Box::new(tree),
                members: Box::new(members),
            }
            .estimate_memory();
            assert!(
                got >= floor,
                "n={n}: zset billed {got} B against {floor} B really allocated \
                 ({arena} B of B+tree arena + {member_bytes} B of members)"
            );
        }
    }

    /// An `IndexSet<Bytes>` is an entries `Vec<(HashValue, Bytes)>` plus a
    /// hashbrown index table — two doubling allocations the per-member
    /// `member.len() + 24` constant did not model at all.
    #[test]
    fn set_estimate_covers_the_real_indexset_tables() {
        // One entries slot: the stored `Bytes` plus indexmap's cached hash.
        const SLOT: usize = std::mem::size_of::<Bytes>() + std::mem::size_of::<usize>();
        for n in [1usize, 10, 100, 1000] {
            let mut set = SetValue::new();
            for i in 0..n {
                set.insert(member(i));
            }
            let table = set.capacity() * SLOT;
            let member_bytes: usize = set.iter().map(|m| size_class(m.len())).sum();
            let floor = table + member_bytes;
            let got = RedisValue::Set(Box::new(set)).estimate_memory();
            assert!(
                got >= floor,
                "n={n}: set billed {got} B against {floor} B really allocated \
                 ({table} B of entries table + {member_bytes} B of members)"
            );
        }
    }

    /// Boxing a variant's payload does not make the payload free: it moves the
    /// bytes out of the `Box<RedisValue>` into a **second** block the allocator
    /// hands out separately. The ledger charged only the first one, so every
    /// boxed container under-reported by the whole inner block — 48 B for a
    /// `Hash`, 80 B for a `Set`, 128 B for a B+tree zset, 112 B for a stream —
    /// and `used_memory` moved *away* from RSS instead of tracking it.
    ///
    /// Each case is an **empty** container, so the only thing left to bill is
    /// the block structure itself, and the contents term is either zero or
    /// computed here from the same public helper `estimate_memory` uses — never
    /// from `estimate_memory`, which is what is on trial.
    /// moon#861: `hash_ttl_sidecar_box_cost` prices the `HashWithTtl.ttls` box
    /// from the declared type so promotion and downgrade can charge/credit it
    /// in O(1) with no live map to measure. If it ever stops mirroring what
    /// `boxed_payload_bytes` actually bills, the ledger drifts by exactly that
    /// difference on every HEXPIRE — silently. Pin the two together.
    #[test]
    fn hash_ttl_sidecar_box_cost_mirrors_the_billed_block() {
        assert_eq!(
            crate::storage::db::hash_ttl_sidecar_box_cost(),
            boxed_payload_block(&HashMap::<Bytes, u64>::new()),
            "the O(1) sidecar constant must equal the block estimate_memory bills"
        );
    }

    #[test]
    fn every_boxed_payload_block_is_billed() {
        fn cls<T: ?Sized>(v: &T) -> usize {
            size_class(std::mem::size_of_val(v))
        }
        let map_cls = cls(&HashMap::<Bytes, Bytes>::new());
        let ttl_cls = cls(&HashMap::<Bytes, u64>::new());
        let f64map_cls = cls(&HashMap::<Bytes, f64>::new());
        let scores_cls = cls(&BTreeMap::<(OrderedFloat<f64>, Bytes), ()>::new());
        let set_cls = cls(&SetValue::new());
        let tree_cls = cls(&crate::storage::bptree::BPTree::new());
        let stream_cls = cls(&crate::storage::stream::Stream::new());

        // An empty B+tree zset and an empty stream are not free even when
        // empty; both costs come from helpers independent of the code on trial.
        let bptree_contents = crate::storage::db::zset_table_bytes(
            &HashMap::<Bytes, f64>::new(),
            &crate::storage::bptree::BPTree::new(),
        );
        let stream_contents = crate::storage::stream::Stream::new().estimate_memory();

        // (name, empty value, inner Box blocks, contents billed independently)
        let cases: Vec<(&str, RedisValue, usize, usize)> = vec![
            ("Hash", RedisValue::Hash(Box::default()), map_cls, 0),
            (
                "HashWithTtl",
                RedisValue::HashWithTtl {
                    fields: Box::default(),
                    ttls: Box::default(),
                    min_expiry_ms: u64::MAX,
                },
                map_cls + ttl_cls,
                0,
            ),
            ("Set", RedisValue::Set(Box::default()), set_cls, 0),
            (
                "SortedSet",
                RedisValue::SortedSet {
                    members: Box::default(),
                    scores: Box::default(),
                },
                f64map_cls + scores_cls,
                0,
            ),
            (
                "SortedSetBPTree",
                RedisValue::SortedSetBPTree {
                    tree: Box::default(),
                    members: Box::default(),
                },
                tree_cls + f64map_cls,
                bptree_contents,
            ),
            (
                "Stream",
                RedisValue::Stream(Box::new(crate::storage::stream::Stream::new())),
                stream_cls,
                stream_contents,
            ),
        ];

        let mut shortfalls: Vec<String> = Vec::new();
        for (name, value, inner_blocks, contents) in cases {
            let floor = inner_blocks + contents;
            let got = value.estimate_memory();
            if got < floor {
                shortfalls.push(format!(
                    "{name}: billed {got} B against {floor} B really allocated \
                     ({inner_blocks} B of boxed payload blocks + {contents} B of \
                     contents) — under-count {} B",
                    floor - got
                ));
            }
        }
        assert!(
            shortfalls.is_empty(),
            "the ledger under-counts {} of the 6 boxed variants:\n  {}",
            shortfalls.len(),
            shortfalls.join("\n  ")
        );
    }

    /// Every collection value lives behind a `Box<RedisValue>`, and the enum
    /// is sized by its largest variant. That box is a real allocation on every
    /// container key and the ledger charged nothing for it.
    #[test]
    fn every_container_bills_its_boxed_redis_value() {
        let cases: [(&str, Entry); 8] = [
            ("hash", Entry::new_hash()),
            ("hash_listpack", Entry::new_hash_listpack()),
            ("list", Entry::new_list()),
            ("list_listpack", Entry::new_list_listpack()),
            ("set", Entry::new_set()),
            ("set_listpack", Entry::new_set_listpack()),
            ("zset_bptree", Entry::new_sorted_set_bptree()),
            ("zset_listpack", Entry::new_sorted_set_listpack()),
        ];
        let floor = std::mem::size_of::<RedisValue>();
        for (name, entry) in cases {
            let got = entry.value.estimate_memory();
            assert!(
                got >= floor,
                "{name}: an empty container billed {got} B, but its \
                 Box<RedisValue> alone is {floor} B of live heap"
            );
        }
    }

    /// A `HashMap<Bytes, Bytes>` entry occupies a whole `(Bytes, Bytes)` slot,
    /// and the field/value buffers land in jemalloc size classes, not in
    /// exactly `len` bytes.
    #[test]
    fn hash_field_cost_covers_the_hashmap_slot_and_size_classes() {
        for (f, v) in [
            (&b"f"[..], &b"v"[..]),
            (&b"field:0001"[..], &b"value:0001"[..]),
            (&b"a-much-longer-field-name-here"[..], &b"x"[..]),
        ] {
            let floor =
                size_class(f.len()) + size_class(v.len()) + std::mem::size_of::<(Bytes, Bytes)>();
            let got = hash_field_cost(f, v);
            assert!(
                got >= floor,
                "field {} / value {} billed {got} B against {floor} B of real slot + buffers",
                f.len(),
                v.len()
            );
        }
    }

    /// The TTL sidecar is a second `HashMap<Bytes, u64>`; its slot is a whole
    /// `(Bytes, u64)`.
    #[test]
    fn hash_ttl_field_cost_covers_its_own_hashmap_slot() {
        for f in [&b"f"[..], &b"field:0001"[..]] {
            let floor = size_class(f.len()) + std::mem::size_of::<(Bytes, u64)>();
            let got = hash_ttl_field_cost(f);
            assert!(
                got >= floor,
                "ttl field {} billed {got} B against {floor} B",
                f.len()
            );
        }
    }

    /// A `VecDeque<Bytes>` slot is a whole `Bytes` — 32 B, not 24.
    #[test]
    fn list_elem_cost_covers_the_vecdeque_slot_and_size_classes() {
        for e in [
            &b"x"[..],
            &b"element:0001"[..],
            &b"a-considerably-longer-element"[..],
        ] {
            let floor = size_class(e.len()) + std::mem::size_of::<Bytes>();
            let got = list_elem_cost(e);
            assert!(
                got >= floor,
                "element {} billed {got} B against {floor} B",
                e.len()
            );
        }
    }
}
