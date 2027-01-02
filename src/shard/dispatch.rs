use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU32, Ordering};

use atomic_waker::AtomicWaker;
use bytes::Bytes;
use xxhash_rust::xxh64::xxh64;

use crate::protocol::Frame;
use crate::runtime::channel;
use crate::server::response_slot::ResponseSlot;

/// Shared handle to a connection's `ResponseSlot`, carried cross-thread in a
/// `ShardMessage` so the target shard can reply into it.
///
/// Holds an `Arc<ResponseSlot>` (was a raw `*const`). The refcount keeps the slot
/// alive until BOTH the connection's `ResponseSlotPool` AND this in-flight message
/// drop, so the target shard's `fill()` can never dangle even if the connection task
/// is dropped mid-flight (panic-unwind / shutdown). This closes the panic-unwind
/// cross-shard reply use-after-free found in review, and — being an ordinary `Arc`
/// over a `Send + Sync` slot — needs no `unsafe impl Send` and adds no `unsafe`.
#[derive(Clone)]
pub struct ResponseSlotPtr(pub Arc<ResponseSlot>);

impl std::fmt::Debug for ResponseSlotPtr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ResponseSlotPtr({:p})", Arc::as_ptr(&self.0))
    }
}

/// Lock-free response slot for accumulating cross-shard PUBLISH subscriber counts.
///
/// Instead of N-1 oneshot channels (one per target shard), a single `Arc<PubSubResponseSlot>`
/// is shared. Each shard atomically adds its local subscriber count. The connection handler
/// awaits a `PubSubResponseFuture` that wakes properly when the last shard responds,
/// eliminating the previous spin-yield polling.
pub struct PubSubResponseSlot {
    /// Accumulated subscriber count from all remote shards.
    total: AtomicI64,
    /// Number of shards that haven't responded yet.
    remaining: AtomicU32,
    /// Wakes the connection handler when the last shard responds.
    waker: AtomicWaker,
    /// Per-pair subscriber counts for batched PUBLISH.
    /// Written by the SPSC handler, read by the connection handler after `is_ready()`.
    /// Empty for single-PUBLISH slots (no batch).
    pub counts: Vec<AtomicI64>,
}

impl PubSubResponseSlot {
    /// Create a new slot expecting `num_pending` shard responses.
    pub fn new(num_pending: u32) -> Self {
        Self {
            total: AtomicI64::new(0),
            remaining: AtomicU32::new(num_pending),
            waker: AtomicWaker::new(),
            counts: Vec::new(),
        }
    }

    /// Create a new slot with per-pair count tracking for batched PUBLISH.
    pub fn with_counts(num_pending: u32, num_pairs: usize) -> Self {
        Self {
            total: AtomicI64::new(0),
            remaining: AtomicU32::new(num_pending),
            waker: AtomicWaker::new(),
            counts: (0..num_pairs).map(|_| AtomicI64::new(0)).collect(),
        }
    }

    /// Called by SPSC handler: add this shard's subscriber count and decrement remaining.
    /// Wakes the connection handler when the last shard responds.
    #[inline]
    pub fn add(&self, count: i64) {
        self.total.fetch_add(count, Ordering::Relaxed);
        let prev = self.remaining.fetch_sub(1, Ordering::Release);
        if prev == 1 {
            // This was the last shard -- wake the connection handler
            self.waker.wake();
        }
    }

    /// Called by connection handler: check if all shards have responded.
    #[inline]
    pub fn is_ready(&self) -> bool {
        self.remaining.load(Ordering::Acquire) == 0
    }

    /// Called by connection handler after `is_ready()` returns true: get the accumulated total.
    ///
    /// Uses Relaxed ordering because the Acquire load on `remaining` in `is_ready()`/`poll_ready()`
    /// already establishes happens-before with the Release store in `add()`, ensuring all
    /// prior `total.fetch_add(Relaxed)` writes are visible.
    #[inline]
    pub fn get(&self) -> i64 {
        self.total.load(Ordering::Relaxed)
    }

    /// Poll for readiness, registering the waker for notification.
    ///
    /// Uses Relaxed ordering on `total.load()` after the Acquire load on `remaining` confirms
    /// all shards have responded. The Acquire/Release pair on `remaining` provides the
    /// necessary happens-before guarantee for all prior `total.fetch_add(Relaxed)` stores.
    #[inline]
    pub fn poll_ready(&self, cx: &mut std::task::Context<'_>) -> std::task::Poll<i64> {
        // Fast path: already complete
        if self.remaining.load(Ordering::Acquire) == 0 {
            return std::task::Poll::Ready(self.total.load(Ordering::Relaxed));
        }
        // Register waker before re-checking (avoids missed wake race)
        self.waker.register(cx.waker());
        // Re-check after registration
        if self.remaining.load(Ordering::Acquire) == 0 {
            return std::task::Poll::Ready(self.total.load(Ordering::Relaxed));
        }
        std::task::Poll::Pending
    }
}

/// Future that resolves when all shards have responded to a PUBLISH.
/// Returns the accumulated subscriber count.
pub struct PubSubResponseFuture {
    slot: std::sync::Arc<PubSubResponseSlot>,
}

impl PubSubResponseFuture {
    pub fn new(slot: std::sync::Arc<PubSubResponseSlot>) -> Self {
        Self { slot }
    }
}

impl std::future::Future for PubSubResponseFuture {
    type Output = i64;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<i64> {
        self.slot.poll_ready(cx)
    }
}

const HASH_SEED: u64 = 0;

/// Determine which shard owns a key.
///
/// Uses xxhash64 for fast, high-quality hashing. If the key contains a hash
/// tag (content between `{` and `}`), only the tag is hashed, enabling
/// co-location of related keys on the same shard.
#[inline]
pub fn key_to_shard(key: &[u8], num_shards: usize) -> usize {
    let hash_input = extract_hash_tag(key).unwrap_or(key);
    (xxh64(hash_input, HASH_SEED) % num_shards as u64) as usize
}

/// Determine which shard owns a graph by name.
///
/// Uses the same hash-tag extraction as `key_to_shard`: if the graph name
/// contains `{tag}`, only the tag is hashed. This allows co-locating all
/// operations for a graph on a single shard via `{partition_key}` naming.
///
/// When a graph name has a hash tag, all GRAPH.* commands route to the same
/// shard, eliminating cross-shard traversal entirely.
#[cfg(feature = "graph")]
#[inline]
pub fn graph_to_shard(graph_name: &[u8], num_shards: usize) -> usize {
    key_to_shard(graph_name, num_shards)
}

/// Extract hash tag: content between first `{` and first `}` after it.
///
/// Empty tags `{}` are ignored (returns `None`), matching Redis Cluster behavior.
pub fn extract_hash_tag(key: &[u8]) -> Option<&[u8]> {
    let open = key.iter().position(|&b| b == b'{')?;
    let close = key[open + 1..].iter().position(|&b| b == b'}')?;
    if close == 0 {
        return None;
    }
    Some(&key[open + 1..open + 1 + close])
}

/// Boxed payload for `ShardMessage::DocFreq` (WS5a round 2).
///
/// DFS Phase 1: collect per-term document frequency from this shard.
/// Kept as a separate struct so the enum variant stays a single pointer —
/// adding `db_index: u8` to the previously-inline variant pushed
/// `ShardMessage` past the 64-byte cap asserted at module bottom.
pub struct DocFreqPayload {
    pub index_name: Bytes,
    /// (field_idx, terms) pairs -- None field_idx means use field 0 (all-field mode).
    pub field_queries: Vec<(Option<usize>, Vec<String>)>,
    pub reply_tx: channel::OneshotSender<Frame>,
    /// WS5a: the originating connection's currently-SELECTed logical db —
    /// forwarded so the remote shard resolves the index scoped to the RIGHT db.
    pub db_index: u8,
}

/// Payload for [`ShardMessage::ReadVersions`] (WATCH snapshot, task
/// `watch-cas-transactions`).
///
/// `WATCH k` must record `k`'s version AT WATCH TIME — that snapshot is the
/// whole CAS token. At `--shards > 1` the watched key may be owned by a shard
/// the connection is not on, and `with_shard_db` reads the LOCAL slice, which
/// for a remote key is simply the wrong database. Reading it where it lives is
/// the only honest option: refusing non-local watches would make WATCH
/// near-unusable above one shard, since which shard a connection lands on is
/// unrelated to which shard its keys hash to.
///
/// Cheap by construction: WATCH is rare, and this hop happens once per WATCH,
/// never on the command hot path.
pub struct ReadVersionsPayload {
    /// Target database index (the connection's `selected_db`).
    pub db_index: usize,
    /// The keys to snapshot — only those this shard owns; the caller groups.
    pub keys: Vec<Bytes>,
    /// Versions in the SAME order as `keys`. `0` means absent, which is a real
    /// token: watching a key that does not exist and seeing it created is a
    /// conflict.
    pub reply_tx: channel::OneshotSender<Vec<u32>>,
}

/// Boxed payload for `ShardMessage::TextAggregate` (Phase 152 D-05/D-07).
///
/// Kept as a separate struct so the enum variant stays small (single
/// pointer) — the raw payload is ~120 bytes which would push the overall
/// enum past the 256-byte cap asserted at module bottom.
#[cfg(feature = "text-index")]
pub struct TextAggregatePayload {
    pub index_name: Bytes,
    pub query: Bytes,
    pub pipeline: Vec<crate::text::aggregate::AggregateStep>,
    pub reply_tx: channel::OneshotSender<Frame>,
    /// WS5a: the originating connection's currently-SELECTed logical db —
    /// forwarded so the remote shard resolves the index scoped to the RIGHT db.
    pub db_index: u8,
}

/// Boxed payload for `ShardMessage::InvertedSearch` (Phase 152 Plan 06, B-02).
///
/// Transports a `FieldFilter` (TAG today; Plan 07 adds NumericRange) across
/// the SPSC so multi-shard FT.SEARCH with `@field:{value}` carries the
/// field-scoped semantics instead of degrading to a bag-of-words BM25 scatter.
///
/// Unlike `ShardMessage::TextSearch`, this payload carries no `global_df`,
/// `global_n`, or highlight / summarize options — FieldFilter results have
/// score=0.0 and no BM25 pairing. Boxed to keep the overall enum within the
/// 512-byte cap asserted at module bottom (`FieldFilter::Tag` is two Bytes
/// handles ~32 B plus discriminant, but boxing matches the pattern set by
/// `TextAggregatePayload` and `FtHybridPayload`).
///
/// NOT persisted to WAL / NOT gossiped — in-process SPSC only.
#[cfg(feature = "text-index")]
pub struct InvertedSearchPayload {
    pub index_name: Bytes,
    pub filter: crate::command::vector_search::ft_text_search::FieldFilter,
    pub top_k: usize,
    pub offset: usize,
    pub count: usize,
    pub reply_tx: channel::OneshotSender<Frame>,
    /// WS5a: the originating connection's currently-SELECTed logical db —
    /// forwarded so the remote shard resolves the index scoped to the RIGHT db.
    pub db_index: u8,
}

/// Boxed payload for `ShardMessage::FtHybrid` (Phase 152 Plan 05, D-13).
///
/// Carries a pre-computed global IDF (Phase 1 DFS aggregate) so the shard
/// can score BM25 with multi-shard-correct ranking. The shard returns three
/// separate raw per-stream lists (bm25, dense, sparse) UNFUSED — coordinator
/// unions per stream and calls `rrf_fuse_three` exactly once on the unions.
///
/// Boxed to keep the enum discriminant + pointer at ~16 bytes, per the
/// pattern established by `TextAggregatePayload`.
#[cfg(feature = "text-index")]
pub struct FtHybridPayload {
    pub index_name: Bytes,
    pub query_terms: Vec<crate::command::vector_search::ft_text_search::QueryTerm>,
    pub dense_field: Bytes,
    pub dense_blob: Bytes,
    pub sparse_field: Option<Bytes>,
    pub sparse_blob: Option<Bytes>,
    pub weights: [f32; 3],
    pub k_per_stream: usize,
    pub top_k: usize,
    pub global_df: std::collections::HashMap<String, u32>,
    pub global_n: u32,
    /// Coordinator-resolved AS_OF / TXN snapshot LSN (Phase 171, HYB-02 / SCAT-02).
    /// `0` means "no temporal filtering" (default for non-AS_OF hybrid callers).
    /// Non-zero values are forwarded to the dense KNN stream for MVCC filtering.
    /// BM25 stream remains AS_OF-unaware until text-index MVCC ships (v0.2).
    pub as_of_lsn: u64,
    /// CHANGE F: optional pre-RRF filter tree forwarded from the coordinator's
    /// `HybridQuery.filter`. The per-shard executor (`execute_hybrid_search_local_raw_streams`)
    /// evaluates it against its OWN shard-local `text_index` (doc_ids are
    /// shard-local — the allowlist CANNOT be computed at the coordinator).
    /// `None` → unfiltered (backward compat).
    pub filter: Option<crate::command::vector_search::hybrid::HybridFilter>,
    pub reply_tx: channel::OneshotSender<Frame>,
    /// WS5a: the originating connection's currently-SELECTed logical db —
    /// forwarded so the remote shard resolves the index scoped to the RIGHT db.
    pub db_index: u8,
}

/// Boxed payload for `ShardMessage::TextSearch` (Phase 177, hot-path split).
///
/// Before boxing, `TextSearch` packed `HashMap<String, u32>` + `Vec<QueryTerm>`
/// + smallvec fields inline at ~280 bytes, driving the entire `ShardMessage`
///   enum past 288 B and fragmenting every SPSC ring slot across 5 cache lines.
///   Boxing moves the payload to the heap and collapses the variant to a single
///   pointer (16 B incl. discriminant) so the ring slot stays within 2 cache
///   lines when the hot slotted variants are enqueued.
pub struct TextSearchPayload {
    pub index_name: Bytes,
    /// Raw FT.SEARCH query bytes (fts-query-eval-dispatch 2b). Each shard
    /// re-parses this with the recursive-descent parser so the full AST
    /// (OR, multi-@clause, grouping) is evaluated correctly — replacing the
    /// old `field_idx`/`query_terms` pre-parsed flat representation.
    pub query: Bytes,
    pub global_df: std::collections::HashMap<String, u32>,
    pub global_n: u32,
    pub top_k: usize,
    pub offset: usize,
    pub count: usize,
    pub highlight_opts: Option<crate::command::vector_search::ft_text_search::HighlightOpts>,
    pub summarize_opts: Option<crate::command::vector_search::ft_text_search::SummarizeOpts>,
    pub reply_tx: channel::OneshotSender<Frame>,
    /// WS5a: the originating connection's currently-SELECTed logical db —
    /// forwarded so the remote shard resolves the index scoped to the RIGHT db.
    pub db_index: u8,
}

impl ShardMessage {
    /// The database an `FT.*` message reads or changes the indexes of; `None`
    /// for every other message (moon#1243). An `Execute` may carry one too (the
    /// console gateway); its arm looks at the command name anyway.
    pub(crate) fn ft_db_index(&self) -> Option<usize> {
        let db_index = match self {
            Self::VectorSearch(p) => p.db_index,
            Self::SparseSearch(p) => p.db_index,
            Self::VectorCommand { db_index, .. } => *db_index,
            Self::DocFreq(p) => p.db_index,
            Self::TextSearch(p) => p.db_index,
            #[cfg(feature = "text-index")]
            Self::TextAggregate(p) => p.db_index,
            #[cfg(feature = "text-index")]
            Self::FtHybrid(p) => p.db_index,
            #[cfg(feature = "text-index")]
            Self::InvertedSearch(p) => p.db_index,
            _ => return None,
        };
        Some(usize::from(db_index))
    }
}

/// Boxed payload for `ShardMessage::VectorSearch` (Phase 177, hot-path split).
///
/// The inline variant carried two `Bytes` (32 B each), two `usize`, and a
/// oneshot sender — ~88 B. Boxing reduces its enum slot to 16 B so the
/// hot slotted variants pay no cache-line tax from its presence.
pub struct VectorSearchPayload {
    pub index_name: Bytes,
    /// The query's `@field`, `None` = the index's default (moon#1239: it
    /// stopped at the coordinator, so remote legs searched the default field).
    pub field_name: Option<Bytes>,
    pub query_blob: Bytes,
    pub k: usize,
    /// moon#1238: the query's KNN prefilter, shared by every leg (`None` =
    /// unfiltered). It used to stop at the coordinator, so each remote leg
    /// searched unfiltered.
    pub filter: Option<Arc<crate::vector::filter::FilterExpr>>,
    pub as_of_lsn: u64,
    pub reply_tx: channel::OneshotSender<Frame>,
    /// WS5a: the originating connection's currently-SELECTed logical db —
    /// forwarded so the remote shard resolves the index scoped to the RIGHT db.
    pub db_index: u8,
}

/// Payload for [`ShardMessage::SparseSearch`].
pub struct SparseSearchPayload {
    pub query: Arc<crate::command::vector_search::ft_search::SparseQuery>,
    pub as_of_lsn: u64,
    pub db_index: u8,
    pub reply_tx:
        channel::OneshotSender<Result<crate::command::vector_search::ft_search::SparseLeg, Frame>>,
}

/// Payload for [`ShardMessage::SessionClaim`]: the `SESSION` step of a
/// multi-shard KNN search, on the shard that owns the session key (moon#1239).
pub struct SessionClaimPayload {
    pub db_index: usize,
    pub session_key: Bytes,
    /// Document keys in result order.
    pub keys: Vec<Bytes>,
    /// The most keys to keep.
    pub limit: usize,
    /// Per key, whether the session had not seen it.
    pub reply_tx: channel::OneshotSender<Vec<bool>>,
}

/// Boxed payload for `ShardMessage::BlockRegister` (Phase 177, hot-path split).
///
/// `BlockedCommand::XReadGroup` carries Vec + two Bytes + count options, pushing
/// the inline variant past 160 B. Boxing collapses it to a pointer.
///
/// Carries a SINGLE-key waiter only: `key` is the whole command, so the owner
/// answers `-WRONGTYPE` for it at registration time (moon#556). Multi-key
/// waiters register through [`BlockRegisterGroupPayload`] (moon#989).
pub struct BlockRegisterPayload {
    pub db_index: usize,
    pub key: Bytes,
    pub wait_id: u64,
    pub cmd: crate::blocking::BlockedCommand,
    pub reply_tx: channel::OneshotSender<Option<crate::protocol::Frame>>,
    /// moon#1023: the waiter lives on another thread, so its wait can end
    /// (timeout, shutdown, vanished peer) while this shard serves it. The
    /// owner claims before it answers; the waiter settles before it gives up.
    pub claim: crate::blocking::ClaimToken,
}

/// One key of a [`BlockRegisterGroupPayload`]: the key, the command its wake
/// runs, and the channel that wake answers on.
pub struct BlockRegisterMember {
    pub key: Bytes,
    pub cmd: crate::blocking::BlockedCommand,
    pub reply_tx: channel::OneshotSender<Option<crate::protocol::Frame>>,
}

/// moon#989: every key ONE shard owns of ONE multi-key blocking waiter,
/// delivered as a single message.
///
/// The multi-key coordinator used to send one [`BlockRegisterPayload`] per
/// key. The owner handled each in isolation — register, see data, serve — so
/// a waiter whose co-located keys `b` and `c` both held data was served TWICE:
/// once when `b`'s registration landed and again when `c`'s did. The client
/// kept the first reply and dropped the second, and the element in it had
/// already left the keyspace.
///
/// Grouping the keys makes "serve this waiter at most once" a property of one
/// synchronous stretch of the owner's event loop: every member is registered
/// under the same `wait_id` before any wake runs, and the wake that serves it
/// runs `remove_wait`, which unregisters its siblings in the same stretch.
pub struct BlockRegisterGroupPayload {
    pub db_index: usize,
    pub wait_id: u64,
    /// One RUN of consecutive keys of the command that this shard owns, in
    /// argument order — the order Redis serves them in. A key named twice
    /// appears twice. For co-located keys the run is every key.
    ///
    /// moon#1019: a waiter's runs are registered ONE AT A TIME, in argument
    /// order, each only after the previous one reported "parked, nothing
    /// served" (see `ack`). So every key BEFORE this run was found empty and
    /// of the right type when its own owner looked, and the owner of this run
    /// decides it exactly as `--shards 1` would — including the `-WRONGTYPE`
    /// Redis owes for the first existing key of the wrong type.
    pub members: Vec<BlockRegisterMember>,
    /// moon#1019: shared by every registration of this waiter, on every
    /// thread. Anything this shard answers — a served element or an error —
    /// is answered only after winning it.
    pub claim: crate::blocking::ClaimToken,
    /// Sent once this run is registered (or answered). `Some` for every run
    /// but the waiter's last: the waiter must know an earlier run found
    /// nothing before a later run may serve it, or a later key could answer
    /// ahead of an earlier non-empty one.
    pub ack: Option<channel::OneshotSender<()>>,
}

/// Portable raw socket file descriptor type.
///
/// On Unix this is `std::os::unix::io::RawFd` (i32). On Windows (and any other
/// non-unix target) it aliases to `i32` so that `MigrateConnectionPayload` and
/// the pending-migrations Vec compile on all platforms. Actual fd operations are
/// gated by `#[cfg(unix)]` at every call site.
#[cfg(unix)]
pub type RawSocketFd = std::os::unix::io::RawFd;
#[cfg(not(unix))]
pub type RawSocketFd = i32;

/// Owned socket fd carried by a connection-migration message (#438 F4).
///
/// On Unix this is `std::os::fd::OwnedFd`, so an undelivered or dropped
/// `MigrateConnectionPayload` — SPSC ring torn down at shutdown, message
/// drained but never spawned — CLOSES the socket instead of leaking the fd
/// and stranding the client on a connection no task will ever serve again.
/// On non-unix targets (where the migration path is compiled out and the
/// payload is never constructed) it stays the raw alias so the types compile.
#[cfg(unix)]
pub type MigrateFd = std::os::fd::OwnedFd;
#[cfg(not(unix))]
pub type MigrateFd = RawSocketFd;

/// Boxed payload for `ShardMessage::MigrateConnection` (Phase 177, hot-path split).
///
/// `MigratedConnectionState` already holds heap-backed strings/bytes but still
/// exceeds 120 B inline. Moving it behind a Box keeps the enum slot in the
/// cache-line budget set by the slotted variants.
pub struct MigrateConnectionPayload {
    /// Owned by the message (#438 F4): dropping the payload closes the socket.
    pub fd: MigrateFd,
    pub state: crate::server::conn::affinity::MigratedConnectionState,
}

/// Boxed payload for `ShardMessage::PubSubPublish` (Phase 177, hot-path split).
///
/// Two `Bytes` (~64 B) plus an Arc'd slot — worth boxing to keep the enum
/// slot size driven by the slotted variants rather than fan-out traffic.
pub struct PubSubPublishPayload {
    pub channel: Bytes,
    pub message: Bytes,
    pub slot: std::sync::Arc<PubSubResponseSlot>,
}

/// Boxed payload for `ShardMessage::GraphRollback` (multi-shard TXN.ABORT).
///
/// Carries the graph-undo ops and create-intents whose graph names hash to
/// the receiving shard, so the rollback mutates the store that actually owns
/// those graphs. Boxed: two Vecs + oneshot would blow the 64 B enum ceiling.
#[cfg(feature = "graph")]
pub struct GraphRollbackPayload {
    pub txn_id: u64,
    pub graph_undo: Vec<crate::transaction::GraphUndoOp>,
    pub graph_intents: Vec<crate::transaction::GraphIntent>,
    pub reply_tx: channel::OneshotSender<Frame>,
}

/// Boxed payload for `ShardMessage::CdcSubscribe` (C3b-2).
///
/// Carries the per-subscriber sink and replay start point to the shard
/// fan-out registry. The shard side wires the `tx` into a
/// `CdcSubscriber` whose tail reader uses the shard's own `wal_dir`,
/// so the dispatch layer never has to know that path.
pub struct CdcSubscribePayload {
    /// Bounded channel into which the shard pushes Debezium envelopes.
    /// Backpressure is non-blocking: `try_send` returning `Full` evicts
    /// the subscriber from the registry (slow-consumer disconnect).
    pub tx: channel::MpscSender<bytes::Bytes>,
    /// Inclusive LSN floor — records with `lsn < from_lsn` are skipped.
    pub from_lsn: u64,
}

/// One live replica fan-out endpoint held by a shard thread.
pub struct ReplicaFanout {
    /// Master-side replica id (see [`ShardMessage::RegisterReplica`]).
    pub replica_id: u64,
    /// Live channel onto the replica's socket drain task.
    pub tx: channel::MpscSender<bytes::Bytes>,
    /// Overflow disconnect signal — see [`ShardMessage::RegisterReplica::kicked`].
    pub kicked: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// Exactly-once cut line: this shard's replication offset at the moment
    /// the replica's snapshot body was captured. A live record is delivered
    /// iff its `end_offset > cut` — records at or below the cut are already
    /// inside the snapshot body (their mutation and offset advance happened
    /// before the capture), so sending them again would double-apply
    /// non-idempotent commands on the replica. This makes correctness
    /// independent of WHERE the registration lands relative to a record's
    /// fan-out message in the drain FIFO.
    pub cut: u64,
}

/// Payload of [`ShardMessage::RegisterReplica`].
pub struct RegisterReplicaPayload {
    pub replica_id: u64,
    pub tx: channel::MpscSender<bytes::Bytes>,
    /// Set by the shard fan-out when this replica's bounded channel is
    /// FULL: a record that cannot be queued would otherwise be silently
    /// dropped, permanently diverging the replica while
    /// `master_link_status` stays "up" (task #35 — observed 2k of 40k
    /// keys delivered). The drain task polls the flag and disconnects,
    /// converting silent divergence into a loud PSYNC resync (Redis
    /// parity: output-buffer-limit disconnects).
    pub kicked: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// `--repl-backlog-size`, sizes the lazy backlog fallback-init so it
    /// can't diverge from the handshake-path allocation.
    pub backlog_capacity: usize,
    /// When set, the event loop replies with the shard's replication
    /// offset AT registration — the exact point where live fan-out to
    /// `tx` begins. The PSYNC task sends backlog catch-up bytes strictly
    /// below this offset, closing the race where a write drained between
    /// the catch-up read and registration reached neither leg (silent
    /// replica gap). `None` = legacy fire-and-forget registration (the
    /// multi-shard paths, redesigned in R2).
    pub registered: Option<channel::MpscSender<u64>>,
    /// Live-fanout start offset captured by the pusher AT PUSH TIME, on
    /// the shard's own thread (same-thread self-queue pushes only; `None`
    /// for the cross-shard legacy registrations, where the arm replies
    /// with the offset at drain). Same-thread pushes MUST set this: local
    /// writes advance the shard offset synchronously at write time
    /// (`record_local_write`), so an offset read at DRAIN could include a
    /// write whose `ReplicaLiveFanout` message is queued BEHIND this
    /// registration — the catch-up range would cover it AND the fan-out
    /// message would deliver it live: double-applied on the replica.
    pub push_offset: Option<u64>,
    /// PER-SHARD exactly-once cut for the fan-out entry
    /// ([`ReplicaFanout::cut`]): live records are delivered iff their
    /// per-shard `end_offset` exceeds this. `Some` = captured by the
    /// pusher in the same synchronous stretch as its snapshot body
    /// (single-shard inline path); `None` = the arm reads the shard
    /// offset at drain time (legacy cross-shard registrations, where
    /// no snapshot body was captured on this shard's thread).
    /// NOTE: per-shard axis, NOT the master offset — `push_offset`
    /// stays on the master axis for the catch-up reply.
    pub cut: Option<u64>,
}

/// Payload of [`ShardMessage::PrepareReplicaSync`] (R2 multi-shard PSYNC).
pub struct PrepareReplicaSyncPayload {
    /// Master-side replica id — same id on every shard's fan-out entry.
    pub replica_id: u64,
    /// The replica's ONE live channel: every shard pushes its records here
    /// and the PSYNC drain task pumps them onto the socket (merged wire).
    pub tx: channel::MpscSender<bytes::Bytes>,
    /// Shared overflow disconnect signal — any shard's fan-out overflow
    /// kicks the replica into a resync (see `RegisterReplica::kicked`).
    pub kicked: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// `--repl-backlog-size`, for the lazy backlog fallback-init.
    pub backlog_capacity: usize,
    /// Reply channel (bounded 1). Cross-thread capable — remote shards send
    /// their prepared leg back to the PSYNC connection task.
    pub reply_tx: channel::MpscSender<PreparedShardSync>,
}

/// Payload of [`ShardMessage::WsRegistryCreate`] (Wave B ws-plane).
pub struct WsRegistryCreatePayload {
    /// The MASTER-minted workspace id (UUIDv7, allocated on the connecting
    /// thread BEFORE the hop) — shard 0 applies this verbatim, never
    /// allocating its own.
    pub ws_id: [u8; 16],
    pub name: Bytes,
    pub created_at: i64,
    pub reply_tx: channel::OneshotSender<()>,
}

/// One shard's prepared full-resync leg — the reply to
/// [`ShardMessage::PrepareReplicaSync`].
pub struct PreparedShardSync {
    /// RDB *body* (SELECTDB/RESIZEDB/entry sections only) of this shard's
    /// keyspace slice — see `redis_rdb::write_rdb_body_refs`. The PSYNC task
    /// stitches all shards' bodies into one valid RDB via
    /// `redis_rdb::write_rdb_merged`.
    pub rdb_body: Vec<u8>,
    /// This shard's replication offset at capture. Live fan-out to the
    /// replica begins exactly here (same synchronous stretch).
    pub shard_offset: u64,
    /// Vector index definitions (index_persist v5 sidecar bytes) — defs are
    /// keyspace-global and identical on every shard; the stitcher uses shard
    /// 0's copy. `None` when no vector indexes exist.
    pub vector_defs: Option<Vec<u8>>,
    /// Text index definitions; same convention as `vector_defs`.
    pub text_defs: Option<Vec<u8>>,
    /// This shard's graph-store snapshot blob. Graph CONTENT is sharded, so
    /// the stitcher writes one `moon-graph-store` aux entry PER shard and the
    /// replica imports all of them (`read_moon_aux_all`).
    #[cfg(feature = "graph")]
    pub graph_blob: Vec<u8>,
    /// The process-global `WorkspaceRegistry` snapshot blob
    /// (`replication::ws_sync::export_workspace_registry`). The registry is
    /// NOT sharded, so only shard 0's leg populates this (`Some`); every
    /// other shard replies `None` and the merge loop keeps the first `Some`
    /// (same "keep shard 0's copy" convention as `vector_defs`/`text_defs`).
    pub ws_registry_blob: Option<Vec<u8>>,
    /// This shard's MQ durable-queue + trigger registry snapshot blob (Wave
    /// B stage 2b). MQ registry state is genuinely per-shard (owner-hashed
    /// by queue/trigger key, same as graph names), so the stitcher writes
    /// one `moon-mq-registry` aux entry PER shard and the replica imports
    /// all of them additively — see `replication::mq_sync`.
    pub mq_blob: Vec<u8>,
}

/// What a routed [`ShardMessage::Execute`] sends back.
///
/// A bare `Frame` was enough until moon#705. A script routed here for its
/// declared keys can also issue a KEYLESS `FLUSHDB`/`FLUSHALL`, and the owner
/// shard cannot fan that out itself: `handle_shard_message_shared` is
/// synchronous, holds neither the SPSC producers nor the notifiers, and
/// broadcasting from inside a shard's own message loop is the shard-to-shard
/// wait cycle `shared::execute_transaction_sharded` documents. So the owner
/// reports what it flushed and the ORIGINATOR — which is in async context and
/// holds the producers — completes it, exactly as the MULTI path does with
/// [`TxnExecReply::exec_flushes`].
pub struct ExecReply {
    pub frame: Frame,
    /// The flush this reply still owes the OTHER shards, if any.
    ///
    /// `None` for every reply that is not a script that successfully flushed —
    /// which is nearly all of them, and is what [`ExecReply::plain`] states at
    /// each such site rather than leaving it to be inferred.
    pub script_flush: Option<crate::scripting::pending_flush::PendingFlush>,
    /// moon#831: the routed script issued at least one `WRITE`-flagged
    /// `redis.call`. Its effect records were enqueued fire-and-forget on the
    /// OWNER shard's AOF writer, so under `appendfsync always` the ORIGINATOR
    /// must confirm them with one `fsync_barrier(owner)` before it serializes
    /// this reply — the owner's synchronous message loop cannot await one.
    pub script_wrote: bool,
}

impl ExecReply {
    /// A reply that owes the other shards nothing.
    #[must_use]
    pub fn plain(frame: Frame) -> Self {
        Self {
            frame,
            script_flush: None,
            script_wrote: false,
        }
    }
}

/// Messages sent to a shard via SPSC channels from the connection layer
/// or from other shards for cross-shard operations.
pub enum ShardMessage {
    /// New TCP connection assigned to this shard by the listener.
    NewConnection(crate::runtime::TcpStream),
    /// Execute a single-key command on this shard, send result back.
    /// The command is wrapped in Arc to avoid deep-cloning the Frame::Array
    /// when dispatching across shards (only an Arc refcount bump instead of
    /// heap-allocating a new Vec + cloning each inner Frame).
    Execute {
        db_index: usize,
        command: std::sync::Arc<Frame>,
        /// moon#569: the ACL identity a routed EVAL/EVALSHA runs its inner
        /// `redis.call`s under. The connection that issued the script lives
        /// on a DIFFERENT thread from the shard that owns its keys, so the
        /// caller's identity has to travel with the command — otherwise the
        /// routed copy would execute with nobody's permissions.
        ///
        /// One `Arc` clone (8 bytes on the wire). Producers that never carry
        /// a script pass [`crate::acl::ScriptAcl::deny`]: if a script ever
        /// does reach a shard through one of them, it is refused rather than
        /// run unchecked.
        script_acl: crate::acl::ScriptAcl,
        reply_tx: channel::OneshotSender<ExecReply>,
    },
    /// Execute a multi-key sub-operation on this shard.
    MultiExecute {
        db_index: usize,
        commands: Vec<(Bytes, Frame)>, // (key, command) pairs for this shard
        reply_tx: channel::OneshotSender<Vec<Frame>>,
    },
    /// Begin a cooperative snapshot at the given epoch.
    /// Shard creates SnapshotState and advances one segment per tick.
    /// Sends reply when snapshot is complete.
    SnapshotBegin {
        epoch: u64,
        snapshot_dir: std::path::PathBuf,
        reply_tx: channel::OneshotSender<Result<(), String>>,
    },
    /// Register a blocked client waiting for data on a key (cross-shard).
    ///
    /// Boxed (Phase 177) — `BlockedCommand::XReadGroup` pushes the inline variant
    /// past 160 B.
    BlockRegister(Box<BlockRegisterPayload>),
    /// Register one run of consecutive keys a shard owns of a multi-key
    /// blocked client, in one message, so the owner can serve it at most once
    /// (moon#989) and in argument order (moon#1019).
    BlockRegisterGroup(Box<BlockRegisterGroupPayload>),
    /// Cancel a blocked client registration (woken by another shard or timed out).
    BlockCancel { wait_id: u64 },
    /// Register a connected replica's per-shard sender channel with this shard.
    /// Called once per shard per replica when a new replica connection is established.
    /// The shard adds a [`ReplicaFanout`] entry to its replica_txs list for
    /// WAL fan-out. Boxed: the payload (channels + three offset fields) is
    /// past the enum's 64-byte cap.
    RegisterReplica(Box<RegisterReplicaPayload>),
    /// Remove a replica's sender channel from this shard's fan-out list.
    /// Called when a replica disconnects or REPLICAOF NO ONE is executed.
    UnregisterReplica { replica_id: u64 },
    /// R2 (task #20): one shard's leg of a MULTI-SHARD full resync.
    ///
    /// The PSYNC connection task fans this to every shard (its own via the
    /// self queue, the rest over the SPSC mesh). Each shard's arm runs the
    /// whole leg in ONE synchronous stretch on its own thread — serialize its
    /// keyspace slice to an RDB *body*, capture its shard replication offset,
    /// and register `(replica_id, tx, kicked)` for live fan-out — so per
    /// shard there is no window between "state captured" and "live stream
    /// begins": every mutation is either inside the RDB body (offset already
    /// counted below the captured offset) or delivered live. No backlog
    /// catch-up leg exists on this path, and the `+FULLRESYNC` offset is the
    /// sum of the per-shard captured offsets.
    ///
    /// Boxed: the payload carries channels + capacity fields well past the
    /// enum's inline size budget.
    PrepareReplicaSync(Box<PrepareReplicaSyncPayload>),
    /// Deliver an already-RECORDED local write to the live replica streams.
    ///
    /// The producing thread (`replication::record_local_write`) has ALREADY
    /// appended `bytes` to the shard backlog and advanced the shard offset,
    /// synchronously with the keyspace mutation — so the inline PSYNC task's
    /// snapshot capture can never observe a mutation whose offset is still
    /// uncounted (that skew re-delivered the write via backlog catch-up,
    /// double-applying non-idempotent commands on the replica). This message
    /// carries ONLY the remaining leg: `try_send` to each registered
    /// replica's sender channel. Same-thread self-queue only.
    ReplicaLiveFanout {
        bytes: bytes::Bytes,
        /// This shard's replication offset AFTER the record's advance —
        /// compared against each [`ReplicaFanout::cut`] at delivery time.
        /// `u64::MAX` when no offset handle exists (send unconditionally).
        end_offset: u64,
    },
    /// Register a CDC subscriber with this shard's fan-out registry (C3b-2).
    ///
    /// The connection handler creates a bounded channel, ships the sender
    /// here, and keeps the receiver for its own write-loop. The shard's
    /// 1ms periodic tick drives `CdcSubscriberRegistry::fanout_tick`,
    /// pumping freshly-flushed WAL records through the channel as
    /// Debezium JSON envelopes.
    ///
    /// Boxed because the payload (sender + u64) plus enum discriminant
    /// stays clear of the 64-byte cap, but boxing is the cheaper choice
    /// when the variant is rare relative to per-write traffic.
    CdcSubscribe(Box<CdcSubscribePayload>),
    /// Return keys in a specific hash slot (for CLUSTER GETKEYSINSLOT).
    GetKeysInSlot {
        db_index: usize,
        slot: u16,
        count: usize,
        reply_tx: channel::OneshotSender<Vec<bytes::Bytes>>,
    },
    /// Per-db `(keys, expires)` counters for ALL logical dbs on this shard —
    /// the `INFO # Keyspace` scatter (Redis lists every non-empty db; a
    /// local-only or db0-only answer under-reports, same class as the
    /// FT.INFO `num_docs` scatter). Reply vector is indexed by db number.
    KeyspaceStats {
        reply_tx: channel::OneshotSender<Vec<(u64, u64)>>,
    },
    /// Notify shard of slot ownership changes (no-op placeholder for future per-shard caching).
    SlotOwnershipUpdate {
        add_slots: Vec<u16>,
        remove_slots: Vec<u16>,
    },
    /// Fan-out of `SCRIPT FLUSH` to every other shard (moon#1229): each shard
    /// owns its own script cache, so a flush that reached only the
    /// connection's shard left `EVALSHA` working for keys routed anywhere
    /// else. `ack` follows [`Self::ScriptLoad`]'s contract: the sender replies
    /// to its client only once every shard has flushed.
    ///
    /// `epoch` is the flush's place in the order every shard agrees on
    /// (moon#1235, `scripting::order`): the receiver drops only the bodies
    /// inserted before it, so a LOAD fan-out that overtook this flush on the
    /// mesh is not wrongly erased.
    ScriptFlush {
        epoch: u64,
        ack: Option<channel::OneshotSender<bool>>,
    },
    /// Fan-out a loaded script to all shards so EVALSHA works regardless of which shard receives it.
    /// Sent by the connection handler on SCRIPT LOAD; received by all other shards' SPSC drain loops.
    ///
    /// `ack` (moon#515) reports whether the script is now in THIS shard's
    /// cache, and is sent after the attempt either way. The sender waits on
    /// it, so `SCRIPT LOAD` / the first `EVAL` of a body cannot return `+OK`
    /// while a shard that has not drained the message yet would still answer
    /// `NOSCRIPT`.
    ///
    /// It carries `bool`, not `()`, because delivery is not application: a
    /// shard can receive the message and still fail to install it, and an ack
    /// that cannot say so turns every such failure into a silent divergence
    /// the client was told did not happen. `None` where no one is waiting.
    ///
    /// `epoch` is the flush epoch the insert was issued under (moon#1235): a
    /// shard that has already applied a newer `SCRIPT FLUSH` drops it, so the
    /// shards agree on LOAD-vs-FLUSH order whatever order the messages
    /// arrive in. The receiver computes the digest itself from `script`.
    ScriptLoad {
        script: bytes::Bytes,
        epoch: u64,
        ack: Option<channel::OneshotSender<bool>>,
    },
    /// Fan-out of a `FUNCTION LOAD`/`DELETE`/`FLUSH` to every other shard, so
    /// a library loaded through one connection is callable from all of them
    /// (moon#514). The Functions-API counterpart of [`Self::ScriptLoad`];
    /// received by every other shard's SPSC drain loop.
    ///
    /// `ack` reports whether the op was APPLIED to this shard's registry, for
    /// the same reason as [`Self::ScriptLoad`]: `FUNCTION LOAD` must not
    /// answer the client before an `FCALL` routed to any shard can find the
    /// library, and must not answer `+OK` at all if some shard rejected the
    /// body it accepted.
    FunctionRegistry {
        op: crate::scripting::FunctionRegistryOp,
        ack: Option<channel::OneshotSender<bool>>,
    },
    /// Migrate a connection's file descriptor to this shard.
    /// The source shard has deregistered the FD and extracted connection state.
    /// This shard must reconstruct the TCP stream and spawn a new handler.
    ///
    /// Boxed (Phase 177) — `MigratedConnectionState` exceeds 120 B.
    MigrateConnection(Box<MigrateConnectionPayload>),
    /// Execute pipelined batch with pre-allocated response slot — the
    /// connection handlers' one routed-command message (a single remote
    /// command is a batch of one). `ExecuteSlotted`, `MultiExecuteSlotted`
    /// and the oneshot `PipelineBatch` had no producer and were removed
    /// (moon#1198): duplicated arms drift, which is how moon#1162 happened.
    PipelineBatchSlotted {
        db_index: usize,
        /// Owned frames (moon#1177): the sender moves each request in, so the
        /// `Arc` it used to wrap every frame in (an 88 B allocation freed on
        /// this thread, for a frame nobody else held) is gone.
        commands: Vec<Frame>,
        response_slot: ResponseSlotPtr,
    },
    /// Execute a vector search query on this shard's VectorStore.
    /// Used for cross-shard scatter-gather: coordinator sends to all shards,
    /// each returns local top-K, coordinator merges.
    ///
    /// `as_of_lsn` carries the coordinator-resolved AS_OF / TXN snapshot LSN
    /// (Phase 171, SCAT-01). `0` means "no temporal filtering" (default
    /// behavior for non-AS_OF callers); non-zero values are the LSN boundary
    /// applied by `search_local_raw` for MVCC filtering on the responder.
    ///
    /// Boxed (Phase 177) — inline variant was ~88 B.
    VectorSearch(Box<VectorSearchPayload>),
    /// Drop the documents an `FT.SEARCH … SESSION` has already seen and
    /// record the rest, in one step on the session key's shard.
    SessionClaim(Box<SessionClaimPayload>),
    /// One shard's leg of an FT.SEARCH with a SPARSE clause.
    SparseSearch(Box<SparseSearchPayload>),
    /// DFS Phase 1: collect per-term document frequency from this shard.
    ///
    /// Returns `Frame::Array` with interleaved `[term1, df1, term2, df2, ..., "N", total_docs]`
    /// for each (field_idx, terms) pair in `field_queries`.
    /// The coordinator aggregates these across all shards to compute global IDF.
    ///
    /// Boxed (WS5a round 2): adding the `db_index` field to the previously-inline
    /// variant pushed `ShardMessage` past the 64-byte cap asserted at module
    /// bottom — boxing collapses it back to a single pointer.
    DocFreq(Box<DocFreqPayload>),
    /// Snapshot key versions on the shard that owns them (WATCH).
    ///
    /// Boxed to keep `ShardMessage` within the 64-byte cap, like its siblings.
    ReadVersions(Box<ReadVersionsPayload>),

    /// DFS Phase 2: execute BM25 text search with injected global IDF.
    ///
    /// Returns `Frame::Array` in the same format as `ft_text_search` response:
    /// `[total, key1, ["__bm25_score", "N.NNNNNN"], key2, [...], ...]`
    ///
    /// `highlight_opts` and `summarize_opts` are passed through for Plan 03
    /// post-processing. In this plan (150-02) they are always `None`.
    ///
    /// Boxed (Phase 177) — the payload's HashMap + Vec<QueryTerm> pushed this
    /// variant past 280 B inline.
    TextSearch(Box<TextSearchPayload>),
    /// Execute an FT.* command on this shard's VectorStore.
    /// For FT.CREATE, FT.DROPINDEX, FT.INFO -- operations that modify/read
    /// VectorStore state rather than search.
    VectorCommand {
        command: std::sync::Arc<Frame>,
        reply_tx: channel::OneshotSender<Frame>,
        /// WS5a: the originating connection's currently-SELECTed logical db —
        /// forwarded so the remote shard resolves/creates/lists indexes
        /// scoped to the RIGHT db instead of always db 0.
        db_index: u8,
    },
    /// FT.AGGREGATE phase 1: execute pipeline UP TO post-GROUPBY on this shard
    /// and ship the resulting `ShardPartial` back for coordinator-side merge
    /// (Phase 152 D-05/D-07).
    ///
    /// The variant is **boxed** because the inline payload (index_name,
    /// query, Vec<AggregateStep>, oneshot) pushes `ShardMessage` past the
    /// 256-byte cap asserted at module bottom. Boxing moves the payload to
    /// the heap and keeps the enum discriminant + pointer at ~16 bytes.
    ///
    /// The shard is expected to:
    /// 1. Resolve the index via `text_store.get_index(&index_name)`.
    /// 2. Run `execute_local_partial(...)` from
    ///    `crate::command::vector_search::ft_aggregate`.
    /// 3. Return a Frame encoding `ShardPartial` (via
    ///    `encode_shard_partial`) or `Frame::Error` on any failure.
    ///
    /// Per D-07, SORTBY/LIMIT are **NOT** applied at the shard — they are
    /// coordinator-only global stages.
    #[cfg(feature = "text-index")]
    TextAggregate(Box<TextAggregatePayload>),
    /// Execute a hybrid FT.SEARCH on this shard with pre-computed global IDF (Phase 152 D-13).
    ///
    /// Each shard computes BM25 (with global IDF), dense KNN, and optional sparse in parallel,
    /// then returns THREE separate raw per-stream lists (bm25, dense, sparse) UNFUSED.
    /// The coordinator unions shard lists per stream and calls `rrf_fuse_three` exactly
    /// once on the unions — preserving RRF math correctness (per D-13 + D-14).
    ///
    /// Boxed per the `TextAggregatePayload` pattern to keep the enum discriminant +
    /// pointer at ~16 bytes; the raw payload carries a `HashMap<String, u32>` + Vec<QueryTerm>
    /// + blob bytes which would otherwise push `ShardMessage` past the 512-byte cap.
    #[cfg(feature = "text-index")]
    FtHybrid(Box<FtHybridPayload>),
    /// Cross-shard FieldFilter search (Phase 152 Plan 06, B-02).
    ///
    /// Used for `@field:{value}` (TAG) — Plan 07 extends to `@field:[min max]`
    /// numeric ranges. Bypasses BM25 entirely on the shard side: the remote
    /// shard runs `TextIndex::search_tag` (or Plan 07 `search_numeric_range`)
    /// and returns matching keys with `score=0.0`.
    ///
    /// Boxed for enum-size discipline — see `InvertedSearchPayload` docs.
    #[cfg(feature = "text-index")]
    InvertedSearch(Box<InvertedSearchPayload>),
    /// Execute a GRAPH.* command on this shard's GraphStore.
    #[cfg(feature = "graph")]
    GraphCommand {
        command: std::sync::Arc<Frame>,
        reply_tx: channel::OneshotSender<Frame>,
    },
    /// Multi-shard TXN.ABORT: apply graph rollback (undo ops + create-intent
    /// removal) for graphs owned by this shard.
    #[cfg(feature = "graph")]
    GraphRollback(Box<GraphRollbackPayload>),
    /// Cross-shard PUBLISH with shared atomic response slot for subscriber count accumulation.
    ///
    /// Boxed (Phase 177) — two Bytes + Arc was 72 B inline.
    PubSubPublish(Box<PubSubPublishPayload>),
    /// Batched cross-shard PUBLISH for pipeline efficiency.
    /// Multiple (channel, message) pairs destined for the same shard, sharing one ResponseSlot.
    /// Each pair's subscriber count is accumulated into the slot's `counts` field, and the
    /// batch total is accumulated into the slot's `total`.
    PubSubPublishBatch {
        pairs: Vec<(Bytes, Bytes)>,
        slot: std::sync::Arc<PubSubResponseSlot>,
    },
    /// Cross-shard `SPUBLISH`: deliver into the target shard's SHARDED
    /// registry, never its plain one.
    ///
    /// A separate variant rather than a flag on `PubSubPublish` because the
    /// two namespaces are different destinations that may share a channel
    /// NAME — a bool here would be one `if` away from cross-delivering.
    SPublishBatch {
        pairs: Vec<(Bytes, Bytes)>,
        slot: std::sync::Arc<PubSubResponseSlot>,
    },
    /// Keyspace-notification fan-out: publish these `(channel, payload)` pairs
    /// into the target shard's registry.
    ///
    /// Deliberately has NO response slot, unlike `PubSubPublish`: a
    /// notification has no return value, so the producer never waits and the
    /// drain can stay synchronous. That is what lets it be called from the
    /// shard timer (expiry, eviction) as well as from the connection layer.
    /// Boxed to keep the enum small — this variant is off the hot path.
    NotifyPublish(Box<Vec<(Bytes, Bytes)>>),
    /// Swap two databases within this shard (SWAPDB implementation).
    ///
    /// The SPSC handler emits a per-shard WAL record before performing the swap,
    /// then calls `ShardDatabases::swap_dbs(shard_id, a, b)`.  On completion it
    /// sends `()` on `reply_tx` so the coordinator can await all-shard acks before
    /// returning `+OK` to the client.
    ///
    /// Indices `a` and `b` are pre-validated (0..db_count, a != b) by the
    /// coordinator; the handler may assert rather than re-validate.
    SwapDb {
        a: usize,
        b: usize,
        reply_tx: channel::OneshotSender<()>,
    },
    /// MQ domain hop (C2, shardslice-migration Wave A1).
    ///
    /// The connection handler computes `owner = key_to_shard(effective_queue_key)`
    /// and sends this message to the owning shard. The owner executes the full
    /// MQ.* arm (durable flag, DLQ stream creation on max-delivery exhaustion,
    /// trigger debounce, WAL records) against its ShardSlice — mirroring the
    /// GraphCommand precedent. All six subcommands (CREATE/PUSH/POP/ACK/
    /// DLQLEN/TRIGGER) are dispatched via `mq_exec::execute_mq_on_owner`.
    ///
    /// Boxed because the inline payload (4 fields: usize + Bytes + Arc<Frame> +
    /// OneshotSender) totals ~48 B, which would push the enum past the 64-byte
    /// (1 cache-line) cap when combined with the discriminant and alignment
    /// padding. Boxing keeps this variant at 8 B (pointer only).
    MqCommand(Box<MqCommandPayload>),
    /// TXN.COMMIT MQ-intent materialize hop (C2, shardslice-migration Wave A1).
    ///
    /// The TXN.COMMIT path groups `txn.mq_intents` by owner shard and sends one
    /// `MqTxnMaterialize` per owning shard. The owner applies the fold
    /// `get_stream_mut → durable-check → next_auto_id → add` exactly as
    /// txn.rs:160–167 does today, then replies `()` to unblock the coordinator.
    ///
    /// Inline: `usize(8) + Vec(24) + OneshotSender(8)` = 40 B — fits within
    /// the 64-byte cap even after discriminant + alignment.
    MqTxnMaterialize {
        db_index: usize,
        intents: Vec<crate::transaction::MqIntent>,
        reply_tx: channel::OneshotSender<()>,
    },
    /// WS.DROP best-effort key cleanup hop (C2, shardslice-migration Wave A1).
    ///
    /// `prefix` = `"{<wsid-hex>}:"`. The connection handler computes
    /// `owner = key_to_shard(prefix)` and sends this to the owning shard
    /// (the hash-tag in the prefix guarantees co-location). The owner scans
    /// db 0, removes every key starting with `prefix`, and replies with the
    /// deleted count (logged by the caller; not surfaced to the client).
    ///
    /// Inline: `Bytes(16) + OneshotSender(8)` = 24 B — comfortably within the cap.
    WsDropCleanup {
        prefix: Bytes,
        reply_tx: channel::OneshotSender<u64>,
    },
    /// WS.CREATE shard-0 affinity hop (Wave B ws-plane).
    ///
    /// The workspace registry is process-global, so its mutation + WAL
    /// record + replication live-push must run in ONE synchronous stretch on
    /// shard 0's own thread — otherwise the replication offset advance
    /// (which must happen on shard 0's thread; see `record_local_write`'s
    /// snapshot-consistency argument) could race a concurrent PSYNC snapshot
    /// capture on shard 0. A connection whose OWN shard is 0 runs the
    /// sequence inline (no hop, already on that thread); every other shard's
    /// connection sends this message to shard 0 and awaits the reply — same
    /// dual-path shape as `WsDropCleanup`, except the "owner" here is always
    /// shard 0, never a hash-tag-derived shard.
    ///
    /// Boxed: `[u8;16](16) + Bytes(32) + i64(8) + OneshotSender(8)` = 64 B,
    /// which would push the enum past the 64-byte inline cap once the
    /// discriminant and alignment padding are added.
    WsRegistryCreate(Box<WsRegistryCreatePayload>),
    /// WS.DROP shard-0 affinity hop (Wave B ws-plane) — same rationale as
    /// [`ShardMessage::WsRegistryCreate`]. Reply carries whether the id
    /// existed (mirrors the connection handler's pre-hop "removed: bool"
    /// check); the caller's SEPARATE `WsDropCleanup` key-sweep hop (unchanged
    /// by this variant) only runs when this reply is `true`.
    ///
    /// Inline: `[u8;16](16) + OneshotSender(8)` = 24 B — within the cap.
    WsRegistryDrop {
        ws_id: [u8; 16],
        reply_tx: channel::OneshotSender<bool>,
    },
    /// AOF cooperative-snapshot hop (C2/C4, shardslice-migration Wave A1).
    ///
    /// The AOF rewrite writer pushes this message into the shard's external
    /// mesh producer and blocks on the oneshot reply. The shard event loop
    /// processes it atomically between commands: it builds an expired-filtered
    /// snapshot of ALL its dbs (same fold as `do_rewrite_per_shard` phase 4)
    /// and replies with the frozen view. The writer thread never touches the
    /// shard's state directly.
    ///
    /// Inline: `OneshotSender(8)` — smallest possible inline payload.
    AofFold {
        reply_tx: channel::OneshotSender<AofFoldSnapshot>,
    },
    /// Execute a queued MULTI/EXEC body atomically on this (owning) shard
    /// (sharded MULTI/EXEC Phase B).
    ///
    /// Sent by a connection handler when `analyze_txn_locality` proved every key
    /// in the transaction is owned by ONE shard that is NOT the connection's
    /// accept shard. The owner runs the whole body on its slice, persists each
    /// write to ITS AOF/WAL (via `wal_append_and_fanout`), and replies with the
    /// results array. PUBLISH fan-out is deferred back to the originating
    /// connection (returned in `TxnExecReply.exec_publishes`) so it keeps using
    /// the normal originator-side scatter path.
    ///
    /// Boxed (`Box<TxnExecutePayload>`) to keep `ShardMessage` within the
    /// 64-byte cache-line cap — mirrors `MqCommand`.
    TxnExecute(Box<TxnExecutePayload>),
    /// Graceful shutdown signal.
    Shutdown,
}

/// Payload for [`ShardMessage::MqCommand`].
///
/// Boxed via `Box<MqCommandPayload>` in the enum variant to keep `ShardMessage`
/// within the 64-byte (1 cache-line) cap.
pub struct MqCommandPayload {
    /// Target database index (from the connection's `selected_db`).
    pub db_index: usize,
    /// Workspace prefix (`"{wsid}:"` when the connection is WS-bound, empty
    /// otherwise). The owner derives effective keys via
    /// `workspace_key(key_prefix, raw_key)`, identical to the inline arm.
    pub key_prefix: Bytes,
    /// Full original MQ.* frame (CREATE/PUSH/POP/ACK/DLQLEN/TRIGGER).
    /// Wrapped in `Arc` to avoid deep-cloning on dispatch.
    pub command: std::sync::Arc<crate::protocol::Frame>,
    /// Oneshot channel: owner sends the response `Frame` back to the caller.
    pub reply_tx: channel::OneshotSender<crate::protocol::Frame>,
}

/// Payload for [`ShardMessage::TxnExecute`] (sharded MULTI/EXEC Phase B).
///
/// Boxed in the enum variant to keep `ShardMessage` within the 64-byte cap.
pub struct TxnExecutePayload {
    /// Target database index (the connection's `selected_db`).
    pub db_index: usize,
    /// The queued transaction body — the exact `command_queue` frames the
    /// connection accumulated between MULTI and EXEC.
    pub commands: Vec<crate::protocol::Frame>,
    /// Oneshot channel: the owner sends the executed result + deferred
    /// PUBLISH fan-out back to the caller.
    pub reply_tx: channel::OneshotSender<TxnExecReply>,
    /// The ORIGINATING connection's protocol version. RESP3 reply conversion
    /// happens on the owner shard, where each inner reply is produced, so the
    /// owner must know how the caller negotiated. Without it a cross-shard
    /// EXEC would answer RESP2 shapes to a RESP3 client — the same
    /// context-dependent shape defect, reached over a shard hop.
    pub proto: u8,
    /// The ORIGINATING connection's WATCH tokens. The CAS check runs where the
    /// body runs — on the owner shard — so the tokens must make the hop with
    /// it. Leaving them behind would mean WATCH silently stops guarding as soon
    /// as the transaction is owner-routed, i.e. at every `--shards > 1`
    /// deployment: the exact silent-guarantee failure this task exists to
    /// remove. Empty for non-WATCH transactions, which is nearly all of them.
    pub watched: std::collections::HashMap<Bytes, crate::server::conn::shared::WatchToken>,
    /// moon#894: the ORIGINATING connection's ACL identity, present exactly
    /// when the body queues a script (`EVAL`/`EVALSHA`/`FCALL`, `_RO` twins).
    /// The owner runs those scripts in the body and authorizes each inner
    /// `redis.call` as this user — routing must never change what a caller
    /// may do (moon#569). `None` for a body with no script.
    pub script_acl: Option<crate::acl::ScriptAcl>,
}

/// Reply for [`ShardMessage::TxnExecute`].
///
/// Carries the executed result frame (a `Frame::Array` of per-command
/// responses, with `Frame::Integer(0)` placeholders for any queued PUBLISH or
/// SPUBLISH), the deferred fan-out list (one
/// [`ExecPublish`](crate::shard::exec_publish::ExecPublish) each) the
/// originator patches after fanning out, and whether the body performed any
/// durable write (so the originator can issue one `fsync_barrier` to the owner
/// under `appendfsync=always`).
pub struct TxnExecReply {
    pub result: crate::protocol::Frame,
    pub exec_publishes: Vec<crate::shard::exec_publish::ExecPublish>,
    /// c10k E2: keyless FLUSHDB/FLUSHALL executed in the body, as
    /// `(result_index, command, db)`. The owner shard clears only its OWN
    /// slice, so the ORIGINATOR must broadcast each of these to the remaining
    /// shards and patch `result[result_index]` with an explicit partial-flush
    /// error if any leg fails — otherwise EXEC answers +OK having emptied one
    /// shard of N. Deferred to the originator for the same reason as
    /// `exec_publishes`: the fan-out awaits, and doing it inside the owner's
    /// message loop risks a shard-to-shard wait cycle.
    pub exec_flushes: Vec<(usize, crate::protocol::Frame, usize)>,
    pub wrote: bool,
    /// `true` iff an AOF append could not be enqueued on the owner (bounded
    /// backpressure exhausted) — the originator surfaces `AOF_APPEND_LOST_ERR`
    /// instead of the (in-memory-applied but non-durable) result.
    pub append_lost: bool,
}

/// Snapshot payload for [`ShardMessage::AofFold`].
///
/// Produced by the shard thread and consumed by the AOF rewrite writer thread.
/// The writer appends `image` to the new base file as its chunks arrive
/// (`persistence::aof::fold_stream`).
pub struct AofFoldSnapshot {
    /// The new base RDB image, serialized by the shard thread straight from
    /// the live keyspace at the fold instant and streamed in 1 MiB chunks
    /// over an unbounded channel (moon#1185 — it used to be a deep copy of
    /// every live entry; the in-flight bytes are bounded only by the image,
    /// see `fold_stream::fold_image_channel`). Entries expired at the fold
    /// instant are excluded.
    pub image: crate::persistence::aof::fold_stream::FoldImage,
    /// Number of messages in the AOF channel at the instant the shard read
    /// this value — BEFORE building the snapshot and BEFORE sending this reply.
    ///
    /// Because the shard event loop is single-threaded, no new commands execute
    /// between this read and the snapshot reply being sent. Therefore ALL of
    /// these messages are pre-snapshot appends. The AOF writer uses this as the
    /// bound for its phase-3 mid-drain, preventing an infinite drain loop under
    /// sustained high write load (where the channel never empties on its own).
    pub pending_aof_count: usize,
    /// moon#902: the shard's `spill_file_id` counter at the same instant —
    /// every cold file allocated before this cut has `file_id <` this. The
    /// rewrite writes it as the `MOON.COLDCUT` head of the new incr so a
    /// replay knows those files are a valid base for every record after it.
    pub cold_file_watermark: u64,
    /// #455: the writer's fold epoch opened at the same instant. Records
    /// stamped below it log mutations this snapshot captured, wherever they
    /// are when the fold completes (drained, queued, spilled, or still with a
    /// parked producer). Once the fold's generation is committed, its writer
    /// drops every such record instead of writing it into the new incr.
    pub fold_epoch: crate::persistence::aof::FoldEpoch,
}

// ShardMessage is Send because all fields are Send. ResponseSlotPtr wraps an
// Arc<ResponseSlot> over a Send + Sync slot, so it is auto-Send — no unsafe impl
// or raw pointer is involved.

/// Compile-time guard: keep `ShardMessage` under 256 bytes to prevent
/// hot-path allocator pressure in the SPSC ring buffer. Large variants
/// MUST be boxed (see `TextAggregatePayload` for Phase 152 D-05).
const _: () = {
    // Keep ShardMessage under a 512-byte cap. The practical ceiling is set
    // by the largest existing variant (TextSearch already packs ~280 B via
    // HashMap + smallvecs). Phase 152's TextAggregate variant is boxed
    // (`Box<TextAggregatePayload>`) so it contributes only a pointer.
    //
    // If a new variant is added that would push size past this cap, box it
    // following the `TextAggregatePayload` pattern.
    // Phase 177 hot-path split: after boxing TextSearch / VectorSearch /
    // BlockRegister / MigrateConnection / PubSubPublish, the
    // actual measured enum size on aarch64 / x86_64 is 64 bytes — exactly
    // one cache line. The assertion is tightened to that measured ceiling
    // so any future variant that regresses cache-line residency forces an
    // explicit boxing decision at review time. See
    // `print_shard_message_sizes` for layout diagnostics.
    assert!(
        std::mem::size_of::<ShardMessage>() <= 64,
        "ShardMessage exceeded the 64-byte (1 cache-line) cap -- box the largest variant",
    );
};

/// Backoff between cross-shard SPSC push retries when the target ring is full
/// (F3). Small so genuine transient backpressure adds minimal latency; runtime
/// timers may round it up to their tick granularity.
pub(crate) const CROSS_SHARD_PUSH_BACKOFF: std::time::Duration =
    std::time::Duration::from_micros(100);

/// Max push retries before giving up on a non-draining target ring (F3). With
/// the 100µs backoff the real budget is ~0.5s (timer honoured) to a few
/// seconds (coarse granularity) — wedged-shard detection scale, generous
/// enough not to false-reject a merely saturated shard under heavy load.
pub(crate) const CROSS_SHARD_PUSH_MAX_RETRIES: u32 = 5_000;

/// Outcome of a bounded cross-shard SPSC push ([`push_with_backpressure`], F3).
///
/// `#[must_use]`: on `Backpressure` the message was DROPPED (including any
/// embedded reply sender). Reply-carrying call sites may discard with
/// `let _ =` — their `reply_rx.recv()` observes the closed channel and fails
/// loud — but fire-and-forget or side-effect-bearing sites (txn materialize,
/// rollback) must branch on the outcome explicitly.
#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PushOutcome {
    /// The target ring accepted the message.
    Pushed,
    /// The ring stayed full for the whole retry budget — the target shard is
    /// not draining (wedged or saturated). The command was **never executed**,
    /// so the caller returns a clean reject error to the client.
    Backpressure,
    /// Shutdown was requested mid-retry. The command was **never executed**.
    Cancelled,
}

/// Push a message onto a cross-shard SPSC ring with bounded backpressure
/// retry (F3 — design-for-failure).
///
/// `try_push` returns `true` when the ring accepted the message and `false`
/// when the ring is full. On a `false`, the closure MUST retain ownership of
/// the message (stash it) so the next attempt can re-send it. We back off
/// `backoff` and retry up to `max_retries` times, checking `shutdown` before
/// every sleep so a graceful shutdown can never be blocked by a wedged peer.
///
/// This replaces the previous unbounded `loop { try_push; sleep(10µs) }` in
/// the monoio cross-shard dispatch path. That loop parked a connection task
/// forever — holding its read/write buffers and piling wakers into the
/// `pending_wakers` relay — whenever a target shard stopped draining: the
/// multi-shard "zombie connection" RAM-growth vector from the investigation.
///
/// **Hot path:** the happy case is a single `try_push()` returning `true` —
/// no sleep, no allocation. `TimerImpl::sleep` boxes a future, but only on
/// the contended retry path (ring already full), never on the fast path.
///
/// **Wall-clock budget:** the total bound is roughly
/// `max_retries * max(backoff, timer_granularity)`. Callers pick
/// `max_retries` for the *intended* budget, not a literal microsecond count,
/// because runtime timers round small sleeps up to their tick granularity.
pub(crate) async fn push_with_backpressure(
    shutdown: &crate::runtime::cancel::CancellationToken,
    max_retries: u32,
    backoff: std::time::Duration,
    mut try_push: impl FnMut() -> bool,
) -> PushOutcome {
    use crate::runtime::{TimerImpl, traits::RuntimeTimer};

    if try_push() {
        return PushOutcome::Pushed;
    }
    for _ in 0..max_retries {
        if shutdown.is_cancelled() {
            return PushOutcome::Cancelled;
        }
        TimerImpl::sleep(backoff).await;
        if try_push() {
            return PushOutcome::Pushed;
        }
    }
    PushOutcome::Backpressure
}

/// One shared bound for every cross-shard reply await on the connection
/// handlers (E4 — design-for-failure), mirroring the coordinator's
/// [`crate::shard::coordinator::recv_reply_bounded`]: a wedged owner shard
/// must never hang a client task forever. 30s is far beyond any legitimate
/// drain latency, so expiry means "the owner is not coming back".
pub(crate) const XSHARD_REPLY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Await a [`PubSubResponseSlot`] with a bounded timeout (E4).
///
/// Returns `true` when every pending shard responded within `timeout`,
/// `false` on expiry. The slot is per-call (freshly allocated by every
/// publish fan-out), so abandoning it on timeout is SAFE: a late `add()`
/// lands on the Arc'd slot and is simply never read — unlike the reusable
/// per-connection `ResponseSlot` (see [`await_response_slot_bounded`]).
pub(crate) async fn await_pubsub_slot_bounded(
    slot: &std::sync::Arc<PubSubResponseSlot>,
    timeout: std::time::Duration,
) -> bool {
    use crate::runtime::race::{Arm, race2};
    use crate::runtime::{TimerImpl, traits::RuntimeTimer};
    let fut = std::pin::pin!(PubSubResponseFuture::new(slot.clone()));
    let sleep = std::pin::pin!(TimerImpl::sleep(timeout));
    // race2 polls the first arm first: a ready slot always wins the tie.
    matches!(race2(fut, sleep).await, Arm::First(_))
}

/// Await a [`crate::server::response_slot::ResponseSlotFuture`] with a
/// bounded timeout (E4). `None` means the owner shard never filled the slot
/// within `timeout`.
///
/// # Caller contract — `None` is FATAL for the connection
///
/// Unlike the per-call pubsub slot, a connection's `ResponseSlot` is REUSED
/// across batches. After a timeout the wedged owner may still fill the slot
/// late, and the next batch to that shard would read the stale reply as its
/// own. Callers MUST error the affected entries and close the connection —
/// never continue dispatching to the timed-out slot.
pub(crate) async fn await_response_slot_bounded(
    fut: crate::server::response_slot::ResponseSlotFuture,
    timeout: std::time::Duration,
) -> Option<Vec<Frame>> {
    use crate::runtime::race::{Arm, race2};
    use crate::runtime::{TimerImpl, traits::RuntimeTimer};
    let fut = std::pin::pin!(fut);
    let sleep = std::pin::pin!(TimerImpl::sleep(timeout));
    match race2(fut, sleep).await {
        Arm::First(frames) => Some(frames),
        Arm::Second(()) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    #[cfg(feature = "runtime-tokio")]
    use std::sync::Arc;

    // ── F3: bounded cross-shard push (push_with_backpressure) ──
    // Tokio-gated: these drive the runtime timer via TimerImpl::sleep.

    #[cfg(feature = "runtime-tokio")]
    #[tokio::test]
    async fn push_backpressure_pushes_on_first_try_without_sleeping() {
        let token = crate::runtime::cancel::CancellationToken::new();
        let mut calls = 0u32;
        let start = std::time::Instant::now();
        let outcome =
            push_with_backpressure(&token, 1000, std::time::Duration::from_millis(10), || {
                calls += 1;
                true // ring accepts immediately
            })
            .await;
        assert_eq!(outcome, PushOutcome::Pushed);
        assert_eq!(calls, 1, "happy path must not retry");
        assert!(
            start.elapsed() < std::time::Duration::from_millis(5),
            "happy path must not sleep"
        );
    }

    #[cfg(feature = "runtime-tokio")]
    #[tokio::test]
    async fn push_backpressure_succeeds_after_transient_full() {
        let token = crate::runtime::cancel::CancellationToken::new();
        let mut calls = 0u32;
        let outcome =
            push_with_backpressure(&token, 1000, std::time::Duration::from_millis(1), || {
                calls += 1;
                calls >= 3 // full twice, then drains
            })
            .await;
        assert_eq!(outcome, PushOutcome::Pushed);
        assert_eq!(calls, 3, "should retry until the ring drains");
    }

    #[cfg(feature = "runtime-tokio")]
    #[tokio::test]
    async fn push_backpressure_gives_up_when_ring_never_drains() {
        // A wedged target shard: ring always full. The bounded retry MUST
        // give up (Backpressure) rather than spin forever — the command was
        // never accepted, so the caller returns a clean reject.
        let token = crate::runtime::cancel::CancellationToken::new();
        let mut calls = 0u32;
        let start = std::time::Instant::now();
        let outcome =
            push_with_backpressure(&token, 5, std::time::Duration::from_millis(1), || {
                calls += 1;
                false // never accepts
            })
            .await;
        let elapsed = start.elapsed();
        assert_eq!(outcome, PushOutcome::Backpressure);
        // initial attempt + 5 retries = 6 try_push calls.
        assert_eq!(calls, 6, "initial try + max_retries attempts");
        assert!(
            elapsed < std::time::Duration::from_secs(2),
            "must give up within the budget, not hang (took {:?})",
            elapsed
        );
    }

    #[cfg(feature = "runtime-tokio")]
    #[tokio::test]
    async fn push_backpressure_aborts_on_shutdown() {
        // Shutdown signalled before the call: a full ring must surface
        // Cancelled immediately (checked before the first backoff sleep),
        // never blocking a graceful shutdown on a wedged peer.
        let token = crate::runtime::cancel::CancellationToken::new();
        token.cancel();
        let mut calls = 0u32;
        let outcome = push_with_backpressure(
            &token,
            1_000_000, // huge budget — only the shutdown check can break us out
            std::time::Duration::from_millis(10),
            || {
                calls += 1;
                false
            },
        )
        .await;
        assert_eq!(outcome, PushOutcome::Cancelled);
        assert_eq!(calls, 1, "one attempt, then the shutdown check aborts");
    }

    /// Diagnostic: print ShardMessage total size + representative payload sizes
    /// so we can see which variants cap the enum and target them for hot/cold split.
    #[test]
    fn print_shard_message_sizes() {
        use std::mem::size_of;
        eprintln!("== ShardMessage layout ==");
        eprintln!(
            "ShardMessage total           = {}",
            size_of::<ShardMessage>()
        );
        eprintln!(
            "  TcpStream                  = {}",
            size_of::<crate::runtime::TcpStream>()
        );
        eprintln!(
            "  Arc<Frame>                 = {}",
            size_of::<std::sync::Arc<Frame>>()
        );
        eprintln!(
            "  OneshotSender<Frame>       = {}",
            size_of::<channel::OneshotSender<Frame>>()
        );
        eprintln!(
            "  ResponseSlotPtr            = {}",
            size_of::<ResponseSlotPtr>()
        );
        eprintln!("  Bytes                      = {}", size_of::<Bytes>());
        eprintln!(
            "  PathBuf                    = {}",
            size_of::<std::path::PathBuf>()
        );
        eprintln!(
            "  Vec<(Bytes, Frame)>        = {}",
            size_of::<Vec<(Bytes, Frame)>>()
        );
        eprintln!(
            "  Vec<Arc<Frame>>            = {}",
            size_of::<Vec<std::sync::Arc<Frame>>>()
        );
        eprintln!(
            "  Vec<(Option<usize>, Vec<String>)> = {}",
            size_of::<Vec<(Option<usize>, Vec<String>)>>()
        );
        eprintln!(
            "  Vec<(Bytes, Bytes)>        = {}",
            size_of::<Vec<(Bytes, Bytes)>>()
        );
        eprintln!("  Vec<u16>                   = {}", size_of::<Vec<u16>>());
    }

    #[test]
    fn test_key_to_shard_deterministic() {
        let key = b"user:1234";
        let num_shards = 8;
        let shard1 = key_to_shard(key, num_shards);
        let shard2 = key_to_shard(key, num_shards);
        let shard3 = key_to_shard(key, num_shards);
        assert_eq!(shard1, shard2);
        assert_eq!(shard2, shard3);
    }

    #[test]
    fn test_key_to_shard_distribution() {
        let num_shards = 8;
        let mut seen = HashSet::new();
        // With enough different keys, we should hit multiple shards
        for i in 0..100 {
            let key = format!("key:{}", i);
            seen.insert(key_to_shard(key.as_bytes(), num_shards));
        }
        // With 100 keys across 8 shards, we should see most shards used
        assert!(
            seen.len() >= 4,
            "Expected at least 4 shards used, got {}",
            seen.len()
        );
    }

    #[test]
    fn test_extract_hash_tag_basic() {
        assert_eq!(extract_hash_tag(b"{user}.name"), Some(b"user".as_slice()));
        assert_eq!(
            extract_hash_tag(b"prefix{tag}suffix"),
            Some(b"tag".as_slice())
        );
    }

    #[test]
    fn test_extract_hash_tag_empty() {
        // Empty tag {} should return None
        assert_eq!(extract_hash_tag(b"{}key"), None);
        assert_eq!(extract_hash_tag(b"a{}b"), None);
    }

    #[test]
    fn test_extract_hash_tag_none() {
        // No braces at all
        assert_eq!(extract_hash_tag(b"simplekey"), None);
        // Only opening brace
        assert_eq!(extract_hash_tag(b"key{nope"), None);
    }

    #[test]
    fn test_hash_tag_co_location() {
        let num_shards = 16;
        let shard_name = key_to_shard(b"{user}.name", num_shards);
        let shard_email = key_to_shard(b"{user}.email", num_shards);
        let shard_age = key_to_shard(b"{user}.age", num_shards);
        assert_eq!(shard_name, shard_email);
        assert_eq!(shard_email, shard_age);
    }

    #[test]
    fn test_key_to_shard_single_shard() {
        // With only 1 shard, everything maps to shard 0
        assert_eq!(key_to_shard(b"any_key", 1), 0);
        assert_eq!(key_to_shard(b"another_key", 1), 0);
        assert_eq!(key_to_shard(b"{tag}.key", 1), 0);
    }

    #[cfg(feature = "runtime-tokio")]
    #[tokio::test]
    async fn test_pubsub_slot_waker() {
        let slot = Arc::new(PubSubResponseSlot::new(1));
        let slot2 = slot.clone();

        // Spawn a task that adds to the slot after a short delay
        let handle = tokio::spawn(async move {
            tokio::task::yield_now().await;
            slot2.add(42);
        });

        // Await the future -- should wake properly when add() is called
        let result = PubSubResponseFuture::new(slot).await;
        assert_eq!(result, 42);
        handle.await.unwrap();
    }

    #[cfg(feature = "runtime-tokio")]
    #[tokio::test]
    async fn test_pubsub_slot_multiple_shards() {
        let slot = Arc::new(PubSubResponseSlot::new(3));

        // Spawn 3 tasks that each add a subscriber count
        let handles: Vec<_> = (0..3)
            .map(|i| {
                let slot = slot.clone();
                tokio::spawn(async move {
                    tokio::task::yield_now().await;
                    slot.add(10 + i);
                })
            })
            .collect();

        // Await the future -- should resolve with the sum of all 3 adds
        let result = PubSubResponseFuture::new(slot).await;
        // 10 + 11 + 12 = 33
        assert_eq!(result, 33);

        for h in handles {
            h.await.unwrap();
        }
    }

    #[cfg(feature = "runtime-tokio")]
    #[tokio::test]
    async fn test_pubsub_slot_already_ready() {
        // Slot with 0 pending should resolve immediately
        let slot = Arc::new(PubSubResponseSlot::new(0));
        let result = PubSubResponseFuture::new(slot).await;
        assert_eq!(result, 0);
    }

    #[cfg(feature = "graph")]
    #[test]
    fn test_graph_to_shard_deterministic() {
        let name = b"social_graph";
        let num_shards = 8;
        let s1 = super::graph_to_shard(name, num_shards);
        let s2 = super::graph_to_shard(name, num_shards);
        assert_eq!(s1, s2);
    }

    #[cfg(feature = "graph")]
    #[test]
    fn test_graph_to_shard_hash_tag_co_location() {
        let num_shards = 16;
        // All graph names with the same hash tag route to the same shard.
        let s1 = super::graph_to_shard(b"{social}.friends", num_shards);
        let s2 = super::graph_to_shard(b"{social}.posts", num_shards);
        let s3 = super::graph_to_shard(b"{social}.likes", num_shards);
        assert_eq!(s1, s2);
        assert_eq!(s2, s3);
    }

    #[cfg(feature = "graph")]
    #[test]
    fn test_graph_to_shard_no_tag_uses_full_name() {
        let num_shards = 16;
        // Without hash tag, different names may (likely) route to different shards.
        let s1 = super::graph_to_shard(b"graph_alpha", num_shards);
        let s2 = super::graph_to_shard(b"graph_beta", num_shards);
        // Not guaranteed different, but at least the function works.
        let _ = (s1, s2);
    }

    #[cfg(feature = "graph")]
    #[test]
    fn test_graph_to_shard_single_shard() {
        assert_eq!(super::graph_to_shard(b"any_graph", 1), 0);
        assert_eq!(super::graph_to_shard(b"{tag}.graph", 1), 0);
    }

    /// The 512-byte cap is enforced at compile time by the `const _: ()`
    /// assertion at module bottom. Phase 152 boxes the TextAggregate
    /// payload (`Box<TextAggregatePayload>`) so the variant contributes
    /// only a pointer, matching how `Vec<..>` fields in existing
    /// TextSearch already amortise. This runtime test documents the
    /// current size for PR reviewers and fails loud if it creeps up.
    #[test]
    fn test_shard_message_size_bounded() {
        let sz = std::mem::size_of::<ShardMessage>();
        assert!(
            sz <= 512,
            "ShardMessage size {} exceeds the 512-byte cap",
            sz,
        );
    }

    #[cfg(feature = "text-index")]
    #[test]
    fn test_text_aggregate_roundtrip() {
        // Construct a boxed TextAggregate payload with a realistic pipeline
        // (GroupBy + SortBy + Limit) and a oneshot sender. Send through the
        // oneshot + pattern-match the variant on the receive side to confirm
        // every field survives the message-channel round trip.
        use crate::text::aggregate::{AggregateStep, ReducerFn, ReducerSpec, SortOrder};
        use smallvec::SmallVec;

        let (reply_tx, reply_rx) = channel::oneshot();
        let mut gb_fields: SmallVec<[Bytes; 4]> = SmallVec::new();
        gb_fields.push(Bytes::from_static(b"@status"));
        let reducers = vec![ReducerSpec {
            fn_name: ReducerFn::Count,
            field: None,
            alias: Bytes::from_static(b"cnt"),
        }];

        let mut sort_keys: SmallVec<[(Bytes, SortOrder); 4]> = SmallVec::new();
        sort_keys.push((Bytes::from_static(b"cnt"), SortOrder::Desc));

        let pipeline = vec![
            AggregateStep::GroupBy {
                fields: gb_fields,
                reducers,
            },
            AggregateStep::SortBy {
                keys: sort_keys,
                max: None,
            },
            AggregateStep::Limit {
                offset: 0,
                count: 10,
            },
        ];

        let msg = ShardMessage::TextAggregate(Box::new(TextAggregatePayload {
            index_name: Bytes::from_static(b"myidx"),
            query: Bytes::from_static(b"*"),
            pipeline: pipeline.clone(),
            reply_tx,
            db_index: 0,
        }));

        match msg {
            ShardMessage::TextAggregate(payload) => {
                assert_eq!(payload.index_name.as_ref(), b"myidx");
                assert_eq!(payload.query.as_ref(), b"*");
                assert_eq!(payload.pipeline.len(), 3);
                // Round-trip the reply channel to confirm the oneshot works.
                let _ = payload
                    .reply_tx
                    .send(Frame::SimpleString(bytes::Bytes::from_static(b"OK")));
            }
            _ => panic!("expected TextAggregate variant"),
        }

        // Non-blocking receive to confirm the sender was intact.
        let got = reply_rx.try_recv().expect("reply received");
        match got {
            Frame::SimpleString(s) => assert_eq!(s.as_ref(), b"OK"),
            other => panic!("expected SimpleString, got {other:?}"),
        }
    }

    /// Phase 152 Plan 05 Task 1: verify the boxed `FtHybrid` variant keeps the
    /// overall enum within the 512-byte cap.
    #[cfg(feature = "text-index")]
    #[test]
    fn test_ft_hybrid_variant_size_bounded() {
        // Adding the boxed FtHybridPayload must not push ShardMessage past the cap.
        // The boxed pattern keeps the variant at discriminant + pointer ~= 16 bytes.
        let sz = std::mem::size_of::<ShardMessage>();
        assert!(
            sz <= 512,
            "ShardMessage grew past the 512-byte cap after FtHybrid: {sz}",
        );
        // Sanity: the boxed payload itself can be large — only the outer enum
        // needs to stay small.
        let payload_sz = std::mem::size_of::<FtHybridPayload>();
        assert!(
            payload_sz > 0 && payload_sz < 4096,
            "FtHybridPayload size sanity: {payload_sz}",
        );
    }

    // ── E4: bounded cross-shard reply awaits ──
    // Tokio-gated like the F3 suite: these drive the runtime timer.

    #[cfg(feature = "runtime-tokio")]
    #[tokio::test]
    async fn pubsub_slot_bounded_completes_when_all_shards_respond() {
        let slot = Arc::new(PubSubResponseSlot::new(1));
        slot.add(3);
        assert!(
            await_pubsub_slot_bounded(&slot, std::time::Duration::from_secs(5)).await,
            "a fully-responded slot must complete, not time out"
        );
        assert_eq!(slot.get(), 3);
    }

    #[cfg(feature = "runtime-tokio")]
    #[tokio::test]
    async fn pubsub_slot_bounded_times_out_on_a_wedged_shard() {
        // 2 pending, only 1 ever responds — pre-E4 this await hung forever.
        let slot = Arc::new(PubSubResponseSlot::new(2));
        slot.add(1);
        let start = std::time::Instant::now();
        assert!(
            !await_pubsub_slot_bounded(&slot, std::time::Duration::from_millis(50)).await,
            "a slot with a missing shard response must time out"
        );
        assert!(
            start.elapsed() < std::time::Duration::from_secs(5),
            "timeout must be bounded by the requested duration, took {:?}",
            start.elapsed()
        );
    }

    #[cfg(feature = "runtime-tokio")]
    #[tokio::test]
    async fn response_slot_bounded_returns_frames_when_filled() {
        let pool = crate::server::response_slot::ResponseSlotPool::new(2, 0);
        pool.slot_arc(1).fill(vec![Frame::Integer(7)]);
        let frames =
            await_response_slot_bounded(pool.future_for(1), std::time::Duration::from_secs(5))
                .await
                .expect("filled slot must resolve");
        assert_eq!(frames.len(), 1);
    }

    #[cfg(feature = "runtime-tokio")]
    #[tokio::test]
    async fn response_slot_bounded_times_out_on_a_wedged_owner() {
        let pool = crate::server::response_slot::ResponseSlotPool::new(2, 0);
        let start = std::time::Instant::now();
        let got =
            await_response_slot_bounded(pool.future_for(1), std::time::Duration::from_millis(50))
                .await;
        assert!(got.is_none(), "an unfilled slot must time out with None");
        assert!(
            start.elapsed() < std::time::Duration::from_secs(5),
            "timeout must be bounded, took {:?}",
            start.elapsed()
        );
    }
}

#[cfg(all(test, unix))]
mod migrate_fd_tests {
    use super::MigrateConnectionPayload;
    use std::os::fd::OwnedFd;

    /// F4 (#438): an undelivered `MigrateConnectionPayload` (SPSC ring torn
    /// down at shutdown, drain exited before spawn) must CLOSE its socket on
    /// drop — the pre-F4 raw-i32 field leaked the fd and stranded the client.
    /// The `OwnedFd` field makes this a type-level guarantee; this test pins
    /// the type so a revert to a raw fd cannot land silently.
    ///
    /// #446 review: verified through the PEER's eyes (read → EOF) instead of
    /// probing the raw fd number, which another thread could reuse between
    /// close and probe under the parallel test runner.
    #[test]
    fn dropped_payload_closes_socket() {
        use std::io::Read;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let mut client =
            std::net::TcpStream::connect(listener.local_addr().expect("addr")).expect("connect");
        let (server_side, _) = listener.accept().expect("accept");
        let payload = MigrateConnectionPayload {
            fd: OwnedFd::from(server_side),
            state: crate::server::conn::affinity::MigratedConnectionState {
                selected_db: 0,
                authenticated: true,
                client_name: None,
                protocol_version: 2,
                current_user: "default".to_string(),
                flags: 0,
                read_buf_remainder: bytes::BytesMut::new(),
                client_id: 1,
                peer_addr: "t".to_string(),
                workspace_id: None,
            },
        };
        drop(payload);
        client
            .set_read_timeout(Some(std::time::Duration::from_secs(10)))
            .expect("set timeout");
        let mut buf = [0u8; 1];
        let n = client.read(&mut buf).expect("read after payload drop");
        assert_eq!(
            n, 0,
            "peer must observe EOF once dropping the payload closes the socket"
        );
    }
}
