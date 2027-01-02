//! Append-Only File (AOF) persistence: logs every write command in RESP format
//! for crash recovery. Supports three fsync policies and AOF rewriting for compaction.
//!
//! ## Unwrap Classification
//!
//! | Context | Classification | Rationale |
//! |---------|---------------|-----------|
//! | `AofWriter::append` (hot path) | **fire-and-forget** | Channel send; no Result needed |
//! | `aof_writer_task` | **must-panic** | Writer task; errors logged inline |
//! | `replay_aof` | **should-recover** (`Result<_, MoonError>`) | Startup replay; stop at mid-stream corruption (keep valid prefix) |
//! | `rewrite_aof` | **should-recover** (`Result<_, MoonError>`) | Background rewrite; caller logs error |
//! | `#[cfg(test)]` code (55 unwraps) | **test-only** | Panics are appropriate in tests |
// Suppressions narrowed: only keep what's needed for conditional compilation
#![allow(unused_imports, unused_variables, unreachable_code, clippy::empty_loop)]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::runtime::cancel::CancellationToken;
use crate::runtime::channel;
use bytes::{Bytes, BytesMut};
use tracing::{error, info, warn};

use crate::error::{AofError, MoonError};
use crate::framevec;
use crate::persistence::replay::CommandReplayEngine;
use crate::protocol::{Frame, ParseConfig, parse, serialize};
use crate::storage::compact_key::CompactKey;
use crate::storage::compact_value::RedisValueRef;
use crate::storage::db::Database;
use crate::storage::entry::{Entry, current_time_ms};
/// Type alias for the per-database RwLock container.
type SharedDatabases = Arc<Vec<parking_lot::RwLock<Database>>>;

/// Canonical AOF fsync failure error string sent to the client as a
/// `Frame::Error` when `appendfsync=always` and the writer task does not
/// confirm durability before the response, or when the AOF writer failed a
/// write or is gone ([`AofAck::WriteFailed`] / [`AofAck::FsyncFailed`]).
///
/// NOT for a writer that is merely backlogged ([`AofAck::ChannelFull`]):
/// that refusal answers [`AOF_BACKLOG_ERR`] — no fsync ran or failed
/// (moon#1272). Map a refused append with [`append_refusal_reply`].
///
/// All handler variants (handler_single, handler_monoio, handler_sharded)
/// MUST use this constant so operators see a consistent error regardless of
/// which connection path handles the request.
///
/// Redis convention: errors begin with a single-word code (`ERR` for generic
/// failures) followed by a space and a human-readable message.
pub const AOF_FSYNC_ERR: &[u8] = b"ERR AOF fsync failed; write not durable";

/// High bit of the per-entry LSN reserved for `OrderedAcrossShards`
/// (RFC § 2 Rule 2). When set on a per-shard AOF entry, recovery treats
/// the entry as participating in a cross-shard atomic operation and
/// buffers it for the cross-shard merge replay after per-shard replay
/// completes.
///
/// Practical LSN ceilings (even at 10 M writes/s sustained for a century)
/// sit near 2^58, so reserving bit 63 has no observable effect on normal
/// writes — the bit is always 0 in entries written by `try_send_append`.
/// Only `try_send_append_ordered` sets it.
pub const ORDERED_LSN_FLAG: u64 = 1u64 << 63;

/// Outcome reported by the writer task back to an `AppendSync` caller
/// once the rendezvous completes.
///
/// `Synced` is sent AFTER `sync_data()` returns successfully — the
/// caller may safely `+OK` the client. `WriteFailed`/`FsyncFailed`
/// surface the failure mode so the caller can return a specific error
/// frame; either way, durability was NOT achieved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AofAck {
    /// Bytes were written and fsynced. Durability guaranteed.
    Synced,
    /// `write_all()` returned an error. The entry may be partially on
    /// disk; recovery handles partial-payload truncation as crash EOF.
    WriteFailed,
    /// `write_all()` succeeded but `sync_data()` returned an error. The
    /// entry is in the kernel buffer but NOT on durable storage.
    FsyncFailed,
    /// The writer channel was full at the time of the send — the entry
    /// was **not** enqueued. This is a backpressure signal: the writer
    /// is unable to keep up with the current write rate (or a rewrite
    /// fold's overflow buffer is at its cap). Callers MUST NOT ack the
    /// write; they answer [`AOF_BACKLOG_ERR`] (via [`append_refusal_reply`]),
    /// never the fsync-failure text — no fsync ran (moon#1272).
    ChannelFull,
}

/// Global counter incremented each time an AOF `AppendSync` (or fire-and-
/// forget `Append`) is dropped because the writer channel was at capacity.
///
/// Exposed under `# Persistence` in the INFO command as
/// `aof_backpressure_dropped`. A persistently non-zero value indicates the
/// writer is a bottleneck and the operator should investigate disk I/O or
/// switch to `appendfsync=everysec`.
pub static AOF_BACKPRESSURE_DROPPED: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Routed write legs that had to wait, before applying anything, for their
/// shard's AOF writer to make room (moon#769): each one parked at the head of
/// its producer's SPSC ring at least once, while the shard kept serving
/// everything else. Exposed in INFO as `aof_backpressure_stalls`. Non-zero
/// means the writer's channel ran within the admission headroom of full,
/// usually behind a slow fsync.
pub static AOF_BACKPRESSURE_STALLS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Commands refused WITHOUT being applied because their shard's AOF writer
/// could not take their records within the routed admission wait
/// (`--aof-fsync-timeout-ms`, capped; moon#769).
/// Exposed in INFO as `aof_backpressure_refused`. Nothing is lost when this
/// is counted: the refused commands never ran.
pub static AOF_BACKPRESSURE_REFUSED: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Total everysec deadline-fsync failures across all AOF writers (both
/// runtimes, both layouts). Monotonic; exposed as `aof_fsync_failures`.
pub static AOF_FSYNC_FAILURES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Per-writer "most recent everysec deadline fsync FAILED" bits (bit =
/// `min(writer_idx, 63)`; TopLevel layout uses writer 0, PerShard uses the
/// shard index). Surfaced as `aof_last_fsync_status:ok|err` in INFO
/// (Redis's `aof_last_write_status` analogue): the status reads "err" while
/// ANY writer's latest fsync failed. Per-writer bits — not one global bool —
/// because with N per-shard writers a healthy shard's success within ~1s
/// would otherwise mask a failing shard's hole (deep-review P2). Kernel
/// semantics make a *retry* of a failed fsync succeed trivially while the
/// failed window's pages are already gone (fsyncgate), so each writer's bit
/// clears only when a successful fsync covers a successful write batch that
/// THAT writer issued after it learned of the failure — a retry with nothing
/// new written leaves it set (`fsync_agent::EverysecSync`'s heal rule, R1
/// review finding 7). Operators must treat any "err" observation as "an AOF
/// has a hole".
pub static AOF_FSYNC_ERR_WRITERS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// True while every AOF writer's most recent everysec deadline fsync
/// succeeded (the INFO `aof_last_fsync_status` predicate).
pub fn aof_last_fsync_ok() -> bool {
    AOF_FSYNC_ERR_WRITERS.load(std::sync::atomic::Ordering::Relaxed) == 0
}

/// Record the outcome of an everysec deadline fsync attempt on `writer_idx`
/// (0 for the TopLevel writer, shard index for PerShard writers). Failure
/// bumps [`AOF_FSYNC_FAILURES`] and sets the writer's bit in
/// [`AOF_FSYNC_ERR_WRITERS`]; success clears only that writer's bit (the
/// counter keeps the history).
pub fn record_everysec_fsync_result(writer_idx: usize, ok: bool) {
    use std::sync::atomic::Ordering;
    let bit = 1u64 << writer_idx.min(63);
    if ok {
        AOF_FSYNC_ERR_WRITERS.fetch_and(!bit, Ordering::Relaxed);
    } else {
        AOF_FSYNC_FAILURES.fetch_add(1, Ordering::Relaxed);
        AOF_FSYNC_ERR_WRITERS.fetch_or(bit, Ordering::Relaxed);
    }
}

/// Number of AOF writers whose log is missing an acked append that no
/// committed rewrite has folded back in yet (#452.4, moon#1094). Each writer's
/// own state lives in its [`rewrite::RewriteOverflow`] (see
/// `RewriteOverflow::note_append_dropped` / `heal_on_commit`); this counts the
/// writers in that state, so INFO can report the AND across writers with one
/// load.
pub static AOF_WRITERS_MISSING_APPENDS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// The `aof_last_append_status` / `aof_last_write_status` predicate: `true`
/// while no writer's log is missing an acked append.
///
/// A dropped append is a hole in its writer's log, and the status reads `err`
/// from the drop on. It returns to `ok` for that writer only when a rewrite
/// COMMITS whose snapshot was taken after the writer's last drop: the new base
/// then holds the dropped write's effect. A drop at or after the snapshot is
/// missing from the new generation too, so it keeps `err`. With the PerShard
/// layout each writer heals separately, and the status is `ok` only when all
/// of them are.
///
/// Redis resets `aof_last_write_status` on the next successful write (and when
/// a rewrite reopens the incr), because a failed write there keeps its data
/// in `aof_buf` and retries it: `err` means "not written yet". Moon drops the
/// record instead, so "not missing any more" can only mean a committed fold
/// that postdates the drop.
#[inline]
pub fn aof_last_append_ok() -> bool {
    AOF_WRITERS_MISSING_APPENDS.load(std::sync::atomic::Ordering::Acquire) == 0
        && !aof_write_fault_active()
}

/// Whether the last AOF rewrite (`BGREWRITEAOF`, or the #433 auto-rewrite)
/// completed. Surfaces as INFO `aof_last_bgrewrite_status` — the field an
/// operator reads after a disk incident to learn whether the rewrite that was
/// supposed to reclaim the backlog actually finished.
///
/// `true` before any rewrite has run: Redis reports `ok` on a fresh instance
/// too, and reporting `err` for "never attempted" would page someone for a
/// rewrite that was never asked for. Set on every rewrite completion, both
/// directions — a later success clears an earlier failure (unlike
/// [`aof_last_append_ok`], which only a fold postdating the drop can clear).
pub static AOF_REWRITE_LAST_OK: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(true);

/// Reason-DELs (eviction/expiry) dropped at the writer channel (#452.4).
/// Strictly worse than a dropped client write: replay RESURRECTS a key the
/// server told clients was gone. Kept as a dedicated counter so a non-zero
/// value can be alerted on independently of generic backpressure drops.
pub static AOF_REASON_DEL_DROPPED: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Record `n` acked appends dropped on the writer that owns `overflow`: bumps
/// [`AOF_BACKPRESSURE_DROPPED`] and marks that writer's log as missing an
/// append ([`aof_last_append_ok`] reads `err`). Every drop site MUST go
/// through this helper so the status can never miss a loss.
#[inline]
pub fn record_append_dropped(overflow: &rewrite::RewriteOverflow, n: u64) {
    AOF_BACKPRESSURE_DROPPED.fetch_add(n, std::sync::atomic::Ordering::Relaxed);
    overflow.note_append_dropped();
}

/// Bound for the SPSC-drain path's blocking AOF backpressure
/// ([`AofWriterPool::send_append_bounded_blocking`]). Sized to cover the
/// writer draining one group-commit batch (≤1024 msgs / 8 MiB buffered
/// write, no fsync under everysec — low single-digit ms on a healthy disk)
/// while keeping the worst-case shard event-loop stall small. Reached only
/// when the writer channel (10k slots) is completely full.
pub const AOF_SPSC_BACKPRESSURE_BOUND: std::time::Duration = std::time::Duration::from_millis(5);

/// Backpressure bound for reason-DELs (eviction/expiry — #452.4). 100× the
/// generic SPSC bound: a dropped reason-DEL makes restart replay resurrect
/// data clients were told is gone, so we trade a longer worst-case shard
/// stall (only reachable when the writer is >10k appends behind) for a much
/// smaller loss window. NOT unbounded: a dead writer must not hang the
/// shard, and a deferred-retry queue would reorder DEL-after-SET on replay —
/// beyond this bound the drop is counted in [`AOF_REASON_DEL_DROPPED`] and
/// reported by [`aof_last_append_ok`], never silent.
pub const AOF_REASON_DEL_BACKPRESSURE_BOUND: std::time::Duration =
    std::time::Duration::from_millis(500);

/// Result of awaiting an `AppendSync` ack under a bounded timeout (F2).
///
/// Distinguishes the three terminal states the `Always` durability path
/// can reach so the caller can map each to the correct client-facing
/// outcome:
/// - `Ack(_)`        — the writer reported back; inspect the `AofAck`.
/// - `Disconnected`  — the writer task is gone / channel dropped (no ack
///   will ever arrive). Treated as `WriteFailed`.
/// - `TimedOut`      — the fsync did not confirm within the configured
///   bound. Durability is unconfirmed; treated as `FsyncFailed`. The
///   entry may still reach disk later, so the caller must NOT report
///   success but also must not assume the write was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AckOutcome {
    Ack(AofAck),
    Disconnected,
    TimedOut,
}

/// AOF fsync policy controlling when data is flushed to disk.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum FsyncPolicy {
    /// Fsync after every write command (safest, slowest).
    Always,
    /// Fsync once per second in the background (good balance).
    EverySec,
    /// Let the OS decide when to flush (fastest, least safe).
    No,
}

impl FsyncPolicy {
    /// Parse a policy string (as from config). Defaults to EverySec for unknown values.
    pub fn from_str(s: &str) -> Self {
        match s {
            "always" => FsyncPolicy::Always,
            "no" => FsyncPolicy::No,
            _ => FsyncPolicy::EverySec,
        }
    }
}

/// Which fold generation a record's mutation belongs to (#455).
///
/// Every AOF writer has a fold epoch that the rewrite fold advances at its
/// snapshot instant, under the same exclusion that makes the snapshot exact
/// (the shard's `AofFold` handler, or every db write guard). A record carries
/// the epoch read in the SAME synchronous section as the mutation it logs:
///
/// - `epoch < snapshot epoch`: the mutation happened before the snapshot, so
///   its effect is in the new base.
/// - `epoch >= snapshot epoch`: it happened after, so the record belongs in
///   the new incr.
///
/// The fold used to split records by *position* only (the channel length and
/// the overflow buffer length at the snapshot). That assumes enqueue is atomic
/// with the mutation. It is not when a producer parks between the two (full
/// channel), or when an await separates a mutation from its enqueue (EXEC with
/// a connection intercept, the local half of a broadcast FLUSH). Such a record
/// reached the writer after the cut, was written into the new incr, and
/// replayed on top of a base that already held its effect. Non-idempotent
/// commands (INCR, APPEND, LPUSH) then double-applied after a restart.
///
/// Once a fold's new generation is the committed one, the writer drops every
/// non-empty record stamped below that snapshot epoch (its "floor"). An
/// aborted fold leaves the floor where it was, because the old base predates
/// everything. The stamp lives only in memory and is never written to disk.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FoldEpoch(pub u64);

impl FoldEpoch {
    /// The epoch every writer starts in, before its first fold. A record
    /// stamped with it is never below any writer's floor until a fold
    /// takes effect.
    pub const INITIAL: FoldEpoch = FoldEpoch(0);

    /// `true` when a record stamped `self` is already in the base of the
    /// generation whose snapshot epoch is `floor`.
    #[inline]
    pub fn folded_below(self, floor: FoldEpoch) -> bool {
        self < floor
    }
}

/// Messages sent to the AOF writer task via mpsc channel.
pub enum AofMessage {
    /// Append serialized RESP command bytes to the AOF file, tagged with the
    /// LSN that was issued for this write (`ReplicationState::issue_lsn`).
    ///
    /// `lsn` semantics by writer task:
    /// - **TopLevel** (`aof_writer_task`): `lsn` is **ignored**; the legacy
    ///   v1 disk format is plain RESP bytes with no per-entry framing.
    /// - **PerShard** (`per_shard_aof_writer_task`): `lsn` is **written** as
    ///   a u64 header per RFC § 2 Rule 1. Disk format per entry:
    ///   `[u64 lsn LE][u32 len LE][RESP bytes of length len]`.
    ///   Recovery reads `(lsn, cmd)` pairs and merges cross-shard
    ///   `OrderedAcrossShards` writes by LSN (RFC § 2 Rule 2).
    ///
    /// Construction sites that issue a real LSN call
    /// `ReplicationState::issue_lsn(shard_id, bytes.len() as u64)` and pass
    /// the returned value. Sites with no replication state available pass 0
    /// (TopLevel ignores it; PerShard treats 0 as "no ordering hint").
    ///
    /// `db` is the database index the command EXECUTED in (task #35 — AOF
    /// db-aware writer). The writer tracks a running `last_db` and, before
    /// writing a non-empty record whose `db` differs, first writes a
    /// `SELECT <db>` record (see [`serialize_select_record`]) so recovery
    /// replays every record into the db it was actually written in — client
    /// `SELECT` commands are connection-state only and are never persisted
    /// (see `metadata::is_persisted_write`). A zero-length payload (the
    /// `fsync_barrier` H1-BARRIER) never triggers or observes a db switch.
    ///
    /// `epoch` is the writer's [`FoldEpoch`] read in the same synchronous
    /// section as the mutation this record logs (#455) — never on disk.
    ///
    /// `clock_ms` is the shard's cached clock read in that same section
    /// ([`AppendStamp`], moon#1283) — the clock the command judged expiry
    /// with. Not on disk as a field: the writer emits a `MOON.TS <clock_ms>`
    /// record before this one whenever it differs from the last stamp in the
    /// stream ([`RecordCtx`]). 0 = unknown (no stamp).
    ///
    /// `txn` is the cross-store transaction the record belongs to
    /// ([`AppendStamp::txn`], moon#1300): 0 for every record outside a `TXN`.
    /// Not on disk as a field either: the writer emits `MOON.TXN BEGIN|PAUSE`
    /// before a record whose transaction differs from the stream's
    /// ([`RecordCtx`]); `id | TXN_END_FLAG` marks the transaction's END
    /// record.
    Append {
        lsn: u64,
        db: usize,
        bytes: Bytes,
        epoch: FoldEpoch,
        clock_ms: u64,
        txn: u64,
    },
    /// Append + fsync + ack rendezvous (RFC § 4 — Fix 2 for the H1
    /// data-loss vector exposed by `appendfsync=always`).
    ///
    /// Same encoding as [`AofMessage::Append`], but the writer task ALWAYS
    /// fsyncs after writing the payload and signals `ack` ONCE the
    /// `sync_data()` syscall returns. The caller is expected to await
    /// `ack` before responding `+OK` to the client so the durability
    /// contract of `appendfsync=always` is honoured end-to-end.
    ///
    /// Failure semantics: on write or fsync error the writer drops `ack`
    /// without sending — the caller's `OneshotReceiver` resolves with
    /// `RecvError`, which it must treat as a hard failure (return an
    /// error frame to the client, do NOT silently +OK).
    ///
    /// Production callers: none in step 7 — this commit ships the
    /// mechanism plus tests. Per-handler integration (which sites use
    /// AppendSync vs Append) is wired in step 9 before lifting the
    /// `--unsafe-multishard-aof` gate.
    ///
    /// `epoch`, `clock_ms`: see [`AofMessage::Append`]. A zero-length
    /// barrier is never folded away — it logs no mutation, it only waits for
    /// the fsync — and never emits a stamp.
    AppendSync {
        lsn: u64,
        db: usize,
        bytes: Bytes,
        ack: crate::runtime::channel::OneshotSender<AofAck>,
        epoch: FoldEpoch,
        clock_ms: u64,
        txn: u64,
    },
    /// Trigger a full AOF rewrite (compaction) using current database state.
    /// The [`rewrite::RewriteOverflow`] is this writer's rewrite-window spill
    /// buffer (issue #452.1): armed by the writer around the fold, fed by the
    /// pool's producers when the append channel saturates mid-fold.
    Rewrite(SharedDatabases, Arc<rewrite::RewriteOverflow>),
    /// Trigger AOF rewrite in sharded mode (all shards' databases).
    /// Overflow semantics identical to [`AofMessage::Rewrite`].
    RewriteSharded(
        Arc<crate::shard::shared_databases::ShardDatabases>,
        Arc<rewrite::RewriteOverflow>,
    ),
    /// [F6] Trigger a per-shard AOF rewrite (compaction) in the PerShard
    /// layout. Sent to EVERY per-shard writer at once. Each writer folds its
    /// own shard (drain → AofFold SPSC → snapshot → write new base+incr at
    /// the coordinator's `new_seq` → reopen), then decrements the shared
    /// `PerShardRewriteCoord`; the last writer commits the manifest once
    /// (single seq flip) and prunes the old generation. The synchronized seq
    /// + single commit are what make multi-shard BGREWRITEAOF crash-safe.
    ///
    /// `fold_producer` / `fold_notifier` are per-shard SPSC handles used for
    /// the C4 cooperative snapshot (ShardMessage::AofFold).  Each writer
    /// receives the producer/notifier for ITS own shard only.
    RewritePerShard {
        shard_dbs: Arc<crate::shard::shared_databases::ShardDatabases>,
        coord: Arc<PerShardRewriteCoord>,
        /// SPSC producer into this shard's event-loop ring buffer.
        /// Wrapped in `Mutex` so the AOF writer thread (not the shard thread)
        /// can push the AofFold message safely.
        fold_producer:
            Arc<parking_lot::Mutex<ringbuf::HeapProd<crate::shard::dispatch::ShardMessage>>>,
        /// Notifier that wakes the shard event loop after an SPSC push.
        fold_notifier: Arc<crate::runtime::channel::Notify>,
        /// Rewrite-window spill buffer for THIS shard (issue #452.1) — armed
        /// by the writer around the fold, fed by the pool's producers when
        /// the append channel saturates mid-fold, drained by the writer into
        /// the committed incr immediately after the fold.
        overflow: Arc<rewrite::RewriteOverflow>,
    },
    /// Shut down the AOF writer task gracefully.
    Shutdown,
}

/// Coordinator shared by all per-shard writers participating in one
/// BGREWRITEAOF fan-out (F6).
///
/// Crash-safety contract (mirrors `AofManifest::advance` ordering, but
/// distributed across N writer threads):
///
/// 1. Each writer writes its new base+incr at `new_seq` via
///    `manifest.advance_shard(shard_id, new_seq, rdb)` — which does NOT bump
///    `manifest.seq` or rewrite the manifest. So until the final commit, the
///    on-disk manifest still resolves to `old_seq`; a crash here recovers the
///    intact old generation (no loss, no double-apply).
/// 2. The LAST writer to finish (countdown reaches zero) performs the single
///    durable commit: `manifest.seq = new_seq; write_manifest()`. This is the
///    atomic point at which recovery flips to the new generation.
/// 3. Only AFTER the commit are the old-generation files pruned.
///
/// The manifest is shared via `Arc<Mutex<..>>` and locked ONLY for the brief,
/// await-free `advance_shard` and final-commit critical sections — never held
/// across a blocking disk write of the base RDB (that happens before the lock)
/// nor across `.await`.
pub struct PerShardRewriteCoord {
    /// Writers still to finish. Starts at the shard count; the writer that
    /// decrements it to zero performs the commit + prune.
    remaining: std::sync::atomic::AtomicUsize,
    /// Shared manifest, loaded fresh from disk by the BGREWRITEAOF handler at
    /// rewrite time (normal appends never touch the manifest, and BGREWRITEAOF
    /// is CAS-serialized, so a fresh load is the authoritative current state).
    manifest: Arc<parking_lot::Mutex<crate::persistence::aof_manifest::AofManifest>>,
    /// The generation every writer advances to. Computed once = old_seq + 1.
    new_seq: u64,
    /// The generation being retired; pruned only after the commit.
    old_seq: u64,
    /// Number of shards participating (= initial `remaining`).
    n_shards: usize,
    /// Set by any shard whose fold fails. The final writer checks this and
    /// ABORTS the commit if set — committing `new_seq` while a shard never
    /// wrote its new base would make recovery look for a missing base and
    /// refuse to start. On abort the old generation (`old_seq`) stays the
    /// committed state for all shards (crash-safe).
    failed: std::sync::atomic::AtomicBool,
    /// Each folded shard's "a write to the new incr failed" flag: shards go
    /// on writing while the others fold, so the commit checks them last
    /// (`lane::fold_tee`).
    new_incr_failed: parking_lot::Mutex<Vec<Arc<std::sync::atomic::AtomicBool>>>,
    /// The committed generation, published exactly once by the terminal writer
    /// (`new_seq` on success, `old_seq` on abort/commit-failure). Every folded
    /// writer blocks on this in `await_outcome` after `shard_done` so it can
    /// reopen its append file onto the COMMITTED generation before resuming
    /// appends — without this barrier a writer that reopened onto `new_seq` in
    /// phase 6 keeps appending there after an abort, into a generation recovery
    /// ignores (silent data loss; the old "RESTART recommended" hazard).
    outcome: parking_lot::Mutex<Option<u64>>,
    outcome_cv: parking_lot::Condvar,
    /// The BGREWRITEAOF in-progress flag this rewrite holds:
    /// [`crate::command::persistence::AOF_REWRITE_IN_PROGRESS`] in
    /// production; a test-local flag in unit tests so parallel tests that
    /// build coordinators never observe each other's flag.
    in_progress: &'static std::sync::atomic::AtomicBool,
}

impl PerShardRewriteCoord {
    /// Construct a coordinator for an `n_shards`-way rewrite advancing the
    /// shared `manifest` from its current seq to `current_seq + 1`.
    pub fn new(
        manifest: Arc<parking_lot::Mutex<crate::persistence::aof_manifest::AofManifest>>,
        current_seq: u64,
        n_shards: usize,
    ) -> Arc<Self> {
        Self::with_in_progress_flag(
            manifest,
            current_seq,
            n_shards,
            &crate::command::persistence::AOF_REWRITE_IN_PROGRESS,
        )
    }

    /// [`new`](Self::new) holding `in_progress` instead of the global
    /// BGREWRITEAOF flag (test seam — see the field doc).
    pub(crate) fn with_in_progress_flag(
        manifest: Arc<parking_lot::Mutex<crate::persistence::aof_manifest::AofManifest>>,
        current_seq: u64,
        n_shards: usize,
        in_progress: &'static std::sync::atomic::AtomicBool,
    ) -> Arc<Self> {
        Arc::new(Self {
            remaining: std::sync::atomic::AtomicUsize::new(n_shards),
            manifest,
            new_seq: current_seq + 1,
            old_seq: current_seq,
            n_shards,
            failed: std::sync::atomic::AtomicBool::new(false),
            new_incr_failed: parking_lot::Mutex::new(Vec::new()),
            outcome: parking_lot::Mutex::new(None),
            outcome_cv: parking_lot::Condvar::new(),
            in_progress,
        })
    }

    /// Publish the committed generation to every writer blocked in
    /// `await_outcome`. Called exactly once, by the terminal `shard_done`.
    #[inline]
    fn publish_outcome(&self, committed_seq: u64) {
        let mut slot = self.outcome.lock();
        *slot = Some(committed_seq);
        self.outcome_cv.notify_all();
    }

    /// Block until the terminal writer publishes the committed generation, then
    /// return it (`new_seq` on success, `old_seq` on abort/commit-failure). Each
    /// folded writer calls this AFTER `shard_done` so it can reopen its append
    /// file onto the committed generation. Safe against missed wake-ups: the
    /// outcome is set under the same lock the condvar waits on, so a writer that
    /// arrives after the publish observes `Some` and skips the wait.
    ///
    /// Deadlock-free: all `n_shards` writers call `shard_done` exactly once
    /// (success via phase 7, fold-error/send-failure via the caller), so the
    /// countdown always reaches zero and the terminal branch always publishes.
    /// Each per-shard writer runs on its own dedicated OS thread, so blocking
    /// one here never starves the thread that must publish.
    #[must_use]
    fn await_outcome(&self) -> u64 {
        let mut slot = self.outcome.lock();
        while slot.is_none() {
            self.outcome_cv.wait(&mut slot);
        }
        slot.expect("outcome is Some after the wait loop")
    }

    /// The generation writers advance to.
    #[inline]
    pub fn new_seq(&self) -> u64 {
        self.new_seq
    }

    /// Mark the whole rewrite as failed (called by a shard whose fold errored).
    /// The final writer will abort the commit, leaving `old_seq` authoritative.
    #[inline]
    pub fn mark_failed(&self) {
        self.failed
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// A shard that folded: do not commit if `failed` is set by then.
    pub(crate) fn watch_new_incr(&self, failed: Arc<std::sync::atomic::AtomicBool>) {
        self.new_incr_failed.lock().push(failed);
    }

    /// Called by each writer AFTER it has durably written its new base+incr at
    /// `new_seq` and reopened its append file. Decrements the countdown; the
    /// final caller commits the manifest (single seq flip) and prunes the old
    /// generation. The in-progress flag is NOT cleared here: it is released
    /// when the last writer drops the coordinator (see the `Drop` impl).
    ///
    /// Crash-safety: the commit (`write_manifest`) is the atomic flip point;
    /// pruning runs strictly after it, so a crash mid-prune only orphans
    /// already-superseded files (recovery uses `new_seq`).
    pub fn shard_done(&self) {
        use std::sync::atomic::Ordering;
        // AcqRel: the decrement-to-zero must observe all prior writers'
        // advance_shard manifest mutations before committing.
        if self.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
            // Abort if any shard failed to fold: committing new_seq while a
            // shard lacks its new base would break recovery. Keep old_seq.
            let incomplete = self
                .new_incr_failed
                .lock()
                .iter()
                .any(|f| f.load(Ordering::Acquire));
            if incomplete || self.failed.load(Ordering::Acquire) {
                let m = self.manifest.lock();
                // Best-effort: prune the orphaned new-seq files written by the
                // shards that DID fold, so they don't linger.
                for sid in 0..self.n_shards {
                    m.prune_shard_files(sid as u16, self.new_seq);
                }
                drop(m);
                error!(
                    "F6 per-shard rewrite ABORTED: a shard failed to fold; seq stays {}. \
                     Old generation remains authoritative (crash-safe). Folded writers \
                     roll their append files back to the old generation at the \
                     barrier — no restart required.",
                    self.old_seq
                );
                // Publish BEFORE clearing the in-progress flag so every blocked
                // writer wakes and reopens onto the (still-authoritative) old gen.
                self.publish_outcome(self.old_seq);
                AOF_REWRITE_LAST_OK.store(false, Ordering::SeqCst);
                return;
            }
            let mut m = self.manifest.lock();
            m.seq = self.new_seq;
            if let Err(e) = m.write_manifest() {
                error!(
                    "F6 per-shard rewrite: final manifest commit (seq {}) failed: {}. \
                     Old generation remains authoritative; rewrite did not take effect.",
                    self.new_seq, e
                );
                // Do NOT prune — old generation is still the committed state.
                drop(m);
                // Commit failed: old_seq is still authoritative, so folded
                // writers must roll back to it (their phase-6 reopen targeted
                // new_seq, which never committed).
                self.publish_outcome(self.old_seq);
                AOF_REWRITE_LAST_OK.store(false, Ordering::SeqCst);
                return;
            }
            // Deep-review D1/D4: prune the old generation ONLY once (a) every
            // manifest-sync agent's pending deferred ShardManifest commit is
            // durable — the old incr is the AOF-replay backstop for exactly
            // those spill placements — and (b) the manifest flip's dirent is
            // durable (a crash booting the OLD manifest against pruned files
            // replays as a silent fresh init and orphan-sweeps the NEW
            // generation). On either failure keep both generations: costs
            // disk, never data.
            let safe_to_prune = match crate::persistence::manifest_sync::flush_all_agents() {
                Ok(()) => {
                    let dirent_durable = m
                        .manifest_path()
                        .parent()
                        .map(crate::persistence::fsync::fsync_directory)
                        .transpose();
                    match dirent_durable {
                        Ok(_) => true,
                        Err(e) => {
                            error!(
                                "F6 rewrite: manifest dirent not durable ({}); keeping old \
                                 generation seq {} on disk",
                                e, self.old_seq
                            );
                            false
                        }
                    }
                }
                Err(e) => {
                    error!(
                        "F6 rewrite: manifest-sync barrier failed ({}); keeping old \
                         generation seq {} on disk as the durability backstop",
                        e, self.old_seq
                    );
                    false
                }
            };
            if safe_to_prune {
                for sid in 0..self.n_shards {
                    m.prune_shard_files(sid as u16, self.old_seq);
                }
            }
            drop(m);
            info!(
                "F6 per-shard rewrite complete: committed seq {} across {} shards{}",
                self.new_seq,
                self.n_shards,
                if safe_to_prune {
                    format!(", pruned seq {}", self.old_seq)
                } else {
                    format!(" (old seq {} retained)", self.old_seq)
                }
            );
            // Success: new_seq is committed. Folded writers already reopened onto
            // new_seq in phase 6, so the barrier is a no-op for them — but it must
            // still unblock them.
            self.publish_outcome(self.new_seq);
            AOF_REWRITE_LAST_OK.store(true, Ordering::SeqCst);
        }
    }
}

/// Releases the BGREWRITEAOF in-progress flag when the LAST participant lets
/// go of the rewrite (moon#1158).
///
/// Every writer holds its `RewritePerShard` — and so an `Arc` of this
/// coordinator — until it has finished the post-fold overflow drain and is
/// back in its recv loop. Releasing the flag at the terminal `shard_done`
/// (the old behaviour) let the next rewrite be dispatched while a writer was
/// still inside `RewriteOverflow::finish_*`, which can take seconds on a real
/// disk; the drain consumed that request, its countdown never closed, the
/// flag stayed set forever and the incr AOF grew until the disk filled.
/// Tying the release to the last `Arc` makes it unconditional on every exit
/// — commit, abort, fan-out failure, a writer thread unwinding — and keeps
/// the invariant a TopLevel writer already has: a rewrite request only ever
/// reaches a writer that is in its recv loop.
impl Drop for PerShardRewriteCoord {
    fn drop(&mut self) {
        self.in_progress
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Panic-safety guard for a per-shard fold's `shard_done` obligation.
///
/// The `await_outcome` barrier in `do_rewrite_per_shard` turns "every shard
/// calls `shard_done` exactly once" from a tidiness rule into a LIVENESS
/// requirement: any folded writer that decrements then blocks in `await_outcome`
/// hangs forever if some other shard never decrements. The one path that would
/// skip `shard_done` is a panic mid-fold (e.g. `save_snapshot_to_bytes`
/// OOM-unwinding — issue #138), which under `panic = "unwind"` would otherwise
/// hang every healthy shard's AOF writer thread.
///
/// This guard makes the decrement unconditional. The fold creates it on entry
/// and calls [`complete`](Self::complete) on the success path (clean
/// `shard_done`). On ANY other exit — `?` error or panic unwind — `Drop` fires
/// `mark_failed` + `shard_done`, so the countdown still reaches zero, the
/// terminal writer publishes `old_seq`, and every barrier waiter wakes and rolls
/// back. Because the guard owns the decrement for ALL exits, callers MUST NOT
/// call `shard_done` again after invoking `do_rewrite_per_shard`.
struct ShardDoneGuard<'a> {
    coord: &'a PerShardRewriteCoord,
    done: bool,
}

impl<'a> ShardDoneGuard<'a> {
    #[inline]
    fn new(coord: &'a PerShardRewriteCoord) -> Self {
        Self { coord, done: false }
    }

    /// Success-path completion: a single clean `shard_done` (no `mark_failed`).
    /// Consumes the guard so the subsequent `Drop` is a no-op.
    #[inline]
    fn complete(mut self) {
        self.done = true;
        self.coord.shard_done();
    }
}

impl Drop for ShardDoneGuard<'_> {
    fn drop(&mut self) {
        if !self.done {
            // Unwind or early-error before completion: abort the rewrite (keep
            // old_seq) and still decrement so the barrier releases every waiter.
            self.coord.mark_failed();
            self.coord.shard_done();
        }
    }
}

/// Reasons a pool send may be refused without queueing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AofPoolSendError {
    /// `Rewrite`/`RewriteSharded` sent to a `PerShard` pool. BGREWRITEAOF must
    /// be issued per shard in the per-shard layout; the legacy single-writer
    /// rewrite path is not applicable.
    RewriteUnsupportedInPerShard,
    /// Underlying channel send failed (writer task dead or channel full).
    SendFailed,
}

/// Bundle of per-shard AOF writer senders.
///
/// The pool keeps the call-site API uniform regardless of layout:
/// - **TopLevel** (legacy v1, single-shard, also used for `--shards 1` v2):
///   exactly one writer thread; every `sender(shard_id)` returns the same
///   sender so all shards multiplex onto one file.
/// - **PerShard** (v2 multi-shard): one writer per shard; `sender(shard_id)`
///   returns the writer that owns `appendonlydir/shard-{shard_id}/`.
///
/// Step 2a is additive — this type is defined here but no call site is wired
/// to it yet. Step 2c performs the type plumbing in `conn_state` and
/// `conn/core`; steps 2d/2e/2f update the call sites and spawn paths.
/// Default bound for the `appendfsync=always` fsync-ack await. Mirrors the
/// `--aof-fsync-timeout-ms` config default; used by constructors that don't
/// take an explicit timeout (non-production / test helpers).
pub const DEFAULT_AOF_FSYNC_TIMEOUT: Duration = Duration::from_millis(2000);

// ── Submodule decomposition (refactor: aof.rs 4379 lines -> directory module) ──
// Codec (serialize_command/replay_aof) stays in this parent so children reach it
// via `use super::*`. AofWriterPool, writer tasks, and rewrite paths move out.
/// #433 — automatic AOF rewrite monitor (Redis `auto-aof-rewrite-*` parity)
/// plus the INFO-persistence size/enabled statics (#432).
pub mod auto_rewrite;
/// Exactly-sized, allocation-lean record encoding (moon#1187).
mod encode;
/// The legacy single-file AOF's name and its unreadable-file refusal (R2b
/// round 2).
pub mod flat_file;
/// Streamed base image for the rewrite fold (moon#1185).
pub mod fold_stream;
/// An AOF fold while a `TXN` is open: re-opening its block (moon#1300).
pub(crate) mod fold_txn;
/// A fresh single-file generation carries the keyspace it was opened over
/// (R2b review P1).
pub mod fresh_generation;
/// The everysec fsync agent: the once-per-second fsync off the writer's
/// loop (moon#1266).
mod fsync_agent;
/// The writer <-> fsync-agent hand-off state (loom-modeled, moon#1266).
mod fsync_handoff;
/// Group-commit batching seam (coalesce concurrent pending writes into one fsync
/// under `appendfsync=always`). `pub` so the §4 red suite can pin the pure seam.
pub mod group_commit;
/// moon#1266 1A: the shard thread writes its own AOF records before its
/// replies leave (the per-writer lane and its flush points).
pub mod lane;
/// The lane's hand-over state machine (loom-modeled).
mod lane_protocol;
pub mod layout_guard;
/// The tokio TopLevel writer's per-path open gate (R2b review P1, N5).
pub mod open_gate;
mod pool;
/// The writer's running record context (db + `MOON.TS` clock), moon#1283.
mod record_ctx;
mod refusal;
// moon#1266 R2b-2 F2: a reply whose record went to a held lane after its policy read.
pub mod held_reply;
// R2b-3 P1: several fsync barriers sent first, awaited together.
pub mod barrier_set;
// R2b-2 F3: test hook delaying the writers' start (lanes stay held).
pub mod lane_test_hook;
pub mod rewrite;
pub mod rewrite_overflow;
/// `CONFIG SET appendfsync` at runtime (R1 review, finding 8).
pub mod runtime_fsync;
pub mod torn_tail;
pub(crate) mod write_fault;
pub mod writer_stop;
mod writer_task;

pub use fsync_agent::{AOF_DELAYED_FSYNC, in_flight_fsyncs};
pub use pool::{AofWriterPool, BoundedRefusal};
pub use record_ctx::{AppendStamp, RecordCtx, TXN_END_FLAG, txn_end_record, txn_log_id};
pub(crate) use refusal::note_append_backpressure_refusal;
pub use refusal::{
    AOF_APPEND_BACKPRESSURE_REFUSALS, AOF_BACKLOG_ERR, AOF_BARRIER_BACKLOG_ERR,
    append_refusal_frame, append_refusal_reply, barrier_refusal_frame, barrier_refusal_reply,
    swapdb_barrier_refusal_frame,
};
pub use rewrite::generate_rewrite_commands;
// `rewrite_aof` is defined only under the tokio runtime; gate its re-export to match.
#[cfg(feature = "runtime-tokio")]
pub use rewrite::rewrite_aof;
pub use write_fault::aof_write_fault_active;
pub use writer_task::{aof_writer_task, per_shard_aof_writer_task};
// Test-only torn-write injection hook, consumed by pool_tests; gated to match its
// definition in writer_task.rs.
#[cfg(all(test, feature = "runtime-tokio"))]
pub(crate) use writer_task::TEST_FAIL_WRITE_AT;

/// Serialize a Frame into RESP wire format bytes.
///
/// One allocation, sized from the frame's exact RESP length (moon#1187) —
/// see [`encode`].
#[inline]
pub fn serialize_command(frame: &Frame) -> Bytes {
    encode::serialize_command(frame)
}

/// Serialize a write command for the durable log **and** the replication
/// stream, rewriting relative-expiry forms to absolute deadlines first (#71a).
///
/// `EXPIRE`/`PEXPIRE` → `PEXPIREAT`, `SETEX`/`PSETEX` → `SET … PXAT`,
/// `SET … EX/PX` → `SET … PXAT`, `GETEX … EX/PX` → `PEXPIREAT` — using the
/// master's per-tick cached `current_time_ms()`, which is the exact value the
/// command handler used to compute the stored deadline (same shard thread, same
/// tick → same `TL_NOW_MS`). This makes expiry deterministic across nodes and
/// across a master restart: a replica applying the stream (or an AOF replay
/// hours later) reproduces the master's absolute expiry instant instead of
/// restarting the relative countdown at apply/replay time. Non-expiry and
/// already-absolute commands (`PEXPIREAT`, `EXPIREAT`, `EXAT`, `PXAT`,
/// `PERSIST`, past-time deletes) serialize verbatim.
pub fn serialize_command_for_log(frame: &Frame) -> Bytes {
    serialize_command_for_log_at(frame, crate::storage::entry::current_time_ms())
}

fn serialize_command_for_log_at(frame: &Frame, now_ms: u64) -> Bytes {
    // moon#1187: decide the rewrite without allocating, then serialize the
    // absolute form straight from the borrowed arguments — one exactly-sized
    // buffer per record whether or not the command was rewritten.
    match crate::replication::expire_rewrite::plan_expire_rewrite(frame, now_ms) {
        Some(plan) => encode::serialize_expire_rewrite(&plan),
        None => serialize_command(frame),
    }
}

/// Serialize a write for the durable log **and** the replication stream from
/// the command AND the reply it answered (moon#825).
///
/// This is the one entry point every propagation site that has the reply in
/// scope must use. A command whose effect is not a function of its bytes —
/// `SPOP` (RNG), `XADD key *` (clock), `EXPIRE … NX` (clock-conditioned),
/// `HEXPIRE`/`HGETEX EX` (relative field deadlines), `RESTORE` with a
/// relative TTL — is rewritten to the effect the master actually applied
/// (`replication::effect_rewrite`), then the frame-only expire rewrite runs
/// on whatever propagates verbatim. Returns the records to append, in
/// order — one for almost every command, several for a consumer-group read
/// over more than one stream (moon#1130), and NONE when the reply proves
/// nothing was written (an error, a `Null` `SPOP`, a refused `EXPIRE … NX`):
/// a no-op must reach neither plane, and an empty payload is the writer's
/// fsync-barrier marker, so the caller MUST skip the append rather than
/// append an empty record. Each record is ONE command and must be appended
/// as its own record: the framed AOF replays one command per record header.
///
/// Must run on the shard that executed the command, in the same tick: the
/// absolute deadlines are recomputed from `current_time_ms()`, which
/// `CachedClock::update` writes from the same read as `Database::now_ms`.
pub fn serialize_effect_for_log(frame: &Frame, reply: &Frame) -> EffectLog {
    use crate::replication::effect_rewrite::{Propagation, rewrite_effect_for_propagation};
    let now_ms = crate::storage::entry::current_time_ms();
    let mut out = EffectLog::new();
    if let Frame::Array(args) = frame
        && let Some(Frame::BulkString(cmd)) = args.first()
    {
        out.extend(crate::replication::expired_field::take_record(cmd));
    }
    match rewrite_effect_for_propagation(frame, reply, now_ms) {
        Propagation::Skip => {}
        Propagation::Rewritten(effect) => out.push(serialize_command(&effect)),
        Propagation::Records(records) => out.extend(records.iter().map(serialize_command)),
        Propagation::Verbatim => out.push(serialize_command_for_log_at(frame, now_ms)),
    }
    out
}

/// The log records one write propagates as ([`serialize_effect_for_log`]):
/// inline for the single record nearly every command has.
pub type EffectLog = smallvec::SmallVec<[Bytes; 1]>;

/// Serialized `SELECT <db>` RESP record for AOF db-context injection
/// (task #35). Same wire form the replay engines already execute
/// (`replay_incr_resp` / `replay_incr_framed` / `DispatchReplayEngine`).
pub fn serialize_select_record(db: usize) -> Bytes {
    let mut n = itoa::Buffer::new();
    let d = n.format(db);
    let mut buf = Vec::with_capacity(32);
    buf.extend_from_slice(b"*2\r\n$6\r\nSELECT\r\n$");
    let mut l = itoa::Buffer::new();
    buf.extend_from_slice(l.format(d.len()).as_bytes());
    buf.extend_from_slice(b"\r\n");
    buf.extend_from_slice(d.as_bytes());
    buf.extend_from_slice(b"\r\n");
    Bytes::from(buf)
}

/// Insert the synthetic records [`RecordCtx::prefix`] asks for — a
/// `MOON.TS <ms>` when a record's clock differs from the last stamp in the
/// stream (moon#1283), a `SELECT <db>` when its db differs from the writer's
/// running db (task #35) — as [`AofMessage::Append`]s (lsn=0) before it.
/// Barriers (zero-length payload) never trigger nor observe either. `ctx` is
/// updated in place so consecutive batches stay consistent across
/// writer-loop iterations.
///
/// Used by all four batch-write writer loci (TopLevel/PerShard x
/// monoio/tokio) immediately after `collect_group_commit_batch` returns —
/// the injected messages then ride the SAME write path as any other record
/// (a framed `[u64 lsn=0][u32 len]` header for the PerShard loops, raw bytes
/// for TopLevel), so no per-loop special-casing is needed. The rewrite and
/// overflow drains apply the same [`RecordCtx::prefix`] per record.
///
/// It first drops every record already folded into the committed base
/// (`floor`, see [`keep_unless_folded`]). That makes this the single place
/// where all four batch loops apply the #455 filter.
pub(crate) fn inject_record_prefixes(
    data: Vec<AofMessage>,
    floor: FoldEpoch,
    ctx: &mut RecordCtx,
) -> Vec<AofMessage> {
    // moon#1187 fast path: a batch in which every record executed in the
    // writer's current db, under the last stamped clock, and none is already
    // folded — every batch of a single-db workload within one clock tick
    // between rewrites — needs no prefix and no drop, so it is returned as
    // is instead of being copied into a fresh `Vec`. `ctx` does not move.
    let untouched = data.iter().all(|msg| match msg {
        AofMessage::Append {
            db,
            bytes,
            clock_ms,
            txn,
            ..
        }
        | AofMessage::AppendSync {
            db,
            bytes,
            clock_ms,
            txn,
            ..
        } => {
            bytes.is_empty()
                || (!ctx.needs_prefix_for(*db, *clock_ms, *txn, false) && !is_folded(msg, floor))
        }
        _ => true,
    });
    if untouched {
        return data;
    }
    let mut out = Vec::with_capacity(data.len() + 2);
    for msg in data {
        // #455: a record already folded into the committed base is dropped
        // BEFORE the context bookkeeping, so it never injects a prefix.
        let Some(msg) = keep_unless_folded(msg, floor) else {
            continue;
        };
        let (db, is_empty, epoch, clock_ms, txn) = match &msg {
            AofMessage::Append {
                db,
                bytes,
                epoch,
                clock_ms,
                txn,
                ..
            }
            | AofMessage::AppendSync {
                db,
                bytes,
                epoch,
                clock_ms,
                txn,
                ..
            } => (*db, bytes.is_empty(), *epoch, *clock_ms, *txn),
            _ => (0, true, FoldEpoch::INITIAL, 0, 0),
        };
        for bytes in ctx.prefix_for(db, clock_ms, txn, is_empty) {
            out.push(AofMessage::Append {
                lsn: 0,
                db,
                bytes,
                epoch,
                clock_ms: 0,
                txn: 0,
            });
        }
        out.push(msg);
    }
    out
}

/// Records whose mutation preceded a fold's snapshot but that reached their
/// writer only after that fold's generation took effect — dropped instead of
/// written, because the new base already holds their effect (#455). Non-zero
/// means producers were parked (or awaiting) between a mutation and its
/// enqueue across a rewrite. Each one would have double-applied on replay.
pub static AOF_REWRITE_LATE_RECORDS_FOLDED: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Whether `msg` logs a mutation that is already inside the base of the
/// generation whose snapshot epoch is `floor` (#455). Zero-length barriers
/// and control messages never are.
#[inline]
pub(crate) fn is_folded(msg: &AofMessage, floor: FoldEpoch) -> bool {
    match msg {
        AofMessage::Append { bytes, epoch, .. } | AofMessage::AppendSync { bytes, epoch, .. } => {
            !bytes.is_empty() && epoch.folded_below(floor)
        }
        _ => false,
    }
}

/// The writer-side half of the fold's exactly-once contract (#455).
///
/// `floor` is the snapshot epoch of the generation the writer is appending to
/// (`FoldEpoch::INITIAL` before any fold took effect). Returns `None` — the
/// record is consumed — when `msg` logs a mutation already inside that
/// generation's base. A consumed `AppendSync` is acked `Synced` on the spot:
/// the base that holds its effect was fsynced before the floor was raised.
/// Everything else is returned untouched: control messages, zero-length
/// barriers (they log nothing), and records at or above the floor.
pub(crate) fn keep_unless_folded(msg: AofMessage, floor: FoldEpoch) -> Option<AofMessage> {
    if !is_folded(&msg, floor) {
        return Some(msg);
    }
    AOF_REWRITE_LATE_RECORDS_FOLDED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    if let AofMessage::AppendSync { ack, .. } = msg {
        let _ = ack.send(AofAck::Synced);
    }
    None
}

/// Whether legacy best-effort skip-and-resync on mid-stream AOF corruption is
/// enabled (prod-hardening #12). Default OFF: a hard parse error stops replay
/// (keeping the valid prefix) rather than skipping forward to the next `*` and
/// risking dispatch of misaligned bytes as live commands. Operators who want
/// the old behavior opt in with `MOON_AOF_BEST_EFFORT_RESYNC=1`.
fn aof_best_effort_resync_enabled() -> bool {
    std::env::var("MOON_AOF_BEST_EFFORT_RESYNC")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("enable"))
        .unwrap_or(false)
}

/// Replay an AOF file by parsing RESP commands and dispatching them.
///
/// Returns the number of commands successfully replayed.
///
/// **Corruption recovery (#12, R2b round 3 F-B):** A clean truncated tail is
/// handled gracefully (warn + stop; [`replay_aof_at_boot`] also cuts it off
/// the file). On genuine mid-stream corruption the default is to stop and
/// return `Err` — never dispatching bytes past the corruption point (which,
/// in unframed RESP, could be a `*` inside a binary value → misaligned
/// garbage commands); a boot refuses to start on it, as redis does. Set
/// `MOON_AOF_BEST_EFFORT_RESYNC=1` to opt into the legacy skip-to-next-`*`
/// resync (loud warnings; may misapply corrupted data).
pub fn replay_aof(
    databases: &mut [Database],
    path: &Path,
    engine: &dyn CommandReplayEngine,
) -> Result<usize, MoonError> {
    let _clock = crate::persistence::replay::clock::pin_replay_clock_to_log(
        path,
        crate::persistence::replay::clock::LogFormat::Resp,
    );
    replay_aof_with_resync(databases, path, engine, aof_best_effort_resync_enabled())
}

/// [`replay_aof`] with the resync mode passed explicitly instead of read from
/// `MOON_AOF_BEST_EFFORT_RESYNC` — lets tests pin the branch deterministically
/// regardless of the ambient environment.
fn replay_aof_with_resync(
    databases: &mut [Database],
    path: &Path,
    engine: &dyn CommandReplayEngine,
    best_effort_resync: bool,
) -> Result<usize, MoonError> {
    replay_aof_reporting(databases, path, engine, best_effort_resync).map(|(n, _)| n)
}

/// [`replay_aof`] at a boot that then appends to `path` (R2b round 3 F-B):
/// a record torn by a crash at the end of the file is cut there, before
/// anything is appended behind it ([`torn_tail`]). `Err`: the boot must
/// refuse — mid-stream corruption, or a torn tail that could not be cut (the
/// file is unchanged then).
pub fn replay_aof_at_boot(
    databases: &mut [Database],
    path: &Path,
    engine: &dyn CommandReplayEngine,
) -> Result<usize, MoonError> {
    let (n, torn) = {
        let _clock = crate::persistence::replay::clock::pin_replay_clock_to_log(
            path,
            crate::persistence::replay::clock::LogFormat::Resp,
        );
        replay_aof_reporting(databases, path, engine, aof_best_effort_resync_enabled())?
    };
    if let Some(tail) = torn {
        torn_tail::cut_at_boot(path, tail).map_err(|detail| {
            MoonError::from(crate::error::AofError::TornTailCutFailed {
                offset: tail.offset,
                detail,
            })
        })?;
    }
    Ok(n)
}

/// [`replay_aof_with_resync`], also reporting a torn tail.
fn replay_aof_reporting(
    databases: &mut [Database],
    path: &Path,
    engine: &dyn CommandReplayEngine,
    best_effort_resync: bool,
) -> Result<(usize, Option<torn_tail::TornTail>), MoonError> {
    let replayed = replay_aof_records(databases, path, engine, best_effort_resync);
    // moon#1300: the end of the file — a `MOON.TXN` block a crash cut is
    // rolled back (on an error too: the engine must not carry it further).
    engine.finish_log(databases);
    replayed
}

/// The body of [`replay_aof_with_resync`]: every record of the file.
fn replay_aof_records(
    databases: &mut [Database],
    path: &Path,
    engine: &dyn CommandReplayEngine,
    best_effort_resync: bool,
) -> Result<(usize, Option<torn_tail::TornTail>), MoonError> {
    use crate::persistence::replay::chunks::{ReplayChunks, ReplayNext};
    use std::io::{Read, Seek};

    // moon#1160: the RESP part is STREAMED through a bounded buffer. The old
    // shape read the whole file and then `BytesMut::from(&data[..])` copied
    // the RESP tail again — the log held twice — and every replayed element
    // sliced that one buffer, pinning all of it after boot.
    let mut file = std::fs::File::open(path)?;
    if file.metadata()?.len() == 0 {
        return Ok((0, None));
    }
    let mut magic = [0u8; 4];
    let has_preamble = file.read_exact(&mut magic).is_ok() && &magic == b"MOON";

    // Detect RDB preamble: if the file starts with "MOON" magic, load the binary
    // RDB section first, then replay any RESP commands appended after it.
    //
    // The preamble load must not take the cold tier down with it.
    // `rdb::load_from_bytes` builds fresh `Database::new()` temporaries and
    // swaps them wholesale over the live ones (`*live = temp`), which drops
    // `cold_shard_dir` and the `cold_index` Phase 3 just rebuilt from the
    // shard manifest — live-tier topology the hot snapshot does not carry.
    // Without this bracket a `--shards 1` restart after any `BGREWRITEAOF`
    // came up with an EMPTY cold index and every spilled key read as an
    // absent key. Same capture/restore as
    // `aof_manifest::shard_replay::take_cold_wiring`, and for the same
    // reason it is restored BEFORE the RESP tail below: replayed
    // DEL/UNLINK/FLUSH*/EXPIRE-past must reach the cold plane, and with
    // `cold_index == None` those paths are silent no-ops.
    //
    // This is `replay_aof`, which only ever replays THIS node's own log, so
    // preserving is always correct here — unlike the generic `rdb::load`,
    // which also serves replica full-sync and `DEBUG RELOAD` with a FOREIGN
    // dataset whose values do not live in this node's cold files.
    let (rdb_keys, resp_start, file_len) = if has_preamble {
        // The RDB loader takes the preamble as ONE slice, so this arm still
        // reads the file whole — once — and drops it before the RESP tail
        // below streams from the file.
        let data = std::fs::read(path)?;
        let cold_wiring: Vec<_> = databases
            .iter_mut()
            .map(|db| (db.cold_shard_dir.take(), db.cold_index.take()))
            .collect();
        let loaded = crate::persistence::rdb::load_from_bytes(databases, &data);
        for (db, (cold_shard_dir, cold_index)) in databases.iter_mut().zip(cold_wiring) {
            db.cold_shard_dir = cold_shard_dir;
            db.cold_index = cold_index;
        }
        match loaded {
            Ok((keys, consumed)) => {
                info!(
                    "AOF RDB preamble loaded: {} keys ({} bytes)",
                    keys, consumed
                );
                (keys, consumed as u64, data.len() as u64)
            }
            Err(e) => {
                // Data starts with MOON magic — it IS RDB format.
                // Falling back to RESP would parse garbage. Propagate the error.
                return Err(e);
            }
        }
    } else {
        (0, 0, u64::MAX)
    };

    // If the entire file was RDB (no RESP tail), we're done
    if resp_start >= file_len {
        return Ok((rdb_keys, None));
    }

    file.seek(std::io::SeekFrom::Start(resp_start))?;
    let mut chunks = ReplayChunks::new(file, resp_start);
    let mut selected_db: usize = 0;
    let mut count: usize = 0;
    let mut corruption_count: usize = 0;
    let mut torn = None;

    loop {
        match chunks.next_frame()? {
            ReplayNext::Frame(frame) => {
                // Extract command name and args, then dispatch
                let (cmd, cmd_args) = match &frame {
                    Frame::Array(arr) if !arr.is_empty() => {
                        let name = match &arr[0] {
                            Frame::BulkString(s) => s.as_ref(),
                            Frame::SimpleString(s) => s.as_ref(),
                            _ => {
                                count += 1;
                                continue;
                            }
                        };
                        (name as &[u8], &arr[1..])
                    }
                    _ => {
                        count += 1;
                        continue;
                    }
                };
                // R2 review of moon#1283: where a clean-close marker's
                // segment starts (absolute: the reader includes the preamble).
                crate::persistence::replay::clock::at_record_end(chunks.offset());
                engine.replay_command(databases, cmd, cmd_args, &mut selected_db);
                count += 1;
            }
            ReplayNext::End => break,
            ReplayNext::Truncated { offset, len } => {
                // Incomplete frame at end of file - truncated AOF. The offset
                // is absolute (the reader starts at `resp_start`, after any
                // RDB preamble): operator repair guidance must point at the
                // real file location.
                warn!(
                    "AOF truncated: {} unparseable bytes at offset {} (end of file)",
                    len, offset
                );
                torn = Some(torn_tail::TornTail {
                    offset,
                    len: len as u64,
                });
                break;
            }
            ReplayNext::Corrupt {
                offset: error_offset,
                err: e,
            } => {
                // R2b round 4 F2: a parser LIMIT is not corruption, and is
                // never skipped past either.
                if crate::persistence::replay::chunks::is_limit_violation(&e) {
                    return Err(MoonError::from(crate::error::AofError::RecordTooLarge {
                        offset: error_offset,
                        detail: e.to_string(),
                    }));
                }
                corruption_count += 1;

                // Prod-hardening #12: DO NOT skip-and-resync by default.
                // `appendonly.aof` is raw unframed RESP with no per-record
                // length/CRC, and a `*` byte appears freely inside binary
                // value blobs — resuming at "the next `*`" can land mid-value
                // and dispatch misaligned garbage as live SET/DEL/etc. against
                // the recovering keyspace (silent data corruption). Clean
                // tail-truncation is already handled by the `Ok(None)` arm;
                // reaching here means genuine mid-stream corruption. The safe
                // default (matching the per-shard `shard_replay` sibling)
                // stops here, keeping only the valid prefix already applied,
                // and never dispatches anything past the corruption point.
                // R2b round 3 F-B: and the replay FAILS. The file is the only
                // KV source of the boot (`KvSources::AofOnly`); booting the
                // prefix served a partial dataset, then appended behind the
                // damage, and every write of that boot was lost at the next
                // one. redis 7.2.7 refuses the same file ("Bad file
                // format"); the boot now does too (`UnreadableAof`).
                if !best_effort_resync {
                    return Err(MoonError::from(crate::error::AofError::Corrupted {
                        offset: error_offset,
                        detail: format!(
                            "{e:?} after {count} complete command(s): mid-file corruption, not \
                             a torn tail (opt into the legacy skip-and-resync, which MAY \
                             misapply data, with MOON_AOF_BEST_EFFORT_RESYNC=1)"
                        ),
                    }));
                }

                // Opt-in legacy best-effort resync (loud): skip past the
                // corrupt byte(s) to the next RESP array marker ('*'). Always
                // discard at least 1 byte to guarantee forward progress.
                warn!(
                    "AOF parse error at byte offset {} after {} commands: {}. \
                     MOON_AOF_BEST_EFFORT_RESYNC set — attempting skip (data may be \
                     misapplied).",
                    error_offset, count, e
                );
                if !chunks.skip_to_next_array()? {
                    // No more RESP array markers found; stop replay
                    warn!(
                        "AOF: no recoverable RESP frame found after offset {}; stopping",
                        error_offset
                    );
                    break;
                }
            }
        }
    }

    if corruption_count > 0 {
        warn!(
            "AOF replay completed with {} corrupted entries skipped, {} commands replayed",
            corruption_count, count
        );
    }

    Ok((rdb_keys + count, torn))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persistence::replay::DispatchReplayEngine;
    use ordered_float::OrderedFloat;
    use tempfile::tempdir;

    fn make_command(parts: &[&[u8]]) -> Frame {
        Frame::Array(
            parts
                .iter()
                .map(|p| Frame::BulkString(Bytes::copy_from_slice(p)))
                .collect(),
        )
    }

    // --- serialize_command / generate_aof_command round-trip tests ---

    #[test]
    fn test_generate_aof_command_produces_valid_resp_that_round_trips() {
        let frame = make_command(&[b"SET", b"key", b"value"]);
        let serialized = serialize_command(&frame);

        let mut buf = BytesMut::from(&serialized[..]);
        let config = ParseConfig::default();
        let parsed = parse::parse(&mut buf, &config).unwrap().unwrap();
        assert_eq!(parsed, frame);
    }

    #[test]
    fn test_serialize_command_round_trip_hset() {
        let frame = make_command(&[b"HSET", b"myhash", b"f1", b"v1"]);
        let serialized = serialize_command(&frame);
        let mut buf = BytesMut::from(&serialized[..]);
        let parsed = parse::parse(&mut buf, &ParseConfig::default())
            .unwrap()
            .unwrap();
        assert_eq!(parsed, frame);
    }

    // --- AOF replay tests ---

    #[test]
    fn test_aof_replay_set_commands_restores_string_keys() {
        let dir = tempdir().unwrap();
        let aof_path = dir.path().join("test.aof");

        // Write SET commands in RESP format
        let mut aof_data = BytesMut::new();
        serialize::serialize(&make_command(&[b"SET", b"k1", b"v1"]), &mut aof_data);
        serialize::serialize(&make_command(&[b"SET", b"k2", b"v2"]), &mut aof_data);
        std::fs::write(&aof_path, &aof_data).unwrap();

        let mut dbs = vec![Database::new()];
        let count = replay_aof(&mut dbs, &aof_path, &DispatchReplayEngine::new()).unwrap();
        assert_eq!(count, 2);

        let entry = dbs[0].get(b"k1").unwrap();
        assert_eq!(entry.value.as_bytes().unwrap(), b"v1");
        let entry = dbs[0].get(b"k2").unwrap();
        assert_eq!(entry.value.as_bytes().unwrap(), b"v2");
    }

    /// Builds the corrupt AOF shared by the midstream-corruption tests:
    /// valid prefix, a hard mid-stream parse error, then a valid command.
    fn write_midstream_corrupt_aof(dir: &tempfile::TempDir) -> std::path::PathBuf {
        let aof_path = dir.path().join("corrupt.aof");
        let mut aof_data = BytesMut::new();
        // Valid prefix.
        serialize::serialize(&make_command(&[b"SET", b"before", b"1"]), &mut aof_data);
        // Corruption: `*` marker with a non-integer count — complete (has CRLF)
        // so it is a hard parse Err, not an Incomplete/tail-truncation.
        aof_data.extend_from_slice(b"*Z\r\n");
        // A perfectly valid command AFTER the corruption.
        serialize::serialize(&make_command(&[b"SET", b"after", b"2"]), &mut aof_data);
        std::fs::write(&aof_path, &aof_data).unwrap();
        aof_path
    }

    #[test]
    fn test_aof_replay_stops_at_midstream_corruption_by_default() {
        // Prod-hardening #12: a genuine mid-stream parse error must STOP replay,
        // NOT skip forward to the next `*` and dispatch misaligned bytes as
        // live commands. R2b round 3 F-B: and it fails, so a boot refuses
        // (redis "Bad file format") instead of serving the prefix and
        // appending behind the damage. The resync mode is pinned explicitly
        // so an ambient MOON_AOF_BEST_EFFORT_RESYNC in a dev shell or CI
        // cannot flip this test onto the legacy branch.
        let dir = tempdir().unwrap();
        let aof_path = write_midstream_corrupt_aof(&dir);
        let before = std::fs::read(&aof_path).unwrap();

        let mut dbs = vec![Database::new()];
        let err = replay_aof_with_resync(&mut dbs, &aof_path, &DispatchReplayEngine::new(), false)
            .unwrap_err();
        let text = err.to_string();
        assert!(text.contains("corrupted at byte"), "{text}");
        assert!(text.contains("1 complete command"), "{text}");
        assert!(
            dbs[0].get(b"after").is_none(),
            "post-corruption command must NOT be dispatched (no skip-resync by default)"
        );
        // The boot reader refuses the same and leaves the file as it was.
        let mut dbs = vec![Database::new()];
        assert!(replay_aof_at_boot(&mut dbs, &aof_path, &DispatchReplayEngine::new()).is_err());
        assert_eq!(std::fs::read(&aof_path).unwrap(), before);
    }

    #[test]
    fn test_aof_replay_best_effort_resync_skips_past_corruption() {
        // The opt-in legacy branch (MOON_AOF_BEST_EFFORT_RESYNC=1) skips to the
        // next `*` marker and keeps replaying — pinned explicitly here.
        let dir = tempdir().unwrap();
        let aof_path = write_midstream_corrupt_aof(&dir);

        let mut dbs = vec![Database::new()];
        let count = replay_aof_with_resync(&mut dbs, &aof_path, &DispatchReplayEngine::new(), true)
            .unwrap();

        assert_eq!(count, 2, "resync replays the post-corruption command too");
        assert!(dbs[0].get(b"before").is_some());
        assert!(
            dbs[0].get(b"after").is_some(),
            "resync mode must skip the corrupt bytes and replay the valid tail"
        );
    }

    #[test]
    fn test_aof_replay_collection_types() {
        let dir = tempdir().unwrap();
        let aof_path = dir.path().join("test.aof");

        let mut aof_data = BytesMut::new();
        // HSET
        serialize::serialize(
            &make_command(&[b"HSET", b"myhash", b"f1", b"v1"]),
            &mut aof_data,
        );
        // LPUSH
        serialize::serialize(
            &make_command(&[b"LPUSH", b"mylist", b"a", b"b"]),
            &mut aof_data,
        );
        // SADD
        serialize::serialize(
            &make_command(&[b"SADD", b"myset", b"x", b"y"]),
            &mut aof_data,
        );
        // ZADD
        serialize::serialize(
            &make_command(&[b"ZADD", b"myzset", b"1.5", b"alice"]),
            &mut aof_data,
        );
        std::fs::write(&aof_path, &aof_data).unwrap();

        let mut dbs = vec![Database::new()];
        let count = replay_aof(&mut dbs, &aof_path, &DispatchReplayEngine::new()).unwrap();
        assert_eq!(count, 4);

        // Check hash
        let hash = dbs[0].get_hash(b"myhash").unwrap().unwrap();
        assert_eq!(
            hash.get(&Bytes::from_static(b"f1")).unwrap().as_ref(),
            b"v1"
        );

        // Check list
        let list = dbs[0].get_list(b"mylist").unwrap().unwrap();
        assert_eq!(list.len(), 2);

        // Check set
        let set = dbs[0].get_set(b"myset").unwrap().unwrap();
        assert_eq!(set.len(), 2);

        // Check sorted set
        let (members, _) = dbs[0].get_sorted_set(b"myzset").unwrap().unwrap();
        assert_eq!(*members.get(&Bytes::from_static(b"alice")).unwrap(), 1.5);
    }

    #[test]
    fn test_aof_replay_with_expire_preserves_ttls() {
        let dir = tempdir().unwrap();
        let aof_path = dir.path().join("test.aof");

        let mut aof_data = BytesMut::new();
        serialize::serialize(&make_command(&[b"SET", b"mykey", b"myval"]), &mut aof_data);
        serialize::serialize(
            &make_command(&[b"PEXPIRE", b"mykey", b"60000"]),
            &mut aof_data,
        );
        std::fs::write(&aof_path, &aof_data).unwrap();

        let mut dbs = vec![Database::new()];
        let count = replay_aof(&mut dbs, &aof_path, &DispatchReplayEngine::new()).unwrap();
        assert_eq!(count, 2);

        let base_ts = dbs[0].base_timestamp();
        let entry = dbs[0].get(b"mykey").unwrap();
        assert!(entry.has_expiry());
        let remaining_secs = (entry.expires_at_ms() - current_time_ms()) / 1000;
        assert!(remaining_secs >= 50); // Allow some tolerance
    }

    #[test]
    fn test_aof_replay_with_select_switches_databases() {
        let dir = tempdir().unwrap();
        let aof_path = dir.path().join("test.aof");

        let mut aof_data = BytesMut::new();
        serialize::serialize(&make_command(&[b"SET", b"k0", b"v0"]), &mut aof_data);
        serialize::serialize(&make_command(&[b"SELECT", b"1"]), &mut aof_data);
        serialize::serialize(&make_command(&[b"SET", b"k1", b"v1"]), &mut aof_data);
        std::fs::write(&aof_path, &aof_data).unwrap();

        let mut dbs = vec![Database::new(), Database::new()];
        let count = replay_aof(&mut dbs, &aof_path, &DispatchReplayEngine::new()).unwrap();
        assert_eq!(count, 3);

        assert!(dbs[0].get(b"k0").is_some());
        assert!(dbs[1].get(b"k1").is_some());
    }

    #[test]
    fn test_aof_replay_empty_file_produces_zero_keys() {
        let dir = tempdir().unwrap();
        let aof_path = dir.path().join("test.aof");
        std::fs::write(&aof_path, b"").unwrap();

        let mut dbs = vec![Database::new()];
        let count = replay_aof(&mut dbs, &aof_path, &DispatchReplayEngine::new()).unwrap();
        assert_eq!(count, 0);
        assert_eq!(dbs[0].len(), 0);
    }

    #[test]
    fn test_aof_replay_corrupt_truncated_logs_error_loads_what_it_can() {
        let dir = tempdir().unwrap();
        let aof_path = dir.path().join("test.aof");

        let mut aof_data = BytesMut::new();
        serialize::serialize(&make_command(&[b"SET", b"k1", b"v1"]), &mut aof_data);
        // Append corrupt data
        aof_data.extend_from_slice(b"*3\r\n$3\r\nSET\r\n$2\r\nk2");
        std::fs::write(&aof_path, &aof_data).unwrap();

        let mut dbs = vec![Database::new()];
        let count = replay_aof(&mut dbs, &aof_path, &DispatchReplayEngine::new()).unwrap();
        // Should have loaded the first command
        assert_eq!(count, 1);
        assert!(dbs[0].get(b"k1").is_some());
        assert_eq!(
            std::fs::read(&aof_path).unwrap(),
            aof_data.as_ref(),
            "a plain replay never touches the file"
        );
    }

    /// R2b round 3 F-B: a boot cuts the torn tail before anything is appended
    /// behind it — after an append the file replays every record (the torn
    /// bulk's declared length used to swallow the later writes).
    #[test]
    fn a_boot_cuts_a_torn_tail_so_later_appends_replay() {
        use std::io::Write as _;
        let dir = tempdir().unwrap();
        for preamble in [false, true] {
            let aof_path = dir.path().join(format!("torn-{preamble}.aof"));
            let mut aof_data = BytesMut::new();
            if preamble {
                let mut base = vec![Database::new()];
                base[0].set_string(b"base", Bytes::from_static(b"b"));
                aof_data.extend_from_slice(&crate::persistence::rdb::save_to_bytes(&base).unwrap());
            }
            serialize::serialize(&make_command(&[b"SET", b"k1", b"v1"]), &mut aof_data);
            let whole = aof_data.len() as u64;
            // A 400-byte value torn after 10 bytes.
            aof_data.extend_from_slice(b"*3\r\n$3\r\nSET\r\n$3\r\nbig\r\n$400\r\nxxxxxxxxxx");
            std::fs::write(&aof_path, &aof_data).unwrap();

            let mut dbs = vec![Database::new()];
            replay_aof_at_boot(&mut dbs, &aof_path, &DispatchReplayEngine::new()).unwrap();
            assert!(dbs[0].get(b"k1").is_some());
            assert_eq!(std::fs::metadata(&aof_path).unwrap().len(), whole);
            let sidecar = dir.path().join(format!("torn-{preamble}.aof.torn-{whole}"));
            assert!(sidecar.exists(), "the cut bytes are saved");

            // What the next session appends, then the next boot.
            let mut later = BytesMut::new();
            serialize::serialize(&make_command(&[b"SET", b"after", b"acked"]), &mut later);
            std::fs::OpenOptions::new()
                .append(true)
                .open(&aof_path)
                .unwrap()
                .write_all(&later)
                .unwrap();
            let mut dbs = vec![Database::new()];
            replay_aof_at_boot(&mut dbs, &aof_path, &DispatchReplayEngine::new()).unwrap();
            assert!(dbs[0].get(b"after").is_some(), "preamble={preamble}");
            assert!(dbs[0].get(b"big").is_none());
            assert_eq!(dbs[0].get(b"base").is_some(), preamble);
        }
    }

    // --- FsyncPolicy tests ---

    #[test]
    fn test_fsync_policy_from_str() {
        assert_eq!(FsyncPolicy::from_str("always"), FsyncPolicy::Always);
        assert_eq!(FsyncPolicy::from_str("everysec"), FsyncPolicy::EverySec);
        assert_eq!(FsyncPolicy::from_str("no"), FsyncPolicy::No);
        assert_eq!(FsyncPolicy::from_str("unknown"), FsyncPolicy::EverySec);
    }

    // --- generate_rewrite_commands tests ---

    #[test]
    fn test_generate_rewrite_commands_all_5_types() {
        let mut dbs = vec![Database::new()];

        // String
        dbs[0].set_string(b"str", Bytes::from_static(b"val"));
        // Hash
        {
            let map = dbs[0].get_or_create_hash(b"h").unwrap();
            map.insert(Bytes::from_static(b"f"), Bytes::from_static(b"v"));
        }
        // List
        {
            let list = dbs[0].get_or_create_list(b"l").unwrap();
            list.push_back(Bytes::from_static(b"item"));
        }
        // Set
        {
            let set = dbs[0].get_or_create_set(b"s").unwrap();
            set.insert(Bytes::from_static(b"m"));
        }
        // Sorted set
        {
            let (members, tree) = dbs[0].get_or_create_sorted_set(b"z").unwrap();
            members.insert(Bytes::from_static(b"a"), 1.0);
            tree.insert(OrderedFloat(1.0), Bytes::from_static(b"a"));
        }

        let commands = generate_rewrite_commands(&dbs);
        assert!(!commands.is_empty());

        // Replay and verify round-trip
        let dir = tempdir().unwrap();
        let aof_path = dir.path().join("rewrite.aof");
        std::fs::write(&aof_path, &commands).unwrap();

        let mut loaded_dbs = vec![Database::new()];
        let count = replay_aof(&mut loaded_dbs, &aof_path, &DispatchReplayEngine::new()).unwrap();
        assert!(count >= 5, "Expected at least 5 commands, got {}", count);

        // Verify each type restored
        assert_eq!(
            loaded_dbs[0].get(b"str").unwrap().value.type_name(),
            "string"
        );
        assert!(loaded_dbs[0].get_hash(b"h").unwrap().is_some());
        assert!(loaded_dbs[0].get_list(b"l").unwrap().is_some());
        assert!(loaded_dbs[0].get_set(b"s").unwrap().is_some());
        assert!(loaded_dbs[0].get_sorted_set(b"z").unwrap().is_some());
    }

    #[test]
    fn test_generate_rewrite_commands_with_ttl() {
        let mut dbs = vec![Database::new()];
        let future_ms = current_time_ms() + 3_600_000;
        dbs[0].set_string_with_expiry(b"key", Bytes::from_static(b"val"), future_ms);

        let commands = generate_rewrite_commands(&dbs);

        // Replay and check TTL is preserved
        let dir = tempdir().unwrap();
        let aof_path = dir.path().join("rewrite.aof");
        std::fs::write(&aof_path, &commands).unwrap();

        let mut loaded_dbs = vec![Database::new()];
        let count = replay_aof(&mut loaded_dbs, &aof_path, &DispatchReplayEngine::new()).unwrap();
        assert_eq!(count, 2); // SET + PEXPIRE

        let base_ts = loaded_dbs[0].base_timestamp();
        let entry = loaded_dbs[0].get(b"key").unwrap();
        assert!(entry.has_expiry());
        let remaining_secs = (entry.expires_at_ms() - current_time_ms()) / 1000;
        assert!(remaining_secs > 3500);
    }

    /// Helper: build a snapshot tuple from a Database slice — mirrors the
    /// `merged` construction in `do_rewrite_sharded` (aof.rs:2070-2090) so
    /// tests exercise the exact same production path.
    fn db_slice_to_snapshot(
        dbs: &[Database],
    ) -> Vec<
        Vec<(
            crate::storage::compact_key::CompactKey,
            crate::storage::entry::Entry,
        )>,
    > {
        let now_ms = crate::storage::entry::current_time_ms();
        dbs.iter()
            .map(|db| {
                db.data()
                    .iter()
                    .filter(|(_, e)| !e.is_expired_at(now_ms))
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect()
            })
            .collect()
    }

    /// FIX-W3-8: BGREWRITEAOF on a fresh empty database must produce a valid
    /// RDB base and recover cleanly with 0 keys.
    ///
    /// Updated to call `save_snapshot_to_bytes` (the function `do_rewrite_sharded`
    /// actually calls at aof.rs:2096) rather than `save_to_bytes` (the previous
    /// test used the wrong function — tautological for empty input since both
    /// produce an identical valid RDB, but would miss regressions on the
    /// snapshot-tuple path).
    #[test]
    fn empty_database_rewrite_produces_valid_rdb_and_recovers() {
        let dir = tempdir().unwrap();

        // Build the snapshot tuple the same way do_rewrite_sharded does.
        let empty_dbs: Vec<Database> = vec![Database::new()];
        let snapshot = db_slice_to_snapshot(&empty_dbs);
        let rdb_bytes = crate::persistence::rdb::save_snapshot_to_bytes(&snapshot)
            .expect("save_snapshot_to_bytes must succeed for empty snapshot");

        // Invariant 1: RDB is non-empty (has at least magic + version + EOF marker).
        assert!(
            !rdb_bytes.is_empty(),
            "empty-database RDB must not be 0 bytes"
        );

        // Invariant 2: starts with valid MOON magic header.
        assert!(
            rdb_bytes.starts_with(b"MOON"),
            "RDB bytes must start with MOON magic, got: {:?}",
            &rdb_bytes[..rdb_bytes.len().min(8)]
        );

        // Invariant 3: recovery from this base succeeds with 0 keys loaded.
        let base_path = dir.path().join("empty.rdb");
        std::fs::write(&base_path, &rdb_bytes).expect("write empty rdb");
        let mut recovery_dbs = vec![Database::new()];
        let loaded =
            crate::persistence::rdb::load(&mut recovery_dbs, &base_path).expect("load empty rdb");
        assert_eq!(
            loaded, 0,
            "recovering from empty-database RDB yields 0 keys"
        );
        assert_eq!(
            recovery_dbs[0].len(),
            0,
            "database must be empty after recovering from zero-key RDB"
        );
    }

    /// FIX-W3-8: Genuine regression guard — save_snapshot_to_bytes preserves
    /// a 1-key database through a full serialize→file→reload cycle.
    ///
    /// This is the substantive test the verifier asked for: verifies the
    /// production code path (`save_snapshot_to_bytes` via the snapshot-tuple
    /// form) against a non-trivial database, so a future regression that
    /// swaps back to `save_to_bytes` or breaks TTL handling in the snapshot
    /// path will be caught.
    #[test]
    fn snapshot_to_bytes_round_trips_one_key_database() {
        let dir = tempdir().unwrap();

        // Build a 1-key database with a string value.
        let mut db = Database::new();
        db.set_string(b"rdb_key", Bytes::from_static(b"rdb_value"));
        let dbs = vec![db];

        // Serialize via the production path (save_snapshot_to_bytes).
        let snapshot = db_slice_to_snapshot(&dbs);
        let rdb_bytes = crate::persistence::rdb::save_snapshot_to_bytes(&snapshot)
            .expect("save_snapshot_to_bytes must succeed for 1-key snapshot");

        assert!(rdb_bytes.starts_with(b"MOON"), "must have MOON magic");

        // Reload and assert the key survives.
        let base_path = dir.path().join("one_key.rdb");
        std::fs::write(&base_path, &rdb_bytes).expect("write rdb");
        let mut recovery_dbs = vec![Database::new()];
        let loaded = crate::persistence::rdb::load(&mut recovery_dbs, &base_path)
            .expect("load rdb must succeed");
        assert_eq!(loaded, 1, "exactly 1 key must be recovered");
        let val = recovery_dbs[0]
            .get(b"rdb_key")
            .expect("rdb_key must be present");
        assert_eq!(
            val.value.as_bytes().expect("string value"),
            b"rdb_value",
            "recovered value must match written value"
        );
    }

    #[test]
    fn test_generate_rewrite_round_trip_preserves_state() {
        let mut dbs = vec![Database::new()];
        dbs[0].set_string(b"a", Bytes::from_static(b"1"));
        dbs[0].set_string(b"b", Bytes::from_static(b"2"));
        {
            let list = dbs[0].get_or_create_list(b"mylist").unwrap();
            list.push_back(Bytes::from_static(b"x"));
            list.push_back(Bytes::from_static(b"y"));
            list.push_back(Bytes::from_static(b"z"));
        }

        let commands = generate_rewrite_commands(&dbs);
        let dir = tempdir().unwrap();
        let aof_path = dir.path().join("rewrite.aof");
        std::fs::write(&aof_path, &commands).unwrap();

        let mut loaded = vec![Database::new()];
        replay_aof(&mut loaded, &aof_path, &DispatchReplayEngine::new()).unwrap();

        // Check strings
        assert_eq!(loaded[0].get(b"a").unwrap().value.as_bytes().unwrap(), b"1");
        assert_eq!(loaded[0].get(b"b").unwrap().value.as_bytes().unwrap(), b"2");

        // Check list order preserved
        let list = loaded[0].get_list(b"mylist").unwrap().unwrap();
        assert_eq!(list.len(), 3);
        assert_eq!(list[0].as_ref(), b"x");
        assert_eq!(list[1].as_ref(), b"y");
        assert_eq!(list[2].as_ref(), b"z");
    }

    // -----------------------------------------------------------------------
    // FIX-W2-4 r2: canonical AOF fsync error string
    //
    // Red criterion: AOF_FSYNC_ERR constant must exist and equal the canonical
    // Redis-style ERR-prefixed string used by handler_monoio and handler_sharded.
    // handler_single.rs previously used "WRITEFAIL aof fsync failed" which is
    // both non-canonical (no ERR prefix, different verb) and inconsistent with
    // the other two handlers.
    //
    // These tests compile-fail on the prior commit (constant absent) and pass
    // once AOF_FSYNC_ERR is declared in this module with the correct value.
    // -----------------------------------------------------------------------

    #[test]
    fn aof_fsync_err_constant_is_canonical() {
        // The canonical error frame bytes sent to the client when an AOF
        // fsync under appendfsync=always fails. Must match what
        // handler_monoio/mod.rs and handler_sharded/mod.rs use.
        assert_eq!(
            AOF_FSYNC_ERR, b"ERR AOF fsync failed; write not durable",
            "AOF_FSYNC_ERR must equal the canonical ERR-prefixed string"
        );
    }

    #[test]
    fn aof_fsync_err_has_err_prefix() {
        // Redis convention: protocol-level errors must start with a word
        // followed by a space, using `ERR` for generic errors. `WRITEFAIL`
        // is not a standard Redis error prefix and confuses clients that
        // pattern-match on error codes.
        assert!(
            AOF_FSYNC_ERR.starts_with(b"ERR "),
            "AOF_FSYNC_ERR must start with 'ERR ' (got {:?})",
            std::str::from_utf8(AOF_FSYNC_ERR).unwrap_or("<non-utf8>")
        );
    }

    /// F2/F3 (deep review): everysec fsync failures must latch an "err"
    /// status and count — the old tokio paths dropped the error and recorded
    /// success, so an operator had no way to learn the AOF has a hole.
    /// Per-writer bits (deep-review P2 follow-up): a healthy writer's
    /// success must NOT clear a failing sibling writer's "err" status.
    #[test]
    fn everysec_fsync_failure_latches_err_status() {
        use std::sync::atomic::Ordering;
        // Use writer indexes far above any concurrently-running writer-loop
        // test so parallel tests can't flip these bits.
        let before = AOF_FSYNC_FAILURES.load(Ordering::Relaxed);
        record_everysec_fsync_result(61, false);
        assert!(!aof_last_fsync_ok());
        assert_eq!(AOF_FSYNC_FAILURES.load(Ordering::Relaxed), before + 1);
        // A DIFFERENT writer's success must not mask writer 61's hole.
        record_everysec_fsync_result(62, true);
        assert!(
            !aof_last_fsync_ok(),
            "a healthy writer's fsync success must not clear a failing sibling's err status"
        );
        // Success on the failing writer restores the status but never the counter.
        record_everysec_fsync_result(61, true);
        assert!(aof_last_fsync_ok());
        assert_eq!(AOF_FSYNC_FAILURES.load(Ordering::Relaxed), before + 1);
    }

    /// An AOF that opens with an RDB preamble (what `BGREWRITEAOF` writes in
    /// the legacy single-file layout) must NOT take the cold tier down with
    /// it. `rdb::load_from_bytes` swaps a fresh `Database` over each live one
    /// (`*live = temp`), and `cold_index` / `cold_shard_dir` are live-tier
    /// topology that the hot snapshot does not carry — so the swap used to
    /// silently drop the index recovery had just rebuilt from the manifest,
    /// and every spilled key then read as an ABSENT key.
    #[test]
    fn rdb_preamble_replay_keeps_the_rebuilt_cold_index() {
        use crate::persistence::kv_page::ValueType;
        use crate::storage::tiered::cold_index::{ColdIndex, ColdLocation};

        let dir = tempdir().unwrap();
        let aof_path = dir.path().join("preamble.aof");

        // A base RDB holding one hot key, then a RESP tail — exactly the
        // shape `rewrite_aof` leaves behind.
        let mut hot = vec![Database::new()];
        hot[0].set(b"hot:key", Entry::new_string(Bytes::from_static(b"v")));
        let mut blob = crate::persistence::rdb::save_to_bytes(&hot).unwrap();
        let mut tail = BytesMut::new();
        serialize::serialize(&make_command(&[b"SET", b"tail:key", b"t"]), &mut tail);
        blob.extend_from_slice(&tail);
        std::fs::write(&aof_path, &blob).unwrap();

        // The live database as recovery leaves it: a cold index rebuilt from
        // the shard manifest, wired to its shard dir.
        let mut cold = ColdIndex::new();
        cold.insert(
            Bytes::from_static(b"spilled:key"),
            ColdLocation {
                file_id: 1,
                page_idx: 0,
                slot_idx: 0,
                ttl_ms: None,
                value_type: ValueType::String,
            },
        );
        let mut dbs = vec![Database::new()];
        dbs[0].cold_shard_dir = Some(dir.path().to_path_buf());
        dbs[0].cold_index = Some(cold);

        replay_aof(&mut dbs, &aof_path, &DispatchReplayEngine::new()).unwrap();

        assert!(
            dbs[0].get(b"hot:key").is_some(),
            "the RDB preamble must still load its hot keys"
        );
        assert!(
            dbs[0].get(b"tail:key").is_some(),
            "the RESP tail after the preamble must still replay"
        );
        assert_eq!(
            dbs[0].cold_shard_dir.as_deref(),
            Some(dir.path()),
            "the RDB preamble swap must not unwire the cold tier"
        );
        let ci = dbs[0]
            .cold_index
            .as_ref()
            .expect("the rebuilt cold index must survive the RDB preamble swap");
        assert_eq!(
            ci.len(),
            1,
            "the rebuilt cold index must survive the RDB preamble swap with its entries"
        );
        assert!(
            ci.lookup(b"spilled:key").is_some(),
            "the spilled key must still resolve after the preamble load"
        );
    }
}

#[cfg(test)]
mod fold_floor_tests {
    //! The steady-state half of the fold's exactly-once contract (#455): the
    //! batch loops drop records a committed base already holds.

    use super::*;

    fn append(payload: &'static [u8], db: usize, epoch: FoldEpoch) -> AofMessage {
        AofMessage::Append {
            lsn: 0,
            db,
            bytes: Bytes::from_static(payload),
            epoch,
            clock_ms: 0,
            txn: 0,
        }
    }

    fn payloads(batch: &[AofMessage]) -> Vec<Vec<u8>> {
        batch
            .iter()
            .map(|m| match m {
                AofMessage::Append { bytes, .. } | AofMessage::AppendSync { bytes, .. } => {
                    bytes.to_vec()
                }
                _ => b"<control>".to_vec(),
            })
            .collect()
    }

    #[test]
    fn batch_filter_drops_records_below_the_floor_and_acks_them() {
        let floor = FoldEpoch(3);
        let (ack_tx, ack_rx) = crate::runtime::channel::oneshot::<AofAck>();
        let batch = vec![
            append(b"pre", 0, FoldEpoch(2)),
            AofMessage::AppendSync {
                lsn: 0,
                db: 0,
                bytes: Bytes::from_static(b"pre-sync"),
                ack: ack_tx,
                epoch: FoldEpoch(2),
                clock_ms: 0,
                txn: 0,
            },
            append(b"post", 0, FoldEpoch(3)),
        ];
        let mut last_db = RecordCtx::new();
        let out = inject_record_prefixes(batch, floor, &mut last_db);
        assert_eq!(payloads(&out), vec![b"post".to_vec()]);
        assert_eq!(
            ack_rx.try_recv(),
            Ok(AofAck::Synced),
            "a dropped AppendSync is durable via the committed base"
        );
    }

    #[test]
    fn a_dropped_record_never_switches_the_db_context() {
        // The pre-snapshot record in db 5 is dropped: no SELECT 5 may be
        // injected for it, or the post-snapshot db-0 record would replay
        // into db 5.
        let floor = FoldEpoch(1);
        let batch = vec![
            append(b"pre-db5", 5, FoldEpoch::INITIAL),
            append(b"post-db0", 0, FoldEpoch(1)),
        ];
        let mut last_db = RecordCtx::new();
        let out = inject_record_prefixes(batch, floor, &mut last_db);
        assert_eq!(payloads(&out), vec![b"post-db0".to_vec()]);
        assert_eq!(last_db.db(), 0);
    }

    #[test]
    fn barriers_are_never_below_a_floor() {
        let (ack_tx, ack_rx) = crate::runtime::channel::oneshot::<AofAck>();
        let batch = vec![AofMessage::AppendSync {
            lsn: 0,
            db: 0,
            bytes: Bytes::new(),
            ack: ack_tx,
            epoch: FoldEpoch::INITIAL,
            clock_ms: 0,
            txn: 0,
        }];
        let mut last_db = RecordCtx::new();
        let out = inject_record_prefixes(batch, FoldEpoch(9), &mut last_db);
        assert_eq!(out.len(), 1, "the barrier must reach the fsync");
        assert!(
            ack_rx.try_recv().is_err(),
            "a barrier's ack waits for the batch fsync"
        );
    }

    #[test]
    fn no_record_is_below_the_initial_floor() {
        let batch = vec![append(b"x", 0, FoldEpoch::INITIAL)];
        let mut last_db = RecordCtx::new();
        let out = inject_record_prefixes(batch, FoldEpoch::INITIAL, &mut last_db);
        assert_eq!(out.len(), 1);
    }

    /// moon#1187: a batch that needs neither a SELECT nor a fold drop is
    /// handed back as is — same allocation, same order — instead of being
    /// copied into a fresh `Vec` every batch.
    #[test]
    fn a_batch_needing_no_select_and_no_drop_is_returned_in_place() {
        let batch = vec![
            append(b"a", 2, FoldEpoch(4)),
            append(b"", 7, FoldEpoch::INITIAL), // barrier: never switches
            append(b"b", 2, FoldEpoch(5)),
        ];
        let ptr = batch.as_ptr();
        let mut last_db = RecordCtx::new();
        assert_eq!(last_db.prefix(2, 0, false).count(), 1, "SELECT 2");
        let out = inject_record_prefixes(batch, FoldEpoch(4), &mut last_db);
        assert_eq!(out.as_ptr(), ptr, "fast path must not reallocate");
        assert_eq!(
            payloads(&out),
            vec![b"a".to_vec(), b"".to_vec(), b"b".to_vec()]
        );
        assert_eq!(last_db.db(), 2);
    }

    /// The fast path hands over exactly what the full path would produce:
    /// any db switch or folded record still takes the full path.
    #[test]
    fn fast_path_agrees_with_the_full_path() {
        let mk = || {
            vec![
                append(b"a", 0, FoldEpoch(4)),
                append(b"b", 3, FoldEpoch(4)),
                append(b"c", 3, FoldEpoch(3)), // folded
                append(b"d", 0, FoldEpoch(9)),
            ]
        };
        let mut last_db = RecordCtx::new();
        let out = inject_record_prefixes(mk(), FoldEpoch(4), &mut last_db);
        assert_eq!(
            payloads(&out),
            vec![
                b"a".to_vec(),
                serialize_select_record(3).to_vec(),
                b"b".to_vec(),
                serialize_select_record(0).to_vec(),
                b"d".to_vec(),
            ]
        );
        assert_eq!(last_db.db(), 0);
    }
}
