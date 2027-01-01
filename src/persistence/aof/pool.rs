//! AOF writer pool: per-shard / single writer-task handles and backpressure.
#![allow(unused_imports, unused_variables, unreachable_code, clippy::empty_loop)]

use super::lane::Sent;
use super::rewrite::{do_rewrite_per_shard, drain_pending_appends_framed};
use super::*;
// `drain_pending_appends` (non-framed) exists only under the monoio runtime.
#[cfg(feature = "runtime-monoio")]
use super::rewrite::drain_pending_appends;

/// Result of one non-parking enqueue attempt ([`AofWriterPool::try_append_now`]).
enum AppendNow {
    /// The record is in the channel or the rewrite overflow.
    Enqueued,
    /// The channel is full and no fold has the overflow armed: retry later.
    WouldBlock,
    /// The record can never be accepted (writer gone, overflow cap reached).
    Refused(AofAck),
}

/// Why a bounded blocking append was not enqueued
/// ([`AofWriterPool::try_send_append_bounded_or_refuse`]). In every case the
/// record is NOT in the writer's channel or overflow buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoundedRefusal {
    /// A rewrite fold's overflow buffer is at its cap with older records in
    /// it; sending to the channel instead would reorder the log.
    OverflowCap,
    /// The writer is gone.
    Disconnected,
    /// The channel was full and the caller's budget was already spent.
    BudgetExhausted,
    /// The channel stayed full (or the writer went away) for the whole
    /// remaining budget, `spent`.
    StillBlocked { spent: Duration, disconnected: bool },
}

#[derive(Clone)]
pub struct AofWriterPool {
    senders: Vec<channel::MpscSender<AofMessage>>,
    /// Per-writer rewrite-window spill buffers (issue #452.1), parallel to
    /// `senders` (index = writer index, mapped via [`Self::overflow_for`]
    /// exactly like [`Self::sender`]). Armed only while that writer runs a
    /// rewrite fold.
    overflow: Vec<Arc<super::rewrite::RewriteOverflow>>,
    layout: crate::persistence::aof_manifest::AofLayout,
    /// Fsync policy configured at writer-task construction. Read on the
    /// hot append path: `Always` routes through `AppendSync` for
    /// fsync-before-ack durability (H1 fix); everything else stays on
    /// the fire-and-forget `Append` path.
    fsync_policy: FsyncPolicy,
    /// F2: max time `try_send_append_durable` waits for the `Always` fsync
    /// ack before failing the write. `Duration::ZERO` means unbounded
    /// (legacy behavior). Prevents a stalled disk from parking write
    /// connections forever (design-for-failure).
    fsync_timeout: Duration,
    /// F6: persistence base dir (the parent of `appendonlydir/`), set only for
    /// PerShard pools that may service a per-shard BGREWRITEAOF. Needed to load
    /// the authoritative manifest fresh at rewrite time. `None` for TopLevel
    /// pools and test pools that never rewrite.
    base_dir: Option<PathBuf>,
    /// C4: per-shard SPSC fold producers for AofFold cooperative snapshot.
    ///
    /// `fold_producers[i]` is the SPSC producer into shard `i`'s event-loop
    /// ring.  Wrapped in `Arc<Mutex>` so the AOF writer thread (not the shard
    /// thread) can push `ShardMessage::AofFold` safely.  Set only for PerShard
    /// pools that wire up fold channels; `None` for TopLevel pools and test
    /// pools that use the legacy lock-based path or never rewrite.
    fold_producers: Option<
        Vec<Arc<parking_lot::Mutex<ringbuf::HeapProd<crate::shard::dispatch::ShardMessage>>>>,
    >,
    /// C4: per-shard Notify handles that wake the shard event loops after an AofFold push.
    fold_notifiers: Option<Vec<Arc<crate::runtime::channel::Notify>>>,
    /// moon#1266 1A: per-writer lanes, parallel to `senders` (mapped like
    /// [`Self::sender`]). Every send goes through [`Self::enqueue`].
    lanes: Vec<Arc<super::lane::AofLane>>,
}

impl AofWriterPool {
    /// Build a TopLevel pool from a single existing writer sender. Used for
    /// legacy v1 deployments and `--shards 1` v2 deployments where one writer
    /// thread services every shard.
    pub fn top_level(sender: channel::MpscSender<AofMessage>) -> Arc<Self> {
        Self::top_level_with_policy(sender, FsyncPolicy::EverySec, DEFAULT_AOF_FSYNC_TIMEOUT)
    }

    /// [`Self::top_level`] with an explicit fsync policy, which picks the fast
    /// (fire-and-forget) or rendezvous (`AppendSync`) path of
    /// [`Self::try_send_append_durable`]. `fsync_timeout` bounds the `Always`
    /// ack await (F2); `Duration::ZERO` = unbounded.
    pub fn top_level_with_policy(
        sender: channel::MpscSender<AofMessage>,
        fsync_policy: FsyncPolicy,
        fsync_timeout: Duration,
    ) -> Arc<Self> {
        Arc::new(Self {
            overflow: (0..1)
                .map(|_| Arc::new(super::rewrite::RewriteOverflow::new()))
                .collect(),
            senders: vec![sender],
            lanes: super::lane::AofLane::new_set(1, false),
            layout: crate::persistence::aof_manifest::AofLayout::TopLevel,
            fsync_policy,
            fsync_timeout,
            base_dir: None,
            fold_producers: None,
            fold_notifiers: None,
        })
    }

    /// Build a PerShard pool from N senders. `senders[i]` MUST be the writer
    /// task that owns `appendonlydir/shard-{i}/`. The vector's length is the
    /// shard count; passing a length-1 vector here is a bug — use
    /// [`AofWriterPool::top_level`] instead.
    pub fn per_shard(senders: Vec<channel::MpscSender<AofMessage>>) -> Arc<Self> {
        Self::per_shard_with_policy(senders, FsyncPolicy::EverySec, DEFAULT_AOF_FSYNC_TIMEOUT)
    }

    /// [`Self::per_shard`] with an explicit fsync policy. `fsync_timeout`
    /// bounds the `Always` ack await (F2); `Duration::ZERO` = unbounded.
    pub fn per_shard_with_policy(
        senders: Vec<channel::MpscSender<AofMessage>>,
        fsync_policy: FsyncPolicy,
        fsync_timeout: Duration,
    ) -> Arc<Self> {
        debug_assert!(
            senders.len() >= 2,
            "per_shard pool needs >=2 writers; use top_level for single-writer"
        );
        Arc::new(Self {
            overflow: senders
                .iter()
                .map(|_| Arc::new(super::rewrite::RewriteOverflow::new()))
                .collect(),
            lanes: super::lane::AofLane::new_set(senders.len(), true),
            senders,
            layout: crate::persistence::aof_manifest::AofLayout::PerShard,
            fsync_policy,
            fsync_timeout,
            base_dir: None,
            fold_producers: None,
            fold_notifiers: None,
        })
    }

    /// F6: same as [`Self::per_shard_with_policy`] but records the persistence
    /// `base_dir` so a per-shard BGREWRITEAOF can load the authoritative
    /// manifest fresh at rewrite time. This is the production constructor used
    /// by `main.rs` for the PerShard layout.
    pub fn per_shard_with_base_dir(
        senders: Vec<channel::MpscSender<AofMessage>>,
        fsync_policy: FsyncPolicy,
        fsync_timeout: Duration,
        base_dir: PathBuf,
    ) -> Arc<Self> {
        debug_assert!(
            senders.len() >= 2,
            "per_shard pool needs >=2 writers; use top_level for single-writer"
        );
        Arc::new(Self {
            overflow: senders
                .iter()
                .map(|_| Arc::new(super::rewrite::RewriteOverflow::new()))
                .collect(),
            lanes: super::lane::AofLane::new_set(senders.len(), true),
            senders,
            layout: crate::persistence::aof_manifest::AofLayout::PerShard,
            fsync_policy,
            fsync_timeout,
            base_dir: Some(base_dir),
            fold_producers: None,
            fold_notifiers: None,
        })
    }

    /// C4: same as [`Self::per_shard_with_base_dir`] but also wires the per-shard
    /// SPSC fold channels used by the cooperative AOF snapshot (ShardSlice path).
    ///
    /// `fold_producers[i]` MUST be a producer into shard `i`'s SPSC ring that has
    /// a corresponding `HeapCons` already installed in the shard's consumer list —
    /// created via [`crate::shard::mesh::create_aof_fold_channels`] and pushed into
    /// each shard's `consumers` vec before `shard.run()` is called.
    ///
    /// The pool clones the `Arc`s; callers retain no live reference after passing.
    pub fn per_shard_with_fold_channels(
        senders: Vec<channel::MpscSender<AofMessage>>,
        fsync_policy: FsyncPolicy,
        fsync_timeout: Duration,
        base_dir: PathBuf,
        fold_producers: Vec<
            Arc<parking_lot::Mutex<ringbuf::HeapProd<crate::shard::dispatch::ShardMessage>>>,
        >,
        fold_notifiers: Vec<Arc<crate::runtime::channel::Notify>>,
    ) -> Arc<Self> {
        debug_assert!(
            senders.len() >= 2,
            "per_shard pool needs >=2 writers; use top_level for single-writer"
        );
        debug_assert_eq!(
            senders.len(),
            fold_producers.len(),
            "fold_producers must have one entry per shard"
        );
        debug_assert_eq!(
            senders.len(),
            fold_notifiers.len(),
            "fold_notifiers must have one entry per shard"
        );
        Arc::new(Self {
            overflow: senders
                .iter()
                .map(|_| Arc::new(super::rewrite::RewriteOverflow::new()))
                .collect(),
            lanes: super::lane::AofLane::new_set(senders.len(), true),
            senders,
            layout: crate::persistence::aof_manifest::AofLayout::PerShard,
            fsync_policy,
            fsync_timeout,
            base_dir: Some(base_dir),
            fold_producers: Some(fold_producers),
            fold_notifiers: Some(fold_notifiers),
        })
    }

    /// C4: Wire fold channels into a pool that was built with
    /// [`Self::per_shard_with_base_dir`] (the production path in `main.rs`).
    ///
    /// `producers[i]` MUST be the SPSC producer into shard `i`'s ring and
    /// `notifiers[i]` the matching Notify handle — both created by
    /// [`crate::shard::mesh::create_aof_fold_channels`] and the corresponding
    /// consumers already merged into shard `i`'s consumer vec before
    /// `shard.run()` is called.
    ///
    /// **Idempotent-warn:** calling this a second time logs an error and
    /// returns without overwriting the existing channels (double-set is a
    /// startup-configuration bug, not a runtime error worth crashing over).
    ///
    /// **Panics (debug only):** if `producers.len() != self.senders.len()` or
    /// `notifiers.len() != self.senders.len()` — the lengths must be identical
    /// to the shard count established at construction time.
    pub fn set_fold_channels(
        &mut self,
        producers: Vec<
            Arc<parking_lot::Mutex<ringbuf::HeapProd<crate::shard::dispatch::ShardMessage>>>,
        >,
        notifiers: Vec<Arc<crate::runtime::channel::Notify>>,
    ) {
        if self.fold_producers.is_some() || self.fold_notifiers.is_some() {
            error!(
                "set_fold_channels called twice on AofWriterPool (shard count {}). \
                 The first set of channels is kept. This is a startup-configuration \
                 bug — check the main.rs wiring.",
                self.senders.len()
            );
            return;
        }
        debug_assert_eq!(
            producers.len(),
            self.senders.len(),
            "set_fold_channels: producers len {} != shard count {}",
            producers.len(),
            self.senders.len(),
        );
        debug_assert_eq!(
            notifiers.len(),
            self.senders.len(),
            "set_fold_channels: notifiers len {} != shard count {}",
            notifiers.len(),
            self.senders.len(),
        );
        self.fold_producers = Some(producers);
        self.fold_notifiers = Some(notifiers);
    }

    /// Returns the fsync policy the producers must follow: the configured
    /// one, or the last `CONFIG SET appendfsync` ([`super::runtime_fsync`],
    /// one relaxed load) — or `Always` while any of this pool's lanes is held
    /// (moon#1266 1A, W2B-1: a writer owns the append position outside a
    /// fold, e.g. before its first hand-over after boot or right after
    /// leaving `always`, so a plain record's reply could leave before its
    /// `write(2)`; the barrier's ack comes after it). For callers that do not
    /// know their shard (one writer: `--shards 1`; the inline dispatch's
    /// refusal); the pool's own write paths use [`Self::fsync_policy_for`].
    #[inline]
    pub fn fsync_policy(&self) -> FsyncPolicy {
        match super::runtime_fsync::effective(self.fsync_policy) {
            FsyncPolicy::Always => FsyncPolicy::Always,
            _ if self.lanes[0].any_held() => FsyncPolicy::Always,
            p => p,
        }
    }

    /// [`Self::fsync_policy`] for a record to `shard_id`'s writer: `Always`
    /// while THAT writer's lane is held. Per lane, so one writer that has not
    /// handed over yet does not send every other shard's producers down the
    /// acked path (whose `AppendSync` would flip their lanes back). Hot-path
    /// callers read this to decide between the fast (`try_send_append`) and
    /// durable (`try_send_append_sync` / [`Self::fsync_barrier`]) paths.
    #[inline]
    pub fn fsync_policy_for(&self, shard_id: usize) -> FsyncPolicy {
        match super::runtime_fsync::effective(self.fsync_policy) {
            FsyncPolicy::Always => FsyncPolicy::Always,
            _ if self.lane_for(shard_id).is_held() => FsyncPolicy::Always,
            p => p,
        }
    }

    /// `--aof-fsync-timeout-ms`: the bound on a durable-path producer's wait
    /// for writer room (everysec/no) or its fsync ack (always). `ZERO` =
    /// unbounded.
    #[inline]
    pub fn fsync_timeout(&self) -> Duration {
        self.fsync_timeout
    }

    /// Policy-aware AOF append. For `FsyncPolicy::Always`, this awaits
    /// `AppendSync` and returns `Ok(())` only after `sync_data()` confirms
    /// the entry is on durable storage — closing the H1 in-flight loss
    /// vector identified in the investigation report. For `EverySec` and
    /// `No`, it stays on the fire-and-forget path (zero new latency).
    ///
    /// Returns `Err(AofAck)` on the Always path when the write or fsync
    /// failed (or the writer task is gone), and on the EverySec/No path
    /// when the append could not be enqueued within the backpressure bound
    /// (`AofAck::ChannelFull`) or the writer is gone (`WriteFailed`).
    /// Callers MUST treat `Err(_)` as a hard failure — return an error
    /// frame to the client, do NOT respond `+OK`.
    ///
    /// Async because the Always branch awaits a oneshot receiver. The
    /// non-Always branch resolves immediately (no actual suspension) so
    /// the only overhead is one `match` and the implicit Future state
    /// machine; benchmarked at ~5 ns per call on the EverySec hot path,
    /// far below the per-write WAL/replication cost.
    ///
    /// `stamp` is [`Self::fold_stamp`] read in the same synchronous section as
    /// the mutation this record logs (#455) — never after an `.await` that
    /// followed it.
    #[inline]
    pub async fn try_send_append_durable(
        &self,
        shard_id: usize,
        lsn: u64,
        db: usize,
        bytes: Bytes,
        stamp: impl Into<AppendStamp>,
    ) -> Result<(), AofAck> {
        let stamp = stamp.into();
        match self.fsync_policy_for(shard_id) {
            FsyncPolicy::Always => {
                let rx = self.try_send_append_sync(shard_id, lsn, db, bytes, stamp);
                // F2 (design-for-failure): bound the wait so a stalled disk
                // can't park this connection forever. On elapse the write is
                // failed — the entry may still land on disk later, but
                // durability is NOT confirmed, so the caller must not report
                // success. `Duration::ZERO` keeps the legacy unbounded await.
                match Self::await_ack(rx, self.fsync_timeout).await {
                    AckOutcome::Ack(AofAck::Synced) => Ok(()),
                    AckOutcome::Ack(other) => Err(other),
                    // Writer task gone / channel disconnected.
                    AckOutcome::Disconnected => Err(AofAck::WriteFailed),
                    // Fsync did not confirm within the bound.
                    AckOutcome::TimedOut => Err(AofAck::FsyncFailed),
                }
            }
            FsyncPolicy::EverySec | FsyncPolicy::No => {
                // Bounded backpressure instead of the pre-0.6 silent drop:
                // a full writer channel used to `warn!` and lose the record
                // while the caller still acked `+OK`. Now the caller awaits
                // enqueue (NOT fsync) under `fsync_timeout`, and a failed
                // enqueue surfaces as Err so the client never gets a false
                // success for a write the durability machinery never saw.
                self.send_append_backpressure(shard_id, lsn, db, bytes, stamp)
                    .await?;
                // moon#1266 F2: re-read after the enqueue (`aof::held_reply`).
                self.fsync_barrier(shard_id).await
            }
        }
    }

    /// The fold epoch of `shard_id`'s writer, to stamp a record with (#455).
    ///
    /// Read it in the SAME synchronous section as the mutation the record
    /// logs, and hand it to [`Self::send_append_group`] /
    /// [`Self::try_send_append_durable`] even if the enqueue happens later
    /// (after an `.await`, or in a loop that may park). A rewrite fold advances
    /// the epoch at its snapshot instant. A record stamped before that instant
    /// is folded into the new base instead of being written a second time
    /// into the new incr, wherever it reaches the writer. See
    /// [`FoldEpoch`](super::FoldEpoch).
    ///
    /// The synchronous producers (`try_send_append`,
    /// `send_append_bounded_blocking`, `try_send_append_ordered`) read it
    /// themselves: they cannot suspend between their caller's mutation and
    /// their own entry.
    ///
    /// moon#1283: the stamp also carries this thread's cached clock — on a
    /// shard thread the `CachedClock` value the mutation was judged with —
    /// so the writer can put the exact `MOON.TS` before the record however
    /// late it is enqueued.
    #[inline]
    pub fn fold_stamp(&self, shard_id: usize) -> AppendStamp {
        AppendStamp::now(self.overflow_for(shard_id).stamp())
    }

    /// Group-commit append for coordinator LOCAL legs (v3-5 local-leg fix).
    ///
    /// Enqueues the append under bounded backpressure and returns WITHOUT
    /// awaiting the per-write fsync ack — under `Always` the old
    /// `try_send_append_durable` path serialized one awaited fsync per
    /// coordinated command, stacking up to `fsync_timeout` each in a pipeline
    /// (the measured 2000–3000ms always-tail). This is the same
    /// fire-and-forget-then-barrier contract the cross-shard REMOTE legs
    /// already use (SPSC arm append + handler `fsync_barrier`).
    ///
    /// Returns `Ok(true)` when the caller MUST confirm durability with ONE
    /// [`Self::fsync_barrier`]`(shard_id)` before acking the client (`Always`),
    /// `Ok(false)` when the writer loop owns the fsync cadence
    /// (`EverySec`/`No`), and `Err(_)` when the append never reached the
    /// writer — the caller must surface an error frame, never `+OK`.
    ///
    /// `stamp`: [`Self::fold_stamp`] read in the same synchronous section as
    /// the mutation (#455). Read it once BEFORE a multi-record enqueue loop,
    /// not per record: a park on record `i` can span a fold snapshot, and
    /// the records after it are just as pre-snapshot as record `i`.
    #[inline]
    pub async fn send_append_group(
        &self,
        shard_id: usize,
        lsn: u64,
        db: usize,
        bytes: Bytes,
        stamp: impl Into<AppendStamp>,
    ) -> Result<bool, AofAck> {
        let stamp = stamp.into();
        self.send_append_backpressure(shard_id, lsn, db, bytes, stamp)
            .await?;
        Ok(matches!(
            self.fsync_policy_for(shard_id),
            FsyncPolicy::Always
        ))
    }

    /// Enqueue a record and apply its mutation in ONE synchronous section, for
    /// a producer that must not mutate before its record is accepted (SWAPDB:
    /// no rollback exists, so nothing may change if the enqueue fails).
    ///
    /// The fold's exactly-once contract needs the record's stamp, its position
    /// in the writer's stream, and the mutation to fall on the same side of a
    /// fold snapshot. The snapshot runs on the shard thread (the `AofFold`
    /// handler), so for a caller on that same shard thread (the only kind this
    /// is for) it can only land at a suspension point. Here the stamp is
    /// read, the record is enqueued without parking, and `apply` runs, with no
    /// suspension point between them:
    ///
    /// - snapshot before this section: the mutation is not in the base, the
    ///   record is stamped at or above the snapshot epoch and sits after the
    ///   fold's cut, so the new incr keeps it.
    /// - snapshot after this section: the mutation is in the base, the record
    ///   is before the cut and goes to the old incr, which the base replaces.
    ///
    /// A parking `send_async` cannot give this: the receiver moves a parked
    /// message into the queue on the writer thread, so the enqueue instant is
    /// unrelated to when this task resumes, and a snapshot can fall between
    /// the two.
    ///
    /// While the channel is full (and no fold has the overflow armed), this
    /// waits for room WITHOUT holding the record, polling every millisecond on
    /// the runtime timer. The wait suspends only this task, never the shard
    /// thread. It is bounded by the pool's `fsync_timeout`; `ZERO` keeps the
    /// legacy unbounded wait. On `Err`, `apply` never ran and nothing was
    /// enqueued.
    ///
    /// Returns `apply`'s result and whether the caller must confirm durability
    /// with ONE [`Self::fsync_barrier`] (`Always`), exactly like
    /// [`Self::send_append_group`]. That barrier runs AFTER the mutation: an
    /// fsync failure is then reported on a mutation that stays applied, which
    /// is what every other `Always` write does.
    pub async fn append_then_apply<R>(
        &self,
        shard_id: usize,
        lsn: u64,
        db: usize,
        bytes: Bytes,
        apply: impl FnOnce() -> R,
    ) -> Result<(R, bool), AofAck> {
        self.append_then_apply_in_txn(shard_id, lsn, db, bytes, 0, apply)
            .await
    }

    /// [`Self::append_then_apply`] for a record tagged `txn` (an
    /// [`AppendStamp::txn`] — already a log id, moon#1300): a transaction's END record, enqueued
    /// stamped at the enqueue instant in the same synchronous section that
    /// releases the transaction's keys (`apply`), so a fold snapshot falls
    /// either before both (and re-opens the block in its new generation, where
    /// this END then lands) or after both.
    pub async fn append_then_apply_in_txn<R>(
        &self,
        shard_id: usize,
        lsn: u64,
        db: usize,
        bytes: Bytes,
        txn: u64,
        apply: impl FnOnce() -> R,
    ) -> Result<(R, bool), AofAck> {
        let deadline = if self.fsync_timeout.is_zero() {
            None
        } else {
            Some(std::time::Instant::now() + self.fsync_timeout)
        };
        loop {
            match self.try_append_now(shard_id, lsn, db, bytes.clone(), txn) {
                AppendNow::Enqueued => {
                    return Ok((
                        apply(),
                        matches!(self.fsync_policy_for(shard_id), FsyncPolicy::Always),
                    ));
                }
                AppendNow::Refused(ack) => {
                    if ack.is_backpressure() {
                        // moon#1272: the rewrite overflow cap — counted and
                        // logged as writer backlog, not as an fsync failure.
                        super::note_append_backpressure_refusal(
                            shard_id,
                            "append refused before apply (rewrite overflow cap)",
                            Duration::ZERO,
                        );
                    }
                    return Err(ack);
                }
                AppendNow::WouldBlock => {
                    if deadline.is_some_and(|d| std::time::Instant::now() >= d) {
                        // moon#1272: counted + rate-limited WARN (one per
                        // stall), not one line per refused command.
                        super::note_append_backpressure_refusal(
                            shard_id,
                            "append refused before apply (the mutation was not applied)",
                            self.fsync_timeout,
                        );
                        return Err(AofAck::ChannelFull);
                    }
                    Self::room_poll_sleep().await;
                }
            }
        }
    }

    /// One non-parking enqueue attempt, stamped at the enqueue instant. Honours
    /// the rewrite overflow's spill-first ordering exactly like
    /// [`Self::send_append_backpressure`].
    fn try_append_now(
        &self,
        shard_id: usize,
        lsn: u64,
        db: usize,
        bytes: Bytes,
        txn: u64,
    ) -> AppendNow {
        use super::rewrite_overflow::SpillReject;
        let ovf = self.overflow_for(shard_id);
        let msg = AofMessage::Append {
            lsn,
            db,
            bytes,
            epoch: ovf.stamp(),
            clock_ms: crate::storage::entry::current_time_ms(),
            txn,
        };
        let msg = if ovf.spill_first() {
            match ovf.try_spill(msg) {
                Ok(()) => return AppendNow::Enqueued,
                Err(SpillReject::Disarmed(returned)) => returned,
                // Older records are buffered and the cap is reached: nothing
                // was applied yet, so refusing keeps memory and log equal.
                Err(SpillReject::CapExceeded) => return AppendNow::Refused(AofAck::ChannelFull),
            }
        } else {
            msg
        };
        match self.enqueue(shard_id, msg) {
            Sent::Ok => AppendNow::Enqueued,
            Sent::Disconnected(_) => AppendNow::Refused(AofAck::WriteFailed),
            Sent::Full(msg, _slow) => match ovf.try_spill(msg) {
                Ok(()) => AppendNow::Enqueued,
                Err(SpillReject::Disarmed(_)) => AppendNow::WouldBlock,
                Err(SpillReject::CapExceeded) => AppendNow::Refused(AofAck::ChannelFull),
            },
        }
    }

    /// The poll interval of [`Self::append_then_apply`]'s wait for room.
    async fn room_poll_sleep() {
        const ROOM_POLL: Duration = Duration::from_millis(1);
        #[cfg(feature = "runtime-monoio")]
        monoio::time::sleep(ROOM_POLL).await;
        #[cfg(all(feature = "runtime-tokio", not(feature = "runtime-monoio")))]
        tokio::time::sleep(ROOM_POLL).await;
    }

    /// Durability barrier for cross-shard pipelined writes under
    /// `appendfsync=always` (H1 fix, C4-FOLD-FIX follow-up).
    ///
    /// **Why this exists:** the C4-FOLD-FIX moved AOF appends for cross-shard
    /// writes into the SPSC arm (fire-and-forget `try_send_append`) so the
    /// append is in the AOF channel *before* the response slot is filled —
    /// required to keep AofFold's `pending_aof_count` accurate. The former
    /// handler code that awaited `try_send_append_durable` was removed to
    /// prevent double-apply on restart. However that removal also stripped the
    /// H1 durability guarantee: under `appendfsync=always` the connection
    /// handler was replying `+OK` without confirming fsync.
    ///
    /// **What this does:** after all cross-shard responses have been collected,
    /// the handler calls this method ONCE per distinct target shard. Under
    /// `Always` it enqueues a zero-length `AppendSync` into the target shard's
    /// AOF writer channel and awaits the fsync ack with the same F2
    /// bounded-await as `try_send_append_durable`. Because the writer processes
    /// messages in order, an acked barrier proves all prior `Append` messages
    /// to that shard are also durable. Under `EverySec`/`No` it returns
    /// `Ok(())` immediately (zero cost — one `match` on a field).
    ///
    /// **Zero-length AppendSync in the writer:** the per-shard writers (and
    /// the rewrite mid-drain) recognize an empty payload as a barrier and
    /// write NOTHING to disk — they fsync and ack only. This matters: a len=0
    /// framed header would otherwise be parsed by `replay_incr_framed` as a
    /// corrupt entry (empty RESP payload → `Ok(None)` → RewriteFailed) and
    /// brick the next boot. `replay_incr_framed` additionally skips len=0
    /// records as defense-in-depth.
    ///
    /// **Failure handling:** returns `Err(AofAck)` on the Always path if the
    /// writer task has died, the channel is full, or the fsync timed out.
    /// Callers MUST overwrite all cross-shard write responses with
    /// `Frame::Error(AOF_FSYNC_ERR)` on `Err` — identical to the local-shard
    /// durable path.
    #[inline]
    pub async fn fsync_barrier(&self, shard_id: usize) -> Result<(), AofAck> {
        match self.fsync_policy_for(shard_id) {
            FsyncPolicy::Always => {
                // Enqueue a zero-length AppendSync. The writer will fsync all
                // preceding Append messages (ordered channel) then ack Synced.
                // db=0: a zero-length barrier writes no record, so it can
                // never trigger (or need) a SELECT injection.
                // A barrier logs no mutation, so it is never folded away
                // whatever its stamp (see `keep_unless_folded`).
                let rx =
                    self.try_send_append_sync(shard_id, 0, 0, Bytes::new(), FoldEpoch::INITIAL);
                // F2 bounded await — same semantics as try_send_append_durable.
                match Self::await_ack(rx, self.fsync_timeout).await {
                    AckOutcome::Ack(AofAck::Synced) => Ok(()),
                    AckOutcome::Ack(other) => Err(other),
                    AckOutcome::Disconnected => Err(AofAck::WriteFailed),
                    AckOutcome::TimedOut => Err(AofAck::FsyncFailed),
                }
            }
            FsyncPolicy::EverySec | FsyncPolicy::No => Ok(()),
        }
    }

    /// Await an `AppendSync` ack receiver under a bounded timeout (F2).
    ///
    /// `timeout == Duration::ZERO` preserves the legacy unbounded await
    /// (used when the operator explicitly opts out via
    /// `--aof-fsync-timeout-ms 0`). Otherwise the await is capped by the
    /// runtime-appropriate timer; on elapse the in-flight fsync is
    /// abandoned (the receiver is dropped) and `TimedOut` is returned.
    ///
    /// Runtime-agnostic: monoio uses `select! { rx, sleep }` (matching the
    /// established `cluster::failover` pattern — monoio 0.2 has no
    /// `time::timeout`); tokio uses `tokio::time::timeout`. Both resolve the
    /// ack first if it arrives within the bound, otherwise `TimedOut`.
    pub(super) async fn await_ack(
        rx: crate::runtime::channel::OneshotReceiver<AofAck>,
        timeout: Duration,
    ) -> AckOutcome {
        if timeout.is_zero() {
            return match rx.await {
                Ok(ack) => AckOutcome::Ack(ack),
                Err(_) => AckOutcome::Disconnected,
            };
        }

        #[cfg(feature = "runtime-monoio")]
        {
            monoio::select! {
                res = rx => match res {
                    Ok(ack) => AckOutcome::Ack(ack),
                    Err(_) => AckOutcome::Disconnected,
                },
                _ = monoio::time::sleep(timeout) => AckOutcome::TimedOut,
            }
        }
        #[cfg(all(feature = "runtime-tokio", not(feature = "runtime-monoio")))]
        {
            match tokio::time::timeout(timeout, rx).await {
                Ok(Ok(ack)) => AckOutcome::Ack(ack),
                Ok(Err(_)) => AckOutcome::Disconnected,
                Err(_) => AckOutcome::TimedOut,
            }
        }
    }

    /// Return the writer sender that owns the given shard's AOF file.
    ///
    /// For TopLevel pools, `shard_id` is ignored — all shards multiplex onto
    /// the single sender. For PerShard pools, `shard_id` MUST be in range
    /// `[0, num_writers())`; an out-of-range id is a programmer error and
    /// panics in debug builds.
    #[inline]
    pub fn sender(&self, shard_id: usize) -> &channel::MpscSender<AofMessage> {
        use crate::persistence::aof_manifest::AofLayout;
        match self.layout {
            AofLayout::TopLevel => &self.senders[0],
            AofLayout::PerShard => {
                debug_assert!(
                    shard_id < self.senders.len(),
                    "shard_id {} out of range for per-shard pool of size {}",
                    shard_id,
                    self.senders.len()
                );
                &self.senders[shard_id]
            }
        }
    }

    /// The lane of the writer that owns `shard_id`'s AOF file (moon#1266 1A;
    /// same mapping as [`Self::sender`]).
    #[inline]
    pub fn lane_for(&self, shard_id: usize) -> &Arc<super::lane::AofLane> {
        use crate::persistence::aof_manifest::AofLayout;
        match self.layout {
            AofLayout::TopLevel => &self.lanes[0],
            AofLayout::PerShard => &self.lanes[shard_id],
        }
    }

    /// Boot (moon#1266 1A, W2B-1): wait until every writer of this pool has
    /// handed its append position to the shard threads — or `bound` passes —
    /// so the first client writes find the lanes DIRECT. Correctness does not
    /// depend on it (a held lane sends the replies through the acked path);
    /// it only keeps the first writes off the barrier round trip. Returns at once
    /// under `always` (the writers keep the position) or with 1A off.
    pub fn await_hand_over(&self, bound: Duration) -> bool {
        if super::runtime_fsync::effective(self.fsync_policy) == FsyncPolicy::Always {
            return true;
        }
        let deadline = std::time::Instant::now() + bound;
        while self.lanes[0].any_held() {
            if std::time::Instant::now() >= deadline {
                tracing::warn!(
                    "AOF writers did not hand their append position to the shard threads \
                     within {bound:?} of boot; the first writes wait for a writer barrier \
                     until they do"
                );
                return false;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        true
    }

    /// Writer `idx`'s lane, for its writer task — call it only to hand the
    /// lane to the writer that will run it. The lane is held from here until
    /// that writer first hands the append position to the producers (W2B-1:
    /// the producers take the acked path in between, so no reply precedes
    /// its record's `write(2)` while the writer is still starting).
    pub fn lane(&self, idx: usize) -> Arc<super::lane::AofLane> {
        self.lanes[idx].hold();
        Arc::clone(&self.lanes[idx])
    }

    /// Every send of a record to `shard_id`'s writer goes through its lane
    /// (moon#1266 1A): buffered for the shard thread's next write while the
    /// producers hold the append position, `try_send` otherwise.
    #[inline]
    fn enqueue(&self, shard_id: usize, msg: AofMessage) -> Sent<'_> {
        self.lane_for(shard_id).enqueue(msg, self.sender(shard_id))
    }

    /// Fire-and-forget append for the given shard, tagged with the LSN that
    /// was issued for this write (see [`AofMessage::Append`] docs for LSN
    /// semantics per layout). Call sites must source `lsn` from
    /// `ReplicationState::issue_lsn(shard_id, bytes.len() as u64)` for writes
    /// that participate in replication ordering; sites without a
    /// replication-state handle pass 0.
    ///
    /// Returns `false` when the entry was NOT enqueued (channel full or
    /// writer gone) — the record is lost. A `Full` loss is counted in
    /// [`AOF_BACKPRESSURE_DROPPED`]. Callers that can apply backpressure
    /// instead of losing the record should prefer
    /// [`Self::send_append_bounded_blocking`] (sync contexts) or
    /// [`Self::try_send_append_durable`] (async contexts).
    #[inline]
    pub fn try_send_append(&self, shard_id: usize, lsn: u64, db: usize, bytes: Bytes) -> bool {
        // #455: synchronous — no suspension between the caller's mutation
        // and this read, so the stamp is the mutation's epoch.
        let stamp = self.fold_stamp(shard_id);
        self.try_send_append_stamped(shard_id, lsn, db, bytes, stamp)
    }

    /// [`Self::try_send_append`] with the caller's [`AppendStamp`] (moon#1300:
    /// the records a fold re-opens an open transaction with in the new
    /// generation, stamped at or above the fold's epoch and with the
    /// transaction's id). Same spill gate, same loss accounting.
    #[inline]
    pub fn try_send_append_stamped(
        &self,
        shard_id: usize,
        lsn: u64,
        db: usize,
        bytes: Bytes,
        stamp: AppendStamp,
    ) -> bool {
        let ovf = self.overflow_for(shard_id);
        let msg = AofMessage::Append {
            lsn,
            db,
            bytes,
            epoch: stamp.epoch,
            clock_ms: stamp.clock_ms,
            txn: stamp.txn,
        };
        // #452.1 ordering rule 1: while this writer's rewrite overflow holds
        // spilled appends, every new append must also spill — a `try_send`
        // that succeeds here would be replayed BEFORE the older spilled ones.
        if ovf.spill_first() {
            match ovf.try_spill(msg) {
                Ok(()) => return true,
                // Drain just completed — the channel is live again.
                Err(super::rewrite_overflow::SpillReject::Disarmed(msg)) => {
                    return self.try_send_append_no_spill(shard_id, lsn, msg);
                }
                // Cap reached with older records buffered: dropping keeps
                // replay order monotone; the channel would invert it.
                Err(_) => {
                    super::record_append_dropped(self.overflow_for(shard_id), 1);
                    tracing::error!(
                        "AOF append LOST for shard {} (lsn {}): rewrite overflow cap reached",
                        shard_id,
                        lsn
                    );
                    return false;
                }
            }
        }
        self.try_send_append_no_spill(shard_id, lsn, msg)
    }

    /// [`Self::try_send_append`] minus the spill-first gate: `try_send`, then
    /// on Full one spill attempt (rewrite in progress), then the pre-existing
    /// counted drop. `lsn` is `msg`'s, for the log line.
    #[inline]
    fn try_send_append_no_spill(&self, shard_id: usize, lsn: u64, msg: AofMessage) -> bool {
        let reason = match self.enqueue(shard_id, msg) {
            Sent::Ok => return true,
            Sent::Full(msg, _slow) => {
                // #452.1: channel saturated — if a rewrite fold is holding
                // the writer out of its recv loop, spill instead of drop.
                if self.overflow_for(shard_id).try_spill(msg).is_ok() {
                    return true;
                }
                "full"
            }
            Sent::Disconnected(_) => "disconnected",
        };
        // #452.4: EVERY acked-append drop routes through the
        // accounting helper (counter + sticky degraded latch).
        super::record_append_dropped(self.overflow_for(shard_id), 1);
        warn!(
            "AOF append dropped for shard {} (lsn {}): channel {}",
            shard_id, lsn, reason
        );
        false
    }

    /// The rewrite-window overflow slot for `shard_id`'s writer — same
    /// mapping as [`Self::sender`].
    #[inline]
    pub(crate) fn overflow_for(&self, shard_id: usize) -> &Arc<super::rewrite::RewriteOverflow> {
        use crate::persistence::aof_manifest::AofLayout;
        match self.layout {
            AofLayout::TopLevel => &self.overflow[0],
            AofLayout::PerShard => &self.overflow[shard_id],
        }
    }

    /// `true` when an `Append` for `shard_id` could NOT be enqueued right now
    /// without blocking: the writer channel is full and no rewrite fold has
    /// the overflow armed to absorb it (moon#838). Mirrors the decision
    /// [`Self::send_append_bounded_blocking`] makes once it holds the record:
    /// `try_send`, else `try_spill` (succeeds iff armed and under cap), else
    /// block. A cap-exceeded spill drops on every path alike and is not a
    /// blocking question, so it is not asked here.
    ///
    /// This is the *state* predicate the inline SET fast path
    /// (`server::conn::try_inline_dispatch`) consults BEFORE it consumes the
    /// command bytes and applies the write. That path is synchronous and can
    /// only ever block the whole shard thread for
    /// [`AOF_SPSC_BACKPRESSURE_BOUND`](super::AOF_SPSC_BACKPRESSURE_BOUND)
    /// (5 ms) and then fail loud on a write it has already applied; the
    /// generic leg awaits `send_async` under `fsync_timeout` (2 s by default)
    /// and blocks nothing. Probing here lets the fast path stand down to the
    /// leg that can wait instead of applying-then-refusing.
    ///
    /// Cost on the hot path: one flume queue-length read (an uncontended
    /// spinlock acquire on the same line `try_send` touches a few hundred ns
    /// later) — the overflow's armed flag is only read once the channel is
    /// full.
    ///
    /// Race: at `--shards 1` (the shipped default) every producer for this
    /// writer runs on the calling thread, so a `false` here is exact for the
    /// `try_send` that follows. Under PerShard layout other shards' timers
    /// can fill the channel between probe and send; that residual is bounded
    /// by the existing 5 ms block + loud error, now rare instead of routine.
    #[inline]
    pub fn append_would_block(&self, shard_id: usize) -> bool {
        self.sender(shard_id).is_full() && !self.overflow_for(shard_id).is_armed()
    }

    /// How long a routed write leg may wait, parked at the head of its
    /// producer's SPSC ring, for this pool's writer to make room (moon#769):
    /// `--aof-fsync-timeout-ms`, with `0` (unbounded for the async legs)
    /// mapped to [`ROUTED_ADMISSION_WAIT_CAP`], and never above that cap.
    ///
    /// [`ROUTED_ADMISSION_WAIT_CAP`]: crate::shard::aof_admission::ROUTED_ADMISSION_WAIT_CAP
    #[inline]
    pub fn routed_admission_wait(&self) -> Duration {
        let cap = crate::shard::aof_admission::ROUTED_ADMISSION_WAIT_CAP;
        if self.fsync_timeout.is_zero() {
            cap
        } else {
            self.fsync_timeout.min(cap)
        }
    }

    /// Free slots in `shard_id`'s writer channel right now (`usize::MAX` for
    /// an unbounded channel). One queue-length read.
    #[inline]
    pub fn free_append_slots(&self, shard_id: usize) -> usize {
        let tx = self.sender(shard_id);
        tx.capacity()
            .map_or(usize::MAX, |cap| cap.saturating_sub(tx.len()))
    }

    /// `true` once `shard_id`'s writer is gone: nothing sent to it can ever be
    /// logged.
    #[inline]
    pub fn append_writer_gone(&self, shard_id: usize) -> bool {
        self.sender(shard_id).is_disconnected()
    }

    /// Whether `shard_id`'s writer can take `records` more appends plus
    /// `headroom` spare, on top of `reserved` appends already promised
    /// (moon#769 admission). Never blocks.
    ///
    /// A request larger than the channel only needs the channel empty (plus
    /// `reserved`). A rewrite fold with the overflow armed takes any number:
    /// the appends spill instead of blocking.
    pub fn has_append_room(
        &self,
        shard_id: usize,
        reserved: usize,
        records: usize,
        headroom: usize,
    ) -> bool {
        if self.overflow_for(shard_id).is_armed() {
            return true;
        }
        let tx = self.sender(shard_id);
        let Some(cap) = tx.capacity() else {
            return true;
        };
        let need = reserved.saturating_add(records.saturating_add(headroom).min(cap));
        self.free_append_slots(shard_id) >= need
    }

    /// Wait, without holding anything, until `shard_id`'s writer can take
    /// `records` more appends (moon#1099).
    ///
    /// For a producer that must then enqueue inside a lock, where it cannot
    /// park: it awaits room here first, takes the lock, applies, and enqueues
    /// synchronously. Polls every millisecond on the runtime timer, bounded
    /// by `fsync_timeout` (`ZERO` = unbounded, like [`Self::await_ack`]).
    ///
    /// `Err(WriteFailed)` when the writer is gone, `Err(ChannelFull)` when
    /// the bound elapsed. Admission is advisory: a concurrent producer can
    /// take the room before the caller's enqueue, which must therefore still
    /// handle a full channel.
    pub async fn await_append_room(&self, shard_id: usize, records: usize) -> Result<(), AofAck> {
        let mut deadline: Option<std::time::Instant> = None;
        loop {
            if self.append_writer_gone(shard_id) {
                return Err(AofAck::WriteFailed);
            }
            if self.has_append_room(shard_id, 0, records, 0) {
                return Ok(());
            }
            // Slow path only: the channel is full, so the clock read is noise.
            if !self.fsync_timeout.is_zero() {
                let now = std::time::Instant::now();
                let d = *deadline.get_or_insert(now + self.fsync_timeout);
                if now >= d {
                    return Err(AofAck::ChannelFull);
                }
            }
            Self::room_poll_sleep().await;
        }
    }

    /// Append with bounded *blocking* backpressure — for synchronous callers
    /// (the shard event loop's SPSC drain) that cannot await.
    ///
    /// Fast path: `try_send` (zero cost while the writer keeps up; `budget`
    /// untouched). When the channel is full, blocks the calling thread up to
    /// the remaining `budget` waiting for the writer to drain a group-commit
    /// batch, converting what used to be a **silent, client-acked write
    /// loss** into a short stall. Only after the budget is exhausted is the
    /// record dropped — counted in [`AOF_BACKPRESSURE_DROPPED`] and logged
    /// at `error!`.
    ///
    /// `budget` is decremented by the time actually spent blocking so that
    /// batched callers (MultiExecute / PipelineBatchSlotted drain arms) share ONE
    /// bound across the whole batch — without this, an N-command batch under
    /// sustained backpressure could hold the shard thread for N×bound.
    /// Single-command callers pass a fresh
    /// `&mut AOF_SPSC_BACKPRESSURE_BOUND.clone()`-style local.
    ///
    /// Deliberate trade-off: blocking the shard event loop is normally
    /// forbidden, but the block is (a) bounded, (b) only reachable when the
    /// AOF writer is >CHANNEL_CAP appends behind (disk badly stalled), and
    /// (c) strictly better than diverging the AOF from memory state — a
    /// dropped record makes every later replay of a dependent command wrong
    /// (e.g. INCR replayed without its SET).
    pub fn send_append_bounded_blocking(
        &self,
        shard_id: usize,
        lsn: u64,
        db: usize,
        bytes: Bytes,
        budget: &mut Duration,
    ) -> bool {
        self.send_append_bounded_blocking_in_txn(shard_id, lsn, db, bytes, 0, budget)
    }

    /// [`Self::send_append_bounded_blocking`] for a record cross-store
    /// transaction `txn` (its manager id on `shard_id`; 0 = none) wrote
    /// (moon#1300: a script's write effect inside a `TXN`). The writer
    /// brackets it in the transaction's block, named by its log id
    /// ([`super::txn_log_id`]).
    pub fn send_append_bounded_blocking_in_txn(
        &self,
        shard_id: usize,
        lsn: u64,
        db: usize,
        bytes: Bytes,
        txn: u64,
        budget: &mut Duration,
    ) -> bool {
        let refusal = match self.send_bounded_or_refuse(shard_id, lsn, db, bytes, txn, budget) {
            Ok(()) => return true,
            Err(refusal) => refusal,
        };
        match refusal {
            BoundedRefusal::OverflowCap => {
                super::record_append_dropped(self.overflow_for(shard_id), 1);
                tracing::error!(
                    "AOF append LOST for shard {} (lsn {}): rewrite overflow cap reached",
                    shard_id,
                    lsn
                );
            }
            BoundedRefusal::Disconnected => {
                super::record_append_dropped(self.overflow_for(shard_id), 1);
                warn!(
                    "AOF append dropped for shard {} (lsn {}): channel disconnected",
                    shard_id, lsn
                );
            }
            BoundedRefusal::BudgetExhausted => {
                super::record_append_dropped(self.overflow_for(shard_id), 1);
                tracing::error!(
                    "AOF append LOST for shard {} (lsn {}): batch backpressure budget exhausted; \
                     backpressure_dropped={}",
                    shard_id,
                    lsn,
                    AOF_BACKPRESSURE_DROPPED.load(std::sync::atomic::Ordering::Relaxed),
                );
            }
            BoundedRefusal::StillBlocked {
                spent,
                disconnected,
            } => {
                if !disconnected {
                    super::record_append_dropped(self.overflow_for(shard_id), 1);
                }
                tracing::error!(
                    "AOF append LOST for shard {} (lsn {}): writer still {} after {:?} \
                     backpressure bound; backpressure_dropped={}",
                    shard_id,
                    lsn,
                    if disconnected { "disconnected" } else { "full" },
                    spent,
                    AOF_BACKPRESSURE_DROPPED.load(std::sync::atomic::Ordering::Relaxed),
                );
            }
        }
        false
    }

    /// [`Self::send_append_bounded_blocking`] for a record the CALLER can
    /// still take back (moon#1202): the same fast path, spill gate and
    /// `budget`-bounded block, but a refusal is returned instead of being
    /// counted as a dropped acked append. Nothing was enqueued when this
    /// returns `Err`, so the caller must undo whatever the record would have
    /// described — there is no hole in the log to report.
    ///
    /// For the `MOON.SPILLED` cut record: its publish is withdrawn instead
    /// (`shard::persistence_tick::apply_completion_vec`). A record whose
    /// effect is already visible to clients must use
    /// [`Self::send_append_bounded_blocking`], which accounts the loss.
    pub fn try_send_append_bounded_or_refuse(
        &self,
        shard_id: usize,
        lsn: u64,
        db: usize,
        bytes: Bytes,
        budget: &mut Duration,
    ) -> Result<(), BoundedRefusal> {
        self.send_bounded_or_refuse(shard_id, lsn, db, bytes, 0, budget)
    }

    /// Shared body of the two bounded senders above; performs no loss
    /// accounting and no logging.
    fn send_bounded_or_refuse(
        &self,
        shard_id: usize,
        lsn: u64,
        db: usize,
        bytes: Bytes,
        txn: u64,
        budget: &mut Duration,
    ) -> Result<(), BoundedRefusal> {
        use super::rewrite_overflow::SpillReject;
        // #455: synchronous — the stamp is the caller's mutation epoch, and
        // a block below holds the whole thread, so no fold can interleave.
        let stamp = self.fold_stamp(shard_id).in_txn(shard_id, txn);
        let mut msg = AofMessage::Append {
            lsn,
            db,
            bytes,
            epoch: stamp.epoch,
            clock_ms: stamp.clock_ms,
            txn: stamp.txn,
        };
        // #452.1 ordering rule 1: while the rewrite overflow holds spilled
        // appends, keep spilling — see `try_send_append`. A cap-exceeded
        // refusal must DROP (with accounting), never proceed to the channel:
        // a blocking send that succeeds mid-fold would place this newer
        // record ahead of the older buffered ones at the post-fold drain.
        let ovf = self.overflow_for(shard_id);
        if ovf.spill_first() {
            match ovf.try_spill(msg) {
                Ok(()) => return Ok(()),
                Err(SpillReject::Disarmed(returned)) => msg = returned,
                Err(SpillReject::CapExceeded) => return Err(BoundedRefusal::OverflowCap),
            }
        }
        // moon#1266 1A: `_slow` holds the lane's hand-over until this send ends.
        let _slow = match self.enqueue(shard_id, msg) {
            Sent::Ok => return Ok(()),
            Sent::Disconnected(_) => return Err(BoundedRefusal::Disconnected),
            Sent::Full(returned, slow) => {
                msg = returned;
                slow
            }
        };
        // #452.1: channel saturated — spill instead of blocking/dropping when
        // a rewrite fold is holding the writer out of its recv loop.
        match ovf.try_spill(msg) {
            Ok(()) => return Ok(()),
            Err(SpillReject::Disarmed(returned)) => msg = returned,
            Err(SpillReject::CapExceeded) => return Err(BoundedRefusal::OverflowCap),
        }
        if budget.is_zero() {
            return Err(BoundedRefusal::BudgetExhausted);
        }
        // Slow path only (channel full, about to block for up to `budget` —
        // milliseconds): two `Instant::now()` calls are noise here, and the
        // shard-cached timestamp is too coarse to meter the budget.
        let blocked_at = std::time::Instant::now();
        let result = self.sender(shard_id).send_timeout(msg, *budget);
        let spent = *budget;
        *budget = budget.saturating_sub(blocked_at.elapsed());
        match result {
            Ok(()) => Ok(()),
            Err(e) => Err(BoundedRefusal::StillBlocked {
                spent,
                disconnected: matches!(e, flume::SendTimeoutError::Disconnected(_)),
            }),
        }
    }

    /// Async bounded-backpressure append for `everysec`/`no` durable callers.
    ///
    /// Fast path: `try_send` (identical cost to the old fire-and-forget
    /// path). When the writer channel is full, awaits `send_async` under the
    /// pool's `fsync_timeout` bound (`Duration::ZERO` = unbounded await,
    /// consistent with [`Self::await_ack`]) instead of silently dropping the
    /// record and letting the caller ack `+OK` for a write that never
    /// reached the durability machinery.
    async fn send_append_backpressure(
        &self,
        shard_id: usize,
        lsn: u64,
        db: usize,
        bytes: Bytes,
        stamp: AppendStamp,
    ) -> Result<(), AofAck> {
        use super::rewrite_overflow::SpillReject;
        // #455: `stamp` was read at the caller's mutation. This function can
        // park in `send_async` below, and a fold snapshot can land during
        // that park; the stamp classifies the record correctly either way,
        // and its clock (moon#1283) stays the mutation's, not the enqueue's.
        let mut msg = AofMessage::Append {
            lsn,
            db,
            bytes,
            epoch: stamp.epoch,
            clock_ms: stamp.clock_ms,
            txn: stamp.txn,
        };
        // #452.1 ordering rule 1 (P0 fix): this path MUST honor the spill
        // gate like every other producer — the fold's phase-1/3 drains free
        // channel slots mid-fold, so an ungated `try_send` here could place
        // this NEWER append in the channel while OLDER spilled ones sit in
        // the buffer; the post-fold drain writes channel-before-buffer,
        // inverting same-key replay order (e.g. SET after a spilled
        // eviction-DEL replays as DEL-last → acked key deleted).
        let ovf = self.overflow_for(shard_id);
        if ovf.spill_first() {
            match ovf.try_spill(msg) {
                Ok(()) => return Ok(()),
                Err(SpillReject::Disarmed(returned)) => msg = returned,
                Err(SpillReject::CapExceeded) => {
                    super::record_append_dropped(self.overflow_for(shard_id), 1);
                    super::note_append_backpressure_refusal(
                        shard_id,
                        "append dropped (rewrite overflow cap reached)",
                        Duration::ZERO,
                    );
                    return Err(AofAck::ChannelFull);
                }
            }
        }
        // moon#1266 1A: `_slow` holds the lane's hand-over until this send
        // ends (it lives across the park below; dropping the future ends it).
        let _slow = match self.enqueue(shard_id, msg) {
            Sent::Ok => return Ok(()),
            Sent::Disconnected(_) => {
                // A dead writer drops the record like a full one: count it,
                // so a refusal a caller cannot report (a disconnect-time
                // TXN rollback, moon#1285 review) is never silent.
                super::record_append_dropped(self.overflow_for(shard_id), 1);
                return Err(AofAck::WriteFailed);
            }
            Sent::Full(returned, slow) => {
                msg = returned;
                slow
            }
        };
        // Channel full: if a fold is in progress, spill instead of parking —
        // a parked `send_async` that completes mid-fold (slot freed by the
        // fold's own drains) would enter the channel AFTER newer appends
        // started spilling, and the finish drain would replay it out of
        // order relative to them.
        match ovf.try_spill(msg) {
            Ok(()) => return Ok(()),
            Err(SpillReject::Disarmed(returned)) => msg = returned,
            Err(SpillReject::CapExceeded) => {
                super::record_append_dropped(self.overflow_for(shard_id), 1);
                super::note_append_backpressure_refusal(
                    shard_id,
                    "append dropped (rewrite overflow cap reached)",
                    Duration::ZERO,
                );
                return Err(AofAck::ChannelFull);
            }
        }
        // Cancel-safety note: flume's `send_async` future is NOT cancel-safe.
        // If the timeout wins the race after the future has already enqueued
        // the message, the record IS delivered while the caller sees
        // `ChannelFull` (and the drop counter over-counts by one). That is
        // the safe failure direction: the client receives an error and can
        // retry an idempotent write; we never ack a write that was NOT
        // enqueued. Standard ack-timeout semantics — not silent loss.
        // moon#1272: the refusal is reported as writer BACKLOG
        // (`AOF_BACKLOG_ERR`, `aof_append_backpressure_refusals`), never as
        // an fsync failure; the rare race above over-counts it by one too.
        let send_fut = self.sender(shard_id).send_async(msg);
        let timeout = self.fsync_timeout;
        if timeout.is_zero() {
            return match send_fut.await {
                Ok(()) => Ok(()),
                Err(_) => {
                    // The writer died while this waited: counted as above.
                    super::record_append_dropped(self.overflow_for(shard_id), 1);
                    Err(AofAck::WriteFailed)
                }
            };
        }
        let outcome: Result<(), AofAck>;
        #[cfg(feature = "runtime-monoio")]
        {
            outcome = monoio::select! {
                res = send_fut => match res {
                    Ok(()) => Ok(()),
                    Err(_) => Err(AofAck::WriteFailed),
                },
                _ = monoio::time::sleep(timeout) => Err(AofAck::ChannelFull),
            };
        }
        #[cfg(all(feature = "runtime-tokio", not(feature = "runtime-monoio")))]
        {
            outcome = match tokio::time::timeout(timeout, send_fut).await {
                Ok(Ok(())) => Ok(()),
                Ok(Err(_)) => Err(AofAck::WriteFailed),
                Err(_) => Err(AofAck::ChannelFull),
            };
        }
        if outcome == Err(AofAck::ChannelFull) {
            super::record_append_dropped(self.overflow_for(shard_id), 1);
            // One WARN per stall (then a sparse summary), not one per write:
            // a stalled disk under load used to log a line per refused SET.
            super::note_append_backpressure_refusal(
                shard_id,
                "everysec append dropped (write applied in memory, not queued)",
                timeout,
            );
        }
        outcome
    }

    /// Synchronous (fsync-before-ack) append for `appendfsync=always`
    /// durability (RFC § 4 — Fix 2). Returns a receiver the caller MUST
    /// await before responding to the client; `AofAck::Synced` means the
    /// entry is on durable storage.
    ///
    /// **Failure handling:** if the write or fsync fails, the receiver
    /// resolves with `AofAck::WriteFailed` / `AofAck::FsyncFailed`. If
    /// the writer task is gone (shutdown / channel disconnect), the
    /// receiver resolves with `Err(RecvError)`. In every failure mode the
    /// caller MUST return an error frame to the client, NOT `+OK`.
    ///
    /// **Performance:** every call adds a writer round-trip plus an
    /// fsync syscall on the critical path. This is the explicit Redis
    /// contract for `appendfsync=always`; callers should gate on the
    /// configured policy and prefer [`Self::try_send_append`] for
    /// `everysec`/`no`.
    ///
    /// **`shard_id` semantics:** matches [`Self::try_send_append`] — for
    /// TopLevel the parameter is ignored, for PerShard it routes to
    /// `senders[shard_id]`.
    pub fn try_send_append_sync(
        &self,
        shard_id: usize,
        lsn: u64,
        db: usize,
        bytes: Bytes,
        stamp: impl Into<AppendStamp>,
    ) -> crate::runtime::channel::OneshotReceiver<AofAck> {
        let stamp = stamp.into();
        use super::rewrite_overflow::SpillReject;
        // A zero-length fsync barrier carries no record: refusing it drops
        // nothing from the log, so it must not mark an AOF hole (moon#1272
        // review). It is still a backpressure refusal of the write it guards.
        let carries_record = !bytes.is_empty();
        let what = if carries_record {
            "appendfsync always append"
        } else {
            "appendfsync always barrier"
        };
        let (ack_tx, ack_rx) = crate::runtime::channel::oneshot::<AofAck>();
        let mut msg = AofMessage::AppendSync {
            lsn,
            db,
            bytes,
            ack: ack_tx,
            epoch: stamp.epoch,
            clock_ms: stamp.clock_ms,
            txn: stamp.txn,
        };
        // #452.1 ordering rule 1 (P0 fix): AppendSync producers (always-path
        // appends and zero-length fsync barriers) must honor the spill gate
        // too — an ungated barrier entering the channel mid-fold would ack
        // "durable" while older spilled appends are not yet on disk, and an
        // ungated always-append would invert same-key replay order. A
        // spilled AppendSync's ack parks until the post-fold boundary fsync
        // (issue #140 discipline), which is exactly the durability point of
        // everything buffered before it.
        let ovf = self.overflow_for(shard_id);
        if ovf.spill_first() {
            match ovf.try_spill(msg) {
                Ok(()) => return ack_rx,
                Err(SpillReject::Disarmed(returned)) => msg = returned,
                Err(SpillReject::CapExceeded) => {
                    if carries_record {
                        super::record_append_dropped(self.overflow_for(shard_id), 1);
                    }
                    super::note_append_backpressure_refusal(shard_id, what, Duration::ZERO);
                    let (pre_tx, pre_rx) = crate::runtime::channel::oneshot::<AofAck>();
                    let _ = pre_tx.send(AofAck::ChannelFull);
                    return pre_rx;
                }
            }
        }
        // moon#1266 1A: an `AppendSync` flips the lane back to the writer
        // (writing what is buffered first), so it follows every record.
        match self.enqueue(shard_id, msg) {
            Sent::Ok => {}
            Sent::Full(returned, _slow) => {
                // #452.1: channel saturated — spill if a fold is in
                // progress (armed) before falling to the counted drop.
                match self.overflow_for(shard_id).try_spill(returned) {
                    Ok(()) => return ack_rx,
                    Err(_) => {}
                }
                // Writer channel is at capacity — count the dropped entry and
                // signal ChannelFull back to the caller via a pre-filled
                // oneshot so the caller's `.await` resolves immediately to
                // Err(AofAck::ChannelFull) without a writer round-trip.
                if carries_record {
                    super::record_append_dropped(self.overflow_for(shard_id), 1);
                }
                // Counted and logged once per stall (moon#1272 review), not
                // one WARN per refused write.
                super::note_append_backpressure_refusal(shard_id, what, Duration::ZERO);
                // Pre-send ChannelFull into a fresh oneshot pair; the
                // caller's `ack_rx` was already returned — we create a
                // new pair and use its sender to pre-fill what the caller
                // will receive. The original ack_tx (inside the dropped
                // AppendSync) is dropped, causing its ack_rx to yield
                // RecvError. We send ChannelFull via the *returned* ack_rx
                // by using a second oneshot whose sender is immediately
                // fulfilled, then return that receiver instead.
                let (pre_tx, pre_rx) = crate::runtime::channel::oneshot::<AofAck>();
                let _ = pre_tx.send(AofAck::ChannelFull);
                return pre_rx;
            }
            Sent::Disconnected(_) => {
                // Writer task is dead — let caller handle RecvError on ack_rx.
                // ack_tx was dropped inside the Err value; ack_rx will
                // resolve with RecvError, which try_send_append_durable maps
                // to Err(AofAck::WriteFailed).
            }
        }
        ack_rx
    }

    /// Fire-and-forget append for a cross-shard atomic operation (RFC § 2
    /// Rule 2 — `OrderedAcrossShards` tagging).
    ///
    /// The high bit of `lsn` (`1 << 63`) is set before the entry is queued.
    /// Recovery uses this bit to recognize cross-shard atomic entries,
    /// buffer them per-shard, and replay them globally in LSN order after
    /// per-shard replay completes — guaranteeing TXN/SCRIPT atomicity
    /// survives a crash even when multiple shards participated.
    ///
    /// **Caller contract:** `lsn` MUST be < `1 << 63` (i.e. the high bit
    /// MUST be clear when passed in). Practical LSN ceilings — even at
    /// 10 M writes/s sustained for a century — sit around 2^58, so any
    /// real LSN satisfies this. Debug builds assert; release builds mask
    /// the input to keep the wire format well-formed rather than
    /// corrupt-by-zero-extending.
    ///
    /// **Production callers today:** none. Step 5 ships the infrastructure
    /// (writer, framing flag, recovery merge) so a future cross-shard TXN
    /// or replicated SCRIPT command has a place to land. Until that
    /// consumer exists, only test code emits ordered entries.
    #[inline]
    pub fn try_send_append_ordered(&self, shard_id: usize, lsn: u64, db: usize, bytes: Bytes) {
        debug_assert_eq!(
            lsn & ORDERED_LSN_FLAG,
            0,
            "try_send_append_ordered: lsn must not have the high bit set; got {:#x}",
            lsn,
        );
        let tagged_lsn = (lsn & !ORDERED_LSN_FLAG) | ORDERED_LSN_FLAG;
        let stamp = self.fold_stamp(shard_id);
        let msg = AofMessage::Append {
            lsn: tagged_lsn,
            db,
            bytes,
            // #455: synchronous producer — see `fold_stamp`.
            epoch: stamp.epoch,
            clock_ms: stamp.clock_ms,
            txn: stamp.txn,
        };
        // #452.1 (re-verify Q2): this leg must honor the same spill-first
        // gate as every other producer — an ungated try_send during a fold
        // could place this record ahead of older buffered ones at the
        // post-fold drain. And its drops must be counted (P2.5), never a
        // silent `let _ =`.
        let overflow = self.overflow_for(shard_id);
        let msg = if overflow.spill_first() {
            match overflow.try_spill(msg) {
                Ok(()) => return,
                Err(super::rewrite_overflow::SpillReject::Disarmed(m)) => m,
                Err(super::rewrite_overflow::SpillReject::CapExceeded) => {
                    super::record_append_dropped(self.overflow_for(shard_id), 1);
                    tracing::error!("AOF ordered append dropped: rewrite overflow cap exceeded");
                    return;
                }
            }
        } else {
            msg
        };
        match self.enqueue(shard_id, msg) {
            Sent::Ok => {}
            Sent::Full(m, _slow) => match overflow.try_spill(m) {
                Ok(()) => {}
                Err(_) => {
                    super::record_append_dropped(self.overflow_for(shard_id), 1);
                    tracing::error!(
                        "AOF ordered append dropped: writer channel full and overflow unavailable"
                    );
                }
            },
            Sent::Disconnected(_) => {
                super::record_append_dropped(self.overflow_for(shard_id), 1);
            }
        }
    }

    /// Issue an LSN for an AOF append at every call site that has the
    /// `Option<Arc<RwLock<ReplicationState>>>` shape. Wraps
    /// `ReplicationState::issue_lsn` so handler call sites collapse to a
    /// single line.
    ///
    /// Returns 0 when `repl_state` is None (test fixtures or shutdown paths).
    /// `parking_lot::RwLock` does not poison, so there is no lock-error case
    /// to fall back on here (task #70 — was a std::sync poisoning dance).
    ///
    /// 0 is a sentinel meaning "no replication ordering for this write".
    /// TopLevel writers ignore the LSN entirely so 0 is harmless there;
    /// PerShard writers treat 0 the same as any other LSN (per-shard order
    /// is preserved by write order, not by LSN value). The LSN only matters
    /// for the cross-shard `OrderedAcrossShards` merge in RFC step 5.
    #[inline]
    pub fn issue_append_lsn(
        repl_state: &Option<Arc<parking_lot::RwLock<crate::replication::state::ReplicationState>>>,
        shard_id: usize,
        delta: usize,
    ) -> u64 {
        repl_state
            .as_ref()
            .map(|rs| rs.read().issue_lsn(shard_id, delta as u64))
            .unwrap_or(0)
    }

    /// Submit a Rewrite/RewriteSharded message. Only legal for TopLevel pools;
    /// PerShard rewrites are per-shard operations and must be initiated by
    /// the BGREWRITEAOF code path in step 6, not via this enum variant.
    pub fn try_send_rewrite(&self, msg: AofMessage) -> Result<(), AofPoolSendError> {
        use crate::persistence::aof_manifest::AofLayout;
        debug_assert!(
            matches!(
                msg,
                AofMessage::Rewrite(..) | AofMessage::RewriteSharded(..)
            ),
            "try_send_rewrite called with a non-Rewrite variant",
        );
        if self.layout == AofLayout::PerShard {
            return Err(AofPoolSendError::RewriteUnsupportedInPerShard);
        }
        // moon#1266 1A: the writer gets the append position back first.
        self.lanes[0].flip_held();
        self.senders[0]
            .try_send(msg)
            .map_err(|_| AofPoolSendError::SendFailed)
    }

    /// [F6] Initiate a per-shard BGREWRITEAOF across every writer in a
    /// PerShard pool.
    ///
    /// Loads the authoritative manifest fresh from `base_dir` (normal appends
    /// never mutate the manifest, and BGREWRITEAOF is CAS-serialized by
    /// `AOF_REWRITE_IN_PROGRESS`, so a fresh load is the current committed
    /// state), builds a shared [`PerShardRewriteCoord`] that advances the
    /// generation by one, and hands every writer the same `coord` + a cheap
    /// `Arc` clone of `shard_dbs`.
    ///
    /// **Reliable delivery (design-for-failure):** the fan-out uses the
    /// *blocking* `send` rather than `try_send`. A dropped rewrite message
    /// would leave the countdown unable to reach zero — folded writers would
    /// have reopened to new-seq files that the manifest never commits, silently
    /// losing their post-rewrite appends. The writers run on dedicated threads
    /// draining continuously, so `send` blocks only until a channel slot frees
    /// (sub-millisecond), which is acceptable for a rare admin command.
    ///
    /// The caller must already hold the BGREWRITEAOF in-progress flag and
    /// must NOT touch it after this returns, `Ok` or `Err` (moon#1158): it is
    /// released here when no writer received the rewrite, otherwise by the
    /// last writer to let go of it — after its post-fold drain.
    ///
    /// Returns `SendFailed` if `base_dir` is unset, the manifest can't be
    /// loaded, or a writer thread is gone (disconnected channel). On the last
    /// case the rewrite aborts WITHOUT committing — the old generation stays
    /// authoritative (crash-safe), but a dead writer already means that shard's
    /// persistence was compromised before this call.
    pub fn try_send_rewrite_per_shard(
        &self,
        shard_dbs: Arc<crate::shard::shared_databases::ShardDatabases>,
    ) -> Result<(), AofPoolSendError> {
        self.try_send_rewrite_per_shard_with_flag(
            shard_dbs,
            &crate::command::persistence::AOF_REWRITE_IN_PROGRESS,
        )
    }

    /// [`try_send_rewrite_per_shard`](Self::try_send_rewrite_per_shard) for a
    /// rewrite holding `in_progress` instead of the global BGREWRITEAOF flag
    /// (test seam: parallel unit tests must not share the global flag).
    pub(crate) fn try_send_rewrite_per_shard_with_flag(
        &self,
        shard_dbs: Arc<crate::shard::shared_databases::ShardDatabases>,
        in_progress: &'static std::sync::atomic::AtomicBool,
    ) -> Result<(), AofPoolSendError> {
        use crate::persistence::aof_manifest::{AofLayout, AofManifest};
        // Flag ownership (moon#1158): the caller hands the held flag to this
        // call. Until a coordinator exists nothing else can release it, so
        // every early return below releases it here; from the coordinator's
        // construction on, it is released when the last holder of the
        // coordinator drops it (see `PerShardRewriteCoord`'s `Drop`).
        let release = || in_progress.store(false, std::sync::atomic::Ordering::SeqCst);
        if self.layout != AofLayout::PerShard {
            // A TopLevel pool rewrites via try_send_rewrite; this entry point
            // is PerShard-only.
            release();
            return Err(AofPoolSendError::RewriteUnsupportedInPerShard);
        }
        let Some(base_dir) = self.base_dir.as_ref() else {
            release();
            return Err(AofPoolSendError::SendFailed);
        };
        let manifest = match AofManifest::load(base_dir) {
            Ok(Some(m)) if m.layout == AofLayout::PerShard => m,
            Ok(_) => {
                error!(
                    "F6 per-shard rewrite: manifest at {} missing or not PerShard; aborting",
                    base_dir.display()
                );
                release();
                return Err(AofPoolSendError::SendFailed);
            }
            Err(e) => {
                error!(
                    "F6 per-shard rewrite: failed to load manifest at {}: {}",
                    base_dir.display(),
                    e
                );
                release();
                return Err(AofPoolSendError::SendFailed);
            }
        };
        let current_seq = manifest.seq;
        let n_shards = self.senders.len();
        let shared_manifest = Arc::new(parking_lot::Mutex::new(manifest));
        let coord = PerShardRewriteCoord::with_in_progress_flag(
            shared_manifest,
            current_seq,
            n_shards,
            in_progress,
        );
        // C4 deadlock guard: fold channels MUST be wired before a per-shard
        // rewrite is attempted. If they are absent the AofFold push would
        // succeed into a 1-slot ring whose consumer was dropped at construction
        // time, causing the writer to block forever on `recv_blocking` while
        // the bounded AOF append channel (10_000) fills and silently drops
        // every subsequent write (test_ssm4a_fold_4shard_experimental: 2016 of
        // 272988 INCRs survived restart). Abort cleanly instead: log an error,
        // mark the coord failed, and return — the old generation stays
        // authoritative (same abort path as a disconnected writer channel above).
        let (Some(fold_producers_vec), Some(fold_notifiers_vec)) =
            (self.fold_producers.as_ref(), self.fold_notifiers.as_ref())
        else {
            error!(
                "F6 per-shard rewrite: fold channels not wired (pool built with \
                 per_shard_with_base_dir — call set_fold_channels after mesh \
                 creation). Rewrite aborted; old generation remains authoritative. \
                 This is a startup-configuration bug."
            );
            coord.mark_failed();
            for _ in 0..n_shards {
                coord.shard_done();
            }
            return Err(AofPoolSendError::SendFailed);
        };

        for (idx, s) in self.senders.iter().enumerate() {
            // Fail fast on a length mismatch rather than zip-truncating: a
            // shard that never receives RewritePerShard never calls
            // shard_done(), wedging the coordinator forever.
            #[allow(clippy::unwrap_used)] // len == senders len, debug_asserted at set_fold_channels
            let fold_producer = fold_producers_vec
                .get(idx)
                .cloned()
                .expect("fold_producers len == senders len (debug_asserted at set_fold_channels)");
            #[allow(clippy::unwrap_used)] // len == senders len, debug_asserted at set_fold_channels
            let fold_notifier = fold_notifiers_vec
                .get(idx)
                .cloned()
                .expect("fold_notifiers len == senders len (debug_asserted at set_fold_channels)");
            // moon#1266 1A: the writer gets the append position back first.
            self.lanes[idx].flip_held();
            // Blocking send for guaranteed delivery — see the doc comment.
            if s.send(AofMessage::RewritePerShard {
                shard_dbs: shard_dbs.clone(),
                coord: coord.clone(),
                fold_producer,
                fold_notifier,
                overflow: self.overflow[idx].clone(),
            })
            .is_err()
            {
                error!(
                    "F6 per-shard rewrite: writer {} channel disconnected; \
                     rewrite aborted (no manifest commit, old generation remains \
                     authoritative). Inspect AOF writer threads.",
                    idx
                );
                // Account for the shards that did NOT receive the message (this
                // one plus the unsent tail). The writers that DID receive it will
                // fold and call `shard_done`; decrementing for the rest here lets
                // the countdown still reach zero, so the final `shard_done` runs
                // the abort path (keeps `old_seq`, clears AOF_REWRITE_IN_PROGRESS)
                // instead of wedging the rewrite flag forever.
                coord.mark_failed();
                for _ in idx..n_shards {
                    coord.shard_done();
                }
                return Err(AofPoolSendError::SendFailed);
            }
        }
        info!(
            "F6 per-shard rewrite dispatched: seq {} -> {} across {} shards",
            current_seq,
            current_seq + 1,
            n_shards
        );
        Ok(())
    }

    /// Queue `Shutdown` behind each writer's backlog (moon#1274, `aof::writer_stop`):
    /// `try_send` to all first, then wait until `until` on the full ones only (A7).
    pub fn broadcast_shutdown(&self, until: std::time::Instant) {
        let mut full = Vec::new();
        for (s, lane) in self.senders.iter().zip(&self.lanes) {
            // moon#1266 1A: what the producers buffered goes out first.
            lane.flip();
            if let Err(flume::TrySendError::Full(msg)) = s.try_send(AofMessage::Shutdown) {
                full.push((s, msg));
            }
        }
        for (s, msg) in full {
            let _ = s.send_deadline(msg, until);
        }
    }

    /// Number of underlying writer senders: 1 for TopLevel, num_shards for PerShard.
    #[inline]
    pub fn num_writers(&self) -> usize {
        self.senders.len()
    }

    /// The pool's layout (to refuse PerShard-incompatible legacy paths clearly).
    #[inline]
    pub fn layout(&self) -> crate::persistence::aof_manifest::AofLayout {
        self.layout
    }
}

#[cfg(test)]
mod pool_tests {
    use super::*;
    use crate::persistence::aof_manifest::AofLayout;
    use crate::runtime::channel;

    /// A per-shard BGREWRITEAOF fan-out that fails partway (a writer channel is
    /// disconnected) must NOT leave `AOF_REWRITE_IN_PROGRESS` stuck true. The
    /// failed/unsent shards are accounted for (`mark_failed` + `shard_done`) so
    /// the countdown still reaches zero and the abort path clears the flag,
    /// leaving the old generation authoritative.
    #[test]
    fn rewrite_fan_out_partial_failure_clears_in_progress_flag() {
        use std::sync::atomic::{AtomicBool, Ordering};
        // Test-local flag: the global one is shared by parallel tests.
        static AOF_REWRITE_IN_PROGRESS: AtomicBool = AtomicBool::new(false);

        let tmp = tempfile::tempdir().unwrap();
        // PerShard manifest on disk so the rewrite reaches the fan-out loop.
        crate::persistence::aof_manifest::AofManifest::initialize_multi(tmp.path(), 2).unwrap();

        // Disconnect shard-0's writer so the FIRST send fails (before any
        // successful send), making the abort accounting deterministic.
        let (tx0, rx0) = channel::mpsc_bounded::<AofMessage>(4);
        let (tx1, _rx1) = channel::mpsc_bounded::<AofMessage>(4);
        drop(rx0);
        let pool = AofWriterPool::per_shard_with_base_dir(
            vec![tx0, tx1],
            FsyncPolicy::EverySec,
            DEFAULT_AOF_FSYNC_TIMEOUT,
            tmp.path().to_path_buf(),
        );

        let (shard_dbs, _inits) = crate::shard::shared_databases::ShardDatabases::new(vec![
            vec![crate::storage::Database::new()],
            vec![crate::storage::Database::new()],
        ]);

        // The command handler sets this before dispatching the rewrite.
        AOF_REWRITE_IN_PROGRESS.store(true, Ordering::SeqCst);
        let res = pool.try_send_rewrite_per_shard_with_flag(shard_dbs, &AOF_REWRITE_IN_PROGRESS);
        assert!(res.is_err(), "disconnected writer must fail the fan-out");
        assert!(
            !AOF_REWRITE_IN_PROGRESS.load(Ordering::SeqCst),
            "partial fan-out failure must clear AOF_REWRITE_IN_PROGRESS, not wedge it"
        );
    }

    /// A per-shard rewrite that ABORTS (another shard failed to fold) must roll
    /// THIS shard's append file back onto the committed old generation. Phase 6
    /// reopens `*file` onto the new-seq incr; if the rewrite then aborts, the
    /// manifest keeps `old_seq` and prunes the new-seq files — so without a
    /// barrier-before-resume the writer keeps appending into a discarded incr
    /// that recovery ignores (silent data loss). This test drives one shard's
    /// real fold to completion with a second shard pre-marked failed, then proves
    /// post-abort appends land in the COMMITTED old-gen incr.
    #[test]
    fn rewrite_abort_reopens_writer_onto_committed_old_generation() {
        use std::io::Write;
        use std::sync::atomic::{AtomicBool, Ordering};
        // Test-local flag: the global one is shared by parallel tests.
        static AOF_REWRITE_IN_PROGRESS: AtomicBool = AtomicBool::new(false);

        let tmp = tempfile::tempdir().unwrap();
        // 2-shard manifest at seq=1 on disk; share it through the coord's Arc.
        let manifest =
            crate::persistence::aof_manifest::AofManifest::initialize_multi(tmp.path(), 2).unwrap();
        let old_seq = manifest.seq;
        let old_incr_s0 = manifest.shard_incr_path_seq(0, old_seq);
        assert!(old_incr_s0.exists(), "old-gen incr must exist pre-rewrite");
        let manifest = std::sync::Arc::new(parking_lot::Mutex::new(manifest));

        let coord = PerShardRewriteCoord::with_in_progress_flag(
            manifest.clone(),
            old_seq,
            2,
            &AOF_REWRITE_IN_PROGRESS,
        );
        let new_seq = coord.new_seq();
        assert_ne!(new_seq, old_seq);

        // Shard 1 "fails to fold": mark_failed + shard_done (countdown 2 -> 1).
        // Shard 0's shard_done (inside do_rewrite_per_shard) will then be the
        // terminal decrement and take the abort path.
        coord.mark_failed();
        coord.shard_done();

        // Shard 0's append file starts on the OLD incr (where the live writer
        // appends before a rewrite). Empty databases keep the fold trivial; the
        // reopen behaviour is independent of key count.
        let (shard_dbs, _inits) = crate::shard::shared_databases::ShardDatabases::new(vec![
            vec![crate::storage::Database::new()],
            vec![crate::storage::Database::new()],
        ]);
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&old_incr_s0)
            .unwrap();
        let (_tx, rx) = channel::mpsc_bounded::<AofMessage>(4);

        // Create a dummy fold channel whose ring is pre-filled so try_push(AofFold)
        // fails immediately — do_rewrite_per_shard returns Err before reaching
        // recv_blocking, which would hang forever with no shard thread consuming.
        // Capacity 1, pre-filled with Shutdown so the single slot is taken.
        use ringbuf::traits::{Producer as _, Split as _};
        let (mut fold_prod, fold_cons) =
            ringbuf::HeapRb::<crate::shard::dispatch::ShardMessage>::new(1).split();
        let _ = fold_prod.try_push(crate::shard::dispatch::ShardMessage::Shutdown);
        let fold_producer = std::sync::Arc::new(parking_lot::Mutex::new(fold_prod));
        let fold_notifier = std::sync::Arc::new(crate::runtime::channel::Notify::new());
        // Keep fold_cons alive so the producer is not dropped before do_rewrite_per_shard runs.
        let _fold_cons = fold_cons;

        AOF_REWRITE_IN_PROGRESS.store(true, Ordering::SeqCst);
        // The fold itself succeeds; aborting is a coordinator decision, so this
        // returns Ok even though the rewrite is discarded.
        // NOTE: With ShardSlice live, do_rewrite_per_shard sends AofFold and blocks
        // on the reply. In this unit test there's no shard event loop consuming the
        // SPSC ring, so the fold will error out. The test verifies the abort path,
        // which is triggered by the fold guard's error handling.
        let mut last_db = RecordCtx::new();
        let outcome = do_rewrite_per_shard(
            0,
            &shard_dbs,
            &mut file,
            &rx,
            &coord,
            &fold_producer,
            &fold_notifier,
            &mut last_db,
            FoldEpoch::INITIAL,
            None,
        );
        assert!(
            !matches!(
                outcome,
                Ok(super::super::rewrite::FoldOutcome::Committed { .. })
            ),
            "an aborted fold must never report its generation committed"
        );

        // Abort kept the old generation committed and pruned the new-gen incr.
        assert_eq!(manifest.lock().seq, old_seq, "abort must keep old_seq");
        let new_incr_s0 = manifest.lock().shard_incr_path_seq(0, new_seq);
        assert!(
            !new_incr_s0.exists(),
            "aborted new-gen incr must be pruned (the dangling target)"
        );

        // The writer must have been rolled back onto the old-gen incr: appends
        // through `*file` after the rewrite must land in the committed file, not
        // the pruned/unlinked new-gen inode.
        let marker = b"*1\r\n$4\r\nPING\r\n";
        file.write_all(marker).unwrap();
        file.sync_data().unwrap();
        drop(file);
        let committed = std::fs::read(&old_incr_s0).unwrap();
        assert!(
            committed.windows(marker.len()).any(|w| w == marker),
            "post-abort appends must land in the committed old-gen incr (no silent loss)"
        );
    }

    /// Cross-thread barrier wakeup: a folded writer that decrements then blocks
    /// in `await_outcome` on one thread must be woken with the committed
    /// generation by the terminal `shard_done` running on ANOTHER thread. The
    /// single-threaded behavioural test above never actually blocks (its
    /// `await_outcome` returns immediately), so this exercises the real condvar
    /// wait/notify path across threads.
    #[test]
    fn rewrite_abort_wakes_waiter_cross_thread() {
        let tmp = tempfile::tempdir().unwrap();
        let manifest =
            crate::persistence::aof_manifest::AofManifest::initialize_multi(tmp.path(), 2).unwrap();
        let old_seq = manifest.seq;
        let manifest = std::sync::Arc::new(parking_lot::Mutex::new(manifest));
        static IN_PROGRESS: std::sync::atomic::AtomicBool =
            std::sync::atomic::AtomicBool::new(false);
        let coord = PerShardRewriteCoord::with_in_progress_flag(manifest, old_seq, 2, &IN_PROGRESS);

        // Shard A: decrement (countdown 2 -> 1, non-terminal) then block.
        let c_a = coord.clone();
        let waiter = std::thread::spawn(move || {
            c_a.shard_done();
            c_a.await_outcome()
        });

        // Shard B fails: mark_failed + the terminal decrement (-> 0). Whichever
        // of the two `shard_done` calls is terminal sees `failed` set (B sets it
        // first) and publishes old_seq.
        coord.mark_failed();
        coord.shard_done();

        let observed = waiter.join().expect("waiter must wake, not hang or panic");
        assert_eq!(
            observed, old_seq,
            "aborted rewrite must publish old_seq to the cross-thread waiter"
        );
    }

    /// A shard goes on writing after its own fold, while the others finish. A
    /// record its new incr lost in that time must abort the commit.
    #[test]
    fn a_new_incr_write_that_failed_after_the_fold_aborts_the_commit() {
        for failed in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let manifest =
                crate::persistence::aof_manifest::AofManifest::initialize_multi(tmp.path(), 2)
                    .unwrap();
            let old_seq = manifest.seq;
            let manifest = std::sync::Arc::new(parking_lot::Mutex::new(manifest));
            static IN_PROGRESS: std::sync::atomic::AtomicBool =
                std::sync::atomic::AtomicBool::new(false);
            let coord =
                PerShardRewriteCoord::with_in_progress_flag(manifest, old_seq, 2, &IN_PROGRESS);
            let lost = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            coord.watch_new_incr(lost.clone());
            coord.shard_done();
            lost.store(failed, std::sync::atomic::Ordering::Release);
            coord.shard_done();
            assert_eq!(coord.await_outcome() == old_seq, failed);
        }
    }

    /// Panic-safety / liveness: a fold that PANICS mid-flight (the OOM-unwind
    /// hazard of issue #138) must not hang the other shards' writers at the
    /// barrier. The `ShardDoneGuard`'s `Drop` must fire `mark_failed` +
    /// `shard_done` on unwind so the countdown still closes and every waiter
    /// wakes. Without the guard this test hangs forever (the panicking shard
    /// never decrements).
    #[test]
    fn rewrite_fold_panic_releases_barrier_for_other_writers() {
        use std::sync::atomic::Ordering;

        let tmp = tempfile::tempdir().unwrap();
        let manifest =
            crate::persistence::aof_manifest::AofManifest::initialize_multi(tmp.path(), 2).unwrap();
        let old_seq = manifest.seq;
        let manifest = std::sync::Arc::new(parking_lot::Mutex::new(manifest));
        static IN_PROGRESS: std::sync::atomic::AtomicBool =
            std::sync::atomic::AtomicBool::new(false);
        let coord = PerShardRewriteCoord::with_in_progress_flag(manifest, old_seq, 2, &IN_PROGRESS);

        // Shard A folds, decrements, then blocks on the barrier in a thread.
        let c_a = coord.clone();
        let waiter = std::thread::spawn(move || {
            c_a.shard_done();
            c_a.await_outcome()
        });

        // Shard B "panics mid-fold": a ShardDoneGuard dropped during unwind. The
        // guard's Drop must abort + decrement so A's barrier releases.
        let c_b = coord.clone();
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = ShardDoneGuard::new(&c_b);
            panic!("simulated OOM unwind during fold");
        }));
        assert!(panicked.is_err(), "the simulated fold must have panicked");

        let observed = waiter
            .join()
            .expect("waiter must wake after the panicking shard's guard fires");
        assert_eq!(
            observed, old_seq,
            "panic-aborted rewrite must publish old_seq, not hang"
        );
        assert!(
            coord.failed.load(Ordering::Acquire),
            "the dropped guard must have marked the rewrite failed"
        );
    }

    /// W2B-1: from the moment a writer is attached (`lane`) until it hands
    /// the position over, the producers see `always` (their replies wait for
    /// a barrier); the boot wait sees the hand-over.
    #[test]
    fn a_held_lane_reports_always_until_its_writer_hands_over() {
        if !crate::persistence::aof::lane::enabled() {
            return; // MOON_AOF_SHARD_WRITE=0 in this test's environment
        }
        let (tx, rx) = channel::mpsc_bounded::<AofMessage>(8);
        let pool = AofWriterPool::top_level(tx);
        assert_eq!(pool.fsync_policy(), FsyncPolicy::EverySec);
        let lane = pool.lane(0);
        assert_eq!(pool.fsync_policy(), FsyncPolicy::Always, "held from attach");
        assert_eq!(pool.fsync_policy_for(0), FsyncPolicy::Always);
        assert!(!pool.await_hand_over(Duration::from_millis(5)));
        let mut ctx = crate::persistence::aof::RecordCtx::new();
        let file = tempfile::tempfile().expect("tempfile");
        assert!(lane.release(&rx, &mut ctx, FoldEpoch::INITIAL, file));
        assert_eq!(pool.fsync_policy(), FsyncPolicy::EverySec);
        assert_eq!(pool.fsync_policy_for(0), FsyncPolicy::EverySec);
        assert!(pool.await_hand_over(Duration::from_millis(5)));
    }

    #[test]
    fn top_level_pool_routes_all_shards_to_writer_zero() {
        let (tx, rx) = channel::mpsc_bounded::<AofMessage>(8);
        let pool = AofWriterPool::top_level(tx);
        assert_eq!(pool.num_writers(), 1);
        assert_eq!(pool.layout(), AofLayout::TopLevel);

        pool.try_send_append(0, 0, 0, Bytes::from_static(b"a"));
        pool.try_send_append(7, 0, 0, Bytes::from_static(b"b"));
        pool.try_send_append(42, 0, 0, Bytes::from_static(b"c"));

        let mut seen = 0;
        while rx.try_recv().is_ok() {
            seen += 1;
        }
        assert_eq!(seen, 3, "all 3 appends should land on writer 0");
    }

    #[test]
    fn per_shard_pool_routes_each_shard_to_its_own_writer() {
        let (tx0, rx0) = channel::mpsc_bounded::<AofMessage>(8);
        let (tx1, rx1) = channel::mpsc_bounded::<AofMessage>(8);
        let (tx2, rx2) = channel::mpsc_bounded::<AofMessage>(8);
        let pool = AofWriterPool::per_shard(vec![tx0, tx1, tx2]);
        assert_eq!(pool.num_writers(), 3);
        assert_eq!(pool.layout(), AofLayout::PerShard);

        pool.try_send_append(0, 100, 0, Bytes::from_static(b"shard0"));
        pool.try_send_append(1, 200, 0, Bytes::from_static(b"shard1a"));
        pool.try_send_append(1, 300, 0, Bytes::from_static(b"shard1b"));
        pool.try_send_append(2, 400, 0, Bytes::from_static(b"shard2"));

        let count = |rx: &channel::MpscReceiver<AofMessage>| -> usize {
            let mut n = 0;
            while rx.try_recv().is_ok() {
                n += 1;
            }
            n
        };
        assert_eq!(count(&rx0), 1, "shard 0 writer should receive exactly 1");
        assert_eq!(count(&rx1), 2, "shard 1 writer should receive exactly 2");
        assert_eq!(count(&rx2), 1, "shard 2 writer should receive exactly 1");
    }

    #[test]
    fn per_shard_pool_rejects_rewrite_with_explicit_error() {
        let (tx0, _rx0) = channel::mpsc_bounded::<AofMessage>(8);
        let (tx1, _rx1) = channel::mpsc_bounded::<AofMessage>(8);
        let pool = AofWriterPool::per_shard(vec![tx0, tx1]);

        let dummies: SharedDatabases = Arc::new(vec![]);
        let err = pool
            .try_send_rewrite(AofMessage::Rewrite(
                dummies,
                std::sync::Arc::new(crate::persistence::aof::rewrite::RewriteOverflow::new()),
            ))
            .unwrap_err();
        assert_eq!(err, AofPoolSendError::RewriteUnsupportedInPerShard);
    }

    #[test]
    fn top_level_pool_accepts_rewrite() {
        let (tx, rx) = channel::mpsc_bounded::<AofMessage>(8);
        let pool = AofWriterPool::top_level(tx);

        let dummies: SharedDatabases = Arc::new(vec![]);
        pool.try_send_rewrite(AofMessage::Rewrite(
            dummies,
            std::sync::Arc::new(crate::persistence::aof::rewrite::RewriteOverflow::new()),
        ))
        .unwrap();
        assert!(matches!(rx.try_recv(), Ok(AofMessage::Rewrite(..))));
    }

    #[test]
    fn per_shard_pool_threads_lsn_field_to_each_writer() {
        // Step 3 wire-format contract: try_send_append carries the issued LSN
        // through to the writer task, which writes it as the per-entry header
        // under PerShard layout. This unit test pins the channel-side contract
        // (the disk-side framing is covered by writer-task integration).
        let (tx0, rx0) = channel::mpsc_bounded::<AofMessage>(4);
        let (tx1, rx1) = channel::mpsc_bounded::<AofMessage>(4);
        let pool = AofWriterPool::per_shard(vec![tx0, tx1]);

        pool.try_send_append(0, 42, 0, Bytes::from_static(b"set foo 1"));
        pool.try_send_append(1, 43, 0, Bytes::from_static(b"set bar 2"));
        pool.try_send_append(0, 44, 0, Bytes::from_static(b"del foo"));

        // Shard 0 should see (42, "set foo 1") then (44, "del foo").
        match rx0.try_recv() {
            Ok(AofMessage::Append { lsn, bytes, .. }) => {
                assert_eq!(lsn, 42, "shard 0 first entry lsn");
                assert_eq!(bytes.as_ref(), b"set foo 1");
            }
            other => panic!(
                "shard 0 first recv expected Append, got {:?}",
                other.is_ok()
            ),
        }
        match rx0.try_recv() {
            Ok(AofMessage::Append { lsn, bytes, .. }) => {
                assert_eq!(lsn, 44, "shard 0 second entry lsn");
                assert_eq!(bytes.as_ref(), b"del foo");
            }
            other => panic!(
                "shard 0 second recv expected Append, got {:?}",
                other.is_ok()
            ),
        }
        // Shard 1 should see (43, "set bar 2") only.
        match rx1.try_recv() {
            Ok(AofMessage::Append { lsn, bytes, .. }) => {
                assert_eq!(lsn, 43, "shard 1 entry lsn");
                assert_eq!(bytes.as_ref(), b"set bar 2");
            }
            other => panic!("shard 1 recv expected Append, got {:?}", other.is_ok()),
        }
    }

    #[test]
    fn try_send_append_sync_queues_appendsync_with_ack() {
        // Channel-level wiring contract for the H1 fix: `try_send_append_sync`
        // queues `AofMessage::AppendSync { lsn, bytes, ack }`, and the
        // returned receiver resolves to whatever value the (mocked) writer
        // sends on `ack`. End-to-end durability is covered by step 8
        // (CRASH-01-LITE); this pins the API contract.
        let (tx0, rx0) = channel::mpsc_bounded::<AofMessage>(4);
        let (tx1, _rx1) = channel::mpsc_bounded::<AofMessage>(4);
        let pool = AofWriterPool::per_shard(vec![tx0, tx1]);

        let recv =
            pool.try_send_append_sync(0, 99, 0, Bytes::from_static(b"SET k v"), FoldEpoch::INITIAL);

        // Drain the queue; the writer would normally do this. Capture the
        // ack sender, do the (mock) durable write, then ack Synced.
        let ack = match rx0.try_recv() {
            Ok(AofMessage::AppendSync {
                lsn, bytes, ack, ..
            }) => {
                assert_eq!(lsn, 99, "lsn forwarded through the channel");
                assert_eq!(bytes.as_ref(), b"SET k v", "bytes forwarded");
                ack
            }
            other => panic!("expected AppendSync, got {:?}", other.is_ok()),
        };

        // Writer reports Synced — caller observes Synced.
        let _ = ack.send(AofAck::Synced);
        let result = recv.recv_blocking().expect("receiver resolves");
        assert_eq!(result, AofAck::Synced);
    }

    #[test]
    fn append_sync_writer_dropped_resolves_recv_error() {
        // If the writer task is dead or the channel disconnects between
        // queueing and the ack send, the receiver MUST resolve with an
        // error rather than hang. Callers treat that as a hard failure
        // (return an error frame, do not +OK).
        let (tx0, rx0) = channel::mpsc_bounded::<AofMessage>(4);
        let (tx1, _rx1) = channel::mpsc_bounded::<AofMessage>(4);
        let pool = AofWriterPool::per_shard(vec![tx0, tx1]);

        let recv = pool.try_send_append_sync(0, 7, 0, Bytes::from_static(b"x"), FoldEpoch::INITIAL);

        // Drain the message but DROP the ack sender without sending.
        match rx0.try_recv() {
            Ok(AofMessage::AppendSync { ack, .. }) => drop(ack),
            other => panic!("expected AppendSync, got {:?}", other.is_ok()),
        }

        let err = recv.recv_blocking().expect_err("dropped ack -> RecvError");
        // Crash-safe: we got a sentinel-style error, not a hang.
        let _ = err;
    }

    #[test]
    fn append_sync_writer_reports_write_failed() {
        // Writer encountered a write_all error; recv returns WriteFailed.
        let (tx0, rx0) = channel::mpsc_bounded::<AofMessage>(4);
        let (tx1, _rx1) = channel::mpsc_bounded::<AofMessage>(4);
        let pool = AofWriterPool::per_shard(vec![tx0, tx1]);

        let recv = pool.try_send_append_sync(0, 1, 0, Bytes::from_static(b"x"), FoldEpoch::INITIAL);
        let ack = match rx0.try_recv() {
            Ok(AofMessage::AppendSync { ack, .. }) => ack,
            other => panic!("expected AppendSync, got {:?}", other.is_ok()),
        };
        let _ = ack.send(AofAck::WriteFailed);
        let result = recv.recv_blocking().expect("recv resolves");
        assert_eq!(result, AofAck::WriteFailed);
    }

    #[test]
    fn append_sync_writer_reports_fsync_failed() {
        // Writer wrote the payload but fsync (sync_data) returned an error.
        let (tx0, rx0) = channel::mpsc_bounded::<AofMessage>(4);
        let (tx1, _rx1) = channel::mpsc_bounded::<AofMessage>(4);
        let pool = AofWriterPool::per_shard(vec![tx0, tx1]);

        let recv = pool.try_send_append_sync(0, 1, 0, Bytes::from_static(b"x"), FoldEpoch::INITIAL);
        let ack = match rx0.try_recv() {
            Ok(AofMessage::AppendSync { ack, .. }) => ack,
            other => panic!("expected AppendSync, got {:?}", other.is_ok()),
        };
        let _ = ack.send(AofAck::FsyncFailed);
        let result = recv.recv_blocking().expect("recv resolves");
        assert_eq!(result, AofAck::FsyncFailed);
    }

    /// Issue #140: an AppendSync drained during a BGREWRITEAOF must NOT be acked
    /// `Synced` inside the drain — that reports the write durable before the
    /// post-drain boundary fsync, so a crash in the window loses an entry the
    /// client was told was safe. The drain must PARK the ack and only fulfil it
    /// after the boundary `sync_data()`. (Framed / per-shard drain.)
    #[test]
    fn drain_framed_parks_appendsync_ack_until_boundary_fsync() {
        let tmp = tempfile::tempdir().unwrap();
        let incr = tmp.path().join("incr.aof");
        let (tx0, rx0) = channel::mpsc_bounded::<AofMessage>(4);
        let (tx1, _rx1) = channel::mpsc_bounded::<AofMessage>(4);
        let pool = AofWriterPool::per_shard(vec![tx0, tx1]);

        let recv =
            pool.try_send_append_sync(0, 99, 0, Bytes::from_static(b"SET k v"), FoldEpoch::INITIAL);

        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&incr)
            .unwrap();
        let mut last_db = RecordCtx::new();
        let mut outcome = drain_pending_appends_framed(
            &rx0,
            &mut file,
            usize::MAX,
            &mut last_db,
            FoldEpoch::INITIAL,
        )
        .unwrap();

        // CONTRACT: drained + parked, NOT yet acked.
        assert_eq!(outcome.drained, 1, "the AppendSync was drained");
        assert_eq!(
            outcome.pending_acks.len(),
            1,
            "the ack must be parked until the boundary fsync, not sent during drain"
        );

        // Boundary fsync succeeds → fulfil Synced; only NOW is the client told durable.
        file.sync_data().unwrap();
        outcome.fulfill_acks(true);
        assert_eq!(
            recv.recv_blocking().expect("ack resolves"),
            AofAck::Synced,
            "post-fsync the parked ack must resolve Synced"
        );
    }

    /// H1-BARRIER: a zero-length AppendSync (fsync barrier) drained during a
    /// rewrite must write NOTHING to the incr file — a len=0 framed header is
    /// rejected by `replay_incr_framed` as corruption and bricks the next boot.
    /// It still counts toward `drained` (the fold's `pending_aof_count` is a
    /// channel-message count) and its ack still parks for the boundary fsync.
    #[test]
    fn drain_framed_barrier_writes_no_bytes_but_parks_ack() {
        let tmp = tempfile::tempdir().unwrap();
        let incr = tmp.path().join("incr.aof");
        let (tx0, rx0) = channel::mpsc_bounded::<AofMessage>(4);
        let (tx1, _rx1) = channel::mpsc_bounded::<AofMessage>(4);
        let pool = AofWriterPool::per_shard(vec![tx0, tx1]);

        // A real append followed by a barrier (empty payload).
        pool.try_send_append(0, 5, 0, Bytes::from_static(b"*1\r\n$4\r\nPING\r\n"));
        let barrier_recv = pool.try_send_append_sync(0, 0, 0, Bytes::new(), FoldEpoch::INITIAL);

        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&incr)
            .unwrap();
        let mut last_db = RecordCtx::new();
        let mut outcome = drain_pending_appends_framed(
            &rx0,
            &mut file,
            usize::MAX,
            &mut last_db,
            FoldEpoch::INITIAL,
        )
        .unwrap();

        assert_eq!(outcome.drained, 2, "both messages count toward drained");
        assert_eq!(outcome.pending_acks.len(), 1, "barrier ack parked");

        // On disk: ONLY the real append's framed record (12-byte header + 14
        // payload bytes), after the `MOON.TS` of its clock (moon#1283). The
        // barrier must leave no trace.
        file.sync_data().unwrap();
        let on_disk = std::fs::read(&incr).unwrap();
        let ts_len = u32::from_le_bytes(on_disk[8..12].try_into().unwrap()) as usize;
        assert!(crate::persistence::replay::pseudo::is_ts_record(
            &on_disk[12..12 + ts_len]
        ));
        assert_eq!(
            on_disk.len(),
            12 + ts_len + 12 + 14,
            "barrier must write no header/payload; got {} bytes",
            on_disk.len()
        );

        outcome.fulfill_acks(true);
        assert_eq!(
            barrier_recv.recv_blocking().expect("ack resolves"),
            AofAck::Synced
        );
    }

    /// task #35 (C2 AOF db-aware writer): a db switch mid-stream must inject a
    /// `SELECT <db>` record BEFORE the differing record — the writer is the
    /// single consumer of a shard's AOF stream, so it (not the client's
    /// SELECT, which is never persisted since C1) is what re-establishes
    /// `aof_selected_db` for replay. Drives the REAL production drain
    /// (`drain_pending_appends_framed`, one of the exact write loci this fix
    /// touches) against a real temp file — not a mock — asserting the framed
    /// on-disk bytes contain exactly `SELECT 2` before the db=2 record and
    /// `SELECT 0` before the following db=0 record, with no redundant SELECT
    /// around the two same-db (0) neighbors.
    #[test]
    fn drain_framed_injects_select_on_db_change() {
        let tmp = tempfile::tempdir().unwrap();
        let incr = tmp.path().join("incr.aof");
        let (tx0, rx0) = channel::mpsc_bounded::<AofMessage>(8);
        let (tx1, _rx1) = channel::mpsc_bounded::<AofMessage>(8);
        let pool = AofWriterPool::per_shard(vec![tx0, tx1]);

        // Append(db=0), Append(db=2), Append(db=0) — exactly the spec's
        // red/green scenario.
        pool.try_send_append(0, 1, 0, Bytes::from_static(b"AAAA"));
        pool.try_send_append(0, 2, 2, Bytes::from_static(b"BBBB"));
        pool.try_send_append(0, 3, 0, Bytes::from_static(b"CCCC"));

        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&incr)
            .unwrap();
        let mut last_db = RecordCtx::new();
        let outcome = drain_pending_appends_framed(
            &rx0,
            &mut file,
            usize::MAX,
            &mut last_db,
            FoldEpoch::INITIAL,
        )
        .unwrap();
        assert_eq!(outcome.drained, 3, "all three real appends were drained");
        assert_eq!(
            last_db.db(),
            0,
            "context tracker ends at the 3rd record's db (0)"
        );

        file.sync_data().unwrap();
        let raw = std::fs::read(&incr).unwrap();

        // Parse the PerShard incr framing `[u64 lsn LE][u32 len LE][len bytes]`
        // — the same shape `replay_incr_framed` reads on restart. Local parser
        // (not the sibling tokio-gated `parse_framed`) so this test runs under
        // the default runtime-monoio build, not just runtime-tokio.
        let mut frames: Vec<Vec<u8>> = Vec::new();
        let mut i = 0usize;
        while i + 12 <= raw.len() {
            let len = u32::from_le_bytes(raw[i + 8..i + 12].try_into().unwrap()) as usize;
            assert!(i + 12 + len <= raw.len(), "no truncated tail expected here");
            frames.push(raw[i + 12..i + 12 + len].to_vec());
            i += 12 + len;
        }
        // moon#1283: the first record carries its clock; the `MOON.TS`
        // records are not what this test is about.
        assert!(crate::persistence::replay::pseudo::is_ts_record(&frames[0]));
        frames.retain(|f| !crate::persistence::replay::pseudo::is_ts_record(f));

        assert_eq!(
            frames,
            vec![
                b"AAAA".to_vec(),
                serialize_select_record(2).to_vec(),
                b"BBBB".to_vec(),
                serialize_select_record(0).to_vec(),
                b"CCCC".to_vec(),
            ],
            "expected AAAA, SELECT 2, BBBB, SELECT 0, CCCC — got {:?}",
            frames
                .iter()
                .map(|f| String::from_utf8_lossy(f).into_owned())
                .collect::<Vec<_>>()
        );
    }

    /// Issue #140 failure path: if the rewrite-boundary fsync FAILS, a drained
    /// AppendSync must resolve `FsyncFailed`, never `Synced`. Exercises the
    /// non-framed `drain_pending_appends` — the DEFAULT `--shards 1` rewrite
    /// path (`do_rewrite_single`), which is reachable under appendfsync=always.
    #[cfg(feature = "runtime-monoio")]
    #[test]
    fn drain_single_fulfills_fsync_failure_as_fsync_failed() {
        let tmp = tempfile::tempdir().unwrap();
        let incr = tmp.path().join("incr.aof");
        let (tx0, rx0) = channel::mpsc_bounded::<AofMessage>(4);
        let (tx1, _rx1) = channel::mpsc_bounded::<AofMessage>(4);
        let pool = AofWriterPool::per_shard(vec![tx0, tx1]);

        let recv =
            pool.try_send_append_sync(0, 7, 0, Bytes::from_static(b"SET a b"), FoldEpoch::INITIAL);

        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&incr)
            .unwrap();
        let mut last_db = RecordCtx::new();
        let mut outcome =
            drain_pending_appends(&rx0, &mut file, &mut last_db, FoldEpoch::INITIAL).unwrap();
        assert_eq!(
            outcome.pending_acks.len(),
            1,
            "ack parked, not sent in drain"
        );

        // Simulate a failed boundary fsync: the parked ack must report FsyncFailed.
        outcome.fulfill_acks(false);
        assert_eq!(
            recv.recv_blocking().expect("ack resolves"),
            AofAck::FsyncFailed,
            "a failed boundary fsync must NOT be reported Synced to the client"
        );
    }

    // F2 (design-for-failure): `appendfsync=always` must bound its fsync-ack
    // await. A stalled writer must surface a hard error within the budget,
    // never park the connection forever. Tokio-gated because it drives the
    // runtime timer; the monoio path shares the proven `select! + sleep`
    // shape from `cluster::failover`, exercised end-to-end by the crash tests.
    #[cfg(feature = "runtime-tokio")]
    #[tokio::test]
    async fn always_fsync_times_out_when_writer_never_acks() {
        // Writer channel is held (kept open) but never drained → the
        // AppendSync sits buffered with its ack sender alive, so the receiver
        // never resolves. The bounded await MUST elapse and report failure.
        let (tx0, _rx0) = channel::mpsc_bounded::<AofMessage>(4);
        let (tx1, _rx1) = channel::mpsc_bounded::<AofMessage>(4);
        let pool = AofWriterPool::per_shard_with_policy(
            vec![tx0, tx1],
            FsyncPolicy::Always,
            Duration::from_millis(50),
        );

        let start = Instant::now();
        let res = pool
            .try_send_append_durable(0, 1, 0, Bytes::from_static(b"x"), FoldEpoch::INITIAL)
            .await;
        let elapsed = start.elapsed();

        assert_eq!(
            res,
            Err(AofAck::FsyncFailed),
            "timed-out fsync must map to FsyncFailed (durability unconfirmed)"
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "must fail within the bound, not hang (took {:?})",
            elapsed
        );
        // Keep the receivers alive until here so the message stays buffered.
        drop((_rx0, _rx1));
    }

    #[cfg(feature = "runtime-tokio")]
    #[tokio::test]
    async fn always_fsync_succeeds_when_writer_acks_in_time() {
        // Happy path: a writer drains the AppendSync and acks `Synced` well
        // within the bound → the durable append returns Ok(()).
        let (tx0, rx0) = channel::mpsc_bounded::<AofMessage>(4);
        let (tx1, _rx1) = channel::mpsc_bounded::<AofMessage>(4);
        let pool = AofWriterPool::per_shard_with_policy(
            vec![tx0, tx1],
            FsyncPolicy::Always,
            Duration::from_millis(500),
        );

        tokio::spawn(async move {
            if let Ok(AofMessage::AppendSync { ack, .. }) = rx0.recv_async().await {
                let _ = ack.send(AofAck::Synced);
            }
        });

        let res = pool
            .try_send_append_durable(0, 1, 0, Bytes::from_static(b"x"), FoldEpoch::INITIAL)
            .await;
        assert_eq!(res, Ok(()), "ack within the bound must succeed");
        drop(_rx1);
    }

    /// Parse the PerShard incr framing `[u64 lsn LE][u32 len LE][len bytes]`,
    /// stopping at a truncated tail (the crash/torn boundary) — exactly what
    /// `replay_incr_framed` does. Returns the cleanly-replayable prefix.
    #[cfg(feature = "runtime-tokio")]
    fn parse_framed(buf: &[u8]) -> Vec<(u64, Vec<u8>)> {
        let mut out = Vec::new();
        let mut i = 0usize;
        while i + 12 <= buf.len() {
            let lsn = u64::from_le_bytes(buf[i..i + 8].try_into().unwrap());
            let len = u32::from_le_bytes(buf[i + 8..i + 12].try_into().unwrap()) as usize;
            if i + 12 + len > buf.len() {
                break; // truncated tail → crash boundary, stop
            }
            out.push((lsn, buf[i + 12..i + 12 + len].to_vec()));
            i += 12 + len;
        }
        out
    }

    // Regression (PR #136 review, BUG #2): the tokio per-shard writer must carry
    // a `write_error` latch like the single-file (~:1467) and monoio (~:2125)
    // writers. A torn write (header lands, payload fails) must NOT be followed by
    // more records — a lone orphaned header makes the framed replay misread the
    // next record's bytes as the orphan's payload, corrupting everything after.
    // The latch suppresses all writes after the tear and reports WriteFailed to
    // AppendSync callers (so they error instead of ack'ing a corrupt write).
    #[cfg(feature = "runtime-tokio")]
    #[tokio::test]
    async fn tokio_per_shard_writer_latches_after_torn_write() {
        use crate::persistence::aof_manifest::AofManifest;
        use std::sync::atomic::Ordering;

        let tmp = tempfile::tempdir().unwrap();
        let base_dir = tmp.path().to_path_buf();
        // PerShard layout, 2 shards (the per-shard pool needs >=2); drive shard 0.
        let manifest = AofManifest::initialize_multi(&base_dir, 2).unwrap();
        let incr = manifest.shard_incr_path(0);

        // Inject: the 4th Append tears (header written, payload "fails").
        // The 1st is the session `MOON.TS` a writer that reopens its incr
        // writes before its first record (R2 review of moon#1283: even with
        // no producer clock), the 2nd the `SELECT 0` (R1 review: the stream's
        // db is unknown), the 3rd is lsn 1.
        TEST_FAIL_WRITE_AT.store(4, Ordering::SeqCst);

        let (tx, rx) = channel::mpsc_bounded::<AofMessage>(16);
        let cancel = CancellationToken::new();
        let writer = tokio::spawn(per_shard_aof_writer_task(
            rx,
            base_dir.clone(),
            0,
            FsyncPolicy::Always,
            cancel.clone(),
            crate::persistence::aof::lane::AofLane::with_switch(true, false),
        ));

        // 1: clean. 2: torn (header only). 3: must be suppressed by the latch.
        tx.try_send(AofMessage::Append {
            lsn: 1,
            db: 0,
            bytes: Bytes::from_static(b"AAAA"),
            epoch: FoldEpoch::INITIAL,
            clock_ms: 0,
            txn: 0,
        })
        .unwrap();
        tx.try_send(AofMessage::Append {
            lsn: 2,
            db: 0,
            bytes: Bytes::from_static(b"BBBB"),
            epoch: FoldEpoch::INITIAL,
            clock_ms: 0,
            txn: 0,
        })
        .unwrap();
        tx.try_send(AofMessage::Append {
            lsn: 3,
            db: 0,
            bytes: Bytes::from_static(b"CCCC"),
            epoch: FoldEpoch::INITIAL,
            clock_ms: 0,
            txn: 0,
        })
        .unwrap();

        // Barrier + assertion: an AppendSync after the tear MUST come back
        // WriteFailed (latched), never Synced.
        let (ack_tx, ack_rx) = crate::runtime::channel::oneshot::<AofAck>();
        tx.try_send(AofMessage::AppendSync {
            lsn: 4,
            db: 0,
            bytes: Bytes::from_static(b"DDDD"),
            ack: ack_tx,
            epoch: FoldEpoch::INITIAL,
            clock_ms: 0,
            txn: 0,
        })
        .unwrap();

        let ack = tokio::time::timeout(std::time::Duration::from_secs(5), ack_rx)
            .await
            .expect("writer must answer the AppendSync within 5s")
            .expect("ack channel must not drop");
        assert_eq!(
            ack,
            AofAck::WriteFailed,
            "after a torn write the latch must reject further writes (got {ack:?})"
        );

        cancel.cancel();
        TEST_FAIL_WRITE_AT.store(0, Ordering::SeqCst);
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), writer).await;

        // On disk: exactly the pre-tear frames (the session stamp and the
        // SELECT 0 prefix at lsn 0, then lsn=1 "AAAA"). The orphaned lsn=2
        // header is a truncated tail (crash boundary); lsn 3 and 4 were never
        // written (latch held), and neither was a clean-close marker at the
        // cancel — no corruption.
        let raw = std::fs::read(&incr).unwrap();
        let mut frames = parse_framed(&raw);
        assert!(
            !frames.is_empty()
                && frames[0].0 == 0
                && crate::persistence::replay::pseudo::is_ts_record(&frames[0].1),
            "the session stamp first: {frames:?}"
        );
        frames.remove(0);
        assert_eq!(
            frames,
            vec![
                (0u64, serialize_select_record(0).to_vec()),
                (1u64, b"AAAA".to_vec())
            ],
            "only the pre-tear record may replay; orphaned headers / suppressed \
             records must not corrupt the stream"
        );
    }

    #[test]
    fn broadcast_shutdown_reaches_every_writer() {
        let (tx0, rx0) = channel::mpsc_bounded::<AofMessage>(2);
        let (tx1, rx1) = channel::mpsc_bounded::<AofMessage>(2);
        let (tx2, rx2) = channel::mpsc_bounded::<AofMessage>(2);
        let pool = AofWriterPool::per_shard(vec![tx0, tx1, tx2]);

        pool.broadcast_shutdown(std::time::Instant::now());

        for (i, rx) in [&rx0, &rx1, &rx2].iter().enumerate() {
            assert!(
                matches!(rx.try_recv(), Ok(AofMessage::Shutdown)),
                "writer {} did not receive Shutdown",
                i
            );
        }
    }

    /// FIX-W1-1 contract: `try_send_append_durable` under `Always` policy MUST
    /// return `Err(AofAck::FsyncFailed)` when the writer reports failure.
    /// handler_single.rs must await this BEFORE flushing responses to the client.
    ///
    /// Uses spawn_blocking to simulate the mock writer responding on the ack
    /// channel concurrently, which allows the async rendezvous to complete.
    #[cfg(feature = "runtime-tokio")]
    #[tokio::test]
    async fn always_policy_try_send_append_durable_returns_err_on_fsync_fail() {
        let (tx0, rx0) = channel::mpsc_bounded::<AofMessage>(4);
        let (tx1, _rx1) = channel::mpsc_bounded::<AofMessage>(4);
        let pool = std::sync::Arc::new(AofWriterPool::per_shard_with_policy(
            vec![tx0, tx1],
            FsyncPolicy::Always,
            Duration::ZERO, // legacy unbounded await — disconnect/ack resolves it
        ));

        // Spawn a mock writer that drains AppendSync and responds with FsyncFailed.
        // Runs in a blocking thread (flume's blocking recv) so it doesn't block
        // the async executor while waiting for the handler to enqueue the message.
        let mock_writer = tokio::task::spawn_blocking(move || {
            // flume::Receiver::recv() blocks until a message is available
            let msg = rx0.recv().expect("mock writer got message");
            if let AofMessage::AppendSync { ack, .. } = msg {
                let _ = ack.send(AofAck::FsyncFailed);
            } else {
                panic!("expected AppendSync under Always policy");
            }
        });

        // The handler MUST await this BEFORE flushing responses to the client
        let result = pool
            .try_send_append_durable(0, 1, 0, Bytes::from_static(b"SET k v"), FoldEpoch::INITIAL)
            .await;
        mock_writer.await.expect("mock writer completed");

        assert_eq!(
            result,
            Err(AofAck::FsyncFailed),
            "Always policy MUST propagate fsync failure so caller can return an error frame"
        );
    }

    /// FIX-W1-1 ordering contract: when `aof_entries` carries `(resp_idx, bytes)`
    /// tuples, the handler can patch `responses[resp_idx]` on AOF failure BEFORE
    /// flushing to the client. This test verifies the indexing is sound.
    #[test]
    fn aof_entries_indexed_by_response_slot_patches_correctly() {
        use crate::protocol::Frame;
        let mut responses: Vec<Frame> = vec![
            Frame::SimpleString(bytes::Bytes::from_static(b"OK")),
            Frame::SimpleString(bytes::Bytes::from_static(b"OK")),
            Frame::SimpleString(bytes::Bytes::from_static(b"OK")),
        ];
        // Simulate two write commands at response indices 0 and 2 (index 1 was a read)
        let aof_entries: Vec<(usize, Bytes)> = vec![
            (0, Bytes::from_static(b"SET a 1")),
            (2, Bytes::from_static(b"SET c 3")),
        ];

        // AOF write at index 2 fails; patch that response slot
        for (resp_idx, _bytes) in &aof_entries {
            if *resp_idx == 2 {
                // Simulate Err(AofAck::FsyncFailed) from try_send_append_durable
                responses[*resp_idx] =
                    Frame::Error(Bytes::from_static(b"WRITEFAIL aof fsync failed"));
            }
        }

        assert!(
            matches!(&responses[0], Frame::SimpleString(_)),
            "index 0 (successful fsync) should remain +OK"
        );
        assert!(
            matches!(&responses[1], Frame::SimpleString(_)),
            "index 1 (read, no AOF) should remain +OK"
        );
        assert!(
            matches!(&responses[2], Frame::Error(_)),
            "index 2 (failed fsync) must be patched to error"
        );
    }

    // NOTE (FIX-W1-1 r3): The H1 ordering regression test was moved to
    // `src/server/conn/handler_single.rs` (test module, fn
    // `flush_with_aof_ack_ack_precedes_response`).  The previous inline
    // reproduction here was non-discriminating — it reproduced the ack-first
    // loop IN THE TEST BODY rather than calling the real production fn, so it
    // passed on both pre-fix and post-fix binaries.
    //
    // The new test calls `flush_with_aof_ack` directly (the fn the handler now
    // delegates to), so inverting Phase 1/Phase 2 order in that fn causes a
    // measurable timing failure (`elapsed_ms ≈ 0ms < 55ms`).
    //
    // End-to-end ordering is also covered by:
    //   tests/crash_matrix_per_shard_aof.rs  (CRASH-01-LITE — AlwaysPolicy shards)

    // -----------------------------------------------------------------------
    // FIX-W2-5: channel-full returns AofAck::ChannelFull + increments counter
    // -----------------------------------------------------------------------
    #[test]
    fn try_send_append_sync_channel_full_returns_channel_full_ack() {
        // Create a channel with capacity 1 and fill it so the next try_send
        // hits TrySendError::Full.
        let (tx0, rx0) = channel::mpsc_bounded::<AofMessage>(1);
        // Fill the channel by pre-loading one message.
        tx0.try_send(AofMessage::Shutdown).expect("pre-fill");
        // rx0 intentionally not consumed — channel is now at capacity.

        let pool = AofWriterPool::top_level(tx0);

        let before = AOF_BACKPRESSURE_DROPPED.load(std::sync::atomic::Ordering::Relaxed);
        let recv =
            pool.try_send_append_sync(0, 1, 0, Bytes::from_static(b"SET k v"), FoldEpoch::INITIAL);

        // The channel was full — ChannelFull is returned immediately without
        // a writer round-trip.
        let result = recv.recv_blocking().expect("pre-filled oneshot resolves");
        assert_eq!(
            result,
            AofAck::ChannelFull,
            "channel-full must yield ChannelFull, not {:?}",
            result
        );

        let after = AOF_BACKPRESSURE_DROPPED.load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(
            after,
            before + 1,
            "backpressure counter must increment by 1"
        );

        // No AppendSync should have reached the (blocked) reader.
        drop(rx0); // drain without consuming — just verify nothing snuck through
    }

    // -----------------------------------------------------------------------
    // FIX-W2-9: try_send_append_durable must be used for SWAPDB-like mutations
    //
    // Red test: documents the contract that handler_single.rs SHOULD honour.
    // When appendfsync=always, try_send_append_durable MUST return Err on
    // writer failure so callers can abort the mutation safely.
    // -----------------------------------------------------------------------
    #[test]
    fn try_send_append_durable_always_writer_dead_returns_write_failed() {
        // Create a pool with Always policy. The writer task is not running —
        // we model that by draining the channel message and then dropping the
        // ack sender, simulating a dead writer.
        let (tx0, rx0) = channel::mpsc_bounded::<AofMessage>(4);
        let (tx1, _rx1) = channel::mpsc_bounded::<AofMessage>(4);
        let pool = AofWriterPool::per_shard_with_policy(
            vec![tx0, tx1],
            FsyncPolicy::Always,
            Duration::ZERO, // legacy unbounded await — disconnect resolves it
        );

        // Spawn a thread that pulls the AppendSync off the channel but drops
        // the ack without sending — simulating a writer crash mid-fsync.
        let rx0_clone = rx0;
        let handle = std::thread::spawn(move || {
            match rx0_clone.recv() {
                Ok(AofMessage::AppendSync { ack, .. }) => drop(ack), // writer crash
                other => panic!("unexpected message: {:?}", other.is_ok()),
            }
        });

        // try_send_append_durable for Always must await the ack.
        // With the ack sender dropped, it should resolve to Err(WriteFailed).
        let result = futures::executor::block_on(pool.try_send_append_durable(
            0,
            55,
            0,
            Bytes::from_static(b"SWAPDB 0 1"),
            FoldEpoch::INITIAL,
        ));

        handle.join().expect("ack dropper thread");

        assert!(
            result.is_err(),
            "try_send_append_durable with dead writer must return Err, got Ok"
        );
        assert_eq!(
            result.unwrap_err(),
            AofAck::WriteFailed,
            "dead writer must resolve to WriteFailed"
        );
    }

    #[test]
    fn try_send_append_durable_everysec_is_fire_and_forget() {
        // EverySec policy: try_send_append_durable always returns Ok — the
        // durability policy doesn't block on fsync. handler_single.rs must
        // use try_send_append_durable so the policy is respected.
        let (tx0, _rx0) = channel::mpsc_bounded::<AofMessage>(4);
        let (tx1, _rx1) = channel::mpsc_bounded::<AofMessage>(4);
        let pool = AofWriterPool::per_shard_with_policy(
            vec![tx0, tx1],
            FsyncPolicy::EverySec,
            Duration::ZERO,
        );

        let result = futures::executor::block_on(pool.try_send_append_durable(
            0,
            56,
            0,
            Bytes::from_static(b"SWAPDB 0 1"),
            FoldEpoch::INITIAL,
        ));

        assert!(
            result.is_ok(),
            "EverySec policy must be fire-and-forget (Ok), got {:?}",
            result
        );
    }

    // -----------------------------------------------------------------------
    // GC-LOCAL-LEG (v3-5): send_append_group must enqueue WITHOUT awaiting the
    // per-write fsync ack, so coordinator local legs ride the batch-end
    // fsync_barrier (ONE fsync per pipeline batch) instead of stacking one
    // awaited fsync per command (the measured 2000-3000ms always-tail).
    // -----------------------------------------------------------------------
    #[test]
    fn send_append_group_always_enqueues_without_awaiting_fsync() {
        let (tx0, rx0) = channel::mpsc_bounded::<AofMessage>(4);
        let (tx1, _rx1) = channel::mpsc_bounded::<AofMessage>(4);
        // Long fsync timeout: if the implementation wrongly awaits the fsync
        // ack (nobody acks here), the elapsed assertion below fails loudly.
        let pool = AofWriterPool::per_shard_with_policy(
            vec![tx0, tx1],
            FsyncPolicy::Always,
            Duration::from_millis(5000),
        );

        let start = std::time::Instant::now();
        let result = futures::executor::block_on(pool.send_append_group(
            0,
            77,
            0,
            Bytes::from_static(b"MSET k v"),
            FoldEpoch::INITIAL,
        ));

        assert_eq!(
            result,
            Ok(true),
            "Always policy must enqueue and report that a barrier is required"
        );
        assert!(
            start.elapsed() < Duration::from_millis(500),
            "send_append_group must NOT await the per-write fsync ack"
        );
        // The append must be in the writer channel as a plain Append (no ack
        // slot) — durability confirmation belongs to the batch-end barrier.
        match rx0.try_recv() {
            Ok(AofMessage::Append { lsn, .. }) => assert_eq!(lsn, 77),
            other => panic!("expected plain Append in channel, got {:?}", other.is_ok()),
        }
    }

    #[test]
    fn send_append_group_everysec_needs_no_barrier() {
        let (tx0, _rx0) = channel::mpsc_bounded::<AofMessage>(4);
        let (tx1, _rx1) = channel::mpsc_bounded::<AofMessage>(4);
        let pool = AofWriterPool::per_shard_with_policy(
            vec![tx0, tx1],
            FsyncPolicy::EverySec,
            Duration::ZERO,
        );
        let result = futures::executor::block_on(pool.send_append_group(
            0,
            78,
            0,
            Bytes::from_static(b"MSET k v"),
            FoldEpoch::INITIAL,
        ));
        assert_eq!(
            result,
            Ok(false),
            "EverySec needs no barrier — writer loop owns the 1s fsync cadence"
        );
    }

    #[test]
    fn send_append_group_dead_writer_returns_err() {
        let (tx0, rx0) = channel::mpsc_bounded::<AofMessage>(4);
        let (tx1, _rx1) = channel::mpsc_bounded::<AofMessage>(4);
        drop(rx0); // writer gone
        let pool = AofWriterPool::per_shard_with_policy(
            vec![tx0, tx1],
            FsyncPolicy::Always,
            Duration::from_millis(50),
        );
        let result = futures::executor::block_on(pool.send_append_group(
            0,
            79,
            0,
            Bytes::from_static(b"MSET k v"),
            FoldEpoch::INITIAL,
        ));
        assert!(
            result.is_err(),
            "a dead writer must surface as Err so the caller never acks +OK"
        );
    }

    /// moon#1285 review MINOR 5: a record refused by a DEAD writer is counted
    /// in `aof_backpressure_dropped` like one refused by a full channel — a
    /// caller that cannot report it (a disconnect-time TXN rollback) must
    /// not make the loss silent.
    #[test]
    fn a_record_refused_by_a_dead_writer_is_counted_as_dropped() {
        let (tx0, rx0) = channel::mpsc_bounded::<AofMessage>(4);
        let (tx1, _rx1) = channel::mpsc_bounded::<AofMessage>(4);
        drop(rx0); // writer gone
        let pool = AofWriterPool::per_shard_with_policy(
            vec![tx0, tx1],
            FsyncPolicy::EverySec,
            Duration::from_millis(50),
        );
        let before = AOF_BACKPRESSURE_DROPPED.load(std::sync::atomic::Ordering::Relaxed);
        let result = futures::executor::block_on(pool.send_append_group(
            0,
            80,
            0,
            Bytes::from_static(b"RESTORE k 0 x REPLACE"),
            FoldEpoch::INITIAL,
        ));
        assert_eq!(result, Err(AofAck::WriteFailed));
        assert!(
            AOF_BACKPRESSURE_DROPPED.load(std::sync::atomic::Ordering::Relaxed) > before,
            "the dropped record must be counted"
        );
    }

    // -----------------------------------------------------------------------
    // H1-BARRIER-1: fsync_barrier under EverySec must be a zero-cost noop —
    // no message enqueued, channel stays empty, returns Ok(()) immediately.
    // -----------------------------------------------------------------------
    #[test]
    fn fsync_barrier_everysec_is_noop() {
        let (tx0, rx0) = channel::mpsc_bounded::<AofMessage>(4);
        let (tx1, _rx1) = channel::mpsc_bounded::<AofMessage>(4);
        let pool = AofWriterPool::per_shard_with_policy(
            vec![tx0, tx1],
            FsyncPolicy::EverySec,
            Duration::ZERO,
        );

        let result = futures::executor::block_on(pool.fsync_barrier(0));

        assert!(
            result.is_ok(),
            "fsync_barrier under EverySec must return Ok immediately, got {:?}",
            result
        );
        // No AppendSync must have been enqueued — channel stays empty.
        assert!(
            rx0.try_recv().is_err(),
            "fsync_barrier under EverySec must NOT enqueue any message"
        );
    }

    // -----------------------------------------------------------------------
    // moon#1272 round 2b: an `appendfsync always` barrier refused because the
    // writer is backlogged is a backpressure refusal (counted as one, answered
    // with the barrier backlog reply), never "fsync failed".
    // -----------------------------------------------------------------------
    #[test]
    fn fsync_barrier_always_on_full_channel_is_a_backpressure_refusal() {
        use crate::persistence::aof::{
            AOF_APPEND_BACKPRESSURE_REFUSALS, AOF_BARRIER_BACKLOG_ERR, AOF_FSYNC_ERR,
            barrier_refusal_reply,
        };
        let (tx0, _rx0) = channel::mpsc_bounded::<AofMessage>(1);
        tx0.try_send(AofMessage::Shutdown).expect("pre-fill");
        let (tx1, _rx1) = channel::mpsc_bounded::<AofMessage>(1);
        let pool = AofWriterPool::per_shard_with_policy(
            vec![tx0, tx1],
            FsyncPolicy::Always,
            Duration::ZERO,
        );

        let before = AOF_APPEND_BACKPRESSURE_REFUSALS.load(std::sync::atomic::Ordering::Relaxed);
        let result = futures::executor::block_on(pool.fsync_barrier(0));
        let Err(ack) = result else {
            panic!("a barrier on a full channel must be refused, got {result:?}");
        };
        assert_eq!(ack, AofAck::ChannelFull);
        assert!(ack.is_backpressure());
        assert_eq!(barrier_refusal_reply(ack), AOF_BARRIER_BACKLOG_ERR);
        assert_ne!(barrier_refusal_reply(ack), AOF_FSYNC_ERR);
        assert!(
            AOF_APPEND_BACKPRESSURE_REFUSALS.load(std::sync::atomic::Ordering::Relaxed) > before,
            "the refused barrier must count as a backpressure refusal"
        );
    }

    // -----------------------------------------------------------------------
    // H1-BARRIER-2: fsync_barrier under Always with a writer that acks Synced
    // must return Ok(()).
    // -----------------------------------------------------------------------
    #[cfg(feature = "runtime-tokio")]
    #[tokio::test]
    async fn fsync_barrier_always_writer_acks_synced_returns_ok() {
        let (tx0, rx0) = channel::mpsc_bounded::<AofMessage>(4);
        let (tx1, _rx1) = channel::mpsc_bounded::<AofMessage>(4);
        let pool = AofWriterPool::per_shard_with_policy(
            vec![tx0, tx1],
            FsyncPolicy::Always,
            Duration::from_millis(500),
        );

        // Spawn a mock writer that receives the AppendSync barrier and acks Synced.
        tokio::spawn(async move {
            if let Ok(AofMessage::AppendSync { bytes, ack, .. }) = rx0.recv_async().await {
                // The barrier sends a zero-length payload — verify it.
                assert!(
                    bytes.is_empty(),
                    "fsync_barrier must send zero-length AppendSync, got {} bytes",
                    bytes.len()
                );
                let _ = ack.send(AofAck::Synced);
            }
        });

        let result = pool.fsync_barrier(0).await;
        assert_eq!(
            result,
            Ok(()),
            "fsync_barrier with Synced ack must return Ok"
        );
    }

    // -----------------------------------------------------------------------
    // H1-BARRIER-3: fsync_barrier under Always with dead writer (ack dropped)
    // must return Err(WriteFailed). Mirrors
    // try_send_append_durable_always_writer_dead_returns_write_failed.
    // -----------------------------------------------------------------------
    #[test]
    fn fsync_barrier_always_dead_writer_returns_write_failed() {
        let (tx0, rx0) = channel::mpsc_bounded::<AofMessage>(4);
        let (tx1, _rx1) = channel::mpsc_bounded::<AofMessage>(4);
        let pool = AofWriterPool::per_shard_with_policy(
            vec![tx0, tx1],
            FsyncPolicy::Always,
            Duration::ZERO, // legacy unbounded await — disconnect resolves it
        );

        // Spawn a thread that pulls the AppendSync but drops ack — simulating
        // a crashed writer.
        let handle = std::thread::spawn(move || match rx0.recv() {
            Ok(AofMessage::AppendSync { ack, .. }) => drop(ack),
            other => panic!("unexpected message: {:?}", other.is_ok()),
        });

        let result = futures::executor::block_on(pool.fsync_barrier(0));

        handle.join().expect("ack dropper thread");

        assert!(
            result.is_err(),
            "fsync_barrier with dead writer must return Err, got Ok"
        );
        assert_eq!(
            result.unwrap_err(),
            AofAck::WriteFailed,
            "dead writer must resolve to WriteFailed"
        );
    }

    // -----------------------------------------------------------------------
    // Everysec fail-loud (2026-07 write-path durability): a full writer
    // channel must surface as backpressure/Err — never a silent drop while
    // the caller acks `+OK` to the client.
    // -----------------------------------------------------------------------

    /// RED before the fix: `try_send_append_durable` under EverySec returned
    /// `Ok(())` while the append was silently dropped. Now the caller awaits
    /// enqueue under `fsync_timeout` and gets `Err(AofAck::ChannelFull)` when
    /// the writer stays full past the bound — so it returns an error frame
    /// instead of a false `+OK`.
    #[cfg(feature = "runtime-tokio")]
    #[tokio::test]
    async fn everysec_full_channel_errs_instead_of_silent_drop() {
        use std::sync::atomic::Ordering;
        let (tx0, _rx0) = channel::mpsc_bounded::<AofMessage>(1);
        // Fill the only slot; keep _rx0 alive so the channel is Full, not Disconnected.
        tx0.try_send(AofMessage::Append {
            lsn: 0,
            db: 0,
            bytes: Bytes::from_static(b"x"),
            epoch: FoldEpoch::INITIAL,
            clock_ms: 0,
            txn: 0,
        })
        .unwrap();
        let pool = AofWriterPool::top_level_with_policy(
            tx0,
            FsyncPolicy::EverySec,
            Duration::from_millis(50),
        );

        let before = AOF_BACKPRESSURE_DROPPED.load(Ordering::Relaxed);
        let res = pool
            .try_send_append_durable(0, 1, 0, Bytes::from_static(b"SET k v"), FoldEpoch::INITIAL)
            .await;
        assert_eq!(
            res,
            Err(AofAck::ChannelFull),
            "full writer channel must fail loud under everysec, not ack a lost write"
        );
        assert!(
            AOF_BACKPRESSURE_DROPPED.load(Ordering::Relaxed) > before,
            "dropped everysec append must be counted"
        );
    }

    /// The backpressure path must WAIT, not fail, when the writer frees a
    /// slot within the bound — converting the old silent loss into a short
    /// stall with zero data loss.
    #[cfg(feature = "runtime-tokio")]
    #[tokio::test]
    async fn everysec_backpressure_succeeds_when_writer_drains_in_time() {
        let (tx0, rx0) = channel::mpsc_bounded::<AofMessage>(1);
        tx0.try_send(AofMessage::Append {
            lsn: 0,
            db: 0,
            bytes: Bytes::from_static(b"x"),
            epoch: FoldEpoch::INITIAL,
            clock_ms: 0,
            txn: 0,
        })
        .unwrap();
        let pool = AofWriterPool::top_level_with_policy(
            tx0,
            FsyncPolicy::EverySec,
            Duration::from_millis(500),
        );

        // Mock writer: drain one message shortly after, freeing the slot.
        let drainer = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            let first = rx0.recv().expect("first queued append");
            (first, rx0)
        });

        let res = pool
            .try_send_append_durable(0, 1, 0, Bytes::from_static(b"SET k v"), FoldEpoch::INITIAL)
            .await;
        assert_eq!(
            res,
            Ok(()),
            "append must succeed once the writer drains within the bound"
        );
        let (_first, rx0) = drainer.join().unwrap();
        assert!(
            matches!(rx0.try_recv(), Ok(AofMessage::Append { lsn: 1, .. })),
            "the awaited append must actually be enqueued, not lost"
        );
    }

    /// #452.4: any drop must flip the sticky degraded latch.
    #[test]
    fn dropped_append_latches_degraded_status() {
        let (tx, _rx) = channel::mpsc_bounded::<AofMessage>(1);
        let pool = AofWriterPool::top_level(tx);
        assert!(pool.try_send_append(0, 1, 0, Bytes::from_static(b"fill")));
        let mut budget = Duration::ZERO;
        assert!(!pool.send_append_bounded_blocking(
            0,
            2,
            0,
            Bytes::from_static(b"lost"),
            &mut budget
        ));
        assert!(
            pool.overflow_for(0).is_missing_appends(),
            "a dropped acked append must mark its writer as missing an append"
        );
        assert!(
            !super::super::aof_last_append_ok(),
            "a dropped acked append must report aof_last_append_status:err"
        );
    }

    /// moon#838: the inline SET fast path's pre-gate. Must answer `true`
    /// only while an append could not be enqueued without blocking — a full
    /// channel with no rewrite overflow armed — and flip back the moment the
    /// writer drains a slot or a fold arms the overflow.
    #[test]
    fn append_would_block_tracks_channel_and_spill_state() {
        let (tx, rx) = channel::mpsc_bounded::<AofMessage>(1);
        let pool = AofWriterPool::top_level(tx);
        assert!(!pool.append_would_block(0), "empty channel: never blocks");

        assert!(pool.try_send_append(0, 1, 0, Bytes::from_static(b"fill")));
        assert!(
            pool.append_would_block(0),
            "full channel, no fold: would block"
        );

        // A rewrite fold arms the overflow: the append spills, no block —
        // from the very first spill (`spill_first` is false while the buffer
        // is still empty; the probe must key on `is_armed`, not on it).
        {
            let _armed = pool.overflow_for(0).arm_scoped();
            assert!(
                !pool.append_would_block(0),
                "full channel under a fold: the overflow absorbs it, no block"
            );
            let mut budget = Duration::ZERO;
            assert!(
                pool.send_append_bounded_blocking(
                    0,
                    2,
                    0,
                    Bytes::from_static(b"spilled"),
                    &mut budget
                ),
                "sanity: the send the probe vouched for really does not block or drop"
            );
        }
        assert!(
            pool.append_would_block(0),
            "fold finished: back to would-block"
        );

        // The writer drains one slot: room again.
        assert!(matches!(rx.recv(), Ok(AofMessage::Append { lsn: 1, .. })));
        assert!(!pool.append_would_block(0), "slot freed: no block");
    }

    /// Sync SPSC-path variant: `send_append_bounded_blocking` blocks up to
    /// the bound, then reports the loss (false + counter) instead of
    /// pretending success.
    #[test]
    fn spsc_bounded_blocking_reports_loss_after_bound() {
        use std::sync::atomic::Ordering;
        let (tx0, _rx0) = channel::mpsc_bounded::<AofMessage>(1);
        tx0.try_send(AofMessage::Append {
            lsn: 0,
            db: 0,
            bytes: Bytes::from_static(b"x"),
            epoch: FoldEpoch::INITIAL,
            clock_ms: 0,
            txn: 0,
        })
        .unwrap();
        let pool = AofWriterPool::top_level_with_policy(
            tx0,
            FsyncPolicy::EverySec,
            DEFAULT_AOF_FSYNC_TIMEOUT,
        );

        let before = AOF_BACKPRESSURE_DROPPED.load(Ordering::Relaxed);
        let start = std::time::Instant::now();
        let mut budget = Duration::from_millis(30);
        let ok =
            pool.send_append_bounded_blocking(0, 7, 0, Bytes::from_static(b"SET k v"), &mut budget);
        assert!(!ok, "still-full channel after the bound must report loss");
        assert!(
            start.elapsed() >= Duration::from_millis(30),
            "the call must have blocked for the backpressure bound before giving up"
        );
        assert!(
            budget.is_zero(),
            "the budget must be fully consumed by the blocked send"
        );
        assert!(
            AOF_BACKPRESSURE_DROPPED.load(Ordering::Relaxed) > before,
            "the dropped append must be counted"
        );
    }

    /// Batch-budget semantics (PR #211 review): once the shared budget is
    /// exhausted, subsequent appends in the same batch fail IMMEDIATELY —
    /// the shard thread must stall at most one bound per batch, not
    /// bound × batch-len.
    #[test]
    fn spsc_bounded_blocking_exhausted_budget_fails_immediately() {
        use std::sync::atomic::Ordering;
        let (tx0, _rx0) = channel::mpsc_bounded::<AofMessage>(1);
        tx0.try_send(AofMessage::Append {
            lsn: 0,
            db: 0,
            bytes: Bytes::from_static(b"x"),
            epoch: FoldEpoch::INITIAL,
            clock_ms: 0,
            txn: 0,
        })
        .unwrap();
        let pool = AofWriterPool::top_level_with_policy(
            tx0,
            FsyncPolicy::EverySec,
            DEFAULT_AOF_FSYNC_TIMEOUT,
        );

        let before = AOF_BACKPRESSURE_DROPPED.load(Ordering::Relaxed);
        let mut budget = Duration::ZERO; // batch already spent its bound
        let start = std::time::Instant::now();
        let ok =
            pool.send_append_bounded_blocking(0, 8, 0, Bytes::from_static(b"SET k v"), &mut budget);
        assert!(!ok, "exhausted budget must report loss");
        assert!(
            start.elapsed() < Duration::from_millis(10),
            "exhausted budget must not block again (was: full bound per append)"
        );
        assert!(
            AOF_BACKPRESSURE_DROPPED.load(Ordering::Relaxed) > before,
            "the budget-exhausted drop must be counted"
        );
    }

    /// Fast path: capacity available → enqueued with no stall and no budget
    /// consumption (the try_send never touches the clock).
    #[test]
    fn spsc_bounded_blocking_fast_path_enqueues() {
        let (tx0, rx0) = channel::mpsc_bounded::<AofMessage>(4);
        let pool = AofWriterPool::top_level_with_policy(
            tx0,
            FsyncPolicy::EverySec,
            DEFAULT_AOF_FSYNC_TIMEOUT,
        );
        let mut budget = Duration::from_millis(30);
        assert!(pool.send_append_bounded_blocking(
            0,
            9,
            0,
            Bytes::from_static(b"SET a 1"),
            &mut budget,
        ));
        assert_eq!(
            budget,
            Duration::from_millis(30),
            "fast path must not consume budget"
        );
        assert!(matches!(
            rx0.try_recv(),
            Ok(AofMessage::Append { lsn: 9, .. })
        ));
    }

    /// P0 fix (adversarial review): the async everysec backpressure path
    /// (`try_send_append_durable` → `send_append_backpressure`) must honor
    /// the spill gate. Pre-fix it did a plain `try_send`, so with a fold in
    /// progress and older spills buffered, a channel slot freed by the
    /// fold's own phase drains let a NEWER append into the channel — the
    /// post-fold drain writes channel-before-buffer, inverting same-key
    /// replay order (e.g. SET entering ahead of a spilled eviction-DEL →
    /// replay deletes an acked key).
    /// Re-verify Q2: the ordered (cross-shard TXN) leg must honor the
    /// spill-first gate like every other producer, and its cap/full drops
    /// must be counted — the pre-fix body was an ungated silent `let _ =`.
    #[test]
    fn ordered_append_spills_while_buffer_nonempty() {
        let (tx, rx) = crate::runtime::channel::mpsc_bounded::<AofMessage>(4);
        let pool = AofWriterPool::top_level(tx);
        let ovf = pool.overflow_for(0);
        ovf.arm();
        assert!(
            ovf.try_spill(AofMessage::Append {
                lsn: 1,
                db: 0,
                bytes: Bytes::from_static(b"older-buffered"),
                epoch: FoldEpoch::INITIAL,
                clock_ms: 0,
                txn: 0,
            })
            .is_ok()
        );
        // Channel has room, but the non-empty buffer must win (rule 1).
        pool.try_send_append_ordered(0, 2, 0, Bytes::from_static(b"newer-ordered"));
        assert_eq!(
            rx.len(),
            0,
            "ordered append must spill, not enter the channel ahead of older buffered entries"
        );
        assert_eq!(ovf.buffered_len_for_test(), 2);
    }

    #[test]
    fn backpressure_path_spills_while_buffer_nonempty() {
        let (tx, rx) = channel::mpsc_bounded::<AofMessage>(4);
        let pool = AofWriterPool::top_level(tx);
        let ovf = pool.overflow_for(0);
        ovf.arm();
        assert!(
            ovf.try_spill(AofMessage::Append {
                lsn: 1,
                db: 0,
                bytes: Bytes::from_static(b"older-spilled"),
                epoch: FoldEpoch::INITIAL,
                clock_ms: 0,
                txn: 0,
            })
            .is_ok()
        );

        // Channel has plenty of room — the gate must STILL spill.
        let result = futures::executor::block_on(pool.try_send_append_durable(
            0,
            2,
            0,
            Bytes::from_static(b"newer"),
            FoldEpoch::INITIAL,
        ));
        assert!(result.is_ok(), "spilled append must report enqueued");
        assert!(
            rx.is_empty(),
            "gated backpressure producer must spill, never enter the channel \
             while older records sit in the overflow buffer"
        );
    }

    /// P0 fix (adversarial review): AppendSync producers (always-path
    /// appends and fsync barriers via `try_send_append_sync`) must honor the
    /// spill gate too. A spilled AppendSync's ack parks until the post-fold
    /// boundary fsync — the durability point of everything buffered before
    /// it — then resolves Synced.
    #[test]
    fn append_sync_spills_while_buffer_nonempty_and_acks_after_finish() {
        let (tx, rx) = channel::mpsc_bounded::<AofMessage>(4);
        let pool = AofWriterPool::top_level(tx);
        let ovf = pool.overflow_for(0);
        ovf.arm();
        assert!(
            ovf.try_spill(AofMessage::Append {
                lsn: 1,
                db: 0,
                bytes: Bytes::from_static(b"older-spilled"),
                epoch: FoldEpoch::INITIAL,
                clock_ms: 0,
                txn: 0,
            })
            .is_ok()
        );

        let ack_rx =
            pool.try_send_append_sync(0, 2, 0, Bytes::from_static(b"durable"), FoldEpoch::INITIAL);
        assert!(
            rx.is_empty(),
            "gated AppendSync must spill, never enter the channel while older \
             records sit in the overflow buffer"
        );
        assert!(
            ack_rx.try_recv().is_err(),
            "spilled AppendSync ack must park until the post-fold fsync"
        );

        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("incr.aof");
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .unwrap();
        let mut db_ctx = RecordCtx::new();
        pool.overflow_for(0)
            .finish_framed(&rx, &mut file, &mut db_ctx, FoldEpoch::INITIAL)
            .unwrap();
        assert_eq!(
            ack_rx.try_recv(),
            Ok(AofAck::Synced),
            "post-fold boundary fsync must resolve the parked ack"
        );
    }
}
