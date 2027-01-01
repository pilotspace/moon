//! AOF writer tasks: single-file and per-shard background append loops.
#![allow(unused_imports, unused_variables, unreachable_code, clippy::empty_loop)]

use super::rewrite::{
    FoldOutcome, do_rewrite_per_shard, drain_pending_appends_framed, rewrite_aof_sharded_sync,
    sync_and_fulfill_drain,
};
use super::*;
// moon#1266: the everysec fsync runs on a per-writer agent thread.
use super::fsync_agent::{Claim, EverysecSync, sync_gate_for_test};
// `do_rewrite_single` / `do_rewrite_sharded` exist only under the monoio runtime.
#[cfg(feature = "runtime-monoio")]
use super::rewrite::{do_rewrite_sharded, do_rewrite_single};

// Group-commit batching seam (wal-group-commit). All four writer loops drain a
// ready batch via `collect_group_commit_batch` and ack through `group_commit`'s
// shared ordering; the sync monoio TopLevel path commits through a
// `GroupCommitSink`, while the async/framed paths replicate the same invariant
// inline (one fsync per batch, ack AFTER the fsync) — see group_commit.rs.
use super::group_commit::{
    self, AOF_GROUP_COMMIT_MAX_BATCH, AOF_GROUP_COMMIT_MAX_BYTES, BatchAck,
    collect_group_commit_batch,
};
#[cfg(feature = "runtime-monoio")]
use super::group_commit::{BatchBuf, GroupCommitSink, commit_group_commit_batch_with};

/// Capacity of the tokio writers' `BufWriter`: `tokio::fs::File`'s own
/// per-operation maximum (tokio's `DEFAULT_MAX_BUF_SIZE`, 2 MiB). A
/// `tokio::fs::File` hands at most that much to one blocking-pool hop,
/// whatever it is given, so a larger `BufWriter` buys no fewer hops.
#[cfg(feature = "runtime-tokio")]
const AOF_TOKIO_BUF_CAPACITY: usize = 2 * 1024 * 1024;

/// The tokio writers' `BufWriter` (moon#1187): large enough that a batch
/// reaches the kernel in one `tokio::fs` blocking-pool hop per 2 MiB instead
/// of one per 8 KiB (~128 per 1 MiB batch). The capacity is not a durability
/// bound: every batch ends with [`flush_batch_to_kernel`].
///
/// Sized at [`AOF_TOKIO_BUF_CAPACITY`], not at a whole group-commit batch
/// (moon#1226): it was `AOF_GROUP_COMMIT_MAX_BYTES` (8 MiB) per writer, one
/// per shard, never shrunk — up to 8 MiB resident per shard after one large
/// batch — and the file below still took it 2 MiB per hop. Same hop count,
/// a quarter of the memory. Generic over the sink only so the hop count can
/// be tested against a model of `tokio::fs::File`.
#[cfg(feature = "runtime-tokio")]
fn aof_buf_writer<W: tokio::io::AsyncWrite>(file: W) -> tokio::io::BufWriter<W> {
    tokio::io::BufWriter::with_capacity(AOF_TOKIO_BUF_CAPACITY, file)
}

/// After a batch is buffered: push it to the kernel (moon#1266). A SIGKILL
/// does not touch the kernel page cache, so once `write(2)` has returned the
/// batch survives a process crash under every `appendfsync` policy — what
/// redis guarantees by writing its AOF buffer before it sends the replies of
/// an event-loop iteration. It used to stay in the `BufWriter` until 8 KiB
/// had accumulated, and a SIGKILL took that tail with it.
///
/// `flush()` also waits for the write `tokio::fs::File` may still have in
/// flight on the blocking pool (its `poll_write` returns before the write
/// is done), so on `Ok` the bytes are in the kernel, not merely handed off.
/// Cost: one blocking-pool hop per batch instead of one per 8 KiB.
#[cfg(feature = "runtime-tokio")]
async fn flush_batch_to_kernel(
    writer: &mut tokio::io::BufWriter<tokio::fs::File>,
) -> std::io::Result<()> {
    use tokio::io::AsyncWriteExt;
    writer.flush().await
}

/// Idle-adaptive wake cadence for a background AOF writer's channel poll
/// (RSS/CPU wave 5, item B).
///
/// All four steady-state writer loops (PerShard monoio/tokio, TopLevel
/// monoio/tokio) poll their channel with a bounded timeout so the EverySec proactive-fsync
/// deadline check that follows every wake still fires when no new Appends
/// ever arrive. A FIXED cadence forever (previously 50ms monoio / 200ms
/// tokio) means an idle server's AOF writer thread wakes 5-20 times a
/// second doing nothing. Escalating the wait once a poll times out with
/// nothing queued costs nothing: the poll races a message against the
/// deadline, so a real write always wakes the loop immediately regardless
/// of how long the timeout is set — only the "still idle, re-check
/// nothing" cadence relaxes.
///
/// # The one invariant that must never regress
///
/// The EverySec bound ("the oldest unflushed byte reaches disk within ~1s +
/// one wake") must hold exactly as it did under the old fixed cadence.
/// [`IdleWait`] enforces this the same way the ground rules require:
/// escalation is refused (stays pinned at the fast floor) whenever
/// [`Self::mark_pending`] has been called and not yet cleared by
/// [`Self::clear_pending`] — i.e. whenever there is a write buffered under
/// `FsyncPolicy::EverySec` that has not yet been fsynced, or a manually
/// back-dated everysec deadline (`EverysecSync::backdate`, the F6 post-fold
/// drain trick) representing an
/// imminent deadline. `FsyncPolicy::Always` never buffers past its own
/// batch (fsynced same-iteration) and `FsyncPolicy::No` has no deadline at
/// all, so neither ever calls `mark_pending` — both escalate freely once
/// idle, which is correct: there is nothing time-sensitive to protect.
struct IdleWait {
    step: usize,
    pending: bool,
    /// The last receive returned a message that arrived promptly: poll
    /// before parking (see `poll::recv_next`).
    warm: bool,
}

/// Escalation ladder: fast floor for responsiveness right after activity,
/// capped at 1s (never longer than the EverySec deadline itself).
const AOF_IDLE_WAIT_STEPS: &[std::time::Duration] = &[
    std::time::Duration::from_millis(50),
    std::time::Duration::from_millis(250),
    std::time::Duration::from_secs(1),
];

/// Test-only WRITER stall at the EverySec deadline (moon#838 / moon#769
/// pinning tests): `MOON_TEST_AOF_FSYNC_STALL_MS=<ms>` holds the writer
/// thread for that long each time its everysec deadline comes due, just
/// before it hands the fsync to the agent. While it holds, nothing drains —
/// the condition that fills the 10k writer channel under pipelined load,
/// made deterministic on any host.
///
/// Since moon#1266 a slow fsync runs on the agent thread and no longer holds
/// the writer by itself; what this still models is a writer that cannot make
/// progress while the disk is slow (on Linux a `write(2)` to a file whose
/// fdatasync is running can block behind it — redis's reason for its
/// postpone rule). `MOON_TEST_AOF_SYNC_GATE` holds the fsync itself.
/// Read once; unset or unparsable is a no-op. Production cost: one
/// `OnceLock` load per everysec deadline (<= 1/s).
fn stall_everysec_fsync_for_test() {
    static STALL: std::sync::OnceLock<std::time::Duration> = std::sync::OnceLock::new();
    let stall = *STALL.get_or_init(|| {
        std::env::var("MOON_TEST_AOF_FSYNC_STALL_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .map(std::time::Duration::from_millis)
            .unwrap_or(std::time::Duration::ZERO)
    });
    if !stall.is_zero() {
        std::thread::sleep(stall);
    }
}

// The clean-close marker of an orderly stop (R2 review of moon#1283).
mod close;
// The writer's side of the moon#1266 1A lane.
mod lane_hooks;
// The monoio writers' channel receive: warm poll, then park (moon#1266).
#[cfg(feature = "runtime-monoio")]
mod poll;
#[cfg(feature = "runtime-monoio")]
use poll::recv_next;

impl IdleWait {
    fn new() -> Self {
        Self {
            step: 0,
            pending: false,
            warm: false,
        }
    }

    /// The last receive returned a message: poll before parking.
    #[cfg_attr(not(feature = "runtime-monoio"), allow(dead_code))] // monoio poll only
    fn warm(&self) -> bool {
        self.warm
    }

    /// Wait duration to use for the next channel poll.
    fn current(&self) -> std::time::Duration {
        AOF_IDLE_WAIT_STEPS[self.step]
    }

    /// A message (data or control) was just received: reset to the fast
    /// floor so the very next poll — which re-checks the EverySec deadline
    /// — happens promptly again, exactly like the old fixed cadence did.
    /// (Whether the next receive warm-polls is `recv_next`'s call.)
    fn on_message(&mut self) {
        self.step = 0;
    }

    /// The poll timed out with nothing queued. Escalates towards the max
    /// step UNLESS a deadline is still pending (see struct docs) — in that
    /// case the wait stays at its current (already-fast, since
    /// `on_message` just reset it) step so the deadline is re-checked
    /// promptly instead of drifting out to the escalated cadence.
    fn on_timeout(&mut self) {
        self.warm = false;
        if !self.pending {
            self.step = (self.step + 1).min(AOF_IDLE_WAIT_STEPS.len() - 1);
        }
    }

    /// Mark that the everysec deadline is now owed (unsynced/imminent)
    /// (a batch was buffered under `FsyncPolicy::EverySec` without an
    /// immediate fsync, or the deadline was manually back-dated). Blocks
    /// further escalation until [`Self::clear_pending`].
    fn mark_pending(&mut self) {
        self.pending = true;
    }

    /// The pending deadline was satisfied (a proactive or batch fsync just
    /// succeeded) — escalation may resume from here.
    fn clear_pending(&mut self) {
        self.pending = false;
    }
}

/// A sync [`GroupCommitSink`] over a `std::fs::File` for the monoio writer
/// loops. `write_all` appends raw bytes (an empty buffer — a zero-length
/// H1-BARRIER `AppendSync` — is a no-op); `sync` does the single per-batch
/// `flush()+sync_data()` and records the fsync metric on success.
///
/// `fail_sync` mirrors the legacy `MOON_TEST_AOF_FSYNC_FAIL` injection: when set,
/// `sync()` returns an error so the whole batch resolves `FsyncFailed` (the
/// client sees `AOF_FSYNC_ERR`, never `+OK`) without touching durable storage.
#[cfg(feature = "runtime-monoio")]
struct FileGroupSink<'a> {
    file: &'a mut std::fs::File,
    fail_sync: bool,
}

#[cfg(feature = "runtime-monoio")]
impl GroupCommitSink for FileGroupSink<'_> {
    #[inline]
    fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
        use std::io::Write;
        if buf.is_empty() {
            return Ok(()); // zero-length barrier: fsync+ack only, no on-disk record
        }
        self.file.write_all(buf)
    }

    #[inline]
    fn sync(&mut self) -> std::io::Result<()> {
        use std::io::Write;
        if self.fail_sync {
            return Err(std::io::Error::other("MOON_TEST_AOF_FSYNC_FAIL"));
        }
        sync_gate_for_test();
        let t = Instant::now();
        let r = self.file.flush().and_then(|_| self.file.sync_data());
        if r.is_ok() {
            crate::admin::metrics_setup::record_aof_fsync(t.elapsed().as_micros() as u64);
        }
        r
    }
}

/// Background AOF writer task. Receives commands via mpsc channel and appends them
/// to the AOF file. Handles fsync according to the configured policy.
///
/// `fold_channels` — for the TopLevel `--shards 1` path: an optional
/// `(fold_producer, fold_notifier)` pair for shard 0, wired by `main.rs` via
/// `set_fold_channels` + extracted here.  When `Some`, `do_rewrite_sharded`
/// uses the C4 cooperative-snapshot fold; when `None` (legacy, no AOF fold
/// wired), `do_rewrite_sharded` falls back to an error-abort so the old
/// generation stays authoritative rather than deadlocking.
pub async fn aof_writer_task(
    rx: channel::MpscReceiver<AofMessage>,
    aof_path: PathBuf,
    configured_fsync: FsyncPolicy,
    cancel: CancellationToken,
    fold_channels: Option<(
        Arc<parking_lot::Mutex<ringbuf::HeapProd<crate::shard::dispatch::ShardMessage>>>,
        Arc<crate::runtime::channel::Notify>,
    )>,
    lane: Arc<super::lane::AofLane>,
) {
    #[cfg(feature = "runtime-tokio")]
    use tokio::io::AsyncWriteExt;
    let _lane_close = super::lane::CloseOnExit(Arc::clone(&lane)); // moon#1266 1A

    // R2b review P1: main.rs may still publish a fresh generation over this
    // path by rename (`fresh_generation`); opening it first would leave this
    // writer appending to the replaced inode.
    #[cfg(feature = "runtime-tokio")]
    if !super::open_gate::wait_writer_open(&aof_path, &cancel).await {
        info!("AOF writer: cancelled before the boot opened its generation");
        return;
    }
    // Open file in append mode (create if not exists)
    #[cfg(feature = "runtime-tokio")]
    let file: tokio::fs::File = match tokio::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&aof_path)
        .await
    {
        Ok(f) => f,
        Err(e) => {
            error!("Failed to open AOF file {}: {}", aof_path.display(), e);
            return;
        }
    };

    #[cfg(feature = "runtime-tokio")]
    let mut writer = aof_buf_writer(file);
    // moon#1266: the everysec deadline and its fsync agent.
    #[cfg(feature = "runtime-tokio")]
    let mut everysec = EverysecSync::new(0, super::runtime_fsync::effective(configured_fsync));
    // Torn-write latch (tokio TopLevel): once a batch write fails partway, the
    // plain-RESP stream may carry a partial record — never append more bytes nor
    // claim durability after the tear. Latched for the writer's lifetime; reset
    // only on a successful rewrite (the rewrite replaces the file with a fresh
    // one). Mirrors the monoio TopLevel and both per-shard writers, which already
    // carry this latch (group_commit::CommitOutcome.write_failed ⇒ "latch must
    // engage").
    #[cfg(feature = "runtime-tokio")]
    let mut write_error = false;
    // Test-only fault injection: when MOON_TEST_AOF_FSYNC_FAIL=1 every AppendSync
    // batch acks FsyncFailed instead of Synced (read once; zero cost in prod).
    // Mirrors the monoio TopLevel + per-shard writers so the AOF_FSYNC_ERR wire
    // path is exercised identically under both runtimes (shards=1 TopLevel).
    #[cfg(feature = "runtime-tokio")]
    let fail_fsync_for_test = std::env::var("MOON_TEST_AOF_FSYNC_FAIL").as_deref() == Ok("1");
    // Idle-adaptive channel-poll wake cadence (RSS/CPU wave 5, item B) — see
    // `IdleWait` docs above. Declared outside the `loop` below (not inside
    // the per-iteration `#[cfg(runtime-tokio)]` block) so its escalation
    // state survives across iterations.
    #[cfg(feature = "runtime-tokio")]
    let mut idle_wait = IdleWait::new();
    // task #35: AOF db-aware writer — see the monoio TopLevel loop above for
    // the full rationale. Resets to 0 on every successful rewrite (fresh
    // file: replay starts a segment at db 0); starts unknown, because the
    // file opened above may end in the previous run's `SELECT` (R1 review).
    #[cfg(feature = "runtime-tokio")]
    let mut last_db = RecordCtx::appending(&aof_path);
    // #455: snapshot epoch of the generation this writer appends to; records
    // stamped below it are already in that generation's base and are dropped
    // wherever they are dequeued. Moves only when a fold's generation is
    // committed (see `FoldOutcome`).
    #[cfg(feature = "runtime-tokio")]
    let mut fold_floor = FoldEpoch::INITIAL;

    // Monoio path: multi-part AOF (base RDB + incremental RESP) with sync I/O.
    //
    // On startup, if appendonlydir/ exists with a manifest, open the current
    // incr file for appending. Otherwise start fresh with seq 1.
    // On BGREWRITEAOF: snapshot → write new base RDB → create new incr → advance manifest.
    #[cfg(feature = "runtime-monoio")]
    {
        use crate::persistence::aof_manifest::AofManifest;
        use std::io::Write;

        // Resolve the persistence base directory from aof_path's parent.
        let base_dir = aof_path.parent().unwrap_or(Path::new(".")).to_path_buf();

        // Load manifest — do NOT create one here if it doesn't exist.
        // main.rs recovery runs concurrently and must finish before a manifest
        // is created, to avoid racing against legacy single-file AOF detection.
        // main.rs will create the manifest after recovery completes.
        //
        // A corrupt manifest is fatal — exit the writer so the server startup
        // notices and fails loud rather than silently overwriting.
        //
        // Bounded wait: check the cancellation token each iteration and enforce
        // a hard timeout so the writer doesn't spin forever if main.rs fails to
        // create the manifest (e.g. disk full, permission error).
        //
        // task #27 (SHUTDOWN) fix: `AofManifest::load` runs BEFORE the
        // cancellation/timeout checks, not after. A client can already be
        // connected and writing (queuing `Append` messages into `rx`) while
        // main.rs's recovery is still mid-flight creating this manifest on a
        // separate thread -- that's the documented race this loop exists to
        // wait out. The old ordering checked `cancel.is_cancelled()` FIRST:
        // a graceful shutdown landing in that same window made the writer
        // return immediately without ever loading the now-current manifest,
        // silently discarding every already-queued Append (reproduced via
        // SHUTDOWN arriving <50ms after boot -- `AOF writer: cancelled while
        // waiting for manifest` with zero bytes ever written to the incr
        // file). Trying the load first means a manifest that exists by the
        // time we get here is never missed just because a shutdown signal
        // happened to land in the same instant.
        let manifest_wait_start = Instant::now();
        const MANIFEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);
        let mut manifest = loop {
            match AofManifest::load(&base_dir) {
                Ok(Some(m)) => break m,
                Ok(None) => {
                    // main.rs recovery hasn't created the manifest yet — wait,
                    // unless we're being torn down or have waited too long.
                    if cancel.is_cancelled() {
                        info!("AOF writer: cancelled while waiting for manifest");
                        return;
                    }
                    if manifest_wait_start.elapsed() > MANIFEST_TIMEOUT {
                        error!(
                            "AOF writer: manifest not found at {} after {:?}. Writer exiting; check recovery logs.",
                            base_dir.display(),
                            MANIFEST_TIMEOUT,
                        );
                        return;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                Err(e) => {
                    error!(
                        "AOF manifest corrupt at {}: {}. Writer exiting; persistence disabled.",
                        base_dir.display(),
                        e
                    );
                    return;
                }
            }
        };

        // Open the current incremental file for appending
        let incr_path = manifest.incr_path();
        let mut file = match std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&incr_path)
        {
            Ok(f) => f,
            Err(e) => {
                error!(
                    "Failed to open AOF incr file {}: {}",
                    incr_path.display(),
                    e
                );
                return;
            }
        };
        info!(
            "AOF writer: seq {}, incr={}",
            manifest.seq,
            incr_path.display()
        );

        // moon#1266: the everysec deadline and its fsync agent.
        let mut everysec = EverysecSync::new(0, super::runtime_fsync::effective(configured_fsync));

        let mut write_error = false;

        // Test-only fault injection: same env var as the PerShard writer.
        // Read once at task startup; zero cost in production (var absent).
        let fail_fsync_for_test = std::env::var("MOON_TEST_AOF_FSYNC_FAIL").as_deref() == Ok("1");

        // Idle-adaptive channel-poll wake cadence (RSS/CPU wave 5, item B) —
        // see `IdleWait` docs near the top of this file. This loop used to
        // block on an UNTIMED `rx.recv()`, with the EverySec deadline check
        // only inside the batch path: a batch buffered without a per-batch
        // fsync only became durable when the NEXT message happened to
        // arrive, so idle-after-a-burst deferred the fsync indefinitely
        // (host-crash exposure only — the per-batch flush already reaches
        // the kernel page cache, so a plain process kill loses nothing).
        // The bounded recv + end-of-loop proactive fsync below restore the
        // ~1s EverySec bound exactly like the PerShard writers.
        let mut idle_wait = IdleWait::new();
        // task #35 + moon#1283: the writer's record context. A non-empty
        // record whose db differs gets a `SELECT <db>` first, and one whose
        // clock differs from the last stamp a `MOON.TS <ms>` first (see
        // `inject_record_prefixes`). Reset whenever a NEW incr/base file
        // becomes the append target (replay starts each incr at db 0, with
        // no clock). It STARTS unknown (`appending`): the incr opened above
        // may be the previous run's, ending in any `SELECT` (R1 review).
        let mut last_db = RecordCtx::appending(&incr_path);
        // #455: see the tokio declaration above.
        let mut fold_floor = FoldEpoch::INITIAL;
        // moon#1187: persistent batch-coalescing buffer (shrink hysteresis) —
        // a multi-message batch no longer allocates a fresh buffer.
        let mut batch_scratch = BatchBuf::new();

        loop {
            // R1 review, finding 8: `CONFIG SET appendfsync` applies from this
            // wake on (`runtime_fsync`); leaving everysec drains the agent.
            let fsync = super::runtime_fsync::effective(configured_fsync);
            if everysec.set_policy(fsync) {
                idle_wait.clear_pending();
            }
            // moon#1266 1A (W2B-1): hold under always, else offer before the receive.
            lane_hooks::top_of_wake(
                &lane,
                &rx,
                fsync,
                &mut write_error,
                &mut last_db,
                fold_floor,
                &file,
            );
            // Group commit: wait (bounded) for one message, then
            // opportunistically drain whatever else is already queued into a
            // bounded batch so a single fsync makes the whole batch durable
            // (TopLevel = plain RESP bytes). On timeout, fall through (None)
            // to the EverySec proactive fsync at the end of the loop.
            // Park-free under EverySec/No so producer try_sends never pay a
            // futex wake on the shard thread — see `poll_recv`.
            let first = match recv_next(&rx, &mut idle_wait, lane_hooks::park(&lane, fsync)) {
                Ok(m) => {
                    idle_wait.on_message();
                    Some(m)
                }
                Err(flume::RecvTimeoutError::Timeout) => {
                    idle_wait.on_timeout();
                    None
                }
                Err(flume::RecvTimeoutError::Disconnected) => {
                    // Channel disconnected — final sync + shut down.
                    lane_hooks::reclaim(&lane, &mut last_db, &mut write_error);
                    if !write_error {
                        close::append_sync(&mut file, &mut last_db, false);
                        if let Err(e) = file.flush().and_then(|_| file.sync_data()) {
                            error!("AOF final sync failed (seq {}): {}", manifest.seq, e);
                        }
                    }
                    info!("AOF writer shutting down (monoio, seq {})", manifest.seq);
                    break;
                }
            };

            if let Some(first) = first {
                lane_hooks::reclaim(&lane, &mut last_db, &mut write_error); // moon#1266 1A
                let mut batch = collect_group_commit_batch(
                    first,
                    || rx.try_recv().ok(),
                    AOF_GROUP_COMMIT_MAX_BATCH,
                    AOF_GROUP_COMMIT_MAX_BYTES,
                );
                // task #35: inject SELECT <db> records ahead of any db switch
                // before committing — rides the same write path as any other
                // record (raw bytes on this TopLevel format). #455: drops
                // records already folded into the committed base first.
                batch.data = inject_record_prefixes(
                    std::mem::take(&mut batch.data),
                    fold_floor,
                    &mut last_db,
                );

                // -- commit the data batch (one fsync under Always; deadline under everysec) --
                if !batch.data.is_empty() {
                    if write_error {
                        // Persistent I/O failure latched: drop appends and fail every
                        // AppendSync waiter — never a false durability claim.
                        let _ = group_commit::ack_batch(&mut batch, BatchAck::WriteFailed);
                    } else {
                        let do_fsync = group_commit::batch_needs_fsync(fsync);
                        let mut sink = FileGroupSink {
                            file: &mut file,
                            fail_sync: fail_fsync_for_test,
                        };
                        let outcome = commit_group_commit_batch_with(
                            &mut sink,
                            &mut batch,
                            do_fsync,
                            &mut batch_scratch,
                        );
                        if outcome.write_failed {
                            // A torn write may leave a partial record — latch so no
                            // further bytes are appended after the tear.
                            error!(
                                "AOF batch write failed (seq {}). Persistence degraded.",
                                manifest.seq
                            );
                            write_error = true;
                        }
                        // EverySec: the batch was written but not per-batch-fsynced
                        // (do_fsync=false; any AppendSync was acked once written,
                        // `batch_needs_fsync`). The end-of-loop hand-off to the fsync agent
                        // makes it durable within the 1s bound — pin the idle
                        // wait at its fast floor until that hand-off clears it.
                        if fsync == FsyncPolicy::EverySec && !write_error {
                            everysec.note_written();
                            idle_wait.mark_pending();
                        }
                    }
                }

                // -- handle the control message that ended the drain (if any) --
                // A control message is NEVER absorbed into the batch: the batch above
                // is already committed before the control message is handled
                // (batch_straddles_control is structurally impossible).
                match batch.deferred_control {
                    None => {}
                    Some(AofMessage::Shutdown) => {
                        if !write_error {
                            close::append_sync(&mut file, &mut last_db, false);
                            if let Err(e) = file.flush().and_then(|_| file.sync_data()) {
                                error!("AOF final sync failed (seq {}): {}", manifest.seq, e);
                            }
                        }
                        info!("AOF writer shutting down (monoio, seq {})", manifest.seq);
                        break;
                    }
                    Some(AofMessage::Rewrite(db, overflow)) => {
                        // This fold never hands the append position back (`lane::fold_tee`).
                        lane.unhold();
                        // #452.1: spill window opens for the whole fold
                        // (guard disarms with accounting on panic-unwind).
                        let _arm_guard = overflow.arm_scoped();
                        last_db.set_torn(write_error); // moon#1314
                        if !write_error {
                            if let Err(e) = file.flush().and_then(|_| file.sync_data()) {
                                error!("AOF pre-rewrite sync failed (seq {}): {}", manifest.seq, e);
                            }
                        }
                        let outcome = match do_rewrite_single(
                            &db,
                            &mut manifest,
                            &mut file,
                            &rx,
                            &mut last_db,
                            &overflow,
                            fold_floor,
                        ) {
                            Ok(outcome) => outcome,
                            Err(e) => {
                                error!("AOF rewrite failed (seq {}): {}", manifest.seq, e);
                                FoldOutcome::Aborted
                            }
                        };
                        // #455: from here on, records folded into the
                        // committed base are dropped wherever they surface.
                        lane_hooks::end_fold(&lane, &mut last_db, outcome); // moon#1266
                        fold_floor = outcome.adopt(fold_floor, &overflow);
                        // #452.1: channel backlog + spilled overflow → current
                        // (committed) incr, in order, before resuming the loop.
                        if let Err(e) =
                            overflow.finish_raw(&rx, &mut file, &mut last_db, fold_floor)
                        {
                            error!(
                                "AOF rewrite overflow drain failed (seq {}): {}",
                                manifest.seq, e
                            );
                            // R1 review, finding 6: the boundary fsync failed —
                            // record it and retry within ~100 ms.
                            if fsync == FsyncPolicy::EverySec {
                                everysec.boundary_fsync_failed();
                                idle_wait.mark_pending();
                            }
                        }
                        // moon#1314: a committed generation starts clean; an aborted
                        // fold leaves the old one as it was, or torn by its drains.
                        write_error = last_db.is_torn();
                        crate::command::persistence::AOF_REWRITE_IN_PROGRESS
                            .store(false, std::sync::atomic::Ordering::SeqCst);
                    }
                    Some(AofMessage::RewriteSharded(shard_dbs, overflow)) => {
                        // #452.1: spill window opens for the whole fold
                        // (guard disarms with accounting on panic-unwind).
                        let _arm_guard = overflow.arm_scoped();
                        last_db.set_torn(write_error); // moon#1314
                        if !write_error
                            && !lane_hooks::fold_stream(&lane, &overflow, fsync)
                                .defers_sync(&last_db)
                        {
                            if let Err(e) = file.flush().and_then(|_| file.sync_data()) {
                                error!("AOF pre-rewrite sync failed (seq {}): {}", manifest.seq, e);
                            }
                        }
                        // C4 TopLevel cooperative fold: pass the wired fold channels
                        // (producer + notifier for shard 0) so do_rewrite_sharded can
                        // use the AofFold SPSC protocol instead of the deleted RwLock
                        // path.  `fold_channels` is `None` only if main.rs failed to
                        // wire them at startup (Arc::get_mut race — logged at boot).
                        let outcome = match do_rewrite_sharded(
                            &shard_dbs,
                            &mut manifest,
                            &mut file,
                            &rx,
                            fold_channels.as_ref(),
                            &mut last_db,
                            fold_floor,
                            Some(lane_hooks::fold_stream(&lane, &overflow, fsync)),
                        ) {
                            Ok(outcome) => outcome,
                            Err(e) => {
                                error!("AOF rewrite failed (seq {}): {}", manifest.seq, e);
                                FoldOutcome::Aborted
                            }
                        };
                        // #455: see the Rewrite arm above.
                        lane_hooks::end_fold(&lane, &mut last_db, outcome); // moon#1266
                        fold_floor = outcome.adopt(fold_floor, &overflow);
                        // #452.1: channel backlog + spilled overflow → current
                        // (committed) incr, in order, before resuming the loop.
                        if let Err(e) =
                            overflow.finish_raw(&rx, &mut file, &mut last_db, fold_floor)
                        {
                            error!(
                                "AOF rewrite overflow drain failed (seq {}): {}",
                                manifest.seq, e
                            );
                            // R1 review, finding 6: the boundary fsync failed —
                            // record it and retry within ~100 ms.
                            if fsync == FsyncPolicy::EverySec {
                                everysec.boundary_fsync_failed();
                                idle_wait.mark_pending();
                            }
                        }
                        // moon#1314: a committed generation starts clean; an aborted
                        // fold leaves the old one as it was, or torn by its drains.
                        write_error = last_db.is_torn();
                        crate::command::persistence::AOF_REWRITE_IN_PROGRESS
                            .store(false, std::sync::atomic::Ordering::SeqCst);
                    }
                    // [F6] A TopLevel writer never owns per-shard files; receiving
                    // RewritePerShard means a routing bug. Self-abort so the
                    // coordinator's countdown completes and the flag clears.
                    Some(AofMessage::RewritePerShard { coord, .. }) => {
                        warn!(
                            "AOF TopLevel writer received RewritePerShard — routing bug; aborting"
                        );
                        coord.mark_failed();
                        coord.shard_done();
                    }
                    // collect_group_commit_batch only ever defers a control message.
                    Some(_) => {}
                }
            }

            lane_hooks::on_wake(&lane, fsync, &mut everysec, &mut idle_wait); // moon#1266 1A
            // EverySec deadline — checked after every loop iteration
            // (message processed OR timeout); the only path that guarantees
            // the ~1s durability bound when no further messages arrive after
            // a buffered batch (idle-after-a-burst). moon#1266: the fsync is
            // handed to the agent thread; this loop goes straight back to
            // its channel. Inline only without an agent.
            if fsync == FsyncPolicy::EverySec && !write_error && everysec.due() {
                stall_everysec_fsync_for_test();
                match everysec.claim() {
                    // The previous fsync is still running: stays pending,
                    // re-checked on the next wake (fast floor).
                    Claim::Postponed => {}
                    Claim::Owned if everysec.dispatch(file.try_clone()) => {
                        idle_wait.clear_pending();
                    }
                    Claim::Owned | Claim::Inline => {
                        let t = Instant::now();
                        if let Err(e) = file.flush().and_then(|_| file.sync_data()) {
                            error!("AOF sync failed (seq {}, everysec): {}", manifest.seq, e);
                            everysec.inline_done(false);
                        } else {
                            crate::admin::metrics_setup::record_aof_fsync(
                                t.elapsed().as_micros() as u64
                            );
                            everysec.inline_done(true);
                            idle_wait.clear_pending();
                        }
                    }
                }
            }
            // moon#1266 1A: hand the append position over when nothing is in flight.
            lane_hooks::offer(
                &lane,
                &rx,
                fsync,
                write_error,
                &mut last_db,
                fold_floor,
                &file,
            );
        }
        return;
    }

    loop {
        #[cfg(feature = "runtime-tokio")]
        {
            // R1 review, finding 8: `CONFIG SET appendfsync` applies from this
            // wake on (`runtime_fsync`); leaving everysec drains the agent.
            let fsync = super::runtime_fsync::effective(configured_fsync);
            if everysec.set_policy(fsync) {
                idle_wait.clear_pending();
            }
            // moon#1266 1A (W2B-1): hold under always, else offer before the receive.
            lane_hooks::top_of_wake(
                &lane,
                &rx,
                fsync,
                &mut write_error,
                &mut last_db,
                fold_floor,
                &writer,
            );
            // Bounded recv (EverySec durability): wake at least every
            // `idle_wait.current()` (50ms floor, escalates to 1s while truly
            // idle — see `IdleWait` docs) even when idle so the flush deadline
            // check after this select! is honored within its 1s bound. A
            // long-lived `interval.tick()` select arm is fairness-starvable
            // under sustained writes and unreliable when idle (see the
            // per-shard writer below) — the bounded recv cannot starve.
            // flume's recv future is drop-safe on the Elapsed branch (no
            // message consumed on timeout). `biased`: a cancel exits only
            // once the queued records are written (moon#1274).
            let recv_result = tokio::select! {
                biased;
                r = tokio::time::timeout(
                    idle_wait.current(),
                    rx.recv_async(),
                ) => r,
                _ = cancel.cancelled() => {
                    lane_hooks::reclaim(&lane, &mut last_db, &mut write_error);
                    // Skip the final sync if the stream is torn — syncing past a
                    // partial record cannot recover it and risks a false durability
                    // signal (mirrors the monoio TopLevel disconnect/shutdown gate).
                    if !write_error {
                        close::append_async(&mut writer, &mut last_db, false).await;
                        let _ = writer.flush().await;
                        let _ = writer.get_ref().sync_data().await;
                    }
                    info!("AOF writer cancelled");
                    break;
                }
            };
            match recv_result {
                // Timeout (Elapsed): no message — fall through to the EverySec
                // deadline check after this block.
                Err(_) => idle_wait.on_timeout(),
                // Channel disconnected — final sync + shut down.
                Ok(Err(_)) => {
                    lane_hooks::reclaim(&lane, &mut last_db, &mut write_error);
                    if !write_error {
                        close::append_async(&mut writer, &mut last_db, false).await;
                        let _ = writer.flush().await;
                        let _ = writer.get_ref().sync_data().await;
                    }
                    info!("AOF writer shutting down");
                    break;
                }
                Ok(Ok(first)) => {
                    lane_hooks::reclaim(&lane, &mut last_db, &mut write_error); // moon#1266 1A
                    // A message just arrived (data or control): reset the idle
                    // wait to its fast floor so the deadline check after this
                    // block — and every subsequent poll while there is still
                    // buffered/pending data — happens at the tight cadence.
                    idle_wait.on_message();
                    // Group commit: drain whatever else is queued into a bounded
                    // batch so one fsync covers all (TopLevel = plain RESP bytes).
                    let mut batch = collect_group_commit_batch(
                        first,
                        || rx.try_recv().ok(),
                        AOF_GROUP_COMMIT_MAX_BATCH,
                        AOF_GROUP_COMMIT_MAX_BYTES,
                    );
                    // task #35: inject SELECT <db> records ahead of any db
                    // switch before committing (see the monoio TopLevel loop
                    // above). #455: drops records already folded into the
                    // committed base first.
                    batch.data = inject_record_prefixes(
                        std::mem::take(&mut batch.data),
                        fold_floor,
                        &mut last_db,
                    );

                    // -- write the data batch inline (async), then ONE fsync --
                    if !batch.data.is_empty() {
                        if write_error {
                            // Stream already torn — drop appends and fail every
                            // AppendSync waiter (never ack into a corrupt stream).
                            let _ = group_commit::ack_batch(&mut batch, BatchAck::WriteFailed);
                        } else {
                            let mut write_failed = false;
                            for msg in &batch.data {
                                let body = group_commit::msg_body(msg);
                                if body.is_empty() {
                                    continue; // zero-length barrier: fsync+ack only
                                }
                                if let Err(e) = writer.write_all(body).await {
                                    error!("AOF batch write error: {}", e);
                                    write_failed = true;
                                    break;
                                }
                            }
                            let do_fsync = group_commit::batch_needs_fsync(fsync);
                            // moon#1266: the whole batch reaches the kernel
                            // before the loop moves on — nothing acked stays
                            // in user space for a SIGKILL to take. (Always
                            // flushes below, before its fsync.)
                            if !write_failed
                                && !do_fsync
                                && let Err(e) = flush_batch_to_kernel(&mut writer).await
                            {
                                error!("AOF batch flush error: {}", e);
                                write_failed = true;
                            }
                            let verdict = if write_failed {
                                // A torn write may leave a partial record — latch so
                                // no further bytes are appended after the tear.
                                write_error = true;
                                BatchAck::WriteFailed
                            } else if fail_fsync_for_test && do_fsync {
                                // Injected: bytes written, the batch fsync "fails"
                                // → every waiter FsyncFailed (no disk error needed).
                                BatchAck::FsyncFailed
                            } else if do_fsync {
                                let mut fsync_failed = false;
                                sync_gate_for_test();
                                if let Err(e) = writer.flush().await {
                                    error!("AOF batch flush error: {}", e);
                                    fsync_failed = true;
                                } else if let Err(e) = writer.get_ref().sync_data().await {
                                    error!("AOF batch sync_data error: {}", e);
                                    fsync_failed = true;
                                }
                                if fsync_failed {
                                    BatchAck::FsyncFailed
                                } else {
                                    BatchAck::Synced
                                }
                            } else {
                                // EverySec/No: in the kernel (flushed above); the
                                // deadline check after this block fsyncs. An
                                // AppendSync here is acked once written
                                // (`batch_needs_fsync`, moon#1266 W2B-1).
                                if fsync == FsyncPolicy::EverySec {
                                    // Bytes are in the kernel but not yet
                                    // durable — pin the idle wait at its floor
                                    // until the deadline check below (or a
                                    // future iteration's) clears it.
                                    everysec.note_written();
                                    idle_wait.mark_pending();
                                }
                                BatchAck::Synced
                            };
                            let _ = group_commit::ack_batch(&mut batch, verdict);
                        }
                    }

                    // -- handle the control message that ended the drain (if any) --
                    match batch.deferred_control {
                        None => {}
                        Some(AofMessage::Rewrite(db, overflow)) => {
                            // This fold never hands the append position back (`lane::fold_tee`).
                            lane.unhold();
                            // #452.1: spill window opens for the whole rewrite
                            // (guard disarms with accounting on panic-unwind).
                            let _arm_guard = overflow.arm_scoped();
                            last_db.set_torn(write_error); // moon#1314
                            // Flush current writer before rewrite (skip if torn).
                            if !write_error {
                                let _ = writer.flush().await;
                                let _ = writer.get_ref().sync_data().await;
                            }

                            match rewrite_aof(db, &aof_path).await {
                                // Rewrite replaced the file with a clean one — the
                                // torn-write latch resets (mirrors monoio TopLevel).
                                // task #35: fresh file — replay starts at db 0. On
                                // Err the old file is untouched, so last_db stays
                                // whatever it already was. `write_error` follows it
                                // below.
                                Ok(()) => last_db.reset(),
                                Err(e) => error!("AOF rewrite failed: {}", e),
                            }
                            // The in-progress flag is released only after the
                            // post-rewrite drain below (moon#1158): a rewrite
                            // dispatched before then would be consumed by that
                            // drain and lost, leaving the flag set forever.

                            // Reopen file after rewrite (it was replaced)
                            let reopen_result: Result<tokio::fs::File, _> =
                                tokio::fs::OpenOptions::new()
                                    .create(true)
                                    .append(true)
                                    .open(&aof_path)
                                    .await;
                            match reopen_result {
                                Ok(f) => {
                                    writer = aof_buf_writer(f);
                                }
                                Err(e) => {
                                    error!("Failed to reopen AOF file after rewrite: {}", e);
                                    overflow.disarm_dropping();
                                    crate::command::persistence::AOF_REWRITE_IN_PROGRESS
                                        .store(false, std::sync::atomic::Ordering::SeqCst);
                                    return;
                                }
                            }
                            // #452.1: channel backlog + spilled overflow → the
                            // fresh file, in order, before resuming the loop.
                            {
                                let mut sf = writer.into_inner().into_std().await;
                                // Floor unchanged (write-everything): the legacy
                                // read-lock snapshot has no exact snapshot instant,
                                // so it opens no fold epoch and no record can
                                // safely be classified pre-snapshot. Double-apply
                                // exposure for records enqueued during the racy
                                // snapshot is a pre-existing property of this
                                // legacy path (channel entries behave identically).
                                if let Err(e) =
                                    overflow.finish_raw(&rx, &mut sf, &mut last_db, fold_floor)
                                {
                                    error!("AOF rewrite overflow drain failed: {}", e);
                                    // R1 review, finding 6: the boundary fsync failed —
                                    // record it and retry within ~100 ms.
                                    if fsync == FsyncPolicy::EverySec {
                                        everysec.boundary_fsync_failed();
                                        idle_wait.mark_pending();
                                    }
                                }
                                // moon#1314: a committed generation starts clean; an aborted
                                // fold leaves the old one as it was, or torn by its drains.
                                write_error = last_db.is_torn();
                                writer = aof_buf_writer(tokio::fs::File::from_std(sf));
                            }
                            crate::command::persistence::AOF_REWRITE_IN_PROGRESS
                                .store(false, std::sync::atomic::Ordering::SeqCst);
                            // Back-date so the backlog drained right after the
                            // rewrite reaches disk within ~100ms + wake floor,
                            // not a full second later (mirrors the per-shard
                            // writer's post-rewrite back-dating). This is itself
                            // a pending deadline — pin the idle wait at its
                            // floor so escalation cannot push the next check
                            // past the intended window.
                            everysec.backdate(std::time::Duration::from_millis(900));
                            idle_wait.mark_pending();
                        }
                        Some(AofMessage::RewriteSharded(shard_dbs, overflow)) => {
                            // #452.1: spill window opens for the whole fold
                            // (guard disarms with accounting on panic-unwind).
                            let _arm_guard = overflow.arm_scoped();
                            last_db.set_torn(write_error); // moon#1314
                            // C4 TopLevel cooperative fold (tokio path):
                            // flush + sync the BufWriter (skip if torn), convert to
                            // std::fs::File for the sync fold (same pattern as tokio
                            // per-shard).
                            if !write_error {
                                let _ = writer.flush().await;
                                if !lane_hooks::fold_stream(&lane, &overflow, fsync)
                                    .defers_sync(&last_db)
                                {
                                    let _ = writer.get_ref().sync_data().await;
                                }
                            }
                            let mut sf = writer.into_inner().into_std().await;
                            // #455: on success the fold hands back the handle of
                            // the file it just published (opened BEFORE its
                            // rename), so nothing is reopened after the flip; on
                            // failure `sf` is still the untouched old file.
                            let fold = rewrite_aof_sharded_sync(
                                &shard_dbs,
                                &aof_path,
                                &rx,
                                &mut sf,
                                fold_channels.as_ref(),
                                &mut last_db,
                                fold_floor,
                                Some(lane_hooks::fold_stream(&lane, &overflow, fsync)),
                            );
                            let (outcome, mut active) = match fold {
                                Ok(committed) => committed,
                                Err(e) => {
                                    error!("AOF rewrite (sharded) failed: {}", e);
                                    (FoldOutcome::Aborted, sf)
                                }
                            };
                            // INFO `aof_last_bgrewrite_status`, and the moon#914
                            // boot-time rewrite's retry decision. Stored BEFORE
                            // the in-progress flag clears, so a reader that sees
                            // the flag clear also sees this rewrite's outcome.
                            super::AOF_REWRITE_LAST_OK.store(
                                matches!(outcome, FoldOutcome::Committed { .. }),
                                std::sync::atomic::Ordering::SeqCst,
                            );
                            // #455: from here on, records folded into the
                            // committed base are dropped wherever they surface.
                            lane_hooks::end_fold(&lane, &mut last_db, outcome); // moon#1266
                            fold_floor = outcome.adopt(fold_floor, &overflow);
                            // #452.1: channel backlog + spilled overflow → the
                            // committed file, in order, before resuming the loop.
                            if let Err(e) =
                                overflow.finish_raw(&rx, &mut active, &mut last_db, fold_floor)
                            {
                                error!("AOF rewrite overflow drain failed: {}", e);
                                // R1 review, finding 6: the boundary fsync failed —
                                // record it and retry within ~100 ms.
                                if fsync == FsyncPolicy::EverySec {
                                    everysec.boundary_fsync_failed();
                                    idle_wait.mark_pending();
                                }
                            }
                            // moon#1314: a committed generation starts clean; an aborted
                            // fold leaves the old one as it was, or torn by its drains.
                            write_error = last_db.is_torn();
                            // Released only after the drain (moon#1158): a
                            // rewrite dispatched earlier would be consumed by
                            // it and lost, leaving the flag set forever.
                            crate::command::persistence::AOF_REWRITE_IN_PROGRESS
                                .store(false, std::sync::atomic::Ordering::SeqCst);
                            writer = aof_buf_writer(tokio::fs::File::from_std(active));
                            // Back-date so the channel backlog that accumulated
                            // during the blocking fold reaches disk within ~100ms
                            // + wake floor — a SIGKILL shortly after rewrite
                            // completion must not take the tail with it. Pin the
                            // idle wait at its floor until this deadline fires.
                            everysec.backdate(std::time::Duration::from_millis(900));
                            idle_wait.mark_pending();
                        }
                        // [F6] TopLevel writer never owns per-shard files — routing
                        // bug. Self-abort so the countdown completes + flag clears.
                        Some(AofMessage::RewritePerShard { coord, .. }) => {
                            warn!(
                                "AOF TopLevel writer received RewritePerShard — routing bug; aborting"
                            );
                            coord.mark_failed();
                            coord.shard_done();
                        }
                        Some(AofMessage::Shutdown) => {
                            if !write_error {
                                close::append_async(&mut writer, &mut last_db, false).await;
                                let _ = writer.flush().await;
                                let _ = writer.get_ref().sync_data().await;
                            }
                            info!("AOF writer shutting down");
                            break;
                        }
                        // collect_group_commit_batch only ever defers a control message.
                        Some(_) => {}
                    }
                }
            }
            lane_hooks::on_wake(&lane, fsync, &mut everysec, &mut idle_wait); // moon#1266 1A
            // EverySec deadline: the oldest unsynced byte reaches disk at
            // most ~1.2s after it was written (1s deadline + wake floor —
            // the wake floor only, never the escalated idle cadence: see
            // `IdleWait`, which `mark_pending`/`clear_pending` keep pinned
            // at the floor for exactly this check), plus the fsync itself.
            // moon#1266: the fsync runs on the agent thread; every batch
            // was already flushed to the kernel, so nothing acked is in user
            // space. Skip if torn: syncing past a partial record cannot
            // recover it.
            if fsync == FsyncPolicy::EverySec && !write_error && everysec.due() {
                stall_everysec_fsync_for_test();
                let claim = everysec.claim();
                let dispatched = claim == Claim::Owned && {
                    let dup = match writer.get_ref().try_clone().await {
                        Ok(f) => Ok(f.into_std().await),
                        Err(e) => Err(e),
                    };
                    everysec.dispatch(dup)
                };
                if dispatched {
                    idle_wait.clear_pending();
                } else if claim != Claim::Postponed {
                    let t = Instant::now();
                    let res = match writer.flush().await {
                        Ok(()) => writer.get_ref().sync_data().await,
                        Err(e) => Err(e),
                    };
                    match res {
                        Err(e) => {
                            error!("AOF sync failed (everysec, tokio TopLevel): {}", e);
                            // The deadline stays armed — a silent success-record
                            // here would let the failed window's loss self-heal
                            // invisibly.
                            everysec.inline_done(false);
                        }
                        Ok(()) => {
                            crate::admin::metrics_setup::record_aof_fsync(
                                t.elapsed().as_micros() as u64
                            );
                            everysec.inline_done(true);
                            idle_wait.clear_pending();
                        }
                    }
                }
            }
            // moon#1266 1A: hand the append position over when nothing is in flight.
            lane_hooks::offer(
                &lane,
                &rx,
                fsync,
                write_error,
                &mut last_db,
                fold_floor,
                &writer,
            );
        }
    }
}

/// Background per-shard AOF writer task (Option B step 2b).
///
/// One instance is spawned per shard in `PerShard` layout. Each instance owns
/// `appendonlydir/shard-{shard_id}/moon.aof.{seq}.incr.aof` exclusively — no
/// other writer touches that file, so there is no per-file locking.
///
/// Differences from [`aof_writer_task`] (TopLevel):
/// - Opens `manifest.shard_incr_path(shard_id)` instead of `manifest.incr_path()`.
/// - `Rewrite`/`RewriteSharded` variants are rejected (logged + dropped).
///   The legacy single-writer rewrite enum has no meaning when each shard
///   owns its own files; per-shard BGREWRITEAOF lands in RFC step 6.
/// - Refuses to start if the loaded manifest's layout is `TopLevel` — the
///   spawn site (step 2f) must only invoke this task body for `PerShard`
///   layouts. Mismatch is a programmer error.
///
/// Wait/timeout/corruption semantics for manifest loading match the existing
/// `aof_writer_task` (60s bounded wait, hard fail on corrupt manifest).
/// Test-only torn-write injection for `per_shard_aof_writer_task`: when set to a
/// nonzero `N`, the `N`-th `Append` received by a tokio per-shard writer writes
/// its header and then simulates a payload write failure, exercising the
/// `write_error` latch. `0` disables. Atomic (not an env var) because
/// `std::env::set_var` is `unsafe` under edition 2024. Compiled out of release.
#[cfg(all(test, feature = "runtime-tokio"))]
pub(crate) static TEST_FAIL_WRITE_AT: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

pub async fn per_shard_aof_writer_task(
    rx: channel::MpscReceiver<AofMessage>,
    base_dir: PathBuf,
    shard_id: u16,
    configured_fsync: FsyncPolicy,
    cancel: CancellationToken,
    lane: Arc<super::lane::AofLane>,
) {
    let _lane_close = super::lane::CloseOnExit(Arc::clone(&lane)); // moon#1266 1A
    test_hooks::hold_writer_start(shard_id, &cancel);
    #[cfg(feature = "runtime-tokio")]
    {
        use crate::persistence::aof_manifest::{AofLayout, AofManifest};
        use tokio::io::AsyncWriteExt;

        // Wait for main.rs recovery to create the manifest. task #27 fix:
        // load-before-cancel-check, same rationale as the TopLevel loop above
        // — a manifest that now exists must not be missed just because a
        // shutdown signal landed in the same instant (see that loop).
        let manifest_wait_start = Instant::now();
        const MANIFEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);
        let manifest = loop {
            match AofManifest::load(&base_dir) {
                Ok(Some(m)) => break m,
                Ok(None) => {
                    if cancel.is_cancelled() {
                        info!(
                            "AOF writer shard {}: cancelled while waiting for manifest",
                            shard_id
                        );
                        return;
                    }
                    if manifest_wait_start.elapsed() > MANIFEST_TIMEOUT {
                        error!(
                            "AOF writer shard {}: manifest not found at {} after {:?}. Writer exiting.",
                            shard_id,
                            base_dir.display(),
                            MANIFEST_TIMEOUT,
                        );
                        return;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
                Err(e) => {
                    error!(
                        "AOF writer shard {}: manifest corrupt at {}: {}. Persistence disabled.",
                        shard_id,
                        base_dir.display(),
                        e
                    );
                    return;
                }
            }
        };

        if manifest.layout != AofLayout::PerShard {
            error!(
                "AOF writer shard {}: layout is {:?}, expected PerShard. \
                 per_shard_aof_writer_task should only be spawned for PerShard layouts. \
                 Writer exiting.",
                shard_id, manifest.layout
            );
            return;
        }
        if (shard_id as usize) >= manifest.shards.len() {
            error!(
                "AOF writer shard {}: out of range for manifest with {} shards. Writer exiting.",
                shard_id,
                manifest.shards.len()
            );
            return;
        }

        let incr_path = manifest.shard_incr_path(shard_id);
        // Ensure shard-{N}/ exists. The manifest constructor for PerShard
        // already creates these, but be defensive — a manual deletion or
        // a manifest written by an older binary could leave them missing.
        if let Some(parent) = incr_path.parent() {
            if let Err(e) = tokio::fs::create_dir_all(parent).await {
                error!(
                    "AOF writer shard {}: failed to create dir {}: {}",
                    shard_id,
                    parent.display(),
                    e
                );
                return;
            }
        }
        let file: tokio::fs::File = match tokio::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&incr_path)
            .await
        {
            Ok(f) => f,
            Err(e) => {
                error!(
                    "AOF writer shard {}: failed to open incr {}: {}",
                    shard_id,
                    incr_path.display(),
                    e
                );
                return;
            }
        };
        info!(
            "AOF writer shard {}: seq {}, incr={}",
            shard_id,
            manifest.seq,
            incr_path.display()
        );

        let mut writer = aof_buf_writer(file);
        // moon#1266: the everysec deadline and its fsync agent.
        let mut everysec = EverysecSync::new(
            usize::from(shard_id),
            super::runtime_fsync::effective(configured_fsync),
        );
        // Idle-adaptive channel-poll wake cadence (RSS/CPU wave 5, item B) —
        // see `IdleWait` docs near the top of this file.
        let mut idle_wait = IdleWait::new();
        // task #35: AOF db-aware writer — see the monoio TopLevel loop's docs
        // near the top of this file for the full rationale (starts unknown:
        // the reopened incr may end in any `SELECT`).
        let mut last_db = RecordCtx::appending(&incr_path);
        // #455: see the TopLevel declaration near the top of this file.
        let mut fold_floor = FoldEpoch::INITIAL;
        // (No `interval` here: the EverySec flush deadline is enforced by the
        // timeout-bounded recv in the loop below, which wakes at least every
        // `idle_wait.current()` (50ms floor, escalates to 1s while idle)
        // regardless of message traffic. A long-lived `interval.tick()`
        // select arm is fairness-starvable under sustained writes and proved
        // unreliable when idle on this dedicated current-thread writer runtime.)

        // Test-only fault injection: if MOON_TEST_AOF_FSYNC_FAIL=1 is set in
        // the environment at writer task startup, every AppendSync ack resolves
        // as FsyncFailed instead of Synced. This lets integration tests exercise
        // the AOF_FSYNC_ERR response path without requiring a real disk error.
        // The env var is read once here (not per-message) so it costs zero on the
        // hot path in production deployments where the var is absent.
        let fail_fsync_for_test = std::env::var("MOON_TEST_AOF_FSYNC_FAIL").as_deref() == Ok("1");

        // Torn-write latch: once any write to this incr file fails partway
        // (e.g. the header landed but the payload did not), we must NEVER write
        // another record — a lone orphaned header makes the framed reader
        // misinterpret the next record's bytes as the orphan's payload,
        // corrupting every record after it on replay. Stay latched for the
        // writer's lifetime; recovery replays the clean prefix and a rewrite
        // starts a fresh file. This mirrors the single-file (line ~1467) and
        // monoio per-shard (line ~2125) writers, which already carry the latch.
        let mut write_error = false;
        // Test-only fault injection (no env var: edition-2024 set_var is unsafe).
        // When `TEST_FAIL_WRITE_AT` is the ordinal of an incoming Append, that
        // append writes its header then simulates a payload failure, exercising
        // the latch. Compiled out of production builds.
        #[cfg(test)]
        let mut test_append_ordinal: usize = 0;

        loop {
            // R1 review, finding 8: see the TopLevel loops.
            let fsync = super::runtime_fsync::effective(configured_fsync);
            if everysec.set_policy(fsync) {
                idle_wait.clear_pending();
            }
            // moon#1266 1A (W2B-1): hold under always, else offer before the receive.
            lane_hooks::top_of_wake(
                &lane,
                &rx,
                fsync,
                &mut write_error,
                &mut last_db,
                fold_floor,
                &writer,
            );
            tokio::select! {
                                        biased;
                                        // Bounded recv (EverySec durability): wake at least every
                                        // `idle_wait.current()` (50ms floor, 1s while idle, see
                                        // `IdleWait`) so the flush deadline after this select! holds
                                        // its 1s bound. flume's recv future is drop-safe on Elapsed;
                                        // Ok(Ok(msg)) below captures the message with no loss.
                                        // `biased`: a cancel exits once the queue is written (#1274).
                                        r = tokio::time::timeout(
                                            idle_wait.current(),
                                            rx.recv_async(),
                                        ) => {
                                            // On Elapsed (timeout) `r` is Err: skip and fall through to
                                            // the EverySec deadline check after this select!.
                                            match r {
                                                Err(_) => idle_wait.on_timeout(),
                                                // Channel disconnected — final sync + shut down.
                                                Ok(Err(_)) => {
                                                    lane_hooks::reclaim(&lane, &mut last_db, &mut write_error);
                                                    if !write_error {
                                                        close::append_async(&mut writer, &mut last_db, true).await;
                                                    }
                                                    let _ = writer.flush().await;
                                                    let _ = writer.get_ref().sync_data().await;
                                                    info!("AOF writer shard {} shutting down", shard_id);
                                                    break;
                                                }
                                                Ok(Ok(first)) => {
                                                    lane_hooks::reclaim(&lane, &mut last_db, &mut write_error); // 1A
                                                    // A message just arrived: reset to the fast floor
                                                    // (see TopLevel writer above for the full rationale).
                                                    idle_wait.on_message();
                                                    // Group commit: drain a bounded batch so ONE fsync
                                                    // makes all framed records (`[u64 lsn][u32 len][RESP]`)
                                                    // durable.
                                                    let mut batch = collect_group_commit_batch(
                                                        first,
                                                        || rx.try_recv().ok(),
                                                        AOF_GROUP_COMMIT_MAX_BATCH,
                                                        AOF_GROUP_COMMIT_MAX_BYTES,
                                                    );
                                                    // task #35: inject SELECT <db> records on db-context
                                                    // changes before this batch's framed writes go out.
                                                    batch.data = inject_record_prefixes(
                                                        std::mem::take(&mut batch.data),
                                                        fold_floor,
                                                        &mut last_db,
                                                    );

                                                    if !batch.data.is_empty() {
                                                        if write_error {
                                                            // Stream already torn — drop appends, fail every
                                                            // AppendSync waiter (no ack into a corrupt stream).
                                                            let _ = group_commit::ack_batch(
                                                                &mut batch,
                                                                BatchAck::WriteFailed,
                                                            );
                                                        } else {
                                                            // Write each record framed, header + body, in
                                                            // order; the single fsync below covers them all.
                                                            let mut write_failed = false;
                                                            for msg in &batch.data {
                                                                let (lsn, data) = match msg {
                                                                    AofMessage::Append { lsn, bytes, .. }
                                                                    | AofMessage::AppendSync { lsn, bytes, .. } => {
                                                                        (*lsn, bytes)
                                                                    }
                                                                    _ => continue,
                                                                };
                                                                // H1-BARRIER: a zero-length AppendSync writes
                                                                // NO record (a len=0 framed header would make
                                                                // replay reject the file) — fsync+ack only.
                                                                if data.is_empty() {
                                                                    continue;
                                                                }
                                                                #[cfg(test)]
                                                                {
                                                                    if matches!(msg, AofMessage::Append { .. }) {
                                                                        test_append_ordinal += 1;
                                                                        let fail_at = TEST_FAIL_WRITE_AT
                                                                            .load(std::sync::atomic::Ordering::Relaxed);
                                                                        if fail_at != 0 && fail_at == test_append_ordinal {
                                                                            // Reproduce a torn write: header
                                                                            // lands, payload "fails", latch.
                                                                            let mut header = [0u8; 12];
                                                                            header[..8]
                                                                                .copy_from_slice(&lsn.to_le_bytes());
                                                                            header[8..].copy_from_slice(
                                                                                &(data.len() as u32).to_le_bytes(),
                                                                            );
                                                                            let _ = writer.write_all(&header).await;
                                                                            let _ = writer.flush().await;
                                                                            error!(
                                                                                "AOF shard {}: injected torn write after header (test)",
                                                                                shard_id
                                                                            );
                                                                            write_failed = true;
                                                                            break;
                                                                        }
                                                                    }
                                                                }
                                                                let mut header = [0u8; 12];
                                                                header[..8].copy_from_slice(&lsn.to_le_bytes());
                                                                header[8..]
                                                                    .copy_from_slice(&(data.len() as u32).to_le_bytes());
                                                                if let Err(e) = writer.write_all(&header).await {
                                                                    error!(
                                                                        "AOF header write error shard {}: {}",
                                                                        shard_id, e
                                                                    );
                                                                    write_failed = true;
                                                                    break;
                                                                }
                                                                if let Err(e) = writer.write_all(data).await {
                                                                    error!("AOF write error shard {}: {}", shard_id, e);
                                                                    write_failed = true;
                                                                    break;
                                                                }
                                                            }

                                                            let do_fsync = group_commit::batch_needs_fsync(fsync);
                                                            // moon#1266: see the TopLevel tokio loop.
                                                            if !write_failed
                                                                && !do_fsync
                                                                && let Err(e) =
                                                                    flush_batch_to_kernel(&mut writer).await
                                                            {
                                                                error!(
                                                                    "AOF batch flush error shard {}: {}",
                                                                    shard_id, e
                                                                );
                                                                write_failed = true;
                                                            }
                                                            let verdict = if write_failed {
                                                                // A torn write may leave a partial record —
                                                                // latch so no further bytes are appended.
                                                                write_error = true;
                                                                BatchAck::WriteFailed
                                                            } else if fail_fsync_for_test && do_fsync {
                                                                // Injected: bytes written, the batch fsync
                                                                // "fails" → every waiter FsyncFailed.
                                                                BatchAck::FsyncFailed
                                                            } else if do_fsync {
                                                                let mut ff = false;
                                                                sync_gate_for_test();
                                                                if let Err(e) = writer.flush().await {
                                                                    error!(
                                                                        "AOF batch flush error shard {}: {}",
                                                                        shard_id, e
                                                                    );
                                                                    ff = true;
                                                                } else if let Err(e) = writer.get_ref().sync_data().await {
                                                                    error!(
                                                                        "AOF batch sync_data error shard {}: {}",
                                                                        shard_id, e
                                                                    );
                                                                    ff = true;
                                                                }
                                                                if ff {
                                                                    BatchAck::FsyncFailed
                                                                } else {
                                                                    BatchAck::Synced
                                                                }
                                                            } else {
                                                                // EverySec/No: the deadline check fsyncs; no
                                                                // AppendSync waiters under everysec/no.
                                                                if fsync == FsyncPolicy::EverySec {
                                                                    everysec.note_written();
                                                                    idle_wait.mark_pending();
                                                                }
                                                                BatchAck::Synced
                                                            };
                                                            let _ = group_commit::ack_batch(&mut batch, verdict);
                                                        }
                                                    }

                                                    // -- handle the control message that ended the drain --
                                                    match batch.deferred_control {
                                                        None => {}
                                                        Some(AofMessage::Rewrite(..))
                                                        | Some(AofMessage::RewriteSharded(..)) => {
                                                            warn!(
                                                                "AOF writer shard {}: received Rewrite/RewriteSharded — \
                                                                 not applicable in PerShard layout, dropped.",
                                                                shard_id
                                                            );
                                                        }
                                                        // [F6] Per-shard rewrite (tokio): reuse the proven
                                                        // synchronous fold (`do_rewrite_per_shard`) verbatim.
                                                        // This writer runs on a DEDICATED std::thread
                                                        // (block_on_local, main.rs) — not a shared tokio
                                                        // worker — so the blocking fold cannot starve the
                                                        // runtime. Flush the BufWriter (its `into_inner` does
                                                        // NOT flush) so buffered appends are durable in the
                                                        // OLD incr, convert to `std::fs::File` for the sync
                                                        // fold, then wrap the (reopened) file back.
                                                        Some(AofMessage::RewritePerShard {
                                                            shard_dbs,
                                                            coord,
                                                            fold_producer,
                                                            fold_notifier,
                                                            overflow,
                                                        }) => {
                                                            // #452.1: spill window opens for the fold
                                                            // (guard disarms w/ accounting on unwind).
                                                            let _arm_guard = overflow.arm_scoped();
                                                            last_db.set_torn(write_error); // moon#1314
                                                            // A torn stream's leftovers are not written.
                                                            let flushed = if write_error {
                                                                Ok(())
                                                            } else {
                                                                writer.flush().await
                                                            };
                                                            if let Err(e) = flushed {
                                                                error!(
                                                                    "F6 tokio per-shard rewrite: shard {} pre-fold flush \
                                                                     failed: {}. Aborting; old generation stays authoritative.",
                                                                    shard_id, e
                                                                );
                                                                coord.mark_failed();
                                                                coord.shard_done();
                                                                overflow.disarm_dropping();
                                                            } else {
                                                                // `into_std().await` waits for in-flight ops
                                                                // and is infallible; buffer flushed above.
                                                                let mut sf = writer.into_inner().into_std().await;
                                                                let res = do_rewrite_per_shard(
                                                                    shard_id, &shard_dbs, &mut sf, &rx, &coord,
                                                                    &fold_producer, &fold_notifier, &mut last_db,
                                                                    fold_floor,Some(lane_hooks::fold_stream(&lane, &overflow, fsync)),
            );
                                                                // `sf` is on the committed generation: the
                                                                // NEW incr only when the fold reports
                                                                // Committed, the untouched OLD incr on every
                                                                // other exit. The fold's ShardDoneGuard
                                                                // already did `shard_done` for every exit,
                                                                // so do NOT decrement again.
                                                                let outcome = match res {
                                                                    Ok(outcome) => outcome,
                                                                    Err(e) => {
                                                                        error!(
                                                                            "F6 tokio per-shard rewrite: shard {} fold failed: {}. \
                                                                             Rewrite aborted by the fold guard; old generation \
                                                                             stays authoritative.",
                                                                            shard_id, e
                                                                        );
                                                                        FoldOutcome::Aborted
                                                                    }
                                                                };
                                                                // #455: records folded into a committed
                                                                // base are dropped wherever they surface
                                                                // from here on; an aborted fold keeps the
                                                                // floor, so every record is written.
                                                                lane_hooks::end_fold(&lane, &mut last_db, outcome); // moon#1266
                                                                fold_floor = outcome.adopt(fold_floor, &overflow);
                                                                // #452.1: drain channel backlog + spilled
                                                                // overflow into the committed incr first.
                                                                if let Err(e) = overflow.finish_framed(
                                                                    &rx,
                                                                    &mut sf,
                                                                    &mut last_db,
                                                                    fold_floor,
                                                                ) {
                                                                    error!(
                                                                        "F6 tokio per-shard rewrite: shard {} overflow \
                                                                         drain failed: {}",
                                                                        shard_id, e
                                                                    );
                                                                    // R1 review, finding 6: the boundary fsync failed —
                                                                    // record it and retry within ~100 ms.
                                                                    if fsync == FsyncPolicy::EverySec {
                                                                        everysec.boundary_fsync_failed();
                                                                        idle_wait.mark_pending();
                                                                    }
                                                                }
                                                                // moon#1314: a committed generation starts clean; an aborted
                        // fold leaves the old one as it was, or torn by its drains.
                        write_error = last_db.is_torn();
                                                                writer = aof_buf_writer(tokio::fs::File::from_std(sf));
                                                            }
                                                        }
                                                        Some(AofMessage::Shutdown) => {
                                                            if !write_error {
                                                                close::append_async(&mut writer, &mut last_db, true).await;
                                                            }
                                                            let _ = writer.flush().await;
                                                            let _ = writer.get_ref().sync_data().await;
                                                            info!("AOF writer shard {} shutting down", shard_id);
                                                            break;
                                                        }
                                                        // collect only ever defers a control message.
                                                        Some(_) => {}
                                                    }
                                                }
                                            }
                                        }
                                        _ = cancel.cancelled() => {
                                            lane_hooks::reclaim(&lane, &mut last_db, &mut write_error);
                                            if !write_error {
                                                close::append_async(&mut writer, &mut last_db, true).await;
                                            }
                                            let _ = writer.flush().await;
                                            let _ = writer.get_ref().sync_data().await;
                                            info!("AOF writer shard {} cancelled", shard_id);
                                            break;
                                        }
                                    }
            lane_hooks::on_wake(&lane, fsync, &mut everysec, &mut idle_wait); // moon#1266 1A
            // EverySec deadline — checked after EVERY wake (message OR timeout),
            // so it is NOT subject to select! fairness and holds the 1s bound
            // under sustained writes as well as when idle. (The old long-lived
            // `interval.tick()` arm could be starved by the always-ready recv
            // arm under load, leaving >1s of writes unsynced — the COMPOSE
            // crash-matrix failure.) moon#1266: the fsync itself runs on the
            // agent thread, and every batch was already flushed to the kernel.
            if fsync == FsyncPolicy::EverySec && !write_error && everysec.due() {
                stall_everysec_fsync_for_test();
                let claim = everysec.claim();
                let dispatched = claim == Claim::Owned && {
                    let dup = match writer.get_ref().try_clone().await {
                        Ok(f) => Ok(f.into_std().await),
                        Err(e) => Err(e),
                    };
                    everysec.dispatch(dup)
                };
                if dispatched {
                    idle_wait.clear_pending();
                } else if claim != Claim::Postponed {
                    let t = Instant::now();
                    let res = match writer.flush().await {
                        Ok(()) => writer.get_ref().sync_data().await,
                        Err(e) => Err(e),
                    };
                    match res {
                        Err(e) => {
                            error!(
                                "AOF sync failed shard {} (everysec, tokio PerShard): {}",
                                shard_id, e
                            );
                            everysec.inline_done(false);
                        }
                        Ok(()) => {
                            crate::admin::metrics_setup::record_aof_fsync(
                                t.elapsed().as_micros() as u64
                            );
                            everysec.inline_done(true);
                            idle_wait.clear_pending();
                        }
                    }
                }
            }
            // moon#1266 1A: hand the append position over when nothing is in flight.
            lane_hooks::offer(
                &lane,
                &rx,
                fsync,
                write_error,
                &mut last_db,
                fold_floor,
                &writer,
            );
        }
    }

    #[cfg(feature = "runtime-monoio")]
    {
        use crate::persistence::aof_manifest::{AofLayout, AofManifest};
        use std::io::Write;

        // task #27 fix: load-before-cancel-check, same rationale as the
        // TopLevel loop above.
        let manifest_wait_start = Instant::now();
        const MANIFEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);
        let manifest = loop {
            match AofManifest::load(&base_dir) {
                Ok(Some(m)) => break m,
                Ok(None) => {
                    if cancel.is_cancelled() {
                        info!(
                            "AOF writer shard {}: cancelled while waiting for manifest",
                            shard_id
                        );
                        return;
                    }
                    if manifest_wait_start.elapsed() > MANIFEST_TIMEOUT {
                        error!(
                            "AOF writer shard {}: manifest not found at {} after {:?}. Writer exiting.",
                            shard_id,
                            base_dir.display(),
                            MANIFEST_TIMEOUT,
                        );
                        return;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                Err(e) => {
                    error!(
                        "AOF writer shard {}: manifest corrupt at {}: {}. Persistence disabled.",
                        shard_id,
                        base_dir.display(),
                        e
                    );
                    return;
                }
            }
        };

        if manifest.layout != AofLayout::PerShard {
            error!(
                "AOF writer shard {}: layout is {:?}, expected PerShard. Writer exiting.",
                shard_id, manifest.layout
            );
            return;
        }
        if (shard_id as usize) >= manifest.shards.len() {
            error!(
                "AOF writer shard {}: out of range for manifest with {} shards. Writer exiting.",
                shard_id,
                manifest.shards.len()
            );
            return;
        }

        let incr_path = manifest.shard_incr_path(shard_id);
        if let Some(parent) = incr_path.parent() {
            if let Err(e) = std::fs::create_dir_all(parent) {
                error!(
                    "AOF writer shard {}: failed to create dir {}: {}",
                    shard_id,
                    parent.display(),
                    e
                );
                return;
            }
        }
        let mut file = match std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&incr_path)
        {
            Ok(f) => f,
            Err(e) => {
                error!(
                    "AOF writer shard {}: failed to open incr {}: {}",
                    shard_id,
                    incr_path.display(),
                    e
                );
                return;
            }
        };
        info!(
            "AOF writer shard {}: seq {}, incr={}",
            shard_id,
            manifest.seq,
            incr_path.display()
        );

        // moon#1266: the everysec deadline and its fsync agent.
        let mut everysec = EverysecSync::new(
            usize::from(shard_id),
            super::runtime_fsync::effective(configured_fsync),
        );
        let mut write_error = false;
        let mut _dbg_processed: u64 = 0;
        let _dbg_start = Instant::now();
        // Reusable frame-coalescing buffer: one contiguous write_all per
        // group-commit batch instead of a header+body write pair per record.
        // moon#1187: capacity survives across batches (shrink hysteresis) —
        // it used to be dropped after every batch over 1 MiB.
        let mut batch_buf = BatchBuf::new();
        // Idle-adaptive channel-poll wake cadence (RSS/CPU wave 5, item B) —
        // see `IdleWait` docs near the top of this file.
        let mut idle_wait = IdleWait::new();
        // task #35: AOF db-aware writer — see the monoio TopLevel loop's docs
        // near the top of this file for the full rationale (starts unknown:
        // the reopened incr may end in any `SELECT`).
        let mut last_db = RecordCtx::appending(&incr_path);
        // #455: see the TopLevel declaration near the top of this file.
        let mut fold_floor = FoldEpoch::INITIAL;
        // Test-only fault injection: if MOON_TEST_AOF_FSYNC_FAIL=1 is set in
        // the environment at writer task startup, every AppendSync ack resolves
        // as FsyncFailed instead of Synced. Read once before the loop so there
        // is zero cost in production deployments where the var is absent.
        let fail_fsync_for_test = std::env::var("MOON_TEST_AOF_FSYNC_FAIL").as_deref() == Ok("1");

        loop {
            // R1 review, finding 8: see the TopLevel loops.
            let fsync = super::runtime_fsync::effective(configured_fsync);
            if everysec.set_policy(fsync) {
                idle_wait.clear_pending();
            }
            // moon#1266 1A (W2B-1): hold under always, else offer before the receive.
            lane_hooks::top_of_wake(
                &lane,
                &rx,
                fsync,
                &mut write_error,
                &mut last_db,
                fold_floor,
                &file,
            );
            // Use recv_timeout so the EverySec fsync fires even when no new
            // Appends arrive after a fold (or when the client stops writing).
            // Without a timeout, the writer blocks forever in rx.recv() and
            // the 1s fsync window never fires → data loss on kill.
            // recv_timeout so the EverySec proactive fsync fires even when no new
            // Appends arrive after a fold (or when the client stops writing).
            // The wait starts at `idle_wait`'s fast floor (50ms, matching the
            // old fixed cadence) and escalates while genuinely idle — see
            // `IdleWait` docs. Park-free under EverySec/No so producer
            // try_sends never pay a futex wake on the shard thread — see
            // `poll_recv`.
            let first = match recv_next(&rx, &mut idle_wait, lane_hooks::park(&lane, fsync)) {
                Ok(m) => {
                    idle_wait.on_message();
                    Some(m)
                }
                // Timeout: no message in the window. Fall through (None) to
                // the EverySec proactive fsync below so queued-but-unfsynced
                // appends are durable within the everysec contract even when idle.
                Err(flume::RecvTimeoutError::Timeout) => {
                    idle_wait.on_timeout();
                    None
                }
                Err(flume::RecvTimeoutError::Disconnected) => {
                    lane_hooks::reclaim(&lane, &mut last_db, &mut write_error);
                    if !write_error {
                        close::append_sync(&mut file, &mut last_db, true);
                        if let Err(e) = file.flush().and_then(|_| file.sync_data()) {
                            error!(
                                "AOF final sync failed shard {} (seq {}): {}",
                                shard_id, manifest.seq, e
                            );
                        }
                    }
                    info!(
                        "AOF writer shard {} shutting down (monoio, seq {}, processed {} appends in {:.3}s)",
                        shard_id,
                        manifest.seq,
                        _dbg_processed,
                        _dbg_start.elapsed().as_secs_f64()
                    );
                    break;
                }
            };

            if let Some(first) = first {
                lane_hooks::reclaim(&lane, &mut last_db, &mut write_error); // moon#1266 1A
                // Group commit: drain a bounded batch so ONE fsync makes all
                // framed records (`[u64 lsn][u32 len][RESP]`) durable.
                let mut batch = collect_group_commit_batch(
                    first,
                    || rx.try_recv().ok(),
                    AOF_GROUP_COMMIT_MAX_BATCH,
                    AOF_GROUP_COMMIT_MAX_BYTES,
                );
                // task #35: inject SELECT <db> records on db-context changes
                // before this batch's framed writes go into batch_buf.
                batch.data = inject_record_prefixes(
                    std::mem::take(&mut batch.data),
                    fold_floor,
                    &mut last_db,
                );

                if !batch.data.is_empty() {
                    if write_error {
                        // Stream already torn — drop appends, fail every AppendSync
                        // waiter so callers error instead of acking a corrupt write.
                        let _ = group_commit::ack_batch(&mut batch, BatchAck::WriteFailed);
                    } else {
                        // Frame each record (`[u64 lsn][u32 len]` header + body, in
                        // channel order) into the reusable batch buffer and issue
                        // ONE write_all for the whole batch; the single fsync below
                        // covers it all. The old per-record header+body write_all
                        // pair on the raw File was the dominant writer-thread cost
                        // under always-P16 (measured 127,812 write(2) calls / 1.25s
                        // of an 8s strace window vs 2,144 fdatasyncs / 0.2s — Redis
                        // batches ~120 records per write via aof_buf).
                        let framed_total: usize = batch
                            .data
                            .iter()
                            .map(|m| match group_commit::msg_body(m).len() {
                                0 => 0,
                                n => 12 + n,
                            })
                            .sum();
                        let frame_buf = batch_buf.begin(framed_total);
                        for msg in &batch.data {
                            let (lsn, data) = match msg {
                                AofMessage::Append { lsn, bytes, .. }
                                | AofMessage::AppendSync { lsn, bytes, .. } => (*lsn, bytes),
                                _ => continue,
                            };
                            // H1-BARRIER: a zero-length AppendSync writes NO record
                            // (a len=0 framed header would make replay reject the
                            // file) — fsync + ack only.
                            if data.is_empty() {
                                continue;
                            }
                            _dbg_processed += 1;
                            let mut header = [0u8; 12];
                            header[..8].copy_from_slice(&lsn.to_le_bytes());
                            header[8..].copy_from_slice(&(data.len() as u32).to_le_bytes());
                            frame_buf.extend_from_slice(&header);
                            frame_buf.extend_from_slice(data);
                        }
                        let mut write_failed = false;
                        if !batch_buf.as_slice().is_empty() {
                            if let Err(e) = file.write_all(batch_buf.as_slice()) {
                                error!(
                                    "AOF batch write failed shard {} (seq {}): {}. Persistence degraded.",
                                    shard_id, manifest.seq, e
                                );
                                write_failed = true;
                            }
                        }
                        // A rare burst of large values (up to
                        // AOF_GROUP_COMMIT_MAX_BYTES) must not pin megabytes on the
                        // writer thread forever — but a steady large-batch load must
                        // not reallocate every batch either: `finish` shrinks only
                        // after a sustained run of small batches.
                        batch_buf.finish();

                        let do_fsync = group_commit::batch_needs_fsync(fsync);
                        let verdict = if write_failed {
                            // A torn write may leave a partial record — latch so no
                            // further bytes are appended after the tear.
                            write_error = true;
                            BatchAck::WriteFailed
                        } else if fail_fsync_for_test && do_fsync {
                            // Injected: bytes written, the batch fsync "fails".
                            BatchAck::FsyncFailed
                        } else if do_fsync {
                            sync_gate_for_test();
                            let t = Instant::now();
                            if let Err(e) = file.flush().and_then(|_| file.sync_data()) {
                                error!(
                                    "AOF batch sync failed shard {} (seq {}, always): {}",
                                    shard_id, manifest.seq, e
                                );
                                BatchAck::FsyncFailed
                            } else {
                                crate::admin::metrics_setup::record_aof_fsync(
                                    t.elapsed().as_micros() as u64,
                                );
                                BatchAck::Synced
                            }
                        } else {
                            // EverySec/No: the everysec hand-off below makes the
                            // batch durable; an AppendSync is acked once written.
                            if fsync == FsyncPolicy::EverySec {
                                everysec.note_written();
                                idle_wait.mark_pending();
                            }
                            BatchAck::Synced
                        };
                        let _ = group_commit::ack_batch(&mut batch, verdict);
                    }
                }

                // -- handle the control message that ended the drain (if any) --
                match batch.deferred_control {
                    None => {}
                    Some(AofMessage::Rewrite(..)) | Some(AofMessage::RewriteSharded(..)) => {
                        warn!(
                            "AOF writer shard {}: received Rewrite/RewriteSharded — \
                             not applicable in PerShard layout (use per-shard \
                             BGREWRITEAOF), dropped.",
                            shard_id
                        );
                    }
                    // [F6] Per-shard rewrite fan-out (monoio). Fold THIS shard,
                    // then signal the coordinator; the last shard commits the
                    // manifest. On error the old generation stays authoritative
                    // (advance_shard did not commit the seq).
                    Some(AofMessage::RewritePerShard {
                        shard_dbs,
                        coord,
                        fold_producer,
                        fold_notifier,
                        overflow,
                    }) => {
                        // #452.1: spill window opens for the fold
                        // (guard disarms with accounting on panic-unwind).
                        let _arm_guard = overflow.arm_scoped();
                        last_db.set_torn(write_error); // moon#1314
                        let fold_res = do_rewrite_per_shard(
                            shard_id,
                            &shard_dbs,
                            &mut file,
                            &rx,
                            &coord,
                            &fold_producer,
                            &fold_notifier,
                            &mut last_db,
                            fold_floor,
                            Some(lane_hooks::fold_stream(&lane, &overflow, fsync)),
                        );
                        let outcome = match fold_res {
                            Ok(outcome) => outcome,
                            Err(e) => {
                                // The fold's ShardDoneGuard already marked the
                                // rewrite failed and decremented on this error exit
                                // (committing new_seq with a shard missing its new
                                // base would break recovery), so do NOT decrement
                                // again here. `file` is still the OLD incr.
                                error!(
                                    "F6 per-shard rewrite: shard {} fold failed: {}. \
                                     Rewrite aborted by the fold guard; old generation \
                                     stays authoritative.",
                                    shard_id, e
                                );
                                FoldOutcome::Aborted
                            }
                        };
                        // #455: records folded into a committed base are dropped
                        // wherever they surface from here on; an aborted fold
                        // keeps the floor, so every record is written.
                        lane_hooks::end_fold(&lane, &mut last_db, outcome); // moon#1266
                        fold_floor = outcome.adopt(fold_floor, &overflow);
                        // #452.1: drain channel backlog + spilled overflow into
                        // the committed incr, in order, before the EverySec
                        // post-fold drain below picks up anything newer.
                        if let Err(e) =
                            overflow.finish_framed(&rx, &mut file, &mut last_db, fold_floor)
                        {
                            error!(
                                "F6 per-shard rewrite: shard {} overflow drain failed: {}",
                                shard_id, e
                            );
                        }
                        // moon#1314: a committed generation starts clean; an aborted
                        // fold leaves the old one as it was, or torn by its drains.
                        write_error = last_db.is_torn();
                        // EverySec post-fold drain+fsync: the fold runs synchronously
                        // and does NOT move the everysec deadline. Appends that arrived during
                        // the fold queue in the bounded AOF channel; they land on the NEW
                        // incr but are NOT fsynced until the EverySec timer fires.
                        // Strategy: drain what's currently in the channel and fsync now
                        // (covers appends that landed before this drain), then set
                        // the deadline 900ms in the past so the everysec hand-off below
                        // fires within the NEXT 100ms window (≤150ms total, since the
                        // recv_timeout is 50ms). That second fsync covers any appends
                        // that arrived between the drain and that window close.
                        // Combined, the two fsyncs bound the post-fold EverySec window
                        // to ≤150ms — well within the test's 1500ms kill margin.
                        if !write_error {
                            let drained = drain_pending_appends_framed(
                                &rx,
                                &mut file,
                                usize::MAX,
                                &mut last_db,
                                fold_floor,
                            )
                            .and_then(|mut post_drain| {
                                sync_and_fulfill_drain(
                                    &mut post_drain,
                                    &mut file,
                                    std::path::PathBuf::from("<aof per-shard new-incr post-fold>"),
                                )
                            });
                            if let Err(e) = drained {
                                // R1 review, finding 6: record it and retry
                                // within ~100 ms — `due()` is gated on dirty,
                                // so nothing else would fsync before the
                                // next Append.
                                error!(
                                    "F6 per-shard rewrite: shard {} post-fold drain/fsync \
                                         failed: {}. Retrying the fsync within ~100 ms.",
                                    shard_id, e
                                );
                                if fsync == FsyncPolicy::EverySec {
                                    everysec.boundary_fsync_failed();
                                    idle_wait.mark_pending();
                                }
                            } else {
                                // Back-date the deadline by 900ms: the hand-off
                                // (threshold=1s) fires within the next 100ms, covering
                                // any appends that arrived after the drain above. This
                                // IS a pending deadline — pin the idle wait at its
                                // floor (`on_message` already reset it for this
                                // iteration; `mark_pending` keeps it there) so
                                // escalation cannot push the next check out past the
                                // ≤150ms window the comment above promises.
                                everysec.backdate(std::time::Duration::from_millis(900));
                                idle_wait.mark_pending();
                            }
                        }
                    }
                    Some(AofMessage::Shutdown) => {
                        if !write_error {
                            close::append_sync(&mut file, &mut last_db, true);
                            if let Err(e) = file.flush().and_then(|_| file.sync_data()) {
                                error!(
                                    "AOF final sync failed shard {} (seq {}): {}",
                                    shard_id, manifest.seq, e
                                );
                            }
                        }
                        info!(
                            "AOF writer shard {} shutting down (monoio, seq {}, processed {} appends in {:.3}s)",
                            shard_id,
                            manifest.seq,
                            _dbg_processed,
                            _dbg_start.elapsed().as_secs_f64()
                        );
                        break;
                    }
                    // collect only ever defers a control message.
                    Some(_) => {}
                }
            }
            lane_hooks::on_wake(&lane, fsync, &mut everysec, &mut idle_wait); // moon#1266 1A
            // EverySec deadline — checked after every loop iteration
            // (message processed OR timeout). This is the only path that
            // guarantees the 1s fsync bound when no new Appends arrive
            // (e.g. after BGREWRITEAOF completes and the client stops writing).
            // moon#1266: the fsync runs on the agent thread; inline only
            // without an agent.
            if fsync == FsyncPolicy::EverySec && !write_error && everysec.due() {
                stall_everysec_fsync_for_test();
                match everysec.claim() {
                    Claim::Postponed => {}
                    Claim::Owned if everysec.dispatch(file.try_clone()) => {
                        idle_wait.clear_pending();
                    }
                    Claim::Owned | Claim::Inline => {
                        let t = Instant::now();
                        if let Err(e) = file.flush().and_then(|_| file.sync_data()) {
                            error!(
                                "AOF EverySec sync failed shard {} (seq {}): {}",
                                shard_id, manifest.seq, e
                            );
                            everysec.inline_done(false);
                        } else {
                            crate::admin::metrics_setup::record_aof_fsync(
                                t.elapsed().as_micros() as u64
                            );
                            everysec.inline_done(true);
                            idle_wait.clear_pending();
                        }
                    }
                }
            }
            // moon#1266 1A: hand the append position over when nothing is in flight.
            lane_hooks::offer(
                &lane,
                &rx,
                fsync,
                write_error,
                &mut last_db,
                fold_floor,
                &file,
            );
        }
    }
}

#[cfg(all(test, feature = "runtime-tokio"))]
mod buf_tests;
mod test_hooks;

#[cfg(test)]
mod idle_wait_tests {
    use super::*;

    #[test]
    fn starts_at_fast_floor() {
        let w = IdleWait::new();
        assert_eq!(w.current(), AOF_IDLE_WAIT_STEPS[0]);
    }

    #[test]
    fn timeouts_escalate_and_cap_at_max() {
        let mut w = IdleWait::new();
        w.on_timeout();
        assert_eq!(w.current(), AOF_IDLE_WAIT_STEPS[1]);
        w.on_timeout();
        assert_eq!(w.current(), AOF_IDLE_WAIT_STEPS[2]);
        // Capped: further timeouts stay at the max step.
        w.on_timeout();
        assert_eq!(w.current(), AOF_IDLE_WAIT_STEPS[2]);
    }

    #[test]
    fn message_resets_to_floor_from_any_step() {
        let mut w = IdleWait::new();
        w.on_timeout();
        w.on_timeout();
        assert_eq!(w.current(), AOF_IDLE_WAIT_STEPS[2]);
        w.on_message();
        assert_eq!(w.current(), AOF_IDLE_WAIT_STEPS[0]);
    }

    #[test]
    fn pending_deadline_blocks_escalation() {
        let mut w = IdleWait::new();
        w.mark_pending();
        // Never escalates while a deadline is pending, no matter how many
        // consecutive timeouts occur.
        w.on_timeout();
        w.on_timeout();
        w.on_timeout();
        assert_eq!(w.current(), AOF_IDLE_WAIT_STEPS[0]);
    }

    #[test]
    fn clearing_pending_resumes_escalation() {
        let mut w = IdleWait::new();
        w.mark_pending();
        w.on_timeout();
        assert_eq!(w.current(), AOF_IDLE_WAIT_STEPS[0]);
        w.clear_pending();
        w.on_timeout();
        assert_eq!(w.current(), AOF_IDLE_WAIT_STEPS[1]);
    }
}
