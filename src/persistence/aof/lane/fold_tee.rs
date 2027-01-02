//! No acknowledged write waits for a rewrite fold (moon#1266, the fold
//! window).
//!
//! A fold builds the next generation (base + incr) while the old one is still
//! the one a boot replays; the manifest flip makes the new one current. The
//! writer thread is busy for the whole fold, so records used to queue in
//! memory until it ended, while their replies had already left: a `kill -9`
//! inside a fold lost every write acknowledged during it.
//!
//! Now each generation is complete at every instant it could be the one
//! replayed:
//!
//! ```text
//!   snapshot        new incr open      manifest flip     fold ends
//!      │ begin           │ replicate        │                │ after_fold
//! ─────┼─────────────────┼──────────────────┼────────────────┼────▶
//! old  │ every record, written by the shard threads          │
//! new  │ (kept in memory)│ backlog, then every record        │ every record
//! ```
//!
//! - [`FoldStream::begin`], right after the snapshot's records are drained:
//!   the shard threads get the append position of the OLD incr back, so a
//!   reply again leaves after its record is written. Records stamped at or
//!   after the snapshot are also kept in the lane's [`FoldTee`].
//! - [`FoldStream::replicate`], once the new incr is open and before the
//!   manifest can flip: the kept records are written to it, and from then on
//!   a flush writes both files. A record older than the snapshot goes only to
//!   the old incr: its effect is in the new base.
//! - [`AofLane::end_fold`]: the writer takes back the position, with the
//!   record context of whichever generation is now current.
//!
//! From the moment the rewrite is requested until `begin`, and from
//! `end_fold` to the next hand-over, the lane is held: replies wait for the
//! writer, as they do at boot.
//!
//! A failed write to the new incr is a write fault like any other (moon#1314):
//! later writes are refused. Before the commit it also abandons the fold;
//! after it, the writer finds the stream torn and a further rewrite heals it.
//!
//! The kept records are bounded ([`MAX_RETAINED_BYTES`]). Past the bound the
//! fold is abandoned and the old incr, which has every record, stays current.
//! Before, records past the same bound were dropped.

use super::*;
use crate::error::MoonError;
use crate::persistence::aof::fsync_agent::sync_gate_for_test;
use crate::persistence::aof::rewrite::resolve_unrunnable_rewrite;
use crate::persistence::aof::rewrite_overflow::RewriteOverflow;
use crate::persistence::aof::{AofAck, AofError, FsyncPolicy};

/// Payload bytes a fold may keep for its new incr.
const MAX_RETAINED_BYTES: usize =
    crate::persistence::aof::rewrite_overflow::AOF_REWRITE_OVERFLOW_DEFAULT_MAX_BYTES;

/// A backlog this short is written under the lane lock, which ends the
/// catch-up; a longer one is written without it.
const FINAL_BACKLOG: usize = 256;

/// Catch-up rounds before the rest is written under the lock regardless.
const MAX_CATCH_UP_ROUNDS: usize = 16;

/// How long [`FoldStream::begin`] tries to empty the queue.
const BEGIN_BOUND: std::time::Duration = std::time::Duration::from_secs(1);

/// An `Append`, kept for the new incr.
#[derive(Debug)]
struct Retained {
    lsn: u64,
    db: usize,
    bytes: bytes::Bytes,
    clock_ms: u64,
    txn: u64,
}

/// The new incr, once it has every kept record.
#[derive(Debug)]
struct NewIncr {
    file: std::fs::File,
    rec: RecordCtx,
    buf: Vec<u8>,
}

/// A running fold's second stream (see the module doc).
#[derive(Debug)]
pub(crate) struct FoldTee {
    /// The fold's snapshot epoch: records stamped below it are in the base.
    snapshot: FoldEpoch,
    framed: bool,
    retained: Vec<Retained>,
    retained_bytes: usize,
    max_bytes: usize,
    new: Option<NewIncr>,
    /// The new incr lacks a record (backlog bound, failed write).
    failed: bool,
}

fn frame(buf: &mut Vec<u8>, rec: &mut RecordCtx, framed: bool, r: &Retained) {
    for prefix in rec.prefix_for(r.db, r.clock_ms, r.txn, false) {
        push_record(buf, framed, 0, &prefix);
    }
    push_record(buf, framed, r.lsn, &r.bytes);
}

impl FoldTee {
    fn new(snapshot: FoldEpoch, framed: bool) -> Self {
        Self {
            snapshot,
            framed,
            retained: Vec::new(),
            retained_bytes: 0,
            max_bytes: MAX_RETAINED_BYTES,
            new: None,
            failed: false,
        }
    }

    /// A non-empty record the old incr just got.
    pub(super) fn record(
        &mut self,
        lsn: u64,
        db: usize,
        bytes: &bytes::Bytes,
        epoch: FoldEpoch,
        clock_ms: u64,
        txn: u64,
    ) {
        if self.failed || epoch.folded_below(self.snapshot) {
            return;
        }
        let record = Retained {
            lsn,
            db,
            bytes: bytes.clone(),
            clock_ms,
            txn,
        };
        if let Some(new) = self.new.as_mut() {
            frame(&mut new.buf, &mut new.rec, self.framed, &record);
            return;
        }
        self.retained_bytes += bytes.len();
        if self.retained_bytes > self.max_bytes {
            self.failed = true;
            self.retained = Vec::new();
            return;
        }
        self.retained.push(record);
    }

    /// Write what the new incr still lacks. A failure is the fold's problem
    /// until the flip and the writer's after it ([`AofLane::end_fold`]).
    /// `false`: this write failed.
    pub(super) fn flush(&mut self) -> bool {
        let Some(new) = self.new.as_mut() else {
            return true;
        };
        if new.buf.is_empty() || self.failed {
            return true;
        }
        if let Err(e) = write_all(&mut new.file, &new.buf) {
            error!("AOF rewrite: writing to the new generation failed: {e}");
            self.failed = true;
        }
        new.buf.clear();
        !self.failed
    }
}

/// What a fold needs to keep its shard's log current while it runs.
#[derive(Clone, Copy)]
pub(crate) struct FoldStream<'a> {
    pub(crate) lane: &'a AofLane,
    pub(crate) overflow: &'a RewriteOverflow,
    /// The writer's fsync policy (the one in force is read when it matters,
    /// [`Self::always`]).
    pub(crate) policy: FsyncPolicy,
}

impl FoldStream<'_> {
    /// Whether an ack needs an fsync now. Read AFTER taking the record off the
    /// queue (`batch_needs_fsync`). Under `always` a reply waits for its own
    /// fsync, which comes after the fold: nothing acknowledged is exposed and
    /// the position stays with the writer.
    fn always(&self) -> bool {
        crate::persistence::aof::group_commit::batch_needs_fsync(self.policy)
    }

    /// The fold's drains before [`Self::begin`] need no fsync: their replies
    /// only wait for the `write(2)`, and a slow disk must not hold them
    /// (`begin` syncs once they no longer wait).
    pub(crate) fn defers_sync(&self, ctx: &RecordCtx) -> bool {
        self.lane.on && !ctx.is_torn() && !self.always()
    }

    /// Hand the old incr's append position to the shard threads for the rest
    /// of the fold (see the module doc). `file`, `ctx` and `floor` are the
    /// writer's; `snapshot` is the fold's snapshot epoch, and every record
    /// older than it that was queued at the snapshot is already drained.
    ///
    /// Best effort: if the queue cannot be emptied in [`BEGIN_BOUND`], the
    /// fold runs as it did before (records wait for its end).
    pub(crate) fn begin(
        &self,
        rx: &channel::MpscReceiver<AofMessage>,
        file: &mut std::fs::File,
        ctx: &mut RecordCtx,
        floor: FoldEpoch,
        snapshot: FoldEpoch,
    ) -> Result<(), MoonError> {
        let lane = self.lane;
        // Before any return: a stale one would abort the rewrite that heals it.
        lane.new_incr_failed.store(false, Ordering::Release);
        if !lane.on || self.always() {
            return Ok(());
        }
        if ctx.is_torn() {
            lane.unhold();
            return Ok(());
        }
        let io = |source: std::io::Error| -> MoonError {
            AofError::Io {
                path: std::path::PathBuf::from("<aof incr during rewrite>"),
                source,
            }
            .into()
        };
        let mut dup = Some(file.try_clone().map_err(io)?);
        let mut direct = DirectCtx {
            rec: std::mem::take(ctx),
            floor,
            tee: Some(Box::new(FoldTee::new(snapshot, lane.framed))),
        };
        let deadline = std::time::Instant::now() + BEGIN_BOUND;
        let mut buf = Vec::new();
        loop {
            // Everything in the channel is older than everything spilled
            // after this point, and than `spilled` itself (`RewriteOverflow`
            // ordering rules 1 and 2).
            let spilled = self.overflow.take_spilled();
            let mut acks = Vec::new();
            let queued = (0..rx.len()).map_while(|_| rx.try_recv().ok());
            for msg in queued.chain(spilled) {
                let (msg, ack) = match msg {
                    AofMessage::AppendSync {
                        lsn,
                        db,
                        bytes,
                        ack,
                        epoch,
                        clock_ms,
                        txn,
                    } => ((lsn, db, bytes, epoch, clock_ms, txn), Some(ack)),
                    AofMessage::Append {
                        lsn,
                        db,
                        bytes,
                        epoch,
                        clock_ms,
                        txn,
                    } => ((lsn, db, bytes, epoch, clock_ms, txn), None),
                    AofMessage::Shutdown => {
                        // As the fold's own drains: the writer exits on the
                        // channel's disconnect, or its cancel token.
                        tracing::warn!(
                            "AOF writer: shutdown requested during a rewrite (honored after it)"
                        );
                        continue;
                    }
                    rewrite => {
                        resolve_unrunnable_rewrite(rewrite);
                        continue;
                    }
                };
                let (lsn, db, bytes, epoch, clock_ms, txn) = msg;
                let framed = lane.framed;
                frame_append(
                    &mut direct,
                    &mut buf,
                    framed,
                    lsn,
                    db,
                    &bytes,
                    epoch,
                    clock_ms,
                    txn,
                );
                acks.extend(ack);
            }
            let wrote = write_all(file, &buf).and_then(|()| {
                if !acks.is_empty() && self.always() {
                    file.sync_data()?; // switched to `always` meanwhile
                }
                Ok(())
            });
            buf.clear();
            lane.written.store(true, Ordering::Release);
            for ack in acks {
                // Not `always`: an ack confirms the `write(2)`.
                let _ = ack.send(if wrote.is_ok() {
                    AofAck::Synced
                } else {
                    AofAck::WriteFailed
                });
            }
            if let Err(e) = wrote {
                *ctx = direct.rec;
                ctx.set_torn(true);
                return Err(io(e));
            }
            {
                let mut core = lane.core.lock();
                let idle = rx.is_empty() && !self.overflow.spill_first();
                if let Some(file) = dup.take() {
                    let was = core.is_held();
                    match core.release(direct, file, idle) {
                        Ok(()) => {
                            lane.count_hold(was, false);
                            break;
                        }
                        Err((back, file)) => {
                            direct = back;
                            dup = Some(file);
                        }
                    }
                }
            }
            std::thread::yield_now();
            if std::time::Instant::now() >= deadline {
                tracing::warn!(
                    "AOF rewrite: the append queue did not drain; writes acknowledged until \
                     this rewrite ends are written to the AOF when it does"
                );
                *ctx = direct.rec;
                // What was kept must still reach the new incr.
                if direct.tee.is_some_and(|t| t.keeps_records()) {
                    return Err(AofError::RewriteFailed {
                        detail: "the append queue did not drain at the snapshot".to_string(),
                    }
                    .into());
                }
                lane.unhold();
                break;
            }
        }
        // What `defers_sync` put off: no reply waits for it any more.
        sync_gate_for_test();
        file.sync_data().map_err(io)
    }

    /// Set once a write to the new incr failed: whoever commits the new
    /// generation checks it first.
    pub(crate) fn new_incr_failed(&self) -> Arc<AtomicBool> {
        self.lane.new_incr_failed.clone()
    }

    /// Bring the new incr up to date and keep it so (see the module doc).
    /// `file` is the open new incr (its head written). Must run before the
    /// new generation can become current; an error abandons the fold.
    pub(crate) fn replicate(&self, file: &std::fs::File) -> Result<(), MoonError> {
        if !self.lane.on {
            return Ok(());
        }
        let io = |source: std::io::Error| -> MoonError {
            AofError::Io {
                path: std::path::PathBuf::from("<aof new incr during rewrite>"),
                source,
            }
            .into()
        };
        let mut file = file.try_clone().map_err(io)?;
        let mut rec = RecordCtx::new();
        let mut buf = Vec::new();
        for round in 0.. {
            let backlog = {
                let mut core = self.lane.core.lock();
                let Some(tee) = core.ctx_mut().and_then(|c| c.tee.as_mut()) else {
                    return Ok(()); // `begin` did not hand over
                };
                if tee.failed {
                    return Err(AofError::RewriteFailed {
                        detail: format!(
                            "more than {} MiB written during the rewrite",
                            tee.max_bytes >> 20
                        ),
                    }
                    .into());
                }
                let backlog = std::mem::take(&mut tee.retained);
                tee.retained_bytes = 0;
                if backlog.len() <= FINAL_BACKLOG || round >= MAX_CATCH_UP_ROUNDS {
                    for r in &backlog {
                        frame(&mut buf, &mut rec, tee.framed, r);
                    }
                    write_all(&mut file, &buf).map_err(io)?;
                    if self.always() {
                        // Switched to `always` since `begin`, which may have
                        // acknowledged some of these as durable.
                        file.sync_data().map_err(io)?;
                    }
                    buf.clear();
                    tee.new = Some(NewIncr { file, rec, buf });
                    return Ok(());
                }
                backlog
            };
            for chunk in backlog.chunks(4096) {
                for r in chunk {
                    frame(&mut buf, &mut rec, self.lane.framed, r);
                }
                write_all(&mut file, &buf).map_err(io)?;
                buf.clear();
            }
            // These may have been fsynced in the old incr long ago: the flip
            // must not trade them for unsynced copies.
            file.sync_data().map_err(io)?;
        }
        Ok(())
    }
}

impl FoldTee {
    fn keeps_records(&self) -> bool {
        self.failed || !self.retained.is_empty()
    }
}

impl AofLane {
    /// The fold ended: the writer takes the position back, held until the
    /// next hand-over, and `ctx` becomes the context of the generation that
    /// is current now (`committed`: the new one). Marks it torn if that
    /// generation's incr lacks a record.
    pub(crate) fn end_fold(&self, ctx: &mut RecordCtx, committed: bool) {
        if !self.on {
            return;
        }
        let back = self.take_back_held();
        let Some(mut direct) = back.ctx else {
            // The fold never handed the position over: `ctx` is right.
            if back.write_failed && !committed {
                ctx.set_torn(true);
            }
            return;
        };
        if !committed {
            *ctx = direct.rec;
            if back.write_failed {
                ctx.set_torn(true);
            }
            return;
        }
        if let Some(mut tee) = direct.tee.take() {
            tee.flush();
            let torn = tee.failed || tee.new.is_none();
            if let Some(new) = tee.new {
                *ctx = new.rec;
            }
            ctx.set_torn(torn);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    const OLD: FoldEpoch = FoldEpoch(0);
    const NEW: FoldEpoch = FoldEpoch(1);

    fn append(epoch: FoldEpoch, body: &'static [u8]) -> AofMessage {
        AofMessage::Append {
            lsn: 1,
            db: 0,
            bytes: Bytes::from_static(body),
            epoch,
            clock_ms: 0,
            txn: 0,
        }
    }

    struct Fold {
        lane: Arc<AofLane>,
        overflow: RewriteOverflow,
        tx: channel::MpscSender<AofMessage>,
        rx: channel::MpscReceiver<AofMessage>,
        old: tempfile::NamedTempFile,
        new: tempfile::NamedTempFile,
        ctx: RecordCtx,
    }

    /// A lane whose writer asked for the position at a snapshot, with one
    /// record queued after it.
    fn begun() -> Fold {
        let (tx, rx) = channel::mpsc_bounded(16);
        let f = Fold {
            lane: AofLane::with_switch(false, true),
            overflow: RewriteOverflow::new(),
            tx,
            rx,
            old: tempfile::NamedTempFile::new().expect("tmp"),
            new: tempfile::NamedTempFile::new().expect("tmp"),
            ctx: RecordCtx::new(),
        };
        f.overflow.arm();
        f.tx.try_send(append(NEW, b"<queued>")).expect("room");
        let mut old = f.old.reopen().expect("reopen");
        f.stream()
            .begin(&f.rx, &mut old, &mut RecordCtx::new(), OLD, NEW)
            .expect("begin");
        assert_eq!(f.lane.mode(), Mode::Direct);
        f
    }

    impl Fold {
        fn stream(&self) -> FoldStream<'_> {
            FoldStream {
                lane: &self.lane,
                overflow: &self.overflow,
                policy: FsyncPolicy::EverySec,
            }
        }
        fn write(&self, epoch: FoldEpoch, body: &'static [u8]) {
            assert!(matches!(
                self.lane.enqueue(append(epoch, body), &self.tx),
                Sent::Ok
            ));
            self.lane.flush();
        }
        fn read(file: &tempfile::NamedTempFile) -> String {
            String::from_utf8_lossy(&std::fs::read(file.path()).expect("read")).into_owned()
        }
    }

    /// Before and after the hand-over to the new incr, each generation has
    /// every record it must replay; one older than the snapshot is in the
    /// base, so only in the old incr.
    #[test]
    fn both_generations_are_complete_around_the_flip() {
        let mut f = begun();
        f.write(NEW, b"<kept>");
        f.write(OLD, b"<late>");
        let new = f.new.reopen().expect("reopen");
        f.stream().replicate(&new).expect("replicate");
        assert!(Fold::read(&f.new).contains("<kept>"));
        f.write(NEW, b"<dual>");
        let (old, new) = (Fold::read(&f.old), Fold::read(&f.new));
        for body in ["<queued>", "<kept>", "<dual>"] {
            assert!(old.contains(body), "old lacks {body}: {old}");
            assert!(new.contains(body), "new lacks {body}: {new}");
        }
        assert!(old.contains("<late>") && !new.contains("<late>"));
        f.lane.end_fold(&mut f.ctx, true);
        assert!(!f.ctx.is_torn());
        assert_eq!(f.lane.mode(), Mode::Writer);
    }

    /// Past the bound the fold is abandoned; the old incr has everything.
    #[test]
    fn a_backlog_over_the_bound_abandons_the_fold_and_loses_nothing() {
        let mut f = begun();
        if let Some(tee) = f.lane.core.lock().ctx_mut().and_then(|c| c.tee.as_mut()) {
            tee.max_bytes = 12;
        }
        f.write(NEW, b"<over the bound>");
        f.write(NEW, b"<next>");
        let new = f.new.reopen().expect("reopen");
        assert!(f.stream().replicate(&new).is_err());
        let old = Fold::read(&f.old);
        assert!(old.contains("<over the bound>") && old.contains("<next>"));
        f.lane.end_fold(&mut f.ctx, false);
        assert!(!f.ctx.is_torn(), "the old generation is whole");
    }

    /// The new incr stops taking writes after the flip: its stream is torn.
    #[test]
    fn a_failed_write_to_the_new_incr_tears_only_the_new_generation() {
        for committed in [true, false] {
            let mut f = begun();
            let read_only = std::fs::File::open(f.new.path()).expect("open");
            f.write(OLD, b"<late>");
            let backlog = f.stream().replicate(&read_only);
            assert!(backlog.is_err(), "the backlog write itself failed");
            // As if it failed one write later.
            if let Some(tee) = f.lane.core.lock().ctx_mut().and_then(|c| c.tee.as_mut()) {
                tee.new = Some(NewIncr {
                    file: read_only,
                    rec: RecordCtx::new(),
                    buf: Vec::new(),
                });
            }
            assert!(!f.stream().new_incr_failed().load(Ordering::Acquire));
            f.write(NEW, b"<dual>");
            assert!(Fold::read(&f.old).contains("<dual>"));
            // Refused from here on, and not committed if it was not yet.
            assert!(f.lane.fault.is_set());
            assert!(f.stream().new_incr_failed().load(Ordering::Acquire));
            f.lane.end_fold(&mut f.ctx, committed);
            assert_eq!(f.ctx.is_torn(), committed);
            // That failure was this fold's: the next one, which heals it, may
            // commit.
            let mut old = f.old.reopen().expect("reopen");
            let mut ctx = std::mem::replace(&mut f.ctx, RecordCtx::new());
            f.stream()
                .begin(&f.rx, &mut old, &mut ctx, OLD, NEW)
                .expect("begin");
            assert!(!f.stream().new_incr_failed().load(Ordering::Acquire));
        }
    }
}
