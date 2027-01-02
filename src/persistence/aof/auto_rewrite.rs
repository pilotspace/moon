//! #433 — automatic AOF rewrite (Redis parity: `auto-aof-rewrite-percentage`
//! / `auto-aof-rewrite-min-size`).
//!
//! The AOF is append-only: without compaction it grows with write volume,
//! not dataset size (observed in production: 4.8 GB appendonlydir over a
//! 2.43 GB dataset, ~1 GB/day), ending in the diskfull guard pausing writes.
//! This module adds the missing serverCron-equivalent: a small monitor
//! thread samples the on-disk AOF size once a second and dispatches the same
//! rewrite entry point the `BGREWRITEAOF` command uses when the growth
//! threshold is crossed.
//!
//! Semantics (mirrors Redis):
//! - trigger when `current >= min_size` AND
//!   `(current - base) * 100 / max(base, 1) >= percentage`
//! - `percentage == 0` disables automatic rewrites entirely.
//! - `base` is the size of the AOF's *compacted form*: at boot, the base
//!   RDB(s) the committed manifest names (never the uncompacted incr — #868:
//!   seeding from the directory total raised the bar by the incr on every
//!   restart, permanently, so a restart-prone host never rewrote); after a
//!   completed rewrite, the freshly compacted directory, whose incr is empty.
//!
//! One forced rewrite (moon#914 (b)): when boot replayed a legacy tokio
//! `--shards 1` `appendonly.aof` that has no `MOON.COLDCUT` over existing
//! cold files, `main.rs` asks this monitor for one rewrite regardless of
//! size, so every later boot replays a file that opens with its cut. See
//! [`next_trigger`].
//!
//! Design-for-failure:
//! - A failed dispatch (backpressure, unsupported layout, …) arms a 60 s
//!   cooldown so the monitor cannot livelock hot-retrying a rewrite that
//!   keeps failing (lesson from the vector merge-backoff livelock).
//! - The monitor is skipped while a rewrite or BGSAVE is already running.
//! - Everything here is off the hot path: one directory walk per second.
//!
//! The sampled sizes double as the backing store for the `INFO persistence`
//! fields `aof_enabled` / `aof_base_size` / `aof_current_size` (#432 fixed
//! the hardcoded zeros).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tracing::{error, info, warn};

use crate::persistence::aof_manifest::{AofLayout, AofManifest};

/// Whether AOF persistence is enabled at all (set once at boot when the
/// writer pool is created). Backs `INFO persistence` `aof_enabled` (#432).
pub static AOF_ENABLED: AtomicBool = AtomicBool::new(false);

/// Compacted AOF size (bytes): the base RDB(s) at boot, the total on-disk
/// size after the last completed rewrite. Backs `INFO persistence`
/// `aof_base_size`.
pub static AOF_BASE_SIZE: AtomicU64 = AtomicU64::new(0);

/// Most recently sampled total on-disk AOF size (bytes). Backs
/// `INFO persistence` `aof_current_size`. Refreshed by the monitor tick and
/// by `refresh_current_size` (INFO reads between ticks / monitor disabled).
pub static AOF_CURRENT_SIZE: AtomicU64 = AtomicU64::new(0);

/// The `appendonlydir` root the sizes are measured from. Written once by
/// [`init`] at boot; a lock rather than a `OnceLock` so unit tests can
/// re-seed it per scratch directory (the monitor reads it once a second).
static AOF_DIR: parking_lot::RwLock<Option<PathBuf>> = parking_lot::RwLock::new(None);

/// Cooldown after a failed auto-rewrite dispatch. One minute mirrors the
/// "don't hot-retry a deterministic failure" backoff floor used elsewhere.
const FAILED_DISPATCH_COOLDOWN: std::time::Duration = std::time::Duration::from_secs(60);

/// How long the monitor waits for a rewrite it dispatched before reporting
/// it as not progressing (moon#1158).
const REWRITE_WAIT_BOUND: std::time::Duration = std::time::Duration::from_secs(300);

/// Monitor sampling cadence.
const TICK: std::time::Duration = std::time::Duration::from_secs(1);

/// Legacy single-file AOF path (`<dir>/<appendfilename>`), used by the tokio
/// TopLevel writer, which appends to one flat file instead of the
/// `appendonlydir` manifest layout the monoio writers use. Both are measured;
/// whichever exists contributes (they never coexist for one server).
static AOF_LEGACY_FILE: parking_lot::RwLock<Option<PathBuf>> = parking_lot::RwLock::new(None);

/// Record the AOF locations (`<dir>/appendonlydir` + the legacy
/// `<dir>/<appendfilename>` flat file) and initialize the base / current
/// sizes from what recovery just replayed. Call once at boot, after AOF
/// recovery, when appendonly is enabled.
///
/// Base is seeded from the compacted form only ([`measure_base_size_at`]);
/// current from the whole directory. The two differ by exactly the incr
/// recovery just replayed, which is growth the monitor must still see.
pub fn init(persistence_dir: &Path, appendfilename: &str) {
    let legacy_file = persistence_dir.join(appendfilename);
    *AOF_DIR.write() = Some(persistence_dir.join("appendonlydir"));
    *AOF_LEGACY_FILE.write() = Some(legacy_file.clone());
    AOF_ENABLED.store(true, Ordering::Relaxed);
    let base = measure_base_size_at(persistence_dir, &legacy_file);
    AOF_BASE_SIZE.store(base, Ordering::Relaxed);
    AOF_CURRENT_SIZE.store(measure_total_size(), Ordering::Relaxed);
}

/// Size of the AOF's compacted form: the base RDB(s) the committed
/// `moon.aof.manifest` names — one file in the TopLevel layout, one per
/// shard in PerShard, always at the manifest's current `seq` — plus the
/// legacy flat file `legacy_file` when present (the tokio TopLevel writer's
/// single `appendonly.aof` has no separable base, so the whole file is its
/// base, exactly as Redis treats a pre-multipart AOF). Incr logs, the
/// manifest itself and any orphaned generation on disk are not base.
///
/// Every degraded case resolves toward a *smaller* base, never a larger one,
/// so the scheduler can only become more willing to compact:
/// - no manifest: nothing has been compacted, base is 0 (Redis `max(base,1)`
///   then fires at the first crossing of `min_size`);
/// - the manifest names a base file that is not on disk: that file
///   contributes 0 and a warning is logged;
/// - the manifest is unreadable: 0 and a warning. Recovery already treats a
///   corrupt manifest as fatal before this runs, so this arm is defensive.
///
/// `AofManifest::load` deletes nothing (moon#1271): only main.rs's boot load
/// runs the orphan sweep.
pub fn measure_base_size_at(persistence_dir: &Path, legacy_file: &Path) -> u64 {
    fn file_len(path: &Path) -> u64 {
        match std::fs::metadata(path) {
            Ok(md) => md.len(),
            Err(e) => {
                warn!(
                    "aof-auto-rewrite: base file {} named by the manifest is unreadable ({e}); \
                     counting it as 0 bytes of base",
                    path.display()
                );
                0
            }
        }
    }

    let mut base = 0u64;
    match AofManifest::load(persistence_dir) {
        Ok(Some(m)) => match m.layout {
            AofLayout::TopLevel => base += file_len(&m.base_path()),
            AofLayout::PerShard => {
                for shard in &m.shards {
                    base += file_len(&m.shard_base_path(shard.shard_id));
                }
            }
        },
        Ok(None) => {}
        Err(e) => warn!(
            "aof-auto-rewrite: cannot read the AOF manifest under {} ({e}); \
             seeding base size as 0",
            persistence_dir.display()
        ),
    }
    if let Ok(md) = std::fs::metadata(legacy_file) {
        base += md.len();
    }
    base
}

/// Total on-disk AOF size: every file under the manifest root (base RDBs +
/// incr logs + manifest, all generations, both manifest layouts) PLUS the
/// legacy flat file when present. 0 when uninitialized.
pub fn measure_total_size() -> u64 {
    fn walk(p: &Path, total: &mut u64) {
        let Ok(entries) = std::fs::read_dir(p) else {
            return;
        };
        for e in entries.flatten() {
            let path = e.path();
            if path.is_dir() {
                walk(&path, total);
            } else if let Ok(md) = e.metadata() {
                *total += md.len();
            }
        }
    }
    let mut total = 0;
    if let Some(dir) = AOF_DIR.read().as_deref() {
        walk(dir, &mut total);
    }
    if let Some(file) = AOF_LEGACY_FILE.read().as_deref()
        && let Ok(md) = std::fs::metadata(file)
    {
        total += md.len();
    }
    total
}

/// Re-measure and store BOTH base and current size — the AOF was just
/// compacted (or just recovered), so "now" is the new growth baseline.
pub fn record_base_size() {
    let size = measure_total_size();
    AOF_BASE_SIZE.store(size, Ordering::Relaxed);
    AOF_CURRENT_SIZE.store(size, Ordering::Relaxed);
}

/// Re-measure the current size only (INFO freshness between monitor ticks).
pub fn refresh_current_size() -> u64 {
    let size = measure_total_size();
    AOF_CURRENT_SIZE.store(size, Ordering::Relaxed);
    size
}

/// The Redis auto-rewrite predicate. Pure so the boundary math is unit
/// tested without a filesystem.
pub fn should_trigger(current: u64, base: u64, percentage: u64, min_size: u64) -> bool {
    if percentage == 0 || current < min_size {
        return false;
    }
    // Redis uses max(base, 1) so a never-rewritten (base 0) AOF still
    // triggers once it crosses min_size.
    let base = base.max(1);
    current.saturating_sub(base).saturating_mul(100) / base >= percentage
}

/// Why the monitor dispatches a rewrite on this tick.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RewriteTrigger {
    /// Boot asked for one rewrite regardless of size (moon#914 (b): the
    /// replayed legacy AOF had no `MOON.COLDCUT`, and only a rewrite opens a
    /// generation with one).
    Forced,
    /// The Redis growth predicate ([`should_trigger`]) fired.
    Growth,
    /// The cold tier's reclaim has compacted spill files that can be adopted
    /// only once a fold cut after the compaction commits
    /// (`storage::tiered::cold_reclaim`, moon#1215): the rewrite is what
    /// frees their dead-slot ledger. See [`reclaim_due`].
    ColdReclaim,
}

/// Minimum spacing between two rewrites dispatched for the cold reclaim — a
/// fold rewrites the whole base, so a reclaim that keeps compacting under a
/// steady delete load batches its adoptions instead of folding per file.
pub const RECLAIM_REWRITE_MIN_INTERVAL: std::time::Duration = std::time::Duration::from_secs(3);

/// How long the monitor lets the reclaim keep compacting before it folds
/// anyway. A fold adopts only the compactions made before its cut, so it is
/// dispatched once a monitor tick saw no new compaction — the burst is done —
/// or, under a steady delete load that never pauses, after this long.
pub const RECLAIM_REWRITE_MAX_DEFER: std::time::Duration = std::time::Duration::from_secs(5);

/// Whether the monitor should dispatch a rewrite for the cold reclaim
/// (`storage::tiered::cold_reclaim`): something waits for a fold, the wait
/// has settled (`grew` = more waiting than at the previous tick) or has
/// lasted [`RECLAIM_REWRITE_MAX_DEFER`], and the last reclaim rewrite is at
/// least [`RECLAIM_REWRITE_MIN_INTERVAL`] old.
///
/// What waits: compactions (`compactions_awaiting_fold`), which
/// `percentage == 0` leaves to a manual `BGREWRITEAOF` like every other
/// automatic rewrite; and databases whose held spill files keep the ledger
/// over its threshold (`held_files_pressure`, moon#1231), which are answered
/// whatever the percentage, as a forced rewrite is — the hold is a
/// correctness rule, and without a fold its ledger bytes, which write
/// admission is charged, are never released. Pure so it is unit tested
/// without a thread.
pub fn reclaim_due(
    compactions_awaiting_fold: usize,
    held_files_pressure: usize,
    grew: bool,
    waiting_for: std::time::Duration,
    since_last_reclaim_rewrite: std::time::Duration,
    percentage: u64,
) -> bool {
    ((compactions_awaiting_fold > 0 && percentage != 0) || held_files_pressure > 0)
        && since_last_reclaim_rewrite >= RECLAIM_REWRITE_MIN_INTERVAL
        && (!grew || waiting_for >= RECLAIM_REWRITE_MAX_DEFER)
}

/// The monitor's per-tick decision. Pure so it is unit tested without a
/// thread or a filesystem.
///
/// `busy` (a rewrite or BGSAVE running, or the failed-dispatch cooldown)
/// defers everything, including a forced rewrite. A pending forced rewrite
/// then fires regardless of `percentage` and `min_size`: those tune
/// compaction, and this rewrite is a correctness repair, not compaction.
pub fn next_trigger(
    forced_pending: bool,
    busy: bool,
    current: u64,
    base: u64,
    percentage: u64,
    min_size: u64,
) -> Option<RewriteTrigger> {
    if busy {
        None
    } else if forced_pending {
        Some(RewriteTrigger::Forced)
    } else if should_trigger(current, base, percentage, min_size) {
        Some(RewriteTrigger::Growth)
    } else {
        None
    }
}

/// A rewrite some part of the server asked for (R2b round 2 R1 / round 3
/// F-E: a replica's full sync, a promotion that rolled back an open master
/// transaction, a replica record its AOF could not take). The monitor treats
/// it like the boot's forced rewrite: it wakes at once ([`request_rewrite`]
/// unparks it), waits out a rewrite already running (that one started before
/// the request), dispatches its own, and keeps the request until a rewrite
/// it dispatched completes OK — a failed one is dispatched again; one still
/// running after the monitor's wait is judged by its own outcome when it
/// ends (R2b round 4 F-E-DUP: an OK one used to be followed by a second
/// full rewrite). Without an AOF there is no monitor, and the request is a
/// no-op.
static REWRITE_REQUESTED: AtomicBool = AtomicBool::new(false);

/// The monitor thread, so a request wakes it instead of waiting for its tick.
/// The latest monitor started (R2b round 4: a `OnceLock` kept the first, so
/// a process that started a second one — tests — woke the wrong thread).
static MONITOR_THREAD: parking_lot::Mutex<Option<std::thread::Thread>> =
    parking_lot::Mutex::new(None);

/// Ask the monitor for one AOF rewrite (see [`REWRITE_REQUESTED`]).
pub fn request_rewrite() {
    REWRITE_REQUESTED.store(true, Ordering::SeqCst);
    if let Some(t) = MONITOR_THREAD.lock().as_ref() {
        t.unpark();
    }
}

/// Whether this process runs the auto-rewrite monitor (main.rs with an AOF;
/// never the embedded server), i.e. whether [`request_rewrite`] is served.
pub fn monitor_running() -> bool {
    MONITOR_THREAD.lock().is_some()
}

/// The monitor's wait for its next tick: [`TICK`], cut short by a
/// [`request_rewrite`] (its unpark) — unless the last tick was `busy` (a
/// rewrite or BGSAVE running, a cooldown): nothing can be dispatched before
/// that ends, so the whole tick is slept, however many requests arrive (R2b
/// round 4 MON-SPIN: a request pending while busy made the monitor skip its
/// park and spin).
fn wait_for_tick(busy: bool) {
    let start = std::time::Instant::now();
    loop {
        std::thread::park_timeout(TICK.saturating_sub(start.elapsed()));
        if !busy || start.elapsed() >= TICK {
            return;
        }
    }
}

/// Spawn the auto-rewrite monitor thread. `percentage == 0` still spawns the
/// sampler (INFO size freshness) but never dispatches a growth rewrite.
///
/// `force_once`: dispatch one rewrite on the first tick that is not busy,
/// whatever the size (moon#914 (b)). It stays pending until a rewrite
/// completes successfully; a failed one retries after the dispatch cooldown.
///
/// Dispatches through [`crate::command::persistence::bgrewriteaof_start_sharded`],
/// the exact entry the `BGREWRITEAOF` command uses — CAS on the in-progress
/// flag, per-shard fan-out vs TopLevel routing, and error mapping included.
pub fn spawn_monitor(
    pool: Arc<super::AofWriterPool>,
    shard_databases: Arc<crate::shard::shared_databases::ShardDatabases>,
    percentage: u64,
    min_size: u64,
    force_once: bool,
) {
    let spawned = std::thread::Builder::new()
        .name("aof-auto-rewrite".to_string())
        .spawn(move || {
            monitor_loop(&pool, &shard_databases, percentage, min_size, force_once);
        });
    if let Err(e) = spawned {
        // Non-fatal: manual BGREWRITEAOF still works; sizes go stale.
        warn!("aof-auto-rewrite monitor failed to spawn: {e}");
    }
}

fn monitor_loop(
    pool: &super::AofWriterPool,
    shard_databases: &Arc<crate::shard::shared_databases::ShardDatabases>,
    percentage: u64,
    min_size: u64,
    force_once: bool,
) {
    use crate::command::persistence::{AOF_REWRITE_IN_PROGRESS, SAVE_IN_PROGRESS};
    use crate::protocol::Frame;

    // When the last rewrite of ours failed. The wait after it is judged on
    // every tick: a write fault that began since then shortens it.
    let mut failed_at: Option<std::time::Instant> = None;
    let mut saw_in_progress = false;
    let mut forced_pending = force_once;
    // Which forced rewrite is pending: the boot's moon#914 repair, or one
    // requested at runtime (only names it in the log).
    let mut forced_by_boot = force_once;
    let mut last_reclaim_rewrite: Option<std::time::Instant> = None;
    // moon#1289: the last fold dispatched for held files that waited for
    // nothing; the next one is one `held_release::spacing` away.
    let mut last_held_release: Option<std::time::Instant> = None;
    // Compactions waiting at the previous tick, and since when some have.
    let mut prev_awaiting = 0usize;
    let mut awaiting_since: Option<std::time::Instant> = None;
    // The last tick could not dispatch anything (see `wait_for_tick`).
    let mut busy_last_tick = false;
    // A requested rewrite this monitor dispatched that was still running
    // when its wait ended: its own outcome, once it ends, decides whether
    // the request is served (R2b round 4 F-E-DUP).
    let mut requested_outstanding = false;
    *MONITOR_THREAD.lock() = Some(std::thread::current());
    info!(
        "aof-auto-rewrite monitor started (percentage={}%, min_size={} bytes)",
        percentage, min_size
    );
    loop {
        // A tick, or at once when a rewrite is requested and one can start.
        wait_for_tick(busy_last_tick);
        busy_last_tick = false;

        let in_progress = AOF_REWRITE_IN_PROGRESS.load(Ordering::SeqCst);
        let current = refresh_current_size();
        forced_pending |= REWRITE_REQUESTED.swap(false, Ordering::SeqCst);
        // The requested rewrite that outlived the wait has ended (no other
        // can start while it holds the flag): it served the request if it
        // committed. A rewrite that ran entirely between two ticks after it
        // also started after the request, so its outcome serves as well.
        forced_pending |= settle_outstanding(
            &mut requested_outstanding,
            in_progress,
            super::AOF_REWRITE_LAST_OK.load(Ordering::SeqCst),
        );

        // A rewrite completed since the last tick (ours or a manual
        // BGREWRITEAOF): the compacted size is the new growth baseline.
        // The `current < base` clause catches rewrites so fast that both
        // the set and the clear of the flag fell between two ticks — the
        // only other way the AOF shrinks is a rewrite committing + pruning.
        let completed_since_last_tick = saw_in_progress && !in_progress;
        let shrunk_below_base = current < AOF_BASE_SIZE.load(Ordering::Relaxed);
        saw_in_progress = in_progress;
        if completed_since_last_tick || (!in_progress && shrunk_below_base) {
            record_base_size();
            // R2b round 3 F-F: a pending forced rewrite is dispatched on this
            // same tick (it used to wait one more tick, +1 s on every
            // replica's post-sync window).
            if !forced_pending {
                continue;
            }
        }

        let busy = in_progress
            || SAVE_IN_PROGRESS.load(Ordering::SeqCst)
            || failed_at.is_some_and(|t| t.elapsed() < failed_rewrite_cooldown());
        busy_last_tick = busy;
        let base = AOF_BASE_SIZE.load(Ordering::Relaxed);
        let compactions = crate::storage::tiered::cold_reclaim::awaiting_fold();
        let held_ledger = crate::storage::tiered::cold_reclaim::held_files_pressure();
        // moon#1289: a database whose held files have waited several sweeps
        // with no fold coming asks for one, whatever the ledger says. Spaced,
        // because a fold rewrites the whole base and files that die faster
        // than folds cover them would otherwise fold back to back.
        let held_stale_due = crate::storage::tiered::held_release::stale_databases() > 0
            && last_held_release
                .is_none_or(|t| t.elapsed() >= crate::storage::tiered::held_release::spacing());
        let held = held_ledger + usize::from(held_stale_due);
        let awaiting = compactions + held;
        if awaiting == 0 {
            awaiting_since = None;
        } else if awaiting_since.is_none() {
            awaiting_since = Some(std::time::Instant::now());
        }
        let reclaim = reclaim_due(
            compactions,
            held,
            awaiting > prev_awaiting,
            awaiting_since.map_or(std::time::Duration::ZERO, |t| t.elapsed()),
            last_reclaim_rewrite.map_or(std::time::Duration::MAX, |t| t.elapsed()),
            percentage,
        );
        prev_awaiting = awaiting;
        let Some(trigger) = next_trigger(forced_pending, busy, current, base, percentage, min_size)
            .or_else(|| (!busy && reclaim).then_some(RewriteTrigger::ColdReclaim))
        else {
            continue;
        };

        match trigger {
            RewriteTrigger::Forced if forced_by_boot => info!(
                "aof-auto-rewrite: triggering the one boot-time BGREWRITEAOF so the AOF \
                 opens with its MOON.COLDCUT (moon#914; current={} bytes)",
                current
            ),
            RewriteTrigger::Forced => info!(
                "aof-auto-rewrite: triggering the {REQUESTED_REWRITE} (current={} bytes)",
                current
            ),
            RewriteTrigger::Growth => info!(
                "aof-auto-rewrite: triggering BGREWRITEAOF (current={} base={} \
                 growth>={}%, min_size={})",
                current, base, percentage, min_size
            ),
            RewriteTrigger::ColdReclaim => {
                last_reclaim_rewrite = Some(std::time::Instant::now());
                awaiting_since = None;
                info!(
                    "aof-auto-rewrite: triggering BGREWRITEAOF so {} compacted cold spill \
                     file(s) can be adopted and {} database(s)' held spill files released, \
                     freeing their dead-slot ledger (moon#1215, moon#1231)",
                    crate::storage::tiered::cold_reclaim::awaiting_fold(),
                    crate::storage::tiered::cold_reclaim::held_files_pressure()
                );
            }
        }
        let reply =
            crate::command::persistence::bgrewriteaof_start_sharded(pool, shard_databases.clone());
        let dispatched = !matches!(reply, Frame::Error(_));
        // moon#1289 (R1 finding 10): only a fold that was actually dispatched
        // counts as a held-release fold and arms the held-release spacing; a
        // failed dispatch retries after `FAILED_DISPATCH_COOLDOWN`, not a
        // whole spacing later.
        if note_held_release_fold(
            dispatched,
            trigger == RewriteTrigger::ColdReclaim && held_stale_due,
            &mut last_held_release,
            std::time::Instant::now(),
        ) {
            crate::storage::tiered::held_release::note_fold_requested();
        }
        match reply {
            Frame::Error(e) => {
                warn!(
                    "aof-auto-rewrite: dispatch failed ({}); retrying in {:?}",
                    String::from_utf8_lossy(&e),
                    failed_rewrite_cooldown()
                );
                failed_at = Some(std::time::Instant::now());
            }
            _ => {
                // Started. Wait for completion here (bounded) so the rebase
                // is deterministic even when the whole rewrite fits inside
                // one tick; the transition/shrink detection above is the
                // fallback for manual rewrites.
                let deadline = std::time::Instant::now() + REWRITE_WAIT_BOUND;
                while AOF_REWRITE_IN_PROGRESS.load(Ordering::SeqCst)
                    && std::time::Instant::now() < deadline
                {
                    std::thread::sleep(std::time::Duration::from_millis(100));
                }
                if AOF_REWRITE_IN_PROGRESS.load(Ordering::SeqCst) {
                    // Fail loud (moon#1158): no new rewrite can start while
                    // this one holds the flag, so the incr AOF grows until it
                    // finishes. A rewrite cannot be cancelled safely from
                    // here — its writers may be mid-commit — so report it.
                    error!(
                        "aof-auto-rewrite: the rewrite dispatched {:?} ago has not finished; \
                         no further rewrite can start until it does and the AOF keeps \
                         growing (current={} bytes). Check the AOF writer threads.",
                        REWRITE_WAIT_BOUND,
                        refresh_current_size()
                    );
                }
                record_base_size();
                saw_in_progress = false;
                let still_running = AOF_REWRITE_IN_PROGRESS.load(Ordering::SeqCst);
                if trigger == RewriteTrigger::Forced && !forced_by_boot && still_running {
                    // R2b round 3 F-E / round 4 F-E-DUP: a requested rewrite
                    // still running after the wait has no outcome yet; the
                    // tick that sees it end judges it (a failed one is
                    // dispatched again, an OK one is not repeated).
                    warn!(
                        "aof-auto-rewrite: the {REQUESTED_REWRITE} is still running after the \
                         monitor's wait; its outcome is checked when it ends"
                    );
                    forced_pending = false;
                    requested_outstanding = true;
                } else if trigger == RewriteTrigger::Forced {
                    let what = if forced_by_boot {
                        BOOT_REWRITE
                    } else {
                        REQUESTED_REWRITE
                    };
                    forced_pending = finish_forced_rewrite_of(
                        what,
                        still_running,
                        super::AOF_REWRITE_LAST_OK.load(Ordering::SeqCst),
                    );
                    forced_by_boot &= forced_pending;
                    if forced_pending {
                        failed_at = Some(std::time::Instant::now());
                    }
                }
            }
        }
    }
}

/// Wait before a failed requested rewrite is dispatched again. Shorter while
/// an AOF write fault refuses client writes (moon#1314): that rewrite is what
/// lets them in again, and the operator may have just freed the disk.
fn failed_rewrite_cooldown() -> std::time::Duration {
    if super::aof_write_fault_active() {
        std::time::Duration::from_secs(5)
    } else {
        FAILED_DISPATCH_COOLDOWN
    }
}

/// Resolve a forced (moon#914 (b)) rewrite after the monitor's bounded wait.
/// Returns whether it is still pending, i.e. must be dispatched again.
///
/// - Completed and OK: done. The AOF now opens with its cut.
/// - Completed and failed: still pending. The file on disk is the old,
///   cut-less one (the rewrite renames atomically, so a failure never
///   publishes a partial file); retry after the cooldown.
/// - Still running past the wait: not pending. Dispatching again would only
///   be refused as "already in progress", and the writer logs the outcome.
///   If that rewrite fails, the next boot detects the cut-less file again.
#[cfg(test)]
fn finish_forced_rewrite(still_running: bool, last_ok: bool) -> bool {
    finish_forced_rewrite_of(BOOT_REWRITE, still_running, last_ok)
}

/// The forced rewrite's name in the monitor's lines: the boot-time
/// moon#914 repair (its wording is what tests and operators grep for), or a
/// rewrite requested at runtime ([`request_rewrite`]).
const BOOT_REWRITE: &str = "boot-time moon#914 rewrite";
const REQUESTED_REWRITE: &str =
    "requested rewrite (replica sync / promotion rollback / AOF write error)";

/// [`finish_forced_rewrite`] for the forced rewrite named `what`.
fn finish_forced_rewrite_of(what: &str, still_running: bool, last_ok: bool) -> bool {
    if still_running {
        warn!(
            "aof-auto-rewrite: the {what} is still running after the monitor's wait; not \
             re-dispatching. If it fails, run BGREWRITEAOF (a boot-time moon#914 repair is \
             retried at the next boot)"
        );
        false
    } else if last_ok {
        info!(
            "aof-auto-rewrite: {what} complete; the AOF's new generation holds the whole \
             dataset and opens with its MOON.COLDCUT"
        );
        false
    } else {
        warn!(
            "aof-auto-rewrite: the {what} FAILED; the previous AOF generation stays. \
             Retrying in {:?}",
            failed_rewrite_cooldown()
        );
        true
    }
}

/// Settle a requested rewrite that outlived the monitor's wait
/// (`outstanding`, R2b round 4 F-E-DUP) once no rewrite is `in_progress`:
/// no other rewrite could start while it held the flag, so `last_ok` is its
/// outcome — or that of a rewrite that ran entirely between two ticks after
/// it, which also started after the request and serves it as well. Returns
/// whether the request must be dispatched again (it failed).
fn settle_outstanding(outstanding: &mut bool, in_progress: bool, last_ok: bool) -> bool {
    if !*outstanding || in_progress {
        return false;
    }
    *outstanding = false;
    if last_ok {
        info!("aof-auto-rewrite: the {REQUESTED_REWRITE} completed after the wait");
        false
    } else {
        warn!(
            "aof-auto-rewrite: the {REQUESTED_REWRITE} FAILED after the wait; dispatching it again"
        );
        true
    }
}

/// Account a held-release fold (moon#1289): when `held_release_fold` and
/// the rewrite was `dispatched`, arm the spacing at `now` and answer `true`
/// (the caller counts it). A failed dispatch changes nothing, so the next
/// attempt waits only the dispatch cooldown (R1 finding 10).
fn note_held_release_fold(
    dispatched: bool,
    held_release_fold: bool,
    last_held_release: &mut Option<std::time::Instant>,
    now: std::time::Instant,
) -> bool {
    if dispatched && held_release_fold {
        *last_held_release = Some(now);
        true
    } else {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::{
        RewriteTrigger, TICK, finish_forced_rewrite, next_trigger, note_held_release_fold,
        settle_outstanding, should_trigger, wait_for_tick,
    };

    /// R2b round 4 F-E-DUP: a requested rewrite that outlived the wait is
    /// judged once, by its own outcome when it ends — an OK one is not
    /// dispatched a second time, a failed one is.
    #[test]
    fn an_outstanding_requested_rewrite_is_settled_by_its_own_outcome() {
        let mut outstanding = true;
        assert!(
            !settle_outstanding(&mut outstanding, true, false),
            "still running"
        );
        assert!(outstanding);
        assert!(
            !settle_outstanding(&mut outstanding, false, true),
            "ended OK: served"
        );
        assert!(!outstanding);
        assert!(
            !settle_outstanding(&mut outstanding, false, false),
            "settled once"
        );
        let mut outstanding = true;
        assert!(
            settle_outstanding(&mut outstanding, false, false),
            "ended failed: again"
        );
        assert!(!outstanding);
    }

    /// R2b round 4 MON-SPIN: a request (an unpark) cuts an idle tick short,
    /// never a busy one — the monitor no longer spins while a rewrite runs.
    #[test]
    fn a_request_wakes_an_idle_monitor_but_not_a_busy_one() {
        std::thread::current().unpark();
        let t = std::time::Instant::now();
        wait_for_tick(false);
        assert!(t.elapsed() < TICK / 2, "an idle tick is cut short");
        std::thread::current().unpark();
        let t = std::time::Instant::now();
        wait_for_tick(true);
        assert!(t.elapsed() >= TICK, "a busy tick is slept whole");
    }

    /// R1 finding 10: a held-release fold whose dispatch failed is neither
    /// counted nor allowed to push the next held-release fold a whole
    /// spacing away; a dispatched one is both.
    #[test]
    fn only_a_dispatched_held_release_fold_counts_and_arms_the_spacing() {
        let now = std::time::Instant::now();
        let mut last = None;
        assert!(!note_held_release_fold(false, true, &mut last, now));
        assert_eq!(last, None, "a failed dispatch must not arm the spacing");
        assert!(!note_held_release_fold(true, false, &mut last, now));
        assert_eq!(
            last, None,
            "a fold for another reason is not a held release"
        );
        assert!(note_held_release_fold(true, true, &mut last, now));
        assert_eq!(last, Some(now));
    }

    /// moon#914 (b): a pending forced rewrite fires on the first idle tick
    /// even when growth rewrites are disabled or the AOF is under min_size.
    #[test]
    fn forced_rewrite_ignores_percentage_and_min_size() {
        assert_eq!(
            next_trigger(true, false, 10, 10, 0, u64::MAX),
            Some(RewriteTrigger::Forced)
        );
        assert_eq!(
            next_trigger(true, false, 0, 0, 100, 64 << 20),
            Some(RewriteTrigger::Forced)
        );
    }

    /// A forced rewrite still waits for a running rewrite / BGSAVE / cooldown.
    #[test]
    fn forced_rewrite_waits_while_busy() {
        assert_eq!(next_trigger(true, true, 10, 10, 0, 0), None);
        assert_eq!(next_trigger(false, true, u64::MAX, 1, 100, 0), None);
    }

    /// Without a forced rewrite the monitor is exactly the #433 predicate.
    #[test]
    fn unforced_trigger_is_the_growth_predicate() {
        assert_eq!(
            next_trigger(false, false, 2000, 1000, 100, 0),
            Some(RewriteTrigger::Growth)
        );
        assert_eq!(next_trigger(false, false, 1999, 1000, 100, 0), None);
        assert_eq!(next_trigger(false, false, u64::MAX, 1, 0, 0), None);
    }

    /// moon#1215 reclaim: a rewrite is due only with compactions waiting,
    /// automatic rewrites enabled, and the previous reclaim rewrite at least
    /// the minimum interval old.
    #[test]
    fn reclaim_rewrite_is_due_only_when_compactions_wait() {
        use super::{RECLAIM_REWRITE_MAX_DEFER, RECLAIM_REWRITE_MIN_INTERVAL, reclaim_due};
        use std::time::Duration;
        let spaced = RECLAIM_REWRITE_MIN_INTERVAL;
        let zero = Duration::ZERO;
        assert!(reclaim_due(1, 0, false, zero, spaced, 100), "settled");
        assert!(
            reclaim_due(3, 0, false, zero, Duration::MAX, 100),
            "never ran"
        );
        assert!(
            !reclaim_due(0, 0, false, zero, spaced, 100),
            "nothing waits"
        );
        assert!(
            !reclaim_due(1, 0, false, zero, spaced, 0),
            "automatic rewrites disabled"
        );
        assert!(
            !reclaim_due(1, 0, false, zero, spaced - Duration::from_millis(1), 100),
            "spaced out"
        );
        assert!(
            !reclaim_due(4, 0, true, zero, spaced, 100),
            "still compacting: wait for the burst to finish"
        );
        assert!(
            reclaim_due(4, 0, true, RECLAIM_REWRITE_MAX_DEFER, spaced, 100),
            "a load that never pauses still gets its fold"
        );
    }

    /// moon#1231 review: held spill files keeping the ledger over its
    /// threshold are released only by a committed fold, so they get one even
    /// with automatic rewrites disabled — still spaced and settled like any
    /// reclaim rewrite. Compactions alone still wait for a manual rewrite.
    #[test]
    fn held_files_pressure_gets_a_fold_even_with_rewrites_disabled() {
        use super::{RECLAIM_REWRITE_MIN_INTERVAL, reclaim_due};
        use std::time::Duration;
        let spaced = RECLAIM_REWRITE_MIN_INTERVAL;
        let zero = Duration::ZERO;
        assert!(reclaim_due(0, 1, false, zero, spaced, 0), "percentage 0");
        assert!(
            reclaim_due(2, 1, false, zero, spaced, 0),
            "with compactions too"
        );
        assert!(reclaim_due(0, 1, false, zero, spaced, 100));
        assert!(
            !reclaim_due(2, 0, false, zero, spaced, 0),
            "compactions only"
        );
        assert!(
            !reclaim_due(0, 1, false, zero, spaced - Duration::from_millis(1), 0),
            "still spaced out"
        );
        assert!(!reclaim_due(0, 1, true, zero, spaced, 0), "still settled");
    }

    /// Only a failed rewrite keeps the forced rewrite pending.
    #[test]
    fn forced_rewrite_stays_pending_only_after_a_failure() {
        assert!(!finish_forced_rewrite(false, true), "completed OK: done");
        assert!(finish_forced_rewrite(false, false), "failed: retry");
        assert!(
            !finish_forced_rewrite(true, false),
            "still running: a second dispatch would only be refused"
        );
    }

    #[test]
    fn percentage_zero_never_triggers() {
        assert!(!should_trigger(u64::MAX, 0, 0, 0));
        assert!(!should_trigger(1 << 30, 64, 0, 1024));
    }

    #[test]
    fn min_size_floor_holds() {
        // 100% growth but below the floor: no trigger.
        assert!(!should_trigger(1000, 500, 100, 4096));
        // At the floor: trigger.
        assert!(should_trigger(4096, 2048, 100, 4096));
    }

    #[test]
    fn growth_boundary_is_inclusive() {
        // base 1000, +100% => current 2000 triggers, 1999 does not.
        assert!(should_trigger(2000, 1000, 100, 0));
        assert!(!should_trigger(1999, 1000, 100, 0));
        // 50% threshold.
        assert!(should_trigger(1500, 1000, 50, 0));
        assert!(!should_trigger(1499, 1000, 50, 0));
    }

    #[test]
    fn zero_base_uses_one_like_redis() {
        // Never-rewritten AOF: any current >= min_size is astronomically
        // over any percentage of base=1.
        assert!(should_trigger(4096, 0, 100, 4096));
        assert!(!should_trigger(4095, 0, 100, 4096));
    }

    #[test]
    fn no_overflow_at_extremes() {
        assert!(should_trigger(u64::MAX, 1, 100, 0));
        assert!(!should_trigger(0, u64::MAX, 100, 0));
    }

    // ── #868: init() must seed the base from the compacted base file(s), not
    // the whole directory, or every restart ratchets the trigger up by the
    // uncompacted incr. These tests share the module statics, so they run
    // serialized under INIT_LOCK.

    use super::{AOF_BASE_SIZE, AOF_CURRENT_SIZE, init};
    use crate::persistence::aof_manifest::AofManifest;
    use std::path::Path;
    use std::sync::atomic::Ordering;

    static INIT_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());
    const APPENDFILENAME: &str = "appendonly.aof";

    fn write_bytes(path: &Path, n: usize) {
        std::fs::write(path, vec![b'x'; n]).expect("write fixture file");
    }

    fn base_size() -> u64 {
        AOF_BASE_SIZE.load(Ordering::Relaxed)
    }

    fn current_size() -> u64 {
        AOF_CURRENT_SIZE.load(Ordering::Relaxed)
    }

    /// The reported base must be the base file's size — not base + incr.
    #[test]
    fn init_seeds_base_from_manifest_base_file_not_directory_total() {
        let _g = INIT_LOCK.lock();
        let tmp = tempfile::tempdir().expect("tempdir");
        let m = AofManifest::initialize(tmp.path()).expect("initialize manifest");
        write_bytes(&m.base_path(), 100_000);
        write_bytes(&m.incr_path(), 60_000);

        init(tmp.path(), APPENDFILENAME);

        assert_eq!(base_size(), 100_000, "base must be the base RDB alone");
        assert!(
            current_size() >= 160_000,
            "current must still count base + incr (+ manifest), got {}",
            current_size()
        );
    }

    /// The user-visible bug: a restart with an unchanged dataset must not
    /// move the trigger point (issue: 16,280,244 -> 23,600,244 across one
    /// restart on the same directory).
    #[test]
    fn restart_does_not_ratchet_the_trigger_point() {
        let _g = INIT_LOCK.lock();
        let tmp = tempfile::tempdir().expect("tempdir");
        let m = AofManifest::initialize(tmp.path()).expect("initialize manifest");
        write_bytes(&m.base_path(), 100_000);
        init(tmp.path(), APPENDFILENAME);
        // Whatever the first boot seeds is the reference; the contamination
        // itself is asserted by `init_seeds_base_from_manifest_base_file…`.
        // This test is only about the bar moving between boots.
        let base_after_rewrite = base_size();

        // Incr grows to 45% of base: under the 100% trigger.
        write_bytes(&m.incr_path(), 45_000);
        let current = super::refresh_current_size();
        assert!(!should_trigger(current, base_size(), 100, 0));

        // "Restart": same directory, nothing compacted, nothing written.
        init(tmp.path(), APPENDFILENAME);

        assert_eq!(
            base_size(),
            base_after_rewrite,
            "restart moved the base (and therefore the trigger point)"
        );
        assert!(
            !should_trigger(current_size(), base_size(), 100, 0),
            "still under the threshold after restart"
        );
        // And the very next growth past 2x base fires — the bar did not move.
        write_bytes(&m.incr_path(), 100_000);
        assert!(should_trigger(
            super::refresh_current_size(),
            base_size(),
            100,
            0
        ));
    }

    /// Guard against "fixing" this by never firing: growth past the
    /// threshold, measured against the seeded base, still triggers.
    #[test]
    fn rewrite_still_fires_when_growth_crosses_threshold() {
        let _g = INIT_LOCK.lock();
        let tmp = tempfile::tempdir().expect("tempdir");
        let m = AofManifest::initialize(tmp.path()).expect("initialize manifest");
        write_bytes(&m.base_path(), 100_000);
        write_bytes(&m.incr_path(), 100_000);

        init(tmp.path(), APPENDFILENAME);

        assert!(should_trigger(current_size(), base_size(), 100, 0));
        // The min-size floor is still honoured.
        assert!(!should_trigger(current_size(), base_size(), 100, 1 << 30));
    }

    /// First boot: no manifest, no legacy file — nothing has been compacted,
    /// so base is 0 (Redis `max(base, 1)` fires at min_size).
    #[test]
    fn no_manifest_yet_seeds_zero() {
        let _g = INIT_LOCK.lock();
        let tmp = tempfile::tempdir().expect("tempdir");

        init(tmp.path(), APPENDFILENAME);

        assert_eq!(base_size(), 0);
        assert_eq!(current_size(), 0);
    }

    /// Manifest names a base file that is not on disk: contributes 0 rather
    /// than falling back to the directory total.
    #[test]
    fn manifest_naming_missing_base_file_seeds_zero_base() {
        let _g = INIT_LOCK.lock();
        let tmp = tempfile::tempdir().expect("tempdir");
        let m = AofManifest::initialize(tmp.path()).expect("initialize manifest");
        write_bytes(&m.incr_path(), 70_000);
        std::fs::remove_file(m.base_path()).expect("remove base");

        init(tmp.path(), APPENDFILENAME);

        assert_eq!(base_size(), 0);
        assert!(current_size() >= 70_000);
    }

    /// Legacy flat-file layout (tokio TopLevel writer): no manifest, one
    /// `appendonly.aof`. There is no separable base, so the whole file is
    /// the base — the same number recovery replayed.
    #[test]
    fn legacy_flat_file_is_its_own_base() {
        let _g = INIT_LOCK.lock();
        let tmp = tempfile::tempdir().expect("tempdir");
        write_bytes(&tmp.path().join(APPENDFILENAME), 5_000);

        init(tmp.path(), APPENDFILENAME);

        assert_eq!(base_size(), 5_000);
        assert_eq!(current_size(), 5_000);
    }

    /// PerShard layout: "the base" is the sum of every shard's base RDB at
    /// the manifest's committed seq. Incr files and the manifest are not
    /// base; an older generation left on disk is an orphan, not base.
    #[test]
    fn per_shard_layout_sums_every_shards_base() {
        let _g = INIT_LOCK.lock();
        let tmp = tempfile::tempdir().expect("tempdir");
        let m = AofManifest::initialize_multi(tmp.path(), 3).expect("initialize_multi");
        for (shard, n) in [(0u16, 100_000usize), (1, 200_000), (2, 300_000)] {
            write_bytes(&m.shard_base_path(shard), n);
            write_bytes(&m.shard_incr_path(shard), 50_000);
        }

        init(tmp.path(), APPENDFILENAME);

        assert_eq!(base_size(), 600_000);
        assert!(current_size() >= 750_000);
    }
}
