//! moon#1314: a failed AOF write must be visible, must stop new writes, and
//! must heal by itself.
//!
//! When an append fails (`ENOSPC`, `EFBIG`, `EDQUOT`, `EIO`) the stream may
//! end in a partial record, so its writer appends nothing more until a
//! rewrite opens a clean generation. Until this module existed nothing else
//! happened: under `everysec` every later write was still acknowledged, was
//! never logged, and `INFO` kept saying `aof_last_write_status:ok`.
//!
//! Now a failed writer counts itself here ([`WriteFault::set`]), from the
//! thread that saw the error. While any writer is counted:
//!
//! - write commands are refused with `-MISCONF` before they run
//!   (`shard::segment_stall`, the gate every dispatch path already asks);
//! - `aof_last_write_status` reads `err`;
//! - the auto-rewrite monitor runs a rewrite, and retries it while it fails.
//!   The keyspace holds every write the log is missing, so the committed
//!   rewrite is what makes the log whole again, and it clears the fault.
//!
//! redis does the same with its `aof_buf` retained in memory instead of a
//! rewrite (`writeCommandsDeniedByDiskError`).

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// AOF writers whose last append failed and that no rewrite has healed yet.
static FAULTED_WRITERS: AtomicUsize = AtomicUsize::new(0);

/// Whether any AOF writer cannot append. One relaxed load (hot path).
#[inline]
pub fn aof_write_fault_active() -> bool {
    #[cfg(test)]
    let active = FAULT_FOR_TEST.get();
    #[cfg(not(test))]
    let active = FAULTED_WRITERS.load(Ordering::Relaxed) != 0;
    active
}

/// One writer's share of [`FAULTED_WRITERS`].
#[derive(Debug, Default)]
pub(crate) struct WriteFault(AtomicBool);

impl WriteFault {
    #[cfg(test)]
    pub(crate) fn is_set(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }

    /// Count this writer as faulted and ask for the rewrite that heals it.
    pub(crate) fn set(&self) {
        if !self.0.swap(true, Ordering::AcqRel) {
            FAULTED_WRITERS.fetch_add(1, Ordering::AcqRel);
            super::auto_rewrite::request_rewrite();
        }
    }

    /// The writer appends to a clean generation again.
    pub(crate) fn clear(&self) {
        if self.0.swap(false, Ordering::AcqRel) {
            FAULTED_WRITERS.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

#[cfg(test)]
thread_local! {
    /// Unit tests share one process: a fault one of them stages for its own
    /// commands must not refuse another's writes.
    pub(crate) static FAULT_FOR_TEST: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

impl Drop for WriteFault {
    fn drop(&mut self) {
        self.clear();
    }
}
