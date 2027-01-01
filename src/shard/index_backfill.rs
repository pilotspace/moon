//! Index the documents that were there before their index.
//!
//! `FT.CREATE` covers every hash (or JSON document) its prefixes match, not only the ones written
//! afterwards. Agent libraries rely on it: Mem0 drops and re-creates its index
//! each time it opens, and would otherwise lose every stored memory from
//! search.
//!
//! The work is queued on the shard that owns the index and done in slices: a
//! first, longer one behind `FT.CREATE` itself, so a small collection is
//! complete before anyone can search or write to it, then
//! [`TICK_BUDGET`] per event-loop tick. Meanwhile writes index their own keys
//! as always, and `FT.INFO` reports `indexing`.
//!
//! The walk takes the cold-tier keys first, then the hot ones in hash order,
//! then whatever was spilled while it was busy with those: a cold key that is
//! read moves to the hot table, possibly to a part already walked.
//!
//! A key is read and indexed in one step, so a concurrent write is never
//! overwritten by an older value. A crash in between loses nothing: boot
//! recovery walks every key an index covers.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::time::{Duration, Instant};

use bytes::Bytes;

use crate::protocol::Frame;
use crate::shard::recovery_rescan::{Rescan, RescanKeys};
use crate::shard::slice::ShardSlice;
use crate::storage::entry::current_time_ms;

/// Length of the first slice.
const FIRST_BUDGET: Duration = Duration::from_millis(50);
/// Length of a slice on the 1 ms tick.
const TICK_BUDGET: Duration = Duration::from_micros(500);
/// Keys looked at per page of the hot walk.
const PAGE: usize = 64;

/// Where the next keys come from.
enum Source {
    Cold,
    /// The hot table in hash order, from this position.
    Hot(u64),
    /// Cold again: spilled during the hot walk.
    Spilled,
    Nowhere,
}

struct Job {
    index: Bytes,
    db_index: u8,
    started: bool,
    /// Listed keys, done up to `next`.
    keys: RescanKeys,
    next: usize,
    source: Source,
}

thread_local! {
    static JOBS: RefCell<VecDeque<Job>> = const { RefCell::new(VecDeque::new()) };
}

/// Queue the documents that index `index` of database `db_index` covers.
pub(crate) fn request(index: &Bytes, db_index: u8) {
    JOBS.with_borrow_mut(|jobs| {
        jobs.retain(|j| j.index != *index);
        jobs.push_back(Job {
            index: index.clone(),
            db_index,
            started: false,
            keys: RescanKeys::default(),
            next: 0,
            source: Source::Cold,
        });
    });
}

/// Whether this shard is still indexing older documents into `index`.
pub(crate) fn is_indexing(index: &[u8], db_index: u8) -> bool {
    JOBS.with_borrow(|jobs| {
        jobs.iter()
            .any(|j| j.index == index && j.db_index == db_index)
    })
}

/// Give every new walk its first slice, if there is one. Call right behind an
/// `FT.*` command on this shard, holding no database guard: what the walk
/// finishes here, no later write can meet half done. [`index_sync`] calls it
/// ahead of the next one too, for an index made inside a transaction.
///
/// [`index_sync`]: crate::shard::index_sync
pub(crate) fn first_slice(s: &mut ShardSlice) {
    if JOBS.with_borrow(|jobs| jobs.iter().any(|j| !j.started)) {
        advance(s, FIRST_BUDGET);
        // One long slice per walk, not one per command.
        JOBS.with_borrow_mut(|jobs| jobs.iter_mut().for_each(|j| j.started = true));
    }
}

/// One slice of background work. Answers whether any is left.
#[inline]
pub(crate) fn run_tick() -> bool {
    if JOBS.with_borrow(VecDeque::is_empty) {
        return false;
    }
    crate::shard::slice::with_shard(|s| advance(s, TICK_BUDGET))
}

/// Work on the queue for `budget`. Answers whether any work is left.
fn advance(s: &mut ShardSlice, budget: Duration) -> bool {
    let deadline = Instant::now() + budget;
    while let Some(mut job) = JOBS.with_borrow_mut(VecDeque::pop_front) {
        if !run(s, &mut job, deadline) {
            JOBS.with_borrow_mut(|jobs| jobs.push_front(job));
            return true;
        }
    }
    false
}

/// Continue `job` until it is done (`true`) or `deadline` passes. Indexes at
/// least one key, or lists one page, however late it is.
fn run(s: &mut ShardSlice, job: &mut Job, deadline: Instant) -> bool {
    let Some(prefixes) = prefixes_of(s, job) else {
        return true;
    };
    loop {
        while job.next < job.keys.len() {
            index_key(s, job);
            job.next += 1;
            if Instant::now() >= deadline {
                return false;
            }
        }
        if !list_more(s, job, &prefixes) {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
    }
}

/// The prefixes of the index a job fills; `None` once it is dropped.
fn prefixes_of(s: &ShardSlice, job: &Job) -> Option<Vec<Bytes>> {
    if usize::from(job.db_index) >= s.databases.db_count() {
        return None;
    }
    if let Some(idx) = s.vector_store.get_index_for_db(&job.index, job.db_index) {
        return Some(idx.meta.key_prefixes.clone());
    }
    s.text_store
        .get_index_for_db(&job.index, job.db_index)
        .map(|idx| idx.key_prefixes.clone())
}

/// Replace the finished list with the next one. `false` when there is none.
fn list_more(s: &ShardSlice, job: &mut Job, prefixes: &[Bytes]) -> bool {
    let covered = |key: &[u8]| prefixes.is_empty() || prefixes.iter().any(|p| key.starts_with(p));
    let db = s.databases.read(usize::from(job.db_index));
    let cold = || {
        db.cold_only_keys(current_time_ms())
            .filter(|key| covered(key))
            .cloned()
    };
    let (keys, source): (Vec<Bytes>, _) = match job.source {
        Source::Cold => (cold().collect(), Source::Hot(0)),
        Source::Hot(from) => {
            // Filter afterwards: a page is a bounded piece of the table, not a
            // search through all of it for the next key that matches.
            let (page, more) = db.data().hash_page(from, PAGE, |_, _| true);
            let resume = page.last().and_then(|(h, _)| h.checked_add(1));
            let keys = page
                .iter()
                .filter(|(_, key)| covered(key.as_bytes()))
                .map(|(_, key)| Bytes::copy_from_slice(key.as_bytes()))
                .collect();
            let source = match resume.filter(|_| more) {
                Some(h) => Source::Hot(h),
                None => Source::Spilled,
            };
            (keys, source)
        }
        Source::Spilled => (
            cold().filter(|key| !holds(s, &job.index, key)).collect(),
            Source::Nowhere,
        ),
        Source::Nowhere => return false,
    };
    job.keys = RescanKeys::of(&db, keys);
    job.next = 0;
    job.source = source;
    true
}

/// Whether the index already has a document for `key`.
fn holds(s: &ShardSlice, index: &[u8], key: &[u8]) -> bool {
    let hash = xxhash_rust::xxh64::xxh64(key, 0);
    s.vector_store
        .get_index(index)
        .is_some_and(|idx| idx.key_hash_to_key.get(&hash).is_some())
        || s.text_store
            .get_index(index)
            .is_some_and(|idx| idx.key_hash_to_doc_id.contains_key(&hash))
}

/// The vector field of `key` that a write since `FT.CREATE` already indexed.
/// Indexing it again would give the document a second row and leave a deleted
/// one behind. An index of several vector fields answers `None`: it does not
/// say which of them a document has.
fn current_vector(s: &ShardSlice, index: &[u8], key: &[u8]) -> Option<Bytes> {
    let idx = s.vector_store.get_index(index)?;
    let hash = xxhash_rust::xxh64::xxh64(key, 0);
    (idx.meta.vector_fields.len() <= 1 && idx.key_hash_to_global_id.contains_key(&hash))
        .then(|| idx.meta.source_field.clone())
}

/// Take `field` and its value out of `key field value …`.
fn drop_field(args: &mut Vec<Frame>, field: &[u8]) {
    let named = |f: &Frame| matches!(f, Frame::BulkString(b) if b.eq_ignore_ascii_case(field));
    let mut i = 1;
    while i + 1 < args.len() {
        if args.get(i).is_some_and(named) {
            args.drain(i..i + 2);
        } else {
            i += 2;
        }
    }
}

/// Index the next listed key as it is now.
fn index_key(s: &mut ShardSlice, job: &Job) {
    let now_ms = current_time_ms();
    let resolved = {
        let db = s.databases.read(usize::from(job.db_index));
        job.keys.resolve(&db, job.next..job.next + 1, now_ms).pop()
    };
    let key = job.keys.key(job.next);
    let Some(resolved) = resolved else {
        return;
    };
    match job.keys.read(key, resolved, now_ms) {
        Rescan::Document(document) => {
            let schema = s.text_store.json_schema(&job.index).cloned();
            let Some(fields) = document.fields(key, schema.as_deref()) else {
                return;
            };
            let mut args = fields.into_owned();
            if let Some(field) = current_vector(s, &job.index, key) {
                drop_field(&mut args, &field);
            }
            crate::shard::spsc_handler::index_hash_into(
                &mut s.vector_store,
                &mut s.text_store,
                key,
                &args,
                job.db_index,
                &job.index,
            );
        }
        Rescan::Absent => {}
        Rescan::Unreadable => tracing::warn!(
            "FT.CREATE {}: a document could not be read from the cold tier and is not indexed",
            String::from_utf8_lossy(&job.index)
        ),
    }
}
