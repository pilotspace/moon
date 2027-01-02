//! Multi-shard FT.SEARCH KNN legs on the cooperative (yielding) path
//! (moon#1182).
//!
//! At `--shards 1` a dense-KNN FT.SEARCH captures an owned snapshot of the
//! index and `.await`s `SegmentHolder::search_mvcc_yielding`, which hands the
//! event loop back between chunks (the C5 task). At `--shards > 1` every shard
//! instead ran `search_local_filtered` synchronously: the coordinator's own
//! leg on its connection task, every remote leg inside `drain_spsc_shared` —
//! stopping that shard's tick, SPSC drain and local connections for the whole
//! search — so `ft_search_cooperative_yields_total` stayed 0 on every
//! multi-shard server.
//!
//! Both legs now go through the same capture + yielding search. The capture is
//! `capture_dense_knn_snapshot`, the one `ft_search_capture` makes at
//! `--shards 1`, with the scatter's own parameters (the query's field and
//! prefilter, unpaginated: each shard answers its top `k` and the coordinator
//! merges). `None` means a shape the snapshot does not cover — unknown index,
//! a non-default field, a dimension mismatch, a filter this index refuses — and the leg runs the
//! synchronous `search_local_filtered_with_text`, whose error frames those
//! cases need ([`KnnLeg::Done`]).
//!
//! moon#1238: the prefilter (`@f:{v}=>[KNN …]`) used to stop at the
//! coordinator — every leg captured with no filter, so the scatter answered an
//! unfiltered KNN. It now rides to every leg and is evaluated by the same
//! capture `--shards 1` uses, and a leg that cannot evaluate it answers an
//! error the merge returns instead of skipping (`merge_knn_hits`).
//!
//! moon#1239: the same held for `@field`, `LIMIT`, `RANGE`, `SESSION` and an
//! unfiltered leg's error. The field rides to every leg; the others apply to
//! the merged top `k`, where `--shards 1` applies them (`coordinator`).

use crate::protocol::Frame;
use crate::runtime::channel;
use crate::text::store::TextStore;
use crate::vector::filter::FilterExpr;
use crate::vector::segment::holder::{SearchSnapshot, SegmentHolder, ft_search_yield_budget};
use crate::vector::store::VectorStore;

#[cfg(feature = "runtime-monoio")]
use crate::runtime::MonoioSpawner as Spawner;
#[cfg(all(feature = "runtime-tokio", not(feature = "runtime-monoio")))]
use crate::runtime::TokioSpawner as Spawner;

/// This shard's leg of a multi-shard KNN, decided inside the shard-slice
/// borrow; after [`plan_knn_leg`] returns nothing borrows the store.
pub(crate) enum KnnLeg {
    /// The owned snapshot for the cooperative search ([`run_knn`] /
    /// [`spawn_knn_reply`]).
    Yield(Box<SearchSnapshot>),
    /// A shape the snapshot does not cover, already answered by the
    /// synchronous search: its reply (in practice an error frame).
    Done(Frame),
}

/// Plan this shard's KNN leg: capture the snapshot, or answer a shape the
/// capture does not cover synchronously. `filter` is the query's prefilter,
/// evaluated on this shard's payload index (and BM25 plane, for a declared
/// TEXT field) exactly as `--shards 1` evaluates it.
pub(crate) fn plan_knn_leg(
    store: &mut VectorStore,
    text_store: &TextStore,
    index_name: &[u8],
    query_blob: &[u8],
    k: usize,
    field_name: Option<&bytes::Bytes>,
    filter: Option<&FilterExpr>,
    as_of_lsn: u64,
    db_index: u8,
) -> KnnLeg {
    let snapshot = crate::command::vector_search::ft_search::dispatch::capture_dense_knn_snapshot(
        store,
        index_name,
        query_blob,
        k,
        field_name,
        filter,
        as_of_lsn,
        db_index,
        Some(text_store),
    );
    match snapshot {
        Some(snapshot) => KnnLeg::Yield(Box::new(snapshot)),
        None => KnnLeg::Done(
            crate::command::vector_search::ft_search::search_local_filtered_with_text(
                store,
                index_name,
                query_blob,
                k,
                filter,
                0,
                usize::MAX,
                field_name,
                as_of_lsn,
                db_index,
                Some(text_store),
            ),
        ),
    }
}

/// Run a captured KNN leg cooperatively and build its unpaginated reply —
/// the frame `search_local_filtered(.., None, 0, usize::MAX, None, ..)`
/// builds (C5's G-IDENTITY: the yielding search returns the synchronous
/// search's results).
///
/// Off-loop COLD→WARM reloads the capture submitted are awaited first
/// (parking only this task) and installed into the index (moon#1070), exactly
/// as the `--shards 1` handler does.
pub(crate) async fn run_knn(mut snapshot: Box<SearchSnapshot>) -> Frame {
    if snapshot.await_pending_reloads().await > 0 {
        crate::shard::slice::with_shard(|s| s.vector_store.install_completed_reloads());
    }
    let results =
        SegmentHolder::search_mvcc_yielding(&mut snapshot, ft_search_yield_budget()).await;
    crate::command::vector_search::build_search_response(
        &results,
        &snapshot.key_hash_to_key,
        0,
        usize::MAX,
    )
}

/// A remote shard's leg: run [`run_knn`] on a local task and send the reply
/// from there, so the SPSC drain that received the request returns at once.
pub(crate) fn spawn_knn_reply(
    snapshot: Box<SearchSnapshot>,
    reply_tx: channel::OneshotSender<Frame>,
) {
    <Spawner as crate::runtime::traits::RuntimeSpawn>::spawn_local(async move {
        let frame = run_knn(snapshot).await;
        let _ = reply_tx.send(frame);
    });
}

/// The `SESSION` step on the shard that owns `session_key`: which of `keys`
/// the session had not seen, now recorded in it.
pub(crate) fn claim_session(
    db_index: usize,
    session_key: &[u8],
    keys: &[bytes::Bytes],
    limit: usize,
    clock: &crate::storage::entry::CachedClock,
) -> Vec<bool> {
    let timestamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0);
    crate::shard::slice::with_shard_db(db_index, |db| {
        db.refresh_now_from_cache(clock);
        crate::command::vector_search::session::claim_unseen_keys(
            db,
            db_index,
            session_key,
            keys,
            limit,
            timestamp,
        )
    })
}

/// [`claim_session`] on the shard that owns `session_key`, from any shard.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn claim_session_on_owner(
    db_index: u8,
    session_key: bytes::Bytes,
    keys: Vec<bytes::Bytes>,
    limit: usize,
    my_shard: usize,
    num_shards: usize,
    dispatch_tx: &std::rc::Rc<
        std::cell::RefCell<Vec<ringbuf::HeapProd<crate::shard::dispatch::ShardMessage>>>,
    >,
    spsc_notifiers: &[std::sync::Arc<channel::Notify>],
    clock: &crate::storage::entry::CachedClock,
) -> Result<Vec<bool>, Frame> {
    let db_index = usize::from(db_index);
    let owner = crate::shard::dispatch::key_to_shard(&session_key, num_shards);
    if owner == my_shard {
        return Ok(claim_session(db_index, &session_key, &keys, limit, clock));
    }
    let (reply_tx, reply_rx) = channel::oneshot();
    let msg = crate::shard::dispatch::ShardMessage::SessionClaim(Box::new(
        crate::shard::dispatch::SessionClaimPayload {
            db_index,
            session_key,
            keys,
            limit,
            reply_tx,
        },
    ));
    let _ = crate::shard::coordinator::spsc_send(dispatch_tx, my_shard, owner, msg, spsc_notifiers)
        .await;
    reply_rx.recv().await.map_err(|_| {
        Frame::Error(bytes::Bytes::from_static(
            b"ERR shard reply channel closed during vector search session",
        ))
    })
}
