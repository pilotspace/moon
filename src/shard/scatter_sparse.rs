//! Multi-shard FT.SEARCH with a SPARSE clause.
//!
//! Every shard answers the best documents of each stream from its own slice;
//! the coordinator ranks the whole (`ft_search::sparse_query`). The KNN-only
//! scatter used to take these queries and drop the SPARSE clause.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

use bytes::Bytes;
use ringbuf::HeapProd;

use crate::command::vector_search::ft_search::{
    SparseLeg, SparseQuery, build_reply, fuse, run_leg,
};
use crate::protocol::Frame;
use crate::runtime::channel;
use crate::shard::coordinator::spsc_send;
use crate::shard::dispatch::{ShardMessage, SparseSearchPayload};
use crate::storage::entry::CachedClock;

/// This shard's leg.
pub(crate) fn run_leg_here(
    q: &SparseQuery,
    as_of_lsn: u64,
    db_index: u8,
) -> Result<SparseLeg, Frame> {
    crate::shard::slice::with_shard(|s| {
        run_leg(
            &mut s.vector_store,
            Some(&s.text_store),
            q,
            as_of_lsn,
            db_index,
        )
    })
}

/// Run `q` on every shard and answer the fused page. Any leg's error is the
/// reply, never a page that misses that shard's documents.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn scatter_sparse_search(
    q: SparseQuery,
    as_of_lsn: u64,
    my_shard: usize,
    num_shards: usize,
    dispatch_tx: &Rc<RefCell<Vec<HeapProd<ShardMessage>>>>,
    spsc_notifiers: &[Arc<channel::Notify>],
    cached_clock: &CachedClock,
    db_index: u8,
) -> Frame {
    let q = Arc::new(q);
    let mut receivers = Vec::with_capacity(num_shards.saturating_sub(1));
    for shard_id in (0..num_shards).filter(|&s| s != my_shard) {
        let (reply_tx, reply_rx) = channel::oneshot();
        let msg = ShardMessage::SparseSearch(Box::new(SparseSearchPayload {
            query: Arc::clone(&q),
            as_of_lsn,
            db_index,
            reply_tx,
        }));
        let _ = spsc_send(dispatch_tx, my_shard, shard_id, msg, spsc_notifiers).await;
        receivers.push(reply_rx);
    }
    let mut legs = Vec::with_capacity(num_shards);
    legs.push(run_leg_here(&q, as_of_lsn, db_index));
    for rx in receivers {
        legs.push(rx.recv().await.unwrap_or_else(|_| {
            Err(Frame::Error(Bytes::from_static(
                b"ERR shard reply channel closed during sparse search",
            )))
        }));
    }
    let legs: Vec<SparseLeg> = match legs.into_iter().collect() {
        Ok(legs) => legs,
        Err(e) => return e,
    };

    let mut fused = fuse(legs, &q);
    if let Some(session_key) = q.session.as_ref().filter(|_| !fused.hits.is_empty()) {
        let keys = fused.hits.iter().map(|h| h.1.clone()).collect();
        let kept = crate::shard::vector_scatter::claim_session_on_owner(
            db_index,
            session_key.clone(),
            keys,
            usize::MAX,
            my_shard,
            num_shards,
            dispatch_tx,
            spsc_notifiers,
            cached_clock,
        )
        .await;
        let mut kept = match kept {
            Ok(kept) => kept.into_iter(),
            Err(e) => return e,
        };
        fused.hits.retain(|_| kept.next().unwrap_or(false));
    }
    build_reply(fused, &q)
}
