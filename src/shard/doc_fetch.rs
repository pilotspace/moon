//! Read many documents by key, wherever they live.
//!
//! `FT.SEARCH` finds keys on every shard but each hash is readable only on the
//! shard that owns it. This sends one batch per owning shard, so a page costs
//! at most one round trip per shard however many documents it holds.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

use bytes::Bytes;
use ringbuf::HeapProd;

use crate::protocol::Frame;
use crate::runtime::channel;
use crate::shard::coordinator::{recv_reply_bounded, run_local, spsc_send};
use crate::shard::dispatch::{ShardMessage, key_to_shard};
use crate::shard::shared_databases::ShardDatabases;
use crate::storage::entry::CachedClock;

/// Where the calling connection runs and how it reaches the other shards.
pub(crate) struct Reach<'a> {
    pub my_shard: usize,
    pub num_shards: usize,
    pub db_index: usize,
    pub shard_databases: &'a Arc<ShardDatabases>,
    pub dispatch_tx: &'a Rc<RefCell<Vec<HeapProd<ShardMessage>>>>,
    pub spsc_notifiers: &'a [Arc<channel::Notify>],
    pub cached_clock: &'a CachedClock,
}

/// Run the read `cmd <key> <rest>…` for every key and answer the replies in
/// `keys` order.
///
/// # Errors
/// The error frame when any shard gave no answer: a page silently missing one
/// shard's documents would look like a complete one.
pub(crate) async fn read_each(
    reach: &Reach<'_>,
    cmd: &'static [u8],
    keys: &[Bytes],
    rest: &[Frame],
) -> Result<Vec<Frame>, Frame> {
    let args = |key: &Bytes| {
        let mut a = Vec::with_capacity(1 + rest.len());
        a.push(Frame::BulkString(key.clone()));
        a.extend_from_slice(rest);
        a
    };
    let mut by_shard: Vec<Vec<usize>> = vec![Vec::new(); reach.num_shards];
    for (i, key) in keys.iter().enumerate() {
        by_shard[key_to_shard(key, reach.num_shards)].push(i);
    }
    let mut replies = vec![Frame::Null; keys.len()];

    let mut pending = Vec::new();
    for (shard, slots) in by_shard.iter().enumerate() {
        if shard == reach.my_shard || slots.is_empty() {
            continue;
        }
        let commands = slots
            .iter()
            .map(|&i| {
                let mut parts = vec![Frame::BulkString(Bytes::from_static(cmd))];
                parts.extend(args(&keys[i]));
                (keys[i].clone(), Frame::Array(parts.into()))
            })
            .collect();
        let (reply_tx, reply_rx) = channel::oneshot();
        let msg = ShardMessage::MultiExecute {
            db_index: reach.db_index,
            commands,
            reply_tx,
        };
        let _ = spsc_send(
            reach.dispatch_tx,
            reach.my_shard,
            shard,
            msg,
            reach.spsc_notifiers,
        )
        .await;
        pending.push((slots, reply_rx));
    }
    for &i in &by_shard[reach.my_shard] {
        replies[i] = run_local(
            reach.shard_databases,
            reach.db_index,
            reach.cached_clock,
            cmd,
            &args(&keys[i]),
        );
    }
    for (slots, reply_rx) in pending {
        match recv_reply_bounded(reply_rx).await {
            Ok(frames) if frames.len() == slots.len() => {
                for (&i, frame) in slots.iter().zip(frames) {
                    replies[i] = frame;
                }
            }
            _ => {
                return Err(Frame::Error(Bytes::from_static(
                    b"ERR cross-shard reply channel closed",
                )));
            }
        }
    }
    Ok(replies)
}
