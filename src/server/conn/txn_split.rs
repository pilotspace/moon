//! `MULTI`/`EXEC` bodies whose keys live on several shards.
//!
//! No shard can run such a body whole, so EXEC either refuses it or, by
//! default, runs it in parts: the commands of each shard form one body, in
//! queue order, and go through the same EXEC path as any other transaction.
//! No other client sees half of a part. The transaction as a whole is
//! not atomic: another client can see one part before the next has run, and a
//! crash can keep some commands and lose others. Within a shard it loses only
//! the last ones, because they are logged one by one.
//!
//! Client libraries wrap plain batches of writes in MULTI, and those need no
//! more than this. A body that does is still refused: one with WATCH, whose
//! check has to hold for every write; one with a script or a graph command;
//! and one with a command that does not, or may not, belong to a single shard.
//! Keys that share a `{tag}` always run as one transaction.

use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;

use super::shared::{TxnLocality, analyze_txn_locality};
use super::util::extract_command;
use crate::acl::keyspec::{KeyPositions, command_key_positions};
use crate::protocol::Frame;

/// Resolved once at startup from `--multi-exec-cross-shard`.
static SPLIT: AtomicBool = AtomicBool::new(true);

/// Apply `--multi-exec-cross-shard`. Call once, before shards spawn.
pub fn set_mode(mode: &str) -> Result<(), String> {
    SPLIT.store(parse_mode(mode)?, Ordering::Relaxed);
    Ok(())
}

fn parse_mode(mode: &str) -> Result<bool, String> {
    match mode {
        "split" => Ok(true),
        "refuse" => Ok(false),
        other => Err(format!(
            "--multi-exec-cross-shard must be split or refuse (got {other:?})"
        )),
    }
}

/// One part of a split body: the commands of one shard.
pub(crate) struct Part {
    /// Where each command stood in the body.
    slots: Vec<usize>,
    pub commands: Vec<Frame>,
}

/// Split `queue` by the shard that owns each command's keys, or `None` when it
/// has to be refused.
pub(crate) fn split(queue: &[Frame], watching: bool, num_shards: usize) -> Option<Vec<Part>> {
    if watching || !SPLIT.load(Ordering::Relaxed) || super::txn_script::queue_has_script(queue) {
        return None;
    }
    let mut parts: Vec<Option<Part>> = (0..num_shards).map(|_| None).collect();
    for (slot, frame) in queue.iter().enumerate() {
        let (cmd, args) = extract_command(frame)?;
        // `SORT ... GET p_*` also reads keys only its data names. They may be
        // on other shards, where the part would read them as missing.
        if matches!(
            command_key_positions(cmd, args),
            KeyPositions::AtPlusComputed(_)
        ) {
            return None;
        }
        let graph = cmd
            .get(..6)
            .is_some_and(|p| p.eq_ignore_ascii_case(b"GRAPH."));
        let TxnLocality::SingleShard(shard) =
            analyze_txn_locality(std::slice::from_ref(frame), num_shards)
        else {
            return None;
        };
        if graph {
            return None;
        }
        let part = parts.get_mut(shard)?.get_or_insert_with(|| Part {
            slots: Vec::new(),
            commands: Vec::new(),
        });
        part.slots.push(slot);
        part.commands.push(frame.clone());
    }
    Some(parts.into_iter().flatten().collect())
}

/// Put the reply of one part into the reply of the whole body. A part that
/// failed as a unit answers its error for each of its commands: the other
/// parts ran, so the client must be able to tell them apart.
pub(crate) fn place(part: &Part, reply: Option<Frame>, out: &mut [Frame]) {
    let mut set = |slot: usize, frame: Frame| {
        if let Some(cell) = out.get_mut(slot) {
            *cell = frame;
        }
    };
    match reply {
        Some(Frame::Array(replies)) if replies.len() == part.slots.len() => {
            for (&slot, frame) in part.slots.iter().zip(replies.iter()) {
                set(slot, frame.clone());
            }
        }
        other => {
            let error = match other {
                Some(e @ Frame::Error(_)) => e,
                _ => Frame::Error(Bytes::from_static(b"ERR transaction part gave no reply")),
            };
            for &slot in &part.slots {
                set(slot, error.clone());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shard::dispatch::key_to_shard;

    fn command(words: &[&str]) -> Frame {
        Frame::Array(
            words
                .iter()
                .map(|w| Frame::BulkString(Bytes::copy_from_slice(w.as_bytes())))
                .collect::<Vec<_>>()
                .into(),
        )
    }

    /// Two keys owned by different shards of four.
    fn two_keys() -> (String, String) {
        let a = "k0".to_owned();
        let b = (1..)
            .map(|i| format!("k{i}"))
            .find(|k| key_to_shard(k.as_bytes(), 4) != key_to_shard(a.as_bytes(), 4))
            .expect("another shard");
        (a, b)
    }

    #[test]
    fn parts_keep_queue_order_and_replies_go_back_to_their_slots() {
        let (a, b) = two_keys();
        let body = [
            command(&["SET", &a, "1"]),
            command(&["SET", &b, "1"]),
            command(&["INCR", &a]),
        ];
        let parts = split(&body, false, 4).expect("splits");
        assert_eq!(parts.len(), 2);
        let mut out = vec![Frame::Null; 3];
        for part in &parts {
            let first = part.slots[0];
            if first == 0 {
                assert_eq!(part.slots, [0, 2]);
                assert_eq!(part.commands, [body[0].clone(), body[2].clone()]);
                let replies = vec![Frame::Integer(10), Frame::Integer(12)];
                place(part, Some(Frame::Array(replies.into())), &mut out);
            } else {
                assert_eq!(part.slots, [1]);
                place(
                    part,
                    Some(Frame::Error(Bytes::from_static(b"ERR x"))),
                    &mut out,
                );
            }
        }
        assert_eq!(
            out,
            [
                Frame::Integer(10),
                Frame::Error(Bytes::from_static(b"ERR x")),
                Frame::Integer(12)
            ]
        );
    }

    #[test]
    fn bodies_that_need_more_than_a_batch_are_refused() {
        let (a, b) = two_keys();
        let (set_a, set_b) = (command(&["SET", &a, "1"]), command(&["SET", &b, "1"]));
        assert!(
            split(&[set_a.clone(), set_b.clone()], true, 4).is_none(),
            "WATCH"
        );
        for extra in [
            command(&["MSET", &a, "1", &b, "1"]),
            command(&["FLUSHALL"]),
            command(&["SELECT", "1"]),
            command(&["EVAL", "return 1", "1", &a]),
            command(&["GRAPH.QUERY", &a, "MATCH (n) RETURN n"]),
            command(&["SORT", &a, "BY", "nosort", "GET", "d_*", "STORE", &a]),
        ] {
            let body = [set_a.clone(), set_b.clone(), extra];
            assert!(split(&body, false, 4).is_none(), "{:?}", body[2]);
        }
    }

    #[test]
    fn the_setting_takes_two_values() {
        assert_eq!(parse_mode("split"), Ok(true));
        assert_eq!(parse_mode("refuse"), Ok(false));
        assert!(parse_mode("on").is_err());
    }
}
