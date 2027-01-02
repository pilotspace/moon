//! Write-path command handlers: WS.*, MQ.*, MULTI/EXEC/DISCARD, GRAPH.*.
//!
//! Each helper returns `true` if the command was consumed (caller should `continue`).

use bytes::Bytes;

use crate::command::mq::{
    ERR_MQ_UNKNOWN_SUB, parse_mq_subcommand, validate_mq_ack, validate_mq_create,
    validate_mq_dlqlen, validate_mq_pop, validate_mq_publish, validate_mq_push,
    validate_mq_trigger,
};
use crate::command::transaction::ERR_MULTI_TXN_CONFLICT;
use crate::command::workspace::{
    ERR_WS_ALREADY_BOUND, ERR_WS_NOT_FOUND, ERR_WS_UNKNOWN_SUB, parse_workspace_id_from_bytes,
    parse_ws_subcommand, validate_ws_auth, validate_ws_create, validate_ws_drop, validate_ws_info,
    validate_ws_list,
};
use crate::mq::is_mq_command;
use crate::protocol::Frame;
use crate::server::conn::core::{ConnectionContext, ConnectionState};
#[cfg(feature = "graph")]
use crate::server::conn::util::extract_bytes;
#[cfg(feature = "graph")]
use crate::workspace::strip_workspace_prefix_from_response;
use crate::workspace::{WorkspaceId, is_ws_command};

use super::execute_transaction_sharded;

/// Handle WS.* workspace commands. Returns `true` if consumed.
pub(super) async fn try_handle_ws_command(
    cmd: &[u8],
    cmd_args: &[Frame],
    conn: &mut ConnectionState,
    ctx: &ConnectionContext,
    responses: &mut Vec<Frame>,
) -> bool {
    if !is_ws_command(cmd) {
        return false;
    }
    let sub = match parse_ws_subcommand(cmd_args) {
        Ok(s) => s,
        Err(e) => {
            responses.push(e);
            return true;
        }
    };

    if sub.eq_ignore_ascii_case(b"CREATE") {
        match validate_ws_create(cmd_args) {
            Ok(ws_name) => {
                let ws_id = WorkspaceId::new_v7();
                let created_at = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as i64;
                let meta = crate::workspace::WorkspaceMetadata {
                    id: ws_id,
                    name: ws_name.clone(),
                    created_at,
                };
                {
                    let mut guard = ctx.shard_databases.workspace_registry();
                    let reg = guard.get_or_insert_with(|| {
                        Box::new(crate::workspace::WorkspaceRegistry::new())
                    });
                    reg.insert(ws_id, meta);
                }
                // WAL: WorkspaceCreate record (unframed, real type — K1a). The
                // registry is global, so its WAL stream is pinned to shard 0 —
                // one stream gives replay a total order over Create/Drop
                // regardless of which connection issued them. K1b: the payload
                // carries `created_at` so it survives a restart.
                let payload = crate::workspace::wal::encode_workspace_create(
                    ws_id.as_bytes(),
                    &ws_name,
                    created_at,
                );
                ctx.shard_databases.wal_append(
                    0,
                    crate::persistence::wal_v3::record::WalRecordType::WorkspaceCreate,
                    Bytes::from(payload),
                );
                responses.push(Frame::BulkString(Bytes::from(ws_id.to_string())));
            }
            Err(e) => responses.push(e),
        }
        return true;
    }

    if sub.eq_ignore_ascii_case(b"DROP") {
        match validate_ws_drop(cmd_args) {
            Ok(ws_id_raw) => match parse_workspace_id_from_bytes(&ws_id_raw) {
                Some(ws_id) => {
                    let removed = {
                        let mut guard = ctx.shard_databases.workspace_registry();
                        match guard.as_mut() {
                            Some(reg) => reg.remove(&ws_id).is_some(),
                            None => false,
                        }
                    };
                    if removed {
                        // WAL: WorkspaceDrop record (unframed, real type — K1a).
                        let payload =
                            crate::workspace::wal::encode_workspace_drop(ws_id.as_bytes());
                        ctx.shard_databases.wal_append(
                            0,
                            crate::persistence::wal_v3::record::WalRecordType::WorkspaceDrop,
                            Bytes::from(payload),
                        );
                        // Best-effort cleanup: delete all KV keys with ws
                        // prefix (WS-03). Unconditional slice path.
                        let prefix = format!("{{{}}}:", ws_id.as_hex());
                        // The {wsid} hash tag co-locates every workspace key on ONE shard —
                        // derive the owner shard from the prefix.
                        let cleanup_owner =
                            crate::shard::dispatch::key_to_shard(prefix.as_bytes(), ctx.num_shards);
                        // Unconditional slice path: ShardSlice is always initialized.
                        if cleanup_owner == ctx.shard_id {
                            // Owner is this shard — operate directly on the
                            // slice. Sweep EVERY logical db on this shard, not
                            // just db 0 — a workspace-bound connection can
                            // SELECT to any db before writing (WS AUTH and
                            // SELECT are orthogonal), so workspace keys can
                            // legitimately live outside db 0. A db-0-only
                            // sweep leaked those keys forever after WS DROP
                            // (found during the WS5b hardening sweep; see
                            // docs/guides/isolation.md). Cost note:
                            // synchronous O(keys × --databases) full scan on
                            // this shard's event-loop thread — see the fuller
                            // comment on the `WsDropCleanup` handler in
                            // src/shard/spsc_handler.rs.
                            crate::shard::slice::with_shard(|s| {
                                // L4: `with_all` takes every db's write guard
                                // ascending and holds them for the whole sweep
                                // — same all-or-nothing view the
                                // `&mut [Database]` walk had. Twin of the
                                // monoio sweep in `handler_monoio/write.rs`.
                                // moon#1228: the shared sweep captures each
                                // key for an armed BGSAVE first.
                                s.databases.with_all(|dbs| {
                                    crate::workspace::sweep_prefix(dbs, prefix.as_bytes())
                                });
                            });
                        } else {
                            // Foreign shard: hop via WsDropCleanup message.
                            let prefix_bytes = Bytes::from(prefix.into_bytes());
                            let (reply_tx, reply_rx) = crate::runtime::channel::oneshot();
                            let msg = crate::shard::dispatch::ShardMessage::WsDropCleanup {
                                prefix: prefix_bytes,
                                reply_tx,
                            };
                            let _ = crate::shard::coordinator::spsc_send(
                                &ctx.dispatch_tx,
                                ctx.shard_id,
                                cleanup_owner,
                                msg,
                                &ctx.spsc_notifiers,
                            )
                            .await;
                            match crate::shard::coordinator::recv_reply_bounded(reply_rx).await {
                                Ok(count) => {
                                    tracing::debug!(
                                        "WS.DROP cleanup: deleted {} keys on shard {}",
                                        count,
                                        cleanup_owner
                                    );
                                }
                                Err(_) => {
                                    tracing::warn!(
                                        "WS.DROP cleanup: reply channel closed for shard {}",
                                        cleanup_owner
                                    );
                                }
                            }
                        }
                        responses.push(Frame::SimpleString(Bytes::from_static(b"OK")));
                    } else {
                        responses.push(Frame::Error(Bytes::from_static(ERR_WS_NOT_FOUND)));
                    }
                }
                None => responses.push(Frame::Error(Bytes::from_static(
                    crate::command::workspace::ERR_WS_INVALID_ID,
                ))),
            },
            Err(e) => responses.push(e),
        }
        return true;
    }

    if sub.eq_ignore_ascii_case(b"LIST") {
        match validate_ws_list(cmd_args) {
            Ok(()) => {
                let guard = ctx.shard_databases.workspace_registry();
                let entries: Vec<Frame> = match guard.as_ref() {
                    Some(reg) => reg
                        .iter()
                        .map(|(id, meta)| {
                            Frame::Array(
                                vec![
                                    Frame::BulkString(Bytes::from(id.to_string())),
                                    Frame::BulkString(meta.name.clone()),
                                    Frame::Integer(meta.created_at),
                                ]
                                .into(),
                            )
                        })
                        .collect(),
                    None => vec![],
                };
                responses.push(Frame::Array(entries.into()));
            }
            Err(e) => responses.push(e),
        }
        return true;
    }

    if sub.eq_ignore_ascii_case(b"INFO") {
        match validate_ws_info(cmd_args) {
            Ok(ws_id_raw) => match parse_workspace_id_from_bytes(&ws_id_raw) {
                Some(ws_id) => {
                    let guard = ctx.shard_databases.workspace_registry();
                    let found = guard.as_ref().and_then(|reg| reg.get(&ws_id));
                    match found {
                        Some(meta) => {
                            responses.push(Frame::Array(
                                vec![
                                    Frame::BulkString(Bytes::from_static(b"id")),
                                    Frame::BulkString(Bytes::from(meta.id.to_string())),
                                    Frame::BulkString(Bytes::from_static(b"name")),
                                    Frame::BulkString(meta.name.clone()),
                                    Frame::BulkString(Bytes::from_static(b"created_at")),
                                    Frame::Integer(meta.created_at),
                                ]
                                .into(),
                            ));
                        }
                        None => responses.push(Frame::Error(Bytes::from_static(ERR_WS_NOT_FOUND))),
                    }
                }
                None => responses.push(Frame::Error(Bytes::from_static(
                    crate::command::workspace::ERR_WS_INVALID_ID,
                ))),
            },
            Err(e) => responses.push(e),
        }
        return true;
    }

    if sub.eq_ignore_ascii_case(b"AUTH") {
        match validate_ws_auth(cmd_args) {
            Ok(ws_id_raw) => {
                if conn.workspace_id.is_some() {
                    responses.push(Frame::Error(Bytes::from_static(ERR_WS_ALREADY_BOUND)));
                } else {
                    match parse_workspace_id_from_bytes(&ws_id_raw) {
                        Some(ws_id) => {
                            let found = {
                                let guard = ctx.shard_databases.workspace_registry();
                                guard
                                    .as_ref()
                                    .map_or(false, |reg| reg.get(&ws_id).is_some())
                            };
                            if found {
                                conn.workspace_id = Some(ws_id);
                                responses.push(Frame::SimpleString(Bytes::from_static(b"OK")));
                            } else {
                                responses.push(Frame::Error(Bytes::from_static(ERR_WS_NOT_FOUND)));
                            }
                        }
                        None => responses.push(Frame::Error(Bytes::from_static(
                            crate::command::workspace::ERR_WS_INVALID_ID,
                        ))),
                    }
                }
            }
            Err(e) => responses.push(e),
        }
        return true;
    }

    // Unknown WS subcommand
    responses.push(Frame::Error(Bytes::from_static(ERR_WS_UNKNOWN_SUB)));
    true
}

/// Build the workspace key-prefix bytes for MQ dispatch payloads.
///
/// Returns `"{ws_hex}:"` as `Bytes` when the connection is workspace-bound,
/// or `Bytes::new()` otherwise. Mirrors the prefix that `workspace_key()`
/// prepends to queue keys — passed to `MqCommandPayload.key_prefix` so the
/// owner shard can reconstruct effective keys without re-deriving them.
#[inline]
fn mq_key_prefix(workspace_id: Option<&crate::workspace::WorkspaceId>) -> bytes::Bytes {
    match workspace_id {
        None => bytes::Bytes::new(),
        Some(ws_id) => {
            let ws_hex = ws_id.as_hex();
            let mut buf = Vec::with_capacity(ws_hex.len() + 3); // '{' + hex + '}' + ':'
            buf.push(b'{');
            buf.extend_from_slice(ws_hex.as_bytes());
            buf.push(b'}');
            buf.push(b':');
            bytes::Bytes::from(buf)
        }
    }
}

/// moon#1250: the maxmemory / per-db-quota gate an MQ write that grows the
/// keyspace runs on this runtime's local leg — the generic write path's gate
/// (`handler_sharded` per-command arm), which MQ, intercepted before it,
/// bypassed. The cross-shard leg runs `spsc_eviction_gate` on the owner.
fn mq_write_gate(
    ctx: &ConnectionContext,
    db: &mut crate::storage::Database,
    db_index: usize,
) -> Result<(), Frame> {
    use crate::storage::eviction::{EvictionRun, evict_to_budget};
    let rt = ctx.runtime_config.read();
    let budget = ctx.shard_databases.elastic_budget(ctx.shard_id);
    // Plain-dropped victims are DELs on the AOF and the replica stream
    // (round-2b review MAJOR-3), as on the monoio gates — under ONE AOF
    // backpressure bound for the whole run (moon#1294).
    let mut aof_budget = crate::persistence::aof::AOF_REASON_DEL_BACKPRESSURE_BOUND;
    let mut report_eviction_del = |key: &[u8]| {
        crate::replication::reason_del::record_reason_del_conn(
            &ctx.repl_state,
            ctx.shard_id,
            ctx.num_shards,
            ctx.aof_pool.as_ref(),
            db_index,
            key,
            &mut aof_budget,
        );
    };
    if let Some(ref sender) = ctx.spill_sender {
        let mut fid = ctx.spill_file_id.get();
        let dir = ctx
            .disk_offload_dir
            .as_deref()
            .unwrap_or(std::path::Path::new("."));
        // moon#1290 N6: tier durably without an AOF (`shard::manifest_cell`).
        let res = crate::shard::manifest_cell::with_manifest(|manifest| {
            evict_to_budget(
                db,
                &rt,
                EvictionRun::async_spill(sender, dir, &mut fid, db_index, manifest)
                    .budget(budget)
                    .report(&mut report_eviction_del),
            )
        });
        ctx.spill_file_id.set(ctx.spill_file_id.get().max(fid));
        res?;
    } else {
        evict_to_budget(
            db,
            &rt,
            EvictionRun::plain()
                .budget(budget)
                .report(&mut report_eviction_del),
        )?;
    }
    crate::storage::db_quota::check_db_maxmemory_for_command(db, db_index, &rt, b"MQ")
}

/// Dispatch one MQ.* command to its owning shard via the SPSC hop.
///
/// If `owner == ctx.shard_id` (this shard owns the queue), executes
/// `execute_mq_on_owner` directly on the current thread (no channel round-
/// trip). Otherwise sends `ShardMessage::MqCommand` and awaits the reply.
///
/// Mirrors the GraphCommand precedent in `try_handle_graph_command`.
async fn mq_dispatch_to_owner(
    frame: &Frame,
    key_prefix: bytes::Bytes,
    owner: usize,
    db_index: usize,
    ctx: &ConnectionContext,
) -> Frame {
    let command_arc = std::sync::Arc::new(frame.clone());
    if owner == ctx.shard_id {
        // Self-shard: execute directly — no channel allocation needed.
        // moon#1250: with the write path's maxmemory / per-db-quota gate.
        crate::shard::mq_exec::execute_mq_on_owner(
            db_index,
            key_prefix,
            command_arc,
            &mut |db, idx| mq_write_gate(ctx, db, idx),
        )
    } else {
        // Foreign shard: send via SPSC and await the oneshot reply.
        let (reply_tx, reply_rx) = crate::runtime::channel::oneshot();
        let payload = crate::shard::dispatch::MqCommandPayload {
            db_index,
            key_prefix,
            command: command_arc,
            reply_tx,
        };
        let msg = crate::shard::dispatch::ShardMessage::MqCommand(Box::new(payload));
        let _ = crate::shard::coordinator::spsc_send(
            &ctx.dispatch_tx,
            ctx.shard_id,
            owner,
            msg,
            &ctx.spsc_notifiers,
        )
        .await;
        match crate::shard::coordinator::recv_reply_bounded(reply_rx).await {
            Ok(f) => f,
            Err(_) => Frame::Error(bytes::Bytes::from_static(
                b"ERR cross-shard MQ reply channel closed",
            )),
        }
    }
}

/// Handle MQ.* message queue commands. Returns `true` if consumed.
pub(super) async fn try_handle_mq_command(
    cmd: &[u8],
    cmd_args: &[Frame],
    frame: &Frame,
    conn: &mut ConnectionState,
    ctx: &ConnectionContext,
    responses: &mut Vec<Frame>,
) -> bool {
    if !is_mq_command(cmd) {
        return false;
    }
    let sub = match parse_mq_subcommand(cmd_args) {
        Ok(s) => s,
        Err(e) => {
            responses.push(e);
            return true;
        }
    };

    if sub.eq_ignore_ascii_case(b"CREATE") {
        match validate_mq_create(cmd_args) {
            Ok((queue_key, _max_delivery_count, _debounce_ms)) => {
                let effective_key =
                    crate::workspace::workspace_key(conn.workspace_id.as_ref(), &queue_key);
                // A durable queue lives on the shard that owns its key — the
                // stream, registry entry, trigger entry, and WAL records must
                // all target `owner`, not the connection's shard, or fresh
                // connections landing elsewhere (SO_REUSEPORT) can't see the
                // queue. Owner-routing via MqCommand hop.
                let owner = crate::shard::dispatch::key_to_shard(&effective_key, ctx.num_shards);
                // Unconditional slice path: owner-route via MqCommand hop (Wave B2).
                {
                    let key_prefix = mq_key_prefix(conn.workspace_id.as_ref());
                    let response =
                        mq_dispatch_to_owner(frame, key_prefix, owner, conn.selected_db, ctx).await;
                    responses.push(response);
                    return true;
                }
            }
            Err(e) => responses.push(e),
        }
        return true;
    }

    if sub.eq_ignore_ascii_case(b"PUSH") {
        match validate_mq_push(cmd_args) {
            Ok((queue_key, _fields)) => {
                let effective_key =
                    crate::workspace::workspace_key(conn.workspace_id.as_ref(), &queue_key);
                // Owner-shard targeting — see MQ CREATE above.
                let owner = crate::shard::dispatch::key_to_shard(&effective_key, ctx.num_shards);
                // Unconditional slice path: owner-route via MqCommand hop (Wave B2).
                {
                    let key_prefix = mq_key_prefix(conn.workspace_id.as_ref());
                    let response =
                        mq_dispatch_to_owner(frame, key_prefix, owner, conn.selected_db, ctx).await;
                    responses.push(response);
                    return true;
                }
            }
            Err(e) => responses.push(e),
        }
        return true;
    }

    if sub.eq_ignore_ascii_case(b"POP") {
        match validate_mq_pop(cmd_args) {
            Ok((queue_key, _count)) => {
                let effective_key =
                    crate::workspace::workspace_key(conn.workspace_id.as_ref(), &queue_key);
                // Owner-shard targeting — see MQ CREATE above.
                let owner = crate::shard::dispatch::key_to_shard(&effective_key, ctx.num_shards);
                // Unconditional slice path: owner-route via MqCommand hop (Wave B2).
                let response = {
                    let key_prefix = mq_key_prefix(conn.workspace_id.as_ref());
                    mq_dispatch_to_owner(frame, key_prefix, owner, conn.selected_db, ctx).await
                };
                responses.push(response);
            }
            Err(e) => responses.push(e),
        }
        return true;
    }

    if sub.eq_ignore_ascii_case(b"ACK") {
        match validate_mq_ack(cmd_args) {
            Ok((queue_key, _msg_ids)) => {
                let effective_key =
                    crate::workspace::workspace_key(conn.workspace_id.as_ref(), &queue_key);
                // Owner-shard targeting — see MQ CREATE above.
                let owner = crate::shard::dispatch::key_to_shard(&effective_key, ctx.num_shards);
                // Unconditional slice path: owner-route via MqCommand hop (Wave B2).
                {
                    let key_prefix = mq_key_prefix(conn.workspace_id.as_ref());
                    let response =
                        mq_dispatch_to_owner(frame, key_prefix, owner, conn.selected_db, ctx).await;
                    responses.push(response);
                    return true;
                }
            }
            Err(e) => responses.push(e),
        }
        return true;
    }

    if sub.eq_ignore_ascii_case(b"DLQLEN") {
        match validate_mq_dlqlen(cmd_args) {
            Ok(queue_key) => {
                let effective_key =
                    crate::workspace::workspace_key(conn.workspace_id.as_ref(), &queue_key);
                // Owner of the QUEUE key, not the dlq_key: POP creates the
                // DLQ stream in the same db as the queue it drains.
                let owner = crate::shard::dispatch::key_to_shard(&effective_key, ctx.num_shards);
                // Unconditional slice path: owner-route via MqCommand hop (Wave B2).
                {
                    let key_prefix = mq_key_prefix(conn.workspace_id.as_ref());
                    let response =
                        mq_dispatch_to_owner(frame, key_prefix, owner, conn.selected_db, ctx).await;
                    responses.push(response);
                    return true;
                }
            }
            Err(e) => responses.push(e),
        }
        return true;
    }

    if sub.eq_ignore_ascii_case(b"TRIGGER") {
        match validate_mq_trigger(cmd_args) {
            Ok((queue_key, _callback_cmd, _debounce_ms)) => {
                let effective_key =
                    crate::workspace::workspace_key(conn.workspace_id.as_ref(), &queue_key);
                // Owner's registry: its event-loop tick fires triggers
                // (timers.rs documents the home shard as authoritative).
                let owner = crate::shard::dispatch::key_to_shard(&effective_key, ctx.num_shards);
                // Unconditional slice path: owner-route via MqCommand hop (Wave B2).
                {
                    let key_prefix = mq_key_prefix(conn.workspace_id.as_ref());
                    let response =
                        mq_dispatch_to_owner(frame, key_prefix, owner, conn.selected_db, ctx).await;
                    responses.push(response);
                    return true;
                }
            }
            Err(e) => responses.push(e),
        }
        return true;
    }

    if sub.eq_ignore_ascii_case(b"PUBLISH") {
        match validate_mq_publish(cmd_args) {
            Ok((queue_key, fields)) => {
                let effective_key =
                    crate::workspace::workspace_key(conn.workspace_id.as_ref(), &queue_key);
                if let Some(ref mut txn) = conn.active_cross_txn {
                    txn.record_mq(effective_key, fields);
                    responses.push(Frame::SimpleString(Bytes::from_static(b"QUEUED")));
                } else {
                    responses.push(Frame::Error(Bytes::from_static(
                        b"ERR MQ PUBLISH requires an active transaction (use TXN BEGIN first)",
                    )));
                }
            }
            Err(e) => responses.push(e),
        }
        return true;
    }

    // Unknown MQ subcommand
    responses.push(Frame::Error(Bytes::from_static(ERR_MQ_UNKNOWN_SUB)));
    true
}

/// Handle MULTI/EXEC/DISCARD commands. Returns `true` if consumed.
///
/// `async` because EXEC now persists the transaction body to the shard AOF via
/// the same group-commit path as normal writes (previously this path logged
/// nothing, so every transactional write was lost on restart).
#[allow(clippy::too_many_arguments)]
pub(super) async fn try_handle_multi_exec(
    cmd: &[u8],
    args: &[Frame],
    conn: &mut ConnectionState,
    ctx: &ConnectionContext,
    responses: &mut Vec<Frame>,
    exec_publishes: &mut Vec<crate::shard::exec_publish::ExecPublish>,
    // moon#639: EXEC runs the queued connection-level intercepts itself, and
    // `SCRIPT LOAD` needs the shutdown token for its bounded shard fan-out.
    shutdown: &crate::runtime::cancel::CancellationToken,
    // moon#697: FUNCTION joined the connection-level intercepts. Its registry is
    // per-SHARD-THREAD — the `RefCell` is shared with that thread's SPSC drain
    // loop, which applies inbound fan-outs — so it travels down here rather than
    // being rebuilt: a fresh registry would be invisible to the fan-out that
    // makes FUNCTION LOAD server-wide.
    func_registry: &std::rc::Rc<std::cell::RefCell<Option<crate::scripting::FunctionRegistry>>>,
) -> bool {
    // --- WATCH / UNWATCH ---
    // Before the MULTI queueing step below, so `WATCH` inside MULTI is refused
    // rather than queued. Shared with the other production handler on purpose:
    // two copies of this arm is how the paths drifted in the first place.
    if crate::server::conn::watch::try_handle_watch_unwatch(cmd, args, conn, ctx, responses).await {
        return true;
    }

    // --- MULTI ---
    if cmd.eq_ignore_ascii_case(b"MULTI") {
        if conn.in_cross_txn() {
            responses.push(Frame::Error(Bytes::from_static(ERR_MULTI_TXN_CONFLICT)));
        } else if conn.in_multi {
            responses.push(Frame::Error(Bytes::from_static(
                b"ERR MULTI calls can not be nested",
            )));
        } else {
            conn.in_multi = true;
            conn.command_queue.clear();
            responses.push(Frame::SimpleString(Bytes::from_static(b"OK")));
        }
        return true;
    }

    // --- EXEC ---
    if cmd.eq_ignore_ascii_case(b"EXEC") {
        if !conn.in_multi {
            responses.push(Frame::Error(Bytes::from_static(b"ERR EXEC without MULTI")));
        } else {
            conn.in_multi = false;
            // A transaction poisoned at queue time executes NOTHING. Redis's
            // CLIENT_DIRTY_EXEC: the client was already told which command was
            // bad; EXEC's job is to make sure none of the others ran.
            if std::mem::take(&mut conn.multi_dirty) {
                conn.command_queue.clear();
                conn.watched_keys.clear();
                responses.push(crate::server::conn::shared::execabort_frame());
                return true;
            }
            // Taken, not borrowed: EXEC must clear its watches on BOTH the
            // committed and the aborted outcome, and a stale watch surviving
            // an abort is how a CAS retry loop livelocks.
            let watched = std::mem::take(&mut conn.watched_keys);
            // moon#1295: the body cannot wait once it runs; the large
            // collections it writes stream into a running save first.
            if crate::persistence::snapshot_cow::is_armed() {
                let queue = &conn.command_queue;
                crate::persistence::snapshot_cow::stream::wait_for_queued(conn.selected_db, queue)
                    .await;
            }
            // CLIENT TRACKING: the modes the body starts under. The intercept
            // pass applies any queued CLIENT TRACKING/CACHING before the body
            // is bookkept, so it is replayed from here.
            let tracking_before = conn.tracking_state.modes();
            // moon#894: a queued script runs INSIDE the body, wherever the
            // body runs. Resolve what it needs once, here, while the
            // connection is at hand: the caller's ACL identity (every inner
            // `redis.call` is authorized as this user, on whichever shard),
            // the shard's function registry, and the EVAL bodies published
            // server-wide first (moon#515) — the executor is synchronous and
            // cannot fan out itself. `None` for a body with no script.
            let txn_script_acl =
                if crate::server::conn::txn_script::queue_has_script(&conn.command_queue) {
                    crate::server::conn::txn_script::txn_script_prepass(
                        ctx,
                        shutdown,
                        &conn.command_queue,
                    )
                    .await;
                    crate::server::conn::core::ensure_function_registry(func_registry, ctx);
                    // A queued script tracks under the modes the body
                    // starts under (moon#1089). Known gap: a `CLIENT
                    // CACHING`/`TRACKING` queued BEFORE the script in the
                    // same body is not applied to it (redis applies it).
                    Some(
                        conn.script_acl(&ctx.acl_table)
                            .with_caller(tracking_before.script_caller(conn.client_id)),
                    )
                } else {
                    None
                };
            // The body runs on THIS shard with no per-key routing, so a
            // foreign-owned key would be silently misplaced. Classify locality:
            //  - CrossShard: genuinely spans shards — a shared-nothing engine
            //    can't commit it atomically. Run it shard by shard when it is a
            //    plain batch, else reject with CROSSSLOT (see `txn_split`).
            //  - SingleShard(other): every key is owned by ONE remote shard —
            //    Phase B routes the whole body there for atomic execution + AOF
            //    on the owner (instead of the Phase-A CROSSSLOT rejection).
            //  - Keyless / SingleShard(self): fall through to local execution.
            if ctx.num_shards > 1 {
                match crate::server::conn::shared::merge_locality(
                    crate::server::conn::shared::analyze_txn_locality(
                        &conn.command_queue,
                        ctx.num_shards,
                    ),
                    // A watched key owned by another shard cannot be validated
                    // where the body commits — refuse rather than fabricate a
                    // conflict the client can never clear.
                    crate::server::conn::shared::analyze_watch_locality(&watched, ctx.num_shards),
                ) {
                    crate::server::conn::shared::TxnLocality::SingleShard(s)
                        if s != ctx.shard_id =>
                    {
                        let commands: Vec<Frame> = conn.command_queue.to_vec();
                        conn.command_queue.clear();
                        // moon#639: the owner shard leaves a placeholder for
                        // every queued connection-level intercept; we fill them
                        // when the reply comes back. Cloned only when the body
                        // actually contains one.
                        let queued_for_intercepts =
                            crate::server::conn::shared::txn_intercept_snapshot(&commands);
                        // Keep a copy of the body for CLIENT TRACKING
                        // invalidation ONLY when tracking is active — the routed
                        // reply carries results, not the command frames, and the
                        // owner does not invalidate (the tracking table is
                        // process-global; invalidation is issued originating-side).
                        // A body holding an intercept is already copied above,
                        // and a queued CLIENT TRACKING on can make tracking
                        // active only once that copy is filled, so it is reused.
                        let tracking_cmds = (crate::tracking::tracking_active()
                            && queued_for_intercepts.is_empty())
                        .then(|| commands.clone());
                        let reply = crate::shard::coordinator::execute_txn_on_owner(
                            s,
                            ctx.shard_id,
                            conn.selected_db,
                            commands,
                            conn.protocol_version,
                            // The CAS check runs where the body runs.
                            watched.clone(),
                            // moon#894: the owner runs any queued script as
                            // THIS connection's user.
                            txn_script_acl.clone(),
                            &ctx.dispatch_tx,
                            &ctx.spsc_notifiers,
                        )
                        .await;
                        match reply {
                            Some(r) => {
                                if r.append_lost {
                                    exec_publishes.clear();
                                    responses.push(Frame::Error(Bytes::from_static(
                                        crate::shard::spsc_handler::AOF_APPEND_LOST_ERR,
                                    )));
                                    return true;
                                }
                                // appendfsync=always: confirm the owner's queued
                                // appends are on disk before acking (H1-BARRIER
                                // parity for normal cross-shard writes). No-op
                                // under everysec/no.
                                if r.wrote {
                                    if let Some(ref pool) = ctx.aof_pool {
                                        if let Err(ack) = pool.fsync_barrier(s).await {
                                            exec_publishes.clear();
                                            // moon#1272: backlog is not a failed fsync.
                                            responses.push(
                                                crate::persistence::aof::barrier_refusal_frame(ack),
                                            );
                                            return true;
                                        }
                                    }
                                }
                                // Adopt the owner's deferred PUBLISH fan-out; the
                                // caller's post-EXEC loop patches placeholders +
                                // scatters from this (originating) shard.
                                exec_publishes.extend(r.exec_publishes);
                                // c10k E2: the owner flushed only ITS slice.
                                // Broadcast to the rest from here and patch the
                                // result on a failed leg (same contract as the
                                // monoio handler).
                                let mut routed_result = r.result;
                                // moon#639: fill the owner's placeholders here,
                                // where the connection lives.
                                super::txn_intercepts::fill_txn_intercept_slots(
                                    &mut routed_result,
                                    &queued_for_intercepts,
                                    conn,
                                    ctx,
                                    shutdown,
                                    responses.len(),
                                    func_registry,
                                )
                                .await;
                                // CLIENT TRACKING: invalidate every key written by
                                // the routed body and register every key it read,
                                // same as the local EXEC path (which the early
                                // return would otherwise skip). After the fill,
                                // as there: the queued CLIENT replies are real.
                                if crate::tracking::tracking_active() {
                                    if let Frame::Array(ref txn_results) = routed_result {
                                        crate::tracking::invalidation::after_transaction(
                                            &ctx.tracking_table,
                                            tracking_cmds
                                                .as_deref()
                                                .unwrap_or(&queued_for_intercepts),
                                            txn_results,
                                            conn.client_id,
                                            tracking_before,
                                            conn.tracking_state.enabled,
                                        );
                                    }
                                }
                                crate::shard::coordinator::broadcast_txn_flushes(
                                    &mut routed_result,
                                    &r.exec_flushes,
                                    // Sender is THIS connection's shard; the
                                    // owner `s` ran the body and is the leg
                                    // already flushed (moon#705).
                                    ctx.shard_id,
                                    s,
                                    ctx.num_shards,
                                    &ctx.dispatch_tx,
                                    &ctx.spsc_notifiers,
                                    ctx.aof_pool.as_ref(), // moon#1322
                                )
                                .await;
                                // moon#1264: a FLUSHALL in the body saves.
                                crate::server::conn::flush_save::after_txn(&r.exec_flushes, ctx)
                                    .await;
                                responses.push(routed_result);
                            }
                            None => {
                                responses.push(Frame::Error(Bytes::from_static(
                                    b"CROSSSLOT MULTI/EXEC owner shard unavailable; retry",
                                )));
                            }
                        }
                        return true;
                    }
                    crate::server::conn::shared::TxnLocality::CrossShard => {
                        let queue = std::mem::take(&mut conn.command_queue);
                        if let Some(parts) = crate::server::conn::txn_split::split(
                            &queue,
                            !watched.is_empty(),
                            ctx.num_shards,
                        ) {
                            let mut replies = vec![Frame::Null; queue.len()];
                            for mut part in parts {
                                // Each part is an EXEC of its own, all its keys
                                // on one shard, so this recurses once.
                                conn.command_queue = std::mem::take(&mut part.commands);
                                conn.in_multi = true;
                                let mut reply = Vec::with_capacity(1);
                                Box::pin(try_handle_multi_exec(
                                    b"EXEC",
                                    &[],
                                    conn,
                                    ctx,
                                    &mut reply,
                                    exec_publishes,
                                    shutdown,
                                    func_registry,
                                ))
                                .await;
                                crate::server::conn::txn_split::place(
                                    &part,
                                    reply.pop(),
                                    &mut replies,
                                );
                            }
                            responses.push(Frame::Array(replies.into()));
                            return true;
                        }
                        responses.push(Frame::Error(Bytes::from_static(
                            b"CROSSSLOT Keys in MULTI/EXEC don't hash to the same shard",
                        )));
                        return true;
                    }
                    _ => {}
                }
            }
            // c10k E2: a queued FLUSHDB/FLUSHALL clears only this shard.
            let mut exec_flushes: Vec<(usize, Frame, usize)> = Vec::new();
            // moon#606: keys the body wrote that a blocked client may be on.
            let mut exec_wakes: Vec<(usize, bytes::Bytes)> = Vec::new();
            let txn_scripting =
                txn_script_acl
                    .as_ref()
                    .map(|acl| crate::server::conn::txn_script::TxnScripting {
                        lua: &ctx.lua,
                        script_cache: &ctx.script_cache,
                        functions: func_registry,
                        script_acl: acl,
                        num_shards: ctx.num_shards,
                    });
            let (mut result, aof_entries, graph_records) = execute_transaction_sharded(
                &ctx.shard_databases,
                ctx.shard_id,
                &conn.command_queue,
                conn.selected_db,
                conn.protocol_version,
                &ctx.cached_clock,
                exec_publishes,
                &mut exec_flushes,
                &mut exec_wakes,
                ctx.blocking_registry.borrow().has_any_waiters(),
                &watched,
                txn_scripting.as_ref(),
            );
            // #455: read in the executor's no-await stretch — see the monoio
            // EXEC path.
            let fold_stamp = ctx
                .aof_pool
                .as_ref()
                .map_or(crate::persistence::aof::AppendStamp::INITIAL, |pool| {
                    pool.fold_stamp(ctx.shard_id)
                });
            // moon#1084: log the body in the SAME synchronous stretch as the
            // executor that just applied it, and only then await anything —
            // the same order as the monoio handler (see its comment). The
            // intercept fill below awaits (a queued `WAIT` parks for its
            // timeout, `SCRIPT`/`FUNCTION` fan out), and a write another
            // client applied during that await used to be logged BEFORE this
            // body, so replay applied the two in the wrong order.
            //
            // task #52: flush the graph-leg wal-v3 records collected by the
            // txn executor. Replication is monoio-only by design (see
            // `handler_monoio::write`'s EXEC handling) — this tokio/sharded
            // caller has no replication plane to fan out to, so it only
            // needs the local durability leg.
            #[cfg(feature = "graph")]
            for (_entry_db, record) in graph_records {
                ctx.shard_databases.wal_append(
                    ctx.shard_id,
                    crate::persistence::wal_v3::record::WalRecordType::Command,
                    bytes::Bytes::from(record),
                );
            }
            #[cfg(not(feature = "graph"))]
            let _ = graph_records;
            // DURABILITY: append every successful write in the body to THIS
            // shard's AOF via the same group-commit path as normal writes, then
            // issue ONE fsync barrier under appendfsync=always before acking.
            // All keys are local here (Phase A rejected foreign-owned bodies),
            // so ctx.shard_id is the correct AOF target. The enqueue does not
            // suspend unless the writer channel is full; only the barrier waits.
            let persisted =
                crate::server::conn::shared::persist_txn_aof(ctx, aof_entries, false, fold_stamp)
                    .await;
            // moon#606: raise the wakes the body recorded. A producer queued
            // inside MULTI reaches none of the live write path's hooks, so
            // without this a `MULTI ; LPUSH k v ; EXEC` left a client blocked
            // on `k` asleep until its own timeout.
            //
            // moon#1056: raised AFTER the body is in the AOF (above). A waiter
            // served here has its pop logged by this shard as it pops, so an
            // earlier wake would put the pop ahead of the push that fed it.
            // Raised whether or not persisting failed: the elements are in
            // the keyspace either way (an EXEC that cannot be persisted is
            // reported as an error, not rolled back), so a waiter left asleep
            // would answer null for a key that demonstrably has data.
            crate::blocking::wakeup::wake_recorded(&ctx.blocking_registry, exec_wakes.drain(..));
            if let Err(refusal) = persisted {
                conn.command_queue.clear();
                // Durability could not be guaranteed: report the error and
                // suppress any queued PUBLISH fan-out — the client sees EXEC
                // fail, so it must not observe the txn's pub/sub side effects.
                // Its queued intercepts do not run either, exactly as on the
                // owner-routed path above when the owner's append is lost.
                exec_publishes.clear();
                // moon#1272: writer backlog (`AOF_BACKLOG_ERR`) is told apart
                // from a write/fsync failure (`AOF_FSYNC_ERR`).
                responses.push(Frame::Error(Bytes::from_static(refusal)));
                return true;
            }
            // moon#639: fill the slots the executor left for connection-level
            // intercepts.
            {
                let queued_for_intercepts =
                    crate::server::conn::shared::txn_intercept_snapshot(&conn.command_queue);
                let switch_index = responses.len();
                super::txn_intercepts::fill_txn_intercept_slots(
                    &mut result,
                    &queued_for_intercepts,
                    conn,
                    ctx,
                    shutdown,
                    switch_index,
                    func_registry,
                )
                .await;
            }
            // CLIENT TRACKING: invalidate keys written inside the txn and
            // register keys it read, same as the normal paths (EXEC previously
            // bypassed both). Gated on tracking_active(); must run before
            // command_queue is cleared.
            if crate::tracking::tracking_active() {
                if let Frame::Array(ref txn_results) = result {
                    crate::tracking::invalidation::after_transaction(
                        &ctx.tracking_table,
                        &conn.command_queue,
                        txn_results,
                        conn.client_id,
                        tracking_before,
                        conn.tracking_state.enabled,
                    );
                }
            }
            conn.command_queue.clear();
            // c10k E2: broadcast the body's flushes to the other shards and
            // patch the result on a failed leg, so a `+OK` for a flush inside
            // a transaction can be trusted (same contract as the live path).
            crate::shard::coordinator::broadcast_txn_flushes(
                &mut result,
                &exec_flushes,
                ctx.shard_id,
                // Local EXEC: the body ran on this connection's own shard.
                ctx.shard_id,
                ctx.num_shards,
                &ctx.dispatch_tx,
                &ctx.spsc_notifiers,
                ctx.aof_pool.as_ref(), // moon#1322
            )
            .await;
            // moon#1264: with save points, a FLUSHALL in the body saves the
            // flushed dataset before EXEC replies, as redis does.
            crate::server::conn::flush_save::after_txn(&exec_flushes, ctx).await;
            responses.push(result);
        }
        return true;
    }

    // --- DISCARD ---
    if cmd.eq_ignore_ascii_case(b"DISCARD") {
        if !conn.in_multi {
            responses.push(Frame::Error(Bytes::from_static(
                b"ERR DISCARD without MULTI",
            )));
        } else {
            conn.in_multi = false;
            conn.command_queue.clear();
            // DISCARD must clear the poison too, or the NEXT transaction on
            // this connection aborts for a fault that was never its own.
            conn.multi_dirty = false;
            conn.watched_keys.clear();
            responses.push(Frame::SimpleString(Bytes::from_static(b"OK")));
        }
        return true;
    }

    false
}

/// Handle GRAPH.* graph commands. Returns `true` if consumed.
#[cfg(feature = "graph")]
pub(super) async fn try_handle_graph_command(
    cmd: &[u8],
    cmd_args: &[Frame],
    frame: &Frame,
    conn: &mut ConnectionState,
    ctx: &ConnectionContext,
    responses: &mut Vec<Frame>,
) -> bool {
    if cmd.len() <= 6 || !cmd[..6].eq_ignore_ascii_case(b"GRAPH.") {
        return false;
    }
    // Multi-shard: a graph lives on the shard that owns its NAME (same xxh64
    // + {tag} hashing as key routing). The per-shard graph store is
    // thread-local once ShardSlice is initialized, so non-owner commands MUST
    // hop via ShardMessage::GraphCommand — the shard-side handler dispatches
    // on its own store and drains graph WAL records locally.
    // GRAPH.LIST has no name argument: scatter to EVERY shard and union the
    // names (a local-only answer listed roughly 1/N of the graphs).
    if ctx.num_shards > 1 && cmd.eq_ignore_ascii_case(b"GRAPH.LIST") {
        let mut receivers = Vec::with_capacity(ctx.num_shards - 1);
        for target in 0..ctx.num_shards {
            if target == ctx.shard_id {
                continue;
            }
            let (reply_tx, reply_rx) = crate::runtime::channel::oneshot();
            let msg = crate::shard::dispatch::ShardMessage::GraphCommand {
                command: std::sync::Arc::new(frame.clone()),
                reply_tx,
            };
            let _ = crate::shard::coordinator::spsc_send(
                &ctx.dispatch_tx,
                ctx.shard_id,
                target,
                msg,
                &ctx.spsc_notifiers,
            )
            .await;
            receivers.push(reply_rx);
        }
        let mut remotes = Vec::with_capacity(receivers.len());
        for rx in receivers {
            if let Ok(f) = crate::shard::coordinator::recv_reply_bounded(rx).await {
                remotes.push(f);
            }
        }
        let local = crate::shard::slice::with_shard(|s| {
            crate::command::graph::dispatch_graph_read(&s.graph_store, cmd, cmd_args, None)
        });
        responses.push(crate::command::graph::merge_graph_list_responses(
            local, &remotes,
        ));
        return true;
    }
    if ctx.num_shards > 1 && !cmd.eq_ignore_ascii_case(b"GRAPH.LIST") {
        if let Some(name) = cmd_args.first().and_then(extract_bytes) {
            let owner = crate::shard::dispatch::graph_to_shard(&name, ctx.num_shards);
            if owner != ctx.shard_id {
                // Cypher WRITE queries inside a cross-store TXN cannot ship
                // their undo intents back across the hop — reject like the
                // other two-domain TXN cases (MOVE, COPY ... DB).
                if conn.in_cross_txn()
                    && cmd.eq_ignore_ascii_case(b"GRAPH.QUERY")
                    && crate::command::graph::is_cypher_write_query(cmd_args)
                {
                    // #499: poison the txn so COMMIT cannot report OK.
                    conn.mark_cross_txn_rejected(cmd);
                    responses.push(Frame::Error(bytes::Bytes::from_static(
                        crate::command::transaction::ERR_TXN_CROSS_SHARD,
                    )));
                    return true;
                }
                let (reply_tx, reply_rx) = crate::runtime::channel::oneshot();
                let msg = crate::shard::dispatch::ShardMessage::GraphCommand {
                    command: std::sync::Arc::new(frame.clone()),
                    reply_tx,
                };
                let _ = crate::shard::coordinator::spsc_send(
                    &ctx.dispatch_tx,
                    ctx.shard_id,
                    owner,
                    msg,
                    &ctx.spsc_notifiers,
                )
                .await;
                let mut response =
                    match crate::shard::coordinator::recv_reply_bounded(reply_rx).await {
                        Ok(f) => f,
                        Err(_) => Frame::Error(bytes::Bytes::from_static(
                            b"ERR cross-shard reply channel closed",
                        )),
                    };
                // Phase 166: explicit ADDNODE/ADDEDGE intents are captured
                // from the routed RESPONSE id, exactly like the local path;
                // the abort path routes the rollback back to the owner.
                if let Some(txn) = conn.active_cross_txn.as_mut() {
                    let is_node = cmd.eq_ignore_ascii_case(b"GRAPH.ADDNODE");
                    let is_edge = cmd.eq_ignore_ascii_case(b"GRAPH.ADDEDGE");
                    if is_node || is_edge {
                        if let Frame::Integer(id) = &response {
                            txn.record_graph(*id as u64, is_node, name.clone());
                        }
                    }
                }
                if let Some(ws_id) = conn.workspace_id.as_ref() {
                    strip_workspace_prefix_from_response(ws_id, cmd, &mut response);
                }
                responses.push(response);
                return true;
            }
        }
    }
    let is_write = crate::command::graph::is_graph_write_cmd(cmd)
        || (cmd.eq_ignore_ascii_case(b"GRAPH.QUERY")
            && crate::command::graph::is_cypher_write_query(cmd_args));
    // Unconditional slice path: ShardSlice is always initialized.
    let (response, wal_records, cypher_intents, cypher_undo_ops) =
        crate::shard::slice::with_shard(|s| {
            if is_write {
                let (resp, cypher_intents, undo_ops) = if cmd.eq_ignore_ascii_case(b"GRAPH.QUERY") {
                    crate::command::graph::graph_query_or_write(&mut s.graph_store, cmd_args)
                } else {
                    (
                        crate::command::graph::dispatch_graph_write(
                            &mut s.graph_store,
                            cmd,
                            cmd_args,
                        ),
                        Vec::new(),
                        Vec::new(),
                    )
                };
                let records = s.graph_store.drain_wal();
                (resp, records, cypher_intents, undo_ops)
            } else {
                // Task #32: connection-local read path -- `conn.protocol_version`
                // is known here, so the Cypher result cache is wired in.
                let resp = crate::command::graph::dispatch_graph_read(
                    &s.graph_store,
                    cmd,
                    cmd_args,
                    Some(conn.protocol_version),
                );
                (resp, Vec::new(), Vec::new(), Vec::new())
            }
        });
    // Phase 166: record graph intent for TXN rollback.
    if let Some(txn) = conn.active_cross_txn.as_mut() {
        let is_node = cmd.eq_ignore_ascii_case(b"GRAPH.ADDNODE");
        let is_edge = cmd.eq_ignore_ascii_case(b"GRAPH.ADDEDGE");
        if is_node || is_edge {
            if let Frame::Integer(id) = &response {
                if let Some(gname) = cmd_args.first().and_then(|f| extract_bytes(f)) {
                    txn.record_graph(*id as u64, is_node, gname);
                }
            }
        }
        if !cypher_intents.is_empty() {
            if let Some(gname) = cmd_args.first().and_then(|f| extract_bytes(f)) {
                for intent in &cypher_intents {
                    txn.record_graph(intent.entity_id, intent.is_node, gname.clone());
                }
            }
        }
        // Phase 174 FIX-01: push undo ops for SET/DELETE/MERGE rollback.
        for undo_op in cypher_undo_ops {
            txn.record_graph_undo(undo_op);
        }
    }
    for record in wal_records {
        ctx.shard_databases.wal_append(
            ctx.shard_id,
            crate::persistence::wal_v3::record::WalRecordType::Command,
            bytes::Bytes::from(record),
        );
    }
    let mut response = response;
    if let Some(ws_id) = conn.workspace_id.as_ref() {
        strip_workspace_prefix_from_response(ws_id, cmd, &mut response);
    }
    responses.push(response);
    true
}
