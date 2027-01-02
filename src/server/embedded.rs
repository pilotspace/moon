//! `run_embedded` — minimal sharded boot for in-process Moon embedding.
//!
//! This is the production-equivalent path used by `helios moon-daemon`
//! (and any other embedder that needs the full sharded handler — most
//! importantly the TXN.BEGIN / TXN.COMMIT cross-store transaction wiring
//! implemented only in `handler_sharded.rs`).
//!
//! Reference shape: `tests/txn_kv_wiring.rs::start_txn_server` for the
//! minimal sharded wiring with public APIs, and `src/main.rs` for the
//! AOF / WAL recovery blocks we layer on top.
//!
//! # Why a dedicated helper instead of calling `run_with_shutdown`?
//!
//! `run_with_shutdown` drives `handler_single`, which deliberately does
//! NOT implement TXN (see comments in `conn/handler_single.rs`). Embedders
//! that need transactional KV must take the sharded path. This helper
//! exposes that path with a small surface that hides cluster/console/TLS
//! complexity an embedder does not need.
//!
//! # What is intentionally skipped (vs main.rs)
//!
//! - TLS / `tls_port` (embedders use loopback only)
//! - Console gateway, admin auth, CORS, rate limiting (`console` feature)
//! - Admin port / Prometheus HTTP server
//! - Cluster bus + gossip ticker
//! - SIGHUP TLS reload thread
//! - `--check-config` short-circuit (caller already validated)
//!
//! What IS included: per-shard RDB + WAL recovery (`Shard::restore_from_persistence`),
//! graph/temporal/workspace/MQ WAL replay, per-shard SO_REUSEPORT on Linux,
//! NUMA pinning, and graceful cancel-driven shutdown.
//!
//! What is NOT included even though the operator may have configured it:
//! - Multi-part AOF manifest replay (legacy `appendonlydir/`). The tokio AOF
//!   writer only knows the single-file path; see the in-body comment near the
//!   `restore_from_persistence` loop for the rationale.
//! - `save` change-count rules: the auto-save task needs a hook into the
//!   sharded write path that does not yet exist, so embedded mode logs a
//!   warning and skips the timer instead of silently promising snapshots.
//! - AOF rewrites (no auto-rewrite monitor, and the TopLevel writer has no
//!   fold channels, so `BGREWRITEAOF` fails). In particular a replica cannot
//!   publish a full sync's dataset to its own AOF (moon#1318, R2b round 3
//!   F-E): after a promotion, a restart of an embedded node holds only its
//!   pre-sync AOF plus the stream applied since. The replica task says so
//!   at `REPLICAOF` (`replica_aof::warn_if_no_rewriter`).

#![cfg(feature = "runtime-tokio")]

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Context;
use parking_lot::RwLock;
use tracing::info;

use crate::config::ServerConfig;
use crate::persistence::aof::{self, AofMessage, AofWriterPool, FsyncPolicy};
use crate::runtime::cancel::CancellationToken;
use crate::runtime::channel;
use crate::runtime::{RuntimeFactoryImpl, traits::RuntimeFactory};
use crate::server;
use crate::shard::Shard;
use crate::shard::mesh::{CHANNEL_BUFFER_SIZE, ChannelMesh};
use crate::shard::shared_databases::ShardDatabases;

/// Whether pre-loop recovery (`Shard::restore_from_persistence`) must run.
///
/// Recovery is required when EITHER durable persistence (`persistence_dir`) OR
/// disk-offload is configured. The disk-offload case is the subtle one: under
/// `--appendonly no` + disk-offload, `persistence_dir` is `None`, yet the cold
/// tier still has on-disk state whose baseline must be restored on restart —
/// skipping it leaves cold keys unrecoverable. Mirrors the `main.rs` gate.
#[inline]
fn should_run_recovery(persistence_dir: Option<&str>, disk_offload_enabled: bool) -> bool {
    persistence_dir.is_some() || disk_offload_enabled
}

/// Run an embedded sharded Moon server until `cancel` is fired.
///
/// Behaves like the production `main.rs` startup path but with cluster,
/// TLS, console, and admin-port concerns elided. Suitable for in-process
/// embedding (e.g. `helios moon-daemon`).
///
/// # Arguments
/// * `config` — fully-resolved `ServerConfig` (the caller is responsible
///   for setting `shards >= 1`; if `0`, this fn auto-detects core count).
/// * `cancel` — when fired, the listener exits, AOF flushes via
///   `AofMessage::Shutdown`, and shard threads are joined.
///
/// # Returns
/// `Ok(())` on clean shutdown. Returns `Err` if the persistence directory
/// is unusable, AOF manifest is corrupt, a shard's cold file_id seed cannot
/// be proven (moon#997), or a shard thread fails to spawn.
pub async fn run_embedded(
    mut config: ServerConfig,
    cancel: CancellationToken,
) -> anyhow::Result<()> {
    // Resolve empty --dir to the platform user-data directory (or legacy
    // cwd data) before validating it — matches the binary entry in main.rs.
    config.resolve_dir().map_err(|e| anyhow::anyhow!("{e}"))?;

    // Install the vector/graph tuning defaults exactly like the binary entry
    // (first write wins — a host process that already set them keeps its
    // values). Validation errors are startup errors here too.
    if let Err(msg) = config.validate_tuning_defaults() {
        anyhow::bail!(msg);
    }
    crate::server::conn::txn_split::set_mode(&config.multi_exec_cross_shard)
        .map_err(|e| anyhow::anyhow!(e))?;
    crate::vector::store::set_vector_create_defaults(crate::vector::store::VectorCreateDefaults {
        ef_runtime: config.vector_ef_runtime,
        rerank_mult: config.vector_rerank_mult,
        exact_beam: config.vector_exact_beam,
    });
    #[cfg(feature = "graph")]
    crate::graph::cypher::result_cache::set_configured_limits(
        config.graph_result_cache_entries,
        config.graph_result_cache_bytes,
    );

    // Validate / create persistence directory up front — durably, as the
    // binary entry does (moon#1293): a file later committed under it must not
    // sit in a directory whose own entry a power loss can drop.
    crate::persistence::fsync::create_dir_all_durable(std::path::Path::new(&config.dir))
        .with_context(|| {
            format!(
                "embedded moon: failed to create persistence directory {:?}",
                config.dir
            )
        })?;

    // G1 memory guardrail: resolve --maxmemory before RuntimeConfig is built
    // (matches the binary entry in main.rs).
    crate::config::log_memory_guardrail(config.apply_memory_guardrail());

    // Resolve shard count (`0` => auto-detect core count, matches main.rs).
    if config.shards == 0 {
        config.shards = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);
    }
    let num_shards = config.shards;

    // R2b round 4 F7: the binary's AOF layout refusals, before recovery and
    // before the writer opens anything. The embedded server replays only the
    // single-file AOF (never a manifest), so it is the tokio --shards 1 case
    // whatever the runtime.
    if config.appendonly == "yes" {
        let dir = std::path::Path::new(&config.dir);
        let manifest = crate::persistence::aof_manifest::AofManifest::load(dir)
            .ok()
            .flatten()
            .map(|m| m.layout);
        if let Some(msg) =
            aof::layout_guard::refusal(dir, num_shards, manifest, false, &config.appendfilename)
        {
            anyhow::bail!("embedded moon: refusing to start: {msg}");
        }
    }

    info!(
        "embedded moon: starting with {} shard(s) on {}:{}",
        num_shards, config.bind, config.port
    );

    // O5: record the non-shard core set for this process before any
    // auxiliary thread spawns below (AOF writer, and — indirectly — the
    // manifest-sync/spill/wal-sync threads each shard spawns internally).
    // Unlike main.rs, the CALLING thread here belongs to the embedding
    // application, not to us — it is deliberately left untouched.
    crate::shard::numa::init_aux_pinning(num_shards);

    // One-time global init that the production binary normally performs.
    crate::admin::metrics_setup::init_global_slowlog(
        config.slowlog_max_len,
        config.slowlog_log_slower_than,
    );
    crate::vector::distance::init();

    // Channel mesh for inter-shard messaging.
    let mut mesh = ChannelMesh::new(num_shards, CHANNEL_BUFFER_SIZE);
    let conn_txs: Vec<channel::MpscSender<(tokio::net::TcpStream, bool)>> =
        (0..num_shards).map(|i| mesh.conn_tx(i)).collect();
    let all_notifiers = mesh.all_notifiers();

    // AOF writer: dedicated std::thread (matches main.rs lifetime model).
    // We retain the JoinHandle so shutdown can wait for the writer to finish
    // flushing — dropping it would race the process exit and risk losing the
    // final fsync (CodeRabbit #1). Step 2f-α: wrap the sender in a TopLevel
    // `AofWriterPool` so every shard receives an Arc clone with a uniform
    // API. Channel close still drives writer termination — dropping the last
    // Arc drops the pool, which drops the underlying senders.
    // R2b review P1: `--shards 1` may publish its fresh generation by rename
    // after recovery (`fresh_generation`); the writer opens the file only once
    // this guard is dropped.
    let fresh_aof_gate = (num_shards == 1 && config.appendonly == "yes").then(|| {
        aof::open_gate::hold_writer_open(&PathBuf::from(&config.dir).join(&config.appendfilename))
    });
    // `aof_writer_cancel`: the writer's own token, so a refused boot stops
    // this writer and no other (R2b round 4 F-G-SHARE).
    let (aof_pool, aof_join, aof_writer_cancel): (
        Option<Arc<AofWriterPool>>,
        Option<std::thread::JoinHandle<()>>,
        Option<crate::runtime::cancel::CancellationToken>,
    ) = if config.appendonly == "yes" {
        let (tx, rx) = channel::mpsc_bounded::<AofMessage>(10_000);
        let aof_token = cancel.child_token();
        let writer_cancel = aof_token.clone();
        let fsync = FsyncPolicy::from_str(&config.appendfsync);
        let aof_file_path = PathBuf::from(&config.dir).join(&config.appendfilename);
        // The pool first: the writer takes its lane from it (moon#1266 1A).
        let pool = AofWriterPool::top_level_with_policy(
            tx,
            fsync,
            std::time::Duration::from_millis(config.aof_fsync_timeout_ms),
        );
        let lane = pool.lane(0);
        let handle = std::thread::Builder::new()
            .name("embedded-moon-aof".to_string())
            .spawn(move || {
                // O5: escape the shard-core mask this thread would otherwise
                // inherit from its spawning thread.
                crate::shard::numa::pin_current_aux_thread("embedded-moon-aof");
                RuntimeFactoryImpl::block_on_local(
                    "embedded-moon-aof".to_string(),
                    aof::aof_writer_task(rx, aof_file_path, fsync, aof_token, None, lane),
                );
            })
            .context("embedded moon: failed to spawn AOF writer thread")?;
        info!("embedded moon: AOF enabled (fsync: {:?})", fsync);
        (Some(pool), Some(handle), Some(writer_cancel))
    } else {
        (None, None, None)
    };

    let bind_addr = format!("{}:{}", config.bind, config.port);

    // Snapshot trigger watch channel.
    let (snap_tx, snap_rx) = channel::watch(0u64);

    // Persistence dir is set whenever any persistence is on.
    let persistence_dir: Option<String> = if config.appendonly == "yes" || config.save.is_some() {
        Some(config.dir.clone())
    } else {
        None
    };

    // Replication state — embedded mode is single-node, but the shard
    // event loop still expects a populated state object.
    let (repl_id, repl_id2) =
        crate::replication::state::load_replication_state(std::path::Path::new(&config.dir));
    let repl_state = {
        let mut rs =
            crate::replication::state::ReplicationState::new(num_shards, repl_id, repl_id2);
        rs.set_backlog_capacity(config.repl_backlog_size);
        Arc::new(RwLock::new(rs))
    };
    crate::admin::metrics_setup::set_global_repl_state(repl_state.clone());

    // ACL table (loads aclfile if configured; default no-op otherwise).
    let acl_table: Arc<parking_lot::RwLock<crate::acl::AclTable>> = Arc::new(
        parking_lot::RwLock::new(crate::acl::AclTable::load_or_default(&config)),
    );

    // WS5b fix-first review (item 3): `--db-maxmemory` is trusted operator
    // config, not wire input — fail fast on a malformed/out-of-range entry
    // rather than silently dropping it. `run_embedded` returns
    // `anyhow::Result`, so (unlike main.rs's process::exit) this propagates
    // as a normal error to the embedder instead of killing the process.
    crate::config::validate_db_maxmemory_cli(&config.db_maxmemory, config.databases)
        .map_err(|msg| anyhow::anyhow!("invalid --db-maxmemory config: {msg}"))?;

    // Shared runtime + server configs.
    let runtime_config_shared: Arc<RwLock<crate::config::RuntimeConfig>> =
        Arc::new(RwLock::new(config.to_runtime_config()));
    // Publish the resolved shard count so maxmemory is enforced as a
    // whole-instance cap (per-shard budget = maxmemory / num_shards).
    runtime_config_shared.write().num_shards = num_shards;
    crate::config::log_maxmemory_sharding(runtime_config_shared.read().maxmemory, num_shards);
    // Publish the per-db quota "any set?" atomic (WS5b) — see main.rs's
    // identical call for the standalone binary entry point.
    crate::storage::db_quota::publish_db_maxmemory_any_set(&runtime_config_shared.read());
    let server_config_shared: Arc<ServerConfig> = Arc::new(config.clone());

    // Per-shard pubsub + remote-subscriber registries.
    let all_pubsub_registries: Vec<Arc<RwLock<crate::pubsub::PubSubRegistry>>> = (0..num_shards)
        .map(|_| Arc::new(RwLock::new(crate::pubsub::PubSubRegistry::new())))
        .collect();
    let all_remote_sub_maps: Vec<
        Arc<RwLock<crate::shard::remote_subscriber_map::RemoteSubscriberMap>>,
    > = (0..num_shards)
        .map(|_| {
            Arc::new(RwLock::new(
                crate::shard::remote_subscriber_map::RemoteSubscriberMap::new(),
            ))
        })
        .collect();

    let affinity_tracker = Arc::new(RwLock::new(crate::shard::affinity::AffinityTracker::new()));

    // Build shards + run pre-loop persistence recovery (RDB / per-shard WAL
    // baseline). Disk offload is opt-in.
    let disk_offload_base = if config.disk_offload_enabled() {
        Some(config.effective_disk_offload_dir())
    } else {
        None
    };
    let mut shards: Vec<Shard> = (0..num_shards)
        .map(|id| {
            let mut shard = Shard::with_initial_keyspace_hint(
                id,
                num_shards,
                config.databases,
                config.initial_keyspace_hint,
                config.to_runtime_config(),
            );
            // Recover whenever persistence OR disk-offload is configured. Under
            // `--appendonly no` + disk-offload, persistence_dir is None but the
            // cold tier still needs its baseline restored on restart, else cold
            // keys are unrecoverable (mirrors main.rs).
            if should_run_recovery(persistence_dir.as_deref(), disk_offload_base.is_some()) {
                let recover_dir = persistence_dir.as_deref().unwrap_or(config.dir.as_str());
                // `kv_authority_elsewhere = false`: the embedded server runs no
                // multi-part AOF replay after this pass (see the module docs),
                // so this recovery IS the keyspace authority here.
                shard.restore_from_persistence(recover_dir, disk_offload_base.as_deref(), false);
            }
            if let Some(ref offload_base) = disk_offload_base {
                let shard_dir = offload_base.join(format!("shard-{}", id));
                for db in &mut shard.databases {
                    db.cold_shard_dir = Some(shard_dir.clone());
                    if db.cold_index.is_none() {
                        db.cold_index = Some(crate::storage::tiered::cold_index::ColdIndex::new());
                    }
                }
            }
            shard
        })
        .collect();

    // R2b round 2 F1: an `appendonly.aof` that is the only KV source and
    // could not be replayed — refuse to start. This boot's writer (still
    // waiting at the gate) is cancelled, so it exits without opening the
    // file, and joined off the async runtime; THEN the gate is released (R2b
    // round 3 F-G), so a later instance on this dir opens its writer.
    if let Some(refusal) = shards.iter().find_map(|s| s.aof_unreadable.clone()) {
        if let Some(gate) = fresh_aof_gate {
            if let Some(writer_cancel) = aof_writer_cancel {
                writer_cancel.cancel();
            }
            if let Some(handle) = aof_join {
                let _ = tokio::task::spawn_blocking(move || handle.join()).await;
            }
            drop(gate);
        }
        anyhow::bail!("embedded moon: {}", refusal.message());
    }

    // moon#997 / moon#893: the cold file_id startup gate — same rule as
    // main.rs. An unprovable seed is refused, never guessed.
    for shard in &mut shards {
        let id = shard.id;
        shard
            .prove_spill_file_id_seed(disk_offload_base.as_deref())
            .with_context(|| {
                format!("refusing to start: cannot prove shard {id}'s cold file_id seed")
            })?;
    }

    // R2b review P1: `appendonly.aof` holding a record is the next boot's only
    // KV source (`KvSources::AofOnly`), so a generation opened over a loaded
    // keyspace carries it as its RDB preamble. No `MOON.COLDCUT` head: this
    // server never wrote one.
    if fresh_aof_gate.is_some() {
        let aof_path = PathBuf::from(&config.dir).join(&config.appendfilename);
        let dbs = &shards[0].databases;
        let base = || aof::fresh_generation::keyspace_base(dbs);
        aof::fresh_generation::open_fresh_flat_generation(&aof_path, base, None).with_context(
            || {
                format!(
                    "embedded moon: failed to open the AOF generation {}",
                    aof_path.display()
                )
            },
        )?;
    }
    drop(fresh_aof_gate);

    // NOTE: multi-part AOF (appendonlydir/ manifest) is intentionally NOT used here.
    //
    // Under `runtime-tokio` the AOF writer (`aof::aof_writer_task`) opens a single
    // file at `<dir>/<appendfilename>` and appends RESP frames directly — it never
    // reads `AofManifest` nor advances the `incr` file (that path is `runtime-monoio`
    // only; see `src/persistence/aof.rs` cfg gates). If we replayed `base+incr` here
    // and then started the tokio writer, persisted writes would land in the legacy
    // single-file AOF while the next boot would replay the stale manifest pair —
    // silently dropping data (Qodo bug #3).
    //
    // Embedded recovery therefore relies on the per-shard baseline restore performed
    // above (`Shard::restore_from_persistence` → RDB + per-shard WAL) plus the
    // auxiliary WAL replay below. When multi-part AOF gains a tokio writer, wire it
    // through the manifest's `incr_path()` and re-enable this block.

    // Pull databases out into the shared registry for cross-shard reads.
    let all_dbs: Vec<Vec<crate::storage::Database>> = shards
        .iter_mut()
        .map(|s| std::mem::take(&mut s.databases))
        .collect();
    let (shard_databases, mut slice_inits) = ShardDatabases::new(all_dbs);

    // Auxiliary WAL replay paths (no-op when files do not exist).
    // Graph + temporal + MQ replays operate on ShardSliceInit (mutate pre-shard state).
    // Workspace replay operates on Arc<ShardDatabases> (shared WorkspaceRegistry).
    #[cfg(feature = "graph")]
    if let Some(ref dir) = persistence_dir {
        let dir_path = std::path::Path::new(dir);
        crate::shard::shared_databases::recover_graph_stores(&mut slice_inits, dir_path);
        crate::shard::shared_databases::replay_graph_wal(
            &mut slice_inits,
            dir_path,
            config.databases,
        );
    }
    // v3 disk-offload graph WAL pass (2026-07 graph durability P0, Bug A) —
    // see the identical call in main.rs for the rationale.
    #[cfg(feature = "graph")]
    if let Some(ref offload_base) = disk_offload_base {
        crate::shard::shared_databases::replay_graph_wal_v3(&mut slice_inits, offload_base);
    }
    if let Some(ref dir) = persistence_dir {
        let dir_path = std::path::Path::new(dir);
        crate::shard::shared_databases::replay_temporal_wal(&mut slice_inits, dir_path);
        crate::shard::shared_databases::replay_workspace_wal(&shard_databases, dir_path);
        crate::shard::shared_databases::replay_mq_wal(&mut slice_inits, dir_path);
    }

    // Readiness flag — `/readyz` is gated on this; harmless without admin port.
    crate::admin::metrics_setup::set_server_ready();

    // Spawn shard threads.
    let mut shard_handles = Vec::with_capacity(num_shards);
    let config_port = config.port;
    // Before any shard serves: a search waits for all of them.
    crate::shard::loading::IndexRestore::begin_all(
        &mut shards,
        &server_config_shared,
        persistence_dir.as_deref(),
    );
    for (id, mut shard) in shards.into_iter().enumerate() {
        let producers = mesh.take_producers(id);
        let consumers = mesh.take_consumers(id);
        let conn_rx = mesh.take_conn_rx(id);
        let shard_cancel = cancel.clone();
        let shard_aof_pool = aof_pool.clone();
        let shard_bind_addr = bind_addr.clone();
        let shard_persistence_dir = persistence_dir.clone();
        let shard_snap_rx = snap_rx.clone();
        let shard_snap_tx = snap_tx.clone();
        let shard_repl_state = repl_state.clone();
        let shard_acl_table = acl_table.clone();
        let shard_runtime_config = runtime_config_shared.clone();
        let shard_server_config = server_config_shared.clone();
        let shard_spsc_notify = mesh.take_notify(id);
        let shard_all_notifiers = all_notifiers.clone();
        let shard_dbs = shard_databases.clone();
        let shard_pubsub_regs = all_pubsub_registries.clone();
        let shard_remote_sub_maps = all_remote_sub_maps.clone();
        let shard_affinity = affinity_tracker.clone();
        // C1: hand the shard its ShardSlice initializer — consumed by init_shard inside run().
        let shard_slice_init = slice_inits.remove(0);

        let handle = std::thread::Builder::new()
            .name(format!("embedded-moon-shard-{}", id))
            .spawn(move || {
                crate::shard::numa::pin_to_core(id);
                RuntimeFactoryImpl::block_on_local(
                    format!("embedded-moon-shard-{}", id),
                    async move {
                        shard
                            .run(
                                conn_rx,
                                None, // tls
                                consumers,
                                producers,
                                shard_cancel,
                                shard_aof_pool,
                                Some(shard_bind_addr),
                                shard_persistence_dir,
                                shard_snap_rx,
                                shard_snap_tx,
                                Some(shard_repl_state),
                                None, // cluster_state
                                config_port,
                                shard_acl_table,
                                shard_runtime_config,
                                shard_server_config,
                                shard_spsc_notify,
                                shard_all_notifiers,
                                shard_dbs,
                                shard_pubsub_regs,
                                shard_remote_sub_maps,
                                shard_affinity,
                                shard_slice_init,
                            )
                            .await;
                    },
                );
            })
            .context("embedded moon: failed to spawn shard thread")?;
        shard_handles.push(handle);
    }

    // Auto-save (change-count rules) is intentionally NOT spawned in embedded mode.
    //
    // `run_auto_save_sharded` only fires when its `change_counter` crosses the
    // configured threshold, but the sharded ConnectionContext / write paths do
    // not currently take an `Arc<AtomicU64>` we can wire it through (see
    // `src/server/conn/core.rs` and `src/persistence/auto_save.rs`). Spawning
    // the task with a counter that no writer can increment would silently
    // promise persistence the daemon can never deliver (Qodo bug #5 /
    // CodeRabbit autosave finding). Embedders that need periodic snapshots
    // should call `BGSAVE` on their own cadence until the sharded write path
    // exposes a dirty-tracking hook.
    if config.save.is_some() {
        tracing::warn!(
            "embedded moon: `save` rules configured but change-count auto-save is not wired in embedded mode; ignoring"
        );
    }
    let _ = snap_tx; // keep the watch sender alive for the shard's snap_rx clones

    // Run the sharded listener until cancelled. Use the central accept path
    // (per_shard_accept = false) like main.rs: the per-shard tokio/Linux accept
    // loop has a bind-order race that can hang serving (fixed in PR #136).
    let per_shard_accept = false;
    let listener_result = server::listener::run_sharded(
        config,
        conn_txs,
        cancel.clone(),
        per_shard_accept,
        affinity_tracker,
    )
    .await;

    if let Err(e) = &listener_result {
        tracing::error!("embedded moon: listener error: {}", e);
    }

    // Listener exited (cancel fired or fatal error). Shutdown ordering:
    //   1. cancel.cancel() — stops shard accept loops + producers.
    //   2. Join shard threads — drops every shard-held `Arc<AofWriterPool>`
    //      clone (each `ConnectionContext` and each `shard_aof_pool` capture).
    //   3. Drop our outer `aof_pool` Arc — the last reference goes away, the
    //      pool's `Drop` runs, dropping the underlying `Vec<MpscSender>`. The
    //      AOF writer's `recv_async()` returns `Err(_)` and the task flushes
    //      + fsyncs before exiting (see `aof::aof_writer_task` Err arm).
    //   4. Join the AOF thread.
    //
    // This sequencing fixes Qodo bug #5: sending `AofMessage::Shutdown` before
    // shards exit lets the writer terminate while shards still `try_send`
    // appends, dropping the final writes. Relying on channel-close instead of
    // an explicit Shutdown also avoids the blocking-send hazard (Qodo bug #4).
    cancel.cancel();

    // Shard + AOF thread joins must run on a blocking thread because they own
    // current-thread runtimes (CodeRabbit #1 — without joining, the final
    // fsync can race process exit).
    let join_outcome = tokio::task::spawn_blocking(move || {
        let mut shard_panics: usize = 0;
        for handle in shard_handles {
            if let Err(payload) = handle.join() {
                shard_panics += 1;
                tracing::error!(
                    "embedded moon: shard thread panicked: {}",
                    panic_message(&payload)
                );
            }
        }

        // Drop the last `Arc<AofWriterPool>` so the underlying senders close,
        // triggering the writer's recv loop to drain + fsync + exit.
        drop(aof_pool);

        let aof_panic = if let Some(handle) = aof_join {
            match handle.join() {
                Ok(()) => false,
                Err(payload) => {
                    tracing::error!(
                        "embedded moon: AOF writer thread panicked: {}",
                        panic_message(&payload)
                    );
                    true
                }
            }
        } else {
            false
        };

        (shard_panics, aof_panic)
    })
    .await;

    let result = match (join_outcome, listener_result) {
        (Err(e), listener) => {
            tracing::warn!("embedded moon: shard-join task failed: {}", e);
            listener
        }
        (Ok((shard_panics, aof_panic)), listener) => {
            if shard_panics > 0 || aof_panic {
                // Promote panics to a typed shutdown error. We still surface
                // the listener result if it was an error; otherwise return a
                // synthetic error so callers know shutdown was incomplete.
                listener.and_then(|()| {
                    Err(std::io::Error::other(format!(
                        "embedded moon: shutdown incomplete ({} shard panic(s), aof_panic={})",
                        shard_panics, aof_panic
                    ))
                    .into())
                })
            } else {
                listener
            }
        }
    };

    if result.is_ok() {
        info!("embedded moon: shut down cleanly");
    }
    result
}

/// Best-effort stringification of a `JoinHandle::join()` panic payload.
fn panic_message<'a>(payload: &'a Box<dyn std::any::Any + Send + 'static>) -> &'a str {
    if let Some(s) = payload.downcast_ref::<&'static str>() {
        s
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.as_str()
    } else {
        "<non-string panic payload>"
    }
}

#[cfg(test)]
mod tests {
    use super::should_run_recovery;

    #[test]
    fn recovery_runs_for_disk_offload_without_persistence() {
        // The regression: `--appendonly no` + disk-offload means persistence_dir
        // is None but the cold tier must still be recovered on restart.
        assert!(
            should_run_recovery(None, true),
            "disk-offload-only (appendonly=no) must still run cold-tier recovery"
        );
        // Other combinations behave as before.
        assert!(should_run_recovery(Some("/var/lib/moon"), false));
        assert!(should_run_recovery(Some("/var/lib/moon"), true));
        assert!(
            !should_run_recovery(None, false),
            "no persistence and no disk-offload: nothing to recover"
        );
    }
}
