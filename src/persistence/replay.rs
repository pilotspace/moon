//! Command replay for AOF / WAL recovery.
//!
//! ## HEXPIRE-family replay clock semantics
//!
//! Relative-form expiries (`HEXPIRE` seconds-from-now, `HPEXPIRE`
//! millis-from-now) re-base to the **replay-time clock**, not the original
//! wall-clock at write time. An `HEXPIRE k 60 FIELDS 1 f` segment written
//! at T0 and replayed at T0+10min sets the field TTL to (T0+10min) + 60s,
//! not T0+60s.
//!
//! This matches Valkey / Redis `EXPIRE` replay semantics — relative TTLs
//! are intentionally re-based so a stale AOF doesn't immediately re-expire
//! everything on restart. In practice it only affects un-rewritten AOF
//! streams: `BGREWRITEAOF` always emits the absolute `HPEXPIREAT` form
//! (see `aof::generate_rewrite_commands`), which carries the original
//! absolute expiry verbatim and has zero drift.
//!
//! Do not "fix" the relative-form drift without coordinating with the
//! main expiration path — they share the same trade-off by design.

use crate::protocol::Frame;
use crate::storage::Database;
use crate::storage::db::HashTtlCond;

/// The bounded streaming reader the RESP log replays use (moon#1160).
pub(crate) mod chunks;
/// The expiry-judgment clock of a replay (moon#1277, moon#1283).
pub mod clock;
/// The forward scan across a foreign segment after a clean-close marker
/// (the clock's positional rule, R2 review of moon#1283).
pub mod log_segment;
/// Replay-only `MOON.*` pseudo-commands and their intercept (moon#1283).
pub mod pseudo;
/// Marks a replay on this thread: expiries it causes are not counted (moon#1286).
pub(crate) mod scope;
/// `MOON.TXN` blocks: a transaction a crash cut is rolled back (moon#1300).
pub mod txn;

/// Parse a Frame as an unsigned integer (BulkString or Integer).
#[inline]
fn frame_as_u64(f: &Frame) -> Option<u64> {
    match f {
        Frame::BulkString(b) => std::str::from_utf8(b).ok()?.parse::<u64>().ok(),
        Frame::Integer(n) => u64::try_from(*n).ok(),
        _ => None,
    }
}

/// Parse a Frame as a non-negative integer (BulkString or Integer) for FIELDS count.
#[inline]
fn frame_as_usize(f: &Frame) -> Option<usize> {
    match f {
        Frame::BulkString(b) => std::str::from_utf8(b).ok()?.parse::<usize>().ok(),
        Frame::Integer(n) => usize::try_from(*n).ok(),
        _ => None,
    }
}

/// Extract a bulk-string Frame as a byte slice.
#[inline]
fn frame_as_bytes(f: &Frame) -> Option<&[u8]> {
    match f {
        Frame::BulkString(b) => Some(b.as_ref()),
        _ => None,
    }
}

/// Convert a HEXPIRE-family expiry argument to absolute unix milliseconds.
///
/// - `kind = "HEXPIRE"` → seconds-from-now
/// - `kind = "HPEXPIRE"` → millis-from-now
/// - `kind = "HEXPIREAT"` → unix seconds
/// - `kind = "HPEXPIREAT"` → unix millis
///
/// `now_ms` is captured from the live database clock at replay time. AOF
/// rewrite always emits HPEXPIREAT so this drift only matters for raw
/// HEXPIRE/HPEXPIRE replays via the original (non-rewritten) AOF stream.
fn replay_expiry_to_abs_ms(kind: &[u8], when: u64, now_ms: u64) -> u64 {
    match kind {
        c if c.eq_ignore_ascii_case(b"HPEXPIREAT") => when,
        c if c.eq_ignore_ascii_case(b"HEXPIREAT") => when.saturating_mul(1000),
        c if c.eq_ignore_ascii_case(b"HPEXPIRE") => now_ms.saturating_add(when),
        c if c.eq_ignore_ascii_case(b"HEXPIRE") => now_ms.saturating_add(when.saturating_mul(1000)),
        _ => when,
    }
}

/// Parse `key, when_value, FIELDS, numfields, field [field...]` after the
/// command verb. The optional NX/XX/GT/LT token is ignored on replay — the
/// recorded TTL value is the authority (the writer already evaluated the
/// gate before recording the entry).
fn replay_hexpire_family(db: &mut Database, cmd: &[u8], args: &[Frame]) -> Option<()> {
    let key = frame_as_bytes(args.first()?)?;
    let when = frame_as_u64(args.get(1)?)?;

    // Optional cond token between `when` and `FIELDS`. We just skip it.
    let mut idx = 2;
    let after_when = frame_as_bytes(args.get(idx)?)?;
    let fields_idx = if after_when.eq_ignore_ascii_case(b"FIELDS") {
        idx
    } else {
        // NX/XX/GT/LT
        idx += 1;
        let tok = frame_as_bytes(args.get(idx)?)?;
        if !tok.eq_ignore_ascii_case(b"FIELDS") {
            return None;
        }
        idx
    };

    let numfields = frame_as_usize(args.get(fields_idx + 1)?)?;
    let now_ms = db.now_ms();
    let abs_ms = replay_expiry_to_abs_ms(cmd, when, now_ms);

    for i in 0..numfields {
        let field = frame_as_bytes(args.get(fields_idx + 2 + i)?)?;
        let _ = db.hash_set_field_ttl(key, field, abs_ms, HashTtlCond::Always);
    }
    // As live: a deadline already past deletes the field, and the hash with its
    // last one. Without the record's own time it may only have passed since.
    if !clock::replaying_unstamped_records() {
        db.cleanup_empty_hash(key);
    }
    Some(())
}

/// Replay `HPERSIST key FIELDS numfields field [field...]`.
fn replay_hpersist(db: &mut Database, args: &[Frame]) -> Option<()> {
    let key = frame_as_bytes(args.first()?)?;
    let tok = frame_as_bytes(args.get(1)?)?;
    if !tok.eq_ignore_ascii_case(b"FIELDS") {
        return None;
    }
    let numfields = frame_as_usize(args.get(2)?)?;
    for i in 0..numfields {
        let field = frame_as_bytes(args.get(3 + i)?)?;
        let _ = db.hash_persist_field(key, field);
    }
    Some(())
}

/// True if `cmd` is one of the 5 HEXPIRE-family write commands that the
/// replay engine intercepts directly (bypassing the phase-196 handlers).
#[inline]
fn is_hexpire_family_write(cmd: &[u8]) -> bool {
    cmd.eq_ignore_ascii_case(b"HEXPIRE")
        || cmd.eq_ignore_ascii_case(b"HPEXPIRE")
        || cmd.eq_ignore_ascii_case(b"HEXPIREAT")
        || cmd.eq_ignore_ascii_case(b"HPEXPIREAT")
        || cmd.eq_ignore_ascii_case(b"HPERSIST")
}

/// Where [`CommandReplayEngine::replay_command`] sent one replayed record.
///
/// Recovery uses this to decide whether a log is the KV authority: only
/// [`ReplayRoute::Keyspace`] is KV history. The engine is the one party that
/// knows what it did with a record, so the classification lives here rather
/// than in a list of names the counter excludes. That list has already missed
/// two record classes: cold-plane markers (moon#914) and `GRAPH.*` (moon#1018).
/// Each time, one non-KV record made recovery skip `appendonly.aof` and lose
/// every acknowledged write in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplayRoute {
    /// Applied to the KV keyspace: a `command::dispatch` handler ran, or a
    /// replay shim that mutates the database slice (SWAPDB, FLUSHALL, MOVE /
    /// `COPY ... DB n`, the HEXPIRE family) did.
    Keyspace,
    /// A replay-only cold-plane cut record (`MOON.COLDCUT` / `MOON.SPILLED`):
    /// it moves the cold-tier gate. It is not a key write.
    ColdPlane,
    /// A replay-only log marker (`MOON.TS`; `MOON.TXN` with moon#1300): it
    /// moves replay state — the expiry-judgment clock, a block boundary —
    /// and never the keyspace. See [`pseudo`].
    Marker,
    /// Diverted to the graph collector (well-formed or not). The graph engine
    /// applies it in its own pass, and it never reaches the keyspace.
    Graph,
    /// No replay path handles it: KV dispatch answered "unknown command", so
    /// nothing was applied. This covers any record class this build has no
    /// handler for, such as `GRAPH.*` in a build without the `graph` feature.
    Unhandled,
}

impl ReplayRoute {
    /// Whether the record is KV history, i.e. replay applied it to the
    /// keyspace.
    #[inline]
    #[must_use]
    pub fn is_kv_history(self) -> bool {
        matches!(self, ReplayRoute::Keyspace)
    }
}

/// Replay `MOVE` or `COPY ... DB n` against the two databases it names
/// (moon#1046).
///
/// `src_db` is the replay db context (the `SELECT` the record was logged
/// under) and must be `< databases.len()`. Uses the same parsers and core
/// helpers as the live two-db intercept (`shard::spsc_two_db`) and the
/// replica apply path, so a replayed record lands exactly as it did live:
/// a MOVE onto an existing key, a MOVE or COPY of a missing source, and a
/// COPY onto an existing key without `REPLACE` all stay no-ops, and the TTL
/// travels inside the entry.
///
/// Re-replaying an already-applied record is harmless: a second MOVE finds
/// the source empty, and a second COPY writes the same entry again (or is a
/// collision no-op without `REPLACE`).
///
/// Returns `None` for a COPY without a `DB` clause or with `DB <src_db>`,
/// which the single-db dispatch path handles. Otherwise returns the reply
/// the command would have produced; an error means nothing was applied.
fn replay_two_db(
    databases: &mut [Database],
    cmd: &[u8],
    args: &[Frame],
    src_db: usize,
) -> Option<Frame> {
    use crate::command::keyspace::move_cmd as ksmv;

    let db_count = databases.len();
    // `with_two_slice_dbs` panics on equal or out-of-range indexes. Neither
    // can reach it: the caller clamps `src_db` into range, both parsers
    // reject a destination `>= db_count`, and the same-db cases are handled
    // before the call.
    if src_db >= db_count {
        return None;
    }
    if cmd.eq_ignore_ascii_case(b"MOVE") {
        let resp = match ksmv::parse_move_args(args, db_count) {
            Err(e) => e,
            Ok((_key, dst_db)) if dst_db == src_db => Frame::Integer(0),
            Ok((key, dst_db)) => ksmv::with_two_slice_dbs(databases, src_db, dst_db, |src, dst| {
                ksmv::move_core(src, src_db, dst, dst_db, &key)
            }),
        };
        return Some(resp);
    }
    let resp = match ksmv::parse_copy_db_args(args, src_db, db_count)? {
        Err(e) => e,
        Ok(ca) => ksmv::with_two_slice_dbs(databases, src_db, ca.dst_db, |src, dst| {
            ksmv::copy_core(
                src,
                src_db,
                dst,
                ca.dst_db,
                &ca.src_key,
                &ca.dst_key,
                ca.replace,
            )
        }),
    };
    Some(resp)
}

/// Trait that abstracts command dispatch for AOF/WAL replay.
///
/// This decouples persistence replay from `command::dispatch`, allowing
/// replay logic to work through a trait object on the cold startup path.
pub trait CommandReplayEngine {
    /// Replay a single parsed command against the database slice.
    ///
    /// `selected_db` may be mutated by SELECT commands during replay.
    /// The command's reply is discarded; replay cares only about its side
    /// effects. The returned [`ReplayRoute`] says which path those went to.
    fn replay_command(
        &self,
        databases: &mut [Database],
        cmd: &[u8],
        args: &[Frame],
        selected_db: &mut usize,
    ) -> ReplayRoute;

    /// The end of one replayed log file (moon#1300): a `MOON.TXN` block
    /// still open was cut by a crash, and is rolled back into `databases`
    /// (the slice the file replayed into). Returns how many blocks were
    /// open. Every reader calls it once per file, after its last record —
    /// at a torn tail too. An engine with no transaction state has nothing
    /// to do.
    fn finish_log(&self, databases: &mut [Database]) -> usize {
        let _ = databases;
        0
    }
}

/// Decode one WAL v3 `Command` record payload and replay every command in it
/// through `engine`.
///
/// The payload is RESP: one or more arrays of `[name, args...]`, exactly what
/// `aof::serialize_command` writes on the live path. Each array's first
/// element is the command NAME and the rest are its arguments. `on_route` is
/// called once per replayed command with the route the engine took, which is
/// how callers count what reached the keyspace (see [`ReplayRoute`]).
///
/// This is the ONE decoder for WAL `Command` payloads. The Phase 4 WAL pass
/// (`recovery.rs`) and the last-resort fallback
/// (`wal_v3::replay::replay_wal_v3_dir_commands`) both call it. moon#1026: the
/// fallback once kept its own copy that passed the whole raw payload as the
/// command name with no arguments, so every record answered "unknown
/// command", nothing was applied, and the caller still logged the records as
/// replayed. Sharing the decoder is what keeps the two paths from drifting.
///
/// Decoding stops at the first frame that does not parse, matching Phase 4.
/// A non-array frame, an empty array, or a name that is not a string is
/// skipped. Returns the number of commands handed to the engine.
pub fn replay_resp_payload<E: CommandReplayEngine + ?Sized>(
    engine: &E,
    databases: &mut [Database],
    payload: &[u8],
    selected_db: &mut usize,
    mut on_route: impl FnMut(ReplayRoute),
) -> usize {
    let mut buf = bytes::BytesMut::from(payload);
    let parse_cfg = chunks::log_parse_config();
    let mut replayed = 0usize;
    while let Ok(Some(frame)) = crate::protocol::parse::parse(&mut buf, &parse_cfg) {
        let Frame::Array(ref arr) = frame else {
            continue;
        };
        let Some((name, args)) = arr.split_first() else {
            continue;
        };
        let cmd_name: &[u8] = match name {
            Frame::BulkString(s) | Frame::SimpleString(s) => s.as_ref(),
            _ => continue,
        };
        on_route(engine.replay_command(databases, cmd_name, args, selected_db));
        replayed += 1;
    }
    replayed
}

/// Concrete implementation that delegates to `command::dispatch`.
///
/// This is the **only** place that imports `command::dispatch` for replay
/// purposes, centralizing the dependency. When the `graph` feature is
/// enabled, graph WAL commands (GRAPH.CREATE, GRAPH.ADDNODE, etc.) are
/// collected into a `GraphReplayCollector` instead of being dispatched
/// to the KV command path. After replay, call `replay_graph_commands()`
/// to apply them to a `GraphStore`.
pub struct DispatchReplayEngine {
    #[cfg(feature = "graph")]
    graph_collector: std::cell::RefCell<crate::graph::replay::GraphReplayCollector>,
    /// moon#1300: the `MOON.TXN` blocks of the file being replayed.
    txn: std::cell::RefCell<txn::TxnReplay>,
}

impl DispatchReplayEngine {
    /// Create a new replay engine.
    pub fn new() -> Self {
        Self {
            #[cfg(feature = "graph")]
            graph_collector: std::cell::RefCell::new(
                crate::graph::replay::GraphReplayCollector::new(),
            ),
            txn: std::cell::RefCell::new(txn::TxnReplay::default()),
        }
    }

    /// Replay collected graph commands into a `GraphStore`.
    ///
    /// Must be called after WAL/AOF replay completes. Returns the number
    /// of graph commands successfully replayed.
    #[cfg(feature = "graph")]
    pub fn replay_graph_commands(&self, store: &mut crate::graph::store::GraphStore) -> usize {
        self.graph_collector.borrow().replay_into(store)
    }

    /// Number of graph commands collected during replay.
    #[cfg(feature = "graph")]
    pub fn graph_command_count(&self) -> usize {
        self.graph_collector.borrow().command_count()
    }
}

impl CommandReplayEngine for DispatchReplayEngine {
    fn replay_command(
        &self,
        databases: &mut [Database],
        cmd: &[u8],
        args: &[Frame],
        selected_db: &mut usize,
    ) -> ReplayRoute {
        // moon#1286: nothing this record reaps is counted in `expired_keys`;
        // the live server counted it when it happened.
        let _replaying = scope::ReplayScope::enter();
        // moon#1283: every `MOON.*` pseudo-command (the clock stamps, the
        // cold-plane cut records, the transaction blocks) is applied here,
        // FIRST — before anything that could roll a data record back — and
        // never reaches dispatch.
        if let Some(record) = pseudo::classify(cmd, args) {
            return self.apply_pseudo(record, databases, cmd, args, *selected_db);
        }
        // moon#1277: judge expiry by the log's time, not the replay's — and
        // hand the databases back on the wall clock after every record, so
        // nothing after the replay (a foreign read of an idle shard, before
        // its owner refreshes) sees the pinned time.
        let Some(ms) = clock::pinned_replay_clock_ms() else {
            self.before_data(databases, *selected_db, cmd, args);
            return self.replay_one(databases, cmd, args, selected_db);
        };
        databases
            .iter_mut()
            .for_each(|db| db.set_replay_clock_ms(ms));
        // moon#1300: under the record's own judgment clock, so the pre-image
        // a block captures is the value the record was applied over.
        self.before_data(databases, *selected_db, cmd, args);
        let route = self.replay_one(databases, cmd, args, selected_db);
        let now = crate::storage::entry::current_time_ms();
        databases
            .iter_mut()
            .for_each(|db| db.set_replay_clock_ms(now));
        route
    }

    fn finish_log(&self, databases: &mut [Database]) -> usize {
        let mut txn = self.txn.borrow_mut();
        if txn.is_idle() {
            return 0;
        }
        let open = txn.finish(databases);
        // The writer that reopens this file writes `MOON.TXN RESET` first,
        // so this rollback happens HERE on every later boot too, before the
        // records it appends (`aof::record_ctx`).
        if open > 0
            && let Some(path) = clock::current_log_path()
        {
            txn::note_reset_owed(&path);
        }
        open
    }
}

impl DispatchReplayEngine {
    /// A classified `MOON.*` record: the transaction markers move this
    /// engine's block state; the rest go to [`pseudo::apply`]. A clean-close
    /// marker also ends every open block (the process that ran them stopped).
    fn apply_pseudo(
        &self,
        record: pseudo::Pseudo,
        databases: &mut [Database],
        cmd: &[u8],
        args: &[Frame],
        selected_db: usize,
    ) -> ReplayRoute {
        match record {
            pseudo::Pseudo::Txn(marker) => {
                self.txn.borrow_mut().on_marker(databases, marker);
                record.route()
            }
            pseudo::Pseudo::Close(_) => {
                let route = pseudo::apply(record, databases, cmd, args, selected_db);
                let mut txn = self.txn.borrow_mut();
                if !txn.is_idle() {
                    txn.on_marker(databases, pseudo::TxnMarker::Reset);
                }
                route
            }
            _ => pseudo::apply(record, databases, cmd, args, selected_db),
        }
    }

    /// moon#1300: a data record about to be applied — see
    /// [`txn::TxnReplay::before_data`]. One `RefCell` borrow and an
    /// `is_empty` check while no block is open.
    #[inline]
    fn before_data(
        &self,
        databases: &mut [Database],
        selected_db: usize,
        cmd: &[u8],
        args: &[Frame],
    ) {
        let mut txn = self.txn.borrow_mut();
        if !txn.is_idle() {
            txn.before_data(databases, selected_db, cmd, args);
        }
    }

    /// One replayed record (the body of [`CommandReplayEngine::replay_command`]).
    fn replay_one(
        &self,
        databases: &mut [Database],
        cmd: &[u8],
        args: &[Frame],
        selected_db: &mut usize,
    ) -> ReplayRoute {
        // moon#902: the replay-only cold-plane cut records (`MOON.COLDCUT`,
        // `MOON.SPILLED`) never get here: `replay_command` hands every
        // `MOON.*` pseudo-command to `pseudo::intercept` first.

        // Intercept graph commands and route to the collector instead of KV dispatch.
        // Graph WAL records are collected during the first pass, then replayed in
        // correct order (creates -> nodes -> edges -> removes -> drops) via
        // replay_graph_commands() after all KV replay completes.
        #[cfg(feature = "graph")]
        {
            if crate::graph::replay::GraphReplayCollector::is_graph_command(cmd) {
                // Check if any args are Integer frames (node/edge IDs may be
                // encoded as RESP integers). If so, convert to string bytes
                // for GraphReplayCollector which expects all-text args.
                let has_integers = args.iter().any(|f| matches!(f, Frame::Integer(_)));
                let collected = if has_integers {
                    let owned: smallvec::SmallVec<[Vec<u8>; 8]> = args
                        .iter()
                        .filter_map(|f| match f {
                            Frame::BulkString(b) => Some(b.to_vec()),
                            Frame::Integer(i) => Some(i.to_string().into_bytes()),
                            _ => None,
                        })
                        .collect();
                    let refs: smallvec::SmallVec<[&[u8]; 8]> =
                        owned.iter().map(|v| v.as_slice()).collect();
                    self.graph_collector
                        .borrow_mut()
                        .collect_command(cmd, &refs)
                } else {
                    let bulk_args: smallvec::SmallVec<[&[u8]; 8]> = args
                        .iter()
                        .filter_map(|f| match f {
                            Frame::BulkString(b) => Some(b.as_ref()),
                            _ => None,
                        })
                        .collect();
                    self.graph_collector
                        .borrow_mut()
                        .collect_command(cmd, &bulk_args)
                };
                if !collected {
                    tracing::warn!(
                        "WAL replay: malformed graph command {:?} with {} args — skipping",
                        std::str::from_utf8(cmd).unwrap_or("<non-utf8>"),
                        args.len()
                    );
                }
                return ReplayRoute::Graph;
            }
        }

        // SWAPDB requires access to the full database slice — intercept before
        // calling `command::dispatch` which only sees a single `&mut Database`.
        if cmd.eq_ignore_ascii_case(b"SWAPDB") {
            let a = args.first().and_then(|f| match f {
                Frame::BulkString(b) => std::str::from_utf8(b).ok()?.parse::<usize>().ok(),
                Frame::Integer(n) => usize::try_from(*n).ok(),
                _ => None,
            });
            let b_idx = args.get(1).and_then(|f| match f {
                Frame::BulkString(b) => std::str::from_utf8(b).ok()?.parse::<usize>().ok(),
                Frame::Integer(n) => usize::try_from(*n).ok(),
                _ => None,
            });
            match (a, b_idx) {
                (Some(a), Some(b)) if a != b && a < databases.len() && b < databases.len() => {
                    let (lo, hi) = if a < b { (a, b) } else { (b, a) };
                    // Split the slice to get two non-overlapping mutable references.
                    // Each slot keeps its `db_index` (the db its keyspace
                    // events name), as the live SWAPDB does; the cold entries
                    // of files spilled after this record stay in their slot
                    // (moon#1237, `storage::db::swap_replayed`).
                    let (left, right) = databases.split_at_mut(lo + 1);
                    crate::storage::db::swap_replayed(&mut left[lo], &mut right[hi - lo - 1]);
                    // moon#1232 (REVIEW7 R1): one keyspace change, as redis
                    // 7.0.15 counts a SWAPDB it replays from its AOF. Counted
                    // like the funnels every other replayed write goes
                    // through, so a muted replay (the graph WAL scan into
                    // throwaway databases) counts nothing.
                    crate::admin::metrics_setup::record_keyspace_change();
                }
                _ => {
                    // Out-of-range or same-index — silently skip (same as Redis).
                }
            }
            return ReplayRoute::Keyspace;
        }

        let db_count = databases.len();
        if *selected_db >= db_count {
            tracing::warn!(
                "WAL replay: selected_db {} out of range (have {} databases), resetting to 0",
                *selected_db,
                db_count
            );
            *selected_db = 0;
        }

        // moon#1046: MOVE and `COPY ... DB n` need the source AND the
        // destination database, so they cannot go through the single-db
        // `command::dispatch` either: MOVE errors there, and COPY with a DB
        // clause copies within the source db. Either way an acknowledged
        // two-db write came back undone after a restart.
        if cmd.eq_ignore_ascii_case(b"MOVE") || cmd.eq_ignore_ascii_case(b"COPY") {
            if let Some(resp) = replay_two_db(databases, cmd, args, *selected_db) {
                if let Frame::Error(e) = resp {
                    tracing::warn!(
                        "AOF/WAL replay: {} record not applied: {}",
                        String::from_utf8_lossy(cmd),
                        String::from_utf8_lossy(&e)
                    );
                }
                // KV history even when refused (bad arity, missing source,
                // destination db out of range): a keyspace handler ran, the
                // same rule SWAPDB and dispatch arity errors follow.
                return ReplayRoute::Keyspace;
            }
            // COPY without a DB clause, or `DB <selected>`: single-db path.
        }

        // moon#677: FLUSHALL needs the full slice for the same reason SWAPDB
        // does above -- `command::dispatch` only ever sees one `&mut
        // Database`, so replaying a logged FLUSHALL through it would restore
        // the fifteen databases the operator flushed. Intercepted here rather
        // than fixed in `dispatch` because the slice simply is not reachable
        // from there.
        //
        // `flushall` still runs first so the argument check stays in one
        // place: a record with a bad qualifier errors and clears nothing,
        // exactly as it would live.
        if cmd.eq_ignore_ascii_case(b"FLUSHALL") {
            let resp = crate::command::server_admin::flushall(&mut databases[*selected_db], args);
            if !matches!(resp, Frame::Error(_)) {
                crate::command::server_admin::flush_every_database(databases, *selected_db);
            }
            return ReplayRoute::Keyspace;
        }

        // Phase 200 — HEXPIRE-family replay shims.
        //
        // The user-facing command handlers for HEXPIRE / HPEXPIRE / HEXPIREAT
        // / HPEXPIREAT / HPERSIST land in phase 196 (issue #107). Until then,
        // replay has to honor commands that BGREWRITEAOF already emits for
        // every TTL'd field (`feat(persistence): RDB v2 — per-field TTL
        // trailer for hashes`, commit 9713b63). We route those commands
        // directly to the storage primitive `Database::hash_set_field_ttl` /
        // `hash_persist_field` so a SIGKILL between an HEXPIRE call and the
        // next snapshot still recovers the TTL sidecar.
        if is_hexpire_family_write(cmd) {
            let db = &mut databases[*selected_db];
            if cmd.eq_ignore_ascii_case(b"HPERSIST") {
                let _ = replay_hpersist(db, args);
            } else {
                let _ = replay_hexpire_family(db, cmd, args);
            }
            return ReplayRoute::Keyspace;
        }

        let reply = crate::command::dispatch(
            &mut databases[*selected_db],
            cmd,
            args,
            selected_db,
            db_count,
        );
        if reply.is_unknown_command() {
            ReplayRoute::Unhandled
        } else {
            ReplayRoute::Keyspace
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::DispatchResult;
    use crate::framevec;
    use crate::storage::entry::{Entry, RedisValue};

    fn make_db_with_key(key: &[u8], value: &[u8]) -> Database {
        let mut db = Database::new();
        let mut selected = 0usize;
        let args = framevec![
            Frame::BulkString(bytes::Bytes::copy_from_slice(key)),
            Frame::BulkString(bytes::Bytes::copy_from_slice(value)),
        ];
        let _ = crate::command::dispatch(&mut db, b"SET", &args, &mut selected, 16);
        db
    }

    fn make_db_with_hash(key: &[u8], fields: &[(&[u8], &[u8])]) -> Database {
        let mut db = Database::new();
        let mut entry = Entry::new_hash();
        if let Some(RedisValue::Hash(map)) = entry.value.as_redis_value_mut() {
            for (f, v) in fields {
                map.insert(
                    bytes::Bytes::copy_from_slice(f),
                    bytes::Bytes::copy_from_slice(v),
                );
            }
        }
        db.set(&bytes::Bytes::copy_from_slice(key), entry);
        db
    }

    fn get_key(db: &mut Database, key: &[u8]) -> Option<bytes::Bytes> {
        let mut selected = 0usize;
        let args = framevec![Frame::BulkString(bytes::Bytes::copy_from_slice(key))];
        match crate::command::dispatch(db, b"GET", &args, &mut selected, 16) {
            DispatchResult::Response(Frame::BulkString(v)) => Some(v),
            _ => None,
        }
    }

    // ── SWAPDB replay intercept ───────────────────────────────────────────────

    /// SWAPDB during WAL replay must exchange the two databases.
    #[test]
    fn replay_swapdb_exchanges_databases() {
        let engine = DispatchReplayEngine::new();
        let mut databases = vec![
            make_db_with_key(b"key_a", b"val_a"), // db-0
            make_db_with_key(b"key_b", b"val_b"), // db-1
        ];
        let mut selected = 0usize;
        let args = framevec![
            Frame::BulkString(bytes::Bytes::from_static(b"0")),
            Frame::BulkString(bytes::Bytes::from_static(b"1")),
        ];
        engine.replay_command(&mut databases, b"SWAPDB", &args, &mut selected);

        // After swap: db-0 has key_b, db-1 has key_a.
        assert_eq!(
            get_key(&mut databases[0], b"key_b").as_deref(),
            Some(b"val_b".as_ref()),
            "db-0 should have key_b after SWAPDB replay"
        );
        assert_eq!(
            get_key(&mut databases[1], b"key_a").as_deref(),
            Some(b"val_a".as_ref()),
            "db-1 should have key_a after SWAPDB replay"
        );
    }

    /// moon#1232 (REVIEW7 R1): a replayed SWAPDB counts one keyspace change, as
    /// redis 7.0.15 counts it when it loads its AOF (measured: SET, SWAPDB,
    /// SET replayed at boot -> `rdb_changes_since_last_save:3`).
    #[test]
    fn replay_swapdb_counts_one_change() {
        use crate::admin::metrics_setup::keyspace_changes_on_this_thread as mine;
        let engine = DispatchReplayEngine::new();
        let mut databases = vec![make_db_with_key(b"a", b"1"), Database::new()];
        let mut selected = 0usize;
        let args = framevec![
            Frame::BulkString(bytes::Bytes::from_static(b"0")),
            Frame::BulkString(bytes::Bytes::from_static(b"1")),
        ];
        let before = mine();
        engine.replay_command(&mut databases, b"SWAPDB", &args, &mut selected);
        assert_eq!(mine() - before, 1);
    }

    // ── EXPIRE<=0 replay / propagation guard ──────────────────────────────────

    /// P0 propagation guard: WAL replay of `EXPIRE k -1` (non-positive TTL) must
    /// DELETE the key, exactly as the live handler now does. Replay re-dispatches
    /// the raw command, so a WAL-recovered replica stays consistent with the
    /// master. Before the EXPIRE<=0 fix this failed (replay kept the key because
    /// the handler returned an error and mutated nothing).
    #[test]
    fn replay_expire_nonpositive_deletes_key() {
        let engine = DispatchReplayEngine::new();
        let mut databases = vec![make_db_with_key(b"k", b"v")];
        let mut selected = 0usize;
        assert_eq!(
            get_key(&mut databases[0], b"k").as_deref(),
            Some(b"v".as_ref()),
            "precondition: key present before replay"
        );

        let args = framevec![
            Frame::BulkString(bytes::Bytes::from_static(b"k")),
            Frame::BulkString(bytes::Bytes::from_static(b"-1")),
        ];
        engine.replay_command(&mut databases, b"EXPIRE", &args, &mut selected);

        assert_eq!(
            get_key(&mut databases[0], b"k"),
            None,
            "replay of EXPIRE k -1 must delete the key (no master/replica divergence)"
        );
    }

    /// Sibling anchor: EXPIREAT with a past timestamp already deletes on replay.
    /// Confirms the EXPIRE fix matches the established EXPIREAT propagation.
    #[test]
    fn replay_expireat_past_deletes_key() {
        let engine = DispatchReplayEngine::new();
        let mut databases = vec![make_db_with_key(b"k", b"v")];
        let mut selected = 0usize;
        let args = framevec![
            Frame::BulkString(bytes::Bytes::from_static(b"k")),
            Frame::BulkString(bytes::Bytes::from_static(b"-1")),
        ];
        engine.replay_command(&mut databases, b"EXPIREAT", &args, &mut selected);
        assert_eq!(
            get_key(&mut databases[0], b"k"),
            None,
            "replay of EXPIREAT k -1 must delete the key"
        );
    }

    /// Same-index SWAPDB is a no-op during replay.
    #[test]
    fn replay_swapdb_same_index_noop() {
        let engine = DispatchReplayEngine::new();
        let mut databases = vec![make_db_with_key(b"mykey", b"myval"), Database::new()];
        let mut selected = 0usize;
        let args = framevec![
            Frame::BulkString(bytes::Bytes::from_static(b"0")),
            Frame::BulkString(bytes::Bytes::from_static(b"0")),
        ];
        engine.replay_command(&mut databases, b"SWAPDB", &args, &mut selected);
        assert_eq!(
            get_key(&mut databases[0], b"mykey").as_deref(),
            Some(b"myval".as_ref()),
            "db-0 should be unchanged after same-index SWAPDB replay"
        );
    }

    /// Out-of-range SWAPDB silently skips during replay (no panic).
    #[test]
    fn replay_swapdb_out_of_range_skips() {
        let engine = DispatchReplayEngine::new();
        let mut databases = vec![make_db_with_key(b"mykey", b"myval"), Database::new()];
        let mut selected = 0usize;
        let args = framevec![
            Frame::BulkString(bytes::Bytes::from_static(b"0")),
            Frame::BulkString(bytes::Bytes::from_static(b"99")),
        ];
        // Must not panic.
        engine.replay_command(&mut databases, b"SWAPDB", &args, &mut selected);
        assert_eq!(
            get_key(&mut databases[0], b"mykey").as_deref(),
            Some(b"myval".as_ref()),
            "db-0 should be unchanged after out-of-range SWAPDB replay"
        );
    }

    // ── HEXPIRE-family replay intercepts (phase 200) ─────────────────────────
    //
    // BGREWRITEAOF emits `HSET k f v` followed by `HPEXPIREAT k abs_ms FIELDS
    // 1 f` for every TTL'd field. The replay engine intercepts these commands
    // before they reach `command::dispatch` (where phase 196 will add user-
    // facing handlers) and routes them directly to `Database::hash_set_field_ttl`.

    #[test]
    fn replay_hpexpireat_sets_field_ttl() {
        let engine = DispatchReplayEngine::new();
        let mut databases = vec![make_db_with_hash(b"h", &[(b"f1", b"v1")])];
        let mut selected = 0usize;
        let abs_ms = databases[0].now_ms() + 60_000;
        let args = framevec![
            Frame::BulkString(bytes::Bytes::from_static(b"h")),
            Frame::BulkString(bytes::Bytes::copy_from_slice(abs_ms.to_string().as_bytes())),
            Frame::BulkString(bytes::Bytes::from_static(b"FIELDS")),
            Frame::BulkString(bytes::Bytes::from_static(b"1")),
            Frame::BulkString(bytes::Bytes::from_static(b"f1")),
        ];
        engine.replay_command(&mut databases, b"HPEXPIREAT", &args, &mut selected);
        assert_eq!(
            databases[0].hash_get_field_ttl_ms(b"h", b"f1"),
            Some(abs_ms),
            "HPEXPIREAT replay must set the field TTL on the live database"
        );
    }

    #[test]
    fn replay_hpexpireat_handles_multiple_fields() {
        let engine = DispatchReplayEngine::new();
        let mut databases = vec![make_db_with_hash(b"h", &[(b"a", b"1"), (b"b", b"2")])];
        let mut selected = 0usize;
        let abs_ms = databases[0].now_ms() + 30_000;
        let args = framevec![
            Frame::BulkString(bytes::Bytes::from_static(b"h")),
            Frame::BulkString(bytes::Bytes::copy_from_slice(abs_ms.to_string().as_bytes())),
            Frame::BulkString(bytes::Bytes::from_static(b"FIELDS")),
            Frame::BulkString(bytes::Bytes::from_static(b"2")),
            Frame::BulkString(bytes::Bytes::from_static(b"a")),
            Frame::BulkString(bytes::Bytes::from_static(b"b")),
        ];
        engine.replay_command(&mut databases, b"HPEXPIREAT", &args, &mut selected);
        assert_eq!(databases[0].hash_get_field_ttl_ms(b"h", b"a"), Some(abs_ms));
        assert_eq!(databases[0].hash_get_field_ttl_ms(b"h", b"b"), Some(abs_ms));
    }

    #[test]
    fn replay_hpersist_removes_field_ttl() {
        let engine = DispatchReplayEngine::new();
        let mut databases = vec![make_db_with_hash(b"h", &[(b"f", b"v")])];
        let mut selected = 0usize;
        let abs_ms = databases[0].now_ms() + 60_000;
        databases[0]
            .hash_set_field_ttl(b"h", b"f", abs_ms, HashTtlCond::Always)
            .unwrap();

        let args = framevec![
            Frame::BulkString(bytes::Bytes::from_static(b"h")),
            Frame::BulkString(bytes::Bytes::from_static(b"FIELDS")),
            Frame::BulkString(bytes::Bytes::from_static(b"1")),
            Frame::BulkString(bytes::Bytes::from_static(b"f")),
        ];
        engine.replay_command(&mut databases, b"HPERSIST", &args, &mut selected);
        assert_eq!(
            databases[0].hash_get_field_ttl_ms(b"h", b"f"),
            None,
            "HPERSIST replay must drop the field TTL"
        );
    }

    #[test]
    fn replay_hexpire_seconds_form_converts_to_abs_ms() {
        let engine = DispatchReplayEngine::new();
        let mut databases = vec![make_db_with_hash(b"h", &[(b"f", b"v")])];
        let mut selected = 0usize;
        let now = databases[0].now_ms();
        let args = framevec![
            Frame::BulkString(bytes::Bytes::from_static(b"h")),
            Frame::BulkString(bytes::Bytes::from_static(b"60")), // 60s
            Frame::BulkString(bytes::Bytes::from_static(b"FIELDS")),
            Frame::BulkString(bytes::Bytes::from_static(b"1")),
            Frame::BulkString(bytes::Bytes::from_static(b"f")),
        ];
        engine.replay_command(&mut databases, b"HEXPIRE", &args, &mut selected);
        let got = databases[0].hash_get_field_ttl_ms(b"h", b"f").unwrap();
        let drift = got.saturating_sub(now + 60_000);
        assert!(
            drift < 1_000,
            "HEXPIRE replay should land within ~1s of now+60s; drift={}",
            drift
        );
    }

    #[test]
    fn replay_hpexpireat_skips_nx_xx_gt_lt_token() {
        let engine = DispatchReplayEngine::new();
        let mut databases = vec![make_db_with_hash(b"h", &[(b"f", b"v")])];
        let mut selected = 0usize;
        let abs_ms = databases[0].now_ms() + 90_000;
        let args = framevec![
            Frame::BulkString(bytes::Bytes::from_static(b"h")),
            Frame::BulkString(bytes::Bytes::copy_from_slice(abs_ms.to_string().as_bytes())),
            Frame::BulkString(bytes::Bytes::from_static(b"GT")),
            Frame::BulkString(bytes::Bytes::from_static(b"FIELDS")),
            Frame::BulkString(bytes::Bytes::from_static(b"1")),
            Frame::BulkString(bytes::Bytes::from_static(b"f")),
        ];
        engine.replay_command(&mut databases, b"HPEXPIREAT", &args, &mut selected);
        assert_eq!(
            databases[0].hash_get_field_ttl_ms(b"h", b"f"),
            Some(abs_ms),
            "replay must accept the recorded TTL irrespective of NX/XX/GT/LT"
        );
    }

    // ── ReplayRoute (moon#1018) ───────────────────────────────────────────────

    /// Each replay path reports where the record went, so recovery counts KV
    /// history by what replay did rather than by a list of names. Only a
    /// record that reached the keyspace is `Keyspace`, including one a
    /// handler refused (arity, WRONGTYPE): a handler ran.
    #[test]
    fn every_replay_path_reports_its_route() {
        let engine = DispatchReplayEngine::new();
        let mut dbs: Vec<Database> = (0..2).map(|_| Database::new()).collect();
        let mut sel = 0usize;
        let mut route =
            |cmd: &[u8], args: &[Frame]| engine.replay_command(&mut dbs, cmd, args, &mut sel);

        assert_eq!(
            route(b"SET", &[bulk(b"k"), bulk(b"v")]),
            ReplayRoute::Keyspace
        );
        assert_eq!(
            route(b"GET", &[]),
            ReplayRoute::Keyspace,
            "arity error: a handler ran"
        );
        assert_eq!(
            route(b"SWAPDB", &[bulk(b"0"), bulk(b"1")]),
            ReplayRoute::Keyspace
        );
        assert_eq!(route(b"FLUSHALL", &[]), ReplayRoute::Keyspace);
        assert_eq!(
            route(
                b"HPERSIST",
                &[bulk(b"h"), bulk(b"FIELDS"), bulk(b"1"), bulk(b"f")]
            ),
            ReplayRoute::Keyspace
        );

        assert_eq!(
            route(b"MOON.COLDCUT", &[bulk(b"1")]),
            ReplayRoute::ColdPlane
        );
        assert_eq!(route(b"moon.spilled", &[]), ReplayRoute::ColdPlane);

        // Without the `graph` feature KV dispatch has no GRAPH.* handler, so
        // the record is unhandled. Either way it is not KV history.
        let graph = route(b"GRAPH.CREATE", &[bulk(b"g")]);
        #[cfg(feature = "graph")]
        assert_eq!(graph, ReplayRoute::Graph);
        #[cfg(not(feature = "graph"))]
        assert_eq!(graph, ReplayRoute::Unhandled);
        assert!(!graph.is_kv_history());

        assert_eq!(
            route(b"MOON.FUTUREPLANE", &[bulk(b"x")]),
            ReplayRoute::Unhandled
        );

        assert!(ReplayRoute::Keyspace.is_kv_history());
        for r in [
            ReplayRoute::ColdPlane,
            ReplayRoute::Graph,
            ReplayRoute::Unhandled,
        ] {
            assert!(!r.is_kv_history(), "{r:?} is not KV history");
        }
    }

    /// MOVE and `COPY ... DB n` replay through the two-db intercept, not
    /// `command::dispatch`, and are KV history like every other keyspace
    /// write: a WAL carrying them is the KV authority. A record the intercept
    /// refuses (destination db this server lacks, bad arity) still went to a
    /// keyspace handler, so it is `Keyspace` too, as a refused SWAPDB is.
    #[test]
    fn move_and_copy_db_replay_route_is_keyspace() {
        let engine = DispatchReplayEngine::new();
        let mut dbs = sixteen_dbs();
        put(&mut dbs[0], b"k", b"v", 0);
        let mut sel = 0usize;
        let mut route =
            |cmd: &[u8], args: &[Frame]| engine.replay_command(&mut dbs, cmd, args, &mut sel);

        assert_eq!(
            route(b"COPY", &[bulk(b"k"), bulk(b"k2"), bulk(b"DB"), bulk(b"5")]),
            ReplayRoute::Keyspace,
            "COPY ... DB n"
        );
        assert_eq!(
            route(b"move", &[bulk(b"k"), bulk(b"3")]),
            ReplayRoute::Keyspace,
            "MOVE"
        );
        assert_eq!(
            route(b"MOVE", &[bulk(b"k"), bulk(b"99")]),
            ReplayRoute::Keyspace,
            "MOVE refused: destination db out of range"
        );
        assert_eq!(
            route(
                b"COPY",
                &[bulk(b"k"), bulk(b"k2"), bulk(b"DB"), bulk(b"99")]
            ),
            ReplayRoute::Keyspace,
            "COPY refused: destination db out of range"
        );
        assert_eq!(
            route(b"MOVE", &[bulk(b"k")]),
            ReplayRoute::Keyspace,
            "MOVE refused: arity"
        );
        assert_eq!(get_key(&mut dbs[3], b"k").as_deref(), Some(b"v".as_ref()));
        assert_eq!(get_key(&mut dbs[5], b"k2").as_deref(), Some(b"v".as_ref()));
    }

    // ── MOVE / COPY ... DB n replay intercept (moon#1046) ────────────────────
    //
    // Both commands need the source AND the destination database; the
    // single-db `command::dispatch` can reach only one. Replay must apply them
    // with the same core helpers the live two-db intercept uses.

    fn bulk(b: &[u8]) -> Frame {
        Frame::BulkString(bytes::Bytes::copy_from_slice(b))
    }

    fn sixteen_dbs() -> Vec<Database> {
        (0..16).map(|_| Database::new()).collect()
    }

    fn put(db: &mut Database, key: &[u8], value: &[u8], expires_at_ms: u64) {
        let mut entry = Entry::new_string(bytes::Bytes::copy_from_slice(value));
        entry.set_expires_at_ms(expires_at_ms);
        db.set(&bytes::Bytes::copy_from_slice(key), entry);
    }

    fn ttl_of(db: &mut Database, key: &[u8]) -> Option<u64> {
        db.get(key).map(|e| e.expires_at_ms())
    }

    #[test]
    fn replay_move_relocates_key_and_keeps_ttl() {
        let engine = DispatchReplayEngine::new();
        let mut dbs = sixteen_dbs();
        let at = dbs[0].now_ms() + 60_000;
        put(&mut dbs[0], b"k", b"v", at);
        let mut selected = 0usize;
        engine.replay_command(&mut dbs, b"MOVE", &[bulk(b"k"), bulk(b"3")], &mut selected);
        assert_eq!(
            get_key(&mut dbs[0], b"k"),
            None,
            "MOVE must leave the source db"
        );
        assert_eq!(get_key(&mut dbs[3], b"k").as_deref(), Some(b"v".as_ref()));
        assert_eq!(ttl_of(&mut dbs[3], b"k"), Some(at), "MOVE carries the TTL");
        assert_eq!(selected, 0, "MOVE must not change the replay db context");
    }

    #[test]
    fn replay_move_uses_selected_db_as_source() {
        let engine = DispatchReplayEngine::new();
        let mut dbs = sixteen_dbs();
        put(&mut dbs[7], b"k", b"v7", 0);
        put(&mut dbs[0], b"k", b"v0", 0);
        let mut selected = 7usize;
        engine.replay_command(&mut dbs, b"MOVE", &[bulk(b"k"), bulk(b"2")], &mut selected);
        assert_eq!(get_key(&mut dbs[7], b"k"), None);
        assert_eq!(get_key(&mut dbs[2], b"k").as_deref(), Some(b"v7".as_ref()));
        assert_eq!(
            get_key(&mut dbs[0], b"k").as_deref(),
            Some(b"v0".as_ref()),
            "db 0 is not the source when the record was logged under SELECT 7"
        );
    }

    #[test]
    fn replay_move_onto_existing_key_is_noop() {
        let engine = DispatchReplayEngine::new();
        let mut dbs = sixteen_dbs();
        put(&mut dbs[0], b"k", b"src", 0);
        put(&mut dbs[3], b"k", b"dst", 0);
        let mut selected = 0usize;
        engine.replay_command(&mut dbs, b"MOVE", &[bulk(b"k"), bulk(b"3")], &mut selected);
        assert_eq!(get_key(&mut dbs[0], b"k").as_deref(), Some(b"src".as_ref()));
        assert_eq!(get_key(&mut dbs[3], b"k").as_deref(), Some(b"dst".as_ref()));
    }

    /// Re-replaying a MOVE that was already applied changes nothing: the
    /// source no longer holds the key.
    #[test]
    fn replay_move_twice_is_idempotent() {
        let engine = DispatchReplayEngine::new();
        let mut dbs = sixteen_dbs();
        put(&mut dbs[0], b"k", b"v", 0);
        let mut selected = 0usize;
        let args = [bulk(b"k"), bulk(b"3")];
        engine.replay_command(&mut dbs, b"MOVE", &args, &mut selected);
        engine.replay_command(&mut dbs, b"MOVE", &args, &mut selected);
        assert_eq!(get_key(&mut dbs[0], b"k"), None);
        assert_eq!(get_key(&mut dbs[3], b"k").as_deref(), Some(b"v".as_ref()));
    }

    /// A record naming a db this server does not have (restarted with fewer
    /// `--databases`) is skipped without a panic and without touching the key.
    #[test]
    fn replay_move_and_copy_out_of_range_db_skip() {
        let engine = DispatchReplayEngine::new();
        let mut dbs = sixteen_dbs();
        put(&mut dbs[0], b"k", b"v", 0);
        let mut selected = 0usize;
        engine.replay_command(&mut dbs, b"MOVE", &[bulk(b"k"), bulk(b"99")], &mut selected);
        engine.replay_command(
            &mut dbs,
            b"COPY",
            &[bulk(b"k"), bulk(b"k2"), bulk(b"DB"), bulk(b"99")],
            &mut selected,
        );
        assert_eq!(get_key(&mut dbs[0], b"k").as_deref(), Some(b"v".as_ref()));
        assert_eq!(get_key(&mut dbs[0], b"k2"), None);
        assert_eq!(dbs.iter().map(Database::len).sum::<usize>(), 1);
    }

    #[test]
    fn replay_copy_db_writes_the_destination_db() {
        let engine = DispatchReplayEngine::new();
        let mut dbs = sixteen_dbs();
        let at = dbs[0].now_ms() + 60_000;
        put(&mut dbs[0], b"k", b"v", at);
        let mut selected = 0usize;
        engine.replay_command(
            &mut dbs,
            b"COPY",
            &[bulk(b"k"), bulk(b"k2"), bulk(b"DB"), bulk(b"5")],
            &mut selected,
        );
        assert_eq!(get_key(&mut dbs[0], b"k").as_deref(), Some(b"v".as_ref()));
        assert_eq!(get_key(&mut dbs[5], b"k2").as_deref(), Some(b"v".as_ref()));
        assert_eq!(ttl_of(&mut dbs[5], b"k2"), Some(at), "COPY carries the TTL");
        assert_eq!(
            get_key(&mut dbs[0], b"k2"),
            None,
            "a COPY ... DB 5 must not land in the source db"
        );
    }

    #[test]
    fn replay_copy_db_honours_replace() {
        let engine = DispatchReplayEngine::new();
        let mut dbs = sixteen_dbs();
        put(&mut dbs[0], b"a", b"new", 0);
        put(&mut dbs[5], b"b", b"old", 0);
        let mut selected = 0usize;
        let no_replace = [bulk(b"a"), bulk(b"b"), bulk(b"DB"), bulk(b"5")];
        engine.replay_command(&mut dbs, b"COPY", &no_replace, &mut selected);
        assert_eq!(
            get_key(&mut dbs[5], b"b").as_deref(),
            Some(b"old".as_ref()),
            "without REPLACE an existing destination key is kept"
        );
        let replace = [
            bulk(b"a"),
            bulk(b"b"),
            bulk(b"DB"),
            bulk(b"5"),
            bulk(b"REPLACE"),
        ];
        engine.replay_command(&mut dbs, b"COPY", &replace, &mut selected);
        assert_eq!(get_key(&mut dbs[5], b"b").as_deref(), Some(b"new".as_ref()));
    }

    /// `COPY ... DB <selected>` and a COPY without a DB clause stay on the
    /// single-db path.
    #[test]
    fn replay_copy_same_db_still_copies_in_place() {
        let engine = DispatchReplayEngine::new();
        let mut dbs = sixteen_dbs();
        put(&mut dbs[2], b"a", b"v", 0);
        let mut selected = 2usize;
        engine.replay_command(
            &mut dbs,
            b"COPY",
            &[bulk(b"a"), bulk(b"b"), bulk(b"DB"), bulk(b"2")],
            &mut selected,
        );
        engine.replay_command(&mut dbs, b"COPY", &[bulk(b"a"), bulk(b"c")], &mut selected);
        assert_eq!(get_key(&mut dbs[2], b"b").as_deref(), Some(b"v".as_ref()));
        assert_eq!(get_key(&mut dbs[2], b"c").as_deref(), Some(b"v".as_ref()));
        assert_eq!(dbs.iter().map(Database::len).sum::<usize>(), 3);
    }
}
