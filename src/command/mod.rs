pub mod acl;
pub mod cdc;
pub mod client;
#[cfg(test)]
mod cold_parity_tests;
pub mod config;
pub mod connection;
pub mod debug_digest;
pub mod dump_restore;
#[cfg(test)]
mod encoding_matrix;
pub mod functions;
pub mod geo;
#[cfg(feature = "graph")]
pub mod graph;
pub mod hash;
pub mod help_text;
pub mod helpers;
pub mod hll;
pub mod identity;
pub mod info_reclamation;
pub mod info_sections;
pub mod introspect;
pub mod json;
pub mod key;
pub mod key_extra;
pub mod keyspace;
pub(crate) mod keyspace_changes;
pub mod list;
pub mod metadata;
pub mod module_cmd;
pub mod mq;
pub mod persistence;
pub mod scan_options;
pub mod server_admin;
pub mod set;
pub mod sorted_set;
pub mod stream;
pub mod string;
pub mod temporal;
pub mod transaction;
pub mod vector_search;
pub mod workspace;
// NOTE: ACL is an intercepted command handled at the connection level (like AUTH/BGSAVE),
// not dispatched through the dispatch() function below.

use bytes::Bytes;

use crate::protocol::Frame;
use crate::storage::Database;
use keyspace_changes::{Rule, counted};

/// Result of command dispatch.
pub enum DispatchResult {
    /// Normal response to send back to the client.
    Response(Frame),
    /// Response to send, then close the connection (QUIT).
    Quit(Frame),
}

impl DispatchResult {
    /// True when the dispatched command produced an error reply.
    ///
    /// Borrow-only, deliberately. The monoio local write path asks this after
    /// every dispatch to decide whether to run the auto-index / auto-delete
    /// side effects, and it used to answer it by CLONING the whole reply first:
    ///
    /// ```text
    /// let response_frame = match &result {
    ///     DispatchResult::Response(f) | DispatchResult::Quit(f) => f.clone(),
    /// };
    /// let is_error = matches!(response_frame, Frame::Error(_));
    /// ```
    ///
    /// `response_frame` had exactly those two occurrences, so the clone existed
    /// only to test one discriminant. For an `Array` reply that is a deep clone:
    /// a fresh `FrameVec` box plus one `Bytes` refcount bump per element, plus
    /// the matching drops — per command, on the local write path.
    #[inline]
    #[must_use]
    pub fn is_error(&self) -> bool {
        matches!(
            self,
            DispatchResult::Response(Frame::Error(_)) | DispatchResult::Quit(Frame::Error(_))
        )
    }

    /// True when `dispatch` has no handler for the command, so nothing ran:
    /// the reply is [`err_unknown`]'s. Every other error, arity and WRONGTYPE
    /// included, came from a handler that did run.
    ///
    /// WAL replay asks this to tell a record it APPLIED to the keyspace from
    /// one it could not (moon#1018: only the former is KV history).
    #[inline]
    #[must_use]
    pub fn is_unknown_command(&self) -> bool {
        matches!(
            self,
            DispatchResult::Response(Frame::Error(e)) if e.starts_with(ERR_UNKNOWN_COMMAND_PREFIX)
        )
    }
}

/// The fixed head of [`err_unknown`]'s reply. [`DispatchResult::is_unknown_command`]
/// matches on it, so the two must not drift (pinned by a unit test).
const ERR_UNKNOWN_COMMAND_PREFIX: &[u8] = b"ERR unknown command '";

/// Upper bound for the with-duplicates (negative COUNT) arms of
/// SRANDMEMBER / HRANDFIELD / ZRANDMEMBER. Redis returns exactly |COUNT|
/// elements; Moon honors that up to this cap and returns an error beyond it —
/// never a silently short reply. An unchecked |COUNT| would let one command
/// drive an arbitrarily large `Vec::with_capacity` (i64::MIN → allocator
/// abort), and the previous relative cap (`len() * 10`) silently truncated
/// legitimate requests on small collections.
pub(crate) const RAND_DUP_COUNT_MAX: usize = 1 << 20;

/// Error returned when a negative COUNT exceeds [`RAND_DUP_COUNT_MAX`].
pub(crate) const ERR_RAND_COUNT_RANGE: &[u8] = b"ERR COUNT is out of range";

/// Dispatch a pre-extracted command to the appropriate handler.
///
/// Uses two-level dispatch: match on `(command_length, first_byte_lowercase)` to narrow
/// to 1-5 candidates, then do final `eq_ignore_ascii_case` check. This gives O(1)
/// dispatch vs the previous O(N) linear if-chain (~15ns vs ~60-150ns).
pub fn dispatch(
    db: &mut Database,
    cmd: &[u8],
    args: &[Frame],
    selected_db: &mut usize,
    db_count: usize,
) -> DispatchResult {
    // Metrics recording is owned by the handler layer (handler_single,
    // handler_sharded, handler_monoio) which has the full timing context
    // needed for slowlog. Recording here would double-count.
    dispatch_inner(db, cmd, args, selected_db, db_count)
}

/// moon#875: if the command just executed raised the cold-fault flag — it
/// read a key that is INDEXED in the cold tier but whose bytes could not be
/// produced — its reply becomes `-IOERR`, never the nil/0/empty that a
/// genuinely absent key produces. The fabricating accessors already refuse
/// before mutating and consume the flag themselves; this is the catch-all
/// for every `Database::get`-shaped read, which has no error channel of its
/// own. One relaxed load per command when nothing is pending.
///
/// The three dispatch paths: this gates `dispatch` and `dispatch_read`;
/// `server::conn::try_inline_dispatch` never reads the cold tier (it stands
/// down to generic dispatch on any cold location), so it cannot raise the
/// flag and needs no gate.
#[inline]
fn cold_fault_gate(db: &Database, result: DispatchResult) -> DispatchResult {
    if db.take_cold_fault().is_none() {
        return result;
    }
    match result {
        DispatchResult::Response(_) => DispatchResult::Response(Database::cold_fault_error()),
        quit @ DispatchResult::Quit(_) => quit,
    }
}

fn dispatch_inner(
    db: &mut Database,
    cmd: &[u8],
    args: &[Frame],
    selected_db: &mut usize,
    db_count: usize,
) -> DispatchResult {
    let result = dispatch_inner_unchecked(db, cmd, args, selected_db, db_count);
    cold_fault_gate(db, result)
}

fn dispatch_inner_unchecked(
    db: &mut Database,
    cmd: &[u8],
    args: &[Frame],
    selected_db: &mut usize,
    db_count: usize,
) -> DispatchResult {
    let len = cmd.len();
    if len == 0 {
        return DispatchResult::Response(err_unknown(cmd, args));
    }
    let b0 = cmd[0] | 0x20; // lowercase first byte

    // moon#1299: a write of a key an open cross-store TXN holds is refused
    // (`-TXNCONFLICT`) — the TXN's ABORT would otherwise restore its
    // pre-image over this write. The same funnel as the COW capture below;
    // one thread-local load while no TXN on this shard holds a key.
    if let Some(refused) = crate::transaction::isolation::check_write(*selected_db, cmd, args) {
        return DispatchResult::Response(refused);
    }

    // moon#558: snapshot copy-on-write for LOCAL writes. `dispatch` is the
    // single point every non-routed write path funnels through (monoio local
    // arm, tokio sharded local arm, handler_single, both MULTI/EXEC
    // executors, the coordinator scatter arms) — none of them can see the
    // event loop's `&mut Option<SnapshotState>`, so none of them could reach
    // `spsc_handler::cow_intercept`. Without this an `INCR` issued while a
    // BGSAVE is in flight is serialized at its POST-write value and the WAL
    // replays the same `INCR` on top of it at recovery.
    //
    // One thread-local `bool` load when no snapshot is armed; everything
    // else (the `is_write` lookup, the key extraction, the entry clone) is
    // behind that gate.
    crate::persistence::snapshot_cow::capture_dispatch_pre_image(db, *selected_db, cmd, args);

    // Hot-key sampling: tick() is one relaxed fetch_add; the O(K) sketch
    // update only runs on 1-in-64 keyed commands, keeping the amortized
    // dispatch cost well under the hot-path allocation budget.
    if db.hot_keys().tick() {
        if let Some(key) = crate::server::conn::shared::extract_primary_key(cmd, args) {
            db.hot_keys().observe(key);
        }
    }

    #[inline(always)]
    fn resp(f: Frame) -> DispatchResult {
        DispatchResult::Response(f)
    }

    // No other command starts with a `j`.
    if b0 == b'j'
        && let Some(reply) = json::dispatch(db, cmd, args)
    {
        return resp(reply);
    }

    match (len, b0) {
        // 3-letter commands
        (3, b'l') => {
            // LCS
            if cmd.eq_ignore_ascii_case(b"LCS") {
                return resp(string::lcs(db, args));
            }
        }
        (3, b'd') => {
            // DEL
            if cmd.eq_ignore_ascii_case(b"DEL") {
                return resp(key::del(db, args));
            }
        }
        (3, b'g') => {
            // GET
            if cmd.eq_ignore_ascii_case(b"GET") {
                return resp(string::get(db, args));
            }
        }
        (3, b's') => {
            // SET
            if cmd.eq_ignore_ascii_case(b"SET") {
                return resp(string::set(db, args));
            }
        }
        (3, b't') => {
            // TTL
            if cmd.eq_ignore_ascii_case(b"TTL") {
                return resp(key::ttl(db, args));
            }
        }
        // 4-letter commands
        (4, b'c') => {
            // COPY
            if cmd.eq_ignore_ascii_case(b"COPY") {
                return resp(key_extra::copy(db, args));
            }
        }
        (4, b'd') => {
            // DECR DUMP
            if cmd.eq_ignore_ascii_case(b"DECR") {
                return resp(string::decr(db, args));
            }
            // DUMP is also served by `dispatch_read` -- the monoio handler
            // branches on `metadata::is_write`, and DUMP is readonly, so the
            // read arm is the one a live server actually reaches. This arm
            // still matters: the cross-shard SPSC path and the tokio handler
            // come through here.
            if cmd.eq_ignore_ascii_case(b"DUMP") {
                return resp(dump_restore::dump(db, args));
            }
        }
        (4, b'e') => {
            // ECHO
            if cmd.eq_ignore_ascii_case(b"ECHO") {
                return resp(connection::echo(args));
            }
        }
        (4, b'h') => {
            // HSET HGET HDEL HLEN HTTL
            if cmd.eq_ignore_ascii_case(b"HSET") {
                return resp(counted(db, args, Rule::Pairs, hash::hset));
            }
            if cmd.eq_ignore_ascii_case(b"HGET") {
                return resp(hash::hget(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"HDEL") {
                return resp(counted(db, args, Rule::Int, hash::hdel));
            }
            if cmd.eq_ignore_ascii_case(b"HLEN") {
                return resp(hash::hlen(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"HTTL") {
                return resp(hash::httl(db, args));
            }
        }
        (4, b'i') => {
            // INCR INFO
            if cmd.eq_ignore_ascii_case(b"INCR") {
                return resp(string::incr(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"INFO") {
                return resp(connection::info(db, args));
            }
        }
        (4, b'k') => {
            // KEYS
            if cmd.eq_ignore_ascii_case(b"KEYS") {
                return resp(key::keys(db, args));
            }
        }
        (4, b'l') => {
            // LPOP LLEN LSET LREM LPOS
            if cmd.eq_ignore_ascii_case(b"LPOP") {
                return resp(counted(db, args, Rule::Popped, list::lpop));
            }
            if cmd.eq_ignore_ascii_case(b"LLEN") {
                return resp(list::llen(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"LSET") {
                return resp(counted(db, args, Rule::One, list::lset));
            }
            if cmd.eq_ignore_ascii_case(b"LREM") {
                return resp(counted(db, args, Rule::Int, list::lrem));
            }
            if cmd.eq_ignore_ascii_case(b"LPOS") {
                return resp(list::lpos(db, args));
            }
        }
        (4, b'm') => {
            // MGET MSET MOVE
            if cmd.eq_ignore_ascii_case(b"MGET") {
                return resp(string::mget(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"MSET") {
                return resp(string::mset(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"MOVE") {
                // MOVE is intercepted in every handler before dispatch() is called.
                // This branch is a defensive fallback for the single-db dispatch path
                // (e.g., direct unit-test calls that bypass handler interception).
                // Handler-level interception in handler_single/monoio/sharded/spsc
                // provides the real implementation.
                return resp(Frame::Error(Bytes::from_static(
                    b"ERR MOVE requires handler-level dispatch (cross-db operation)",
                )));
            }
        }
        (4, b'p') => {
            // PING PTTL
            if cmd.eq_ignore_ascii_case(b"PING") {
                return resp(connection::ping(args));
            }
            if cmd.eq_ignore_ascii_case(b"PTTL") {
                return resp(key::pttl(db, args));
            }
        }
        (4, b'q') => {
            // QUIT
            if cmd.eq_ignore_ascii_case(b"QUIT") {
                return DispatchResult::Quit(Frame::SimpleString(Bytes::from_static(b"OK")));
            }
        }
        (4, b'r') => {
            // RPOP
            if cmd.eq_ignore_ascii_case(b"RPOP") {
                return resp(counted(db, args, Rule::Popped, list::rpop));
            }
            // ROLE — answered HERE rather than at the connection layer so a
            // queued ROLE inside MULTI works: EXEC replays the queue through
            // dispatch(), and a connection-layer intercept would have executed
            // ROLE immediately at queue time, dropping it from the EXEC array
            // and shifting every later result index for the client.
            //
            // The replication state comes from the process-global handle every
            // entry point registers (main.rs, listener.rs, embedded.rs), which
            // is the same source INFO reads. Unset (before replication init)
            // yields the master form, matching a `None` ReplicationState.
            if cmd.eq_ignore_ascii_case(b"ROLE") {
                return resp(if args.is_empty() {
                    identity::role(crate::admin::metrics_setup::get_global_repl_state_arc())
                } else {
                    Frame::Error(Bytes::from_static(
                        b"ERR wrong number of arguments for 'role' command",
                    ))
                });
            }
        }
        (4, b's') => {
            // SCAN SADD SREM SPOP
            if cmd.eq_ignore_ascii_case(b"SCAN") {
                return resp(key::scan(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"SADD") {
                return resp(counted(db, args, Rule::Int, set::sadd));
            }
            if cmd.eq_ignore_ascii_case(b"SREM") {
                return resp(counted(db, args, Rule::Int, set::srem));
            }
            if cmd.eq_ignore_ascii_case(b"SPOP") {
                return resp(counted(db, args, Rule::Popped, set::spop));
            }
            if cmd.eq_ignore_ascii_case(b"SORT") {
                return resp(key_extra::sort(db, args));
            }
        }
        (4, b't') => {
            // TYPE TIME
            if cmd.eq_ignore_ascii_case(b"TYPE") {
                return resp(key::type_cmd(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"TIME") {
                return resp(key::time());
            }
        }
        (4, b'x') => {
            // XADD XLEN XDEL XACK
            if cmd.eq_ignore_ascii_case(b"XADD") {
                return resp(counted(db, args, Rule::One, stream::xadd));
            }
            if cmd.eq_ignore_ascii_case(b"XLEN") {
                return resp(stream::xlen(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"XDEL") {
                return resp(counted(db, args, Rule::Int, stream::xdel));
            }
            if cmd.eq_ignore_ascii_case(b"XACK") {
                return resp(counted(db, args, Rule::Int, stream::xack));
            }
        }
        (4, b'z') => {
            // ZADD ZREM
            if cmd.eq_ignore_ascii_case(b"ZADD") {
                return resp(counted(db, args, Rule::ByHandler, sorted_set::zadd));
            }
            if cmd.eq_ignore_ascii_case(b"ZREM") {
                return resp(counted(db, args, Rule::Int, sorted_set::zrem));
            }
        }
        // 5-letter commands
        (5, b'b') => {
            // BITOP
            if cmd.eq_ignore_ascii_case(b"BITOP") {
                return resp(string::bitop(db, args));
            }
        }
        (5, b'd') => {
            // DEBUG
            if cmd.eq_ignore_ascii_case(b"DEBUG") {
                return resp(server_admin::debug(db, args));
            }
        }
        (5, b'g') => {
            // GETEX
            if cmd.eq_ignore_ascii_case(b"GETEX") {
                return resp(string::getex(db, args));
            }
        }
        (5, b'h') => {
            // HMSET HMGET HKEYS HVALS HSCAN HPTTL
            if cmd.eq_ignore_ascii_case(b"HMSET") {
                return resp(counted(db, args, Rule::Pairs, hash::hmset));
            }
            if cmd.eq_ignore_ascii_case(b"HMGET") {
                return resp(hash::hmget(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"HKEYS") {
                return resp(hash::hkeys(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"HVALS") {
                return resp(hash::hvals(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"HSCAN") {
                return resp(hash::hscan(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"HPTTL") {
                return resp(hash::hpttl(db, args));
            }
        }
        (5, b'l') => {
            // LPUSH LTRIM LMOVE
            if cmd.eq_ignore_ascii_case(b"LPUSH") {
                return resp(counted(db, args, Rule::Pushed, list::lpush));
            }
            if cmd.eq_ignore_ascii_case(b"LTRIM") {
                return resp(counted(db, args, Rule::ByHandler, list::ltrim));
            }
            if cmd.eq_ignore_ascii_case(b"LMOVE") {
                return resp(counted(db, args, Rule::One, list::lmove));
            }
            if cmd.eq_ignore_ascii_case(b"LMPOP") {
                return resp(counted(db, args, Rule::MultiPopped, list::lmpop));
            }
        }
        (5, b'p') => {
            // PFADD
            if cmd.eq_ignore_ascii_case(b"PFADD") {
                return resp(counted(db, args, Rule::ByHandler, hll::pfadd));
            }
        }
        (5, b'r') => {
            // RPUSH
            if cmd.eq_ignore_ascii_case(b"RPUSH") {
                return resp(counted(db, args, Rule::Pushed, list::rpush));
            }
        }
        (5, b's') => {
            // SETNX SETEX SCARD SDIFF SSCAN
            let b1 = cmd[1] | 0x20;
            match b1 {
                b'e' => {
                    // SETxx
                    if cmd.eq_ignore_ascii_case(b"SETNX") {
                        return resp(string::setnx(db, args));
                    }
                    if cmd.eq_ignore_ascii_case(b"SETEX") {
                        return resp(string::setex(db, args));
                    }
                }
                b'c' => {
                    // SCARD
                    if cmd.eq_ignore_ascii_case(b"SCARD") {
                        return resp(set::scard(db, args));
                    }
                }
                b'd' => {
                    // SDIFF
                    if cmd.eq_ignore_ascii_case(b"SDIFF") {
                        return resp(set::sdiff(db, args));
                    }
                }
                b'm' => {
                    // SMOVE
                    if cmd.eq_ignore_ascii_case(b"SMOVE") {
                        return resp(counted(db, args, Rule::ByHandler, set::smove));
                    }
                }
                b's' => {
                    // SSCAN
                    if cmd.eq_ignore_ascii_case(b"SSCAN") {
                        return resp(set::sscan(db, args));
                    }
                }
                _ => {}
            }
        }
        (5, b'x') => {
            // XTRIM XREAD XINFO
            if cmd.eq_ignore_ascii_case(b"XTRIM") {
                return resp(counted(db, args, Rule::Int, stream::xtrim));
            }
            if cmd.eq_ignore_ascii_case(b"XREAD") {
                return resp(stream::xread(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"XINFO") {
                return resp(stream::xinfo(db, args));
            }
        }
        (5, b'z') => {
            // ZCARD ZRANK ZSCAN
            if cmd.eq_ignore_ascii_case(b"ZCARD") {
                return resp(sorted_set::zcard(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"ZRANK") {
                return resp(sorted_set::zrank(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"ZSCAN") {
                return resp(sorted_set::zscan(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"ZDIFF") {
                return resp(sorted_set::zdiff(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"ZMPOP") {
                return resp(counted(db, args, Rule::MultiPopped, sorted_set::zmpop));
            }
        }
        (5, b't') => {
            // TOUCH
            if cmd.eq_ignore_ascii_case(b"TOUCH") {
                return resp(key::touch(db, args));
            }
        }
        // 6-letter commands
        (6, b'b') => {
            // BITPOS
            if cmd.eq_ignore_ascii_case(b"BITPOS") {
                return resp(string::bitpos(db, args));
            }
        }
        (6, b'a') => {
            // APPEND
            if cmd.eq_ignore_ascii_case(b"APPEND") {
                return resp(string::append(db, args));
            }
        }
        (6, b'd') => {
            // DBSIZE DECRBY
            if cmd.eq_ignore_ascii_case(b"DBSIZE") {
                return resp(key::dbsize(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"DECRBY") {
                return resp(string::decrby(db, args));
            }
        }
        (6, b'e') => {
            // EXISTS EXPIRE
            if cmd.eq_ignore_ascii_case(b"EXISTS") {
                return resp(key::exists(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"EXPIRE") {
                return resp(key::expire(db, args));
            }
        }
        (6, b'g') => {
            // GEOADD GEOPOS GETBIT GETSET GETDEL
            if cmd.eq_ignore_ascii_case(b"GEOADD") {
                return resp(counted(db, args, Rule::ByHandler, geo::geoadd));
            }
            if cmd.eq_ignore_ascii_case(b"GEOPOS") {
                return resp(geo::geopos(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"GETBIT") {
                return resp(string::getbit(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"GETSET") {
                return resp(string::getset(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"GETDEL") {
                return resp(string::getdel(db, args));
            }
        }
        (6, b'h') => {
            // HSETNX HGETEX
            if cmd.eq_ignore_ascii_case(b"HSETNX") {
                return resp(counted(db, args, Rule::Positive, hash::hsetnx));
            }
            if cmd.eq_ignore_ascii_case(b"HGETEX") {
                return resp(counted(db, args, Rule::HGetEx, hash::hgetex));
            }
        }
        (6, b'i') => {
            // INCRBY
            if cmd.eq_ignore_ascii_case(b"INCRBY") {
                return resp(string::incrby(db, args));
            }
        }
        (6, b'l') => {
            // LRANGE LINDEX LPUSHX LOLWUT
            if cmd.eq_ignore_ascii_case(b"LRANGE") {
                return resp(list::lrange(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"LINDEX") {
                return resp(list::lindex(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"LPUSHX") {
                return resp(counted(db, args, Rule::PushedIfExists, list::lpushx));
            }
            if cmd.eq_ignore_ascii_case(b"LOLWUT") {
                return resp(Frame::BulkString(Bytes::from_static(
                    concat!("Moon v", env!("CARGO_PKG_VERSION"), "\n").as_bytes(),
                )));
            }
        }
        (6, b'm') => {
            // MEMORY (USAGE, STATS, DOCTOR, HELP), MODULE, MSETNX
            if cmd.eq_ignore_ascii_case(b"MEMORY") {
                return resp(server_admin::memory(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"MODULE") {
                return resp(module_cmd::module(args));
            }
            if cmd.eq_ignore_ascii_case(b"MSETNX") {
                return resp(string::msetnx(db, args));
            }
        }
        (6, b'o') => {
            // OBJECT
            if cmd.eq_ignore_ascii_case(b"OBJECT") {
                return resp(key::object(db, args));
            }
        }
        (6, b'p') => {
            // PSETEX
            if cmd.eq_ignore_ascii_case(b"PSETEX") {
                return resp(string::psetex(db, args));
            }
        }
        (6, b'r') => {
            // READYZ RENAME
            if cmd.eq_ignore_ascii_case(b"READYZ") {
                return resp(connection::readyz());
            }
            if cmd.eq_ignore_ascii_case(b"RENAME") {
                return resp(counted(db, args, Rule::Rename, key::rename));
            }
            if cmd.eq_ignore_ascii_case(b"RPUSHX") {
                return resp(counted(db, args, Rule::PushedIfExists, list::rpushx));
            }
        }
        (6, b's') => {
            // SELECT STRLEN SUBSTR SINTER SUNION
            let b1 = cmd[1] | 0x20;
            match b1 {
                b'e' => {
                    if cmd.eq_ignore_ascii_case(b"SELECT") {
                        return resp(connection::select(args, selected_db, db_count));
                    }
                    if cmd.eq_ignore_ascii_case(b"SETBIT") {
                        return resp(string::setbit(db, args));
                    }
                }
                b't' => {
                    if cmd.eq_ignore_ascii_case(b"STRLEN") {
                        return resp(string::strlen(db, args));
                    }
                }
                b'i' => {
                    if cmd.eq_ignore_ascii_case(b"SINTER") {
                        return resp(set::sinter(db, args));
                    }
                }
                b'u' => {
                    if cmd.eq_ignore_ascii_case(b"SUNION") {
                        return resp(set::sunion(db, args));
                    }
                    if cmd.eq_ignore_ascii_case(b"SUBSTR") {
                        return resp(string::getrange(db, args));
                    }
                }
                b'w' => {
                    if cmd.eq_ignore_ascii_case(b"SWAPDB") {
                        // SWAPDB is intercepted at the handler layer (handler_monoio,
                        // handler_sharded, handler_single) before reaching dispatch().
                        // WAL replay intercepts it in persistence::replay::replay_command.
                        // If execution reaches here, the caller bypassed those layers —
                        // return an informative error rather than a stale "not implemented".
                        return resp(Frame::Error(Bytes::from_static(
                            b"ERR SWAPDB must be issued at the connection handler level",
                        )));
                    }
                }
                _ => {}
            }
        }
        (6, b'u') => {
            // UNLINK
            if cmd.eq_ignore_ascii_case(b"UNLINK") {
                return resp(key::unlink(db, args));
            }
        }
        (6, b'x') => {
            // XRANGE XGROUP XCLAIM XSETID
            if cmd.eq_ignore_ascii_case(b"XSETID") {
                return resp(counted(db, args, Rule::One, stream::xsetid));
            }
            if cmd.eq_ignore_ascii_case(b"XRANGE") {
                return resp(stream::xrange(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"XGROUP") {
                return resp(counted(db, args, Rule::XGroup, stream::xgroup));
            }
            if cmd.eq_ignore_ascii_case(b"XCLAIM") {
                return resp(counted(db, args, Rule::Claimed, stream::xclaim));
            }
        }
        (6, b'z') => {
            // ZSCORE ZRANGE ZCOUNT
            if cmd.eq_ignore_ascii_case(b"ZSCORE") {
                return resp(sorted_set::zscore(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"ZRANGE") {
                return resp(sorted_set::zrange(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"ZCOUNT") {
                return resp(sorted_set::zcount(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"ZUNION") {
                return resp(sorted_set::zunion(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"ZINTER") {
                return resp(sorted_set::zinter(db, args));
            }
        }
        // 7-letter commands
        (7, b'c') => {
            // COMMAND
            if cmd.eq_ignore_ascii_case(b"COMMAND") {
                return resp(introspect::command(args));
            }
        }
        (7, b'f') => {
            // FLUSHDB
            if cmd.eq_ignore_ascii_case(b"FLUSHDB") {
                // moon#1299: not while any shard holds a key of this db for
                // an open TXN (every flush leg runs through here).
                if let Some(refused) =
                    crate::transaction::isolation::check_flush(false, *selected_db, db_count)
                {
                    return resp(refused);
                }
                return resp(server_admin::flushdb(db, args));
            }
        }
        (7, b'g') => {
            // GEODIST GEOHASH
            if cmd.eq_ignore_ascii_case(b"GEODIST") {
                return resp(geo::geodist(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"GEOHASH") {
                return resp(geo::geohash(db, args));
            }
        }
        (7, b'h') => {
            // HEALTHZ HOTKEYS HGETALL HEXISTS HINCRBY HEXPIRE HGETDEL HSTRLEN
            if cmd.eq_ignore_ascii_case(b"HSTRLEN") {
                return resp(hash::hstrlen(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"HEALTHZ") {
                return resp(connection::healthz());
            }
            if cmd.eq_ignore_ascii_case(b"HOTKEYS") {
                return resp(server_admin::hotkeys(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"HGETALL") {
                return resp(hash::hgetall(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"HEXISTS") {
                return resp(hash::hexists(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"HINCRBY") {
                return resp(counted(db, args, Rule::One, hash::hincrby));
            }
            if cmd.eq_ignore_ascii_case(b"HEXPIRE") {
                return resp(counted(db, args, Rule::FieldCodes, hash::hexpire));
            }
            if cmd.eq_ignore_ascii_case(b"HGETDEL") {
                return resp(counted(db, args, Rule::NonNull, hash::hgetdel));
            }
        }
        (7, b'l') => {
            // LINSERT
            if cmd.eq_ignore_ascii_case(b"LINSERT") {
                return resp(counted(db, args, Rule::Positive, list::linsert));
            }
        }
        (7, b'p') => {
            // PEXPIRE PERSIST
            if cmd.eq_ignore_ascii_case(b"PEXPIRE") {
                return resp(key::pexpire(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"PERSIST") {
                return resp(key::persist(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"PFCOUNT") {
                return resp(hll::pfcount(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"PFMERGE") {
                return resp(hll::pfmerge(db, args));
            }
        }
        (7, b'r') => {
            // RESTORE
            if cmd.eq_ignore_ascii_case(b"RESTORE") {
                return resp(dump_restore::restore(db, args));
            }
        }
        (7, b's') => {
            // SLOWLOG SORT_RO
            if cmd.eq_ignore_ascii_case(b"SLOWLOG") {
                return resp(crate::admin::slowlog::handle_slowlog(
                    crate::admin::metrics_setup::global_slowlog(),
                    args,
                ));
            }
            if cmd.eq_ignore_ascii_case(b"SORT_RO") {
                return resp(key_extra::sort_ro(db, args));
            }
        }
        (7, b'z') => {
            // ZINCRBY ZPOPMIN ZPOPMAX ZMSCORE
            if cmd.eq_ignore_ascii_case(b"ZINCRBY") {
                return resp(counted(db, args, Rule::ZIncr, sorted_set::zincrby));
            }
            if cmd.eq_ignore_ascii_case(b"ZPOPMIN") {
                return resp(counted(db, args, Rule::PoppedPairs, sorted_set::zpopmin));
            }
            if cmd.eq_ignore_ascii_case(b"ZPOPMAX") {
                return resp(counted(db, args, Rule::PoppedPairs, sorted_set::zpopmax));
            }
            if cmd.eq_ignore_ascii_case(b"ZMSCORE") {
                return resp(sorted_set::zmscore(db, args));
            }
        }
        // 8-letter commands
        (8, b'e') => {
            // EXPIREAT
            if cmd.eq_ignore_ascii_case(b"EXPIREAT") {
                return resp(key::expireat(db, args));
            }
        }
        (8, b'f') => {
            // FLUSHALL
            if cmd.eq_ignore_ascii_case(b"FLUSHALL") {
                // moon#1299: see FLUSHDB.
                if let Some(refused) =
                    crate::transaction::isolation::check_flush(true, *selected_db, db_count)
                {
                    return resp(refused);
                }
                return resp(server_admin::flushall(db, args));
            }
        }
        (8, b'g') => {
            // GETRANGE
            if cmd.eq_ignore_ascii_case(b"GETRANGE") {
                return resp(string::getrange(db, args));
            }
        }
        (8, b'b') => {
            // BITCOUNT BITFIELD
            if cmd.eq_ignore_ascii_case(b"BITCOUNT") {
                return resp(string::bitcount(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"BITFIELD") {
                return resp(string::bitfield(db, args));
            }
        }
        (8, b'r') => {
            // RENAMENX
            if cmd.eq_ignore_ascii_case(b"RENAMENX") {
                return resp(counted(db, args, Rule::Positive, key::renamenx));
            }
        }
        (8, b's') => {
            // SMEMBERS SETRANGE SHUTDOWN
            if cmd.eq_ignore_ascii_case(b"SHUTDOWN") {
                // Real SHUTDOWN handling (parse NOSAVE/SAVE, force a durable
                // save, then trigger the same graceful shutdown sequence used
                // by SIGTERM) is intercepted at the connection-handler level
                // (handler_single.rs / handler_sharded / handler_monoio) --
                // like BGSAVE/ACL, it needs access to the full database
                // handle and the shard's shutdown CancellationToken, neither
                // of which this single-`Database` dispatch path has. This
                // arm is reached only when SHUTDOWN slips past that
                // intercept (e.g. queued inside MULTI/EXEC), where Redis
                // itself also refuses admin commands -- fail closed rather
                // than silently no-op.
                return resp(Frame::Error(Bytes::from_static(
                    b"ERR SHUTDOWN is not allowed in this context",
                )));
            }
            if cmd.eq_ignore_ascii_case(b"SMEMBERS") {
                return resp(set::smembers(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"SETRANGE") {
                return resp(string::setrange(db, args));
            }
        }
        (8, b'h') => {
            // HPEXPIRE HPERSIST
            if cmd.eq_ignore_ascii_case(b"HPEXPIRE") {
                return resp(counted(db, args, Rule::FieldCodes, hash::hpexpire));
            }
            if cmd.eq_ignore_ascii_case(b"HPERSIST") {
                return resp(counted(db, args, Rule::FieldCodes, hash::hpersist));
            }
        }
        (8, b'x') => {
            // XPENDING
            if cmd.eq_ignore_ascii_case(b"XPENDING") {
                return resp(stream::xpending(db, args));
            }
        }
        (8, b'z') => {
            // ZREVRANK
            if cmd.eq_ignore_ascii_case(b"ZREVRANK") {
                return resp(sorted_set::zrevrank(db, args));
            }
        }
        // 9-letter commands
        (9, b'h') => {
            // HEXPIREAT
            if cmd.eq_ignore_ascii_case(b"HEXPIREAT") {
                return resp(counted(db, args, Rule::FieldCodes, hash::hexpireat));
            }
        }
        (9, b'g') => {
            // GEOSEARCH GEORADIUS
            if cmd.eq_ignore_ascii_case(b"GEOSEARCH") {
                return resp(geo::geosearch(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"GEORADIUS") {
                return resp(geo::georadius(db, args));
            }
        }
        (9, b'p') => {
            // PEXPIREAT
            if cmd.eq_ignore_ascii_case(b"PEXPIREAT") {
                return resp(key::pexpireat(db, args));
            }
        }
        (9, b'r') => {
            // RANDOMKEY RPOPLPUSH
            if cmd.eq_ignore_ascii_case(b"RANDOMKEY") {
                return resp(key::randomkey(db, &[]));
            }
            // RPOPLPUSH === LMOVE src dst RIGHT LEFT (moon#520). Deprecated in
            // Redis, never removed, and still the method every major client
            // exposes — it belongs beside the LMOVE arm at (5, b'l').
            if cmd.eq_ignore_ascii_case(b"RPOPLPUSH") {
                return resp(counted(db, args, Rule::One, list::rpoplpush));
            }
        }
        (9, b's') => {
            // SISMEMBER
            if cmd.eq_ignore_ascii_case(b"SISMEMBER") {
                return resp(set::sismember(db, args));
            }
        }
        (9, b'x') => {
            // XREVRANGE
            if cmd.eq_ignore_ascii_case(b"XREVRANGE") {
                return resp(stream::xrevrange(db, args));
            }
        }
        (9, b'z') => {
            // ZREVRANGE ZLEXCOUNT
            if cmd.eq_ignore_ascii_case(b"ZREVRANGE") {
                return resp(sorted_set::zrevrange(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"ZLEXCOUNT") {
                return resp(sorted_set::zlexcount(db, args));
            }
        }
        // 10-letter commands
        (10, b'h') => {
            // HRANDFIELD HPEXPIREAT
            if cmd.eq_ignore_ascii_case(b"HRANDFIELD") {
                return resp(hash::hrandfield(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"HPEXPIREAT") {
                return resp(counted(db, args, Rule::FieldCodes, hash::hpexpireat));
            }
        }
        (10, b'e') => {
            // EXPIRETIME
            if cmd.eq_ignore_ascii_case(b"EXPIRETIME") {
                return resp(key::expiretime(db, args));
            }
        }
        (10, b's') => {
            // SMISMEMBER SDIFFSTORE SINTERCARD
            if cmd.eq_ignore_ascii_case(b"SMISMEMBER") {
                return resp(set::smismember(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"SDIFFSTORE") {
                return resp(set::sdiffstore(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"SINTERCARD") {
                return resp(set::sintercard(db, args));
            }
        }
        (10, b'x') => {
            // XREADGROUP XAUTOCLAIM
            if cmd.eq_ignore_ascii_case(b"XREADGROUP") {
                return resp(counted(db, args, Rule::Streams, stream::xreadgroup));
            }
            if cmd.eq_ignore_ascii_case(b"XAUTOCLAIM") {
                return resp(counted(db, args, Rule::AutoClaimed, stream::xautoclaim));
            }
        }
        (10, b'z') => {
            // ZINTERCARD
            if cmd.eq_ignore_ascii_case(b"ZINTERCARD") {
                return resp(sorted_set::zintercard(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"ZDIFFSTORE") {
                return resp(keyspace_changes::counted_store(
                    db,
                    args,
                    sorted_set::zdiffstore,
                ));
            }
        }
        // 11-letter commands
        (11, b'p') => {
            // PEXPIRETIME
            if cmd.eq_ignore_ascii_case(b"PEXPIRETIME") {
                return resp(key::pexpiretime(db, args));
            }
        }
        (11, b'b') => {
            // BITFIELD_RO
            if cmd.eq_ignore_ascii_case(b"BITFIELD_RO") {
                return resp(string::bitfield_ro(db, args));
            }
        }
        (11, b'i') => {
            // INCRBYFLOAT
            if cmd.eq_ignore_ascii_case(b"INCRBYFLOAT") {
                return resp(string::incrbyfloat(db, args));
            }
        }
        (11, b's') => {
            // SINTERSTORE SUNIONSTORE SRANDMEMBER
            if cmd.eq_ignore_ascii_case(b"SINTERSTORE") {
                return resp(set::sinterstore(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"SUNIONSTORE") {
                return resp(set::sunionstore(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"SRANDMEMBER") {
                return resp(set::srandmember(db, args));
            }
        }
        (11, b'z') => {
            // ZUNIONSTORE ZINTERSTORE
            if cmd.eq_ignore_ascii_case(b"ZUNIONSTORE") {
                return resp(keyspace_changes::counted_store(
                    db,
                    args,
                    sorted_set::zunionstore,
                ));
            }
            if cmd.eq_ignore_ascii_case(b"ZINTERSTORE") {
                return resp(keyspace_changes::counted_store(
                    db,
                    args,
                    sorted_set::zinterstore,
                ));
            }
            if cmd.eq_ignore_ascii_case(b"ZRANGESTORE") {
                return resp(keyspace_changes::counted_store(
                    db,
                    args,
                    sorted_set::zrangestore,
                ));
            }
            if cmd.eq_ignore_ascii_case(b"ZRANDMEMBER") {
                return resp(sorted_set::zrandmember(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"ZRANGEBYLEX") {
                return resp(sorted_set::zrangebylex(db, args));
            }
        }
        // 11-letter commands (hash)
        (11, b'h') => {
            // HEXPIRETIME
            if cmd.eq_ignore_ascii_case(b"HEXPIRETIME") {
                return resp(hash::hexpiretime(db, args));
            }
        }
        // 12-letter commands
        (12, b'h') => {
            // HINCRBYFLOAT HPEXPIRETIME
            if cmd.eq_ignore_ascii_case(b"HINCRBYFLOAT") {
                return resp(counted(db, args, Rule::One, hash::hincrbyfloat));
            }
            if cmd.eq_ignore_ascii_case(b"HPEXPIRETIME") {
                return resp(hash::hpexpiretime(db, args));
            }
        }
        (12, b'g') => {
            // GEORADIUS_RO
            if cmd.eq_ignore_ascii_case(b"GEORADIUS_RO") {
                return resp(geo::georadius_ro(db, args));
            }
        }
        // 13-letter commands
        (13, b'z') => {
            // ZRANGEBYSCORE
            if cmd.eq_ignore_ascii_case(b"ZRANGEBYSCORE") {
                return resp(sorted_set::zrangebyscore(db, args));
            }
        }
        // 14-letter commands
        (14, b'z') => {
            // ZREVRANGEBYLEX ZREMRANGEBYLEX
            if cmd.eq_ignore_ascii_case(b"ZREVRANGEBYLEX") {
                return resp(sorted_set::zrevrangebylex(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"ZREMRANGEBYLEX") {
                return resp(counted(db, args, Rule::Int, sorted_set::zremrangebylex));
            }
        }
        (14, b'g') => {
            // GEOSEARCHSTORE
            if cmd.eq_ignore_ascii_case(b"GEOSEARCHSTORE") {
                return resp(geo::geosearchstore(db, args));
            }
        }
        // 16-letter commands
        (16, b'z') => {
            // ZREVRANGEBYSCORE
            if cmd.eq_ignore_ascii_case(b"ZREVRANGEBYSCORE") {
                return resp(sorted_set::zrevrangebyscore(db, args));
            }
            if cmd.eq_ignore_ascii_case(b"ZREMRANGEBYSCORE") {
                return resp(counted(db, args, Rule::Int, sorted_set::zremrangebyscore));
            }
        }
        // 15-letter commands
        (15, b'z') => {
            // ZREMRANGEBYRANK
            if cmd.eq_ignore_ascii_case(b"ZREMRANGEBYRANK") {
                return resp(counted(db, args, Rule::Int, sorted_set::zremrangebyrank));
            }
        }
        // 17-letter commands
        (17, b'g') => {
            // GEORADIUSBYMEMBER
            if cmd.eq_ignore_ascii_case(b"GEORADIUSBYMEMBER") {
                return resp(geo::georadiusbymember(db, args));
            }
        }
        // 20-letter commands
        (20, b'g') => {
            // GEORADIUSBYMEMBER_RO
            if cmd.eq_ignore_ascii_case(b"GEORADIUSBYMEMBER_RO") {
                return resp(geo::georadiusbymember_ro(db, args));
            }
        }
        _ => {}
    }

    // `TXN` reaches here only when none of the three subcommand intercepts in
    // `command::transaction` claimed it — i.e. a bare `TXN` or an unrecognised
    // subcommand. Falling through to `unknown command` was wrong twice over:
    // the command plainly exists (`TXN BEGIN` answers `+OK`), and Redis answers
    // a container command missing its subcommand with an arity error, which is
    // what a driver's error handling keys on. Same shape as `MQ`/`WS`.
    if cmd.eq_ignore_ascii_case(b"TXN") {
        return DispatchResult::Response(transaction::err_txn_subcommand(args));
    }

    DispatchResult::Response(err_unknown(cmd, args))
}

#[inline]
fn err_unknown(cmd: &[u8], args: &[Frame]) -> Frame {
    helpers::err_unknown_command(cmd, args)
}

/// Dispatch a read-only command under a shared read lock.
///
/// Takes `&Database` (immutable) and `now_ms` for expiry checks.
/// Only called for commands where `metadata::is_read()` returns true.
/// Uses (length, first_byte) dispatch for O(1) lookup.
/// Coarse prefilter: check whether a command *might* be handled by `dispatch_read()`.
///
/// Matches on `(command_length, first_byte_lowercase)` buckets — the same O(1)
/// two-level dispatch pattern used by `dispatch_read()`. Because multiple commands
/// share a `(len, b0)` bucket (e.g. `(4, b'h')` covers both HGET and HLEN),
/// this returns `true` for any command in a bucket that contains at least one
/// read command. The definitive exact-match check is performed inside
/// `dispatch_read()` itself via `eq_ignore_ascii_case`.
///
/// Used by the connection handler to avoid acquiring a read lock on the shared
/// database when the command definitely cannot be a shared-read.
pub fn is_dispatch_read_supported(cmd: &[u8]) -> bool {
    let len = cmd.len();
    if len == 0 {
        return false;
    }
    let b0 = cmd[0] | 0x20;
    matches!(
        (len, b0),
        (_, b'j') // JSON.*
        | (3, b'g')  // GET
        | (3, b'l')  // LCS
        | (3, b't')  // TTL
        | (4, b'd')  // DUMP
        | (4, b'e')  // ECHO
        | (4, b'h')  // HGET, HLEN, HTTL
        | (4, b'i')  // INFO
        | (4, b'k')  // KEYS
        | (4, b'l')  // LLEN, LPOS
        | (4, b'm')  // MGET
        | (4, b'p')  // PTTL, PING
        | (4, b's')  // SCAN
        | (4, b't')  // TYPE, TIME
        | (4, b'w')  // WAIT
        | (4, b'x')  // XLEN
        | (5, b'd')  // DEBUG (OBJECT/SLEEP/HELP — read-only on the data plane)
        | (5, b'h')  // HMGET, HKEYS, HVALS, HSCAN, HPTTL
        | (5, b's')  // SCARD, SDIFF, SSCAN
        | (5, b't')  // TOUCH
        | (5, b'x')  // XREAD, XINFO
        | (5, b'z')  // ZCARD, ZRANK, ZSCAN, ZDIFF
        | (6, b'b')  // BITPOS
        | (6, b'd')  // DBSIZE
        | (6, b'e')  // EXISTS
        | (6, b'g')  // GETBIT, GEOPOS
        | (6, b'l')  // LRANGE, LINDEX, LOLWUT
        | (6, b'm')  // MEMORY
        | (6, b'o')  // OBJECT
        | (6, b's')  // STRLEN, SUBSTR, SINTER, SUNION
        | (6, b'x')  // XRANGE
        | (6, b'z')  // ZSCORE, ZRANGE, ZCOUNT, ZINTER, ZUNION
        | (7, b'c')  // COMMAND
        | (7, b'g')  // GEODIST, GEOHASH
        | (7, b'h')  // HGETALL, HEXISTS, HSTRLEN
        | (7, b'p')  // PFCOUNT
        | (7, b's')  // SLOWLOG
        | (7, b'z')  // ZMSCORE
        | (8, b'b')  // BITCOUNT
        | (8, b'g')  // GETRANGE
        | (8, b's')  // SMEMBERS
        | (8, b'x')  // XPENDING
        | (8, b'z')  // ZREVRANK
        | (9, b'g')  // GEOSEARCH
        | (9, b'r')  // RANDOMKEY
        | (9, b's')  // SISMEMBER
        | (9, b'x')  // XREVRANGE
        | (9, b'z')  // ZREVRANGE, ZLEXCOUNT
        | (10, b'e') // EXPIRETIME
        | (10, b'h') // HRANDFIELD
        | (10, b's') // SMISMEMBER, SINTERCARD
        | (10, b'z') // ZINTERCARD
        | (11, b'h') // HEXPIRETIME
        | (11, b'p') // PEXPIRETIME
        | (11, b'z') // ZRANDMEMBER
        | (11, b's') // SRANDMEMBER
        | (11, b'b') // BITFIELD_RO
        | (12, b'h') // HPEXPIRETIME
        | (12, b'g') // GEORADIUS_RO
        | (13, b'z') // ZRANGEBYSCORE
        | (14, b'z') // ZREVRANGEBYLEX
        | (16, b'z') // ZREVRANGEBYSCORE
        | (20, b'g') // GEORADIUSBYMEMBER_RO
    )
}

pub fn dispatch_read(
    db: &Database,
    cmd: &[u8],
    args: &[Frame],
    now_ms: u64,
    _selected_db: &mut usize,
    _db_count: usize,
) -> DispatchResult {
    // Metrics recording is owned by the handler layer — not here.
    dispatch_read_inner(db, cmd, args, now_ms)
}

fn dispatch_read_inner(db: &Database, cmd: &[u8], args: &[Frame], now_ms: u64) -> DispatchResult {
    let result = dispatch_read_inner_unchecked(db, cmd, args, now_ms);
    cold_fault_gate(db, result)
}

fn dispatch_read_inner_unchecked(
    db: &Database,
    cmd: &[u8],
    args: &[Frame],
    now_ms: u64,
) -> DispatchResult {
    let len = cmd.len();
    if len == 0 {
        return DispatchResult::Response(err_unknown(cmd, args));
    }
    let b0 = cmd[0] | 0x20;

    // Hot-key sampling (read path). The sketch uses interior mutability:
    // tick() is a relaxed fetch_add and observe() try_locks (drops the
    // sample under contention), so concurrent cross-shard fast-path reads
    // never block here. Counts land in the OWNING shard's sketch.
    if db.hot_keys().tick() {
        if let Some(key) = crate::server::conn::shared::extract_primary_key(cmd, args) {
            db.hot_keys().observe(key);
        }
    }

    #[inline(always)]
    fn resp(f: Frame) -> DispatchResult {
        DispatchResult::Response(f)
    }

    // No other command starts with a `j`.
    if b0 == b'j'
        && let Some(reply) = json::dispatch_read(db, cmd, args, now_ms)
    {
        return resp(reply);
    }

    match (len, b0) {
        (3, b'g') => {
            // GET
            if cmd.eq_ignore_ascii_case(b"GET") {
                return resp(string::get_readonly(db, args, now_ms));
            }
        }
        (3, b't') => {
            // TTL
            if cmd.eq_ignore_ascii_case(b"TTL") {
                return resp(key::ttl_readonly(db, args, now_ms));
            }
        }
        (4, b'd') => {
            // DUMP -- readonly, so this is the arm a live monoio server hits.
            if cmd.eq_ignore_ascii_case(b"DUMP") {
                return resp(dump_restore::dump_readonly(db, args, now_ms));
            }
        }
        (4, b'e') => {
            // ECHO
            if cmd.eq_ignore_ascii_case(b"ECHO") {
                return resp(connection::echo(args));
            }
        }
        (4, b'h') => {
            // HGET HLEN HTTL
            if cmd.eq_ignore_ascii_case(b"HGET") {
                return resp(hash::hget_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"HLEN") {
                return resp(hash::hlen_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"HTTL") {
                return resp(hash::httl(db, args));
            }
        }
        (4, b'i') => {
            // INFO
            if cmd.eq_ignore_ascii_case(b"INFO") {
                return resp(connection::info_readonly(db, args));
            }
        }
        (4, b'k') => {
            // KEYS
            if cmd.eq_ignore_ascii_case(b"KEYS") {
                return resp(key::keys_readonly(db, args, now_ms));
            }
        }
        (4, b'l') => {
            // LLEN LPOS
            if cmd.eq_ignore_ascii_case(b"LLEN") {
                return resp(list::llen_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"LPOS") {
                return resp(list::lpos_readonly(db, args, now_ms));
            }
        }
        (4, b'm') => {
            // MGET
            if cmd.eq_ignore_ascii_case(b"MGET") {
                return resp(string::mget_readonly(db, args, now_ms));
            }
        }
        (4, b'p') => {
            // PTTL PING
            if cmd.eq_ignore_ascii_case(b"PTTL") {
                return resp(key::pttl_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"PING") {
                return resp(connection::ping(args));
            }
        }
        (4, b's') => {
            // SCAN
            if cmd.eq_ignore_ascii_case(b"SCAN") {
                return resp(key::scan_readonly(db, args, now_ms));
            }
        }
        (4, b't') => {
            // TYPE TIME
            if cmd.eq_ignore_ascii_case(b"TYPE") {
                return resp(key::type_cmd_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"TIME") {
                return resp(key::time());
            }
        }
        (5, b'd') => {
            // DEBUG (OBJECT / SLEEP / HELP — none mutate)
            if cmd.eq_ignore_ascii_case(b"DEBUG") {
                return resp(server_admin::debug_readonly(db, args, now_ms));
            }
        }
        (5, b'h') => {
            // HMGET HKEYS HVALS HSCAN HPTTL
            if cmd.eq_ignore_ascii_case(b"HMGET") {
                return resp(hash::hmget_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"HKEYS") {
                return resp(hash::hkeys_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"HVALS") {
                return resp(hash::hvals_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"HSCAN") {
                return resp(hash::hscan_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"HPTTL") {
                return resp(hash::hpttl(db, args));
            }
        }
        (5, b's') => {
            // SCARD SDIFF SSCAN
            if cmd.eq_ignore_ascii_case(b"SCARD") {
                return resp(set::scard_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"SDIFF") {
                return resp(set::sdiff_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"SSCAN") {
                return resp(set::sscan_readonly(db, args, now_ms));
            }
        }
        (5, b't') => {
            // TOUCH
            if cmd.eq_ignore_ascii_case(b"TOUCH") {
                return resp(key::touch_readonly(db, args, now_ms));
            }
        }
        (5, b'z') => {
            // ZCARD ZRANK ZSCAN ZDIFF
            if cmd.eq_ignore_ascii_case(b"ZCARD") {
                return resp(sorted_set::zcard_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"ZRANK") {
                return resp(sorted_set::zrank_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"ZDIFF") {
                return resp(sorted_set::zdiff_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"ZSCAN") {
                return resp(sorted_set::zscan_readonly(db, args, now_ms));
            }
        }
        (6, b'b') => {
            // BITPOS
            if cmd.eq_ignore_ascii_case(b"BITPOS") {
                return resp(string::bitpos_readonly(db, args, now_ms));
            }
        }
        (6, b'd') => {
            // DBSIZE
            if cmd.eq_ignore_ascii_case(b"DBSIZE") {
                return resp(key::dbsize_readonly(db, args));
            }
        }
        (6, b'e') => {
            // EXISTS
            if cmd.eq_ignore_ascii_case(b"EXISTS") {
                return resp(key::exists_readonly(db, args, now_ms));
            }
        }
        (6, b'g') => {
            // GETBIT GEOPOS
            if cmd.eq_ignore_ascii_case(b"GETBIT") {
                return resp(string::getbit_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"GEOPOS") {
                return resp(geo::geopos_readonly(db, args, now_ms));
            }
        }
        (6, b'l') => {
            // LRANGE LINDEX LOLWUT
            if cmd.eq_ignore_ascii_case(b"LRANGE") {
                return resp(list::lrange_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"LINDEX") {
                return resp(list::lindex_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"LOLWUT") {
                return resp(Frame::BulkString(Bytes::from_static(
                    concat!("Moon v", env!("CARGO_PKG_VERSION"), "\n").as_bytes(),
                )));
            }
        }
        (6, b'm') => {
            // MEMORY (USAGE / STATS / DOCTOR / HELP — all read-only), MODULE
            if cmd.eq_ignore_ascii_case(b"MEMORY") {
                return resp(server_admin::memory_readonly(db, args, now_ms));
            }
            // MODULE touches no keyspace at all, so the read-only track can
            // answer it with the same function the mutable track uses.
            if cmd.eq_ignore_ascii_case(b"MODULE") {
                return resp(module_cmd::module(args));
            }
        }
        (6, b'o') => {
            // OBJECT (ENCODING / FREQ / IDLETIME / REFCOUNT / HELP — all read-only)
            if cmd.eq_ignore_ascii_case(b"OBJECT") {
                return resp(key::object_readonly(db, args, now_ms));
            }
        }
        (6, b's') => {
            // STRLEN SUBSTR SINTER SUNION
            if cmd.eq_ignore_ascii_case(b"STRLEN") {
                return resp(string::strlen_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"SUBSTR") {
                return resp(string::getrange_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"SINTER") {
                return resp(set::sinter_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"SUNION") {
                return resp(set::sunion_readonly(db, args, now_ms));
            }
        }
        (6, b'z') => {
            // ZSCORE ZRANGE ZCOUNT ZINTER ZUNION
            if cmd.eq_ignore_ascii_case(b"ZSCORE") {
                return resp(sorted_set::zscore_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"ZRANGE") {
                return resp(sorted_set::zrange_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"ZCOUNT") {
                return resp(sorted_set::zcount_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"ZINTER") {
                return resp(sorted_set::zinter_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"ZUNION") {
                return resp(sorted_set::zunion_readonly(db, args, now_ms));
            }
        }
        (7, b'c') => {
            // COMMAND
            if cmd.eq_ignore_ascii_case(b"COMMAND") {
                return resp(introspect::command(args));
            }
        }
        (4, b'r') => {
            // ROLE — answered HERE rather than at the connection layer so a
            // queued ROLE inside MULTI works: EXEC replays the queue through
            // dispatch(), and a connection-layer intercept would have executed
            // ROLE immediately at queue time, dropping it from the EXEC array
            // and shifting every later result index for the client.
            //
            // The replication state comes from the process-global handle every
            // entry point registers (main.rs, listener.rs, embedded.rs), which
            // is the same source INFO reads. Unset (before replication init)
            // yields the master form, matching a `None` ReplicationState.
            if cmd.eq_ignore_ascii_case(b"ROLE") {
                return resp(if args.is_empty() {
                    identity::role(crate::admin::metrics_setup::get_global_repl_state_arc())
                } else {
                    Frame::Error(Bytes::from_static(
                        b"ERR wrong number of arguments for 'role' command",
                    ))
                });
            }
        }
        (7, b'h') => {
            // HGETALL HEXISTS HOTKEYS HSTRLEN
            if cmd.eq_ignore_ascii_case(b"HSTRLEN") {
                return resp(hash::hstrlen_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"HGETALL") {
                return resp(hash::hgetall_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"HEXISTS") {
                return resp(hash::hexists_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"HOTKEYS") {
                return resp(server_admin::hotkeys(db, args));
            }
        }
        (7, b'p') => {
            // PFCOUNT (read-only path)
            if cmd.eq_ignore_ascii_case(b"PFCOUNT") {
                return resp(hll::pfcount_readonly(db, args, now_ms));
            }
        }
        (8, b'b') => {
            // BITCOUNT
            if cmd.eq_ignore_ascii_case(b"BITCOUNT") {
                return resp(string::bitcount_readonly(db, args, now_ms));
            }
        }
        (8, b'g') => {
            // GETRANGE
            if cmd.eq_ignore_ascii_case(b"GETRANGE") {
                return resp(string::getrange_readonly(db, args, now_ms));
            }
        }
        (8, b's') => {
            // SMEMBERS
            if cmd.eq_ignore_ascii_case(b"SMEMBERS") {
                return resp(set::smembers_readonly(db, args, now_ms));
            }
        }
        (8, b'z') => {
            // ZREVRANK
            if cmd.eq_ignore_ascii_case(b"ZREVRANK") {
                return resp(sorted_set::zrevrank_readonly(db, args, now_ms));
            }
        }
        (9, b's') => {
            // SISMEMBER
            if cmd.eq_ignore_ascii_case(b"SISMEMBER") {
                return resp(set::sismember_readonly(db, args, now_ms));
            }
        }
        (9, b'z') => {
            // ZREVRANGE ZLEXCOUNT
            if cmd.eq_ignore_ascii_case(b"ZREVRANGE") {
                return resp(sorted_set::zrevrange_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"ZLEXCOUNT") {
                return resp(sorted_set::zlexcount_readonly(db, args, now_ms));
            }
        }
        (10, b'h') => {
            // HRANDFIELD
            if cmd.eq_ignore_ascii_case(b"HRANDFIELD") {
                return resp(hash::hrandfield_readonly(db, args, now_ms));
            }
        }
        (10, b's') => {
            // SMISMEMBER SINTERCARD
            if cmd.eq_ignore_ascii_case(b"SMISMEMBER") {
                return resp(set::smismember_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"SINTERCARD") {
                return resp(set::sintercard_readonly(db, args, now_ms));
            }
        }
        (11, b'h') => {
            // HEXPIRETIME
            if cmd.eq_ignore_ascii_case(b"HEXPIRETIME") {
                return resp(hash::hexpiretime(db, args));
            }
        }
        (11, b's') => {
            // SRANDMEMBER
            if cmd.eq_ignore_ascii_case(b"SRANDMEMBER") {
                return resp(set::srandmember_readonly(db, args, now_ms));
            }
        }
        (12, b'h') => {
            // HPEXPIRETIME
            if cmd.eq_ignore_ascii_case(b"HPEXPIRETIME") {
                return resp(hash::hpexpiretime(db, args));
            }
        }
        (13, b'z') => {
            // ZRANGEBYSCORE
            if cmd.eq_ignore_ascii_case(b"ZRANGEBYSCORE") {
                return resp(sorted_set::zrangebyscore_readonly(db, args, now_ms));
            }
        }
        (16, b'z') => {
            // ZREVRANGEBYSCORE
            if cmd.eq_ignore_ascii_case(b"ZREVRANGEBYSCORE") {
                return resp(sorted_set::zrevrangebyscore_readonly(db, args, now_ms));
            }
        }
        (14, b'z') => {
            // ZREVRANGEBYLEX
            if cmd.eq_ignore_ascii_case(b"ZREVRANGEBYLEX") {
                return resp(sorted_set::zrevrangebylex_readonly(db, args, now_ms));
            }
        }
        // ---- new arms (contract v2): buckets that don't conflict with pre-existing ones ----
        (3, b'l') => {
            // LCS
            if cmd.eq_ignore_ascii_case(b"LCS") {
                return resp(string::lcs_readonly(db, args, now_ms));
            }
        }
        (4, b'w') => {
            // WAIT fallback: the REAL implementation is the connection-layer
            // `try_handle_wait` intercept (R1 — it awaits replica ACKs, which
            // this synchronous dispatch cannot). This arm only answers when a
            // path lacks that intercept (no repl_state configured): 0 is then
            // truthful — no replicas can be attached.
            if cmd.eq_ignore_ascii_case(b"WAIT") {
                return resp(Frame::Integer(0));
            }
        }
        (4, b'x') => {
            // XLEN
            if cmd.eq_ignore_ascii_case(b"XLEN") {
                return resp(stream::xlen_readonly(db, args, now_ms));
            }
        }
        (5, b'x') => {
            // XREAD XINFO
            if cmd.eq_ignore_ascii_case(b"XREAD") {
                return resp(stream::xread_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"XINFO") {
                return resp(stream::xinfo_readonly(db, args, now_ms));
            }
        }
        (6, b'x') => {
            // XRANGE
            if cmd.eq_ignore_ascii_case(b"XRANGE") {
                return resp(stream::xrange_readonly(db, args, now_ms));
            }
        }
        (7, b'g') => {
            // GEODIST GEOHASH
            if cmd.eq_ignore_ascii_case(b"GEODIST") {
                return resp(geo::geodist_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"GEOHASH") {
                return resp(geo::geohash_readonly(db, args, now_ms));
            }
        }
        (7, b's') => {
            // SLOWLOG — named exception: RESET mutates the global ring (own sync, not Database)
            // SORT_RO
            if cmd.eq_ignore_ascii_case(b"SLOWLOG") {
                return resp(crate::admin::slowlog::handle_slowlog(
                    crate::admin::metrics_setup::global_slowlog(),
                    args,
                ));
            }
            if cmd.eq_ignore_ascii_case(b"SORT_RO") {
                return resp(key_extra::sort_ro_readonly(db, args, now_ms));
            }
        }
        (7, b'z') => {
            // ZMSCORE
            if cmd.eq_ignore_ascii_case(b"ZMSCORE") {
                return resp(sorted_set::zmscore_readonly(db, args, now_ms));
            }
        }
        (8, b'x') => {
            // XPENDING (8 bytes)
            if cmd.eq_ignore_ascii_case(b"XPENDING") {
                return resp(stream::xpending_readonly(db, args, now_ms));
            }
        }
        (9, b'g') => {
            // GEOSEARCH (9 bytes)
            if cmd.eq_ignore_ascii_case(b"GEOSEARCH") {
                return resp(geo::geosearch_readonly(db, args, now_ms));
            }
        }
        (9, b'r') => {
            // RANDOMKEY (9 bytes)
            if cmd.eq_ignore_ascii_case(b"RANDOMKEY") {
                return resp(key::randomkey_readonly(db, args, now_ms));
            }
        }
        (9, b'x') => {
            // XREVRANGE (9 bytes)
            if cmd.eq_ignore_ascii_case(b"XREVRANGE") {
                return resp(stream::xrevrange_readonly(db, args, now_ms));
            }
        }
        (10, b'e') => {
            // EXPIRETIME (10 bytes)
            if cmd.eq_ignore_ascii_case(b"EXPIRETIME") {
                return resp(key::expiretime_readonly(db, args, now_ms));
            }
        }
        (10, b'z') => {
            // ZINTERCARD (10 bytes)
            if cmd.eq_ignore_ascii_case(b"ZINTERCARD") {
                return resp(sorted_set::zintercard_readonly(db, args, now_ms));
            }
        }
        (11, b'p') => {
            // PEXPIRETIME (11 bytes)
            if cmd.eq_ignore_ascii_case(b"PEXPIRETIME") {
                return resp(key::pexpiretime_readonly(db, args, now_ms));
            }
        }
        (11, b'z') => {
            // ZRANDMEMBER (11 bytes)
            if cmd.eq_ignore_ascii_case(b"ZRANDMEMBER") {
                return resp(sorted_set::zrandmember_readonly(db, args, now_ms));
            }
            if cmd.eq_ignore_ascii_case(b"ZRANGEBYLEX") {
                return resp(sorted_set::zrangebylex_readonly(db, args, now_ms));
            }
        }
        (11, b'b') => {
            // BITFIELD_RO (11 bytes)
            if cmd.eq_ignore_ascii_case(b"BITFIELD_RO") {
                return resp(string::bitfield_ro_readonly(db, args, now_ms));
            }
        }
        (12, b'g') => {
            // GEORADIUS_RO (12 bytes)
            if cmd.eq_ignore_ascii_case(b"GEORADIUS_RO") {
                return resp(geo::georadius_ro_readonly(db, args, now_ms));
            }
        }
        (20, b'g') => {
            // GEORADIUSBYMEMBER_RO (20 bytes)
            if cmd.eq_ignore_ascii_case(b"GEORADIUSBYMEMBER_RO") {
                return resp(geo::georadiusbymember_ro_readonly(db, args, now_ms));
            }
        }
        _ => {}
    }

    // Fallback: should not be reached if metadata::is_read() is correct
    DispatchResult::Response(err_unknown(cmd, args))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `is_error` answers the one-bit question the monoio write path asks after
    /// every local dispatch. It must answer it from a BORROW: the previous call
    /// site cloned the whole reply `Frame` first, which for an `Array` reply is
    /// a fresh `FrameVec` box plus one `Bytes` refcount bump per element.
    #[test]
    fn dispatch_result_is_error_is_borrow_only() {
        let err = DispatchResult::Response(Frame::Error(Bytes::from_static(b"ERR nope")));
        assert!(err.is_error());

        let quit_err = DispatchResult::Quit(Frame::Error(Bytes::from_static(b"ERR bye")));
        assert!(quit_err.is_error());

        let ok = DispatchResult::Response(Frame::SimpleString(Bytes::from_static(b"OK")));
        assert!(!ok.is_error());

        let quit_ok = DispatchResult::Quit(Frame::SimpleString(Bytes::from_static(b"OK")));
        assert!(!quit_ok.is_error());

        let arr =
            DispatchResult::Response(Frame::Array(crate::protocol::FrameVec::from_vec(vec![
                Frame::BulkString(Bytes::from_static(b"a")),
            ])));
        assert!(!arr.is_error());

        // The borrow must survive the call: a by-value or cloning signature
        // would move or duplicate the reply and this would not compile.
        let held = DispatchResult::Response(Frame::Integer(1));
        assert!(!held.is_error());
        assert!(matches!(held, DispatchResult::Response(Frame::Integer(1))));
    }

    fn make_args(parts: &[&[u8]]) -> Vec<Frame> {
        parts
            .iter()
            .map(|p| Frame::BulkString(Bytes::copy_from_slice(p)))
            .collect()
    }

    #[test]
    fn hotkeys_reports_sampled_hot_key() {
        let mut db = Database::new();
        let mut selected = 0usize;
        let set_args = make_args(&[b"hotkey", b"v"]);
        dispatch(&mut db, b"SET", &set_args, &mut selected, 16);
        // 128 keyed commands → exactly 2 sampled observations (1-in-64).
        let get_args = make_args(&[b"hotkey"]);
        for _ in 0..127 {
            dispatch(&mut db, b"GET", &get_args, &mut selected, 16);
        }
        match dispatch(&mut db, b"HOTKEYS", &[], &mut selected, 16) {
            DispatchResult::Response(Frame::Array(entries)) => {
                assert_eq!(entries.len(), 1, "only one distinct key was touched");
                match &entries[0] {
                    Frame::Array(pair) => {
                        assert_eq!(pair[0], Frame::BulkString(Bytes::from_static(b"hotkey")));
                        assert_eq!(pair[1], Frame::Integer(2));
                    }
                    _ => panic!("expected [key, count] pair"),
                }
            }
            _ => panic!("expected array response"),
        }
    }

    #[test]
    fn hotkeys_count_argument_is_validated() {
        let mut db = Database::new();
        let mut selected = 0usize;
        // COUNT 0 and COUNT > capacity are rejected.
        for bad in [&b"0"[..], b"129", b"abc"] {
            let args = make_args(&[b"COUNT", bad]);
            match dispatch(&mut db, b"HOTKEYS", &args, &mut selected, 16) {
                DispatchResult::Response(Frame::Error(_)) => {}
                _ => panic!("expected error for bad COUNT argument"),
            }
        }
        // Unknown subcommand rejected.
        let args = make_args(&[b"LIMIT", b"5"]);
        match dispatch(&mut db, b"HOTKEYS", &args, &mut selected, 16) {
            DispatchResult::Response(Frame::Error(_)) => {}
            _ => panic!("expected error for LIMIT"),
        }
        // Valid COUNT on an empty sketch returns an empty array.
        let args = make_args(&[b"COUNT", b"5"]);
        match dispatch(&mut db, b"HOTKEYS", &args, &mut selected, 16) {
            DispatchResult::Response(Frame::Array(entries)) => assert!(entries.is_empty()),
            _ => panic!("expected empty array"),
        }
    }

    #[test]
    fn read_path_serves_object_and_hotkeys() {
        // Regression: the monoio handler routes every non-write command
        // through dispatch_read; OBJECT and HOTKEYS used to die in its
        // unknown-command fallback even though dispatch() handled them.
        let mut db = Database::new();
        let mut selected = 0usize;
        let set_args = make_args(&[b"k", b"v"]);
        dispatch(&mut db, b"SET", &set_args, &mut selected, 16);

        let obj_args = make_args(&[b"ENCODING", b"k"]);
        match dispatch_read(&db, b"OBJECT", &obj_args, 0, &mut selected, 16) {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::BulkString(Bytes::from("embstr")));
            }
            _ => panic!("expected OBJECT ENCODING response on read path"),
        }
        let freq_args = make_args(&[b"FREQ", b"k"]);
        match dispatch_read(&db, b"OBJECT", &freq_args, 0, &mut selected, 16) {
            DispatchResult::Response(Frame::Integer(_)) => {}
            _ => panic!("expected OBJECT FREQ integer on read path"),
        }
        match dispatch_read(&db, b"HOTKEYS", &[], 0, &mut selected, 16) {
            DispatchResult::Response(Frame::Array(_)) => {}
            _ => panic!("expected HOTKEYS array on read path"),
        }
    }

    #[test]
    fn test_dispatch_ping() {
        let mut db = Database::new();
        let mut selected = 0usize;
        let result = dispatch(&mut db, b"PING", &[], &mut selected, 16);
        match result {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::SimpleString(Bytes::from_static(b"PONG")))
            }
            _ => panic!("Expected Response"),
        }
    }

    #[test]
    fn test_dispatch_case_insensitive() {
        let mut db = Database::new();
        let mut selected = 0usize;
        let result = dispatch(&mut db, b"ping", &[], &mut selected, 16);
        match result {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::SimpleString(Bytes::from_static(b"PONG")))
            }
            _ => panic!("Expected Response"),
        }
    }

    #[test]
    fn test_dispatch_quit() {
        let mut db = Database::new();
        let mut selected = 0usize;
        let result = dispatch(&mut db, b"QUIT", &[], &mut selected, 16);
        match result {
            DispatchResult::Quit(f) => {
                assert_eq!(f, Frame::SimpleString(Bytes::from_static(b"OK")))
            }
            _ => panic!("Expected Quit"),
        }
    }

    #[test]
    fn test_dispatch_unknown_command() {
        let mut db = Database::new();
        let mut selected = 0usize;
        let result = dispatch(&mut db, b"FAKECMD", &[], &mut selected, 16);
        match result {
            DispatchResult::Response(Frame::Error(s)) => {
                assert!(s.starts_with(b"ERR unknown command"));
            }
            _ => panic!("Expected error response"),
        }
    }

    /// moon#1018: WAL replay uses `is_unknown_command` to decide whether a
    /// record reached the keyspace. It must match `err_unknown` exactly, for
    /// both of its call sites (the empty name and the fall-through), and must
    /// not mistake a handler's own error for "no handler".
    #[test]
    fn is_unknown_command_matches_err_unknown_and_nothing_else() {
        let mut db = Database::new();
        let mut selected = 0usize;
        assert!(dispatch(&mut db, b"FAKECMD", &[], &mut selected, 16).is_unknown_command());
        assert!(dispatch(&mut db, b"", &[], &mut selected, 16).is_unknown_command());
        assert!(dispatch(&mut db, b"GRAPH.CREATE", &[], &mut selected, 16).is_unknown_command());
        // A handler ran and refused: arity.
        let arity = dispatch(&mut db, b"GET", &[], &mut selected, 16);
        assert!(arity.is_error() && !arity.is_unknown_command());
        // A handler ran and applied.
        let args = [
            Frame::BulkString(Bytes::from_static(b"k")),
            Frame::BulkString(Bytes::from_static(b"v")),
        ];
        assert!(!dispatch(&mut db, b"SET", &args, &mut selected, 16).is_unknown_command());
    }

    #[test]
    fn test_dispatch_get_set() {
        let mut db = Database::new();
        let mut selected = 0usize;
        let args = make_args(&[b"foo", b"bar"]);
        let result = dispatch(&mut db, b"SET", &args, &mut selected, 16);
        match result {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::SimpleString(Bytes::from_static(b"OK")));
            }
            _ => panic!("Expected Response"),
        }
        let args = make_args(&[b"foo"]);
        let result = dispatch(&mut db, b"GET", &args, &mut selected, 16);
        match result {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::BulkString(Bytes::from_static(b"bar")));
            }
            _ => panic!("Expected Response"),
        }
    }

    #[test]
    fn test_dispatch_hset_hget() {
        let mut db = Database::new();
        let mut selected = 0usize;
        let args = make_args(&[b"myhash", b"field1", b"value1"]);
        let result = dispatch(&mut db, b"HSET", &args, &mut selected, 16);
        match result {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::Integer(1));
            }
            _ => panic!("Expected Response"),
        }
        let args = make_args(&[b"myhash", b"field1"]);
        let result = dispatch(&mut db, b"HGET", &args, &mut selected, 16);
        match result {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::BulkString(Bytes::from_static(b"value1")));
            }
            _ => panic!("Expected Response"),
        }
    }

    #[test]
    fn test_dispatch_lpush_lrange() {
        let mut db = Database::new();
        let mut selected = 0usize;
        let args = make_args(&[b"mylist", b"a", b"b", b"c"]);
        let result = dispatch(&mut db, b"LPUSH", &args, &mut selected, 16);
        match result {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::Integer(3));
            }
            _ => panic!("Expected Response"),
        }
        let args = make_args(&[b"mylist", b"0", b"-1"]);
        let result = dispatch(&mut db, b"LRANGE", &args, &mut selected, 16);
        match result {
            DispatchResult::Response(Frame::Array(items)) => {
                assert_eq!(items.len(), 3);
                assert_eq!(items[0], Frame::BulkString(Bytes::from_static(b"c")));
                assert_eq!(items[1], Frame::BulkString(Bytes::from_static(b"b")));
                assert_eq!(items[2], Frame::BulkString(Bytes::from_static(b"a")));
            }
            _ => panic!("Expected Array response"),
        }
    }

    #[test]
    fn test_dispatch_sadd_smembers() {
        let mut db = Database::new();
        let mut selected = 0usize;
        let args = make_args(&[b"myset", b"a", b"b", b"c"]);
        let result = dispatch(&mut db, b"SADD", &args, &mut selected, 16);
        match result {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::Integer(3));
            }
            _ => panic!("Expected Response"),
        }
        let args = make_args(&[b"myset"]);
        let result = dispatch(&mut db, b"SMEMBERS", &args, &mut selected, 16);
        match result {
            DispatchResult::Response(Frame::Array(members)) => {
                assert_eq!(members.len(), 3);
            }
            _ => panic!("Expected Array response"),
        }
    }

    #[test]
    fn test_object_encoding_string() {
        let mut db = Database::new();
        let mut selected = 0usize;
        // Set a string value
        let args = make_args(&[b"mykey", b"hello"]);
        dispatch(&mut db, b"SET", &args, &mut selected, 16);
        // OBJECT ENCODING mykey
        let args = make_args(&[b"ENCODING", b"mykey"]);
        match dispatch(&mut db, b"OBJECT", &args, &mut selected, 16) {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::BulkString(Bytes::from("embstr")));
            }
            _ => panic!("Expected Response"),
        }
    }

    #[test]
    fn test_object_encoding_int() {
        let mut db = Database::new();
        let mut selected = 0usize;
        let args = make_args(&[b"mykey", b"42"]);
        dispatch(&mut db, b"SET", &args, &mut selected, 16);
        let args = make_args(&[b"ENCODING", b"mykey"]);
        match dispatch(&mut db, b"OBJECT", &args, &mut selected, 16) {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::BulkString(Bytes::from("int")));
            }
            _ => panic!("Expected Response"),
        }
    }

    #[test]
    fn test_object_encoding_hash() {
        let mut db = Database::new();
        let mut selected = 0usize;
        // Small hash should start as listpack
        let args = make_args(&[b"myhash", b"f", b"v"]);
        dispatch(&mut db, b"HSET", &args, &mut selected, 16);
        let args = make_args(&[b"ENCODING", b"myhash"]);
        match dispatch(&mut db, b"OBJECT", &args, &mut selected, 16) {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::BulkString(Bytes::from("listpack")));
            }
            _ => panic!("Expected Response"),
        }
    }

    #[test]
    fn test_object_encoding_list() {
        let mut db = Database::new();
        let mut selected = 0usize;
        // Small list should start as listpack
        let args = make_args(&[b"mylist", b"a"]);
        dispatch(&mut db, b"LPUSH", &args, &mut selected, 16);
        let args = make_args(&[b"ENCODING", b"mylist"]);
        match dispatch(&mut db, b"OBJECT", &args, &mut selected, 16) {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::BulkString(Bytes::from("listpack")));
            }
            _ => panic!("Expected Response"),
        }
    }

    #[test]
    fn test_object_encoding_hash_upgrade() {
        let mut db = Database::new();
        let mut selected = 0usize;
        // Add 129 fields to trigger upgrade from listpack to hashtable
        for i in 0..129 {
            let field = format!("f{}", i);
            let value = format!("v{}", i);
            let args = make_args(&[b"myhash", field.as_bytes(), value.as_bytes()]);
            dispatch(&mut db, b"HSET", &args, &mut selected, 16);
        }
        let args = make_args(&[b"ENCODING", b"myhash"]);
        match dispatch(&mut db, b"OBJECT", &args, &mut selected, 16) {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::BulkString(Bytes::from("hashtable")));
            }
            _ => panic!("Expected Response"),
        }
    }

    #[test]
    fn test_object_encoding_list_upgrade() {
        let mut db = Database::new();
        let mut selected = 0usize;
        // Add 129 elements to trigger upgrade from listpack to linkedlist
        for i in 0..129 {
            let val = format!("v{}", i);
            let args = make_args(&[b"mylist", val.as_bytes()]);
            dispatch(&mut db, b"LPUSH", &args, &mut selected, 16);
        }
        let args = make_args(&[b"ENCODING", b"mylist"]);
        match dispatch(&mut db, b"OBJECT", &args, &mut selected, 16) {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::BulkString(Bytes::from("linkedlist")));
            }
            _ => panic!("Expected Response"),
        }
    }

    #[test]
    fn test_object_encoding_set_intset() {
        let mut db = Database::new();
        let mut selected = 0usize;
        // SADD with integer-only members should create intset
        let args = make_args(&[b"myset", b"1", b"2", b"3"]);
        dispatch(&mut db, b"SADD", &args, &mut selected, 16);
        let args = make_args(&[b"ENCODING", b"myset"]);
        match dispatch(&mut db, b"OBJECT", &args, &mut selected, 16) {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::BulkString(Bytes::from("intset")));
            }
            _ => panic!("Expected Response"),
        }
    }

    #[test]
    fn test_object_encoding_set_listpack() {
        let mut db = Database::new();
        let mut selected = 0usize;
        // A small non-integer set is a LISTPACK, matching Redis. This
        // assertion previously demanded `hashtable`, which codified moon#787:
        // `SetListpack` existed but nothing produced one that survived, and
        // the test locked the divergence in place. Verified against a redis
        // 8.6.1 oracle: `SADD myset hello world` reports `listpack`.
        let args = make_args(&[b"myset", b"hello", b"world"]);
        dispatch(&mut db, b"SADD", &args, &mut selected, 16);
        let args = make_args(&[b"ENCODING", b"myset"]);
        match dispatch(&mut db, b"OBJECT", &args, &mut selected, 16) {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::BulkString(Bytes::from("listpack")));
            }
            _ => panic!("Expected Response"),
        }
    }

    #[test]
    fn test_object_encoding_set_hashtable_past_threshold() {
        let mut db = Database::new();
        let mut selected = 0usize;
        // Past set-max-listpack-entries the set promotes to a hashtable —
        // this is what keeps the `hashtable` encoding covered now that small
        // sets are listpacks.
        for i in 0..=crate::storage::db::EncodingLimits::moon_defaults().set_entries {
            let m = format!("m{i:04}");
            let args = make_args(&[b"myset", m.as_bytes()]);
            dispatch(&mut db, b"SADD", &args, &mut selected, 16);
        }
        let args = make_args(&[b"ENCODING", b"myset"]);
        match dispatch(&mut db, b"OBJECT", &args, &mut selected, 16) {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::BulkString(Bytes::from("hashtable")));
            }
            _ => panic!("Expected Response"),
        }
    }

    #[test]
    fn test_object_encoding_missing_key() {
        let mut db = Database::new();
        let mut selected = 0usize;
        let args = make_args(&[b"ENCODING", b"nokey"]);
        match dispatch(&mut db, b"OBJECT", &args, &mut selected, 16) {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::Null);
            }
            _ => panic!("Expected Response"),
        }
    }

    #[test]
    fn test_sadd_intset_upgrade_on_non_integer() {
        let mut db = Database::new();
        let mut selected = 0usize;
        // First create intset with integers
        let args = make_args(&[b"myset", b"1", b"2", b"3"]);
        dispatch(&mut db, b"SADD", &args, &mut selected, 16);
        // Verify it's intset
        let args = make_args(&[b"ENCODING", b"myset"]);
        match dispatch(&mut db, b"OBJECT", &args, &mut selected, 16) {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::BulkString(Bytes::from("intset")));
            }
            _ => panic!("Expected Response"),
        }
        // Add a non-integer member: a small intset takes Redis's
        // `intset -> listpack` edge (the string fits `set-max-listpack-value`)
        // rather than jumping straight to the hashtable.
        let args = make_args(&[b"myset", b"hello"]);
        dispatch(&mut db, b"SADD", &args, &mut selected, 16);
        let args = make_args(&[b"ENCODING", b"myset"]);
        match dispatch(&mut db, b"OBJECT", &args, &mut selected, 16) {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::BulkString(Bytes::from("listpack")));
            }
            _ => panic!("Expected Response"),
        }
        // Verify all 4 members are present
        let args = make_args(&[b"myset"]);
        match dispatch(&mut db, b"SCARD", &args, &mut selected, 16) {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::Integer(4));
            }
            _ => panic!("Expected Response"),
        }
    }

    #[test]
    fn test_sadd_intset_add_more_integers() {
        let mut db = Database::new();
        let mut selected = 0usize;
        // Create intset
        let args = make_args(&[b"myset", b"1", b"2"]);
        dispatch(&mut db, b"SADD", &args, &mut selected, 16);
        // Add more integers -- should stay intset
        let args = make_args(&[b"myset", b"3", b"4"]);
        match dispatch(&mut db, b"SADD", &args, &mut selected, 16) {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::Integer(2));
            }
            _ => panic!("Expected Response"),
        }
        // Verify still intset
        let args = make_args(&[b"ENCODING", b"myset"]);
        match dispatch(&mut db, b"OBJECT", &args, &mut selected, 16) {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::BulkString(Bytes::from("intset")));
            }
            _ => panic!("Expected Response"),
        }
    }

    #[test]
    fn test_object_encoding_sorted_set_listpack() {
        let mut db = Database::new();
        let mut selected = 0usize;
        // A small sorted set is a LISTPACK, matching Redis. This assertion
        // previously demanded `skiplist`, which codified moon#787:
        // `SortedSetListpack` existed but nothing produced one, and the test
        // locked the divergence in place. Verified against a redis 8.6.1
        // oracle: `ZADD myzset 1 a` reports `listpack`.
        let args = make_args(&[b"myzset", b"1", b"a"]);
        dispatch(&mut db, b"ZADD", &args, &mut selected, 16);
        let args = make_args(&[b"ENCODING", b"myzset"]);
        match dispatch(&mut db, b"OBJECT", &args, &mut selected, 16) {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::BulkString(Bytes::from("listpack")));
            }
            _ => panic!("Expected Response"),
        }
    }

    #[test]
    fn test_object_encoding_sorted_set_skiplist_past_threshold() {
        let mut db = Database::new();
        let mut selected = 0usize;
        // Past zset-max-listpack-entries the zset promotes to a skiplist —
        // this is what keeps the `skiplist` encoding covered now that small
        // sorted sets are listpacks.
        for i in 0..=crate::storage::db::EncodingLimits::moon_defaults().zset_entries {
            let m = format!("m{i:04}");
            let args = make_args(&[b"myzset", b"1", m.as_bytes()]);
            dispatch(&mut db, b"ZADD", &args, &mut selected, 16);
        }
        let args = make_args(&[b"ENCODING", b"myzset"]);
        match dispatch(&mut db, b"OBJECT", &args, &mut selected, 16) {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::BulkString(Bytes::from("skiplist")));
            }
            _ => panic!("Expected Response"),
        }
    }

    #[test]
    fn test_object_help() {
        let mut db = Database::new();
        let mut selected = 0usize;
        let args = make_args(&[b"HELP"]);
        match dispatch(&mut db, b"OBJECT", &args, &mut selected, 16) {
            DispatchResult::Response(Frame::Array(items)) => {
                assert!(items.len() >= 2);
            }
            _ => panic!("Expected Array response"),
        }
    }

    #[test]
    fn test_object_unknown_subcommand() {
        let mut db = Database::new();
        let mut selected = 0usize;
        let args = make_args(&[b"BADCMD"]);
        match dispatch(&mut db, b"OBJECT", &args, &mut selected, 16) {
            DispatchResult::Response(Frame::Error(_)) => {}
            _ => panic!("Expected Error response"),
        }
    }

    #[test]
    fn test_is_dispatch_read_supported_known_reads() {
        // Commands that dispatch_read() handles — prefilter must return true.
        for cmd in &[
            b"GET" as &[u8],
            b"get",
            b"TTL",
            b"MGET",
            b"KEYS",
            b"SCAN",
            b"TYPE",
            b"HGET",
            b"HLEN",
            b"HMGET",
            b"HKEYS",
            b"HVALS",
            b"HSCAN",
            b"HGETALL",
            b"HEXISTS",
            b"SCARD",
            b"SDIFF",
            b"SSCAN",
            b"SINTER",
            b"SUNION",
            b"STRLEN",
            b"SUBSTR",
            b"SMEMBERS",
            b"SISMEMBER",
            b"SMISMEMBER",
            b"SRANDMEMBER",
            b"ZCARD",
            b"ZRANK",
            b"ZSCAN",
            b"ZSCORE",
            b"ZRANGE",
            b"ZCOUNT",
            b"ZREVRANK",
            b"ZREVRANGE",
            b"ZLEXCOUNT",
            b"ZRANGEBYSCORE",
            b"ZREVRANGEBYSCORE",
            b"ZRANGEBYLEX",
            b"ZREVRANGEBYLEX",
            b"LLEN",
            b"LRANGE",
            b"LINDEX",
            b"PTTL",
            b"PING",
            b"ECHO",
            b"INFO",
            b"EXISTS",
            b"GETRANGE",
            b"COMMAND",
            // contract v2: the 25 new read arms
            b"LCS",
            b"WAIT",
            b"XLEN",
            b"XREAD",
            b"XRANGE",
            b"XREVRANGE",
            b"XINFO",
            b"XPENDING",
            b"GEOPOS",
            b"GEODIST",
            b"GEOHASH",
            b"GEOSEARCH",
            b"ZDIFF",
            b"ZINTER",
            b"ZUNION",
            b"ZINTERCARD",
            b"ZRANDMEMBER",
            b"ZMSCORE",
            b"RANDOMKEY",
            b"EXPIRETIME",
            b"PEXPIRETIME",
            b"TOUCH",
            b"LOLWUT",
            b"TIME",
            b"SLOWLOG",
        ] {
            assert!(
                is_dispatch_read_supported(cmd),
                "{} should be supported",
                std::str::from_utf8(cmd).unwrap()
            );
        }
    }

    #[test]
    fn test_is_dispatch_read_supported_non_reads() {
        // Write commands and unknown commands — prefilter must return false.
        for cmd in &[
            b"SET" as &[u8],
            b"DEL",
            b"RPUSH",
            b"LPUSH",
            b"UNKNOWN",
            b"",
            b"X",
            b"FLUSHDB",
            b"FLUSHALL",
            // BGSAVE shares (6, b'b') bucket with BITPOS — prefilter is coarse
            // OBJECT moved to the read path (it is a pure read; the missing
            // arm made it unreachable over the wire).
            // NOTE: WAIT and RANDOMKEY were here before contract v2; they now
            // have dispatch_read arms and gate buckets — moved to the supported
            // test above. Leaving this comment so git-blame is clear.
        ] {
            assert!(
                !is_dispatch_read_supported(cmd),
                "{} should NOT be supported",
                std::str::from_utf8(cmd).unwrap_or("<empty>")
            );
        }
    }

    #[test]
    fn test_dispatch_read_parity_with_prefilter() {
        // For commands the prefilter accepts, dispatch_read must not panic.
        let db = Database::new();
        let now_ms = 0u64;
        for cmd in &[
            b"GET" as &[u8],
            b"HGET",
            b"SCARD",
            b"ZRANK",
            b"LLEN",
            b"GETRANGE",
        ] {
            assert!(is_dispatch_read_supported(cmd));
            // dispatch_read returns Frame — should not panic, even without args.
            let mut selected = 0usize;
            let _result = dispatch_read(&db, cmd, &[], now_ms, &mut selected, 16);
        }
    }

    // ── T1.3: reframed "not implemented" errors ───────────────────────────

    fn dispatch_resp(cmd: &[u8], args: &[&[u8]]) -> Frame {
        let mut db = Database::new();
        let mut selected = 0usize;
        let frame_args = make_args(args);
        match dispatch(&mut db, cmd, &frame_args, &mut selected, 1) {
            DispatchResult::Response(f) => f,
            DispatchResult::Quit(_) => panic!("unexpected Quit result"),
        }
    }

    /// SWAPDB reaching `cmd_dispatch()` directly means the caller bypassed the
    /// handler layer — the stub returns an informative error rather than silently
    /// succeeding or panicking.  Real SWAPDB is implemented at the handler layer
    /// (handler_monoio, handler_sharded, handler_single).
    #[test]
    fn swapdb_dispatch_stub_returns_error() {
        let frame = dispatch_resp(b"SWAPDB", &[b"0", b"1"]);
        match frame {
            Frame::Error(msg) => {
                let text = std::str::from_utf8(&msg).unwrap();
                assert!(
                    text.contains("handler level"),
                    "stub should mention handler layer, got: {text}"
                );
            }
            other => panic!("expected Error frame, got {other:?}"),
        }
    }

    #[test]
    fn move_dispatch_fallback_returns_error() {
        // MOVE is intercepted by handler-level code before dispatch() is called in
        // production. This test verifies the defensive fallback still returns an
        // error frame (not a panic or "unknown command") when MOVE reaches dispatch()
        // directly (e.g., via unit-test bypassing handler interception).
        let frame = dispatch_resp(b"MOVE", &[b"mykey", b"1"]);
        assert!(
            matches!(frame, Frame::Error(_)),
            "MOVE fallback in dispatch() must return Frame::Error, got {frame:?}"
        );
    }

    // ── RPOPLPUSH (moon#520) ──────────────────────────────────────────────
    //
    // `RPOPLPUSH source destination` is exactly `LMOVE source destination
    // RIGHT LEFT`. It was registered in the routing/metrics tables and
    // synthesised internally by BRPOPLPUSH, but had no dispatch arm and no
    // `metadata.rs` entry, so the one thing clients reach answered
    // "unknown command".

    /// Drive both commands through `dispatch` on the SAME fixture and require
    /// byte-identical replies and byte-identical resulting keyspaces. Asserting
    /// equivalence rather than a hardcoded expectation is the point: RPOPLPUSH
    /// must not be able to drift away from LMOVE later.
    #[test]
    fn rpoplpush_is_lmove_right_left() {
        fn run(cmd: &[u8], args: &[&[u8]]) -> (Frame, Frame, Frame) {
            let mut db = Database::new();
            let mut selected = 0usize;
            for e in [b"a".as_ref(), b"b".as_ref(), b"c".as_ref()] {
                let _ = dispatch(
                    &mut db,
                    b"RPUSH",
                    &make_args(&[b"src", e]),
                    &mut selected,
                    16,
                );
            }
            let _ = dispatch(
                &mut db,
                b"RPUSH",
                &make_args(&[b"dst", b"z"]),
                &mut selected,
                16,
            );
            let moved = match dispatch(&mut db, cmd, &make_args(args), &mut selected, 16) {
                DispatchResult::Response(f) => f,
                DispatchResult::Quit(_) => panic!("unexpected Quit"),
            };
            let src = match dispatch(
                &mut db,
                b"LRANGE",
                &make_args(&[b"src", b"0", b"-1"]),
                &mut selected,
                16,
            ) {
                DispatchResult::Response(f) => f,
                DispatchResult::Quit(_) => panic!("unexpected Quit"),
            };
            let dst = match dispatch(
                &mut db,
                b"LRANGE",
                &make_args(&[b"dst", b"0", b"-1"]),
                &mut selected,
                16,
            ) {
                DispatchResult::Response(f) => f,
                DispatchResult::Quit(_) => panic!("unexpected Quit"),
            };
            (moved, src, dst)
        }

        let via_rpoplpush = run(b"RPOPLPUSH", &[b"src", b"dst"]);
        let via_lmove = run(b"LMOVE", &[b"src", b"dst", b"RIGHT", b"LEFT"]);
        assert_eq!(
            via_rpoplpush, via_lmove,
            "RPOPLPUSH must be indistinguishable from LMOVE ... RIGHT LEFT"
        );
        assert_eq!(
            via_rpoplpush.0,
            Frame::BulkString(Bytes::from_static(b"c")),
            "the reply is the popped element"
        );
    }

    /// An empty or absent source is the null BULK (`$-1`), same as LMOVE —
    /// not the null array, and not an error.
    #[test]
    fn rpoplpush_missing_source_is_null_bulk() {
        assert_eq!(
            dispatch_resp(b"RPOPLPUSH", &[b"nosrc", b"dst"]),
            Frame::Null
        );
    }

    #[test]
    fn rpoplpush_wrong_arity_is_an_error() {
        // Assert the TEXT, not just "an error": "unknown command" is also an
        // error, so `matches!(.., Error(_))` passes before the arm exists and
        // proves nothing.
        let short: &[&[u8]] = &[b"only-one"];
        let long: &[&[u8]] = &[b"a", b"b", b"c"];
        for args in [short, long] {
            match dispatch_resp(b"RPOPLPUSH", args) {
                Frame::Error(e) => {
                    let text = String::from_utf8_lossy(&e);
                    assert!(
                        text.contains("wrong number of arguments"),
                        "arity error expected, got {text}"
                    );
                }
                other => panic!("expected Error, got {other:?}"),
            }
        }
    }

    /// Lowercase must reach the same arm — clients send whatever they send.
    #[test]
    fn rpoplpush_is_case_insensitive() {
        let mut db = Database::new();
        let mut selected = 0usize;
        let _ = dispatch(
            &mut db,
            b"RPUSH",
            &make_args(&[b"s", b"v"]),
            &mut selected,
            16,
        );
        match dispatch(
            &mut db,
            b"rpoplpush",
            &make_args(&[b"s", b"d"]),
            &mut selected,
            16,
        ) {
            DispatchResult::Response(f) => {
                assert_eq!(f, Frame::BulkString(Bytes::from_static(b"v")))
            }
            DispatchResult::Quit(_) => panic!("unexpected Quit"),
        }
    }

    /// `COMMAND INFO rpoplpush` answered an empty array, so drivers doing
    /// feature detection concluded the command did not exist — while
    /// `src/workspace/mod.rs` and the metrics labels already named it. The
    /// registry entry must match LMOVE's shape (both are two-key writes) and
    /// carry the LIST + SLOW ACL categories Redis gives it.
    #[test]
    fn rpoplpush_is_registered_in_the_metadata_registry() {
        use crate::command::metadata::{AclCategories, CommandFlags};
        let meta = crate::command::metadata::lookup(b"RPOPLPUSH")
            .expect("RPOPLPUSH must be in COMMAND_META so COMMAND INFO/DOCS stop lying");
        assert_eq!(meta.arity, 3, "RPOPLPUSH source destination");
        assert!(meta.flags.contains(CommandFlags::WRITE));
        assert!(crate::command::metadata::is_write(b"RPOPLPUSH"));
        let lmove = crate::command::metadata::lookup(b"LMOVE").expect("LMOVE registered");
        assert_eq!(
            (meta.first_key, meta.last_key, meta.step),
            (lmove.first_key, lmove.last_key, lmove.step),
            "same two-key spec as LMOVE, so cluster key extraction agrees"
        );
        assert!(meta.acl_categories.contains(AclCategories::LIST));
        assert!(meta.acl_categories.contains(AclCategories::SLOW));
    }
}
