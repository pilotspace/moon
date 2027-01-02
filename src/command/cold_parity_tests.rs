//! Every keyspace command answers a key that was moved to disk exactly as it
//! answers the same key in memory.
//!
//! A command that looks only at the hot table takes a spilled key for a
//! missing one. `RENAME` aborted the server that way, `HDEL` and `EXPIRE`
//! answered 0 and changed nothing. Nothing failed, because each command had to
//! be remembered by hand.
//!
//! So the list comes from the command table: a registered command that reads
//! or writes and has neither a case in [`CASES`] nor a reason in [`NOT_HERE`]
//! fails `every_data_command_has_a_case`. A new command gets a row here.
//!
//! Each case runs on three databases with the same content: in memory, spilled
//! to a real spill file, and with the spill still in flight. The reply and
//! the state left behind must match.

use bytes::Bytes;

use super::keyspace::move_cmd::move_cold_tests::cold_db_of;
use super::metadata::{COMMAND_META, CommandFlags};
use super::{DispatchResult, dispatch, dispatch_read};
use crate::protocol::Frame;
use crate::storage::Database;
use crate::storage::db::PendingSpill;
use crate::storage::entry::Entry;
use crate::storage::eviction::build_spill_payload;
use crate::storage::tiered::kv_spill::SpillEntry;

/// Commands that run before the case. `K` and `L` hold the type under test,
/// `T` does not exist.
type Seed = &'static [&'static str];

const STR: Seed = &["SET K hello", "SET L help"];
const INT: Seed = &["SET K 10"];
const TTL: Seed = &["SET K v PX 5000000", "SET L w"];
const HASH: Seed = &["HSET K f 1 g 2 h x", "HPEXPIRE K 5000000 FIELDS 1 g"];
const LIST: Seed = &["RPUSH K a b c b", "RPUSH L z"];
const NUMS: Seed = &["RPUSH K 3 1 2"];
const SET: Seed = &["SADD K a b c", "SADD L b c d"];
const ZSET: Seed = &["ZADD K 1 a 2 b 3 c", "ZADD L 5 b"];
const LEX: Seed = &["ZADD K 0 a 0 b 0 c"];
const GEO: Seed = &["GEOADD K 13.3 38.1 p 15.0 37.5 c"];
const HLL: Seed = &["PFADD K a b", "PFADD L c"];
const STREAM: Seed = &[
    "XADD K 1-1 a 1",
    "XADD K 2-1 b 2",
    "XGROUP CREATE K grp 0",
    "XREADGROUP GROUP grp c1 COUNT 1 STREAMS K >",
];
const JSON: Seed = &[
    r#"JSON.SET K $ {"a":1,"l":[1,2],"s":"x","b":true}"#,
    r#"JSON.SET L $ {"a":2}"#,
];

/// `|`-separated commands per seed. An absolute deadline stands in for a
/// relative one where the reply carries it.
const CASES: &[(Seed, &str)] = &[
    (
        STR,
        "GET K|STRLEN K|APPEND K x|GETRANGE K 0 2|SUBSTR K 0 1|SETRANGE K 1 Z|GETSET K n|\
         GETDEL K|GETEX K|GETEX K EX 100|GETEX K PERSIST|SET K q|SET K q NX|SET K q XX|\
         SET K q GET|SET K q KEEPTTL|SETNX K q|SETEX K 100 q|PSETEX K 100000 q|MGET K L T|\
         MSET K 1 T 2|MSETNX K 1 T 2|BITCOUNT K|GETBIT K 1|SETBIT K 1 1|BITPOS K 1|\
         BITOP AND T K L|BITOP NOT T K|BITFIELD K SET u8 0 65|BITFIELD_RO K GET u8 0|LCS K L",
    ),
    (INT, "INCR K|DECR K|INCRBY K 5|DECRBY K 5|INCRBYFLOAT K 0.5"),
    (
        TTL,
        "TTL K|PTTL K|EXPIRETIME K|PEXPIRETIME K|PERSIST K|EXPIRE K 100|EXPIRE K 100 NX|\
         EXPIRE K 100 XX|EXPIRE K 100 GT|EXPIRE K 100 LT|EXPIRE K 0|EXPIRE L 100|EXPIRE L -1|\
         PEXPIRE K 100000|PEXPIRE L 100000|PEXPIRE L -1|EXPIREAT K 9999999999|EXPIREAT L 1|\
         PEXPIREAT L 9999999999000|PEXPIREAT L 1|SET K q KEEPTTL|GET K|RENAME K T|COPY K T|\
         DUMP K|APPEND K x",
    ),
    (
        STR,
        "EXISTS K L T|TYPE K|DEL K|DEL K L T|UNLINK K L T|TOUCH K T|COPY K T|COPY K L|\
         COPY K L REPLACE|RENAME K T|RENAME K L|RENAME K K|RENAME T K|RENAMENX K T|RENAMENX K L|\
         RENAMENX K K|DUMP K|RESTORE K 0 x|RESTORE K 1 x REPLACE ABSTTL|OBJECT ENCODING K|\
         OBJECT REFCOUNT K|DBSIZE|KEYS *|RANDOMKEY",
    ),
    (
        HASH,
        "HGET K f|HMGET K f z|HGETALL K|HLEN K|HEXISTS K f|HEXISTS K z|HKEYS K|HVALS K|\
         HSTRLEN K h|HSET K f 9 n 1|HSET K g 9|HSETNX K f 9|HSETNX K z 9|HMSET K f 9|HDEL K f|\
         HDEL K g|HDEL K f g h|HDEL K z|HINCRBY K f 1|HINCRBYFLOAT K f 0.5|HSCAN K 0|\
         HRANDFIELD K 3|HEXPIRE K 100 FIELDS 2 f z|HPEXPIRE K 100000 FIELDS 1 f|\
         HEXPIREAT K 9999999999 FIELDS 1 f|HPEXPIREAT K 9999999999000 NX FIELDS 2 f g|\
         HEXPIREAT K 1 FIELDS 1 f|HTTL K FIELDS 3 f g z|HPTTL K FIELDS 2 f z|\
         HEXPIRETIME K FIELDS 3 f g z|HPEXPIRETIME K FIELDS 3 f g z|HPERSIST K FIELDS 3 f g z|\
         HGETDEL K FIELDS 2 f z|HGETDEL K FIELDS 3 f g h|HGETEX K EX 100 FIELDS 1 f|\
         HGETEX K PERSIST FIELDS 1 g|RENAME K T|COPY K T|EXPIRE K 100|DEL K|TYPE K|DUMP K|SET K q|GET K",
    ),
    (
        LIST,
        "LLEN K|LRANGE K 0 -1|LINDEX K 1|LPUSH K z|RPUSH K z|LPUSHX K z|RPUSHX K z|LPOP K|\
         RPOP K|LPOP K 9|LSET K 0 q|LREM K 0 b|LTRIM K 0 1|LTRIM K 9 9|LINSERT K BEFORE b q|\
         LPOS K b|RPOPLPUSH K T|RPOPLPUSH K L|LMOVE K T LEFT RIGHT|LMOVE K L LEFT RIGHT|\
         LMPOP 1 K LEFT|SORT K ALPHA|RENAME K T|COPY K T|EXPIRE K 100|DEL K|TYPE K|DUMP K|SADD K q",
    ),
    (
        NUMS,
        "SORT K|SORT_RO K|SORT K DESC LIMIT 0 2|SORT K STORE T",
    ),
    (
        SET,
        "SCARD K|SMEMBERS K|SISMEMBER K a|SMISMEMBER K a z|SADD K z|SADD K a|SREM K a|\
         SREM K a b c|SRANDMEMBER K 3|SPOP K 3|SMOVE K T a|SMOVE K L a|SINTER K L|SUNION K L|\
         SDIFF K L|SINTERSTORE T K L|SUNIONSTORE T K L|SDIFFSTORE T K L|SINTERCARD 2 K L|\
         SSCAN K 0|RENAME K T|COPY K T|EXPIRE K 100|DEL K|TYPE K|HSET K q 1",
    ),
    (
        ZSET,
        "ZCARD K|ZSCORE K a|ZMSCORE K a z|ZRANK K b|ZREVRANK K b|ZRANGE K 0 -1 WITHSCORES|\
         ZREVRANGE K 0 -1|ZRANGEBYSCORE K 1 2|ZREVRANGEBYSCORE K 2 1|ZCOUNT K 1 2|ZADD K 9 a|\
         ZADD K NX 9 a|ZADD K XX CH 9 a|ZINCRBY K 1 a|ZREM K a|ZREM K a b c|ZPOPMIN K|\
         ZPOPMAX K 9|ZMPOP 1 K MIN|ZREMRANGEBYRANK K 0 0|ZREMRANGEBYSCORE K 1 2|\
         ZRANGESTORE T K 0 -1|ZUNIONSTORE T 2 K L|ZINTERSTORE T 2 K L|ZDIFFSTORE T 2 K L|\
         ZUNION 2 K L|ZINTER 2 K L|ZDIFF 2 K L|ZINTERCARD 2 K L|ZSCAN K 0|ZRANDMEMBER K 3|\
         RENAME K T|COPY K T|EXPIRE K 100|DEL K|TYPE K|LPUSH K z",
    ),
    (
        LEX,
        "ZLEXCOUNT K - +|ZRANGEBYLEX K - +|ZREVRANGEBYLEX K + -|ZREMRANGEBYLEX K [a [b",
    ),
    (
        GEO,
        "GEOADD K 13.5 38.0 q|GEOPOS K p|GEODIST K p c|GEOHASH K p|\
         GEOSEARCH K FROMMEMBER p BYRADIUS 300 km ASC|\
         GEOSEARCHSTORE T K FROMMEMBER p BYRADIUS 300 km|GEORADIUS K 14 38 300 km ASC|\
         GEORADIUS_RO K 14 38 300 km ASC|GEORADIUSBYMEMBER K p 300 km ASC|\
         GEORADIUSBYMEMBER_RO K p 300 km ASC",
    ),
    (
        HLL,
        "PFADD K a|PFADD K q|PFCOUNT K|PFCOUNT K L|PFMERGE T K L|PFMERGE K L",
    ),
    (
        STREAM,
        "XADD K 3-1 c 3|XADD K 1-5 c 3|XADD K NOMKSTREAM 3-1 c 3|XLEN K|XRANGE K - +|\
         XREVRANGE K + -|XDEL K 1-1|XTRIM K MAXLEN 1|XSETID K 9-9|XACK K grp 1-1|\
         XREAD STREAMS K 0|XREADGROUP GROUP grp c1 STREAMS K >|XGROUP CREATE K g2 0|\
         XGROUP DESTROY K grp|XGROUP SETID K grp 1-1|XGROUP CREATECONSUMER K grp c9|\
         XGROUP DELCONSUMER K grp c1|XPENDING K grp|XCLAIM K grp c2 0 1-1 JUSTID|\
         XAUTOCLAIM K grp c2 0 0 JUSTID|XINFO GROUPS K|RENAME K T|COPY K T|EXPIRE K 100|DEL K|TYPE K",
    ),
    (
        JSON,
        "JSON.GET K|JSON.SET K $.a 5|JSON.SET K $ 1 NX|JSON.SET K $.z 1|JSON.MGET K L T $.a|\
         JSON.MSET K $.a 7 L $.a 8|JSON.MERGE K $ {\"q\":1}|JSON.DEL K $.a|JSON.DEL K|\
         JSON.FORGET K $.a|JSON.TYPE K $|JSON.NUMINCRBY K $.a 1|JSON.NUMMULTBY K $.a 2|\
         JSON.STRAPPEND K $.s \"y\"|JSON.STRLEN K $.s|JSON.ARRAPPEND K $.l 3|\
         JSON.ARRINDEX K $.l 2|JSON.ARRINSERT K $.l 0 9|JSON.ARRLEN K $.l|JSON.ARRPOP K $.l|\
         JSON.ARRTRIM K $.l 0 0|JSON.OBJKEYS K $|JSON.OBJLEN K $|JSON.CLEAR K $|\
         JSON.TOGGLE K $.b|JSON.RESP K|RENAME K T|COPY K T|EXPIRE K 100|DEL K|TYPE K",
    ),
];

/// Commands that read or write but have no case, and why. A trailing `*`
/// covers a family.
const NOT_HERE: &[(&str, &str)] = &[
    // Two databases at once: `keyspace::move_cmd::move_cold_tests`.
    ("MOVE", "handled outside dispatch"),
    // Blocking forms: the connection runs them, through the same accessors as
    // their plain forms above.
    ("BLPOP", "handled outside dispatch"),
    ("BRPOP", "handled outside dispatch"),
    ("BLMOVE", "handled outside dispatch"),
    ("BLMPOP", "handled outside dispatch"),
    ("BRPOPLPUSH", "handled outside dispatch"),
    ("BZPOPMIN", "handled outside dispatch"),
    ("BZPOPMAX", "handled outside dispatch"),
    ("BZMPOP", "handled outside dispatch"),
    // WATCH: `a_watched_key_on_disk_has_a_version_until_it_changes` below.
    ("WATCH", "handled outside dispatch"),
    // Its cursor walks the hot table before the cold index, so the order and
    // the cursor differ by design; moon#1324 tracks what it may omit.
    ("SCAN", "covered by the scan tests"),
    ("JSON.DEBUG", "reports memory, which differs on disk"),
    ("MEMORY", "reports memory, which differs on disk"),
    // Whole databases.
    ("FLUSHDB", "no key argument"),
    ("FLUSHALL", "no key argument"),
    ("SWAPDB", "no key argument"),
    // No keyspace data.
    ("PING", "no data"),
    ("ECHO", "no data"),
    ("QUIT", "no data"),
    ("SELECT", "no data"),
    ("INFO", "no data"),
    ("COMMAND", "no data"),
    ("WAIT", "no data"),
    ("LASTSAVE", "no data"),
    ("HOTKEYS", "no data"),
    ("TIME", "no data"),
    ("LOLWUT", "no data"),
    ("MULTI", "no data"),
    ("DISCARD", "no data"),
    ("UNWATCH", "no data"),
    ("TXN", "no data"),
    ("SCRIPT", "no data"),
    ("FUNCTION", "no data"),
    // They run the commands above.
    ("EVAL*", "runs other commands"),
    ("FCALL*", "runs other commands"),
    // Engines with their own stores.
    ("FT.*", "own store"),
    ("GRAPH.*", "own store"),
    ("TEMPORAL.*", "own store"),
    ("WS", "own store"),
    ("MQ", "own store"),
];

fn frames(line: &str) -> (Bytes, Vec<Frame>) {
    let mut words = line
        .split(' ')
        .map(|w| Bytes::copy_from_slice(w.as_bytes()));
    let cmd = words.next().expect("a command name");
    (cmd, words.map(Frame::BulkString).collect())
}

fn reply(result: DispatchResult) -> Frame {
    match result {
        DispatchResult::Response(f) | DispatchResult::Quit(f) => f,
    }
}

fn run(db: &mut Database, line: &str) -> Frame {
    let (cmd, args) = frames(line);
    reply(dispatch(db, &cmd, &args, &mut 0, 16))
}

fn seeded(seed: Seed) -> Database {
    let mut db = Database::new();
    db.refresh_now();
    for line in seed {
        let r = run(&mut db, line);
        assert!(!matches!(r, Frame::Error(_)), "seed {line}: {r:?}");
    }
    db
}

#[derive(Clone, Copy, Debug)]
enum Plane {
    /// In a spill file, indexed by the production rebuild.
    OnDisk,
    /// Out of the hot table, its spill not completed yet.
    InFlight,
}

/// The content of `seeded(seed)`, none of it in the hot table.
fn spilled(seed: Seed, plane: Plane, dir: &std::path::Path) -> Database {
    let hot = seeded(seed);
    let entries: Vec<SpillEntry> = hot
        .data()
        .iter()
        .map(|(key, entry)| {
            let (value_type, value_bytes, flags, ttl_ms) =
                build_spill_payload(entry).expect("spill payload");
            SpillEntry {
                key: Bytes::copy_from_slice(key.as_bytes()),
                value_bytes,
                value_type,
                flags,
                ttl_ms,
            }
        })
        .collect();
    let mut db = match plane {
        Plane::OnDisk => cold_db_of(dir, 5, &entries),
        Plane::InFlight => {
            let mut db = Database::new();
            for e in entries {
                db.spill_inflight_mark(
                    e.key,
                    PendingSpill {
                        req_id: 7,
                        value_type: e.value_type,
                        value_bytes: e.value_bytes,
                        ttl_ms: e.ttl_ms,
                    },
                );
            }
            db
        }
    };
    db.refresh_now();
    assert_eq!(db.data().iter().count(), 0, "fixture: nothing is hot");
    db
}

/// A reply with what may differ between two equal databases taken out: the
/// order of an unordered collection, random choices, a clock tick.
fn comparable(line: &str, frame: Frame) -> String {
    const UNORDERED: &[&str] = &[
        "HKEYS",
        "HVALS",
        "HSCAN",
        "HRANDFIELD",
        "SMEMBERS",
        "SINTER",
        "SUNION",
        "SDIFF",
        "SSCAN",
        "SPOP",
        "SRANDMEMBER",
        "ZSCAN",
        "ZRANDMEMBER",
        "KEYS",
    ];
    let name = line.split(' ').next().unwrap_or_default();
    match (name, frame) {
        // Field order is free in the payload; RESTORE is where it matters.
        ("DUMP", Frame::BulkString(b)) => format!("{} bytes", b.len()),
        ("RANDOMKEY", Frame::BulkString(_)) => "a key".to_owned(),
        // The clock moves between the two runs; `state` compares deadlines.
        ("TTL" | "PTTL" | "EXPIRETIME" | "PEXPIRETIME", Frame::Integer(n)) if n > 0 => {
            "a deadline".to_owned()
        }
        // Groups live in a hash map.
        ("XINFO", Frame::Array(items)) => {
            let mut groups: Vec<String> = items.iter().map(|f| format!("{f:?}")).collect();
            groups.sort();
            groups.join(" ")
        }
        ("HTTL" | "HPTTL" | "HEXPIRETIME" | "HPEXPIRETIME", Frame::Array(items)) => items
            .iter()
            .map(|f| match f {
                Frame::Integer(n) if *n > 0 => "ttl ".to_owned(),
                other => format!("{other:?} "),
            })
            .collect(),
        // Sorted by pair, so that a value under the wrong field is seen.
        ("HGETALL", f) => {
            let mut leaves = Vec::new();
            flatten(&f, &mut leaves);
            let mut pairs: Vec<String> = leaves.chunks(2).map(|p| p.join("=")).collect();
            pairs.sort();
            pairs.join(" ")
        }
        (_, f) if UNORDERED.contains(&name) => {
            let mut leaves = Vec::new();
            flatten(&f, &mut leaves);
            leaves.sort();
            leaves.join(" ")
        }
        (_, f) => format!("{f:?}"),
    }
}

fn flatten(frame: &Frame, out: &mut Vec<String>) {
    match frame {
        Frame::Array(items) | Frame::Set(items) => items.iter().for_each(|f| flatten(f, out)),
        Frame::Map(pairs) => pairs.iter().for_each(|(k, v)| {
            flatten(k, out);
            flatten(v, out);
        }),
        other => out.push(format!("{other:?}")),
    }
}

/// What a command left behind: under each key its value, which hash fields
/// have a deadline and its stream groups, then the deadlines themselves, of
/// the keys and of their hash fields.
fn state(db: &mut Database) -> (String, Vec<u64>) {
    const KEYS: [&str; 3] = ["K", "L", "T"];
    let values = KEYS
        .map(|k| {
            let value = db
                .get(k.as_bytes())
                .map(|e| super::debug_digest::to_hex(&super::debug_digest::object_digest(e)));
            let fields = comparable("HTTL", run(db, &format!("HTTL {k} FIELDS 3 f g h")));
            let groups = comparable("XINFO", run(db, &format!("XINFO GROUPS {k}")));
            format!("{k}: {value:?} fields {fields} groups {groups}")
        })
        .join("\n  ");
    let mut deadlines = Vec::new();
    for k in KEYS {
        deadlines.push(db.get(k.as_bytes()).map_or(0, |e| e.expires_at_ms()));
        let fields = run(db, &format!("HPEXPIRETIME {k} FIELDS 3 f g h"));
        for i in 0..3 {
            deadlines.push(match &fields {
                Frame::Array(items) => match items.get(i) {
                    Some(Frame::Integer(n)) => u64::try_from(*n).unwrap_or(0),
                    _ => 0,
                },
                _ => 0,
            });
        }
    }
    (values, deadlines)
}

/// Equal values, and deadlines set within the same few seconds.
fn same_state(a: &(String, Vec<u64>), b: &(String, Vec<u64>)) -> bool {
    a.0 == b.0
        && a.1
            .iter()
            .zip(&b.1)
            .all(|(x, y)| (*x == 0) == (*y == 0) && x.abs_diff(*y) < 10_000)
}

fn cases() -> impl Iterator<Item = (Seed, &'static str)> {
    CASES
        .iter()
        .flat_map(|(seed, lines)| lines.split('|').map(move |l| (*seed, l)))
}

fn is_readonly(line: &str) -> bool {
    let name = line.split(' ').next().unwrap_or_default();
    COMMAND_META
        .get(name)
        .is_some_and(|m| m.flags.contains(CommandFlags::READONLY))
}

fn compare(plane: Plane) {
    let mut wrong = Vec::new();
    for (seed, line) in cases() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut hot = seeded(seed);
        let mut cold = spilled(seed, plane, dir.path());
        if is_readonly(line) {
            // The shared-borrow path, which cannot bring the key back.
            let (cmd, args) = frames(line);
            let on = |db: &Database| {
                comparable(
                    line,
                    reply(dispatch_read(db, &cmd, &args, db.now_ms(), &mut 0, 16)),
                )
            };
            let (want, got) = (on(&hot), on(&cold));
            if want != got {
                wrong.push(format!(
                    "{line} (shared read)\n  memory {want}\n  {plane:?} {got}"
                ));
            }
        }
        let want = comparable(line, run(&mut hot, line));
        let got = comparable(line, run(&mut cold, line));
        let (want_state, got_state) = (state(&mut hot), state(&mut cold));
        if want != got || !same_state(&want_state, &got_state) {
            wrong.push(format!(
                "{line}\n  memory {want}\n  {want_state:?}\n  {plane:?} {got}\n  {got_state:?}"
            ));
        }
    }
    assert!(
        wrong.is_empty(),
        "{} case(s) differ between memory and {plane:?}:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

#[test]
fn a_key_on_disk_answers_as_in_memory() {
    compare(Plane::OnDisk);
}

#[test]
fn a_key_whose_spill_is_in_flight_answers_as_in_memory() {
    compare(Plane::InFlight);
}

#[test]
fn every_data_command_has_a_case() {
    let covered: std::collections::HashSet<&str> = cases()
        .filter_map(|(_, line)| line.split(' ').next())
        .collect();
    let excused = |name: &str| {
        NOT_HERE.iter().any(|(n, _)| match n.strip_suffix('*') {
            Some(family) => name.starts_with(family),
            None => name == *n,
        })
    };
    let mut missing: Vec<&str> = COMMAND_META
        .values()
        .filter(|m| {
            m.flags.contains(CommandFlags::WRITE) || m.flags.contains(CommandFlags::READONLY)
        })
        .map(|m| m.name)
        .filter(|name| !covered.contains(name) && !excused(name))
        .collect();
    missing.sort_unstable();
    assert!(
        missing.is_empty(),
        "no case for a key on disk: {missing:?}. Add a row to CASES (or a reason to NOT_HERE)"
    );
}

/// The case list is only as good as its commands: one that is refused for its
/// syntax compares two equal errors and proves nothing.
#[test]
fn no_case_is_a_syntax_error() {
    let refused: Vec<String> = cases()
        .filter_map(|(seed, line)| match run(&mut seeded(seed), line) {
            Frame::Error(e)
                if !e.starts_with(b"WRONGTYPE")
                    // Meant to be refused: a missing source, a bad payload, an old ID.
                    && !line.starts_with("RENAME T")
                    && !line.starts_with("RESTORE")
                    && line != "XADD K 1-5 c 3" =>
            {
                Some(format!("{line}: {}", String::from_utf8_lossy(&e)))
            }
            _ => None,
        })
        .collect();
    assert!(refused.is_empty(), "{refused:#?}");
}

/// `WATCH` records a key's version and `EXEC` compares it. A spilled key used
/// to read as version 0, "missing", so deleting it went unnoticed.
#[test]
fn a_watched_key_on_disk_has_a_version_until_it_changes() {
    for plane in [Plane::OnDisk, Plane::InFlight] {
        for write in [
            "DEL K",
            "UNLINK K",
            "SET K other",
            "APPEND K x",
            "RENAME K T",
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            let mut db = spilled(STR, plane, dir.path());
            let watched = db.get_version(b"K");
            assert_ne!(watched, 0, "{plane:?}: the key exists");
            assert_ne!(watched, db.get_version(b"T"), "{plane:?}");
            run(&mut db, "EXISTS K");
            assert_eq!(watched, db.get_version(b"K"), "{plane:?}: nothing changed");
            run(&mut db, write);
            assert_ne!(watched, db.get_version(b"K"), "{plane:?}: {write}");
        }
    }
}

/// `SET ... PX` on a spilled key leaves the old copy on disk. Once the new value
/// expires the key is gone: no command may find the old one. `HSET` brought it
/// back with all its fields.
#[test]
fn a_replaced_copy_on_disk_does_not_return_when_its_successor_expires() {
    let expire_all = |db: &mut Database| {
        let past = db.now_ms() - 1;
        for key in [&b"K"[..], b"L"] {
            db.set(
                key,
                Entry::new_string_with_expiry(Bytes::from_static(b"successor"), past),
            );
        }
    };
    let mut wrong = Vec::new();
    for (seed, line) in cases() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut want_db = Database::new();
        want_db.refresh_now();
        let mut got_db = spilled(seed, Plane::OnDisk, dir.path());
        expire_all(&mut want_db);
        expire_all(&mut got_db);
        if is_readonly(line) {
            let (cmd, args) = frames(line);
            let on = |db: &Database| {
                comparable(
                    line,
                    reply(dispatch_read(db, &cmd, &args, db.now_ms(), &mut 0, 16)),
                )
            };
            let (want, got) = (on(&want_db), on(&got_db));
            if want != got {
                wrong.push(format!("{line} (shared read)\n  want {want}\n  got {got}"));
            }
        }
        let want = comparable(line, run(&mut want_db, line));
        let got = comparable(line, run(&mut got_db, line));
        let (want_state, got_state) = (state(&mut want_db), state(&mut got_db));
        if want != got || !same_state(&want_state, &got_state) {
            wrong.push(format!(
                "{line}\n  want {want} {want_state:?}\n  got {got} {got_state:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
}

/// A hash in memory can still have an older copy on disk behind it (an
/// overwrite leaves it, and so does a crash replay). Emptying the hash must
/// drop that copy too: `HGETDEL` left it, and every field came back.
#[test]
fn emptying_a_hash_drops_its_old_disk_copy() {
    for line in ["HGETDEL K FIELDS 3 f g h", "HDEL K f g h"] {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut db = spilled(HASH, Plane::OnDisk, dir.path());
        let hot = seeded(HASH);
        let entry = hot.data().get(&b"K"[..]).expect("seeded").clone();
        db.set(b"K", entry);
        assert!(
            db.cold_index
                .as_ref()
                .is_some_and(|ci| ci.lookup(b"K").is_some()),
            "fixture: the old copy is still indexed"
        );
        run(&mut db, line);
        assert!(!db.exists(b"K"), "{line}: the disk copy came back");
        assert_eq!(
            comparable("HGETALL", run(&mut db, "HGETALL K")),
            "",
            "{line}"
        );
    }
}

/// A field whose deadline passed while its hash was on disk is missing for a
/// write too: the spill file still holds it.
#[test]
fn a_field_that_expired_on_disk_is_missing_for_a_write() {
    const SEEDS: [Seed; 2] = [
        &["HSET K f 1 g 2", "HPEXPIRE K 1000 FIELDS 1 f"],
        &["HSET K f 1", "HPEXPIRE K 1000 FIELDS 1 f"],
    ];
    const CASES: &[(&str, Option<Frame>)] = &[
        ("HPERSIST K FIELDS 1 f", Some(Frame::Integer(-2))),
        ("HPEXPIRE K 50000 FIELDS 1 f", Some(Frame::Integer(0))),
        ("HPEXPIRE K 0 FIELDS 1 f", Some(Frame::Integer(0))),
        ("HGETDEL K FIELDS 1 f", Some(Frame::Null)),
        ("HGETEX K PERSIST FIELDS 1 f", Some(Frame::Null)),
        ("HINCRBY K f 9", None),
        ("HINCRBYFLOAT K f 1.5", None),
        ("HSETNX K f 9", None),
    ];
    for plane in [Plane::OnDisk, Plane::InFlight] {
        for seed in SEEDS {
            for (line, want) in CASES {
                let dir = tempfile::tempdir().expect("tempdir");
                let mut hot = seeded(seed);
                let mut cold = spilled(seed, plane, dir.path());
                for db in [&mut hot, &mut cold] {
                    let now = db.now_ms();
                    db.set_cached_now_ms_for_test(now + 2_000);
                }
                let got = run(&mut cold, line);
                if let Some(want) = want {
                    let want = Frame::Array(vec![want.clone()].into());
                    assert_eq!(got, want, "{line}, {plane:?}");
                }
                assert_eq!(got, run(&mut hot, line), "{line}, {plane:?}");
                let (a, b) = (state(&mut hot), state(&mut cold));
                assert!(same_state(&a, &b), "{line}, {plane:?}\n{a:?}\n{b:?}");
            }
        }
    }
}

/// After a failed disk read nothing is changed: the reply is an error, and an
/// errored write is not logged.
#[test]
fn a_hash_write_stops_at_a_failed_read() {
    use crate::storage::tiered::cold_read::ColdReadFaultReason;
    for line in [
        "HPEXPIRE K 50000 FIELDS 2 f g",
        "HPERSIST K FIELDS 2 f g",
        "HGETDEL K FIELDS 2 f g",
        "HINCRBY K f 1",
        "HINCRBYFLOAT K f 1.5",
        "HSETNX K new 1",
    ] {
        let mut db = seeded(&["HSET K f 1 g 2", "HPEXPIRE K 90000 FIELDS 1 f"]);
        let before = state(&mut db);
        db.note_cold_fault(ColdReadFaultReason::FileMissing);
        let r = run(&mut db, line);
        assert!(
            matches!(&r, Frame::Error(e) if e.starts_with(b"IOERR")),
            "{line}: {r:?}"
        );
        assert_eq!(state(&mut db), before, "{line}");
    }
}

/// The same in a log replay, which must end up as the live server did. The slot
/// stays there, because a later `MOON.SPILLED` record may name it.
#[test]
fn a_replay_does_not_bring_back_a_replaced_copy_either() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut db = spilled(HASH, Plane::OnDisk, dir.path());
    let past = db.now_ms() - 1;
    db.set(
        b"K",
        Entry::new_string_with_expiry(Bytes::from_static(b"successor"), past),
    );
    let _replay = crate::persistence::replay::scope::ReplayScope::enter();
    run(&mut db, "HSET K n 1");
    assert_eq!(run(&mut db, "HLEN K"), Frame::Integer(1));
    assert!(
        db.cold_index
            .as_ref()
            .is_some_and(|ci| ci.lookup(b"K").is_some())
    );
}
