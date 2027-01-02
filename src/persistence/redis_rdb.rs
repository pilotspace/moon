//! Redis-compatible RDB format writer and reader.
//!
//! Produces REDIS0010-format files that can be loaded by Redis 7.x and by our
//! own `load_rdb` function for PSYNC2 full resync.
//!
//! Format overview:
//!   REDIS0010 | AUX fields | (SELECTDB RESIZEDB entries)* | EOF | CRC64-LE
//!
//! CRC64 uses the Jones polynomial (0xAD93D23594C935A9), matching Redis source.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io::{Cursor, Read};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, bail};
use bytes::Bytes;
use ordered_float::OrderedFloat;

use crate::storage::compact_value::RedisValueRef;
use crate::storage::db::Database;
use crate::storage::entry::{Entry, RedisValue, current_time_ms};
use crate::storage::stream::{
    Consumer, ConsumerGroup, PendingEntry, Stream as StreamData, StreamId,
};

// ---------------------------------------------------------------------------
// Redis RDB opcodes and type tags
// ---------------------------------------------------------------------------

const REDIS_RDB_MAGIC: &[u8] = b"REDIS";
const REDIS_RDB_VERSION: &[u8] = b"0010";
/// The same version as a number. The RDB *file* header spells it in ASCII
/// (`REDIS0010`); a `DUMP` payload footer carries it as a little-endian u16
/// (moon#636). Two spellings of one fact, so they are derived from one line.
pub(crate) const REDIS_RDB_VERSION_NUM: u16 = 10;

const RDB_OPCODE_AUX: u8 = 0xFA;
const RDB_OPCODE_RESIZEDB: u8 = 0xFB;
const RDB_OPCODE_EXPIRETIME_MS: u8 = 0xFC;
const RDB_OPCODE_SELECTDB: u8 = 0xFE;
const RDB_OPCODE_EOF: u8 = 0xFF;

const RDB_TYPE_STRING: u8 = 0;
const RDB_TYPE_LIST: u8 = 1;
const RDB_TYPE_SET: u8 = 2;
const RDB_TYPE_HASH: u8 = 4;
const RDB_TYPE_ZSET_2: u8 = 5;
/// A module's value: module id, tagged fields, end mark.
const RDB_TYPE_MODULE_2: u8 = 7;
/// RedisJSON's module id, `ReJSON-RL` packed 6 bits a character, with its
/// encoding version 3 (the document as JSON text) in the low 10 bits. Redis
/// itself writes version 4, which is CBOR, and still reads 3.
const REJSON_MODULE_ID: u64 = 0x45e2_5238_df91_2c03;
const MODULE_OPCODE_EOF: u64 = 0;
const MODULE_OPCODE_STRING: u64 = 5;
/// Moon-private extension type tag (real Redis reserves 6-18 and uses 19+ for
/// native stream listpack encodings; this format is consumed ONLY by moon's
/// own replica — see module docs — so a private tag well outside Redis's
/// range is safe and does not need to match Redis's on-wire stream format).
/// Wave B stage 2b: replaces the pre-existing `"__stream__:<len>"` placeholder
/// STRING encoding, which discarded all entry/PEL/consumer-group content and
/// would type-corrupt a Stream key into a plain string on FULLRESYNC.
const RDB_TYPE_STREAM_MOON: u8 = 200;

// Integer-encoded string prefixes (11xxxxxx)
const RDB_ENC_INT8: u8 = 0;
const RDB_ENC_INT16: u8 = 1;
const RDB_ENC_INT32: u8 = 2;

// ---------------------------------------------------------------------------
// CRC64 Jones polynomial lookup table (from Redis src/crc64.c)
// Polynomial: 0xAD93D23594C935A9 (Jones)
// ---------------------------------------------------------------------------

/// CRC64 with Jones polynomial, matching Redis implementation.
///
/// Uses the pre-computed lookup table from Redis src/crc64.c.
/// Polynomial: 0xAD93D23594C935A9 (Jones, reflected).
/// Test vector: CRC64("123456789") = 0xE9C6D914C4B8D9CA
pub(crate) fn crc64_jones(data: &[u8]) -> u64 {
    // This table is generated using the reflected polynomial 0x95AC9329AC4BC9B5
    // which is the bit-reversal of 0xAD93D23594C935A9.
    // Source: Redis src/crc64.c
    #[rustfmt::skip]
    static TABLE: [u64; 256] = {
        const POLY: u64 = 0x95AC9329AC4BC9B5;
        let mut table = [0u64; 256];
        let mut i = 0u64;
        while i < 256 {
            let mut crc = i;
            let mut j = 0;
            while j < 8 {
                if crc & 1 == 1 {
                    crc = (crc >> 1) ^ POLY;
                } else {
                    crc >>= 1;
                }
                j += 1;
            }
            table[i as usize] = crc;
            i += 1;
        }
        table
    };

    let mut crc: u64 = 0;
    for &byte in data {
        let idx = ((crc ^ byte as u64) & 0xFF) as usize;
        crc = TABLE[idx] ^ (crc >> 8);
    }
    crc
}

// ---------------------------------------------------------------------------
// Length encoding (Redis variable-length)
// ---------------------------------------------------------------------------

/// Write a Redis variable-length encoded integer.
///
/// - 0..63:       1 byte  (00xxxxxx)
/// - 64..16383:   2 bytes (01xxxxxx + byte)
/// - 16384..2^32: 5 bytes (10000000 + 4 BE bytes)
/// - >2^32:       9 bytes (10000001 + 8 BE bytes)
fn write_length(buf: &mut Vec<u8>, len: u64) {
    if len < 64 {
        buf.push(len as u8);
    } else if len < 16384 {
        buf.push(0x40 | ((len >> 8) as u8));
        buf.push((len & 0xFF) as u8);
    } else if len <= u32::MAX as u64 {
        buf.push(0x80);
        buf.extend_from_slice(&(len as u32).to_be_bytes());
    } else {
        buf.push(0x81);
        buf.extend_from_slice(&len.to_be_bytes());
    }
}

/// Bound an untrusted RDB length/count against the bytes remaining in the
/// cursor before allocating. `read_length`'s 0x81 form can return up to
/// `u64::MAX`; without this check a crafted/corrupt file drives a
/// multi-gigabyte `Vec`/`HashMap`/`HashSet`/`VecDeque` allocation before a
/// single byte of the claimed data is read, aborting the process (release
/// builds use `panic = "abort"`) or OOM-killing it. `min_bytes_per_item` is
/// the minimum bytes a single item consumes from the cursor (>=1).
fn check_alloc_bound(
    cursor: &Cursor<&[u8]>,
    len_or_count: u64,
    min_bytes_per_item: usize,
    what: &str,
) -> anyhow::Result<()> {
    let remaining = cursor
        .get_ref()
        .len()
        .saturating_sub(cursor.position() as usize);
    let max_items = (remaining / min_bytes_per_item.max(1)) as u64;
    if len_or_count > max_items {
        bail!(
            "{} length/count {} exceeds remaining input ({} bytes)",
            what,
            len_or_count,
            remaining
        );
    }
    Ok(())
}

/// Read a Redis variable-length encoded integer.
/// Returns (value, is_special_encoding).
/// When the top 2 bits are 11, it's a special encoding (integer string),
/// and the lower 6 bits indicate the encoding type.
fn read_length(cursor: &mut Cursor<&[u8]>) -> anyhow::Result<(u64, bool)> {
    let mut byte = [0u8; 1];
    cursor.read_exact(&mut byte)?;
    let first = byte[0];

    match first >> 6 {
        0b00 => Ok(((first & 0x3F) as u64, false)),
        0b01 => {
            let mut next = [0u8; 1];
            cursor.read_exact(&mut next)?;
            let val = (((first & 0x3F) as u64) << 8) | next[0] as u64;
            Ok((val, false))
        }
        0b10 => {
            if first == 0x80 {
                let mut be4 = [0u8; 4];
                cursor.read_exact(&mut be4)?;
                Ok((u32::from_be_bytes(be4) as u64, false))
            } else if first == 0x81 {
                let mut be8 = [0u8; 8];
                cursor.read_exact(&mut be8)?;
                Ok((u64::from_be_bytes(be8), false))
            } else {
                bail!("Invalid length encoding byte: 0x{:02X}", first);
            }
        }
        0b11 => {
            // Special encoding: lower 6 bits = encoding type
            Ok(((first & 0x3F) as u64, true))
        }
        _ => unreachable!(),
    }
}

// ---------------------------------------------------------------------------
// String encoding helpers
// ---------------------------------------------------------------------------

/// Write a length-prefixed Redis string.
fn write_redis_string(buf: &mut Vec<u8>, s: &[u8]) {
    write_length(buf, s.len() as u64);
    buf.extend_from_slice(s);
}

/// Read a Redis string (length-prefixed or integer-encoded).
fn read_redis_string(cursor: &mut Cursor<&[u8]>) -> anyhow::Result<Vec<u8>> {
    let (val, is_encoded) = read_length(cursor)?;
    if is_encoded {
        // Integer-encoded string
        match val as u8 {
            RDB_ENC_INT8 => {
                let mut b = [0u8; 1];
                cursor.read_exact(&mut b)?;
                Ok(format!("{}", b[0] as i8).into_bytes())
            }
            RDB_ENC_INT16 => {
                let mut b = [0u8; 2];
                cursor.read_exact(&mut b)?;
                Ok(format!("{}", i16::from_le_bytes(b)).into_bytes())
            }
            RDB_ENC_INT32 => {
                let mut b = [0u8; 4];
                cursor.read_exact(&mut b)?;
                Ok(format!("{}", i32::from_le_bytes(b)).into_bytes())
            }
            other => bail!("Unknown RDB string encoding: {}", other),
        }
    } else {
        // val must fit within the physically remaining bytes — the bound is
        // exact (no per-item overhead) since read_exact below requires the
        // bytes to actually exist.
        check_alloc_bound(cursor, val, 1, "string")?;
        let mut data = vec![0u8; val as usize];
        cursor.read_exact(&mut data)?;
        Ok(data)
    }
}

/// Write an AUX field: 0xFA + key_string + value_string.
fn write_aux(buf: &mut Vec<u8>, key: &[u8], value: &[u8]) {
    buf.push(RDB_OPCODE_AUX);
    write_redis_string(buf, key);
    write_redis_string(buf, value);
}

// ---------------------------------------------------------------------------
// Header / Footer
// ---------------------------------------------------------------------------

/// Write the RDB header: magic, version, and standard AUX fields.
fn write_rdb_header(buf: &mut Vec<u8>) {
    buf.extend_from_slice(REDIS_RDB_MAGIC);
    buf.extend_from_slice(REDIS_RDB_VERSION);

    // AUX fields
    write_aux(buf, b"redis-ver", b"7.0.0");
    write_aux(buf, b"redis-bits", b"64");
    let ctime = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    write_aux(buf, b"ctime", ctime.to_string().as_bytes());
    write_aux(buf, b"used-mem", b"0");
}

/// Write the RDB footer: EOF opcode + CRC64 of the entire buffer (LE).
fn write_rdb_footer(buf: &mut Vec<u8>) {
    buf.push(RDB_OPCODE_EOF);
    let crc = crc64_jones(buf);
    buf.extend_from_slice(&crc.to_le_bytes());
}

// ---------------------------------------------------------------------------
// Entry writer
// ---------------------------------------------------------------------------

/// Write a single entry in Redis RDB format.
fn write_rdb_entry(buf: &mut Vec<u8>, key: &[u8], entry: &Entry) {
    // TTL (if present)
    if entry.has_expiry() {
        let ms = entry.expires_at_ms();
        buf.push(RDB_OPCODE_EXPIRETIME_MS);
        buf.extend_from_slice(&ms.to_le_bytes());
    }
    write_typed_value(buf, Some(key), entry);
}

/// The key, when there is one. An RDB *file* entry is `tag key value`; a
/// `DUMP` payload is `tag value` with no key at all (moon#636), and the two
/// share every value encoder below.
fn write_opt_key(buf: &mut Vec<u8>, key: Option<&[u8]>) {
    if let Some(k) = key {
        write_redis_string(buf, k);
    }
}

/// Type tag + optional key + value bytes, i.e. everything after any TTL
/// opcode. `key: None` produces exactly the body of a `DUMP` payload.
pub(crate) fn write_typed_value(buf: &mut Vec<u8>, key: Option<&[u8]>, entry: &Entry) {
    write_typed_value_with(buf, key, entry, FieldTtls::Dropped);
}

/// What happens to a hash's per-field TTLs that the Redis-compat encoding
/// cannot carry — decides whether [`write_typed_value_with`] warns.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum FieldTtls {
    /// Lost: warn the operator (cross-vendor RDB, a client's `DUMP`).
    Dropped,
    /// Restored by the caller through `HPEXPIREAT` records of its own (the
    /// TXN.ABORT compensation, moon#1285): the warning would be false.
    RestoredSeparately,
}

/// [`write_typed_value`] with the field-TTL disposition spelled out.
pub(crate) fn write_typed_value_with(
    buf: &mut Vec<u8>,
    key: Option<&[u8]>,
    entry: &Entry,
    field_ttls: FieldTtls,
) {
    match entry.as_redis_value() {
        RedisValueRef::String(s) => {
            buf.push(RDB_TYPE_STRING);
            write_opt_key(buf, key);
            write_redis_string(buf, s);
        }
        RedisValueRef::Hash(map) => {
            buf.push(RDB_TYPE_HASH);
            write_opt_key(buf, key);
            write_length(buf, map.len() as u64);
            for (field, value) in map.iter() {
                write_redis_string(buf, field);
                write_redis_string(buf, value);
            }
        }
        // Redis-compat RDB output (used for replication-stream + cross-vendor
        // migration) currently drops per-field TTLs. The Redis 7.4 wire opcode
        // for hash-field-TTL is documented but not yet implemented here —
        // emitting it requires a wider compat-mode flag that distinguishes
        // Redis ≥7.4 receivers from Redis ≤7.2 receivers without falling out
        // of the existing RDB parser. Deferred to a follow-up cross-vendor
        // phase. For now we warn (once per call site) so operators piping
        // Moon → external Redis know TTLs will not survive the hop, and emit
        // the hash body as a plain RDB_TYPE_HASH (forward-compatible — Redis
        // receivers reconstruct it as a TTL-less hash, identical to Moon's
        // own v1 RDB reader behavior).
        RedisValueRef::HashWithTtl { fields, ttls, .. } => {
            if !ttls.is_empty() && field_ttls == FieldTtls::Dropped {
                tracing::warn!(
                    // A DUMP payload carries no key, so name the caller
                    // rather than print an empty string that reads as a
                    // key whose name is "".
                    key = %String::from_utf8_lossy(key.unwrap_or(b"<DUMP payload>")),
                    ttls = ttls.len(),
                    "Redis-compat RDB drops per-field TTLs; cross-vendor migration loses HEXPIRE state. \
                     Use Moon-native RDB v2 or AOF (HPEXPIREAT emitted) to preserve TTLs."
                );
            }
            buf.push(RDB_TYPE_HASH);
            write_opt_key(buf, key);
            write_length(buf, fields.len() as u64);
            for (field, value) in fields.iter() {
                write_redis_string(buf, field);
                write_redis_string(buf, value);
            }
        }
        RedisValueRef::HashListpack(lp) => {
            buf.push(RDB_TYPE_HASH);
            write_opt_key(buf, key);
            let pairs: Vec<_> = lp.iter_pairs().collect();
            write_length(buf, pairs.len() as u64);
            for (f, v) in pairs {
                write_redis_string(buf, &f.as_bytes());
                write_redis_string(buf, &v.as_bytes());
            }
        }
        RedisValueRef::List(deque) => {
            buf.push(RDB_TYPE_LIST);
            write_opt_key(buf, key);
            write_length(buf, deque.len() as u64);
            for elem in deque.iter() {
                write_redis_string(buf, elem);
            }
        }
        RedisValueRef::ListListpack(lp) => {
            buf.push(RDB_TYPE_LIST);
            write_opt_key(buf, key);
            let count = lp.len();
            write_length(buf, count as u64);
            for entry in lp.iter() {
                write_redis_string(buf, &entry.as_bytes());
            }
        }
        RedisValueRef::Set(set) => {
            buf.push(RDB_TYPE_SET);
            write_opt_key(buf, key);
            write_length(buf, set.len() as u64);
            for member in set.iter() {
                write_redis_string(buf, member);
            }
        }
        RedisValueRef::SetListpack(lp) => {
            buf.push(RDB_TYPE_SET);
            write_opt_key(buf, key);
            let count = lp.len();
            write_length(buf, count as u64);
            for entry in lp.iter() {
                write_redis_string(buf, &entry.as_bytes());
            }
        }
        RedisValueRef::SetIntset(is) => {
            buf.push(RDB_TYPE_SET);
            write_opt_key(buf, key);
            let members: Vec<_> = is.iter().collect();
            write_length(buf, members.len() as u64);
            for val in members {
                let s = val.to_string();
                write_redis_string(buf, s.as_bytes());
            }
        }
        RedisValueRef::SortedSet { members, .. } => {
            buf.push(RDB_TYPE_ZSET_2);
            write_opt_key(buf, key);
            write_length(buf, members.len() as u64);
            for (member, score) in members.iter() {
                write_redis_string(buf, member);
                buf.extend_from_slice(&score.to_le_bytes());
            }
        }
        RedisValueRef::SortedSetBPTree { members, .. } => {
            buf.push(RDB_TYPE_ZSET_2);
            write_opt_key(buf, key);
            write_length(buf, members.len() as u64);
            for (member, score) in members.iter() {
                write_redis_string(buf, member);
                buf.extend_from_slice(&score.to_le_bytes());
            }
        }
        RedisValueRef::SortedSetListpack(lp) => {
            buf.push(RDB_TYPE_ZSET_2);
            write_opt_key(buf, key);
            let pairs: Vec<_> = lp.iter_pairs().collect();
            write_length(buf, pairs.len() as u64);
            for (member, score_entry) in pairs {
                write_redis_string(buf, &member.as_bytes());
                // Parse score from listpack entry
                let score_bytes = score_entry.as_bytes();
                let score: f64 = std::str::from_utf8(&score_bytes)
                    .unwrap_or("0")
                    .parse()
                    .unwrap_or(0.0);
                buf.extend_from_slice(&score.to_le_bytes());
            }
        }
        RedisValueRef::Json(text) => {
            buf.push(RDB_TYPE_MODULE_2);
            write_opt_key(buf, key);
            write_length(buf, REJSON_MODULE_ID);
            write_length(buf, MODULE_OPCODE_STRING);
            write_redis_string(buf, text);
            write_length(buf, MODULE_OPCODE_EOF);
        }
        RedisValueRef::Stream(stream) => {
            // Full-fidelity moon-private stream encoding (Wave B stage 2b) —
            // entries, last_id, consumer groups (PEL + per-consumer pending
            // sets), and the MQ durability flags (`durable` /
            // `max_delivery_count`), mirroring `persistence::rdb.rs`'s
            // battle-tested Stream codec (that module's format is the same
            // shape; kept as a separate encoder here because this module's
            // string/length framing — `write_redis_string`/`write_length` —
            // differs from that module's raw-LE-prefixed helpers).
            buf.push(RDB_TYPE_STREAM_MOON);
            write_opt_key(buf, key);
            write_length(buf, stream.entries.len() as u64);
            buf.extend_from_slice(&stream.last_id.ms.to_le_bytes());
            buf.extend_from_slice(&stream.last_id.seq.to_le_bytes());
            for (id, fields) in &stream.entries {
                buf.extend_from_slice(&id.ms.to_le_bytes());
                buf.extend_from_slice(&id.seq.to_le_bytes());
                write_length(buf, fields.len() as u64);
                for (field, value) in fields {
                    write_redis_string(buf, field);
                    write_redis_string(buf, value);
                }
            }
            write_length(buf, stream.groups.len() as u64);
            for (group_name, group) in &stream.groups {
                write_redis_string(buf, group_name);
                buf.extend_from_slice(&group.last_delivered_id.ms.to_le_bytes());
                buf.extend_from_slice(&group.last_delivered_id.seq.to_le_bytes());
                write_length(buf, group.pel.len() as u64);
                for (id, pe) in &group.pel {
                    buf.extend_from_slice(&id.ms.to_le_bytes());
                    buf.extend_from_slice(&id.seq.to_le_bytes());
                    write_redis_string(buf, &pe.consumer);
                    buf.extend_from_slice(&pe.delivery_time.to_le_bytes());
                    buf.extend_from_slice(&pe.delivery_count.to_le_bytes());
                }
                write_length(buf, group.consumers.len() as u64);
                for (cname, consumer) in &group.consumers {
                    write_redis_string(buf, cname);
                    buf.extend_from_slice(&consumer.seen_time.to_le_bytes());
                    write_length(buf, consumer.pending.len() as u64);
                    for (id, _) in &consumer.pending {
                        buf.extend_from_slice(&id.ms.to_le_bytes());
                        buf.extend_from_slice(&id.seq.to_le_bytes());
                    }
                }
            }
            // MQ durability flags: a plain XADD stream round-trips these as
            // `false`/`0` (harmless); an MQ.CREATE-managed stream needs them
            // to survive FULLRESYNC so MQ.POP/MQ.ACK keep working on the
            // freshly-synced replica without waiting for a registry-driven
            // re-CREATE (the registry blob — `MOON_AUX_MQ_REGISTRY` — carries
            // the SAME `max_delivery_count`, redundantly but harmlessly, for
            // shard-level bookkeeping independent of which db the stream
            // lives in).
            buf.push(u8::from(stream.durable));
            buf.extend_from_slice(&stream.max_delivery_count.to_le_bytes());
        }
    }
}

// ---------------------------------------------------------------------------
// Public API: write
// ---------------------------------------------------------------------------

/// Write all databases to a buffer in Redis RDB format.
///
/// Produces valid REDIS0010 with AUX fields, per-DB SELECTDB/RESIZEDB,
/// entries, EOF marker, and CRC64 checksum.
pub fn write_rdb(databases: &[Database], buf: &mut Vec<u8>) {
    let refs: Vec<&Database> = databases.iter().collect();
    write_rdb_refs(&refs, buf);
}

/// Reference-based variant: writes RDB from borrowed database references,
/// avoiding `Database: Clone` requirements. Used by PSYNC full-resync where
/// databases are held behind `RwLockReadGuard`s and cannot be cloned or moved.
pub fn write_rdb_refs(databases: &[&Database], buf: &mut Vec<u8>) {
    write_rdb_refs_with_moon_aux(databases, &[], buf);
}

/// Moon replication aux key: FULLRESYNC snapshots carry the vector index
/// DEFINITIONS (serialized `index_persist` v5 sidecar bytes) inside the RDB as
/// a private AUX field, so defs arrive atomically with the keyspace snapshot
/// and never perturb the replication offset math. Foreign RDB parsers (and
/// older moons) skip unknown aux keys by design.
pub const MOON_AUX_VECTOR_DEFS: &[u8] = b"moon-vector-defs";
/// Moon replication aux key: text index definitions
/// (`text::index_persist::serialize_text_index_metas` bytes). See
/// [`MOON_AUX_VECTOR_DEFS`].
pub const MOON_AUX_TEXT_DEFS: &[u8] = b"moon-text-defs";
/// Moon replication aux key: whole graph-store snapshot
/// (`replication::graph_sync::export_graph_store` blob — frozen CSR segment
/// encodings + id cursors per graph). See [`MOON_AUX_VECTOR_DEFS`].
pub const MOON_AUX_GRAPH_STORE: &[u8] = b"moon-graph-store";
/// Moon replication aux key: the whole process-global `WorkspaceRegistry`
/// (`replication::ws_sync::export_workspace_registry` blob). Unlike the other
/// `MOON_AUX_*` blobs this one is NOT sharded — exactly one entry exists in
/// the merged RDB regardless of `--shards` (shard-0-authoritative; see
/// `ws_sync` module docs). See [`MOON_AUX_VECTOR_DEFS`].
pub const MOON_AUX_WORKSPACE_REGISTRY: &[u8] = b"moon-ws-registry";
/// Moon replication aux key: one shard's MQ durable-queue + trigger registry
/// snapshot (`replication::mq_sync::export_mq_registry` blob — see that
/// module for the format). Stream CONTENT itself rides the ordinary keyspace
/// RDB body (via `RDB_TYPE_STREAM_MOON`); this aux blob carries only the
/// shard-level metadata that lives OUTSIDE the keyspace (`ShardSlice`'s
/// `durable_queue_registry` / `trigger_registry`). See [`MOON_AUX_VECTOR_DEFS`].
pub const MOON_AUX_MQ_REGISTRY: &[u8] = b"moon-mq-registry";

/// `write_rdb_refs` plus moon-private AUX fields written immediately after
/// the standard header aux block (before any SELECTDB), which is what lets
/// [`read_moon_aux`] find them with a bounded header walk.
pub fn write_rdb_refs_with_moon_aux(
    databases: &[&Database],
    moon_aux: &[(&[u8], &[u8])],
    buf: &mut Vec<u8>,
) {
    write_rdb_header(buf);
    for (key, value) in moon_aux {
        write_aux(buf, key, value);
    }
    write_rdb_body_refs(databases, buf);
    write_rdb_footer(buf);
}

/// Body-only writer: per-DB SELECTDB/RESIZEDB sections and entries — NO
/// header, aux, EOF, or CRC. Building block for [`write_rdb_merged`]: a
/// multi-shard master has each shard serialize its own keyspace slice with
/// this, then stitches the bodies into ONE valid RDB. Repeated SELECTDB
/// opcodes for the same db index (one per shard) are valid RDB — loaders
/// treat SELECTDB as "switch current db" and accumulate entries.
pub fn write_rdb_body_refs(databases: &[&Database], buf: &mut Vec<u8>) {
    let now_ms = current_time_ms();

    // moon#1300: a key an open transaction holds goes into a replica's sync
    // image at its PRE-transaction image; the master re-opens the
    // transaction in the stream right after it (`transaction::reopen`).
    let held = crate::transaction::isolation::any_held();
    for (db_idx, db) in databases.iter().enumerate() {
        let data = db.data();

        // Collect non-expired entries
        let live: Vec<_> = data
            .iter()
            .filter(|(_, entry)| !entry.is_expired_at(now_ms))
            .filter(|(key, _)| {
                !held || !crate::transaction::isolation::is_held(db_idx, key.as_bytes())
            })
            .collect();
        let pre: Vec<(bytes::Bytes, crate::storage::entry::Entry)> = if held {
            crate::transaction::isolation::with_held_keys(|keys| {
                keys.filter(|h| h.db == db_idx)
                    .filter_map(|h| {
                        h.pre
                            .filter(|e| !e.is_expired_at(now_ms))
                            .map(|e| (h.key.clone(), e.clone()))
                    })
                    .collect()
            })
        } else {
            Vec::new()
        };

        if live.is_empty() && pre.is_empty() {
            continue;
        }

        // Count entries with expiry for RESIZEDB
        let expires_count = live.iter().filter(|(_, e)| e.has_expiry()).count()
            + pre.iter().filter(|(_, e)| e.has_expiry()).count();

        // SELECTDB
        buf.push(RDB_OPCODE_SELECTDB);
        write_length(buf, db_idx as u64);

        // RESIZEDB (per-shard slice size — a presize hint only, safe to repeat)
        buf.push(RDB_OPCODE_RESIZEDB);
        write_length(buf, (live.len() + pre.len()) as u64);
        write_length(buf, expires_count as u64);

        for (key, entry) in &live {
            write_rdb_entry(buf, key.as_bytes(), entry);
        }
        for (key, entry) in &pre {
            write_rdb_entry(buf, key, entry);
        }
    }
}

/// Assemble ONE valid Redis-format RDB from pre-serialized per-shard bodies
/// (each produced by [`write_rdb_body_refs`]): header + moon aux fields +
/// concatenated bodies + EOF/CRC footer. The multi-shard PSYNC full resync
/// (R2, task #20) sends this as a single `$<len>` bulk so a single-shard
/// replica loads it with the unchanged R0 path.
pub fn write_rdb_merged(moon_aux: &[(&[u8], &[u8])], bodies: &[Vec<u8>], buf: &mut Vec<u8>) {
    write_rdb_header(buf);
    for (key, value) in moon_aux {
        write_aux(buf, key, value);
    }
    for body in bodies {
        buf.extend_from_slice(body);
    }
    write_rdb_footer(buf);
}

/// Save databases to an RDB file in Redis-compatible format.
/// Uses atomic write (tmp + rename) for crash safety.
pub fn save(databases: &[Database], path: &Path) -> anyhow::Result<()> {
    let mut buf = Vec::new();
    write_rdb(databases, &mut buf);

    // Temp + fsync + rename + dir-fsync via the shared K3 primitive (task
    // #49) -- a bare tmp-write+rename (the prior code) can leave an EMPTY
    // file at `path` on ext4/xfs if the crash lands between rename and the
    // parent-directory fsync.
    crate::persistence::atomic::atomic_write_durable(path, &buf)
        .context("Failed to atomically write Redis RDB file")?;

    Ok(())
}

// ---------------------------------------------------------------------------
// Public API: read
// ---------------------------------------------------------------------------

/// Extract one moon-private AUX value from an RDB buffer produced by
/// [`write_rdb_refs_with_moon_aux`].
///
/// Walks the header AUX block only — every aux field (standard + moon)
/// precedes the first SELECTDB by construction, so the walk is bounded and
/// never has to understand entry encodings. Returns `None` for a foreign or
/// truncated buffer, an unknown key, or any parse hiccup — the RDB loader
/// proper is where malformed data gets reported.
pub fn read_moon_aux(data: &[u8], key: &[u8]) -> Option<Vec<u8>> {
    // Version bytes are checked too (matching `load_rdb`): the fixed
    // `set_position(9)` below is only valid for a 4-byte version field, and a
    // foreign version would silently misalign the opcode walk.
    if data.len() < 9 || &data[..5] != REDIS_RDB_MAGIC || &data[5..9] != REDIS_RDB_VERSION {
        return None;
    }
    let mut cursor = Cursor::new(data);
    cursor.set_position(9); // magic + version
    loop {
        let mut opcode = [0u8; 1];
        if cursor.read_exact(&mut opcode).is_err() {
            return None;
        }
        if opcode[0] != RDB_OPCODE_AUX {
            // First non-AUX opcode ends the header block — moon aux, if
            // present, would have appeared by now.
            return None;
        }
        let k = read_redis_string(&mut cursor).ok()?;
        let v = read_redis_string(&mut cursor).ok()?;
        if k == key {
            return Some(v);
        }
    }
}

/// Like [`read_moon_aux`] but collects EVERY occurrence of `key` in the
/// header aux block, in write order. A merged multi-shard snapshot
/// ([`write_rdb_merged`]) carries one `moon-graph-store` aux entry PER shard —
/// graph content is sharded, so the replica must import all of them, not just
/// the first. Returns an empty Vec for foreign/truncated buffers or when the
/// key never appears.
pub fn read_moon_aux_all(data: &[u8], key: &[u8]) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    if data.len() < 9 || &data[..5] != REDIS_RDB_MAGIC || &data[5..9] != REDIS_RDB_VERSION {
        return out;
    }
    let mut cursor = Cursor::new(data);
    cursor.set_position(9); // magic + version
    loop {
        let mut opcode = [0u8; 1];
        if cursor.read_exact(&mut opcode).is_err() {
            return out;
        }
        if opcode[0] != RDB_OPCODE_AUX {
            return out;
        }
        let Ok(k) = read_redis_string(&mut cursor) else {
            return out;
        };
        let Ok(v) = read_redis_string(&mut cursor) else {
            return out;
        };
        if k == key {
            out.push(v);
        }
    }
}

/// Load an RDB file in Redis format into the provided databases.
///
/// Verifies magic bytes, version, and CRC64 checksum.
/// Returns the total number of keys loaded.
pub fn load_rdb<D: std::borrow::BorrowMut<Database>>(
    databases: &mut [D],
    data: &[u8],
) -> anyhow::Result<usize> {
    // moon#1232 review 5: loading a dataset is no keyspace change (redis
    // 7.0.15 counts none of it), so the `set` funnel below is muted.
    let _quiet = crate::admin::metrics_setup::mute_keyspace_changes();
    if data.len() < 9 + 1 + 8 {
        bail!("RDB data too short: {} bytes", data.len());
    }

    // Verify magic + version
    if &data[..5] != REDIS_RDB_MAGIC {
        bail!("Invalid RDB magic: expected REDIS, got {:?}", &data[..5]);
    }
    if &data[5..9] != REDIS_RDB_VERSION {
        // We only support version 0010 for now
        bail!(
            "Unsupported RDB version: {:?}",
            std::str::from_utf8(&data[5..9]).unwrap_or("???")
        );
    }

    // Verify CRC64: checksum covers everything except the last 8 bytes
    let payload = &data[..data.len() - 8];
    #[allow(clippy::unwrap_used)]
    // data[len-8..] is exactly 8 bytes — try_into::<[u8; 8]> is infallible
    let stored_crc = u64::from_le_bytes(data[data.len() - 8..].try_into().unwrap());
    let computed_crc = crc64_jones(payload);
    if stored_crc != computed_crc {
        bail!(
            "CRC64 mismatch: stored=0x{:016X}, computed=0x{:016X}",
            stored_crc,
            computed_crc
        );
    }

    // Parse entries
    let mut cursor = Cursor::new(&data[9..data.len() - 8]);
    // Remove the EOF byte from the parse range -- it was included in payload
    // but we need to handle it during parsing.

    let mut current_db: usize = 0;
    let mut total_keys: usize = 0;
    let mut pending_expiry_ms: Option<u64> = None;

    loop {
        let mut opcode = [0u8; 1];
        if cursor.read_exact(&mut opcode).is_err() {
            break; // End of data
        }

        match opcode[0] {
            RDB_OPCODE_EOF => break,
            RDB_OPCODE_AUX => {
                // Skip AUX field: key + value
                let _key = read_redis_string(&mut cursor)?;
                let _value = read_redis_string(&mut cursor)?;
            }
            RDB_OPCODE_SELECTDB => {
                let (db_idx, _) = read_length(&mut cursor)?;
                current_db = db_idx as usize;
            }
            RDB_OPCODE_RESIZEDB => {
                let (_db_size, _) = read_length(&mut cursor)?;
                let (_expires_size, _) = read_length(&mut cursor)?;
                // We don't pre-allocate; just skip these hints.
            }
            RDB_OPCODE_EXPIRETIME_MS => {
                let mut ms_bytes = [0u8; 8];
                cursor.read_exact(&mut ms_bytes)?;
                pending_expiry_ms = Some(u64::from_le_bytes(ms_bytes));
            }
            0xFD => {
                // EXPIRETIME (seconds, u32 LE) -- older format
                let mut sec_bytes = [0u8; 4];
                cursor.read_exact(&mut sec_bytes)?;
                pending_expiry_ms = Some(u32::from_le_bytes(sec_bytes) as u64 * 1000);
            }
            type_tag => {
                // This is a data entry
                let key_bytes = read_redis_string(&mut cursor)?;
                let entry = read_rdb_entry(&mut cursor, type_tag, pending_expiry_ms)?;
                pending_expiry_ms = None;

                if current_db < databases.len() {
                    let key = Bytes::from(key_bytes);
                    databases[current_db].borrow_mut().set(&key, entry);
                    total_keys += 1;
                }
            }
        }
    }

    Ok(total_keys)
}

/// Read a single RDB entry of the given type.
pub(crate) fn read_rdb_entry(
    cursor: &mut Cursor<&[u8]>,
    type_tag: u8,
    expiry_ms: Option<u64>,
) -> anyhow::Result<Entry> {
    let mut entry = match type_tag {
        RDB_TYPE_STRING => {
            let val = read_redis_string(cursor)?;
            Entry::new_string(Bytes::from(val))
        }
        RDB_TYPE_LIST => {
            let (count, _) = read_length(cursor)?;
            check_alloc_bound(cursor, count, 1, "list")?;
            let mut list = VecDeque::with_capacity(count as usize);
            for _ in 0..count {
                let elem = read_redis_string(cursor)?;
                list.push_back(Bytes::from(elem));
            }
            let mut entry = Entry::new_list();
            if let Some(rv) = entry.redis_value_mut() {
                *rv = RedisValue::List(list);
            }
            entry
        }
        RDB_TYPE_SET => {
            let (count, _) = read_length(cursor)?;
            check_alloc_bound(cursor, count, 1, "set")?;
            let mut set = crate::storage::entry::SetValue::with_capacity(count as usize);
            for _ in 0..count {
                let member = read_redis_string(cursor)?;
                set.insert(Bytes::from(member));
            }
            let mut entry = Entry::new_set();
            if let Some(rv) = entry.redis_value_mut() {
                *rv = RedisValue::Set(Box::new(set));
            }
            entry
        }
        RDB_TYPE_HASH => {
            let (count, _) = read_length(cursor)?;
            check_alloc_bound(cursor, count, 1, "hash")?;
            let mut map = HashMap::with_capacity(count as usize);
            for _ in 0..count {
                let field = read_redis_string(cursor)?;
                let value = read_redis_string(cursor)?;
                map.insert(Bytes::from(field), Bytes::from(value));
            }
            let mut entry = Entry::new_hash();
            if let Some(rv) = entry.redis_value_mut() {
                *rv = RedisValue::Hash(Box::new(map));
            }
            entry
        }
        RDB_TYPE_ZSET_2 => {
            let (count, _) = read_length(cursor)?;
            check_alloc_bound(cursor, count, 1, "zset")?;
            let mut members = HashMap::with_capacity(count as usize);
            let mut tree = crate::storage::bptree::BPTree::new();
            for _ in 0..count {
                let member_bytes = read_redis_string(cursor)?;
                let mut score_buf = [0u8; 8];
                cursor.read_exact(&mut score_buf)?;
                let score = f64::from_le_bytes(score_buf);
                // A score is 8 raw bytes on the wire, so a corrupt or hostile
                // payload can spell NaN — which no writer can produce (`ZADD`
                // rejects it) and which `zset_score::render_score` documents
                // as unreachable. It stopped being merely ugly once this arm
                // started feeding `compact_after_decode`: a NaN would be
                // rendered into a listpack as the text `NaN`, which
                // `parse_score` then refuses, so every later read of that
                // member would silently answer 0.0. Reject the payload here
                // instead, where the caller still gets an error (RESTORE
                // reports the encoding it cannot decode; replication fails the
                // resync) rather than quietly wrong data.
                if score.is_nan() {
                    bail!("zset score is NaN; payload is corrupt");
                }
                let member = Bytes::from(member_bytes);
                tree.insert(OrderedFloat(score), member.clone());
                members.insert(member, score);
            }
            // `SortedSetBPTree`, not the legacy `SortedSet` this arm used to
            // build: BPTree is the canonical full form everywhere else
            // (`OwnedKind::new_entry`, `persistence::rdb`, `classify_cold`),
            // and it is the only one `compact_after_decode` below has an arm
            // for. The legacy form had exactly one producer left — this arm —
            // and every mutable zset command paid `SortedSetKind::upgrade` to
            // convert it on first touch, while `used_memory` billed it with
            // the retired per-member model (`legacy_zset_member_cost`)
            // instead of moon#788's arena-accurate one.
            let mut entry = Entry::new_sorted_set_bptree();
            if let Some(rv) = entry.redis_value_mut() {
                *rv = RedisValue::SortedSetBPTree {
                    members: Box::new(members),
                    tree: Box::new(tree),
                };
            }
            entry
        }
        RDB_TYPE_MODULE_2 => {
            let (id, _) = read_length(cursor)?;
            if id != REJSON_MODULE_ID {
                bail!("unsupported module value {id:#018x}; only JSON as text is readable");
            }
            let (opcode, _) = read_length(cursor)?;
            if opcode != MODULE_OPCODE_STRING {
                bail!("JSON value starts with opcode {opcode}, not a string");
            }
            // The one place a document arrives from outside without having
            // gone through a command, so it is checked here.
            let doc = crate::json::parse(&read_redis_string(cursor)?)?;
            let (end, _) = read_length(cursor)?;
            if end != MODULE_OPCODE_EOF {
                bail!("JSON value is not closed (opcode {end})");
            }
            Entry::new_json(crate::json::to_text(&doc))
        }
        RDB_TYPE_STREAM_MOON => {
            let (entry_count, _) = read_length(cursor)?;
            check_alloc_bound(cursor, entry_count, 1, "stream_entries")?;
            let mut last_id_ms = [0u8; 8];
            let mut last_id_seq = [0u8; 8];
            cursor.read_exact(&mut last_id_ms)?;
            cursor.read_exact(&mut last_id_seq)?;
            let mut stream = StreamData::new();
            stream.last_id = StreamId {
                ms: u64::from_le_bytes(last_id_ms),
                seq: u64::from_le_bytes(last_id_seq),
            };
            for _ in 0..entry_count {
                let mut ms_buf = [0u8; 8];
                let mut seq_buf = [0u8; 8];
                cursor.read_exact(&mut ms_buf)?;
                cursor.read_exact(&mut seq_buf)?;
                let id = StreamId {
                    ms: u64::from_le_bytes(ms_buf),
                    seq: u64::from_le_bytes(seq_buf),
                };
                let (field_count, _) = read_length(cursor)?;
                check_alloc_bound(cursor, field_count, 1, "stream_fields")?;
                let mut fields = Vec::with_capacity(field_count as usize);
                for _ in 0..field_count {
                    let field = read_redis_string(cursor)?;
                    let value = read_redis_string(cursor)?;
                    fields.push((Bytes::from(field), Bytes::from(value)));
                }
                stream.entries.insert(id, fields);
                stream.length += 1;
            }

            let (group_count, _) = read_length(cursor)?;
            check_alloc_bound(cursor, group_count, 1, "stream_groups")?;
            for _ in 0..group_count {
                let group_name = Bytes::from(read_redis_string(cursor)?);
                let mut gld_ms = [0u8; 8];
                let mut gld_seq = [0u8; 8];
                cursor.read_exact(&mut gld_ms)?;
                cursor.read_exact(&mut gld_seq)?;
                let last_delivered_id = StreamId {
                    ms: u64::from_le_bytes(gld_ms),
                    seq: u64::from_le_bytes(gld_seq),
                };
                let (pel_count, _) = read_length(cursor)?;
                check_alloc_bound(cursor, pel_count, 1, "stream_pel")?;
                let mut pel = BTreeMap::new();
                for _ in 0..pel_count {
                    let mut pid_ms = [0u8; 8];
                    let mut pid_seq = [0u8; 8];
                    cursor.read_exact(&mut pid_ms)?;
                    cursor.read_exact(&mut pid_seq)?;
                    let pid = StreamId {
                        ms: u64::from_le_bytes(pid_ms),
                        seq: u64::from_le_bytes(pid_seq),
                    };
                    let consumer_name = Bytes::from(read_redis_string(cursor)?);
                    let mut dt_buf = [0u8; 8];
                    let mut dc_buf = [0u8; 8];
                    cursor.read_exact(&mut dt_buf)?;
                    cursor.read_exact(&mut dc_buf)?;
                    pel.insert(
                        pid,
                        PendingEntry {
                            consumer: consumer_name,
                            delivery_time: u64::from_le_bytes(dt_buf),
                            delivery_count: u64::from_le_bytes(dc_buf),
                        },
                    );
                }
                let (consumer_count, _) = read_length(cursor)?;
                check_alloc_bound(cursor, consumer_count, 1, "stream_consumers")?;
                let mut consumers = HashMap::new();
                for _ in 0..consumer_count {
                    let cname = Bytes::from(read_redis_string(cursor)?);
                    let mut st_buf = [0u8; 8];
                    cursor.read_exact(&mut st_buf)?;
                    let seen_time = u64::from_le_bytes(st_buf);
                    let (pending_count, _) = read_length(cursor)?;
                    check_alloc_bound(cursor, pending_count, 1, "stream_pending")?;
                    let mut pending = BTreeMap::new();
                    for _ in 0..pending_count {
                        let mut cid_ms = [0u8; 8];
                        let mut cid_seq = [0u8; 8];
                        cursor.read_exact(&mut cid_ms)?;
                        cursor.read_exact(&mut cid_seq)?;
                        pending.insert(
                            StreamId {
                                ms: u64::from_le_bytes(cid_ms),
                                seq: u64::from_le_bytes(cid_seq),
                            },
                            (),
                        );
                    }
                    consumers.insert(
                        cname.clone(),
                        Consumer {
                            name: cname,
                            pending,
                            seen_time,
                        },
                    );
                }
                stream.groups.insert(
                    group_name,
                    ConsumerGroup {
                        last_delivered_id,
                        pel,
                        consumers,
                    },
                );
            }
            let mut durable_buf = [0u8; 1];
            cursor.read_exact(&mut durable_buf)?;
            stream.durable = durable_buf[0] != 0;
            let mut mdc_buf = [0u8; 4];
            cursor.read_exact(&mut mdc_buf)?;
            stream.max_delivery_count = u32::from_le_bytes(mdc_buf);

            let mut entry = Entry::new_stream();
            if let Some(rv) = entry.redis_value_mut() {
                *rv = RedisValue::Stream(Box::new(stream));
            }
            entry
        }
        other => bail!("Unsupported RDB type tag: {}", other),
    };

    // Re-derive the compact encoding (moon#863). The Redis wire format has no
    // type tag for one — `SetIntset`, `SetListpack` and the full `Set` all go
    // out as `RDB_TYPE_SET` — so the arms above can only rebuild the FULL
    // form, and this codec is the one a FULLRESYNC payload travels through
    // (`replication::apply::load_snapshot` -> `load_rdb`). Without this step a
    // replica lost every compact encoding across a resync and held the
    // master's data in the expensive form until each key was rewritten;
    // `OBJECT ENCODING` on the replica disagreed with the master's too.
    //
    // Same helper, same thresholds as the native RDB loader
    // (`persistence::rdb` -> `compact_after_decode`, moon#840): a value that
    // arrives over the wire lands in exactly the encoding it would have had if
    // the same commands had been replayed live. Nothing about the bytes on the
    // wire changes, so moon stays readable by — and able to read — real Redis
    // in both directions. Values PAST the thresholds fall through the helper's
    // catch-all arm untouched, in their full form and complete.
    //
    // `redis_value_mut` is `None` for an inline/heap string, which is exactly
    // right: strings have no compact container form. The placeholder swapped
    // in is an empty `Bytes`, which allocates nothing; every compaction stays
    // inside its own `CompactValue` heap-tag family (`Set` -> `SetListpack`,
    // `Hash` -> `HashListpack`, and so on), so replacing the boxed value in
    // place cannot desynchronise the tag from the payload.
    if let Some(rv) = entry.redis_value_mut() {
        let full = std::mem::replace(rv, RedisValue::String(Bytes::new()));
        *rv = crate::storage::value_codec::compact_after_decode(full);
    }

    // Apply expiry if present
    if let Some(ms) = expiry_ms {
        entry.set_expires_at_ms(ms);
    }

    Ok(entry)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn moon_aux_round_trip_and_loader_skips_it() {
        let db = Database::new();
        let refs = [&db];
        let mut buf = Vec::new();
        write_rdb_refs_with_moon_aux(
            &refs,
            &[
                (MOON_AUX_VECTOR_DEFS, b"vec-blob\x00\x01"),
                (MOON_AUX_TEXT_DEFS, b"text-blob"),
            ],
            &mut buf,
        );
        assert_eq!(
            read_moon_aux(&buf, MOON_AUX_VECTOR_DEFS).as_deref(),
            Some(&b"vec-blob\x00\x01"[..])
        );
        assert_eq!(
            read_moon_aux(&buf, MOON_AUX_TEXT_DEFS).as_deref(),
            Some(&b"text-blob"[..])
        );
        assert_eq!(read_moon_aux(&buf, b"moon-unknown"), None);
        // The standard loader must skip moon aux fields untouched.
        let mut dbs = vec![Database::new()];
        let loaded = load_rdb(&mut dbs, &buf).expect("aux-carrying RDB must load");
        assert_eq!(loaded, 0);
    }

    /// R2 (task #20): a merged multi-shard snapshot — per-shard bodies with
    /// REPEATED SELECTDB sections for the same db — must load as one keyspace,
    /// and repeated graph aux entries must all be readable in write order.
    #[test]
    fn merged_multishard_rdb_round_trip() {
        // "Shard 0": keys in db0 and db2. "Shard 1": different keys, same dbs.
        let mk = |pairs: &[(usize, &str, &str)]| {
            let mut dbs = vec![Database::new(), Database::new(), Database::new()];
            for (db_idx, k, v) in pairs {
                dbs[*db_idx].set(
                    k.as_bytes(),
                    Entry::new_string(Bytes::copy_from_slice(v.as_bytes())),
                );
            }
            dbs
        };
        let shard0 = mk(&[(0, "a", "1"), (2, "c", "3")]);
        let shard1 = mk(&[(0, "b", "2"), (2, "d", "4")]);

        let mut body0 = Vec::new();
        write_rdb_body_refs(&shard0.iter().collect::<Vec<_>>(), &mut body0);
        let mut body1 = Vec::new();
        write_rdb_body_refs(&shard1.iter().collect::<Vec<_>>(), &mut body1);

        let mut merged = Vec::new();
        write_rdb_merged(
            &[
                (MOON_AUX_VECTOR_DEFS, b"vec-defs"),
                (MOON_AUX_GRAPH_STORE, b"graph-shard-0"),
                (MOON_AUX_GRAPH_STORE, b"graph-shard-1"),
            ],
            &[body0, body1],
            &mut merged,
        );

        // Single-occurrence reader still finds the first entry of each key.
        assert_eq!(
            read_moon_aux(&merged, MOON_AUX_VECTOR_DEFS).as_deref(),
            Some(&b"vec-defs"[..])
        );
        // All-occurrences reader returns every shard's graph blob in order.
        assert_eq!(
            read_moon_aux_all(&merged, MOON_AUX_GRAPH_STORE),
            vec![b"graph-shard-0".to_vec(), b"graph-shard-1".to_vec()]
        );
        assert!(read_moon_aux_all(&merged, b"moon-unknown").is_empty());

        // The merged blob is ONE valid RDB (magic/version/CRC) whose repeated
        // SELECTDB sections accumulate into a single keyspace.
        let mut loaded = vec![Database::new(), Database::new(), Database::new()];
        let n = load_rdb(&mut loaded, &merged).expect("merged RDB must load");
        assert_eq!(n, 4);
        let get = |db: &Database, k: &str| {
            db.data()
                .iter()
                .find(|(key, _)| key.as_bytes() == k.as_bytes())
                .map(|(_, e)| match e.as_redis_value() {
                    RedisValueRef::String(s) => s.to_vec(),
                    _ => panic!("expected string"),
                })
        };
        assert_eq!(get(&loaded[0], "a").as_deref(), Some(&b"1"[..]));
        assert_eq!(get(&loaded[0], "b").as_deref(), Some(&b"2"[..]));
        assert_eq!(get(&loaded[2], "c").as_deref(), Some(&b"3"[..]));
        assert_eq!(get(&loaded[2], "d").as_deref(), Some(&b"4"[..]));
        assert!(get(&loaded[1], "a").is_none());
    }

    #[test]
    fn read_moon_aux_rejects_foreign_and_truncated_buffers() {
        assert_eq!(read_moon_aux(b"", MOON_AUX_VECTOR_DEFS), None);
        assert_eq!(read_moon_aux(b"REDIS", MOON_AUX_VECTOR_DEFS), None);
        assert_eq!(read_moon_aux(b"NOTRDB0010....", MOON_AUX_VECTOR_DEFS), None);
        // Plain RDB with no moon aux: header walk ends at first non-AUX opcode.
        let db = Database::new();
        let mut buf = Vec::new();
        write_rdb_refs(&[&db], &mut buf);
        assert_eq!(read_moon_aux(&buf, MOON_AUX_VECTOR_DEFS), None);
        // Truncated mid-aux must not panic.
        let db2 = Database::new();
        let mut buf2 = Vec::new();
        write_rdb_refs_with_moon_aux(&[&db2], &[(MOON_AUX_VECTOR_DEFS, b"blob")], &mut buf2);
        for cut in 9..buf2.len().min(40) {
            let _ = read_moon_aux(&buf2[..cut], MOON_AUX_VECTOR_DEFS);
        }
    }

    #[test]
    fn test_crc64_jones_polynomial() {
        // Known test vector: CRC64 of "123456789" with Jones polynomial
        let result = crc64_jones(b"123456789");
        assert_eq!(
            result, 0xE9C6D914C4B8D9CA,
            "CRC64 Jones polynomial mismatch: got 0x{:016X}",
            result
        );
    }

    #[test]
    fn test_write_length_6bit() {
        let mut buf = Vec::new();
        write_length(&mut buf, 0);
        assert_eq!(buf, vec![0x00]);

        buf.clear();
        write_length(&mut buf, 63);
        assert_eq!(buf, vec![63]);
    }

    #[test]
    fn test_write_length_14bit() {
        let mut buf = Vec::new();
        write_length(&mut buf, 64);
        assert_eq!(buf, vec![0x40, 64]); // 0x40 | 0, 64

        buf.clear();
        write_length(&mut buf, 16383);
        // 16383 = 0x3FFF, high byte = 0x3F, low byte = 0xFF
        assert_eq!(buf, vec![0x40 | 0x3F, 0xFF]);
    }

    #[test]
    fn test_write_length_32bit() {
        let mut buf = Vec::new();
        write_length(&mut buf, 16384);
        assert_eq!(buf.len(), 5);
        assert_eq!(buf[0], 0x80);
        assert_eq!(u32::from_be_bytes(buf[1..5].try_into().unwrap()), 16384);

        buf.clear();
        write_length(&mut buf, u32::MAX as u64);
        assert_eq!(buf.len(), 5);
        assert_eq!(buf[0], 0x80);
        assert_eq!(u32::from_be_bytes(buf[1..5].try_into().unwrap()), u32::MAX);
    }

    #[test]
    fn test_write_length_roundtrip() {
        for &val in &[0u64, 1, 63, 64, 100, 16383, 16384, 65535, u32::MAX as u64] {
            let mut buf = Vec::new();
            write_length(&mut buf, val);
            let mut cursor = Cursor::new(buf.as_slice());
            let (read_val, is_enc) = read_length(&mut cursor).unwrap();
            assert_eq!(read_val, val, "Roundtrip failed for {}", val);
            assert!(!is_enc);
        }
    }

    #[test]
    fn test_write_redis_string() {
        let mut buf = Vec::new();
        write_redis_string(&mut buf, b"hello");
        assert_eq!(buf[0], 5); // length
        assert_eq!(&buf[1..], b"hello");
    }

    #[test]
    fn test_redis_string_roundtrip() {
        let long_string = vec![0xFF; 200];
        let test_strings: Vec<&[u8]> = vec![b"", b"x", b"hello world", &long_string];
        for s in test_strings {
            let mut buf = Vec::new();
            write_redis_string(&mut buf, s);
            let mut cursor = Cursor::new(buf.as_slice());
            let result = read_redis_string(&mut cursor).unwrap();
            assert_eq!(result, s, "String roundtrip failed");
        }
    }

    #[test]
    fn test_write_rdb_header() {
        let mut buf = Vec::new();
        write_rdb_header(&mut buf);
        assert!(buf.starts_with(b"REDIS0010"));
        // Should contain AUX fields
        assert!(buf.windows(b"redis-ver".len()).any(|w| w == b"redis-ver"));
        assert!(buf.windows(b"redis-bits".len()).any(|w| w == b"redis-bits"));
        assert!(buf.windows(b"ctime".len()).any(|w| w == b"ctime"));
        assert!(buf.windows(b"used-mem".len()).any(|w| w == b"used-mem"));
    }

    #[test]
    fn test_write_rdb_empty_database() {
        let databases: Vec<Database> = vec![Database::new()];
        let mut buf = Vec::new();
        write_rdb(&databases, &mut buf);

        // Should start with magic
        assert!(buf.starts_with(b"REDIS0010"));
        // Should end with EOF + 8-byte CRC
        let eof_pos = buf.len() - 9;
        assert_eq!(buf[eof_pos], RDB_OPCODE_EOF);
        // Verify CRC64
        let payload = &buf[..buf.len() - 8];
        let stored_crc = u64::from_le_bytes(buf[buf.len() - 8..].try_into().unwrap());
        assert_eq!(crc64_jones(payload), stored_crc);
    }

    #[test]
    fn test_write_rdb_single_string_entry() {
        let mut db = Database::new();
        db.set(b"mykey", Entry::new_string(Bytes::from_static(b"myvalue")));
        let databases = vec![db];
        let mut buf = Vec::new();
        write_rdb(&databases, &mut buf);

        // Verify the buffer contains SELECTDB and RESIZEDB opcodes
        assert!(buf.contains(&RDB_OPCODE_SELECTDB));
        assert!(buf.contains(&RDB_OPCODE_RESIZEDB));

        // Verify it contains the key and value
        assert!(buf.windows(b"mykey".len()).any(|w| w == b"mykey"));
        assert!(buf.windows(b"myvalue".len()).any(|w| w == b"myvalue"));

        // Verify CRC
        let payload = &buf[..buf.len() - 8];
        let stored_crc = u64::from_le_bytes(buf[buf.len() - 8..].try_into().unwrap());
        assert_eq!(crc64_jones(payload), stored_crc);
    }

    #[test]
    fn test_write_rdb_string_with_ttl() {
        let mut db = Database::new();
        let expire_ms = current_time_ms() + 60_000;
        db.set(
            b"expkey",
            Entry::new_string_with_expiry(Bytes::from_static(b"val"), expire_ms),
        );
        let databases = vec![db];
        let mut buf = Vec::new();
        write_rdb(&databases, &mut buf);

        // Should contain EXPIRETIME_MS opcode
        assert!(buf.contains(&RDB_OPCODE_EXPIRETIME_MS));
    }

    #[test]
    fn test_write_rdb_hash_entry() {
        let mut db = Database::new();
        let mut entry = Entry::new_hash();
        if let Some(RedisValue::Hash(map)) = entry.redis_value_mut() {
            map.insert(Bytes::from_static(b"f1"), Bytes::from_static(b"v1"));
            map.insert(Bytes::from_static(b"f2"), Bytes::from_static(b"v2"));
        }
        db.set(b"myhash", entry);
        let databases = vec![db];
        let mut buf = Vec::new();
        write_rdb(&databases, &mut buf);

        // Should contain hash type tag (4)
        assert!(buf.contains(&RDB_TYPE_HASH));
    }

    #[test]
    fn test_write_rdb_list_entry() {
        let mut db = Database::new();
        let mut entry = Entry::new_list();
        if let Some(RedisValue::List(list)) = entry.redis_value_mut() {
            list.push_back(Bytes::from_static(b"a"));
            list.push_back(Bytes::from_static(b"b"));
            list.push_back(Bytes::from_static(b"c"));
        }
        db.set(b"mylist", entry);
        let databases = vec![db];
        let mut buf = Vec::new();
        write_rdb(&databases, &mut buf);

        assert!(buf.contains(&RDB_TYPE_LIST));
    }

    #[test]
    fn test_write_rdb_set_entry() {
        let mut db = Database::new();
        let mut entry = Entry::new_set();
        if let Some(RedisValue::Set(set)) = entry.redis_value_mut() {
            set.insert(Bytes::from_static(b"m1"));
            set.insert(Bytes::from_static(b"m2"));
        }
        db.set(b"myset", entry);
        let databases = vec![db];
        let mut buf = Vec::new();
        write_rdb(&databases, &mut buf);

        assert!(buf.contains(&RDB_TYPE_SET));
    }

    #[test]
    fn test_write_rdb_sorted_set_entry() {
        let mut db = Database::new();
        let mut entry = Entry::new_sorted_set();
        if let Some(RedisValue::SortedSet { members, scores }) = entry.redis_value_mut() {
            members.insert(Bytes::from_static(b"alice"), 1.5);
            scores.insert((OrderedFloat(1.5), Bytes::from_static(b"alice")), ());
            members.insert(Bytes::from_static(b"bob"), 2.5);
            scores.insert((OrderedFloat(2.5), Bytes::from_static(b"bob")), ());
        }
        db.set(b"myzset", entry);
        let databases = vec![db];
        let mut buf = Vec::new();
        write_rdb(&databases, &mut buf);

        assert!(buf.contains(&RDB_TYPE_ZSET_2));
    }

    /// moon#1232 review 5: loading an RDB (a replica's full sync) is no
    /// keyspace change.
    #[test]
    fn an_rdb_load_counts_no_keyspace_change() {
        use crate::admin::metrics_setup::keyspace_changes_on_this_thread as mine;
        let mut db = Database::new();
        db.set(b"k1", Entry::new_string(Bytes::from_static(b"v1")));
        db.set(b"k2", Entry::new_string(Bytes::from_static(b"v2")));
        let mut buf = Vec::new();
        write_rdb(&[db], &mut buf);
        let mut load_dbs = vec![Database::new()];
        let before = mine();
        assert_eq!(load_rdb(&mut load_dbs, &buf).unwrap(), 2);
        assert_eq!(mine() - before, 0);
    }

    #[test]
    fn test_roundtrip_string() {
        let mut db = Database::new();
        db.set(b"k1", Entry::new_string(Bytes::from_static(b"v1")));
        let databases = vec![db];
        let mut buf = Vec::new();
        write_rdb(&databases, &mut buf);

        let mut load_dbs = vec![Database::new()];
        let count = load_rdb(&mut load_dbs, &buf).unwrap();
        assert_eq!(count, 1);

        // Verify key exists and value matches
        let data = load_dbs[0].data();
        let entry = data.get(b"k1".as_ref()).expect("key k1 not found");
        match entry.as_redis_value() {
            RedisValueRef::String(s) => assert_eq!(s, b"v1"),
            _ => panic!("Expected string value"),
        }
    }

    #[test]
    fn test_roundtrip_string_with_ttl() {
        let mut db = Database::new();
        let expire_ms = current_time_ms() + 600_000; // 10 min in future
        db.set(
            b"ek",
            Entry::new_string_with_expiry(Bytes::from_static(b"ev"), expire_ms),
        );
        let databases = vec![db];
        let mut buf = Vec::new();
        write_rdb(&databases, &mut buf);

        let mut load_dbs = vec![Database::new()];
        let count = load_rdb(&mut load_dbs, &buf).unwrap();
        assert_eq!(count, 1);

        let data = load_dbs[0].data();
        let entry = data.get(b"ek".as_ref()).expect("key ek not found");
        assert!(entry.has_expiry());
        // TTL should be approximately the same (within 1 second tolerance)
        let loaded_ms = entry.expires_at_ms();
        let diff = (loaded_ms as i64 - expire_ms as i64).unsigned_abs();
        assert!(
            diff < 1000,
            "TTL mismatch: loaded={}, expected={}",
            loaded_ms,
            expire_ms
        );
    }

    #[test]
    fn test_roundtrip_hash() {
        let mut db = Database::new();
        let mut entry = Entry::new_hash();
        if let Some(RedisValue::Hash(map)) = entry.redis_value_mut() {
            map.insert(Bytes::from_static(b"field1"), Bytes::from_static(b"val1"));
            map.insert(Bytes::from_static(b"field2"), Bytes::from_static(b"val2"));
        }
        db.set(b"h1", entry);
        let databases = vec![db];
        let mut buf = Vec::new();
        write_rdb(&databases, &mut buf);

        let mut load_dbs = vec![Database::new()];
        let count = load_rdb(&mut load_dbs, &buf).unwrap();
        assert_eq!(count, 1);

        let data = load_dbs[0].data();
        let entry = data.get(b"h1".as_ref()).expect("key h1 not found");
        // A 2-field hash reloads as a hash LISTPACK, not a hashtable
        // (moon#863): `read_rdb_entry` re-derives the compact encoding, so a
        // replica lands on the same encoding as its master.
        match entry.as_redis_value() {
            RedisValueRef::HashListpack(lp) => {
                let map = lp.to_hash_map();
                assert_eq!(map.len(), 2);
                assert_eq!(
                    map.get(&Bytes::from_static(b"field1")).unwrap(),
                    &Bytes::from_static(b"val1")
                );
                assert_eq!(
                    map.get(&Bytes::from_static(b"field2")).unwrap(),
                    &Bytes::from_static(b"val2")
                );
            }
            other => panic!("Expected hash listpack, got {}", other.encoding_name()),
        }
    }

    #[test]
    fn test_roundtrip_list() {
        let mut db = Database::new();
        let mut entry = Entry::new_list();
        if let Some(RedisValue::List(list)) = entry.redis_value_mut() {
            list.push_back(Bytes::from_static(b"a"));
            list.push_back(Bytes::from_static(b"b"));
            list.push_back(Bytes::from_static(b"c"));
        }
        db.set(b"l1", entry);
        let databases = vec![db];
        let mut buf = Vec::new();
        write_rdb(&databases, &mut buf);

        let mut load_dbs = vec![Database::new()];
        let count = load_rdb(&mut load_dbs, &buf).unwrap();
        assert_eq!(count, 1);

        let data = load_dbs[0].data();
        let entry = data.get(b"l1".as_ref()).expect("key l1 not found");
        // A 3-element list reloads as a list LISTPACK (moon#863), with its
        // ORDER intact — a list is the one container where the re-derivation
        // has to preserve iteration order.
        match entry.as_redis_value() {
            RedisValueRef::ListListpack(lp) => {
                let list = lp.to_vec_deque();
                assert_eq!(list.len(), 3);
                assert_eq!(list[0], Bytes::from_static(b"a"));
                assert_eq!(list[1], Bytes::from_static(b"b"));
                assert_eq!(list[2], Bytes::from_static(b"c"));
            }
            other => panic!("Expected list listpack, got {}", other.encoding_name()),
        }
    }

    #[test]
    fn test_roundtrip_set() {
        let mut db = Database::new();
        let mut entry = Entry::new_set();
        if let Some(RedisValue::Set(set)) = entry.redis_value_mut() {
            set.insert(Bytes::from_static(b"x"));
            set.insert(Bytes::from_static(b"y"));
        }
        db.set(b"s1", entry);
        let databases = vec![db];
        let mut buf = Vec::new();
        write_rdb(&databases, &mut buf);

        let mut load_dbs = vec![Database::new()];
        let count = load_rdb(&mut load_dbs, &buf).unwrap();
        assert_eq!(count, 1);

        let data = load_dbs[0].data();
        let entry = data.get(b"s1".as_ref()).expect("key s1 not found");
        // A 2-member non-integer set reloads as a set LISTPACK (moon#863);
        // an all-integer one would reload as an intset. Mirrors
        // `persistence::rdb::tests::test_round_trip_set`, which has asserted
        // the same for moon's own RDB since moon#840.
        match entry.as_redis_value() {
            RedisValueRef::SetListpack(lp) => {
                let set = lp.to_set_value();
                assert_eq!(set.len(), 2);
                assert!(set.contains(&Bytes::from_static(b"x")));
                assert!(set.contains(&Bytes::from_static(b"y")));
            }
            other => panic!("Expected set listpack, got {}", other.encoding_name()),
        }
    }

    #[test]
    fn test_roundtrip_sorted_set() {
        let mut db = Database::new();
        let mut entry = Entry::new_sorted_set();
        if let Some(RedisValue::SortedSet { members, scores }) = entry.redis_value_mut() {
            members.insert(Bytes::from_static(b"alice"), 1.5);
            scores.insert((OrderedFloat(1.5), Bytes::from_static(b"alice")), ());
            members.insert(Bytes::from_static(b"bob"), 2.5);
            scores.insert((OrderedFloat(2.5), Bytes::from_static(b"bob")), ());
        }
        db.set(b"z1", entry);
        let databases = vec![db];
        let mut buf = Vec::new();
        write_rdb(&databases, &mut buf);

        let mut load_dbs = vec![Database::new()];
        let count = load_rdb(&mut load_dbs, &buf).unwrap();
        assert_eq!(count, 1);

        let data = load_dbs[0].data();
        let entry = data.get(b"z1".as_ref()).expect("key z1 not found");
        // A 2-member zset reloads as a zset LISTPACK (moon#863), in score
        // order, with the scores exact through their text rendering.
        match entry.as_redis_value() {
            RedisValueRef::SortedSetListpack(lp) => {
                let pairs: Vec<(Bytes, f64)> = lp
                    .iter_pairs()
                    .map(|(m, s)| {
                        (
                            Bytes::from(m.as_bytes().to_vec()),
                            crate::storage::zset_score::parse_score(&s.as_bytes())
                                .expect("stored score must parse"),
                        )
                    })
                    .collect();
                assert_eq!(
                    pairs,
                    vec![
                        (Bytes::from_static(b"alice"), 1.5),
                        (Bytes::from_static(b"bob"), 2.5),
                    ]
                );
            }
            other => panic!("Expected zset listpack, got {}", other.encoding_name()),
        }
    }

    #[test]
    fn test_roundtrip_all_types() {
        let mut db = Database::new();

        // String
        db.set(b"str", Entry::new_string(Bytes::from_static(b"hello")));

        // String with TTL
        let expire_ms = current_time_ms() + 300_000;
        db.set(
            b"str_ttl",
            Entry::new_string_with_expiry(Bytes::from_static(b"world"), expire_ms),
        );

        // Hash
        let mut hash_entry = Entry::new_hash();
        if let Some(RedisValue::Hash(map)) = hash_entry.redis_value_mut() {
            map.insert(Bytes::from_static(b"f1"), Bytes::from_static(b"v1"));
        }
        db.set(b"hash", hash_entry);

        // List
        let mut list_entry = Entry::new_list();
        if let Some(RedisValue::List(list)) = list_entry.redis_value_mut() {
            list.push_back(Bytes::from_static(b"item1"));
            list.push_back(Bytes::from_static(b"item2"));
        }
        db.set(b"list", list_entry);

        // Set
        let mut set_entry = Entry::new_set();
        if let Some(RedisValue::Set(set)) = set_entry.redis_value_mut() {
            set.insert(Bytes::from_static(b"member1"));
        }
        db.set(b"set", set_entry);

        // Sorted set
        let mut zset_entry = Entry::new_sorted_set();
        #[allow(clippy::approx_constant)]
        if let Some(RedisValue::SortedSet { members, scores }) = zset_entry.redis_value_mut() {
            members.insert(Bytes::from_static(b"z1"), 3.14);
            scores.insert((OrderedFloat(3.14), Bytes::from_static(b"z1")), ());
        }
        db.set(b"zset", zset_entry);

        let databases = vec![db];
        let mut buf = Vec::new();
        write_rdb(&databases, &mut buf);

        // Load back
        let mut load_dbs = vec![Database::new()];
        let count = load_rdb(&mut load_dbs, &buf).unwrap();
        assert_eq!(count, 6, "Expected 6 keys loaded");

        let data = load_dbs[0].data();

        // Verify string
        assert!(data.get(b"str".as_ref()).is_some());
        // Verify string with TTL
        let ttl_entry = data.get(b"str_ttl".as_ref()).unwrap();
        assert!(ttl_entry.has_expiry());
        // Verify hash
        assert!(data.get(b"hash".as_ref()).is_some());
        // Verify list
        assert!(data.get(b"list".as_ref()).is_some());
        // Verify set
        assert!(data.get(b"set".as_ref()).is_some());
        // Verify sorted set
        assert!(data.get(b"zset".as_ref()).is_some());
    }

    #[test]
    fn test_crc64_verification_on_load() {
        let databases = vec![Database::new()];
        let mut buf = Vec::new();
        write_rdb(&databases, &mut buf);

        // Corrupt one byte in the middle
        let mid = buf.len() / 2;
        buf[mid] ^= 0xFF;

        let mut load_dbs = vec![Database::new()];
        let result = load_rdb(&mut load_dbs, &buf);
        assert!(result.is_err(), "Should fail with corrupted CRC");
        assert!(
            result.unwrap_err().to_string().contains("CRC64"),
            "Error should mention CRC64"
        );
    }

    /// Security regression (untrusted-input DoS): `read_length`'s 0x81
    /// 8-byte form can return up to `u64::MAX`. Before the fix,
    /// `read_redis_string` fed that value straight into
    /// `vec![0u8; val as usize]` with no bound check, before the
    /// `read_exact()` that would have rejected a length that doesn't fit
    /// the input ever ran — on a crafted/corrupt RDB file (server startup
    /// or PSYNC2 replica full-sync) this drives an allocation attempt that
    /// either panics on capacity overflow or aborts the process via the
    /// allocator's OOM handler (release builds use `panic = "abort"`).
    #[test]
    fn test_read_redis_string_rejects_oversized_length_dos() {
        let mut buf = Vec::new();
        write_length(&mut buf, u64::MAX); // lying length prefix, zero data bytes follow
        let mut cursor = Cursor::new(buf.as_slice());
        let result = read_redis_string(&mut cursor);
        assert!(
            result.is_err(),
            "a string length exceeding the remaining input must be rejected, not allocated"
        );
    }

    /// Security regression (untrusted-input DoS): same class as above but
    /// for the collection decoders (`RDB_TYPE_LIST` / `RDB_TYPE_SET` /
    /// `RDB_TYPE_HASH` / `RDB_TYPE_ZSET_2`), which fed an untrusted `count`
    /// straight into `Vec`/`HashMap`/`HashSet`::with_capacity(count as
    /// usize)` with no bound check.
    #[test]
    fn test_read_rdb_entry_collection_rejects_oversized_count_dos() {
        for (type_tag, name) in [
            (RDB_TYPE_LIST, "list"),
            (RDB_TYPE_SET, "set"),
            (RDB_TYPE_HASH, "hash"),
            (RDB_TYPE_ZSET_2, "zset"),
            (RDB_TYPE_STREAM_MOON, "stream"),
        ] {
            let mut buf = Vec::new();
            write_length(&mut buf, u64::MAX); // lying count, zero element data follows
            let mut cursor = Cursor::new(buf.as_slice());
            let result = read_rdb_entry(&mut cursor, type_tag, None);
            assert!(
                result.is_err(),
                "{name}: a count exceeding the remaining input must be rejected, not allocated"
            );
        }
    }

    /// A zset score is 8 RAW bytes on the wire, so a corrupt or hostile
    /// payload can spell NaN — which no writer produces (`ZADD` rejects it).
    /// Since moon#863 this arm feeds `compact_after_decode`, and a NaN would
    /// be rendered into the listpack as the text `NaN`, which
    /// `zset_score::parse_score` refuses: every later read of that member
    /// would silently answer 0.0. Reject the payload instead.
    ///
    /// A control with a GOOD score proves the fixture reaches the score at
    /// all — without it this test passes for any reason the decode fails.
    #[test]
    fn test_read_rdb_entry_rejects_a_nan_zset_score() {
        let zset_body = |score: f64| {
            let mut buf = Vec::new();
            write_length(&mut buf, 1); // one member
            write_redis_string(&mut buf, b"m");
            buf.extend_from_slice(&score.to_le_bytes());
            buf
        };

        let good = zset_body(1.5);
        let mut cursor = Cursor::new(good.as_slice());
        let entry = read_rdb_entry(&mut cursor, RDB_TYPE_ZSET_2, None)
            .expect("control: a well-formed zset body must decode");
        assert_eq!(
            entry.as_redis_value().encoding_name(),
            "listpack",
            "control: a 1-member zset must come back compacted"
        );

        let bad = zset_body(f64::NAN);
        let mut cursor = Cursor::new(bad.as_slice());
        assert!(
            read_rdb_entry(&mut cursor, RDB_TYPE_ZSET_2, None).is_err(),
            "a NaN zset score must be rejected, not stored as the unparseable \
             text `NaN`"
        );
    }

    /// Wave B stage 2b: `RDB_TYPE_STREAM_MOON` round-trips entries, PEL,
    /// per-consumer pending sets, and the MQ durability flags — the fix for
    /// the pre-existing `"__stream__:<len>"` placeholder that discarded all
    /// of this on FULLRESYNC (a durable queue would come back as a plain
    /// string, and MQ.POP/MQ.ACK would fail with a wrong-type error).
    #[test]
    fn test_stream_round_trip_full_fidelity() {
        let mut stream = StreamData::new();
        stream.durable = true;
        stream.max_delivery_count = 5;
        let id1 = StreamId { ms: 1000, seq: 0 };
        let id2 = StreamId { ms: 1000, seq: 1 };
        stream.add(
            id1,
            vec![(Bytes::from_static(b"f1"), Bytes::from_static(b"v1"))],
        );
        stream.add(
            id2,
            vec![(Bytes::from_static(b"f2"), Bytes::from_static(b"v2"))],
        );
        let mut pel = BTreeMap::new();
        pel.insert(
            id1,
            PendingEntry {
                consumer: Bytes::from_static(b"c1"),
                delivery_time: 42,
                delivery_count: 2,
            },
        );
        let mut pending = BTreeMap::new();
        pending.insert(id1, ());
        let mut consumers = HashMap::new();
        consumers.insert(
            Bytes::from_static(b"c1"),
            Consumer {
                name: Bytes::from_static(b"c1"),
                pending,
                seen_time: 99,
            },
        );
        stream.groups.insert(
            Bytes::from_static(b"g1"),
            ConsumerGroup {
                last_delivered_id: id1,
                pel,
                consumers,
            },
        );

        let mut entry = Entry::new_stream();
        if let Some(rv) = entry.redis_value_mut() {
            *rv = RedisValue::Stream(Box::new(stream));
        }

        let mut buf = Vec::new();
        write_rdb_entry(&mut buf, b"mystream", &entry);
        assert_eq!(
            buf[0], RDB_TYPE_STREAM_MOON,
            "no TTL set, first byte is the type tag"
        );

        let mut cursor = Cursor::new(&buf[1..]);
        let key = read_redis_string(&mut cursor).unwrap();
        assert_eq!(key, b"mystream");
        let loaded = read_rdb_entry(&mut cursor, RDB_TYPE_STREAM_MOON, None).unwrap();
        match loaded.as_redis_value() {
            RedisValueRef::Stream(s) => {
                assert_eq!(s.entries.len(), 2);
                assert_eq!(s.last_id, id2);
                assert!(s.durable, "durable flag must survive round-trip");
                assert_eq!(s.max_delivery_count, 5);
                let g = s
                    .groups
                    .get(&Bytes::from_static(b"g1"))
                    .expect("group g1 must survive round-trip");
                assert_eq!(g.last_delivered_id, id1);
                assert_eq!(g.pel.len(), 1);
                assert_eq!(g.pel.get(&id1).unwrap().delivery_count, 2);
                assert_eq!(g.consumers.len(), 1);
                assert_eq!(
                    g.consumers
                        .get(&Bytes::from_static(b"c1"))
                        .unwrap()
                        .pending
                        .len(),
                    1
                );
            }
            _ => panic!("expected Stream"),
        }
    }

    /// Truncating a valid stream encoding at any prefix length must error
    /// cleanly (never panic / OOB read) — same discipline as the CRC and
    /// oversized-count regressions above.
    #[test]
    fn test_stream_truncated_input_rejected_not_panicking() {
        let mut stream = StreamData::new();
        stream.add(
            StreamId { ms: 1, seq: 0 },
            vec![(Bytes::from_static(b"f"), Bytes::from_static(b"v"))],
        );
        stream.groups.insert(
            Bytes::from_static(b"g"),
            ConsumerGroup {
                last_delivered_id: StreamId { ms: 1, seq: 0 },
                pel: BTreeMap::new(),
                consumers: HashMap::new(),
            },
        );
        let mut entry = Entry::new_stream();
        if let Some(rv) = entry.redis_value_mut() {
            *rv = RedisValue::Stream(Box::new(stream));
        }
        let mut full = Vec::new();
        write_rdb_entry(&mut full, b"k", &entry);

        for cut in 1..full.len() {
            let mut cursor = Cursor::new(&full[1..cut.max(1)]);
            if cut <= 1 {
                continue;
            }
            // Best-effort: skip the key first (may itself fail on tiny cuts).
            if read_redis_string(&mut cursor).is_err() {
                continue;
            }
            // Every strict prefix of the stream payload must be REJECTED —
            // the encoding is a fixed sequence of length-prefixed fields, so
            // a truncated read always hits EOF before completing.
            assert!(
                read_rdb_entry(&mut cursor, RDB_TYPE_STREAM_MOON, None).is_err(),
                "truncated stream encoding at byte {cut} was accepted"
            );
        }
    }
}
