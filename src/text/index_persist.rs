//! Persist text index metadata to a sidecar file.
//!
//! On FT.CREATE / FT.DROPINDEX with TEXT fields, all active text index
//! definitions are written to `{shard_dir}/text-indexes.meta`. On recovery,
//! this file is read so that HASH keys can be re-indexed into restored text
//! indexes.
//!
//! ## Format v1
//!
//! ```text
//! [magic: 4B "TMIX"] [version: 1] [count: u16] [reserved: 1B]
//! Per index:
//!   [name_len: u16] [name: bytes]
//!   [bm25_k1: f32] [bm25_b: f32]
//!   [prefix_count: u16] per prefix: [prefix_len: u16] [prefix: bytes]
//!   [field_count: u16] per field:
//!     [field_name_len: u16] [field_name: bytes]
//!     [weight: f64]
//!     [flags: u8] — bit 0 = nostem, bit 1 = sortable, bit 2 = noindex
//! ```
//!
//! ## Format v2 (current — WS5a db-scoped indexes)
//!
//! Extends v1 with a single `db_index: u8` byte appended after the v1
//! per-index fields, mirroring `src/vector/index_persist.rs` format v4.
//! v1 sidecars (written before db scoping existed) are read with
//! `db_index = 0`.
//!
//! ```text
//! [magic: 4B "TMIX"] [version: 2] [count: u16] [reserved: 1B]
//! Per index:
//!   ... (same as v1 fields) ...
//!   [db_index: u8]   ← NEW in v2
//! ```
//!
//! ## `TMX3` extension block (appended after the v2 body)
//!
//! TAG and NUMERIC field definitions. The v2 body only ever carried TEXT
//! fields, so every restart silently dropped the others (`@cat:{a}` →
//! `unknown_field`). The block lives AFTER the v2 body and the file keeps
//! `version = 2`: a v2 reader stops after `count` indexes and an older binary
//! keeps restoring the TEXT definitions it understands. Layout in
//! `serialize_text_index_metas`.
//!
//! ## `TMX4` block (appended after `TMX3`)
//!
//! The order FT.CREATE declared the fields in. Fields are stored by kind, and
//! clients that compare the schema FT.INFO reports with the one they want do
//! so in order.
//!
//! ## `TMX5` block (appended after `TMX4`)
//!
//! `STOPWORDS 0`, and the paths of `ON JSON` indexes. An older binary restores such an index as
//! one of hashes, which stays empty.

use std::io::{self, Read};
use std::path::Path;

use std::sync::Arc;

use bytes::Bytes;

use crate::json::schema::{FieldKind, JsonField, JsonSchema};

use crate::text::types::{BM25Config, NumericFieldDef, TagFieldDef, TextFieldDef};

/// The index definitions of one shard, in its index directory.
pub(crate) const SIDECAR_FILE: &str = "text-indexes.meta";

const MAGIC: &[u8; 4] = b"TMIX";
const VERSION_V1: u8 = 1;
const VERSION_V2: u8 = 2;
/// Default db_index used when reading v1 sidecars written before WS5a.
const DEFAULT_DB_INDEX_ON_LOAD: u8 = 0;

const FST_MAGIC: &[u8; 4] = b"TFST";
const FST_VERSION: u8 = 1;

/// Combined term-dict + FST sidecar (kernel M4, task #50).
///
/// Extends the FST-only sidecar with the term dictionary the FST's ids were
/// built against, so a loader can reconstruct BOTH pieces from the same
/// generation and never mix a stale-id-space FST with a freshly-rescanned
/// (differently-ordered) term dictionary -- see `TextStore::load_fst_sidecars`'s
/// doc comment in `src/text/store.rs` for the full corruption mechanism this
/// closes.
///
/// ```text
/// [magic: 4B "TFS2"] [version: 1B] [field_count: 2B]
/// Per field:
///   [next_id: 4B] [fst_high_water_mark: 4B] [term_count: 4B]
///   Per term: [term_len: 2B] [term: bytes] [term_id: 4B]
///   [fst_len: 4B] [fst_bytes: fst_len]   (fst_len=0 -> no FST for this field)
/// ```
const TERM_FST_MAGIC: &[u8; 4] = b"TFS2";
const TERM_FST_VERSION: u8 = 1;

/// One field's persisted term-dict + optional FST bytes.
#[derive(Debug, Clone, PartialEq)]
pub struct FieldTermFstSidecar {
    pub next_id: u32,
    pub fst_high_water_mark: u32,
    pub terms: Vec<(String, u32)>,
    pub fst_bytes: Option<Vec<u8>>,
}

/// Lightweight schema-only representation of a TextIndex for persistence.
///
/// Contains everything needed to reconstruct an empty TextIndex (without
/// runtime posting data). Document content is re-indexed from WAL replay.
#[derive(Debug, Clone)]
pub struct TextIndexMeta {
    pub name: Bytes,
    pub bm25_config: BM25Config,
    pub key_prefixes: Vec<Bytes>,
    pub text_fields: Vec<TextFieldDef>,
    /// Logical db this index belongs to (WS5a). Defaults to `0` for v1
    /// sidecars and for callers not yet threading a real db_index.
    pub db_index: u8,
    /// TAG field definitions, carried by the `TMX3` extension block (see
    /// module docs). Empty when the sidecar predates the block — which is
    /// exactly the restart-loses-TAG-fields bug the block closes.
    pub tag_fields: Vec<TagFieldDef>,
    /// NUMERIC field definitions, same block as `tag_fields`.
    pub numeric_fields: Vec<NumericFieldDef>,
    /// Every field of the schema in the order FT.CREATE declared them, vector
    /// fields included. Empty when the sidecar predates the `TMX4` block.
    pub field_order: Vec<Bytes>,
    /// The paths of an `ON JSON` index, carried by the `TMX5` block.
    pub json: Option<Arc<JsonSchema>>,
    /// Created with `STOPWORDS 0`, carried by the `TMX5` block.
    pub no_stop_words: bool,
}

/// Magic of the extension block appended AFTER the v2 body. A v2 reader
/// stops after `count` indexes and never looks at it, so the file keeps
/// `version = 2` and an older binary still restores every TEXT definition.
const EXT_MAGIC: &[u8; 4] = b"TMX3";

/// Magic of the field-order block, appended after `TMX3` by the same rule.
const ORDER_MAGIC: &[u8; 4] = b"TMX4";

/// Magic of the JSON schema block, appended after `TMX4` by the same rule.
const JSON_MAGIC: &[u8; 4] = b"TMX5";

/// Serialize text index metadata to bytes (current v2 format — WS5a db_index).
pub fn serialize_text_index_metas(indexes: &[TextIndexMeta]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(256);

    buf.extend_from_slice(MAGIC);
    buf.push(VERSION_V2);
    buf.extend_from_slice(&(indexes.len() as u16).to_le_bytes());
    buf.push(0); // reserved

    for idx in indexes {
        // name
        buf.extend_from_slice(&(idx.name.len() as u16).to_le_bytes());
        buf.extend_from_slice(&idx.name);

        // BM25 config
        buf.extend_from_slice(&idx.bm25_config.k1.to_le_bytes());
        buf.extend_from_slice(&idx.bm25_config.b.to_le_bytes());

        // key_prefixes
        buf.extend_from_slice(&(idx.key_prefixes.len() as u16).to_le_bytes());
        for p in &idx.key_prefixes {
            buf.extend_from_slice(&(p.len() as u16).to_le_bytes());
            buf.extend_from_slice(p);
        }

        // text_fields
        buf.extend_from_slice(&(idx.text_fields.len() as u16).to_le_bytes());
        for f in &idx.text_fields {
            buf.extend_from_slice(&(f.field_name.len() as u16).to_le_bytes());
            buf.extend_from_slice(&f.field_name);
            buf.extend_from_slice(&f.weight.to_le_bytes());
            let flags: u8 = (f.nostem as u8) | ((f.sortable as u8) << 1) | ((f.noindex as u8) << 2);
            buf.push(flags);
        }

        // v2 extension: db_index (1 byte)
        buf.push(idx.db_index);
    }

    // `TMX3` extension block: per index (same order as the v2 body)
    //   [tag_count: u16] per tag: [name_len: u16] [name] [separator: u8] [flags: u8]
    //     flags — bit 0 = case_sensitive, bit 1 = sortable, bit 2 = noindex
    //   [numeric_count: u16] per numeric: [name_len: u16] [name] [flags: u8]
    //     flags — bit 1 = sortable, bit 2 = noindex
    // Always written (zero counts included) so a reader can tell "this
    // writer knew about the block" from "block missing".
    buf.extend_from_slice(EXT_MAGIC);
    for idx in indexes {
        buf.extend_from_slice(&(idx.tag_fields.len() as u16).to_le_bytes());
        for t in &idx.tag_fields {
            buf.extend_from_slice(&(t.field_name.len() as u16).to_le_bytes());
            buf.extend_from_slice(&t.field_name);
            buf.push(t.separator);
            let flags: u8 =
                (t.case_sensitive as u8) | ((t.sortable as u8) << 1) | ((t.noindex as u8) << 2);
            buf.push(flags);
        }
        buf.extend_from_slice(&(idx.numeric_fields.len() as u16).to_le_bytes());
        for n in &idx.numeric_fields {
            buf.extend_from_slice(&(n.field_name.len() as u16).to_le_bytes());
            buf.extend_from_slice(&n.field_name);
            let flags: u8 = ((n.sortable as u8) << 1) | ((n.noindex as u8) << 2);
            buf.push(flags);
        }
    }

    // `TMX4` block: per index `[count: u16]` per field `[name_len: u16] [name]`.
    buf.extend_from_slice(ORDER_MAGIC);
    for idx in indexes {
        buf.extend_from_slice(&(idx.field_order.len() as u16).to_le_bytes());
        for name in &idx.field_order {
            buf.extend_from_slice(&(name.len() as u16).to_le_bytes());
            buf.extend_from_slice(name);
        }
    }

    // `TMX5` block: per index `[flags: u8]` — bit 0 = JSON, bit 1 = no stop
    // words — and for a JSON index
    //   [count: u16] per field: [name_len: u16] [name] [path_len: u16] [path]
    //     [kind: u8] [argument: u32] — the separator of a TAG, the dimension
    //     of a VECTOR, 0 otherwise
    buf.extend_from_slice(JSON_MAGIC);
    for idx in indexes {
        buf.push(u8::from(idx.json.is_some()) | (u8::from(idx.no_stop_words) << 1));
        let Some(schema) = &idx.json else {
            continue;
        };
        buf.extend_from_slice(&(schema.fields.len() as u16).to_le_bytes());
        for f in &schema.fields {
            for text in [&f.name, &f.source] {
                buf.extend_from_slice(&(text.len() as u16).to_le_bytes());
                buf.extend_from_slice(text);
            }
            let (kind, argument) = match f.kind {
                FieldKind::Text => (0u8, 0),
                FieldKind::Tag { separator } => (1, u32::from(separator)),
                FieldKind::Numeric => (2, 0),
                FieldKind::Vector { dim } => (3, dim),
            };
            buf.push(kind);
            buf.extend_from_slice(&argument.to_le_bytes());
        }
    }

    buf
}

/// Parse the optional `TMX5` block; same rules as [`deserialize_ext_block`].
fn deserialize_json_block(
    data: &[u8],
    cursor: &mut usize,
    metas: &mut [TextIndexMeta],
) -> io::Result<()> {
    if data.get(*cursor..*cursor + JSON_MAGIC.len()) != Some(JSON_MAGIC.as_slice()) {
        return Ok(());
    }
    *cursor += JSON_MAGIC.len();
    let invalid = |what: &str| io::Error::new(io::ErrorKind::InvalidData, what.to_owned());
    for meta in metas.iter_mut() {
        let flags = read_u8(data, cursor)?;
        meta.no_stop_words = flags & 0x02 != 0;
        if flags & 0x01 == 0 {
            continue;
        }
        let count = read_u16(data, cursor)? as usize;
        let mut fields = Vec::with_capacity(count.min(64));
        for _ in 0..count {
            let len = read_u16(data, cursor)? as usize;
            let name = Bytes::copy_from_slice(read_bytes(data, cursor, len)?);
            let len = read_u16(data, cursor)? as usize;
            let source = Bytes::copy_from_slice(read_bytes(data, cursor, len)?);
            let kind = read_u8(data, cursor)?;
            let argument = read_u32(data, cursor)?;
            let kind = match kind {
                0 => FieldKind::Text,
                1 => FieldKind::Tag {
                    separator: u8::try_from(argument).map_err(|_| invalid("TAG separator"))?,
                },
                2 => FieldKind::Numeric,
                3 => FieldKind::Vector { dim: argument },
                _ => return Err(invalid("JSON field kind")),
            };
            fields.push(JsonField::new(name, source, kind).ok_or_else(|| invalid("JSON path"))?);
        }
        meta.json = Some(Arc::new(JsonSchema { fields }));
    }
    Ok(())
}

/// Parse the optional `TMX4` block; same rules as [`deserialize_ext_block`].
fn deserialize_order_block(
    data: &[u8],
    cursor: &mut usize,
    metas: &mut [TextIndexMeta],
) -> io::Result<()> {
    if data.get(*cursor..*cursor + ORDER_MAGIC.len()) != Some(ORDER_MAGIC.as_slice()) {
        return Ok(());
    }
    *cursor += ORDER_MAGIC.len();
    for meta in metas.iter_mut() {
        let count = read_u16(data, cursor)? as usize;
        let mut order = Vec::with_capacity(count.min(64));
        for _ in 0..count {
            let len = read_u16(data, cursor)? as usize;
            order.push(Bytes::copy_from_slice(read_bytes(data, cursor, len)?));
        }
        meta.field_order = order;
    }
    Ok(())
}

/// Parse the `TMX3` block that follows the v2 body, filling `metas` in place.
/// A block is optional (older writers); once present it must parse in full —
/// the file is written atomically, so a torn block is corruption, not skew.
fn deserialize_ext_block(
    data: &[u8],
    cursor: &mut usize,
    metas: &mut [TextIndexMeta],
) -> io::Result<()> {
    if data.get(*cursor..*cursor + EXT_MAGIC.len()) != Some(EXT_MAGIC.as_slice()) {
        return Ok(());
    }
    *cursor += EXT_MAGIC.len();
    for meta in metas.iter_mut() {
        let tag_count = read_u16(data, cursor)? as usize;
        let mut tag_fields = Vec::with_capacity(tag_count.min(64));
        for _ in 0..tag_count {
            let len = read_u16(data, cursor)? as usize;
            let field_name = Bytes::copy_from_slice(read_bytes(data, cursor, len)?);
            let separator = read_u8(data, cursor)?;
            let flags = read_u8(data, cursor)?;
            tag_fields.push(TagFieldDef {
                field_name,
                separator,
                case_sensitive: flags & 0x01 != 0,
                sortable: flags & 0x02 != 0,
                noindex: flags & 0x04 != 0,
            });
        }
        let numeric_count = read_u16(data, cursor)? as usize;
        let mut numeric_fields = Vec::with_capacity(numeric_count.min(64));
        for _ in 0..numeric_count {
            let len = read_u16(data, cursor)? as usize;
            let field_name = Bytes::copy_from_slice(read_bytes(data, cursor, len)?);
            let flags = read_u8(data, cursor)?;
            numeric_fields.push(NumericFieldDef {
                field_name,
                sortable: flags & 0x02 != 0,
                noindex: flags & 0x04 != 0,
            });
        }
        meta.tag_fields = tag_fields;
        meta.numeric_fields = numeric_fields;
    }
    Ok(())
}

/// Deserialize text index metadata from bytes. Handles v1 and v2 bodies and
/// the optional trailing `TMX3` TAG/NUMERIC block.
pub fn deserialize_text_index_metas(data: &[u8]) -> io::Result<Vec<TextIndexMeta>> {
    let (mut metas, mut cursor) = deserialize_body(data)?;
    deserialize_ext_block(data, &mut cursor, &mut metas)?;
    deserialize_order_block(data, &mut cursor, &mut metas)?;
    deserialize_json_block(data, &mut cursor, &mut metas)?;
    Ok(metas)
}

/// The v1/v2 BODY reader. Behaviourally this IS the pre-`TMX3` reader: it
/// reads `count` indexes and returns without inspecting what follows, which
/// is the property that lets the file keep `version = 2`. Kept as its own
/// function so a test can exercise an old reader against the new tail.
/// Returns the cursor so the caller can continue into the extension block.
fn deserialize_body(data: &[u8]) -> io::Result<(Vec<TextIndexMeta>, usize)> {
    if data.len() < 8 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "too short"));
    }
    if &data[0..4] != MAGIC {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "bad magic"));
    }
    let version = data[4];
    if version != VERSION_V1 && version != VERSION_V2 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported text index version {version}"),
        ));
    }
    let count = u16::from_le_bytes([data[5], data[6]]) as usize;
    let mut cursor = 8;
    let mut metas = Vec::with_capacity(count);

    for _ in 0..count {
        // name
        let name_len = read_u16(data, &mut cursor)? as usize;
        let name = Bytes::copy_from_slice(read_bytes(data, &mut cursor, name_len)?);

        // BM25 config
        let k1 = read_f32(data, &mut cursor)?;
        let b = read_f32(data, &mut cursor)?;
        let bm25_config = BM25Config { k1, b };

        // key_prefixes
        let prefix_count = read_u16(data, &mut cursor)? as usize;
        let mut key_prefixes = Vec::with_capacity(prefix_count);
        for _ in 0..prefix_count {
            let plen = read_u16(data, &mut cursor)? as usize;
            let prefix = Bytes::copy_from_slice(read_bytes(data, &mut cursor, plen)?);
            key_prefixes.push(prefix);
        }

        // text_fields
        let field_count = read_u16(data, &mut cursor)? as usize;
        let mut text_fields = Vec::with_capacity(field_count);
        for _ in 0..field_count {
            let fn_len = read_u16(data, &mut cursor)? as usize;
            let field_name = Bytes::copy_from_slice(read_bytes(data, &mut cursor, fn_len)?);
            let weight = read_f64(data, &mut cursor)?;
            let flags = read_u8(data, &mut cursor)?;
            text_fields.push(TextFieldDef {
                field_name,
                weight,
                nostem: flags & 0x01 != 0,
                sortable: flags & 0x02 != 0,
                noindex: flags & 0x04 != 0,
            });
        }

        // v2 (WS5a): read db_index; v1 sidecars predate db scoping.
        let db_index = if version >= VERSION_V2 {
            read_u8(data, &mut cursor)?
        } else {
            DEFAULT_DB_INDEX_ON_LOAD
        };

        metas.push(TextIndexMeta {
            name,
            bm25_config,
            key_prefixes,
            text_fields,
            db_index,
            tag_fields: Vec::new(),
            numeric_fields: Vec::new(),
            field_order: Vec::new(),
            json: None,
            no_stop_words: false,
        });
    }

    Ok((metas, cursor))
}

/// Write all active text index metadata to the sidecar file.
///
/// Atomically replaces the file via `atomic_write_durable` (K3: temp +
/// fsync + rename + dir-fsync). Before this fix the write skipped the
/// directory fsync -- the rename could complete but not survive a crash,
/// since `data=ordered`-journaled filesystems only make a rename durable
/// once its containing directory is itself fsynced.
pub fn save_text_index_metadata(shard_dir: &Path, indexes: &[TextIndexMeta]) -> io::Result<()> {
    let path = shard_dir.join(SIDECAR_FILE);
    let data = serialize_text_index_metas(indexes);
    crate::persistence::atomic::atomic_write_durable(&path, &data)?;
    Ok(())
}

/// Load text index metadata from the sidecar file.
///
/// Returns empty vec if the file doesn't exist (fresh server).
pub fn load_text_index_metadata(shard_dir: &Path) -> io::Result<Vec<TextIndexMeta>> {
    let path = shard_dir.join(SIDECAR_FILE);
    if !path.exists() {
        return Ok(Vec::new());
    }

    let mut f = std::fs::File::open(&path)?;
    let mut data = Vec::new();
    f.read_to_end(&mut data)?;

    deserialize_text_index_metas(&data)
}

// -- Binary read helpers --------------------------------------------------

#[inline]
fn read_u8(data: &[u8], cursor: &mut usize) -> io::Result<u8> {
    if *cursor >= data.len() {
        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "u8"));
    }
    let v = data[*cursor];
    *cursor += 1;
    Ok(v)
}

#[inline]
fn read_u16(data: &[u8], cursor: &mut usize) -> io::Result<u16> {
    if *cursor + 2 > data.len() {
        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "u16"));
    }
    let v = u16::from_le_bytes([data[*cursor], data[*cursor + 1]]);
    *cursor += 2;
    Ok(v)
}

#[inline]
fn read_f32(data: &[u8], cursor: &mut usize) -> io::Result<f32> {
    if *cursor + 4 > data.len() {
        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "f32"));
    }
    let v = f32::from_le_bytes([
        data[*cursor],
        data[*cursor + 1],
        data[*cursor + 2],
        data[*cursor + 3],
    ]);
    *cursor += 4;
    Ok(v)
}

#[inline]
fn read_f64(data: &[u8], cursor: &mut usize) -> io::Result<f64> {
    if *cursor + 8 > data.len() {
        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "f64"));
    }
    let v = f64::from_le_bytes([
        data[*cursor],
        data[*cursor + 1],
        data[*cursor + 2],
        data[*cursor + 3],
        data[*cursor + 4],
        data[*cursor + 5],
        data[*cursor + 6],
        data[*cursor + 7],
    ]);
    *cursor += 8;
    Ok(v)
}

#[inline]
fn read_u32(data: &[u8], cursor: &mut usize) -> io::Result<u32> {
    if *cursor + 4 > data.len() {
        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "u32"));
    }
    let v = u32::from_le_bytes([
        data[*cursor],
        data[*cursor + 1],
        data[*cursor + 2],
        data[*cursor + 3],
    ]);
    *cursor += 4;
    Ok(v)
}

#[inline]
fn read_bytes<'a>(data: &'a [u8], cursor: &mut usize, len: usize) -> io::Result<&'a [u8]> {
    if *cursor + len > data.len() {
        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "bytes"));
    }
    let v = &data[*cursor..*cursor + len];
    *cursor += len;
    Ok(v)
}

/// Persist per-field FST bytes to `{shard_dir}/{index_name}.fst`.
///
/// Format (TFST v1):
/// ```text
/// [magic: 4B "TFST"] [version: 1B] [field_count: 2B]
/// Per field:
///   [fst_len: 4B] [raw_fst_bytes: fst_len]
///   (fst_len=0 means no FST for this field)
/// ```
///
/// Atomic via `atomic_write_durable` (K3: temp + fsync + rename +
/// dir-fsync). Before this fix the write skipped the directory fsync, same
/// gap as `save_text_index_metadata` above.
pub fn save_fst_sidecar(
    shard_dir: &Path,
    index_name: &[u8],
    fst_bytes_per_field: &[Option<&[u8]>],
) -> io::Result<()> {
    let name_str = String::from_utf8_lossy(index_name);
    let path = shard_dir.join(format!("{name_str}.fst"));

    let mut buf = Vec::with_capacity(256);
    buf.extend_from_slice(FST_MAGIC);
    buf.push(FST_VERSION);
    buf.extend_from_slice(&(fst_bytes_per_field.len() as u16).to_le_bytes());

    for field_fst in fst_bytes_per_field {
        match field_fst {
            Some(bytes) => {
                buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                buf.extend_from_slice(bytes);
            }
            None => {
                buf.extend_from_slice(&0u32.to_le_bytes()); // fst_len=0 = no FST for this field
            }
        }
    }

    crate::persistence::atomic::atomic_write_durable(&path, &buf)?;
    Ok(())
}

/// Load per-field FST bytes from `{shard_dir}/{index_name}.fst`.
///
/// Returns empty Vec if file not present (D-11: missing sidecar = fst_maps stay None).
/// Returns `Vec<Option<Vec<u8>>>` — one entry per field, None if that field had no FST.
pub fn load_fst_sidecar(shard_dir: &Path, index_name: &[u8]) -> io::Result<Vec<Option<Vec<u8>>>> {
    let name_str = String::from_utf8_lossy(index_name);
    let path = shard_dir.join(format!("{name_str}.fst"));
    if !path.exists() {
        return Ok(Vec::new()); // D-11: missing sidecar -> fst_map = None
    }

    let mut f = std::fs::File::open(&path)?;
    let mut data = Vec::new();
    f.read_to_end(&mut data)?;

    if data.len() < 7 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "FST sidecar too short",
        ));
    }
    if &data[0..4] != FST_MAGIC {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "bad FST magic"));
    }
    let version = data[4];
    if version != FST_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported FST version {version}"),
        ));
    }

    let field_count = u16::from_le_bytes([data[5], data[6]]) as usize;
    let mut cursor = 7;
    let mut result = Vec::with_capacity(field_count);

    for _ in 0..field_count {
        let fst_len = read_u32(&data, &mut cursor)? as usize;
        if fst_len == 0 {
            result.push(None);
        } else {
            let fst_bytes = read_bytes(&data, &mut cursor, fst_len)?.to_vec();
            result.push(Some(fst_bytes));
        }
    }

    Ok(result)
}

/// Serialize the combined term-dict + FST sidecar (pure function, fuzzable).
pub fn serialize_term_fst_sidecar(fields: &[FieldTermFstSidecar]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(256);
    buf.extend_from_slice(TERM_FST_MAGIC);
    buf.push(TERM_FST_VERSION);
    buf.extend_from_slice(&(fields.len() as u16).to_le_bytes());

    for field in fields {
        buf.extend_from_slice(&field.next_id.to_le_bytes());
        buf.extend_from_slice(&field.fst_high_water_mark.to_le_bytes());
        buf.extend_from_slice(&(field.terms.len() as u32).to_le_bytes());
        for (term, id) in &field.terms {
            buf.extend_from_slice(&(term.len() as u16).to_le_bytes());
            buf.extend_from_slice(term.as_bytes());
            buf.extend_from_slice(&id.to_le_bytes());
        }
        match &field.fst_bytes {
            Some(bytes) => {
                buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                buf.extend_from_slice(bytes);
            }
            None => buf.extend_from_slice(&0u32.to_le_bytes()),
        }
    }
    buf
}

/// Deserialize the combined term-dict + FST sidecar (pure function, fuzzable).
///
/// Fails closed on ANY structural problem (bad magic/version, truncation,
/// non-UTF8 term bytes) by returning `Err` -- callers must treat an `Err`
/// exactly like a missing sidecar (full rescan), never partially apply the
/// result.
pub fn deserialize_term_fst_sidecar(data: &[u8]) -> io::Result<Vec<FieldTermFstSidecar>> {
    if data.len() < 7 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "term-fst sidecar too short",
        ));
    }
    if &data[0..4] != TERM_FST_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "bad term-fst magic",
        ));
    }
    let version = data[4];
    if version != TERM_FST_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported term-fst version {version}"),
        ));
    }
    let field_count = u16::from_le_bytes([data[5], data[6]]) as usize;
    let mut cursor = 7;
    let mut fields = Vec::with_capacity(field_count);

    for _ in 0..field_count {
        let next_id = read_u32(data, &mut cursor)?;
        let fst_high_water_mark = read_u32(data, &mut cursor)?;
        let term_count = read_u32(data, &mut cursor)? as usize;
        // Bound the pre-allocation against what is actually left to read. The
        // tightest legal term entry is 6 bytes (u16 length + a 1-byte term is
        // already 7, and a 0-length term is 2 + 4), so a count above
        // remaining/6 cannot be honest -- and honouring it meant asking the
        // allocator for ~101 GB from a small file, which is how the nightly
        // `term_fst_sidecar` fuzz target has failed every run since at least
        // 2026-08-26 (it still passed on 2026-08-11).
        // `read_bytes` already refuses to read past the end; what it cannot do
        // is stop the Vec from being reserved before the first term is read.
        const MIN_TERM_BYTES: usize = 6;
        if term_count > (data.len() - cursor) / MIN_TERM_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "term-fst sidecar term count exceeds remaining input",
            ));
        }
        let mut terms = Vec::with_capacity(term_count);
        for _ in 0..term_count {
            let term_len = read_u16(data, &mut cursor)? as usize;
            let term_bytes = read_bytes(data, &mut cursor, term_len)?;
            let term = std::str::from_utf8(term_bytes)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-utf8 term"))?
                .to_owned();
            let id = read_u32(data, &mut cursor)?;
            terms.push((term, id));
        }
        let fst_len = read_u32(data, &mut cursor)? as usize;
        let fst_bytes = if fst_len == 0 {
            None
        } else {
            Some(read_bytes(data, &mut cursor, fst_len)?.to_vec())
        };
        fields.push(FieldTermFstSidecar {
            next_id,
            fst_high_water_mark,
            terms,
            fst_bytes,
        });
    }

    Ok(fields)
}

/// Persist per-field term-dict + FST bytes to `{shard_dir}/{index_name}.tfst`.
///
/// Atomic via `atomic_write_durable` (K3: temp + fsync + rename + dir-fsync),
/// same primitive as every other text/vector sidecar writer.
pub fn save_term_fst_sidecar(
    shard_dir: &Path,
    index_name: &[u8],
    fields: &[FieldTermFstSidecar],
) -> io::Result<()> {
    let name_str = String::from_utf8_lossy(index_name);
    let path = shard_dir.join(format!("{name_str}.tfst"));
    let data = serialize_term_fst_sidecar(fields);
    crate::persistence::atomic::atomic_write_durable(&path, &data)?;
    Ok(())
}

/// Load per-field term-dict + FST bytes from `{shard_dir}/{index_name}.tfst`.
///
/// Returns `Ok(None)` if the file doesn't exist (D-11-style: no sidecar is
/// not an error, caller falls back to today's full-rescan behavior). Returns
/// `Err` on any structural corruption -- callers MUST treat that identically
/// to "missing" (fail closed), never load a partially-valid result.
pub fn load_term_fst_sidecar(
    shard_dir: &Path,
    index_name: &[u8],
) -> io::Result<Option<Vec<FieldTermFstSidecar>>> {
    let name_str = String::from_utf8_lossy(index_name);
    let path = shard_dir.join(format!("{name_str}.tfst"));
    if !path.exists() {
        return Ok(None);
    }
    let mut f = std::fs::File::open(&path)?;
    let mut data = Vec::new();
    f.read_to_end(&mut data)?;
    deserialize_term_fst_sidecar(&data).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_meta(name: &str, prefix: &str, fields: &[(&str, f64, u8)]) -> TextIndexMeta {
        TextIndexMeta {
            name: Bytes::from(name.to_owned()),
            bm25_config: BM25Config::default(),
            key_prefixes: vec![Bytes::from(prefix.to_owned())],
            text_fields: fields
                .iter()
                .map(|(fname, weight, flags)| TextFieldDef {
                    field_name: Bytes::from(fname.to_string()),
                    weight: *weight,
                    nostem: flags & 0x01 != 0,
                    sortable: flags & 0x02 != 0,
                    noindex: flags & 0x04 != 0,
                })
                .collect(),
            db_index: 0,
            tag_fields: Vec::new(),
            numeric_fields: Vec::new(),
            field_order: Vec::new(),
            json: None,
            no_stop_words: false,
        }
    }

    /// The restart-loses-TAG/NUMERIC bug: `FT.SEARCH ix '@cat:{a}'` answered
    /// `unknown_field` after every reboot because the v2 body only carries
    /// TEXT fields. The extension block must round-trip both.
    #[test]
    fn tag_and_numeric_fields_roundtrip_through_the_extension_block() {
        let mut meta = make_meta("idx", "doc:", &[("title", 2.0, 0)]);
        meta.tag_fields = vec![TagFieldDef {
            field_name: Bytes::from_static(b"cat"),
            separator: b'|',
            case_sensitive: true,
            sortable: false,
            noindex: true,
        }];
        meta.numeric_fields = vec![NumericFieldDef {
            field_name: Bytes::from_static(b"n"),
            sortable: true,
            noindex: false,
        }];
        let plain = make_meta("plain", "p:", &[("body", 1.0, 0)]);
        let data = serialize_text_index_metas(&[meta, plain]);
        let back = deserialize_text_index_metas(&data).expect("deserialize");
        assert_eq!(back.len(), 2);
        assert_eq!(back[0].tag_fields.len(), 1);
        assert_eq!(back[0].tag_fields[0].field_name, "cat");
        assert_eq!(back[0].tag_fields[0].separator, b'|');
        assert!(back[0].tag_fields[0].case_sensitive);
        assert!(back[0].tag_fields[0].noindex);
        assert_eq!(back[0].numeric_fields.len(), 1);
        assert_eq!(back[0].numeric_fields[0].field_name, "n");
        assert!(back[0].numeric_fields[0].sortable);
        assert!(back[1].tag_fields.is_empty());
        assert!(back[1].numeric_fields.is_empty());
    }

    fn meta_with_tag_and_numeric() -> TextIndexMeta {
        let mut meta = make_meta("idx", "doc:", &[("title", 2.0, 0), ("body", 1.0, 0)]);
        meta.tag_fields = vec![TagFieldDef::new(Bytes::from_static(b"cat"))];
        meta.numeric_fields = vec![NumericFieldDef::new(Bytes::from_static(b"price"))];
        meta
    }

    fn ext_block_offset(data: &[u8]) -> usize {
        data.windows(4)
            .rposition(|w| w == EXT_MAGIC)
            .expect("block present")
    }

    /// Backward compatibility, OLD binary reading a NEW file: the pre-block
    /// reader is `deserialize_body` — it reads `count` indexes and returns.
    /// Given a file with the block appended it must succeed, restore every
    /// TEXT field, and leave its cursor parked exactly on the block it never
    /// looked at. This is why the file keeps `version = 2`.
    #[test]
    fn an_old_reader_stops_at_count_and_tolerates_the_block() {
        let data = serialize_text_index_metas(&[meta_with_tag_and_numeric()]);
        let (back, cursor) = deserialize_body(&data).expect("old reader accepts the new file");
        assert_eq!(back.len(), 1);
        assert_eq!(back[0].text_fields.len(), 2);
        assert_eq!(back[0].text_fields[0].field_name, "title");
        assert_eq!(back[0].text_fields[1].field_name, "body");
        assert_eq!(back[0].db_index, 0);
        assert_eq!(
            cursor,
            ext_block_offset(&data),
            "body ends where the block begins"
        );
        assert!(
            cursor < data.len(),
            "the tail the old reader ignores is non-empty"
        );
    }

    /// Forward compatibility, NEW binary reading an OLD file: a v2 body with
    /// no block (pre-fix writer) must load with every TEXT field intact and
    /// empty TAG/NUMERIC — not error. Modelled by cutting the block off the
    /// bytes a current writer produces, which yields exactly the old layout.
    #[test]
    fn a_v2_file_without_the_block_still_loads() {
        let data = serialize_text_index_metas(&[meta_with_tag_and_numeric()]);
        let old_layout = &data[..ext_block_offset(&data)];
        let back = deserialize_text_index_metas(old_layout).expect("v2 body loads alone");
        assert_eq!(back.len(), 1);
        assert_eq!(back[0].text_fields.len(), 2);
        assert!(back[0].tag_fields.is_empty());
        assert!(back[0].numeric_fields.is_empty());
    }

    /// Same for a v1 file — those predate db scoping AND the block. Derived
    /// from the v2 bytes: cut the block, drop the single index's db byte,
    /// stamp version 1.
    #[test]
    fn a_v1_file_without_the_block_still_loads() {
        let mut data = serialize_text_index_metas(&[meta_with_tag_and_numeric()]);
        data.truncate(ext_block_offset(&data) - 1);
        data[4] = VERSION_V1;
        let back = deserialize_text_index_metas(&data).expect("v1 loads");
        assert_eq!(back.len(), 1);
        assert_eq!(back[0].text_fields.len(), 2);
        assert_eq!(back[0].db_index, DEFAULT_DB_INDEX_ON_LOAD);
        assert!(back[0].tag_fields.is_empty());
        assert!(back[0].numeric_fields.is_empty());
    }

    /// A block that starts but does not finish is corruption, not skew: the
    /// file is written atomically. Fail closed like every other framing error,
    /// at every cut point inside the block.
    #[test]
    fn a_torn_extension_block_is_rejected() {
        let data = serialize_text_index_metas(&[meta_with_tag_and_numeric()]);
        let ext_at = ext_block_offset(&data);
        // Cutting at the start of `TMX4` or inside its magic leaves an older
        // writer's file: complete, without the field order.
        let order_at = data
            .windows(ORDER_MAGIC.len())
            .rposition(|w| w == ORDER_MAGIC)
            .expect("order block");
        // The same holds for `TMX5`.
        let json_at = data
            .windows(JSON_MAGIC.len())
            .rposition(|w| w == JSON_MAGIC)
            .expect("json block");
        for cut in (ext_at + 4..order_at)
            .chain(order_at + 4..json_at)
            .chain(json_at + 4..data.len())
        {
            assert!(
                deserialize_text_index_metas(&data[..cut]).is_err(),
                "cut at {cut} of {} accepted a torn block",
                data.len()
            );
        }
    }

    /// Trailing bytes that are not the block are ignored, as the pre-block
    /// reader ignored them — the block is only ever recognised by its magic.
    #[test]
    fn foreign_trailing_bytes_are_ignored() {
        let mut data = serialize_text_index_metas(&[make_meta("idx", "doc:", &[("t", 1.0, 0)])]);
        data.truncate(ext_block_offset(&data));
        data.extend_from_slice(b"XYZ");
        let back = deserialize_text_index_metas(&data).expect("foreign tail ignored");
        assert_eq!(back.len(), 1);
        assert!(back[0].tag_fields.is_empty());
    }

    #[test]
    fn test_roundtrip_single() {
        let meta = make_meta("idx", "doc:", &[("title", 2.0, 0), ("body", 1.0, 0)]);
        let data = serialize_text_index_metas(std::slice::from_ref(&meta));
        let result = deserialize_text_index_metas(&data).expect("deserialize");
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].name, "idx");
        assert_eq!(result[0].key_prefixes.len(), 1);
        assert_eq!(result[0].key_prefixes[0], "doc:");
        assert_eq!(result[0].text_fields.len(), 2);
        assert_eq!(result[0].text_fields[0].field_name, "title");
        assert!((result[0].text_fields[0].weight - 2.0).abs() < f64::EPSILON);
        assert_eq!(result[0].text_fields[1].field_name, "body");
        assert!((result[0].text_fields[1].weight - 1.0).abs() < f64::EPSILON);
        assert!((result[0].bm25_config.k1 - 1.2).abs() < f32::EPSILON);
        assert!((result[0].bm25_config.b - 0.75).abs() < f32::EPSILON);
    }

    #[test]
    fn test_roundtrip_multiple() {
        let m1 = make_meta("article_idx", "article:", &[("title", 2.0, 0)]);
        let m2 = make_meta(
            "blog_idx",
            "blog:",
            &[("content", 1.0, 0), ("tags", 0.5, 0)],
        );
        let data = serialize_text_index_metas(&[m1, m2]);
        let result = deserialize_text_index_metas(&data).expect("deserialize");
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].name, "article_idx");
        assert_eq!(result[1].name, "blog_idx");
        assert_eq!(result[1].text_fields.len(), 2);
    }

    /// WS5a (db-scoped indexes): v2 sidecar round-trips `db_index`.
    #[test]
    fn test_roundtrip_v2_db_index() {
        let mut m1 = make_meta("idx1", "doc:", &[("body", 1.0, 0)]);
        m1.db_index = 0;
        let mut m2 = make_meta("idx2", "doc:", &[("body", 1.0, 0)]);
        m2.db_index = 7;
        let data = serialize_text_index_metas(&[m1, m2]);
        assert_eq!(data[4], VERSION_V2);
        let result = deserialize_text_index_metas(&data).expect("deserialize");
        assert_eq!(result[0].db_index, 0);
        assert_eq!(result[1].db_index, 7);
    }

    /// WS5a: a v1 sidecar (written before db_index existed) loads every
    /// index as db 0.
    #[test]
    fn test_v1_sidecar_defaults_to_db_zero() {
        let meta = make_meta("legacyidx", "doc:", &[("body", 1.0, 0)]);
        // Hand-roll a v1 payload: same as v2 serializer output minus the
        // trailing db_index byte.
        let v2_data = serialize_text_index_metas(std::slice::from_ref(&meta));
        let mut v1_data = v2_data[..v2_data.len() - 1].to_vec();
        v1_data[4] = VERSION_V1;
        let result = deserialize_text_index_metas(&v1_data).expect("deserialize v1");
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].db_index, 0);
    }

    #[test]
    fn test_roundtrip_empty() {
        let data = serialize_text_index_metas(&[]);
        let result = deserialize_text_index_metas(&data).expect("deserialize");
        assert!(result.is_empty());
    }

    #[test]
    fn test_save_load_file() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let meta = make_meta("test_idx", "key:", &[("title", 1.0, 0)]);
        save_text_index_metadata(tmp.path(), &[meta]).expect("save");

        let loaded = load_text_index_metadata(tmp.path()).expect("load");
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].name, "test_idx");
        assert_eq!(loaded[0].key_prefixes[0], "key:");
    }

    /// K3 regression guard: `save_text_index_metadata` must go through the
    /// shared `atomic_write_durable` primitive (temp + fsync + rename +
    /// dir-fsync), not the pre-fix write-temp+rename-with-no-dir-fsync
    /// sequence. Directly observable in a unit test: only the final
    /// `text-indexes.meta` file remains after a successful save -- no
    /// leftover `.text-indexes.meta.tmp`.
    #[test]
    fn test_save_leaves_no_leftover_temp_file() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let meta = make_meta("idx", "key:", &[("title", 1.0, 0)]);
        save_text_index_metadata(tmp.path(), &[meta]).expect("save");

        let entries: Vec<_> = std::fs::read_dir(tmp.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(entries, vec![std::ffi::OsString::from("text-indexes.meta")]);
    }

    /// Same regression guard as above, for the FST sidecar writer.
    #[test]
    fn test_save_fst_sidecar_leaves_no_leftover_temp_file() {
        let tmp = tempfile::tempdir().expect("tempdir");
        save_fst_sidecar(tmp.path(), b"idx", &[Some(b"fake-fst-bytes")]).expect("save");

        let entries: Vec<_> = std::fs::read_dir(tmp.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(entries, vec![std::ffi::OsString::from("idx.fst")]);
    }

    #[test]
    fn test_load_nonexistent() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let loaded = load_text_index_metadata(tmp.path()).expect("load");
        assert!(loaded.is_empty());
    }

    #[test]
    fn test_field_flags_roundtrip() {
        // nostem=true, sortable=false, noindex=false -> flags = 0x01
        // nostem=false, sortable=true, noindex=false -> flags = 0x02
        // nostem=true, sortable=true, noindex=true  -> flags = 0x07
        let meta = TextIndexMeta {
            name: Bytes::from_static(b"flags_idx"),
            bm25_config: BM25Config { k1: 1.5, b: 0.8 },
            key_prefixes: vec![Bytes::from_static(b"f:")],
            text_fields: vec![
                TextFieldDef {
                    field_name: Bytes::from_static(b"nostem_only"),
                    weight: 1.0,
                    nostem: true,
                    sortable: false,
                    noindex: false,
                },
                TextFieldDef {
                    field_name: Bytes::from_static(b"sortable_only"),
                    weight: 2.5,
                    nostem: false,
                    sortable: true,
                    noindex: false,
                },
                TextFieldDef {
                    field_name: Bytes::from_static(b"all_flags"),
                    weight: 0.5,
                    nostem: true,
                    sortable: true,
                    noindex: true,
                },
            ],
            db_index: 0,
            tag_fields: Vec::new(),
            numeric_fields: Vec::new(),
            field_order: vec![Bytes::from_static(b"n"), Bytes::from_static(b"v")],
            json: None,
            no_stop_words: false,
        };

        let data = serialize_text_index_metas(&[meta]);
        let result = deserialize_text_index_metas(&data).expect("deserialize");
        assert_eq!(result.len(), 1);

        let fields = &result[0].text_fields;
        assert_eq!(fields.len(), 3);

        // Field 0: nostem only
        assert!(fields[0].nostem);
        assert!(!fields[0].sortable);
        assert!(!fields[0].noindex);
        assert!((fields[0].weight - 1.0).abs() < f64::EPSILON);

        // Field 1: sortable only
        assert!(!fields[1].nostem);
        assert!(fields[1].sortable);
        assert!(!fields[1].noindex);
        assert!((fields[1].weight - 2.5).abs() < f64::EPSILON);

        // Field 2: all flags
        assert!(fields[2].nostem);
        assert!(fields[2].sortable);
        assert!(fields[2].noindex);
        assert!((fields[2].weight - 0.5).abs() < f64::EPSILON);

        // BM25 config roundtrip
        assert!((result[0].bm25_config.k1 - 1.5).abs() < f32::EPSILON);
        assert!((result[0].bm25_config.b - 0.8).abs() < f32::EPSILON);
    }

    #[test]
    fn test_magic_bytes() {
        let data = serialize_text_index_metas(&[]);
        assert_eq!(&data[0..4], b"TMIX");
        assert_eq!(data[4], VERSION_V2); // version (WS5a: now v2)
    }

    #[test]
    fn test_bad_magic_rejected() {
        let mut data = serialize_text_index_metas(&[]);
        data[0] = b'X';
        assert!(deserialize_text_index_metas(&data).is_err());
    }

    #[test]
    fn test_too_short_rejected() {
        let data = vec![0u8; 4];
        assert!(deserialize_text_index_metas(&data).is_err());
    }

    #[test]
    fn test_multiple_prefixes() {
        let meta = TextIndexMeta {
            name: Bytes::from_static(b"multi"),
            bm25_config: BM25Config::default(),
            key_prefixes: vec![
                Bytes::from_static(b"a:"),
                Bytes::from_static(b"b:"),
                Bytes::from_static(b"c:"),
            ],
            text_fields: vec![TextFieldDef::new(Bytes::from_static(b"content"))],
            db_index: 0,
            tag_fields: Vec::new(),
            numeric_fields: Vec::new(),
            field_order: Vec::new(),
            json: None,
            no_stop_words: false,
        };

        let data = serialize_text_index_metas(&[meta]);
        let result = deserialize_text_index_metas(&data).expect("deserialize");
        assert_eq!(result[0].key_prefixes.len(), 3);
        assert_eq!(result[0].key_prefixes[0], "a:");
        assert_eq!(result[0].key_prefixes[1], "b:");
        assert_eq!(result[0].key_prefixes[2], "c:");
    }

    // ── Kernel M4 (task #50): combined term-dict + FST sidecar ───────────

    fn sample_fields() -> Vec<FieldTermFstSidecar> {
        vec![
            FieldTermFstSidecar {
                next_id: 3,
                fst_high_water_mark: 3,
                terms: vec![
                    ("alpha".to_owned(), 0),
                    ("beta".to_owned(), 1),
                    ("gamma".to_owned(), 2),
                ],
                fst_bytes: Some(b"fake_fst_bytes_field0".to_vec()),
            },
            FieldTermFstSidecar {
                next_id: 1,
                fst_high_water_mark: 0,
                terms: vec![("delta".to_owned(), 0)],
                fst_bytes: None,
            },
        ]
    }

    #[test]
    fn term_fst_sidecar_roundtrips() {
        let fields = sample_fields();
        let data = serialize_term_fst_sidecar(&fields);
        let decoded = deserialize_term_fst_sidecar(&data).expect("deserialize");
        assert_eq!(decoded, fields);
    }

    #[test]
    fn term_fst_sidecar_save_load_roundtrips_through_disk() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let fields = sample_fields();
        save_term_fst_sidecar(tmp.path(), b"idx", &fields).expect("save");
        let loaded = load_term_fst_sidecar(tmp.path(), b"idx")
            .expect("load")
            .expect("sidecar present");
        assert_eq!(loaded, fields);
    }

    #[test]
    fn term_fst_sidecar_missing_returns_none() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let loaded = load_term_fst_sidecar(tmp.path(), b"nonexistent").expect("load");
        assert!(loaded.is_none());
    }

    #[test]
    fn term_fst_sidecar_empty_fields_roundtrips() {
        let data = serialize_term_fst_sidecar(&[]);
        let decoded = deserialize_term_fst_sidecar(&data).expect("deserialize");
        assert!(decoded.is_empty());
    }

    #[test]
    fn term_fst_sidecar_bad_magic_rejected() {
        let mut data = serialize_term_fst_sidecar(&sample_fields());
        data[0] = b'X';
        assert!(deserialize_term_fst_sidecar(&data).is_err());
    }

    #[test]
    fn term_fst_sidecar_bad_version_rejected() {
        let mut data = serialize_term_fst_sidecar(&sample_fields());
        data[4] = 0xFF;
        assert!(deserialize_term_fst_sidecar(&data).is_err());
    }

    #[test]
    fn term_fst_sidecar_too_short_rejected() {
        let data = vec![0u8; 3];
        assert!(deserialize_term_fst_sidecar(&data).is_err());
    }

    #[test]
    fn term_fst_sidecar_truncated_term_bytes_rejected() {
        let data = serialize_term_fst_sidecar(&sample_fields());
        // Truncate mid-way through the term/FST payload -- any cut here
        // must fail closed (Err), never panic or return a partial Vec.
        let truncated = &data[..data.len() - 5];
        assert!(deserialize_term_fst_sidecar(truncated).is_err());
    }

    #[test]
    fn term_fst_sidecar_non_utf8_term_rejected() {
        let mut fields = sample_fields();
        // Overwrite the first field's term list with invalid UTF-8 bytes
        // encoded at the right length so the byte-level framing still
        // parses right up to the UTF-8 validation step.
        fields[0].terms.clear();
        let mut buf = Vec::new();
        buf.extend_from_slice(&TERM_FST_MAGIC[..]);
        buf.push(TERM_FST_VERSION);
        buf.extend_from_slice(&1u16.to_le_bytes()); // field_count = 1
        buf.extend_from_slice(&1u32.to_le_bytes()); // next_id
        buf.extend_from_slice(&0u32.to_le_bytes()); // fst_high_water_mark
        buf.extend_from_slice(&1u32.to_le_bytes()); // term_count
        buf.extend_from_slice(&2u16.to_le_bytes()); // term_len = 2
        buf.extend_from_slice(&[0xFF, 0xFE]); // invalid UTF-8
        buf.extend_from_slice(&0u32.to_le_bytes()); // term_id
        buf.extend_from_slice(&0u32.to_le_bytes()); // fst_len = 0
        assert!(deserialize_term_fst_sidecar(&buf).is_err());
    }

    /// K3 regression guard (mirrors `test_save_leaves_no_leftover_temp_file`):
    /// the combined saver must go through `atomic_write_durable`, leaving no
    /// leftover `.tfst.tmp` file after a successful save.
    #[test]
    fn term_fst_sidecar_save_leaves_no_leftover_temp_file() {
        let tmp = tempfile::tempdir().expect("tempdir");
        save_term_fst_sidecar(tmp.path(), b"idx", &sample_fields()).expect("save");

        let entries: Vec<_> = std::fs::read_dir(tmp.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(entries.len(), 1, "expected exactly one file: {entries:?}");
        assert_eq!(entries[0].to_string_lossy(), "idx.tfst");
    }

    /// A `term_count` read straight off disk is a full u32 and was handed to
    /// `Vec::with_capacity` unchecked. The nightly fuzzer found it: ASan
    /// reported `out of memory: allocator is trying to allocate 0x179f80e020
    /// bytes` (~101 GB), and `term_fst_sidecar` has failed every night since.
    /// A sidecar is attacker-reachable as a corrupt or truncated file, so the
    /// decoder must reject the count, not try to honour it.
    ///
    /// Asserts the error KIND, not a crash, because the crash is not portable:
    /// Linux under ASan aborts on the reservation, while macOS backs it with
    /// lazily-committed virtual pages, honours it, and only then hits EOF. So
    /// without the bound this returns `UnexpectedEof` (verified by removing
    /// it) and with the bound `InvalidData` -- exactly the difference between
    /// "refused" and "reserved ~101 GB, then noticed".
    #[test]
    fn a_huge_term_count_is_rejected_instead_of_preallocated() {
        let mut data = Vec::new();
        data.extend_from_slice(TERM_FST_MAGIC);
        data.push(TERM_FST_VERSION);
        data.extend_from_slice(&1u16.to_le_bytes()); // field_count = 1
        data.extend_from_slice(&0u32.to_le_bytes()); // next_id
        data.extend_from_slice(&0u32.to_le_bytes()); // fst_high_water_mark
        data.extend_from_slice(&u32::MAX.to_le_bytes()); // term_count — the bomb
        let err = deserialize_term_fst_sidecar(&data)
            .expect_err("a term_count of u32::MAX in a 19-byte sidecar must fail closed");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    /// The bound must not reject honest input: the tightest legal encoding is
    /// a 1-byte term, so a count that exactly fills the remaining bytes has to
    /// survive. A guard tuned one byte too strict would fail closed on real
    /// sidecars and silently force a full rescan on every load.
    #[test]
    fn a_densely_packed_but_honest_term_count_still_loads() {
        let mut data = Vec::new();
        data.extend_from_slice(TERM_FST_MAGIC);
        data.push(TERM_FST_VERSION);
        data.extend_from_slice(&1u16.to_le_bytes()); // field_count = 1
        data.extend_from_slice(&7u32.to_le_bytes()); // next_id
        data.extend_from_slice(&3u32.to_le_bytes()); // fst_high_water_mark
        data.extend_from_slice(&2u32.to_le_bytes()); // term_count = 2
        for (term, id) in [("a", 1u32), ("b", 2u32)] {
            data.extend_from_slice(&(term.len() as u16).to_le_bytes());
            data.extend_from_slice(term.as_bytes());
            data.extend_from_slice(&id.to_le_bytes());
        }
        data.extend_from_slice(&0u32.to_le_bytes()); // fst_len = 0
        let fields = deserialize_term_fst_sidecar(&data).expect("honest sidecar must load");
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0].next_id, 7);
        assert_eq!(
            fields[0].terms,
            vec![("a".to_string(), 1), ("b".to_string(), 2)]
        );
    }
}
