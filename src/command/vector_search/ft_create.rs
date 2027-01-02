//! FT.CREATE command handler — creates vector/sparse indexes.

use bytes::Bytes;

use crate::protocol::Frame;
use crate::vector::store::{IndexMeta, MAX_VECTOR_FIELDS, VectorFieldMeta, VectorStore};
use crate::vector::turbo_quant::collection::QuantizationConfig;
use crate::vector::types::DistanceMetric;

use super::{extract_bulk, matches_keyword, parse_u32};

/// FT.CREATE idx ON HASH PREFIX 1 doc: SCHEMA vec VECTOR HNSW 6 TYPE FLOAT32 DIM 768 DISTANCE_METRIC L2
///
/// Parses the FT.CREATE syntax and creates a vector index in the store.
/// args[0] = index_name, args[1..] = ON HASH PREFIX ... SCHEMA ...
///
/// `db_index` (WS5a) is the connection's currently-SELECTed logical db —
/// the new index is bound to it. Index NAMES stay globally unique per
/// shard (the underlying map is still keyed by name only): creating a
/// name that already exists in ANY db — including the same db — errors
/// with "Index already exists", exactly as it did before WS5a. An index's
/// db binding is fixed at creation and is not itself namespaced; this is
/// the documented WS5a design decision (see
/// `.planning/v0.6.0-release/WS5A-NOTES.md` §2) traded for a minimal,
/// non-invasive change over a composite `(db, name)` key.
pub fn ft_create(
    store: &mut VectorStore,
    text_store: &mut crate::text::store::TextStore,
    args: &[Frame],
    db_index: u8,
) -> Frame {
    // Relaxed: TEXT-only indexes need fewer args (e.g., FT.CREATE idx ON HASH PREFIX 1 doc: SCHEMA title TEXT = 9 args)
    if args.len() < 8 {
        return Frame::Error(Bytes::from_static(
            b"ERR wrong number of arguments for 'FT.CREATE' command",
        ));
    }

    let index_name = match extract_bulk(&args[0]) {
        Some(b) => b,
        None => return Frame::Error(Bytes::from_static(b"ERR invalid index name")),
    };

    // Parse ON HASH | JSON
    let on_json = matches_keyword(&args[2], b"JSON");
    if !matches_keyword(&args[1], b"ON") || !(on_json || matches_keyword(&args[2], b"HASH")) {
        return Frame::Error(Bytes::from_static(b"ERR expected ON HASH or ON JSON"));
    }
    #[cfg(not(feature = "text-index"))]
    if on_json {
        return Frame::Error(Bytes::from_static(
            b"ERR ON JSON requires the text-index feature",
        ));
    }

    // Parse PREFIX count prefix...
    let mut pos = 3;
    let mut prefixes = Vec::new();
    if pos < args.len() && matches_keyword(&args[pos], b"PREFIX") {
        pos += 1;
        let count = match parse_u32(&args[pos]) {
            Some(n) => n as usize,
            None => return Frame::Error(Bytes::from_static(b"ERR invalid PREFIX count")),
        };
        pos += 1;
        for _ in 0..count {
            if pos >= args.len() {
                return Frame::Error(Bytes::from_static(b"ERR not enough PREFIX values"));
            }
            if let Some(p) = extract_bulk(&args[pos]) {
                prefixes.push(p);
            }
            pos += 1;
        }
    }

    // An index without PREFIX covers every document. For hashes an empty list
    // has long meant that to text fields only, and no key to vector fields.
    if on_json && prefixes.is_empty() {
        prefixes.push(Bytes::new());
    }

    // Parse optional BM25 parameters before SCHEMA keyword
    let mut bm25_k1: f32 = 1.2;
    let mut bm25_b: f32 = 0.75;
    let mut no_stop_words = false;
    while pos < args.len() && !matches_keyword(&args[pos], b"SCHEMA") {
        if matches_keyword(&args[pos], b"BM25_K1") {
            pos += 1;
            if pos >= args.len() {
                return Frame::Error(Bytes::from_static(b"ERR BM25_K1 requires a value"));
            }
            bm25_k1 = match extract_bulk(&args[pos]).and_then(|b| {
                std::str::from_utf8(&b)
                    .ok()
                    .and_then(|s| s.parse::<f32>().ok())
            }) {
                Some(v) if v >= 0.0 => v,
                _ => return Frame::Error(Bytes::from_static(b"ERR invalid BM25_K1 value")),
            };
            pos += 1;
        } else if matches_keyword(&args[pos], b"BM25_B") {
            pos += 1;
            if pos >= args.len() {
                return Frame::Error(Bytes::from_static(b"ERR BM25_B requires a value"));
            }
            bm25_b = match extract_bulk(&args[pos]).and_then(|b| {
                std::str::from_utf8(&b)
                    .ok()
                    .and_then(|s| s.parse::<f32>().ok())
            }) {
                Some(v) if (0.0..=1.0).contains(&v) => v,
                _ => {
                    return Frame::Error(Bytes::from_static(
                        b"ERR invalid BM25_B value (must be 0.0-1.0)",
                    ));
                }
            };
            pos += 1;
        } else if matches_keyword(&args[pos], b"SCORE") {
            // RediSearch's default document score. RedisVL and everything on
            // top of it always send `SCORE 1.0`. 1.0 is the neutral value and
            // is what moon's ranking already does; any other value would have
            // to scale every relevance score, so it is refused, not ignored.
            pos += 1;
            let score = args
                .get(pos)
                .and_then(extract_bulk)
                .and_then(|b| std::str::from_utf8(&b).ok()?.parse::<f64>().ok());
            match score {
                Some(1.0) => pos += 1,
                Some(s) if (0.0..=1.0).contains(&s) => {
                    return Frame::Error(Bytes::from_static(
                        b"ERR SCORE other than 1.0 is not supported",
                    ));
                }
                _ => return Frame::Error(Bytes::from_static(b"ERR invalid SCORE value")),
            }
        } else if matches_keyword(&args[pos], b"STOPWORDS") {
            // The list itself is fixed; leaving it out altogether is what
            // clients ask for when they match identifiers.
            match args.get(pos + 1).and_then(parse_u32) {
                Some(0) => {
                    no_stop_words = true;
                    pos += 2;
                }
                Some(_) => {
                    return Frame::Error(Bytes::from_static(
                        b"ERR STOPWORDS other than 0 is not supported",
                    ));
                }
                None => {
                    return Frame::Error(Bytes::from_static(b"ERR invalid STOPWORDS count"));
                }
            }
        } else {
            break;
        }
    }

    // Parse SCHEMA — supports VECTOR, SPARSE, and TEXT field definitions
    if pos >= args.len() || !matches_keyword(&args[pos], b"SCHEMA") {
        return Frame::Error(Bytes::from_static(b"ERR expected SCHEMA"));
    }
    pos += 1;

    let mut vector_fields: Vec<VectorFieldMeta> = Vec::new();
    let mut sparse_field_defs: Vec<(Bytes, u32)> = Vec::new();
    let mut text_field_defs: Vec<crate::text::types::TextFieldDef> = Vec::new();
    #[cfg(feature = "text-index")]
    let mut tag_field_defs: Vec<crate::text::types::TagFieldDef> = Vec::new();
    #[cfg(feature = "text-index")]
    let mut numeric_field_defs: Vec<crate::text::types::NumericFieldDef> = Vec::new();
    // Index-level HNSW params from the first field (backward compat)
    let mut first_hnsw_m: u32 = 16;
    let mut first_hnsw_ef_construction: u32 = 200;
    let mut first_hnsw_ef_runtime: u32 = 0;
    let mut first_compact_threshold: u32 = 0;
    // Merge mode and keep_raw for immutable segment consolidation (P2).
    let mut first_merge_mode = crate::vector::segment::compaction::MergeMode::GraphUnion;
    let mut first_keep_raw: bool = false;

    #[cfg_attr(not(feature = "text-index"), allow(unused_mut, unused_variables))]
    let mut field_order: Vec<Bytes> = Vec::new();
    let mut json_sources: Vec<(Bytes, Bytes)> = Vec::new();
    // Loop: parse one or more field definitions until args exhausted
    while pos < args.len() {
        let source = match extract_bulk(&args[pos]) {
            Some(b) => b,
            None => return Frame::Error(Bytes::from_static(b"ERR invalid field name")),
        };
        pos += 1;
        // `<path> AS <alias>`: past this point a JSON field goes by its alias.
        let mut field_name = source.clone();
        if on_json {
            if args.get(pos).is_some_and(|a| matches_keyword(a, b"AS")) {
                field_name = match args.get(pos + 1).and_then(extract_bulk) {
                    Some(b) => b,
                    None => return Frame::Error(Bytes::from_static(b"ERR AS requires a name")),
                };
                pos += 2;
            }
            if json_sources.iter().any(|(name, _)| *name == field_name) {
                return Frame::Error(Bytes::from_static(b"ERR duplicate field in SCHEMA"));
            }
            json_sources.push((field_name.clone(), source));
        }
        field_order.push(field_name.clone());

        // Check for SPARSE field type
        if pos < args.len() && matches_keyword(&args[pos], b"SPARSE") {
            if on_json {
                return Frame::Error(Bytes::from_static(b"ERR SPARSE fields require ON HASH"));
            }
            pos += 1;
            // Parse optional DIM parameter for sparse field
            let mut sparse_dim: u32 = 30000; // default SPLADE vocab size
            if pos + 1 < args.len() && matches_keyword(&args[pos], b"DIM") {
                pos += 1;
                sparse_dim = match parse_u32(&args[pos]) {
                    Some(d) if d > 0 => d,
                    _ => {
                        return Frame::Error(Bytes::from_static(b"ERR invalid SPARSE DIM value"));
                    }
                };
                pos += 1;
            }
            // Store sparse field info for post-create wiring
            // We'll wire it up after the index is created
            sparse_field_defs.push((field_name, sparse_dim));
            continue;
        }

        // Check for TEXT field type (must come before VECTOR check)
        if pos < args.len() && matches_keyword(&args[pos], b"TEXT") {
            pos += 1;
            let mut weight: f64 = 1.0;
            let mut nostem = false;
            let mut sortable = false;
            let mut noindex = false;

            // Parse optional TEXT modifiers: WEIGHT <val>, NOSTEM, SORTABLE, NOINDEX
            while pos < args.len() {
                if matches_keyword(&args[pos], b"WEIGHT") {
                    pos += 1;
                    if pos >= args.len() {
                        return Frame::Error(Bytes::from_static(b"ERR WEIGHT requires a value"));
                    }
                    weight = match extract_bulk(&args[pos]).and_then(|b| {
                        std::str::from_utf8(&b)
                            .ok()
                            .and_then(|s| s.parse::<f64>().ok())
                    }) {
                        Some(w) if w > 0.0 => w,
                        _ => {
                            return Frame::Error(Bytes::from_static(b"ERR invalid WEIGHT value"));
                        }
                    };
                    pos += 1;
                } else if matches_keyword(&args[pos], b"NOSTEM") {
                    nostem = true;
                    pos += 1;
                } else if matches_keyword(&args[pos], b"SORTABLE") {
                    sortable = true;
                    pos += 1;
                } else if matches_keyword(&args[pos], b"NOINDEX") {
                    noindex = true;
                    pos += 1;
                } else {
                    break; // Next token is a new field name
                }
            }

            text_field_defs.push(crate::text::types::TextFieldDef {
                field_name,
                weight,
                nostem,
                sortable,
                noindex,
            });
            continue;
        }

        // Check for TAG field type (Plan 152-06). Must come before the VECTOR catch-all.
        #[cfg(feature = "text-index")]
        if pos < args.len() && matches_keyword(&args[pos], b"TAG") {
            pos += 1;
            let mut separator: u8 = if on_json {
                crate::json::schema::NO_SEPARATOR
            } else {
                b','
            };
            let mut case_sensitive = false;
            let mut sortable = false;
            let mut noindex = false;
            while pos < args.len() {
                if matches_keyword(&args[pos], b"SEPARATOR") {
                    pos += 1;
                    if pos >= args.len() {
                        return Frame::Error(Bytes::from_static(b"ERR SEPARATOR requires a value"));
                    }
                    let sep_bytes = match extract_bulk(&args[pos]) {
                        Some(b) => b,
                        None => {
                            return Frame::Error(Bytes::from_static(
                                b"ERR invalid SEPARATOR value",
                            ));
                        }
                    };
                    if sep_bytes.len() != 1 {
                        return Frame::Error(Bytes::from_static(
                            b"ERR SEPARATOR must be a single byte",
                        ));
                    }
                    separator = sep_bytes[0];
                    pos += 1;
                } else if matches_keyword(&args[pos], b"CASESENSITIVE") {
                    case_sensitive = true;
                    pos += 1;
                } else if matches_keyword(&args[pos], b"SORTABLE") {
                    sortable = true;
                    pos += 1;
                } else if matches_keyword(&args[pos], b"NOINDEX") {
                    noindex = true;
                    pos += 1;
                } else {
                    break; // next token begins a new field
                }
            }
            tag_field_defs.push(crate::text::types::TagFieldDef {
                field_name,
                separator,
                case_sensitive,
                sortable,
                noindex,
            });
            continue;
        }

        // Check for NUMERIC field type (Plan 152-07). Must come before the VECTOR catch-all.
        #[cfg(feature = "text-index")]
        if pos < args.len() && matches_keyword(&args[pos], b"NUMERIC") {
            pos += 1;
            let mut sortable = false;
            let mut noindex = false;
            while pos < args.len() {
                if matches_keyword(&args[pos], b"SORTABLE") {
                    sortable = true;
                    pos += 1;
                } else if matches_keyword(&args[pos], b"NOINDEX") {
                    noindex = true;
                    pos += 1;
                } else {
                    break; // next token begins a new field
                }
            }
            numeric_field_defs.push(crate::text::types::NumericFieldDef {
                field_name,
                sortable,
                noindex,
            });
            continue;
        }

        if pos >= args.len() || !matches_keyword(&args[pos], b"VECTOR") {
            return Frame::Error(Bytes::from_static(
                b"ERR expected VECTOR, SPARSE, TEXT, TAG, or NUMERIC after field name",
            ));
        }
        pos += 1;

        match parse_vector_field_params(args, &mut pos) {
            Ok(parsed) => {
                // Validate DIM
                let dim = match parsed.dimension {
                    Some(d) if d > 0 && d <= 65536 => d,
                    Some(_) => {
                        return Frame::Error(Bytes::from_static(
                            b"ERR DIM must be between 1 and 65536",
                        ));
                    }
                    None => {
                        return Frame::Error(Bytes::from_static(
                            b"ERR DIM is required and must be > 0",
                        ));
                    }
                };

                // Check for duplicate field names (case-insensitive)
                if vector_fields
                    .iter()
                    .any(|f| f.field_name.eq_ignore_ascii_case(&field_name))
                {
                    return Frame::Error(Bytes::from_static(
                        b"ERR duplicate VECTOR field name in SCHEMA",
                    ));
                }

                // Capture index-level HNSW params from the first field
                if vector_fields.is_empty() {
                    first_hnsw_m = parsed.hnsw_m;
                    first_hnsw_ef_construction = parsed.hnsw_ef_construction;
                    first_hnsw_ef_runtime = parsed.hnsw_ef_runtime;
                    first_compact_threshold = parsed.compact_threshold;
                    first_merge_mode = parsed.merge_mode;
                    first_keep_raw = parsed.keep_raw;
                }

                vector_fields.push(VectorFieldMeta {
                    field_name,
                    dimension: dim,
                    padded_dimension: crate::vector::turbo_quant::encoder::padded_dimension(dim),
                    metric: parsed.metric,
                    quantization: parsed.quantization,
                    build_mode: parsed.build_mode,
                    flat: parsed.flat,
                });

                if vector_fields.len() > MAX_VECTOR_FIELDS {
                    return Frame::Error(Bytes::from_static(b"ERR too many VECTOR fields (max 8)"));
                }
            }
            Err(frame) => return frame,
        }
    }

    #[cfg(feature = "text-index")]
    let no_tag_or_numeric_fields = tag_field_defs.is_empty() && numeric_field_defs.is_empty();
    #[cfg(not(feature = "text-index"))]
    let no_tag_or_numeric_fields = true;

    if vector_fields.is_empty()
        && sparse_field_defs.is_empty()
        && text_field_defs.is_empty()
        && no_tag_or_numeric_fields
    {
        return Frame::Error(Bytes::from_static(
            b"ERR at least one VECTOR, SPARSE, TEXT, TAG, or NUMERIC field is required in SCHEMA",
        ));
    }

    #[cfg(feature = "text-index")]
    let json = if on_json {
        match json_schema(
            json_sources,
            &tag_field_defs,
            &numeric_field_defs,
            &vector_fields,
        ) {
            Ok(schema) => Some(std::sync::Arc::new(schema)),
            Err(e) => return e,
        }
    } else {
        None
    };
    #[cfg(not(feature = "text-index"))]
    let _ = (json_sources, no_stop_words);

    // TEXT / TAG / NUMERIC-only index (no VECTOR, no SPARSE): create TextIndex without VectorIndex.
    // Plan 152-06 extended this branch for TAG-only; Plan 152-07 extends it for NUMERIC-only /
    // mixed TAG+NUMERIC / TEXT+NUMERIC schemas.
    #[cfg(feature = "text-index")]
    let has_inverted_schema =
        !text_field_defs.is_empty() || !tag_field_defs.is_empty() || !numeric_field_defs.is_empty();
    #[cfg(not(feature = "text-index"))]
    let has_inverted_schema = !text_field_defs.is_empty();

    if vector_fields.is_empty() && has_inverted_schema {
        #[cfg(feature = "text-index")]
        {
            let bm25_config = crate::text::types::BM25Config {
                k1: bm25_k1,
                b: bm25_b,
            };
            let mut text_index = crate::text::store::TextIndex::new_with_schema(
                index_name.clone(),
                prefixes,
                text_field_defs,
                tag_field_defs.clone(),
                numeric_field_defs.clone(),
                bm25_config,
            );
            text_index.db_index = db_index;
            text_index.field_order = field_order;
            text_index.json = json;
            text_index.set_no_stop_words(no_stop_words);
            let created = index_name.clone();
            if let Err(e) = text_store.create_index(index_name, text_index) {
                let mut buf = Vec::with_capacity(4 + e.len());
                buf.extend_from_slice(b"ERR ");
                buf.extend_from_slice(e.as_bytes());
                return Frame::Error(Bytes::from(buf));
            }
            crate::shard::index_backfill::request(&created, db_index);
            return Frame::SimpleString(Bytes::from_static(b"OK"));
        }
        #[cfg(not(feature = "text-index"))]
        {
            let _ = (
                text_store,
                text_field_defs,
                bm25_k1,
                bm25_b,
                prefixes,
                index_name,
            );
            return Frame::Error(Bytes::from_static(
                b"ERR TEXT fields require the text-index feature",
            ));
        }
    }

    // If only SPARSE fields (no VECTOR and no TEXT), we still need a VECTOR field
    if vector_fields.is_empty() {
        return Frame::Error(Bytes::from_static(
            b"ERR at least one VECTOR field is required in SCHEMA (SPARSE fields are supplementary)",
        ));
    }

    // Build schema_fields for mixed-type indexes (TEXT + VECTOR)
    let mut schema_fields = Vec::new();
    for vf in &vector_fields {
        schema_fields.push(crate::vector::store::FieldType::Vector(vf.clone()));
    }
    for tf in &text_field_defs {
        schema_fields.push(crate::vector::store::FieldType::Text {
            field_name: tf.field_name.clone(),
            weight: tf.weight,
            nostem: tf.nostem,
            sortable: tf.sortable,
            noindex: tf.noindex,
        });
    }
    // moon#1194: TAG / NUMERIC declarations too, so schema-aware payload
    // indexing knows every declared field (persisted in index_persist v6).
    #[cfg(feature = "text-index")]
    {
        for tf in &tag_field_defs {
            schema_fields.push(crate::vector::store::FieldType::Tag {
                field_name: tf.field_name.clone(),
            });
        }
        for nf in &numeric_field_defs {
            schema_fields.push(crate::vector::store::FieldType::Numeric {
                field_name: nf.field_name.clone(),
            });
        }
    }

    // Server-wide starting values for the tuning knobs
    // (--vector-ef-runtime / --vector-rerank-mult / --vector-exact-beam).
    // An explicit EF_RUNTIME in FT.CREATE wins over the server default;
    // RERANK_MULT / EXACT_BEAM have no FT.CREATE syntax, so they always
    // start at the server default and are tuned per index via FT.CONFIG.
    let create_defaults = crate::vector::store::vector_create_defaults();
    let effective_ef_runtime = if first_hnsw_ef_runtime == 0 {
        create_defaults.ef_runtime
    } else {
        first_hnsw_ef_runtime
    };

    // Build IndexMeta from the first (default) field for backward compatibility
    let default_field = &vector_fields[0];
    let first_is_flat = default_field.flat;
    let meta = IndexMeta {
        name: index_name,
        dimension: default_field.dimension,
        padded_dimension: default_field.padded_dimension,
        metric: default_field.metric,
        hnsw_m: first_hnsw_m,
        hnsw_ef_construction: first_hnsw_ef_construction,
        hnsw_ef_runtime: effective_ef_runtime,
        compact_threshold: first_compact_threshold,
        source_field: default_field.field_name.clone(),
        key_prefixes: prefixes.clone(),
        quantization: default_field.quantization,
        build_mode: default_field.build_mode,
        vector_fields,
        schema_fields,
        merge_mode: first_merge_mode,
        keep_raw: first_keep_raw,
        db_index,
        // FLAT promises an exact search: re-score as deep as the knob goes.
        rerank_mult: if first_is_flat {
            FLAT_RERANK_MULT
        } else {
            create_defaults.rerank_mult
        },
        exact_beam: create_defaults.exact_beam,
    };

    let index_name_clone = meta.name.clone();
    // A name taken by a text-only index: neither half may be created.
    if text_store.get_index(&index_name_clone).is_some() {
        return Frame::Error(Bytes::from_static(b"ERR Index already exists"));
    }
    match store.create_index(meta) {
        Ok(()) => {
            // Wire up sparse field stores after index creation
            if !sparse_field_defs.is_empty() {
                if let Some(idx) = store.get_index_mut(index_name_clone.as_ref()) {
                    for (field_name, max_dim) in sparse_field_defs {
                        idx.sparse_stores.insert(
                            field_name,
                            crate::vector::sparse::store::SparseStore::new(max_dim),
                        );
                    }
                }
            }
            // Create TextIndex for mixed TEXT+VECTOR / TAG+VECTOR / NUMERIC+VECTOR indexes
            // (Plan 152-06 allows TAG fields to coexist with VECTOR; Plan 152-07 extends
            // this to NUMERIC fields).
            #[cfg(feature = "text-index")]
            if !text_field_defs.is_empty()
                || !tag_field_defs.is_empty()
                || !numeric_field_defs.is_empty()
                || json.is_some()
            {
                let bm25_config = crate::text::types::BM25Config {
                    k1: bm25_k1,
                    b: bm25_b,
                };
                let mut text_index = crate::text::store::TextIndex::new_with_schema(
                    index_name_clone.clone(),
                    prefixes,
                    text_field_defs,
                    tag_field_defs,
                    numeric_field_defs,
                    bm25_config,
                );
                text_index.db_index = db_index;
                text_index.field_order = field_order;
                text_index.json = json;
                text_index.set_no_stop_words(no_stop_words);
                if let Err(e) = text_store.create_index(index_name_clone.clone(), text_index) {
                    // Log but don't fail — vector index already created
                    tracing::warn!("Failed to create text index: {}", e);
                }
            }
            crate::vector::metrics::increment_indexes();
            crate::shard::index_backfill::request(&index_name_clone, db_index);
            Frame::SimpleString(Bytes::from_static(b"OK"))
        }
        Err(msg) => {
            let mut buf = Vec::with_capacity(4 + msg.len());
            buf.extend_from_slice(b"ERR ");
            buf.extend_from_slice(msg.as_bytes());
            Frame::Error(Bytes::from(buf))
        }
    }
}

/// The schema that reads `sources`, `(name, path)` in declared order, each as
/// what its field was declared.
#[cfg(feature = "text-index")]
fn json_schema(
    sources: Vec<(Bytes, Bytes)>,
    tags: &[crate::text::types::TagFieldDef],
    numerics: &[crate::text::types::NumericFieldDef],
    vectors: &[VectorFieldMeta],
) -> Result<crate::json::schema::JsonSchema, Frame> {
    use crate::json::schema::{FieldKind, JsonField, JsonSchema};
    let mut fields = Vec::with_capacity(sources.len());
    for (name, source) in sources {
        let kind = if let Some(t) = tags.iter().find(|t| t.field_name == name) {
            FieldKind::Tag {
                separator: t.separator,
            }
        } else if numerics.iter().any(|n| n.field_name == name) {
            FieldKind::Numeric
        } else if let Some(v) = vectors.iter().find(|v| v.field_name == name) {
            FieldKind::Vector { dim: v.dimension }
        } else {
            FieldKind::Text
        };
        let shown = source.clone();
        let field = JsonField::new(name, source, kind).ok_or_else(|| {
            let mut msg = b"ERR invalid JSON path: ".to_vec();
            msg.extend_from_slice(&shown);
            Frame::Error(Bytes::from(msg))
        })?;
        fields.push(field);
    }
    Ok(JsonSchema { fields })
}

/// How many vectors a `FLAT` field holds in the linear-scan segment before its
/// first graph build, unless FT.CREATE says otherwise (`COMPACT_THRESHOLD`).
const FLAT_COMPACT_THRESHOLD: u32 = 10_000;

/// `RERANK_MULT` of a `FLAT` field: the largest FT.CONFIG accepts.
const FLAT_RERANK_MULT: u32 = 64;

/// Parsed VECTOR field parameters from HNSW num_params [key value ...].
struct ParsedVectorField {
    /// Declared `FLAT` rather than `HNSW`.
    flat: bool,
    dimension: Option<u32>,
    metric: DistanceMetric,
    hnsw_m: u32,
    hnsw_ef_construction: u32,
    hnsw_ef_runtime: u32,
    compact_threshold: u32,
    quantization: QuantizationConfig,
    build_mode: crate::vector::turbo_quant::collection::BuildMode,
    /// Merge mode for immutable segment consolidation (P2).
    merge_mode: crate::vector::segment::compaction::MergeMode,
    /// Retain raw f32 vectors for lossless re-quantization on merge (P2).
    keep_raw: bool,
}

/// Parse VECTOR field params: HNSW num_params [TYPE FLOAT32] [DIM n] [DISTANCE_METRIC ...]
/// Advances `pos` past all consumed args. Returns parsed params or error Frame.
fn parse_vector_field_params(args: &[Frame], pos: &mut usize) -> Result<ParsedVectorField, Frame> {
    // FLAT is accepted and served by the same engine: the mutable segment is a
    // linear scan, and a FLAT field stays in it up to `FLAT_COMPACT_THRESHOLD`
    // vectors before the first graph is built.
    let flat = *pos < args.len() && matches_keyword(&args[*pos], b"FLAT");
    if *pos >= args.len() || !(flat || matches_keyword(&args[*pos], b"HNSW")) {
        return Err(Frame::Error(Bytes::from_static(
            b"ERR expected HNSW or FLAT algorithm",
        )));
    }
    *pos += 1;

    // moon#681: `... VECTOR HNSW` with nothing after it left `*pos` at
    // `args.len()`, and the read below indexed one past the end. That panic
    // ran on a shard thread, which moon escalates to a process abort -- so a
    // single truncated line from any client took the whole server down. The
    // parameter loop further down already guards both ends
    // (`*pos + 1 < args.len()`); this read was the one that did not.
    //
    // The error is the same one an unparseable count gets, so the two ways of
    // failing to supply a count read identically to a client. There is no
    // redis oracle to match: the `redis-server` this was checked against has
    // no query engine, so `FT.CREATE` is `unknown command` there.
    if *pos >= args.len() {
        return Err(Frame::Error(Bytes::from_static(b"ERR invalid param count")));
    }

    let num_params = match parse_u32(&args[*pos]) {
        Some(n) => n as usize,
        None => {
            return Err(Frame::Error(Bytes::from_static(b"ERR invalid param count")));
        }
    };
    *pos += 1;

    let mut dimension: Option<u32> = None;
    let mut metric = DistanceMetric::L2;
    let mut hnsw_m: u32 = 16;
    let mut hnsw_ef_construction: u32 = 200;
    let mut hnsw_ef_runtime: u32 = 0;
    let mut compact_threshold: u32 = if flat { FLAT_COMPACT_THRESHOLD } else { 0 };
    let mut quantization = QuantizationConfig::TurboQuant4;
    let mut quantization_explicit = false;
    let mut build_mode = crate::vector::turbo_quant::collection::BuildMode::Light;
    let mut merge_mode = crate::vector::segment::compaction::MergeMode::GraphUnion;
    let mut keep_raw = false;

    let param_end = *pos + num_params;
    while *pos + 1 < param_end && *pos + 1 < args.len() {
        let key = match extract_bulk(&args[*pos]) {
            Some(b) => b,
            None => {
                *pos += 2;
                continue;
            }
        };
        *pos += 1;

        if key.eq_ignore_ascii_case(b"TYPE") {
            if !matches_keyword(&args[*pos], b"FLOAT32") {
                return Err(Frame::Error(Bytes::from_static(
                    b"ERR only FLOAT32 type supported",
                )));
            }
            *pos += 1;
        } else if key.eq_ignore_ascii_case(b"DIM") {
            dimension = parse_u32(&args[*pos]);
            if dimension.is_none() {
                return Err(Frame::Error(Bytes::from_static(b"ERR invalid DIM value")));
            }
            *pos += 1;
        } else if key.eq_ignore_ascii_case(b"DISTANCE_METRIC") {
            let val = match extract_bulk(&args[*pos]) {
                Some(v) => v,
                None => {
                    return Err(Frame::Error(Bytes::from_static(
                        b"ERR invalid DISTANCE_METRIC",
                    )));
                }
            };
            metric = if val.eq_ignore_ascii_case(b"L2") {
                DistanceMetric::L2
            } else if val.eq_ignore_ascii_case(b"COSINE") {
                DistanceMetric::Cosine
            } else if val.eq_ignore_ascii_case(b"IP") {
                DistanceMetric::InnerProduct
            } else {
                return Err(Frame::Error(Bytes::from_static(
                    b"ERR unsupported DISTANCE_METRIC",
                )));
            };
            *pos += 1;
        } else if key.eq_ignore_ascii_case(b"M") {
            hnsw_m = match parse_u32(&args[*pos]) {
                Some(n) => n,
                None => return Err(Frame::Error(Bytes::from_static(b"ERR invalid M value"))),
            };
            *pos += 1;
        } else if key.eq_ignore_ascii_case(b"EF_CONSTRUCTION") {
            hnsw_ef_construction = match parse_u32(&args[*pos]) {
                Some(n) => n,
                None => {
                    return Err(Frame::Error(Bytes::from_static(
                        b"ERR invalid EF_CONSTRUCTION value",
                    )));
                }
            };
            *pos += 1;
        } else if key.eq_ignore_ascii_case(b"EF_RUNTIME") {
            hnsw_ef_runtime = match parse_u32(&args[*pos]) {
                Some(n) if n >= 10 && n <= 4096 => n,
                Some(_) => {
                    return Err(Frame::Error(Bytes::from_static(
                        b"ERR EF_RUNTIME must be 10-4096",
                    )));
                }
                None => {
                    return Err(Frame::Error(Bytes::from_static(
                        b"ERR invalid EF_RUNTIME value",
                    )));
                }
            };
            *pos += 1;
        } else if key.eq_ignore_ascii_case(b"COMPACT_THRESHOLD") {
            compact_threshold = match parse_u32(&args[*pos]) {
                Some(n) if n >= 100 && n <= 100000 => n,
                Some(_) => {
                    return Err(Frame::Error(Bytes::from_static(
                        b"ERR COMPACT_THRESHOLD must be 100-100000",
                    )));
                }
                None => {
                    return Err(Frame::Error(Bytes::from_static(
                        b"ERR invalid COMPACT_THRESHOLD value",
                    )));
                }
            };
            *pos += 1;
        } else if key.eq_ignore_ascii_case(b"BUILD_MODE") {
            let val = match extract_bulk(&args[*pos]) {
                Some(v) => v,
                None => {
                    return Err(Frame::Error(Bytes::from_static(
                        b"ERR invalid BUILD_MODE value",
                    )));
                }
            };
            build_mode = if val.eq_ignore_ascii_case(b"LIGHT") {
                crate::vector::turbo_quant::collection::BuildMode::Light
            } else if val.eq_ignore_ascii_case(b"EXACT") {
                crate::vector::turbo_quant::collection::BuildMode::Exact
            } else {
                return Err(Frame::Error(Bytes::from_static(
                    b"ERR BUILD_MODE must be LIGHT or EXACT",
                )));
            };
            *pos += 1;
        } else if key.eq_ignore_ascii_case(b"QUANTIZATION") {
            let val = match extract_bulk(&args[*pos]) {
                Some(v) => v,
                None => {
                    return Err(Frame::Error(Bytes::from_static(
                        b"ERR invalid QUANTIZATION value",
                    )));
                }
            };
            quantization_explicit = true;
            quantization = if val.eq_ignore_ascii_case(b"TQ1") {
                QuantizationConfig::TurboQuant1
            } else if val.eq_ignore_ascii_case(b"TQ2") {
                QuantizationConfig::TurboQuant2
            } else if val.eq_ignore_ascii_case(b"TQ3") {
                QuantizationConfig::TurboQuant3
            } else if val.eq_ignore_ascii_case(b"TQ4") {
                QuantizationConfig::TurboQuant4
            } else if val.eq_ignore_ascii_case(b"TQ4A2") {
                QuantizationConfig::TurboQuant4A2
            } else if val.eq_ignore_ascii_case(b"SQ8") {
                QuantizationConfig::Sq8
            } else {
                return Err(Frame::Error(Bytes::from_static(
                    b"ERR unsupported QUANTIZATION (use TQ1, TQ2, TQ3, TQ4, TQ4A2, or SQ8)",
                )));
            };
            *pos += 1;
        } else if key.eq_ignore_ascii_case(b"MERGE_MODE") {
            let val = match extract_bulk(&args[*pos]) {
                Some(v) => v,
                None => {
                    return Err(Frame::Error(Bytes::from_static(
                        b"ERR invalid MERGE_MODE value",
                    )));
                }
            };
            merge_mode = match crate::vector::segment::compaction::MergeMode::from_bytes(&val) {
                Some(m) => m,
                None => {
                    return Err(Frame::Error(Bytes::from_static(
                        b"ERR MERGE_MODE must be GRAPH_UNION, KEEP_RAW, or NONE",
                    )));
                }
            };
            // VEC-7: KEEP_RAW is an unimplemented stub — merge_immutable falls
            // back to graph-union with only a tracing::warn, so accepting it
            // would promise a recall guarantee the engine does not deliver.
            // Reject fail-loud until the raw-f32 sidecar (P2.5) lands.
            if merge_mode == crate::vector::segment::compaction::MergeMode::KeepRaw {
                return Err(Frame::Error(Bytes::from_static(
                    b"ERR MERGE_MODE KEEP_RAW is not implemented yet (raw-vector sidecar pending); use GRAPH_UNION or NONE",
                )));
            }
            *pos += 1;
        } else if key.eq_ignore_ascii_case(b"KEEP_RAW") {
            let val = match extract_bulk(&args[*pos]) {
                Some(v) => v,
                None => {
                    return Err(Frame::Error(Bytes::from_static(
                        b"ERR invalid KEEP_RAW value",
                    )));
                }
            };
            keep_raw = val.eq_ignore_ascii_case(b"ON") || val.eq_ignore_ascii_case(b"TRUE");
            *pos += 1;
        } else {
            *pos += 1; // skip unknown param value
        }
    }

    // TQ's ADC distance estimator is norm-scaled and assumes unit-sphere
    // metrics (COSINE / IP). On unnormalized L2 data it collapses (recall
    // < 0.01 measured on gist-960). The out-of-the-box combination of the
    // L2 default metric + TQ4 default quantization must not be that trap:
    // when the user did not explicitly pick a quantizer, L2 indexes default
    // to SQ8 (per-vector affine quant, metric-faithful on raw L2). An
    // explicit TQ choice is honored — the data may be unit-normalized, where
    // L2 is monotonic with cosine — but warns.
    if metric == DistanceMetric::L2 {
        if !quantization_explicit {
            quantization = QuantizationConfig::Sq8;
        } else if quantization != QuantizationConfig::Sq8 {
            tracing::warn!(
                "FT.CREATE: TQ quantization with DISTANCE_METRIC L2 uses the \
                 norm-corrected ADC estimator; SQ8 generally gives higher \
                 recall for raw-L2 workloads"
            );
        }
    }

    Ok(ParsedVectorField {
        flat,
        dimension,
        metric,
        hnsw_m,
        hnsw_ef_construction,
        hnsw_ef_runtime,
        compact_threshold,
        quantization,
        build_mode,
        merge_mode,
        keep_raw,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bulk(s: &[u8]) -> Frame {
        Frame::BulkString(Bytes::copy_from_slice(s))
    }

    fn err_text(f: &Frame) -> String {
        match f {
            Frame::Error(b) => String::from_utf8_lossy(b).into_owned(),
            other => panic!("expected an error frame, got {other:?}"),
        }
    }

    /// moon#681: `FT.CREATE idx ... SCHEMA v VECTOR HNSW` with nothing after
    /// the algorithm keyword used to index one past the end and panic. The
    /// panic was on a shard thread, and moon escalates a shard panic to a
    /// process abort -- so a single short line from any client took the whole
    /// server down, every database and every other connection with it.
    ///
    /// Before the fix this test does not fail an assertion, it *panics*, which
    /// is the point: the parser must return an error frame for a truncated
    /// argument list, never index past the end.
    #[test]
    fn truncated_after_the_algorithm_keyword_errors_instead_of_panicking() {
        let args = vec![bulk(b"HNSW")];
        let mut pos = 0usize;
        let Err(err) = parse_vector_field_params(&args, &mut pos) else {
            panic!("a truncated VECTOR clause must not parse");
        };
        assert_eq!(err_text(&err), "ERR invalid param count");
    }

    /// The neighbouring truncations were already safe -- the parameter loop
    /// guards `*pos + 1 < args.len()` before every value read -- and this
    /// pins that, so a future edit to the loop condition cannot quietly
    /// reopen the same hole one keyword further in.
    #[test]
    fn truncations_inside_the_param_list_are_already_bounded() {
        for tail in [
            vec![bulk(b"HNSW"), bulk(b"6"), bulk(b"TYPE")],
            vec![
                bulk(b"HNSW"),
                bulk(b"6"),
                bulk(b"TYPE"),
                bulk(b"FLOAT32"),
                bulk(b"DIM"),
            ],
            vec![bulk(b"HNSW"), bulk(b"6"), bulk(b"DISTANCE_METRIC")],
            vec![bulk(b"HNSW"), bulk(b"6"), bulk(b"M")],
            vec![bulk(b"HNSW"), bulk(b"6"), bulk(b"EF_CONSTRUCTION")],
            vec![bulk(b"HNSW"), bulk(b"6"), bulk(b"EF_RUNTIME")],
            vec![bulk(b"HNSW"), bulk(b"6"), bulk(b"COMPACT_THRESHOLD")],
        ] {
            let mut pos = 0usize;
            // Either outcome is fine; not panicking is the assertion.
            let _ = parse_vector_field_params(&tail, &mut pos);
        }
    }

    /// A non-numeric count still reports the count, not something further on.
    #[test]
    fn a_non_numeric_param_count_is_reported_as_such() {
        let args = vec![bulk(b"HNSW"), bulk(b"notanint")];
        let mut pos = 0usize;
        let Err(err) = parse_vector_field_params(&args, &mut pos) else {
            panic!("a non-numeric param count must not parse");
        };
        assert_eq!(err_text(&err), "ERR invalid param count");
    }

    /// The pre-existing guard above the fix: a missing/incorrect algorithm
    /// keyword keeps its own distinct message, so the two failures stay
    /// distinguishable to a client.
    #[test]
    fn a_wrong_algorithm_keyword_keeps_its_own_message() {
        let args = vec![bulk(b"SVS-VAMANA"), bulk(b"6")];
        let mut pos = 0usize;
        let Err(err) = parse_vector_field_params(&args, &mut pos) else {
            panic!("SVS-VAMANA is not implemented");
        };
        assert_eq!(err_text(&err), "ERR expected HNSW or FLAT algorithm");

        let empty: Vec<Frame> = vec![];
        let mut pos = 0usize;
        let Err(err) = parse_vector_field_params(&empty, &mut pos) else {
            panic!("an empty argument list must not parse");
        };
        assert_eq!(err_text(&err), "ERR expected HNSW or FLAT algorithm");
    }
}
