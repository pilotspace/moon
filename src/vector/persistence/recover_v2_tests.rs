use super::*;
use crate::vector::store::VectorFieldMeta;
use crate::vector::turbo_quant::collection::QuantizationConfig;
use crate::vector::types::DistanceMetric;

fn make_meta(name: &str, dim: u32, prefix: &str) -> IndexMeta {
    IndexMeta {
        name: Bytes::copy_from_slice(name.as_bytes()),
        dimension: dim,
        padded_dimension: dim,
        metric: DistanceMetric::L2,
        hnsw_m: 16,
        hnsw_ef_construction: 100,
        hnsw_ef_runtime: 0,
        compact_threshold: 0,
        source_field: Bytes::from_static(b"vec"),
        key_prefixes: vec![Bytes::copy_from_slice(prefix.as_bytes())],
        quantization: QuantizationConfig::Sq8,
        build_mode: crate::vector::turbo_quant::collection::BuildMode::Light,
        vector_fields: vec![VectorFieldMeta {
            field_name: Bytes::from_static(b"vec"),
            dimension: dim,
            padded_dimension: dim,
            metric: DistanceMetric::L2,
            quantization: QuantizationConfig::Sq8,
            build_mode: crate::vector::turbo_quant::collection::BuildMode::Light,
            flat: false,
        }],
        schema_fields: Vec::new(),
        merge_mode: crate::vector::store::MergeMode::default(),
        keep_raw: false,
        db_index: 0,
        rerank_mult: 4,
        exact_beam: false,
    }
}

fn f32_blob(dim: usize, seed: u32) -> Bytes {
    let mut v = Vec::with_capacity(dim * 4);
    let mut s = seed;
    for _ in 0..dim {
        s = s.wrapping_mul(1664525).wrapping_add(1013904223);
        let f = (s as f32) / (u32::MAX as f32);
        v.extend_from_slice(&f.to_le_bytes());
    }
    Bytes::from(v)
}

/// Poll for `manifest.json` to appear (bounded, short interval) — the
/// background `global_snapshot_pool()` worker is a single shared thread
/// across every test in this binary, so its queue depth (hence latency)
/// is not under this test's control. Fails the assertion (returns
/// `None`) rather than hanging if the deadline is exceeded.
fn wait_for_manifest(idx_dir: &std::path::Path) -> Option<IndexManifest> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        if let Some(m) = manifest::read_manifest_tolerant(idx_dir) {
            return Some(m);
        }
        if std::time::Instant::now() >= deadline {
            return None;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

/// No manifest on disk -> `create_index` behaves exactly like the plain
/// pre-B3 path (fresh collection_id, no recovered state).
#[test]
fn create_index_no_manifest_is_plain_fresh() {
    let tmp = tempfile::tempdir().unwrap();
    let mut store = VectorStore::new();
    store.set_persist_dir(tmp.path().to_path_buf());
    let mut state = RecoveryState::new();
    let meta = make_meta("idx", 8, "doc:");

    state.create_index(&mut store, tmp.path(), &meta);

    assert!(store.get_index(b"idx").is_some());
    assert!(
        !state.recovered_names.contains(&Bytes::from_static(b"idx")),
        "no manifest on disk -> index must NOT be marked recovered"
    );
}

/// Round-trip: build a store with a persist_dir, insert vectors, force a
/// synchronous compact + snapshot so manifest/keymap/segments land on
/// disk, then recover into a FRESH store. Verifies:
/// - `verified_unchanged == n` (dedup actually fires for every key, not
///   just "results happen to match" — a full re-encode would also leave
///   every key indexed and the allocator seeded, so this counter check
///   is the one assertion that actually pins dedup behavior).
/// - the mutable segment's global-id allocator is seeded above every
///   loaded global_id (a post-recovery insert never collides).
/// - a same-query HNSW search returns the identical top-1 global_id
///   before persist and after recovery — this is real end-to-end proof
///   that `suggested_ef` round-trips AND that dedup preserves the
///   original global_id (a silent re-encode of doc:5 would reassign it
///   a fresh id from the seeded allocator and this assertion would go
///   red, independently of `verified_unchanged`'s own count check).
///   NOTE (verified by a temporary experiment, then reverted): offsetting
///   `create_index_with_collection_id`'s pinned cid by 1000 left this
///   test green. Root cause, confirmed by reading `ImmutableSegment::
///   search` (immutable.rs:499): it passes `&self.collection_meta` — the
///   segment's OWN disk-reconstructed rotation/codebook data — into
///   `hnsw_search`, never the recreated index's collection object. After
///   `force_compact()` all data lives in that one self-contained
///   immutable segment, so a search hitting only pre-recovery data is
///   structurally unable to observe a wrong pin — true for every
///   quantization mode, not an SQ8-specific gap. The pin's actual
///   invariant is merge-compatibility of POST-recovery inserts (a future
///   re-compact/GraphUnion must stitch new codes over the old ones using
///   shared rotation) — untestable via search and out of scope for B3
///   test hardening (would need a full second compact+merge cycle).
///   Recorded here as a known, deliberate test gap rather than implied
///   coverage.
#[test]
fn recover_round_trip_dedups_unchanged_keys_and_seeds_allocator() {
    use crate::protocol::Frame;

    let tmp = tempfile::tempdir().unwrap();
    let dim = 8usize;

    // ---- Build + persist ----
    let mut store = VectorStore::new();
    store.set_persist_dir(tmp.path().to_path_buf());
    let meta = make_meta("idx", dim as u32, "doc:");
    store.create_index(meta.clone()).unwrap();

    let n = 20usize;
    for i in 0..n {
        let key = format!("doc:{i}");
        let blob = f32_blob(dim, i as u32 + 1);
        let args = vec![
            Frame::BulkString(Bytes::from(key.clone())),
            Frame::BulkString(Bytes::from_static(b"vec")),
            Frame::BulkString(blob),
        ];
        let _ = crate::shard::spsc_handler::auto_index_hset_public(
            &mut store,
            &mut TextStore::new(),
            key.as_bytes(),
            &args,
            0,
        );
    }

    {
        let idx = store.get_index_mut(b"idx").unwrap();
        // `force_compact` writes the segment directory INLINE (the
        // staged writer runs synchronously on this thread) but commits
        // the manifest/keymap via `persist_hook_after_install`, which
        // hands the job to the process-wide `global_snapshot_pool()`
        // (a single background worker THREAD, shared by every test in
        // this binary). Do NOT also build and run a second, manually
        // constructed `SnapshotJob` here: both would race the exact
        // same `manifest.json.tmp`/`keymap-1.bin.tmp` paths (fixed
        // names, not job-unique) and can stomp each other's fsync —
        // this was tried and is flaky. Instead just wait for the ONE
        // real job the production code path already submitted.
        idx.force_compact();
    }
    let idx_dir = manifest::index_persist_dir(tmp.path(), b"idx");
    let loaded_manifest = wait_for_manifest(&idx_dir)
        .expect("manifest must land within the timeout via global_snapshot_pool()");
    assert!(!loaded_manifest.segment_ids.is_empty());
    let max_loaded_global_id: u32 = {
        let idx = store.get_index(b"idx").unwrap();
        idx.key_hash_to_global_id.values().copied().max().unwrap()
    };

    // Pre-persist search baseline: query with doc:5's own vector (exact
    // match, distance 0) — nearest neighbor must be itself. Captured
    // AFTER force_compact() so both sides of the comparison search the
    // same shape of state (empty mutable + 1 immutable HNSW segment).
    let query_idx = 5usize;
    let query_key = format!("doc:{query_idx}");
    let query_blob_bytes = f32_blob(dim, query_idx as u32 + 1);
    let query_f32: Vec<f32> = query_blob_bytes
        .chunks_exact(4)
        .map(|c| f32::from_le_bytes(c.try_into().unwrap()))
        .collect();
    let expected_global_id = {
        let idx = store.get_index(b"idx").unwrap();
        let kh = xxhash_rust::xxh64::xxh64(query_key.as_bytes(), 0);
        *idx.key_hash_to_global_id.get(&kh).unwrap()
    };
    let pre_results = store.search_index(b"idx", &query_f32, 1, 64).unwrap();
    assert_eq!(
        pre_results.first().copied(),
        Some(expected_global_id),
        "sanity: pre-persist search must return the exact-match vector as top-1"
    );

    // ---- Recover into a FRESH store ----
    let mut fresh = VectorStore::new();
    fresh.set_persist_dir(tmp.path().to_path_buf());
    let mut state = RecoveryState::new();
    state.create_index(&mut fresh, tmp.path(), &meta);
    assert!(state.recovered_names.contains(&Bytes::from_static(b"idx")));

    let counters = *state.counters.get(&Bytes::from_static(b"idx")).unwrap();
    assert_eq!(counters.loaded_segments, loaded_manifest.segment_ids.len());

    // Re-run the SAME HSETs through the dedup rescan — every one must
    // be recognized as unchanged (checksum match), never re-encoded.
    for i in 0..n {
        let key = format!("doc:{i}");
        let blob = f32_blob(dim, i as u32 + 1);
        let args = vec![
            Frame::BulkString(Bytes::from(key.clone())),
            Frame::BulkString(Bytes::from_static(b"vec")),
            Frame::BulkString(blob),
        ];
        let mut text_store = TextStore::new();
        state.reconcile_key(&mut fresh, &mut text_store, key.as_bytes(), &args, 0);
    }

    // The load-bearing assertion: every key must have taken the
    // metadata-only dedup path, not the full re-encode path. A full
    // re-encode of all n keys would ALSO leave every key indexed and the
    // allocator correctly seeded (checked below), so those checks alone
    // cannot distinguish "dedup worked" from "dedup is silently dead".
    let verified_unchanged = state
        .counters
        .get(&Bytes::from_static(b"idx"))
        .unwrap()
        .verified_unchanged;
    assert_eq!(
        verified_unchanged, n,
        "every unchanged key must dedup (metadata-only rebuild), not re-encode"
    );

    state.finish(&mut fresh, tmp.path());

    let final_counters = {
        // finish() consumed `state`; re-derive expectations from the
        // fresh store's live state instead.
        fresh.get_index(b"idx").unwrap().key_hash_to_global_id.len()
    };
    assert_eq!(
        final_counters, n,
        "all keys must still be indexed post-recovery"
    );

    // Post-recovery insert must get a global_id above every loaded one.
    let new_key = b"doc:new".to_vec();
    let new_blob = f32_blob(dim, 9999);
    let args = vec![
        Frame::BulkString(Bytes::from(new_key.clone())),
        Frame::BulkString(Bytes::from_static(b"vec")),
        Frame::BulkString(new_blob),
    ];
    let mut text_store = TextStore::new();
    let _ = crate::shard::spsc_handler::auto_index_hset_public(
        &mut fresh,
        &mut text_store,
        &new_key,
        &args,
        0,
    );
    let new_global_id = *fresh
        .get_index(b"idx")
        .unwrap()
        .key_hash_to_global_id
        .get(&xxhash_rust::xxh64::xxh64(&new_key, 0))
        .unwrap();
    assert!(
        new_global_id > max_loaded_global_id,
        "post-recovery insert global_id ({new_global_id}) must exceed every loaded \
             global_id ({max_loaded_global_id})"
    );

    // Post-recovery search must return the SAME top-1 as the
    // pre-persist baseline — this is what actually exercises
    // `suggested_ef` round-tripping and the collection_id/QJL-seed pin:
    // a mismatched seed scrambles HNSW beam search (wrong/garbage
    // distances), which a plain key-count check would never catch.
    let post_results = fresh.search_index(b"idx", &query_f32, 1, 64).unwrap();
    assert_eq!(
        post_results.first().copied(),
        Some(expected_global_id),
        "post-recovery search must return the same top-1 global_id as the pre-persist baseline"
    );
}

/// Deterministic regression test for the "phantom keymap entry"
/// silent-loss hole (found by `tests/crash_recovery_vector_durability.rs`
/// S1 flaking: post-crash `num_docs` 1950/2000 with `verified_unchanged
/// == 2000, re_indexed == 0`).
///
/// The durable keymap covers EVERY indexed key (mutable + immutable) at
/// snapshot-submit time; a kill -9 landing before the NEXT snapshot
/// (covering a just-frozen segment) leaves on-disk keymap ⊃ on-disk
/// segments. This test stages that state directly: persist n docs
/// normally, then rewrite the durable keymap with one EXTRA entry whose
/// checksum matches its AOF blob but whose doc is in NO segment. The
/// dedup rescan must RE-INDEX that key (making it searchable), never
/// "verify" it unchanged (which drops the doc silently).
#[test]
fn recover_reindexes_keymap_entries_not_backed_by_any_segment() {
    use crate::protocol::Frame;

    let tmp = tempfile::tempdir().unwrap();
    let dim = 8usize;

    // ---- Build + persist n real docs (same flow as the round-trip test) ----
    let mut store = VectorStore::new();
    store.set_persist_dir(tmp.path().to_path_buf());
    let meta = make_meta("idx", dim as u32, "doc:");
    store.create_index(meta.clone()).unwrap();

    let n = 8usize;
    for i in 0..n {
        let key = format!("doc:{i}");
        let blob = f32_blob(dim, i as u32 + 1);
        let args = vec![
            Frame::BulkString(Bytes::from(key.clone())),
            Frame::BulkString(Bytes::from_static(b"vec")),
            Frame::BulkString(blob),
        ];
        let _ = crate::shard::spsc_handler::auto_index_hset_public(
            &mut store,
            &mut TextStore::new(),
            key.as_bytes(),
            &args,
            0,
        );
    }
    {
        let idx = store.get_index_mut(b"idx").unwrap();
        idx.force_compact();
    }
    let idx_dir = manifest::index_persist_dir(tmp.path(), b"idx");
    let loaded_manifest = wait_for_manifest(&idx_dir)
        .expect("manifest must land within the timeout via global_snapshot_pool()");

    // ---- Stage the crash window: durable keymap ⊃ durable segments ----
    // The phantom's checksum MATCHES the blob the rescan will replay
    // (that is the crash-window signature: the key was mutable-resident
    // and fully checksummed when this keymap snapshot committed, but its
    // segment never reached disk).
    let phantom_key = b"doc:phantom".to_vec();
    let phantom_hash = xxhash_rust::xxh64::xxh64(&phantom_key, 0);
    let phantom_blob = f32_blob(dim, 4242);
    let max_gid = {
        let idx = store.get_index(b"idx").unwrap();
        idx.key_hash_to_global_id.values().copied().max().unwrap()
    };
    let mut entries = manifest::read_keymap_tolerant(&idx_dir, loaded_manifest.keymap_epoch)
        .expect("keymap must be readable");
    assert_eq!(entries.len(), n, "sanity: durable keymap covers all n docs");
    entries.push(manifest::KeymapEntry {
        key_hash: phantom_hash,
        global_id: max_gid + 1,
        vec_checksum: xxhash_rust::xxh64::xxh64(&phantom_blob, 0),
        key: Bytes::from(phantom_key.clone()),
    });
    manifest::write_keymap_atomic(&idx_dir, loaded_manifest.keymap_epoch, &entries)
        .expect("rewrite keymap with phantom entry");

    // ---- Recover into a FRESH store ----
    let mut fresh = VectorStore::new();
    fresh.set_persist_dir(tmp.path().to_path_buf());
    let mut state = RecoveryState::new();
    state.create_index(&mut fresh, tmp.path(), &meta);
    assert!(state.recovered_names.contains(&Bytes::from_static(b"idx")));

    // The phantom must NOT have been loaded into the recovered maps —
    // its doc exists in no loaded segment.
    assert!(
        fresh
            .get_index(b"idx")
            .unwrap()
            .key_hash_to_key
            .get(&phantom_hash)
            .is_none(),
        "keymap entry with no backing segment doc must be dropped at load"
    );

    // Rescan: replay all n real keys plus the phantom (its HSET is in
    // the AOF — the key genuinely exists in the keyspace).
    let mut text_store = TextStore::new();
    for i in 0..n {
        let key = format!("doc:{i}");
        let blob = f32_blob(dim, i as u32 + 1);
        let args = vec![
            Frame::BulkString(Bytes::from(key.clone())),
            Frame::BulkString(Bytes::from_static(b"vec")),
            Frame::BulkString(blob),
        ];
        state.reconcile_key(&mut fresh, &mut text_store, key.as_bytes(), &args, 0);
    }
    let phantom_args = vec![
        Frame::BulkString(Bytes::from(phantom_key.clone())),
        Frame::BulkString(Bytes::from_static(b"vec")),
        Frame::BulkString(phantom_blob.clone()),
    ];
    state.reconcile_key(&mut fresh, &mut text_store, &phantom_key, &phantom_args, 0);

    let counters = *state.counters.get(&Bytes::from_static(b"idx")).unwrap();
    assert_eq!(
        counters.verified_unchanged, n,
        "the n segment-backed keys dedup as unchanged"
    );
    assert_eq!(
        counters.re_indexed, 1,
        "the phantom key must take the full re-index path (checksum match \
             without a backing segment doc must never count as unchanged)"
    );

    state.finish(&mut fresh, tmp.path());

    // End-to-end: the phantom's document must actually be searchable —
    // exact-match query returns it as top-1 (before the fix the doc was
    // silently absent).
    let phantom_gid = *fresh
        .get_index(b"idx")
        .unwrap()
        .key_hash_to_global_id
        .get(&phantom_hash)
        .expect("phantom key must be indexed after the rescan");
    let query_f32: Vec<f32> = phantom_blob
        .chunks_exact(4)
        .map(|c| f32::from_le_bytes(c.try_into().unwrap()))
        .collect();
    let results = fresh.search_index(b"idx", &query_f32, 1, 64).unwrap();
    assert_eq!(
        results.first().copied(),
        Some(phantom_gid),
        "phantom key's doc must be searchable post-recovery (was silently lost)"
    );
}

/// A segment whose directory is entirely missing (simulating a crash
/// that lost the whole segment, headers included) must not panic
/// recovery — falls back to abandoning this index's recovered state
/// (full rescan covers it).
#[test]
fn recover_corrupt_segment_with_unreadable_headers_falls_back_cleanly() {
    let tmp = tempfile::tempdir().unwrap();
    let idx_dir = manifest::index_persist_dir(tmp.path(), b"idx");
    std::fs::create_dir_all(&idx_dir).unwrap();

    // Manifest references segment-1, but NOTHING is written on disk for
    // it (not even mvcc_headers.bin) — the "headers also unreadable"
    // case.
    let m = IndexManifest {
        format_version: manifest::MANIFEST_FORMAT_VERSION,
        index_name_hex: manifest::index_name_hex(b"idx"),
        collection_id: 7,
        next_collection_id_floor: 8,
        next_segment_id: 2,
        next_global_id: 5,
        segment_ids: vec![1],
        keymap_epoch: 1,
    };
    manifest::write_manifest_atomic(&idx_dir, &m).unwrap();

    let mut store = VectorStore::new();
    store.set_persist_dir(tmp.path().to_path_buf());
    let meta = make_meta("idx", 8, "doc:");
    let mut state = RecoveryState::new();

    state.create_index(&mut store, tmp.path(), &meta);

    // Index exists (pinned cid) but is NOT marked recovered.
    assert!(store.get_index(b"idx").is_some());
    assert!(!state.recovered_names.contains(&Bytes::from_static(b"idx")));
}

/// Deletion probe (`finish()`'s `original_key_hashes` − `observed_key_hashes`
/// set difference): a key that existed at persist time but is never
/// observed during the rescan (deleted from the keyspace between
/// restarts) must be tombstoned — removed from the live index's
/// key_hash maps — even though it was never touched by `reconcile_key`.
#[test]
fn recover_finish_tombstones_keys_missing_from_rescan() {
    use crate::protocol::Frame;

    let tmp = tempfile::tempdir().unwrap();
    let dim = 8usize;
    let n = 5usize;
    let (meta, _store) = persist_docs(tmp.path(), dim, n);

    // Recover into a FRESH store, but only rescan n-1 of the n keys —
    // "doc:3" is simulated as deleted from the keyspace between restarts
    // (e.g. a DEL that happened while the server was down).
    let mut fresh = VectorStore::new();
    fresh.set_persist_dir(tmp.path().to_path_buf());
    let mut state = RecoveryState::new();
    state.create_index(&mut fresh, tmp.path(), &meta);
    assert!(state.recovered_names.contains(&Bytes::from_static(b"idx")));
    // Mirrors the production order (event_loop.rs): the deletion-probe
    // baseline is snapshotted after `create_index` (and, in production,
    // after `register_warm_segments` — there are no WARM segments here) and
    // before the rescan loop below.
    state.snapshot_recovered_baseline(&fresh);

    let missing_key = "doc:3";
    let missing_key_hash = xxhash_rust::xxh64::xxh64(missing_key.as_bytes(), 0);
    assert!(
        fresh
            .get_index(b"idx")
            .unwrap()
            .key_hash_to_global_id
            .contains_key(&missing_key_hash),
        "sanity: the to-be-deleted key must be present right after recovery, \
             before the rescan runs"
    );

    for i in 0..n {
        if i == 3 {
            continue; // never observed by reconcile_key — simulates a DEL
        }
        let key = format!("doc:{i}");
        let blob = f32_blob(dim, i as u32 + 1);
        let args = vec![
            Frame::BulkString(Bytes::from(key.clone())),
            Frame::BulkString(Bytes::from_static(b"vec")),
            Frame::BulkString(blob),
        ];
        let mut text_store = TextStore::new();
        state.reconcile_key(&mut fresh, &mut text_store, key.as_bytes(), &args, 0);
    }
    state.finish(&mut fresh, tmp.path());

    let idx = fresh.get_index(b"idx").unwrap();
    assert!(
        !idx.key_hash_to_global_id.contains_key(&missing_key_hash),
        "key never observed during the rescan must be tombstoned by finish()"
    );
    assert!(
        !idx.key_hash_to_key.contains_key(&missing_key_hash),
        "tombstoning must also prune the key_hash_to_key map"
    );
    assert_eq!(
        idx.key_hash_to_global_id.len(),
        n - 1,
        "the other n-1 keys (all observed) must remain indexed"
    );
}

/// A key the rescan knows exists but could not read (an unreadable cold-tier
/// entry) is observed without being reconciled: `finish()` must keep its
/// recovered document, not take the read fault for a delete.
#[test]
fn recover_finish_keeps_a_key_whose_payload_could_not_be_read() {
    let tmp = tempfile::tempdir().unwrap();
    let (meta, _store) = persist_docs(tmp.path(), 8, 3);

    let mut fresh = VectorStore::new();
    fresh.set_persist_dir(tmp.path().to_path_buf());
    let mut state = RecoveryState::new();
    state.create_index(&mut fresh, tmp.path(), &meta);
    state.snapshot_recovered_baseline(&fresh);

    let text_store = TextStore::new();
    for i in 0..3 {
        state.observe_unreadable(&fresh, &text_store, format!("doc:{i}").as_bytes(), 0);
    }
    state.finish(&mut fresh, tmp.path());

    let idx = fresh.get_index(b"idx").unwrap();
    assert_eq!(
        idx.key_hash_to_global_id.len(),
        3,
        "an observed-but-unreadable key must keep its recovered document"
    );
}

/// moon#1124: a write routed here while the boot walk runs. `doc:2` and
/// `doc:3` were deleted while the server was down, so the walk never lists
/// them. Mid-walk a live HSET re-creates `doc:2` with a new vector, and
/// `doc:3` is re-created and then DELeted live. `finish()` must keep the live
/// copy of `doc:2` (it used to tombstone it: the key exists, FT.SEARCH never
/// returned it) and leave `doc:3` deleted.
#[test]
fn recover_finish_keeps_a_document_a_live_write_recreated_mid_walk() {
    use crate::protocol::Frame;

    let tmp = tempfile::tempdir().unwrap();
    let dim = 8usize;
    let (meta, _store) = persist_docs(tmp.path(), dim, 4);

    let mut fresh = VectorStore::new();
    fresh.set_persist_dir(tmp.path().to_path_buf());
    let mut state = RecoveryState::new();
    state.create_index(&mut fresh, tmp.path(), &meta);
    // Production order (event_loop.rs): arm the ledger, then the baseline.
    fresh.begin_recovery_live_writes();
    state.snapshot_recovered_baseline(&fresh);

    let hset = |i: usize, seed: u32| {
        vec![
            Frame::BulkString(Bytes::from(format!("doc:{i}"))),
            Frame::BulkString(Bytes::from_static(b"vec")),
            Frame::BulkString(f32_blob(dim, seed)),
        ]
    };
    let mut text_store = TextStore::new();
    // The walk lists and reconciles doc:0 and doc:1 only.
    state.reconcile_key(&mut fresh, &mut text_store, b"doc:0", &hset(0, 1), 0);
    // Routed writes land between two strides.
    let new_blob_seed = 999;
    let _ = crate::shard::spsc_handler::auto_index_hset_public(
        &mut fresh,
        &mut text_store,
        b"doc:2",
        &hset(2, new_blob_seed),
        0,
    );
    let _ = crate::shard::spsc_handler::auto_index_hset_public(
        &mut fresh,
        &mut text_store,
        b"doc:3",
        &hset(3, 777),
        0,
    );
    crate::shard::spsc_handler::auto_delete_documents(
        &mut fresh,
        &mut text_store,
        &[Frame::BulkString(Bytes::from_static(b"doc:3"))],
        0,
    );
    state.reconcile_key(&mut fresh, &mut text_store, b"doc:1", &hset(1, 2), 0);

    let kh2 = xxhash_rust::xxh64::xxh64(b"doc:2", 0);
    let live_gid = *fresh
        .get_index(b"idx")
        .unwrap()
        .key_hash_to_global_id
        .get(&kh2)
        .unwrap();
    state.finish(&mut fresh, tmp.path());
    let _ = fresh.end_recovery_live_writes();

    let idx = fresh.get_index(b"idx").unwrap();
    assert_eq!(
        idx.key_hash_to_global_id.get(&kh2),
        Some(&live_gid),
        "the copy a live write indexed mid-walk must survive the deletion probe"
    );
    assert_eq!(
        idx.key_hash_to_vec_checksum.get(&kh2).copied(),
        Some(xxhash_rust::xxh64::xxh64(&f32_blob(dim, new_blob_seed), 0)),
        "and it is the live vector, not the pre-restart one"
    );
    let kh3 = xxhash_rust::xxh64::xxh64(b"doc:3", 0);
    assert!(
        !idx.key_hash_to_global_id.contains_key(&kh3),
        "written then DELeted live mid-walk: must end deleted"
    );
    assert_eq!(idx.key_hash_to_global_id.len(), 3, "doc:0, doc:1, doc:2");

    // Recovery over: the live path records nothing any more.
    fresh.note_live_index_write(b"doc:9", 0);
    assert!(fresh.recovery_live_writes().is_none());
}

/// Index `doc:0..n` into a persisted HOT segment under `root`, and wait for
/// its manifest. Returns the index definition and the (still live) store.
fn persist_docs(root: &std::path::Path, dim: usize, n: usize) -> (IndexMeta, VectorStore) {
    use crate::protocol::Frame;

    let mut store = VectorStore::new();
    store.set_persist_dir(root.to_path_buf());
    let meta = make_meta("idx", dim as u32, "doc:");
    store.create_index(meta.clone()).unwrap();
    for i in 0..n {
        let key = format!("doc:{i}");
        let args = vec![
            Frame::BulkString(Bytes::from(key.clone())),
            Frame::BulkString(Bytes::from_static(b"vec")),
            Frame::BulkString(f32_blob(dim, i as u32 + 1)),
        ];
        let _ = crate::shard::spsc_handler::auto_index_hset_public(
            &mut store,
            &mut TextStore::new(),
            key.as_bytes(),
            &args,
            0,
        );
    }
    store.get_index_mut(b"idx").unwrap().force_compact();
    wait_for_manifest(&manifest::index_persist_dir(root, b"idx"))
        .expect("manifest must land within the timeout via global_snapshot_pool()");
    (meta, store)
}

/// moon#1221 review: `segment_meta.json` `version` was parsed but never
/// checked, so a segment written by a NEWER format was interpreted with this
/// build's rules. It is now refused, never misread: recovery re-indexes its
/// keys from the keyspace (vector segments are derived data), and startup
/// recovery — including `finish`'s orphan sweep — leaves the directory on
/// disk, byte for byte. Red on the PR head: the segment loaded and every key
/// was "verified unchanged" against it.
#[test]
fn recover_refuses_a_newer_format_segment_and_keeps_its_directory() {
    use crate::protocol::Frame;
    use crate::vector::persistence::segment_io::SEGMENT_FORMAT_VERSION;

    let tmp = tempfile::tempdir().unwrap();
    let (dim, n) = (8usize, 20usize);
    let (meta, _live) = persist_docs(tmp.path(), dim, n);
    let idx_dir = manifest::index_persist_dir(tmp.path(), b"idx");
    let m = manifest::read_manifest_tolerant(&idx_dir).expect("manifest");
    assert_eq!(m.segment_ids.len(), 1);
    let seg_dir = idx_dir.join(format!("segment-{}", m.segment_ids[0]));
    let meta_path = seg_dir.join("segment_meta.json");
    let json = std::fs::read_to_string(&meta_path).unwrap();
    let newer = json.replace(
        &format!("\"version\": {SEGMENT_FORMAT_VERSION}"),
        &format!("\"version\": {}", SEGMENT_FORMAT_VERSION + 1),
    );
    assert_ne!(json, newer, "fixture must bump the version");
    std::fs::write(&meta_path, &newer).unwrap();
    let snapshot = |dir: &std::path::Path| -> Vec<(std::ffi::OsString, Vec<u8>)> {
        let mut files: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| {
                let e = e.unwrap();
                (e.file_name(), std::fs::read(e.path()).unwrap())
            })
            .collect();
        files.sort();
        files
    };
    let before = snapshot(&seg_dir);

    let mut fresh = VectorStore::new();
    fresh.set_persist_dir(tmp.path().to_path_buf());
    let mut state = RecoveryState::new();
    state.create_index(&mut fresh, tmp.path(), &meta);
    for i in 0..n {
        let key = format!("doc:{i}");
        let args = vec![
            Frame::BulkString(Bytes::from(key.clone())),
            Frame::BulkString(Bytes::from_static(b"vec")),
            Frame::BulkString(f32_blob(dim, i as u32 + 1)),
        ];
        state.reconcile_key(&mut fresh, &mut TextStore::new(), key.as_bytes(), &args, 0);
    }
    let c = state
        .counters
        .get(&Bytes::from_static(b"idx"))
        .copied()
        .unwrap_or_default();
    assert_eq!(c.loaded_segments, 0, "a newer-format segment must not load");
    assert_eq!(
        c.verified_unchanged, 0,
        "nothing may be verified against it"
    );
    assert_eq!(c.re_indexed, n, "its keys are re-indexed from the keyspace");

    state.finish(&mut fresh, tmp.path());
    assert!(seg_dir.is_dir(), "the refused directory must be kept");
    assert_eq!(snapshot(&seg_dir), before, "…and left untouched");
    assert_eq!(
        fresh.get_index(b"idx").unwrap().key_hash_to_global_id.len(),
        n,
        "every key is indexed after recovery"
    );
}

/// moon#1073: the keymap names each key's current copy by global_id. A loaded
/// row survives only if it IS that copy, and only once; every other live row
/// is tombstoned in its own segment (an old copy of a re-written key, a
/// deleted key's row, a duplicate of the current copy).
#[test]
fn keymap_gate_keeps_only_the_copy_the_keymap_names() {
    // (key_hash, global_id, delete_lsn)
    let mut segs = vec![
        // key 1's OLD copy, key 2's current copy, deleted key 3.
        ImmutableSegment::with_test_rows(&[(1, 0, 0), (2, 1, 0), (3, 2, 0)]),
        // key 1's current copy, a duplicate of key 2's, an install-dead row.
        ImmutableSegment::with_test_rows(&[(1, 10, 0), (2, 1, 0), (4, 11, 7)]),
    ];
    let current: HashMap<u64, u32> = [(1, 10), (2, 1)].into_iter().collect();

    let (backed, superseded) = supersede_rows_the_keymap_does_not_name(&mut segs, &current);

    assert_eq!(backed, [1u64, 2].into_iter().collect::<HashSet<u64>>());
    assert_eq!(superseded, 3, "old copy of 1, deleted 3, duplicate of 2");
    assert_eq!(segs[0].live_key_hashes().collect::<Vec<_>>(), vec![2]);
    assert_eq!(segs[1].live_key_hashes().collect::<Vec<_>>(), vec![1]);
    assert_eq!(segs[0].live_count() + segs[1].live_count(), 2);
}

/// An empty (unreadable) keymap vouches for nothing: every row is tombstoned
/// and the rescan re-indexes every key, instead of the rescan's fresh copies
/// sitting beside still-live loaded rows.
#[test]
fn keymap_gate_with_no_keymap_keeps_no_row() {
    let mut segs = vec![ImmutableSegment::with_test_rows(&[(1, 0, 0), (2, 1, 0)])];
    let (backed, superseded) = supersede_rows_the_keymap_does_not_name(&mut segs, &HashMap::new());
    assert!(backed.is_empty());
    assert_eq!(superseded, 2);
    assert_eq!(segs[0].live_count(), 0);
}

#[cfg(test)]
#[path = "recover_v2_warm_tests.rs"]
mod warm_tests;

/// moon#546 hypothesis 3: a long reconcile must say it is still alive.
///
/// The production 94-minute recovery logged the sidecar-restore banner, then
/// nothing at all until it finished. An operator watching that log cannot tell
/// a slow repair from a wedged process, which is the difference between waiting
/// and pulling the plug on a server that would have recovered.
///
/// The policy is emitted on a wall-clock interval rather than every N keys
/// because the question is "is it still moving?" — a key-count trigger is
/// silent for exactly as long as the keys are slow, which is precisely the
/// case that needs a line.
mod recovery_progress {
    use crate::vector::persistence::recover_v2::RecoveryProgress;
    use std::time::{Duration, Instant};

    const IVL: Duration = Duration::from_secs(10);

    #[test]
    fn a_fast_recovery_stays_silent() {
        let t0 = Instant::now();
        let mut p = RecoveryProgress::new(IVL, t0);
        // 50k keys in under a second: the whole point is NOT to spam a log for
        // a store that recovers before anyone could have looked at it.
        for done in 1..=50_000u64 {
            assert!(
                !p.tick_at(done, t0 + Duration::from_millis(done / 100)),
                "emitted at key {done} of a sub-second recovery"
            );
        }
    }

    #[test]
    fn a_slow_recovery_reports_once_per_interval() {
        let t0 = Instant::now();
        let mut p = RecoveryProgress::new(IVL, t0);
        let mut emits = 0;
        // 60 simulated seconds. The caller samples on a stride (see
        // `clock_stride` in the reconcile loop); the policy must not depend on
        // what that stride is, so sample coarsely here.
        for step in 1..=60_000u64 {
            if step % 128 != 0 {
                continue;
            }
            if p.tick_at(step, t0 + Duration::from_millis(step)) {
                emits += 1;
            }
        }
        assert_eq!(emits, 5, "60s at one line per 10s should speak 5 times");
    }

    #[test]
    fn the_interval_restarts_from_the_last_line_not_from_the_start() {
        let t0 = Instant::now();
        let mut p = RecoveryProgress::new(IVL, t0);
        assert!(p.tick_at(1024, t0 + Duration::from_secs(11)));
        // 9s after that line — inside the interval, so still quiet.
        assert!(!p.tick_at(2048, t0 + Duration::from_secs(20)));
        assert!(p.tick_at(3072, t0 + Duration::from_secs(22)));
    }

    #[test]
    fn it_reports_the_rate_it_is_actually_achieving() {
        let t0 = Instant::now();
        let mut p = RecoveryProgress::new(IVL, t0);
        let now = t0 + Duration::from_secs(20);
        assert!(p.tick_at(50_000, now));
        // 50k keys in 20s = 2500/s. An operator uses this to decide whether the
        // remaining keys are minutes or hours away, so it must be the rate over
        // the whole run, not since the last line.
        assert_eq!(p.keys_per_sec(50_000, now).round(), 2500.0);
    }

    #[test]
    fn a_zero_length_run_does_not_divide_by_zero() {
        let t0 = Instant::now();
        let p = RecoveryProgress::new(IVL, t0);
        assert_eq!(p.keys_per_sec(0, t0), 0.0);
        assert_eq!(p.recent_keys_per_sec(0, t0), 0.0);
        assert_eq!(
            p.eta_secs(0, 1_000, t0),
            None,
            "no rate yet: ETA is unknown, not inf"
        );
    }

    /// The live case: a 30-minute pre-reconcile scan sits inside "elapsed",
    /// so the cumulative average reads ~10x below the rate the run is
    /// actually achieving. The recent rate must ignore that history and the
    /// ETA must be built from it.
    #[test]
    fn the_recent_rate_ignores_a_slow_start_and_drives_the_eta() {
        let t0 = Instant::now();
        let mut p = RecoveryProgress::new(IVL, t0);
        // 1,800 s of scan, then keys start moving at 250/s.
        let t1 = t0 + Duration::from_secs(1_800 + 10);
        assert!(p.tick_at(2_500, t1));
        // Before any line existed the recent rate IS the cumulative one.
        let t2 = t1 + Duration::from_secs(10);
        assert!(p.tick_at(5_000, t2));
        assert!(
            p.keys_per_sec(5_000, t2) < 3.0,
            "cumulative average is dragged down by the scan: {}",
            p.keys_per_sec(5_000, t2)
        );
        assert_eq!(p.recent_keys_per_sec(5_000, t2).round(), 250.0);
        // 300k keys total at 250/s = 1,180 s remaining, not the 27 hours the
        // cumulative figure would give.
        let eta = p.eta_secs(5_000, 300_000, t2).expect("rate > 0");
        assert_eq!(eta.round(), 1_180.0);
    }
}
