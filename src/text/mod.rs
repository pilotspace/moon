/// BM25 full-text search engine.
///
/// Provides per-shard text indexing with configurable analyzer pipelines,
/// Okapi BM25 scoring, RoaringBitmap-based posting lists, and a TextStore
/// registry mirroring the VectorStore pattern.
///
/// # Module structure
///
/// - `types` — Field definitions and BM25 configuration
/// - `analyzer` — Tokenization pipeline (NFKD, stemming, stop words)
/// - `bm25` — Scoring function and field statistics
/// - `doc_columns` — Dense doc-id-indexed side tables (keys, lengths, LSNs, TAG/NUMERIC entries)
/// - `posting` — Inverted index posting lists with RoaringBitmap
/// - `score` — Single-pass BM25 scoring kernel (cursors + bounded top-k)
/// - `term_dict` — Mutable term-to-ID dictionary
/// - `store` — TextStore and TextIndex per-shard registry
pub mod aggregate;
pub mod analyzer;
pub mod bm25;
pub mod doc_columns;
pub mod fst_dict;
pub mod index_persist;
#[cfg(feature = "text-index")]
pub mod persist_writer;
pub mod posting;
#[cfg(feature = "text-index")]
pub mod postings_persist;
#[cfg(feature = "text-index")]
pub mod query;
#[cfg(feature = "text-index")]
pub mod recovery;
pub mod row_filter;
pub mod score;
#[cfg(all(test, feature = "text-index"))]
mod shared_analysis_tests;
pub mod store;
pub mod term_dict;
pub mod types;

#[cfg(test)]
mod tests {
    #[cfg(feature = "text-index")]
    use super::analyzer::AnalyzerPipeline;
    use super::bm25::{FieldStats, bm25_score};
    use super::posting::PostingStore;
    use super::term_dict::TermDictionary;
    use super::types::{BM25Config, TextFieldDef};

    // ===== Analyzer tests =====

    #[cfg(feature = "text-index")]
    #[test]
    fn test_analyzer_stop_word_removal() {
        let analyzer = AnalyzerPipeline::new(rust_stemmers::Algorithm::English, false);
        let tokens = analyzer.tokenize_with_positions("The quick brown fox");
        // "The" -> "the" -> stop word, removed
        let terms: Vec<&str> = tokens.iter().map(|(t, _)| t.as_str()).collect();
        assert!(!terms.contains(&"the"), "stop word 'the' should be removed");
        // "quick", "brown", "fox" should remain (possibly stemmed)
        assert!(
            tokens.len() >= 3,
            "should have at least 3 non-stop tokens, got: {:?}",
            tokens
        );
    }

    #[cfg(feature = "text-index")]
    #[test]
    fn test_analyzer_positions_preserved() {
        let analyzer = AnalyzerPipeline::new(rust_stemmers::Algorithm::English, false);
        let tokens = analyzer.tokenize_with_positions("The quick brown fox");
        // "The" is at position 0 but removed (stop word)
        // "quick" is at original position 1
        // "brown" is at original position 2
        // "fox" is at original position 3
        // Positions reflect ORIGINAL word offsets
        let positions: Vec<u32> = tokens.iter().map(|(_, p)| *p).collect();
        assert!(positions.contains(&1), "quick should be at position 1");
        assert!(positions.contains(&2), "brown should be at position 2");
        assert!(positions.contains(&3), "fox should be at position 3");
    }

    #[cfg(feature = "text-index")]
    #[test]
    fn test_analyzer_stemming() {
        let analyzer = AnalyzerPipeline::new(rust_stemmers::Algorithm::English, false);
        let tokens = analyzer.tokenize_with_positions("Running runs ran");
        let terms: Vec<&str> = tokens.iter().map(|(t, _)| t.as_str()).collect();
        // "running" and "runs" should both stem to "run"
        assert_eq!(
            terms.iter().filter(|t| **t == "run").count(),
            2,
            "running and runs should both stem to 'run', got: {:?}",
            terms
        );
    }

    #[cfg(feature = "text-index")]
    #[test]
    fn test_analyzer_nostem() {
        let analyzer = AnalyzerPipeline::new(rust_stemmers::Algorithm::English, true);
        let tokens = analyzer.tokenize_with_positions("Running runs");
        let terms: Vec<&str> = tokens.iter().map(|(t, _)| t.as_str()).collect();
        // Without stemming, terms should be lowercase but not stemmed
        assert!(
            terms.contains(&"running"),
            "without stemming, 'running' stays as is, got: {:?}",
            terms
        );
        assert!(
            terms.contains(&"runs"),
            "without stemming, 'runs' stays as is, got: {:?}",
            terms
        );
    }

    /// Expected words are RediSearch 8's: an escaped punctuation character
    /// belongs to the word around it.
    #[cfg(feature = "text-index")]
    #[test]
    fn escaped_punctuation_joins_a_word() {
        let analyzer = AnalyzerPipeline::new(rust_stemmers::Algorithm::English, true);
        let words = |text: &str| analyzer.tokenize_with_positions(text);
        let word = |w: &str, p: u32| (w.to_owned(), p);
        assert_eq!(
            words(r"green users\.u\-1\.mem tea"),
            vec![word("green", 0), word("users.u-1.mem", 1), word("tea", 2)]
        );
        assert_eq!(words(r"users\.u"), vec![word("users.u", 0)]);
        // What is one word without an escape stays one beside an escape.
        for (text, one) in [
            (r"don't\-stop", "don't-stop"),
            (r"stop\-don’t", "stop-don’t"),
            (r"v\-3.5", "v-3.5"),
            (r"a.b\-c", "a.b-c"),
        ] {
            assert_eq!(words(text), vec![word(one, 0)], "{text}");
        }
        assert_eq!(words(r"a\-b. cat"), vec![word("a-b", 0), word("cat", 1)]);
        assert_eq!(words(r"\-\-"), vec![word("--", 0)]);
        assert_eq!(words(r"one\\two"), vec![word(r"one\two", 0)]);
        // A backslash before anything else separates, also at the end.
        assert_eq!(
            words(r"one\ two end\"),
            vec![word("one", 0), word("two", 1), word("end", 2)]
        );
        // Words of other scripts still come from the Unicode rules.
        assert_eq!(words(r"don't a\.b"), vec![word("don't", 0), word("a.b", 1)]);
    }

    #[cfg(feature = "text-index")]
    #[test]
    fn test_analyzer_nfkd_normalization() {
        let analyzer = AnalyzerPipeline::new(rust_stemmers::Algorithm::English, true);
        // "cafe\u{0301}" = "cafe" + combining acute accent -> NFKD strips the accent
        let tokens = analyzer.tokenize_with_positions("caf\u{0065}\u{0301}");
        let terms: Vec<&str> = tokens.iter().map(|(t, _)| t.as_str()).collect();
        assert!(
            terms.contains(&"cafe"),
            "NFKD should normalize cafe\\u0301 to cafe, got: {:?}",
            terms
        );
    }

    // ===== BM25 tests =====

    #[test]
    fn test_bm25_score_typical() {
        // tf=1, df=10, N=1000, dl=100, avgdl=120, k1=1.2, b=0.75
        let score = bm25_score(1.0, 10, 1000, 100, 120.0, 1.2, 0.75);
        // Manual calculation:
        // IDF = ln((1000 - 10 + 0.5) / (10 + 0.5) + 1.0) = ln(990.5/10.5 + 1.0) = ln(95.333) = 4.557
        // tf_norm = (1.0 * 2.2) / (1.0 + 1.2 * (0.25 + 0.75 * 100/120))
        //         = 2.2 / (1.0 + 1.2 * (0.25 + 0.625)) = 2.2 / (1.0 + 1.05) = 2.2 / 2.05 = 1.073
        // score = 4.557 * 1.073 = 4.889
        assert!(
            (score - 4.889).abs() < 0.1,
            "BM25 score should be ~4.89, got {}",
            score
        );
    }

    #[test]
    fn test_bm25_score_zero_tf() {
        let score = bm25_score(0.0, 10, 1000, 100, 120.0, 1.2, 0.75);
        assert_eq!(score, 0.0, "zero term frequency should return 0.0");
    }

    #[test]
    fn test_bm25_score_zero_docs() {
        let score = bm25_score(1.0, 0, 0, 100, 120.0, 1.2, 0.75);
        assert_eq!(score, 0.0, "zero documents should return 0.0");
    }

    #[test]
    fn test_bm25_score_zero_df() {
        let score = bm25_score(1.0, 0, 1000, 100, 120.0, 1.2, 0.75);
        assert_eq!(score, 0.0, "zero document frequency should return 0.0");
    }

    #[test]
    fn test_field_stats_default() {
        let stats = FieldStats::new();
        assert_eq!(stats.num_docs, 0);
        assert_eq!(stats.total_field_length, 0);
    }

    #[test]
    fn test_field_stats_avg_doc_len_zero_docs() {
        let stats = FieldStats::new();
        assert_eq!(
            stats.avg_doc_len(),
            0.0,
            "avg_doc_len should be 0.0 when num_docs is 0"
        );
    }

    #[test]
    fn test_field_stats_avg_doc_len() {
        let stats = FieldStats {
            num_docs: 10,
            total_field_length: 500,
        };
        assert!((stats.avg_doc_len() - 50.0).abs() < f32::EPSILON);
    }

    // ===== PostingStore tests =====

    #[test]
    fn test_posting_store_add_and_query() {
        let mut store = PostingStore::new();
        store.add_term_occurrence(0, 1, Some(vec![0, 5]));
        store.add_term_occurrence(0, 2, Some(vec![3]));

        assert_eq!(store.doc_freq(0), 2, "term 0 should be in 2 documents");
        assert_eq!(store.doc_freq(99), 0, "unknown term should have 0 doc freq");

        let posting = store.get_posting(0).expect("posting should exist");
        assert!(posting.doc_ids.contains(1));
        assert!(posting.doc_ids.contains(2));
        assert_eq!(posting.tf_values().count(), 2);
    }

    #[test]
    fn test_posting_store_upsert() {
        let mut store = PostingStore::new();
        store.add_term_occurrence(0, 1, Some(vec![0]));
        store.add_term_occurrence(0, 1, Some(vec![5]));

        assert_eq!(store.doc_freq(0), 1, "upsert should not duplicate doc_id");
        let posting = store.get_posting(0).expect("posting should exist");
        assert_eq!(posting.tf(1), 2, "term freq should increment on upsert");
        assert!(posting.has_positions(), "positions should be tracked");
        assert_eq!(
            posting.positions_for(1),
            Some(&[0u32, 5][..]),
            "positions should be appended"
        );
    }

    #[test]
    fn test_posting_store_no_positions() {
        let mut store = PostingStore::new();
        store.add_term_occurrence(0, 1, None);
        store.add_term_occurrence(0, 2, None);

        let posting = store.get_posting(0).expect("posting should exist");
        assert!(
            !posting.has_positions(),
            "positions should be None when not provided"
        );
        assert_eq!(posting.tf_values().count(), 2);
    }

    #[test]
    fn test_posting_store_position_upgrade() {
        let mut store = PostingStore::new();
        // First occurrence without positions
        store.add_term_occurrence(0, 1, None);
        // Second doc with positions -> upgrade
        store.add_term_occurrence(0, 2, Some(vec![3]));

        let posting = store.get_posting(0).expect("posting should exist");
        assert!(
            posting.has_positions(),
            "positions should be upgraded to Some"
        );
    }

    // ===== fts-upsert-incremental: reverse doc_id -> term_ids map =====

    #[test]
    fn test_reverse_map_records_unique_terms() {
        // U1: doc 7 contributes terms 10, 20 (twice), 30 -> reverse set {10,20,30}, 20 once.
        let mut store = PostingStore::new();
        store.add_term_occurrence(10, 7, None);
        store.add_term_occurrence(20, 7, None);
        store.add_term_occurrence(20, 7, None); // same (doc,term): tf++, NOT a new reverse edge
        store.add_term_occurrence(30, 7, None);
        let mut terms = store
            .doc_terms_for(7)
            .expect("doc 7 has a reverse entry")
            .to_vec();
        terms.sort_unstable();
        assert_eq!(
            terms,
            vec![10, 20, 30],
            "reverse map is the unique term set (20 recorded once)"
        );
    }

    #[test]
    fn test_remove_doc_consults_reverse_map() {
        // U2: remove_doc returns exactly the doc's terms and clears its reverse entry.
        use std::collections::HashSet;
        let mut store = PostingStore::new();
        store.add_term_occurrence(10, 7, None);
        store.add_term_occurrence(20, 7, None);
        store.add_term_occurrence(10, 8, None); // another doc shares term 10
        let before: HashSet<u32> = store.doc_terms_for(7).unwrap().iter().copied().collect();
        let removed: HashSet<u32> = store.remove_doc(7).into_iter().map(|(t, _)| t).collect();
        assert_eq!(
            removed, before,
            "removed terms == the doc's reverse-map terms"
        );
        assert!(
            store.doc_terms_for(7).is_none(),
            "reverse entry cleared after remove"
        );
        assert_eq!(store.doc_freq(10), 1, "doc 8 still present in term 10");
        assert_eq!(store.doc_freq(20), 0, "term 20 had only doc 7");
    }

    #[test]
    fn test_remove_absent_doc_is_noop() {
        // Reject absent_doc_noop: removing a never-seen doc is a no-op, no panic.
        let mut store = PostingStore::new();
        store.add_term_occurrence(10, 1, None);
        let removed = store.remove_doc(999);
        assert!(removed.is_empty(), "removing an unknown doc returns empty");
        assert_eq!(store.doc_freq(10), 1, "existing postings untouched");
        assert!(store.doc_terms_for(999).is_none());
    }

    #[test]
    fn test_stale_reverse_entry_skipped() {
        // Reject stale_reverse_entry_skip: a reverse term whose posting no longer holds the doc
        // is skipped (no unwrap/expect panic); the doc's other terms still get removed.
        let mut store = PostingStore::new();
        store.add_term_occurrence(10, 7, None);
        store.add_term_occurrence(20, 7, None);
        // Desync: forcibly clear doc 7 from term 10's posting, leaving the reverse map stale.
        store.test_force_clear_doc_from_posting(10, 7);
        let _ = store.remove_doc(7); // must not panic
        assert!(store.doc_terms_for(7).is_none(), "reverse entry cleared");
        assert_eq!(store.doc_freq(20), 0, "non-stale term 20 still removed");
    }

    #[test]
    fn test_reverse_map_reclaimed_on_repeated_upsert() {
        // U4: upserting the same doc 100x keeps exactly one reverse entry of constant size.
        let mut store = PostingStore::new();
        for _ in 0..100 {
            store.remove_doc(7);
            store.add_term_occurrence(10, 7, None);
            store.add_term_occurrence(20, 7, None);
        }
        assert_eq!(
            store.doc_terms_for(7).map(<[u32]>::len),
            Some(2),
            "reverse entry holds the 2 terms, not 100x"
        );
        assert_eq!(store.doc_terms_count(), 1, "exactly one doc tracked");
        store.remove_doc(7);
        assert!(
            store.doc_terms_for(7).is_none(),
            "reverse entry gone after delete"
        );
        assert_eq!(store.doc_terms_count(), 0);
    }

    #[test]
    fn test_posting_state_identical_after_upsert_delete() {
        // U3 (correctness boundary, posting layer): an index/upsert/delete sequence leaves posting
        // state byte-identical to a fresh build of the same FINAL state. remove_doc only touches
        // this layer, so identical doc_ids + term_freqs here ⇒ identical doc_freq/tf/search output.
        // Incremental: doc1{10,20}, doc2{20,30}, doc3{10,30}; upsert doc2 -> {30,40}; delete doc3.
        let mut inc = PostingStore::new();
        inc.add_term_occurrence(10, 1, None);
        inc.add_term_occurrence(20, 1, None);
        inc.add_term_occurrence(20, 2, None);
        inc.add_term_occurrence(30, 2, None);
        inc.add_term_occurrence(10, 3, None);
        inc.add_term_occurrence(30, 3, None);
        inc.remove_doc(2); // upsert doc2
        inc.add_term_occurrence(30, 2, None);
        inc.add_term_occurrence(40, 2, None);
        inc.remove_doc(3); // delete doc3
        // Fresh build of the final state: doc1{10,20}, doc2{30,40}.
        let mut fresh = PostingStore::new();
        fresh.add_term_occurrence(10, 1, None);
        fresh.add_term_occurrence(20, 1, None);
        fresh.add_term_occurrence(30, 2, None);
        fresh.add_term_occurrence(40, 2, None);
        for term in [10u32, 20, 30, 40, 99] {
            let a = inc.get_posting(term);
            let b = fresh.get_posting(term);
            match (a, b) {
                (Some(pa), Some(pb)) => {
                    assert_eq!(pa.doc_ids, pb.doc_ids, "term {term}: doc_ids identical");
                    assert_eq!(
                        pa.tf_values().collect::<Vec<_>>(),
                        pb.tf_values().collect::<Vec<_>>(),
                        "term {term}: term_freqs identical"
                    );
                }
                (None, None) => {}
                _ => panic!("term {term}: posting presence differs (inc vs fresh)"),
            }
            assert_eq!(
                inc.doc_freq(term),
                fresh.doc_freq(term),
                "term {term}: doc_freq identical"
            );
        }
    }

    #[test]
    #[ignore = "perf/A1 proof — timing flakes in CI; run manually"]
    fn test_upsert_scaling_flat() {
        // U2/A1: per-doc removal cost is independent of vocabulary V. Old O(V) impl scales ~V.
        use std::time::Instant;
        fn build(vocab: u32) -> PostingStore {
            let mut s = PostingStore::new();
            // The target doc (id 0) holds the same 10 terms in both stores.
            for t in 0..10u32 {
                s.add_term_occurrence(t, 0, None);
            }
            // Fill the rest of the vocabulary, each term in its own filler doc.
            for t in 10..vocab {
                s.add_term_occurrence(t, t, None);
            }
            s
        }
        let time_remove = |vocab: u32| {
            let mut s = build(vocab);
            let t = Instant::now();
            s.remove_doc(0);
            t.elapsed()
        };
        let small = time_remove(20).max(std::time::Duration::from_nanos(1));
        let large = time_remove(40_000);
        let ratio = large.as_secs_f64() / small.as_secs_f64();
        assert!(
            ratio < 20.0,
            "remove_doc must be ~O(terms-in-doc): V=40000 took {ratio:.1}x V=20 (old O(V) ≈ 2000x)"
        );
    }

    #[test]
    fn test_posting_store_term_count() {
        let mut store = PostingStore::new();
        store.add_term_occurrence(0, 1, None);
        store.add_term_occurrence(1, 1, None);
        store.add_term_occurrence(2, 2, None);

        assert_eq!(store.term_count(), 3, "should have 3 unique terms");
    }

    // ===== TermDictionary tests =====

    #[test]
    fn test_term_dict_get_or_insert() {
        let mut dict = TermDictionary::new();
        let id1 = dict.get_or_insert("hello");
        let id2 = dict.get_or_insert("world");
        let id3 = dict.get_or_insert("hello");

        assert_eq!(id1, id3, "same term should return same id");
        assert_ne!(id1, id2, "different terms should have different ids");
        assert_eq!(dict.term_count(), 2, "should have 2 unique terms");
    }

    #[test]
    fn test_term_dict_get() {
        let mut dict = TermDictionary::new();
        dict.get_or_insert("hello");

        assert!(dict.get("hello").is_some());
        assert!(dict.get("world").is_none());
    }

    // ===== Types tests =====

    #[test]
    fn test_bm25_config_default() {
        let config = BM25Config::default();
        assert!((config.k1 - 1.2).abs() < f32::EPSILON);
        assert!((config.b - 0.75).abs() < f32::EPSILON);
    }

    #[test]
    fn test_text_field_def_defaults() {
        let field = TextFieldDef::new(bytes::Bytes::from_static(b"title"));
        assert_eq!(field.weight, 1.0);
        assert!(!field.nostem);
        assert!(!field.sortable);
        assert!(!field.noindex);
    }

    // ===== TextStore / TextIndex integration tests =====

    #[cfg(feature = "text-index")]
    mod store_tests {
        use super::super::store::{TextIndex, TextStore};
        use super::super::types::{BM25Config, TextFieldDef};
        use crate::protocol::Frame;
        use bytes::Bytes;

        /// Helper: create HSET-style args as [field1, value1, field2, value2, ...]
        fn hset_args(pairs: &[(&str, &str)]) -> Vec<Frame> {
            let mut args = Vec::new();
            for (field, value) in pairs {
                args.push(Frame::BulkString(Bytes::copy_from_slice(field.as_bytes())));
                args.push(Frame::BulkString(Bytes::copy_from_slice(value.as_bytes())));
            }
            args
        }

        fn make_title_body_index() -> TextIndex {
            let title_field = TextFieldDef {
                field_name: Bytes::from_static(b"title"),
                weight: 2.0,
                nostem: false,
                sortable: false,
                noindex: false,
            };
            let body_field = TextFieldDef::new(Bytes::from_static(b"body"));
            TextIndex::new(
                Bytes::from_static(b"article_idx"),
                vec![Bytes::from_static(b"doc:")],
                vec![title_field, body_field],
                BM25Config::default(),
            )
        }

        #[test]
        fn test_text_index_basic_document() {
            let mut idx = make_title_body_index();
            let args = hset_args(&[
                ("title", "Machine Learning for NLP"),
                (
                    "body",
                    "This article covers modern NLP techniques using deep learning",
                ),
            ]);
            let key = b"doc:1";
            let key_hash = xxhash_rust::xxh64::xxh64(key, 0);
            idx.index_document(key_hash, key, &args);

            assert_eq!(idx.num_docs(), 1, "should have 1 document");
            assert!(idx.num_terms() > 0, "should have indexed some terms");
            // Both fields should have stats
            assert_eq!(
                idx.field_stats[0].num_docs, 1,
                "title field should have 1 doc"
            );
            assert_eq!(
                idx.field_stats[1].num_docs, 1,
                "body field should have 1 doc"
            );
            assert!(
                idx.field_stats[0].total_field_length > 0,
                "title should have tokens"
            );
            assert!(
                idx.field_stats[1].total_field_length > 0,
                "body should have tokens"
            );
        }

        #[test]
        fn test_text_index_upsert_no_double_count() {
            let mut idx = make_title_body_index();
            let key = b"doc:1";
            let key_hash = xxhash_rust::xxh64::xxh64(key, 0);

            // First insert
            let args1 = hset_args(&[
                ("title", "Original Title"),
                ("body", "Original body content here"),
            ]);
            idx.index_document(key_hash, key, &args1);
            let avg_after_first = idx.field_stats[0].avg_doc_len();

            // Upsert same key_hash
            let args2 = hset_args(&[
                ("title", "Updated Title"),
                ("body", "Updated body content here with more words"),
            ]);
            idx.index_document(key_hash, key, &args2);

            assert_eq!(idx.num_docs(), 1, "upsert should not increase doc count");
            assert_eq!(
                idx.field_stats[0].num_docs, 1,
                "field stats num_docs should stay 1"
            );
            // avg_doc_len should reflect the new document, not accumulate old + new
            let avg_after_upsert = idx.field_stats[0].avg_doc_len();
            assert!(
                avg_after_upsert > 0.0,
                "avg_doc_len should be positive after upsert"
            );
            // The title lengths are similar so avg should be close (not doubled)
            assert!(
                (avg_after_upsert - avg_after_first).abs() < 5.0,
                "avg_doc_len should not drift significantly: first={}, upsert={}",
                avg_after_first,
                avg_after_upsert
            );
        }

        #[test]
        fn test_text_index_noindex_field() {
            let mut idx = TextIndex::new(
                Bytes::from_static(b"test_idx"),
                vec![],
                vec![
                    TextFieldDef::new(Bytes::from_static(b"title")),
                    TextFieldDef {
                        field_name: Bytes::from_static(b"internal"),
                        weight: 1.0,
                        nostem: false,
                        sortable: false,
                        noindex: true, // This field should NOT be indexed
                    },
                ],
                BM25Config::default(),
            );

            let args = hset_args(&[
                ("title", "Indexed Content"),
                ("internal", "This should not be indexed"),
            ]);
            let key_hash = xxhash_rust::xxh64::xxh64(b"key:1", 0);
            idx.index_document(key_hash, b"key:1", &args);

            // Title field should be indexed
            assert_eq!(idx.field_stats[0].num_docs, 1);
            assert!(idx.field_stats[0].total_field_length > 0);

            // NOINDEX field should have empty stats
            assert_eq!(idx.field_stats[1].num_docs, 0);
            assert_eq!(idx.field_stats[1].total_field_length, 0);
            assert_eq!(idx.field_postings[1].term_count(), 0);
        }

        /// An upsert leaves the index as if the document had been written
        /// whole: BM25 reads these statistics, so a drift moves every score.
        #[test]
        fn test_partial_upsert_keeps_other_fields_and_stats() {
            let hash = |k: &str| xxhash_rust::xxh64::xxh64(k.as_bytes(), 0);
            let build = |writes: &[&[(&str, &str)]]| {
                let mut idx = make_title_body_index();
                for w in writes {
                    idx.index_document(hash("k"), b"k", &hset_args(w));
                }
                let doc = idx.key_hash_to_doc_id[&hash("k")];
                let stats_of = |idx: &TextIndex| -> Vec<_> {
                    let stats = idx.field_stats.iter();
                    stats.map(|s| (s.num_docs, s.total_field_length)).collect()
                };
                let stats = stats_of(&idx);
                // What a boot computes from the persisted lengths.
                idx.recompute_field_stats();
                assert_eq!(stats_of(&idx), stats, "a restart moves no score");
                let lens: Vec<_> = (0..2).map(|f| idx.doc_field_lengths.get(doc, f)).collect();
                (stats, lens)
            };
            let whole = build(&[&[("title", "green apple"), ("body", "one two three")]]);
            for writes in [
                // Undeclared field, then one field at a time.
                &[
                    &[("title", "green apple"), ("body", "one two three")][..],
                    &[("x", "1")],
                ][..],
                &[&[("title", "green apple")], &[("body", "one two three")]],
                &[
                    &[("title", "old"), ("body", "one two three")],
                    &[("title", "green apple")],
                ],
                // Emptied (`HDEL`), then written again.
                &[
                    &[("title", "green apple"), ("body", "one two three")],
                    &[("body", "")],
                    &[("body", "one two three")],
                ],
            ] {
                assert_eq!(build(writes), whole, "{writes:?}");
            }
            let emptied = build(&[
                &[("title", "green apple"), ("body", "one two three")],
                &[("body", "")],
            ]);
            assert_eq!(emptied.0[1], (0, 0), "an emptied field counts for nothing");
        }

        #[test]
        fn test_text_index_multiple_documents() {
            let mut idx = make_title_body_index();

            for i in 0..5 {
                let key = format!("doc:{}", i);
                let title = format!("Article number {} about testing", i);
                let body = format!("Body content for article {} with some words", i);
                let args = hset_args(&[("title", &title), ("body", &body)]);
                let key_hash = xxhash_rust::xxh64::xxh64(key.as_bytes(), 0);
                idx.index_document(key_hash, key.as_bytes(), &args);
            }

            assert_eq!(idx.num_docs(), 5, "should have 5 documents");
            assert_eq!(idx.field_stats[0].num_docs, 5);
            assert_eq!(idx.field_stats[1].num_docs, 5);
        }

        #[test]
        fn test_text_store_prefix_matching() {
            let mut store = TextStore::new();
            let idx1 = TextIndex::new(
                Bytes::from_static(b"article_idx"),
                vec![Bytes::from_static(b"article:")],
                vec![TextFieldDef::new(Bytes::from_static(b"title"))],
                BM25Config::default(),
            );
            let idx2 = TextIndex::new(
                Bytes::from_static(b"blog_idx"),
                vec![Bytes::from_static(b"blog:")],
                vec![TextFieldDef::new(Bytes::from_static(b"title"))],
                BM25Config::default(),
            );

            store
                .create_index(Bytes::from_static(b"article_idx"), idx1)
                .expect("create");
            store
                .create_index(Bytes::from_static(b"blog_idx"), idx2)
                .expect("create");

            let matches = store.find_matching_index_names(b"article:1");
            assert_eq!(matches.len(), 1);
            assert_eq!(matches[0].as_ref(), b"article_idx");

            let matches = store.find_matching_index_names(b"blog:hello");
            assert_eq!(matches.len(), 1);
            assert_eq!(matches[0].as_ref(), b"blog_idx");

            let matches = store.find_matching_index_names(b"other:key");
            assert!(matches.is_empty(), "no prefix match for unrelated key");
        }

        #[test]
        fn test_text_store_duplicate_index() {
            let mut store = TextStore::new();
            let idx = TextIndex::new(
                Bytes::from_static(b"idx"),
                vec![],
                vec![TextFieldDef::new(Bytes::from_static(b"f"))],
                BM25Config::default(),
            );
            store
                .create_index(Bytes::from_static(b"idx"), idx)
                .expect("first create");

            let idx2 = TextIndex::new(
                Bytes::from_static(b"idx"),
                vec![],
                vec![TextFieldDef::new(Bytes::from_static(b"f"))],
                BM25Config::default(),
            );
            assert!(
                store
                    .create_index(Bytes::from_static(b"idx"), idx2)
                    .is_err()
            );
        }

        #[test]
        fn test_text_store_drop_index() {
            let mut store = TextStore::new();
            let idx = TextIndex::new(
                Bytes::from_static(b"idx"),
                vec![],
                vec![TextFieldDef::new(Bytes::from_static(b"f"))],
                BM25Config::default(),
            );
            store
                .create_index(Bytes::from_static(b"idx"), idx)
                .expect("create");
            assert_eq!(store.index_count(), 1);

            assert!(store.drop_index(b"idx"));
            assert_eq!(store.index_count(), 0);
            assert!(!store.drop_index(b"idx"));
        }

        #[test]
        fn test_text_store_empty_prefix_matches_all() {
            let mut store = TextStore::new();
            let idx = TextIndex::new(
                Bytes::from_static(b"all_idx"),
                vec![], // Empty prefix = match all
                vec![TextFieldDef::new(Bytes::from_static(b"title"))],
                BM25Config::default(),
            );
            store
                .create_index(Bytes::from_static(b"all_idx"), idx)
                .expect("create");

            let matches = store.find_matching_index_names(b"any:key");
            assert_eq!(matches.len(), 1, "empty prefix should match any key");
        }

        #[test]
        fn test_text_index_nostem_preserves_forms() {
            // NOSTEM field should NOT stem terms — "running" stays "running"
            let idx_stemmed = TextIndex::new(
                Bytes::from_static(b"stemmed_idx"),
                vec![],
                vec![TextFieldDef::new(Bytes::from_static(b"content"))],
                BM25Config::default(),
            );
            let idx_nostem = TextIndex::new(
                Bytes::from_static(b"nostem_idx"),
                vec![],
                vec![TextFieldDef {
                    field_name: Bytes::from_static(b"content"),
                    weight: 1.0,
                    nostem: true,
                    sortable: false,
                    noindex: false,
                }],
                BM25Config::default(),
            );

            let mut store = TextStore::new();
            store
                .create_index(Bytes::from_static(b"stemmed_idx"), idx_stemmed)
                .expect("create");
            store
                .create_index(Bytes::from_static(b"nostem_idx"), idx_nostem)
                .expect("create");

            let args = hset_args(&[("content", "running runs")]);
            let key_hash = xxhash_rust::xxh64::xxh64(b"doc:1", 0);

            // Index same document in both indexes
            store
                .get_index_mut(b"stemmed_idx")
                .expect("idx")
                .index_document(key_hash, b"doc:1", &args);
            store
                .get_index_mut(b"nostem_idx")
                .expect("idx")
                .index_document(key_hash, b"doc:1", &args);

            // Stemmed index: "running" and "runs" both become "run" -> 1 unique term
            let stemmed = store.get_index(b"stemmed_idx").expect("idx");
            // NOSTEM index: "running" and "runs" stay distinct -> 2 unique terms
            let nostem = store.get_index(b"nostem_idx").expect("idx");
            assert!(
                nostem.num_terms() > stemmed.num_terms(),
                "NOSTEM should have more unique terms ({}) than stemmed ({}) because 'running' and 'runs' stay distinct",
                nostem.num_terms(),
                stemmed.num_terms()
            );
        }

        #[test]
        fn test_text_index_three_docs_stats() {
            // Index 3 documents, verify num_docs==3, num_terms>0, avg_doc_len>0
            let mut idx = make_title_body_index();
            let docs = [
                (
                    "doc:1",
                    "Machine Learning",
                    "An introduction to ML techniques",
                ),
                (
                    "doc:2",
                    "Deep Learning",
                    "Neural networks and deep architectures",
                ),
                (
                    "doc:3",
                    "Natural Language",
                    "NLP processing with transformers",
                ),
            ];
            for (key, title, body) in &docs {
                let args = hset_args(&[("title", title), ("body", body)]);
                let key_hash = xxhash_rust::xxh64::xxh64(key.as_bytes(), 0);
                idx.index_document(key_hash, key.as_bytes(), &args);
            }

            assert_eq!(idx.num_docs(), 3, "should have 3 documents");
            assert!(idx.num_terms() > 0, "should have indexed terms");
            assert!(
                idx.field_stats[0].avg_doc_len() > 0.0,
                "title avg_doc_len should be > 0"
            );
            assert!(
                idx.field_stats[1].avg_doc_len() > 0.0,
                "body avg_doc_len should be > 0"
            );
            assert!(idx.total_posting_bytes() > 0, "posting bytes should be > 0");
        }

        /// Validates the fixed auto_index_hset guard: TEXT-only index with
        /// no matching vector indexes still triggers text indexing.
        #[test]
        fn test_auto_index_text_only_guard() {
            // Create a TextStore with a TEXT-only index
            let mut text_store = TextStore::new();
            let text_index = TextIndex::new(
                Bytes::from_static(b"testidx"),
                vec![Bytes::from_static(b"doc:")],
                vec![TextFieldDef::new(Bytes::from_static(b"title"))],
                BM25Config::default(),
            );
            text_store
                .create_index(Bytes::from_static(b"testidx"), text_index)
                .expect("create text index");

            // Create an empty VectorStore (no vector indexes at all)
            let mut vector_store = crate::vector::store::VectorStore::new();

            // Build HSET-style args: [key, field, value, ...] matching real RESP layout.
            // auto_index_hset receives args with key at args[0].
            let args = vec![
                Frame::BulkString(Bytes::from_static(b"doc:1")),
                Frame::BulkString(Bytes::from_static(b"title")),
                Frame::BulkString(Bytes::copy_from_slice(b"Machine Learning for NLP")),
            ];

            // Call auto_index_hset_public with empty VectorStore.
            // Return value (vector-insert tuples) irrelevant for text-only test.
            let _ = crate::shard::spsc_handler::auto_index_hset_public(
                &mut vector_store,
                &mut text_store,
                b"doc:1",
                &args,
                0,
            );

            // Verify TEXT indexing fired despite no vector index matches
            let idx = text_store.get_index(b"testidx").expect("index exists");
            assert_eq!(
                idx.num_docs(),
                1,
                "TEXT-only index should have 1 doc after HSET via auto_index_hset"
            );
            assert!(
                idx.num_terms() > 0,
                "TEXT-only index should have terms after HSET via auto_index_hset, got {}",
                idx.num_terms()
            );
        }
    }
}
