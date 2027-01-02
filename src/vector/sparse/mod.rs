//! Sparse vector storage with inverted posting lists.
//!
//! `InvertedIndex` holds the posting lists; `SparseStore` wraps it with
//! the documents' keys for the vector search layer.

pub mod inverted;
pub mod store;

pub use inverted::InvertedIndex;
pub use store::SparseStore;

#[cfg(test)]
mod tests {
    use super::*;

    fn u32_cmp(a: u32, b: u32) -> std::cmp::Ordering {
        a.cmp(&b)
    }

    // === InvertedIndex tests ===

    #[test]
    fn test_inverted_index_dot_product_search() {
        let mut idx = InvertedIndex::new();
        assert!(
            idx.dot_product_search(&[(0, 1.0)], 10, |_| true, u32_cmp)
                .is_empty()
        );
        let (a, _) = idx.insert(&[(0, 0.5), (1, 0.3)]);
        let (b, _) = idx.insert(&[(0, 0.8)]);
        let (c, _) = idx.insert(&[(1, 0.9)]);

        let query = [(0, 1.0f32), (1, 2.0f32)];
        let hits = idx.dot_product_search(&query, 10, |_| true, u32_cmp);
        assert_eq!(hits.iter().map(|h| h.0).collect::<Vec<_>>(), [c, a, b]);
        for (hit, want) in hits.iter().zip([1.8, 1.1, 0.8]) {
            assert!((hit.1 - want).abs() < 1e-6, "{hit:?} {want}");
        }
        assert!(
            idx.dot_product_search(&[(99, 1.0)], 10, |_| true, u32_cmp)
                .is_empty()
        );
    }

    #[test]
    fn test_inverted_index_top_k_limit() {
        let mut idx = InvertedIndex::new();
        for weight in 0..100 {
            idx.insert(&[(0, weight as f32)]);
        }
        let hits = idx.dot_product_search(&[(0, 1.0)], 5, |_| true, u32_cmp);
        let scores: Vec<f32> = hits.iter().map(|h| h.1).collect();
        assert_eq!(scores, [99.0, 98.0, 97.0, 96.0, 95.0]);
    }

    /// A dimension given twice keeps its last weight and counts once.
    #[test]
    fn test_inverted_index_repeated_dimension() {
        let mut idx = InvertedIndex::new();
        let (slot, dims) = idx.insert(&[(3, 1.0), (4, 1.0), (3, 5.0)]);
        assert_eq!(&*dims, [3, 4]);
        let hits = idx.dot_product_search(&[(3, 1.0)], 5, |_| true, u32_cmp);
        assert_eq!(hits, [(slot, 5.0)]);
        idx.remove(slot, &dims);
        assert_eq!(idx.entry_count(), 0);
        assert_eq!(idx.insert(&[(9, 1.0)]).0, slot);
    }

    /// Random inserts, overwrites and removals against an exact calculation.
    /// Stale entries and slots stay in proportion to the documents, and no
    /// entry is left once all are gone.
    #[test]
    fn test_sparse_store_churn_matches_model() {
        let mut state = 7u64;
        let mut rng = move |n: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % n
        };
        let mut store = SparseStore::new(1000);
        let mut model: std::collections::BTreeMap<u64, Vec<(u32, f32)>> = Default::default();
        for step in 0..20_000 {
            let hash = rng(200);
            if rng(4) == 0 {
                assert_eq!(store.remove(hash), model.remove(&hash).is_some());
            } else {
                // Dimensions 0..4 are in every document, the rest are rare.
                let mut pairs: Vec<(u32, f32)> =
                    (0..4).map(|d| (d, (rng(1000) + 1) as f32)).collect();
                let rare = 4 + rng(900) as u32;
                pairs.extend((0..3).map(|i| (rare + i, (rng(1000) + 1) as f32)));
                store.insert(hash, b"k", &pairs, 1).unwrap();
                model.insert(hash, pairs);
            }
            if step % 50 != 0 {
                continue;
            }
            let query = [(rng(4) as u32, 2.0f32), (4 + rng(900) as u32, 3.0)];
            let mut want: Vec<(u64, f32)> = model
                .iter()
                .filter_map(|(hash, pairs)| {
                    let parts = query.iter().flat_map(|q| {
                        pairs
                            .iter()
                            .filter(move |p| p.0 == q.0)
                            .map(move |p| q.1 * p.1)
                    });
                    Some((*hash, parts.reduce(|a, b| a + b)?))
                })
                .collect();
            let mut got: Vec<(u64, f32)> = store
                .search(&query, 1000, 0, |_| true)
                .iter()
                .map(|r| (r.key_hash, r.distance))
                .collect();
            assert!(got.windows(2).all(|w| w[0].1 >= w[1].1));
            want.sort_by_key(|h| h.0);
            got.sort_by_key(|h| h.0);
            assert_eq!(got, want, "step {step}");
            let (slots, entries, _) = store.index_size();
            assert!(
                slots <= 200 * 8 && entries <= 200 * 7 * 2,
                "{slots} {entries}"
            );
        }
        let full = store.resident_bytes();
        for hash in 0..200 {
            store.remove(hash);
        }
        let (_, entries, entry_bytes) = store.index_size();
        assert_eq!((entries, entry_bytes), (0, 0));
        assert!(store.resident_bytes() < full);
    }

    // === SparseStore tests ===

    #[test]
    fn test_sparse_store_insert_and_search() {
        let mut store = SparseStore::new(30000);
        let pairs = [(0, 0.5f32), (1, 0.3)];
        let doc_id = store.insert(1001, b"k", &pairs, 1).unwrap();
        assert_eq!(doc_id, 0);
        assert_eq!(store.len(), 1);

        let query = [(0, 1.0f32), (1, 2.0)];
        let results = store.search(&query, 10, 0, |_| true);
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].key_hash, 1001);
        // score = 0.5*1.0 + 0.3*2.0 = 1.1
        assert!((results[0].distance - 1.1).abs() < 1e-6);
    }

    /// Of equal scores the first keys are returned, whatever was written first.
    #[test]
    fn test_sparse_store_cuts_ties_by_key() {
        let mut store = SparseStore::new(10);
        for n in (0..12u64).rev() {
            let key = format!("d:{n:02}");
            store.insert(n, key.as_bytes(), &[(0, 1.0)], 1).unwrap();
        }
        let hits = store.search(&[(0, 1.0)], 10, 0, |_| true);
        let hashes: Vec<u64> = hits.iter().map(|h| h.key_hash).collect();
        assert_eq!(hashes, (0..10).collect::<Vec<_>>());
    }

    #[test]
    fn test_sparse_store_empty_search() {
        let store = SparseStore::new(30000);
        let results = store.search(&[(0, 1.0)], 10, 0, |_| true);
        assert!(results.is_empty());
    }

    #[test]
    fn test_sparse_store_upsert() {
        let mut store = SparseStore::new(30000);
        store.insert(1001, b"k", &[(0, 0.5)], 1).unwrap();
        // Upsert with new value
        store.insert(1001, b"k", &[(0, 0.9)], 1).unwrap();
        assert_eq!(store.len(), 1);
        let results = store.search(&[(0, 1.0)], 10, 0, |_| true);
        assert_eq!(results.len(), 1);
        assert!((results[0].distance - 0.9).abs() < 1e-6);
    }

    #[test]
    fn test_sparse_store_dim_validation() {
        let mut store = SparseStore::new(100);
        // Valid: dim 99 < max_dim 100
        assert!(store.insert(1, b"k", &[(99, 0.5)], 1).is_ok());
        // Invalid: dim 100 >= max_dim 100
        assert!(store.insert(2, b"k", &[(100, 0.5)], 1).is_err());
    }

    #[test]
    fn test_sparse_store_multiple_docs() {
        let mut store = SparseStore::new(30000);
        store.insert(100, b"k", &[(0, 0.5), (1, 0.3)], 1).unwrap();
        store.insert(200, b"k", &[(0, 0.8)], 1).unwrap();
        store.insert(300, b"k", &[(1, 0.9)], 1).unwrap();

        let results = store.search(&[(0, 1.0), (1, 2.0)], 10, 0, |_| true);
        assert_eq!(results.len(), 3);
        // doc 300: 0.9*2.0 = 1.8 (highest)
        assert_eq!(results[0].key_hash, 300);
        // doc 100: 0.5*1.0 + 0.3*2.0 = 1.1
        assert_eq!(results[1].key_hash, 100);
        // doc 200: 0.8*1.0 = 0.8
        assert_eq!(results[2].key_hash, 200);
    }

    /// A removed document, a filtered one and one written after the snapshot
    /// are not found; a value that is no sparse vector drops the old one.
    #[test]
    fn test_sparse_store_visibility() {
        let mut store = SparseStore::new(100);
        for (hash, key, lsn) in [(1, b"a", 10), (2, b"b", 20), (3, b"c", 30)] {
            store.insert(hash, key, &[(0, 1.0), (7, 2.0)], lsn).unwrap();
        }
        let found = |s: &SparseStore, as_of, skip| {
            let mut hits: Vec<u64> = s
                .search(&[(7, 1.0)], 10, as_of, |h| h != skip)
                .iter()
                .map(|r| r.key_hash)
                .collect();
            hits.sort_unstable();
            hits
        };
        assert_eq!(found(&store, 0, 0), [1, 2, 3]);
        assert_eq!(found(&store, 20, 0), [1, 2]);
        assert_eq!(found(&store, 0, 2), [1, 3]);
        assert_eq!(store.key(2).unwrap().as_ref(), b"b");
        assert!(store.remove(2) && !store.remove(2));
        assert_eq!(found(&store, 0, 0), [1, 3]);
        for bad in [&[][..], &[(0, f32::NAN)], &[(100, 1.0)]] {
            store.insert(3, b"c", &[(7, 1.0)], 40).unwrap();
            assert!(store.insert(3, b"c", bad, 50).is_err());
            assert_eq!(found(&store, 0, 0), [1]);
        }
    }
}
