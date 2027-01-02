//! SparseStore — wraps InvertedIndex with document identity for vector search.
//!
//! Provides insert + search for sparse vectors (e.g., SPLADE outputs).
//! It keeps each document's key itself: a document may have a sparse vector
//! and no dense one, and then the index's own key map does not know it.

use std::collections::HashMap;

use bytes::Bytes;

use crate::vector::sparse::inverted::InvertedIndex;
use crate::vector::types::{SearchResult, VectorId};

struct SparseDoc {
    key_hash: u64,
    key: Bytes,
    /// LSN of the write; an `AS_OF` search before it does not see the document.
    insert_lsn: u64,
    /// The dimensions the document is posted under.
    dims: Box<[u32]>,
}

/// Per-field sparse vector store backed by an inverted index.
///
/// One version per document: an `AS_OF` search finds neither the current
/// version of a document rewritten since, nor the one it replaced.
pub struct SparseStore {
    index: InvertedIndex,
    /// Maximum dimension index (e.g., 30000 for SPLADE vocabulary).
    max_dim: u32,
    docs: HashMap<u32, SparseDoc>,
    /// key_hash -> doc_id (for upsert detection).
    key_hash_to_doc: HashMap<u64, u32>,
    /// Next document ID to assign.
    next_doc_id: u32,
}

impl SparseStore {
    /// Create an empty sparse store with the given maximum dimension.
    pub fn new(max_dim: u32) -> Self {
        Self {
            index: InvertedIndex::new(),
            max_dim,
            docs: HashMap::new(),
            key_hash_to_doc: HashMap::new(),
            next_doc_id: 0,
        }
    }

    /// Give the document `key` this sparse vector, replacing the one it had.
    ///
    /// Each pair is (dimension_index, weight). On an error (no pairs, a
    /// dimension not below `max_dim`, a weight that is not finite) the
    /// document is left without one: its field no longer holds what was
    /// indexed before.
    pub fn insert(
        &mut self,
        key_hash: u64,
        key: &[u8],
        pairs: &[(u32, f32)],
        insert_lsn: u64,
    ) -> Result<u32, &'static str> {
        self.remove(key_hash);
        if pairs.is_empty() {
            return Err("sparse vector is not pairs of u32+f32");
        }
        if pairs.iter().any(|&(dim, _)| dim >= self.max_dim) {
            return Err("sparse dimension index exceeds max_dim");
        }
        if pairs.iter().any(|(_, weight)| !weight.is_finite()) {
            return Err("sparse weight is not finite");
        }

        let doc_id = self.next_doc_id;
        self.next_doc_id += 1;
        for &(dim, weight) in pairs {
            self.index.insert(dim, doc_id, weight);
        }
        self.docs.insert(
            doc_id,
            SparseDoc {
                key_hash,
                key: Bytes::copy_from_slice(key),
                insert_lsn,
                dims: pairs.iter().map(|p| p.0).collect(),
            },
        );
        self.key_hash_to_doc.insert(key_hash, doc_id);
        Ok(doc_id)
    }

    /// Forget a document. Returns whether it was there.
    pub fn remove(&mut self, key_hash: u64) -> bool {
        let Some(doc_id) = self.key_hash_to_doc.remove(&key_hash) else {
            return false;
        };
        if let Some(doc) = self.docs.remove(&doc_id) {
            self.index.remove_doc(doc_id, doc.dims.iter().copied());
        }
        true
    }

    /// The `top_k` documents with the highest dot product, best first, among
    /// those visible at `as_of_lsn` (0: now) whose key hash `keep` accepts.
    ///
    /// `distance` is the raw dot product: higher is more similar.
    pub fn search(
        &self,
        query_pairs: &[(u32, f32)],
        top_k: usize,
        as_of_lsn: u64,
        keep: impl Fn(u64) -> bool,
    ) -> Vec<SearchResult> {
        let scored = self.index.dot_product_search(query_pairs, top_k, |id| {
            self.docs
                .get(&id)
                .is_some_and(|d| (as_of_lsn == 0 || d.insert_lsn <= as_of_lsn) && keep(d.key_hash))
        });
        scored
            .into_iter()
            .filter_map(|(doc_id, score)| {
                let key_hash = self.docs.get(&doc_id)?.key_hash;
                Some(SearchResult::with_key_hash(
                    score,
                    VectorId(doc_id),
                    key_hash,
                ))
            })
            .collect()
    }

    /// The key of a document this store holds.
    pub fn key(&self, key_hash: u64) -> Option<&Bytes> {
        let doc_id = self.key_hash_to_doc.get(&key_hash)?;
        self.docs.get(doc_id).map(|d| &d.key)
    }

    /// Number of documents in the store.
    pub fn len(&self) -> usize {
        self.key_hash_to_doc.len()
    }

    /// Returns true if the store is empty.
    pub fn is_empty(&self) -> bool {
        self.key_hash_to_doc.is_empty()
    }

    /// Maximum dimension index for this store.
    pub fn max_dim(&self) -> u32 {
        self.max_dim
    }
}
