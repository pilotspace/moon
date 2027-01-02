//! Keeps the sparse vectors of an index in step with the hashes it covers.
//!
//! Called from the same hooks as the dense vectors and the text planes, so
//! every path that indexes a hash write also indexes its SPARSE fields.

use bytes::Bytes;

use crate::command::vector_search::ft_search::parse_sparse_query_blob;
use crate::protocol::Frame;
use crate::vector::store::VectorIndex;

/// Index the SPARSE fields among `args` (`key f1 v1 …`). With `whole` they are
/// all the hash has, so a field they do not name is gone. Returns whether
/// anything changed.
pub(crate) fn index_fields(
    idx: &mut VectorIndex,
    key: &[u8],
    args: &[Frame],
    key_hash: u64,
    insert_lsn: u64,
    whole: bool,
) -> bool {
    let mut changed = false;
    for (field, store) in &mut idx.sparse_stores {
        // The last value wins, as in the hash.
        let value = args
            .get(1..)
            .unwrap_or_default()
            .chunks_exact(2)
            .rev()
            .find_map(|pair| match pair {
                [Frame::BulkString(name), Frame::BulkString(value)] if name == field => Some(value),
                _ => None,
            });
        changed |= match value {
            Some(value) => {
                let pairs = parse_sparse_query_blob(value);
                let held = store.key(key_hash).is_some();
                // A value that is no sparse vector is not indexed, like a
                // dense one of the wrong length.
                store.insert(key_hash, key, &pairs, insert_lsn).is_ok() || held
            }
            None => whole && store.remove(key_hash),
        };
    }
    changed
}

/// Forget the sparse vectors `key_hash` had in `fields` (`HDEL`).
pub(crate) fn remove_fields(idx: &mut VectorIndex, key_hash: u64, fields: &[Bytes]) -> bool {
    let mut changed = false;
    for (field, store) in &mut idx.sparse_stores {
        if fields.contains(field) {
            changed |= store.remove(key_hash);
        }
    }
    changed
}
