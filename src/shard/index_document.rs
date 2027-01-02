//! A keyspace value as the search indexes see it.
//!
//! An index covers either hashes or JSON documents (`FT.CREATE … ON`), and
//! both reach the indexer as `key field value …`. A hash is that already; a
//! JSON document becomes it once per index, through the index's
//! [`JsonSchema`]. Everything that reads the keyspace on behalf of an index
//! (the write path, `FT.CREATE` over older documents, boot recovery, a
//! replica's first sync) goes through a [`Document`], so none of them can
//! forget one of the two kinds.

use std::borrow::Cow;
use std::sync::Arc;

use bytes::Bytes;

use crate::json::schema::JsonSchema;
use crate::protocol::Frame;
use crate::shard::recovery_rescan::hash_rescan_args;
use crate::shard::spsc_handler::{find_vector_blob, index_hash_into};
use crate::storage::compact_value::RedisValueRef;
use crate::text::store::TextStore;
use crate::vector::store::VectorStore;

/// A value some index may cover.
pub(crate) enum Document {
    /// `key field value …`.
    Hash(Vec<Frame>),
    Json(Box<serde_json::Value>),
}

impl Document {
    /// `None` for a value of another type, or a hash with no live field.
    pub(crate) fn of(key: &[u8], value: RedisValueRef<'_>, now_ms: u64) -> Option<Self> {
        match value {
            RedisValueRef::Json(text) => match crate::json::parse(text) {
                Ok(doc) => Some(Self::Json(Box::new(doc))),
                Err(e) => {
                    tracing::error!("a stored JSON document does not parse: {e}");
                    None
                }
            },
            other => hash_rescan_args(key, other, now_ms).map(Self::Hash),
        }
    }

    /// The fields an index with `schema` (`None`: an index of hashes) takes
    /// from this document. `None` when the document is not for that index:
    /// the other kind, or JSON that does not fit the schema.
    pub(crate) fn fields(
        &self,
        key: &[u8],
        schema: Option<&JsonSchema>,
    ) -> Option<Cow<'_, [Frame]>> {
        match (self, schema) {
            (Self::Hash(args), None) => Some(Cow::Borrowed(args)),
            (Self::Json(doc), Some(schema)) => schema.project(key, doc).map(Cow::Owned),
            _ => None,
        }
    }
}

/// The names of the `ON JSON` indexes of database `db_index` that cover `key`.
pub(crate) fn json_indexes(
    text_store: &TextStore,
    key: &[u8],
    db_index: u8,
) -> Vec<(Bytes, Arc<JsonSchema>)> {
    text_store
        .find_matching_index_names_for_db(key, db_index)
        .into_iter()
        .filter_map(|name| {
            let schema = text_store.json_schema(&name)?.clone();
            Some((name, schema))
        })
        .collect()
}

/// Forget the vectors of `key` in the fields after the first that `args`, the
/// whole document, no longer has. Indexing replaces only what it is given.
fn drop_absent_vectors(vector_store: &mut VectorStore, name: &[u8], key: &[u8], args: &[Frame]) {
    let Some(idx) = vector_store.get_index(name) else {
        return;
    };
    let absent = idx.meta.vector_fields.iter().skip(1);
    for f in
        absent.filter(|f| find_vector_blob(args, &f.field_name, f.dimension as usize).is_none())
    {
        idx.tombstone_key_in_field(&f.field_name, key);
    }
}

/// Derive `key`'s documents in every `ON JSON` index that covers it from
/// `doc`, the value the key holds now. The caller has taken the previous ones
/// out of the text planes; the previous vector is tombstoned here, or kept for
/// `AS_OF` under the new one.
pub(crate) fn index_json(
    vector_store: &mut VectorStore,
    text_store: &mut TextStore,
    key: &[u8],
    doc: &Document,
    db_index: u8,
) {
    for (name, schema) in json_indexes(text_store, key, db_index) {
        let fields = doc.fields(key, Some(&schema));
        let carries_vector = fields.as_ref().is_some_and(|args| {
            vector_store.get_index(&name).is_some_and(|idx| {
                idx.meta.vector_fields.first().is_some_and(|f| {
                    find_vector_blob(args, &f.field_name, f.dimension as usize).is_some()
                })
            })
        });
        if !carries_vector {
            vector_store.mark_deleted_for_key_in_index(&name, key);
        }
        if let Some(args) = fields {
            if carries_vector {
                drop_absent_vectors(vector_store, &name, key, &args);
            }
            index_hash_into(vector_store, text_store, key, &args, db_index, &name);
        }
    }
}
