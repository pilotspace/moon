use std::collections::{BTreeMap, HashMap};
use std::ops::Bound;

use bytes::Bytes;
use ordered_float::OrderedFloat;
use roaring::RoaringBitmap;

use super::expression::FilterExpr;
use super::payload_schema::PayloadSchema;

/// Resolves a KNN `TextMatch` filter on a BM25-owned (declared TEXT) field
/// to the matching global ids, through the index's BM25 plane (moon#1194).
/// `None` = no text plane reachable (the filter then matches nothing).
pub type Bm25TextResolver<'a> = &'a dyn Fn(&Bytes, &[Bytes]) -> Option<RoaringBitmap>;

/// Suffixes geo fields are recorded under in the forward index -- see
/// [`PayloadIndex::insert_geo`] and [`PayloadIndex::remove_field`].
const GEO_LAT_SUFFIX: &[u8] = b"__lat";
const GEO_LON_SUFFIX: &[u8] = b"__lon";

/// Stack capacity for the `{field}__lat` / `{field}__lon` scratch key
/// `remove_field` builds to check for a geo entry, sized for real-world field
/// names (`location`, `warehouse_coords`, ...) plus the 5-byte suffix. A
/// longer field name still works correctly -- the `SmallVec` spills to the
/// heap -- it just loses the zero-allocation fast path.
const GEO_SUBFIELD_INLINE_CAP: usize = 48;

/// An owned key for `map`: the stored key's allocation when an equal key is
/// already present (refcount bump), else a fresh exact-size copy — never the
/// caller's slice, which may be a view into a shared RESP read buffer
/// (moon#1194, see [`PayloadIndex::insert_tag`]).
fn owned_key<V>(map: &HashMap<Bytes, V>, key: &Bytes) -> Bytes {
    match map.get_key_value(key) {
        Some((stored, _)) => stored.clone(),
        None => Bytes::copy_from_slice(key),
    }
}

/// Longest TAG value indexed, the same bound the text engine applies.
const MAX_DECLARED_TAG_LEN: usize = 4096;

/// Whether any TAG filter can ever select a document by this exact stored
/// value (moon#1194).
///
/// The only producer of `FilterExpr::TagEq` is the FT.SEARCH filter parser
/// (`command::vector_search::ft_search::parse`): a `@field:{...}` value that
/// contains a space becomes a full-text `TextMatch` instead, and the parsed
/// value is UTF-8. So a stored value containing `b' '`, or one that is not
/// valid UTF-8, is unreachable through the tag index — indexing it (one
/// inverted-map entry keyed by the whole value plus a forward-map entry per
/// document; ~2 KB+ for a RAG `content` field) only cost memory. Skipping it
/// changes no query result. Full-text matching of such values is untouched
/// (it goes through the text index).
///
/// A declared TAG field is the exception: an escaped `{New\ York}` does parse
/// as a tag, and [`PayloadIndex::insert_declared_tag`] indexes such values.
pub fn tag_value_is_matchable(value: &[u8]) -> bool {
    !value.contains(&b' ') && std::str::from_utf8(value).is_ok()
}

/// Whether HASH string fields are ALSO indexed into the payload full-text
/// index that serves `@field:{multi word}` (`TextMatch`) filters in vector
/// KNN queries (moon#1194). Default on (unchanged behavior). The process-wide
/// opt-out `MOON_VECTOR_PAYLOAD_TEXT=off` (also `0`/`none`) drops that
/// index — typically the largest per-document cost of a RAG-shaped vector
/// index — for deployments that never use `TextMatch` filters in vector
/// queries (full-text search through FT.SEARCH's BM25 plane is unaffected);
/// with it off, a `TextMatch` filter that would need this index is REFUSED
/// (moon#1226 — it used to match no document, silently; see
/// `super::text_match_refusal`), and FT.INFO reports the setting as
/// `payload_text_index`. Read once.
pub fn payload_text_index_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        payload_text_flag(std::env::var("MOON_VECTOR_PAYLOAD_TEXT").ok().as_deref())
    })
}

/// `MOON_VECTOR_PAYLOAD_TEXT` value → enabled? Unset or anything but an
/// explicit off-switch keeps the HEAD behaviour (enabled).
fn payload_text_flag(v: Option<&str>) -> bool {
    !matches!(
        v.map(str::trim).map(str::to_ascii_lowercase).as_deref(),
        Some("off") | Some("0") | Some("none") | Some("false") | Some("no")
    )
}

/// The values one document wrote to one field.
///
/// `SmallVec<[_; 1]>` because the overwhelmingly common case is a document
/// holding exactly one value per field; a multi-value tag field stays correct,
/// it just spills to the heap.
#[derive(Default, Clone)]
struct DocFieldValues {
    tags: smallvec::SmallVec<[Bytes; 1]>,
    numerics: smallvec::SmallVec<[OrderedFloat<f64>; 1]>,
}

/// Payload index maintaining Roaring bitmaps per tag value and numeric value.
///
/// Each field gets its own index: tags use `HashMap<value, bitmap>`,
/// numerics use `BTreeMap<value, bitmap>` for efficient range queries.
pub struct PayloadIndex {
    /// field_name -> { tag_value -> bitmap of internal_ids }
    tag_indexes: HashMap<Bytes, HashMap<Bytes, RoaringBitmap>>,
    /// field_name -> { numeric_value -> bitmap of internal_ids }
    numeric_indexes: HashMap<Bytes, BTreeMap<OrderedFloat<f64>, RoaringBitmap>>,
    /// FORWARD index: internal_id -> field -> the values that document wrote.
    ///
    /// moon#614. Retiring a document used to walk EVERY distinct value bitmap
    /// in the field, because nothing recorded which ones the document was
    /// actually in — `O(distinct values)` per document regardless of how many
    /// values that document had, so `O(n^2)` across a bulk update of a
    /// high-cardinality field (`sku`, `price`, any coordinate). This makes the
    /// retire path proportional to what the document actually wrote.
    ///
    /// Same remedy as moon#613 applied to the text index, and the memory
    /// trade-off is the same and worth stating: one entry per
    /// (document, field) that was written, holding the values themselves.
    /// Tag values are `Bytes`, so they share the buffer already stored as the
    /// key of `tag_indexes`; numerics are 8 bytes each.
    doc_values: HashMap<u32, HashMap<Bytes, DocFieldValues>>,
    /// Full-text indexes (feature-gated behind `text-index`)
    #[cfg(feature = "text-index")]
    text_indexes: crate::vector::filter::text_index::TextIndex,
    /// Schema-aware indexing policy (moon#1194, opt-in — see
    /// `payload_schema`). `None`: every field is indexed (HEAD behaviour).
    schema: Option<PayloadSchema>,
    /// How each declared TAG field splits and folds its values; see
    /// [`Self::insert_declared_tag`].
    tag_rules: Vec<TagRule>,
}

/// The FT.CREATE options of a declared TAG field that decide what a
/// `@field:{value}` filter matches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TagRule {
    pub field: Bytes,
    pub separator: u8,
    pub case_sensitive: bool,
}

impl PayloadIndex {
    /// Create an empty payload index that indexes every field.
    pub fn new() -> Self {
        Self::with_schema(None)
    }

    /// Create an empty payload index with a schema-aware policy (moon#1194):
    /// `Some` indexes only the declared fields, `None` is [`Self::new`].
    pub fn with_schema(schema: Option<PayloadSchema>) -> Self {
        Self {
            tag_indexes: HashMap::new(),
            numeric_indexes: HashMap::new(),
            doc_values: HashMap::new(),
            #[cfg(feature = "text-index")]
            text_indexes: crate::vector::filter::text_index::TextIndex::new(),
            schema,
            tag_rules: Vec::new(),
        }
    }

    /// Adopt the declared TAG fields' rules. Called ahead of every document
    /// insert with the index's own declarations, so a recovered index learns
    /// them with its first document; a no-op when nothing changed.
    pub fn set_tag_rules(&mut self, rules: impl Iterator<Item = TagRule> + Clone) {
        if !self.tag_rules.iter().cloned().eq(rules.clone()) {
            self.tag_rules = rules.collect();
        }
    }

    fn tag_rule(&self, field: &[u8]) -> Option<&TagRule> {
        self.tag_rules
            .iter()
            .find(|r| r.field.eq_ignore_ascii_case(field))
    }

    /// Index `value` under a declared TAG field the way RediSearch does: split
    /// on the field's separator, trimmed, case-folded unless CASESENSITIVE.
    ///
    /// Without this the value was classified by what it LOOKS like, so a TAG
    /// holding `123` was numeric-only and `@user_id:{123}` matched nothing,
    /// and neither `a,b` nor `New York` nor a different letter case matched.
    /// A no-op for an undeclared field.
    pub fn insert_declared_tag(&mut self, field: &Bytes, value: &Bytes, internal_id: u32) {
        let Some(rule) = self.tag_rule(field) else {
            return;
        };
        if value.len() > MAX_DECLARED_TAG_LEN {
            return;
        }
        let (separator, fold) = (rule.separator, !rule.case_sensitive);
        for part in value.split(|b| *b == separator) {
            let part = part.trim_ascii();
            if part.is_empty() {
                continue;
            }
            let token = if fold && part.iter().any(u8::is_ascii_uppercase) {
                Bytes::from(part.to_ascii_lowercase())
            } else {
                value.slice_ref(part)
            };
            self.insert_tag(field, &token, internal_id);
        }
    }

    /// The documents whose `field` holds the tag `value`.
    fn tag_bitmap(&self, field: &Bytes, value: &Bytes) -> RoaringBitmap {
        let Some(values) = self.tag_indexes.get(field) else {
            return RoaringBitmap::new();
        };
        let mut hits = values.get(value).cloned().unwrap_or_default();
        if value.iter().any(u8::is_ascii_uppercase)
            && self.tag_rule(field).is_some_and(|r| !r.case_sensitive)
        {
            if let Some(folded) = values.get(value.to_ascii_lowercase().as_slice()) {
                hits |= folded;
            }
        }
        hits
    }

    /// The error `expr` must answer on THIS index instead of a silently empty
    /// result (moon#1226): some `TextMatch` node targets a field whose only
    /// route is the payload text index, and that index is unavailable
    /// (`super::text_match_refusal`). A declared TEXT field under the
    /// schema-aware policy is answered by the BM25 plane and never refused.
    pub fn text_match_refusal(&self, expr: &FilterExpr) -> Option<&'static [u8]> {
        use super::text_match_refusal::{payload_text_unavailable, text_match_refusal_with};
        text_match_refusal_with(expr, payload_text_unavailable(), |field| {
            cfg!(feature = "text-index")
                && self.schema.as_ref().is_some_and(|s| s.is_bm25_text(field))
        })
    }

    /// The schema-aware policy, if this index has one.
    pub fn schema(&self) -> Option<&PayloadSchema> {
        self.schema.as_ref()
    }

    /// Whether any document has a tag, numeric, or payload-text entry for
    /// `field` (introspection for tests and diagnostics; not a query path).
    pub fn holds_field(&self, field: &Bytes) -> bool {
        #[cfg(feature = "text-index")]
        let text = self.text_indexes.vocabulary_len(field) > 0;
        #[cfg(not(feature = "text-index"))]
        let text = false;
        self.tag_indexes.get(field).is_some_and(|m| !m.is_empty())
            || self
                .numeric_indexes
                .get(field)
                .is_some_and(|m| !m.is_empty())
            || text
    }

    /// Tag / numeric / geo indexing allowed for `field` under the policy.
    #[inline]
    fn indexes_filterable(&self, field: &[u8]) -> bool {
        self.schema
            .as_ref()
            .is_none_or(|s| s.indexes_filterable(field))
    }

    /// Payload full-text indexing allowed for `field` under the policy.
    #[cfg(feature = "text-index")]
    #[inline]
    fn indexes_text(&self, field: &[u8]) -> bool {
        self.schema.as_ref().is_none_or(|s| s.indexes_text(field))
    }

    /// Insert a tag value for the given internal vector ID.
    ///
    /// Field names and values are stored as OWNED copies, interned per
    /// index (moon#1194): the auto-index path hands in zero-copy slices of
    /// the connection's RESP read buffer (`parse` → `split_to().freeze()` →
    /// `slice()`), and storing such a slice — which the forward map did for
    /// EVERY document — pinned that whole shared read-buffer allocation for
    /// the document's lifetime. The forward entry now shares the inverted
    /// map's key allocation instead of holding a second reference.
    pub fn insert_tag(&mut self, field: &Bytes, value: &Bytes, internal_id: u32) {
        if !self.indexes_filterable(field) {
            return;
        }
        let fk = owned_key(&self.tag_indexes, field);
        let values = self.tag_indexes.entry(fk.clone()).or_default();
        let vk = owned_key(values, value);
        values.entry(vk.clone()).or_default().insert(internal_id);
        // Forward index (moon#614). Deduped: re-inserting the same value for
        // the same document is idempotent in the bitmap, so it must be
        // idempotent here too or the retire list grows without bound.
        let slot = self
            .doc_values
            .entry(internal_id)
            .or_default()
            .entry(fk)
            .or_default();
        if !slot.tags.contains(value) {
            slot.tags.push(vk);
        }
    }

    /// Insert a numeric value for the given internal vector ID. Field names
    /// are owned + interned (see [`Self::insert_tag`]).
    pub fn insert_numeric(&mut self, field: &Bytes, value: f64, internal_id: u32) {
        if self.indexes_filterable(field) {
            self.insert_numeric_unchecked(field, value, internal_id);
        }
    }

    /// [`Self::insert_numeric`] without the schema check — `insert_geo`'s
    /// `{field}__lat` / `{field}__lon` sub-fields are admitted by their base
    /// field's declaration, not their own names.
    fn insert_numeric_unchecked(&mut self, field: &Bytes, value: f64, internal_id: u32) {
        let fk = owned_key(&self.numeric_indexes, field);
        self.numeric_indexes
            .entry(fk.clone())
            .or_default()
            .entry(OrderedFloat(value))
            .or_default()
            .insert(internal_id);
        // Forward index (moon#614). `insert_geo` routes through here for
        // `{field}__lat` / `{field}__lon`, so geo sub-fields are recorded under
        // their own names with no extra bookkeeping.
        let slot = self
            .doc_values
            .entry(internal_id)
            .or_default()
            .entry(fk)
            .or_default();
        let v = OrderedFloat(value);
        if !slot.numerics.contains(&v) {
            slot.numerics.push(v);
        }
    }

    /// Insert geo coordinates for the given internal vector ID.
    ///
    /// Stores lat/lon as two separate numeric sub-fields (`{field}__lat` and `{field}__lon`)
    /// so that range queries can produce candidate bitmaps before Haversine post-filter.
    pub fn insert_geo(&mut self, field: &Bytes, lat: f64, lon: f64, internal_id: u32) {
        if !self.indexes_filterable(field) {
            return;
        }
        let field_str = std::str::from_utf8(field).unwrap_or("");
        let lat_field = Bytes::from(format!("{field_str}__lat"));
        let lon_field = Bytes::from(format!("{field_str}__lon"));
        self.insert_numeric_unchecked(&lat_field, lat, internal_id);
        self.insert_numeric_unchecked(&lon_field, lon, internal_id);
    }

    /// Insert a text value into the full-text index for the given field and internal vector ID.
    ///
    /// Feature-gated: no-op when `text-index` feature is disabled.
    #[cfg(feature = "text-index")]
    pub fn insert_text(&mut self, field: &Bytes, text: &[u8], internal_id: u32) {
        if self.indexes_text(field) {
            self.text_indexes.insert(field, text, internal_id);
        }
    }

    /// Insert a text value into the full-text index through an analysis
    /// shared with the BM25 text plane for the same HSET (moon#885).
    ///
    /// Same result as [`insert_text`](Self::insert_text); the normalize +
    /// segment pass and any stems the text plane already computed for
    /// `value` are reused instead of repeated. Non-UTF8 values are skipped,
    /// as before.
    #[cfg(feature = "text-index")]
    pub fn insert_text_shared(
        &mut self,
        field: &Bytes,
        value: &Bytes,
        internal_id: u32,
        cache: &mut crate::text::analyzer::AnalysisCache,
    ) {
        if !self.indexes_text(field) {
            return;
        }
        if let Some(analysis) = cache.get_or_segment(value) {
            self.text_indexes
                .insert_terms(field, analysis.english_terms(), internal_id);
        }
    }

    /// Shared-analysis insert (stub when feature disabled).
    #[cfg(not(feature = "text-index"))]
    pub fn insert_text_shared(
        &mut self,
        _field: &Bytes,
        _value: &Bytes,
        _internal_id: u32,
        _cache: &mut crate::text::analyzer::AnalysisCache,
    ) {
        // No-op: text-index feature not enabled
    }

    /// Insert a text value into the full-text index (stub when feature disabled).
    #[cfg(not(feature = "text-index"))]
    pub fn insert_text(&mut self, _field: &Bytes, _text: &[u8], _internal_id: u32) {
        // No-op: text-index feature not enabled
    }

    /// Retire `internal_id` from ONE field's bitmaps, and from that field's geo
    /// sub-fields (`{field}__lat`, `{field}__lon`) if it is a geo field.
    ///
    /// `O(values this document wrote to the field)` — effectively O(1), since a
    /// document almost always holds one value per field. It used to be
    /// `O(distinct values in the field)`: with no record of which bitmaps the
    /// document was in, it visited all of them (moon#614). That is fine for
    /// `color` or `status` and quadratic for `sku` or `price`, where the
    /// distinct-value count grows with the corpus.
    ///
    /// Emptied bitmaps are dropped rather than left behind. Retaining them is
    /// how the pre-fix text index grew without bound (moon#613): a field that
    /// had once seen a million values kept paying for all million on every
    /// later retire and every search miss, long after the documents were gone.
    ///
    /// This runs once per HSET field on `update_metadata_only`'s fast path
    /// (`src/shard/spsc_handler.rs`), which every-boot recovery drives hard —
    /// so the geo sub-field lookup below is a stack-only `SmallVec` key rather
    /// than the two `format!` heap allocations this used to pay on EVERY call,
    /// for EVERY field, whether or not that field (or even that document) is
    /// geo. `Bytes: Borrow<[u8]>` means the forward-index lookup only needs a
    /// `&[u8]`, so the candidate key never needs to become an owned `Bytes`
    /// unless the field name is long enough to spill the `SmallVec` to the
    /// heap.
    pub fn remove_field(&mut self, field: &Bytes, internal_id: u32) {
        if let Some(fields) = self.doc_values.get_mut(&internal_id) {
            let field_bytes: &[u8] = field.as_ref();
            if let Some(values) = fields.remove(field_bytes) {
                Self::retire_values(
                    &mut self.tag_indexes,
                    &mut self.numeric_indexes,
                    field_bytes,
                    &values,
                    internal_id,
                );
            }

            // Geo sub-fields are recorded in the forward index under
            // `{field}__lat` / `{field}__lon`. Built once on the stack and
            // reused for both suffixes -- no allocation unless `field` is
            // long enough to spill `GEO_SUBFIELD_INLINE_CAP`.
            //
            // `insert_geo` derives that prefix from
            // `str::from_utf8(field).unwrap_or("")`: a non-UTF8 field name
            // silently collapses to an empty prefix there, so this lookup
            // must use the exact same prefix, or a non-UTF8 geo field's
            // entries never get retired.
            let geo_prefix: &[u8] = if std::str::from_utf8(field_bytes).is_ok() {
                field_bytes
            } else {
                b""
            };
            let mut key: smallvec::SmallVec<[u8; GEO_SUBFIELD_INLINE_CAP]> =
                smallvec::SmallVec::with_capacity(geo_prefix.len() + GEO_LAT_SUFFIX.len());
            key.extend_from_slice(geo_prefix);
            for suffix in [GEO_LAT_SUFFIX, GEO_LON_SUFFIX] {
                key.truncate(geo_prefix.len());
                key.extend_from_slice(suffix);
                if let Some(values) = fields.remove(key.as_slice()) {
                    Self::retire_values(
                        &mut self.tag_indexes,
                        &mut self.numeric_indexes,
                        key.as_slice(),
                        &values,
                        internal_id,
                    );
                }
            }

            if fields.is_empty() {
                self.doc_values.remove(&internal_id);
            }
        }

        #[cfg(feature = "text-index")]
        self.text_indexes.remove_field(field, internal_id);
    }

    /// Whether `internal_id` has a value of any kind in `field`.
    pub fn holds(&self, field: &[u8], internal_id: u32) -> bool {
        let stored = self
            .doc_values
            .get(&internal_id)
            .is_some_and(|doc| doc.contains_key(field));
        #[cfg(feature = "text-index")]
        let stored = stored || self.text_indexes.holds(field, internal_id);
        stored
    }

    /// Give document version `to` the values version `from` holds in every
    /// field except those `rewritten` names.
    ///
    /// An `HSET` that replaces a document's vector gives it a new id; the
    /// fields that command did not name still describe the document. `from`
    /// keeps its values: older snapshots still read it. Call before `to`'s own
    /// fields are inserted.
    pub fn carry_over(&mut self, from: u32, to: u32, rewritten: impl Fn(&[u8]) -> bool) {
        let keep = |field: &[u8]| {
            // Geo values live under `{field}__lat` / `{field}__lon`.
            let base = field
                .strip_suffix(GEO_LAT_SUFFIX)
                .or_else(|| field.strip_suffix(GEO_LON_SUFFIX));
            !rewritten(field) && !base.is_some_and(&rewritten)
        };
        let fields: Vec<(Bytes, DocFieldValues)> = match self.doc_values.get(&from) {
            Some(doc) => doc
                .iter()
                .filter(|(f, _)| keep(f))
                .map(|(f, v)| (f.clone(), v.clone()))
                .collect(),
            None => Vec::new(),
        };
        for (field, values) in &fields {
            for tag in &values.tags {
                if let Some(bm) = self.tag_indexes.get_mut(field).and_then(|t| t.get_mut(tag)) {
                    bm.insert(to);
                }
            }
            for n in &values.numerics {
                if let Some(bm) = self
                    .numeric_indexes
                    .get_mut(field)
                    .and_then(|t| t.get_mut(n))
                {
                    bm.insert(to);
                }
            }
        }
        if !fields.is_empty() {
            self.doc_values.entry(to).or_default().extend(fields);
        }
        #[cfg(feature = "text-index")]
        self.text_indexes.carry_over(from, to, keep);
    }

    /// Retire `internal_id` from every field it was written to (vector deletion).
    ///
    /// `O(values this document wrote)`, was `O(fields * distinct values)`.
    pub fn remove(&mut self, internal_id: u32) {
        if let Some(fields) = self.doc_values.remove(&internal_id) {
            for (f, values) in &fields {
                Self::retire_values(
                    &mut self.tag_indexes,
                    &mut self.numeric_indexes,
                    f,
                    values,
                    internal_id,
                );
            }
        }
        #[cfg(feature = "text-index")]
        self.text_indexes.remove(internal_id);
    }

    /// Drop `internal_id` from exactly the bitmaps named by `values`, and drop
    /// any bitmap (and any field map) the removal left empty.
    ///
    /// Free function over the two maps rather than `&mut self`, so the caller
    /// can hold a borrow of `doc_values` across the call.
    fn retire_values(
        tag_indexes: &mut HashMap<Bytes, HashMap<Bytes, RoaringBitmap>>,
        numeric_indexes: &mut HashMap<Bytes, BTreeMap<OrderedFloat<f64>, RoaringBitmap>>,
        field: &[u8],
        values: &DocFieldValues,
        internal_id: u32,
    ) {
        if !values.tags.is_empty()
            && let Some(tag_map) = tag_indexes.get_mut(field)
        {
            for value in &values.tags {
                if let Some(bitmap) = tag_map.get_mut(value) {
                    bitmap.remove(internal_id);
                    if bitmap.is_empty() {
                        tag_map.remove(value);
                    }
                }
            }
            if tag_map.is_empty() {
                tag_indexes.remove(field);
            }
        }
        if !values.numerics.is_empty()
            && let Some(num_map) = numeric_indexes.get_mut(field)
        {
            for value in &values.numerics {
                if let Some(bitmap) = num_map.get_mut(value) {
                    bitmap.remove(internal_id);
                    if bitmap.is_empty() {
                        num_map.remove(value);
                    }
                }
            }
            if num_map.is_empty() {
                numeric_indexes.remove(field);
            }
        }
    }

    /// Evaluate a filter expression and return the bitmap of matching internal IDs.
    ///
    /// `total_vectors` is needed for NOT (complement against universe 0..total_vectors).
    pub fn evaluate_bitmap(&self, expr: &FilterExpr, total_vectors: u32) -> RoaringBitmap {
        self.evaluate_bitmap_with(expr, total_vectors, None)
    }

    /// [`Self::evaluate_bitmap`] with the BM25 plane reachable (moon#1194):
    /// under a schema-aware policy, a `TextMatch` on a declared TEXT field is
    /// answered by `bm25` (the payload text index does not hold those
    /// fields); every other node is evaluated exactly as before.
    pub fn evaluate_bitmap_with(
        &self,
        expr: &FilterExpr,
        total_vectors: u32,
        bm25: Option<Bm25TextResolver<'_>>,
    ) -> RoaringBitmap {
        match expr {
            FilterExpr::TagEq { field, value } => self.tag_bitmap(field, value),

            FilterExpr::NumEq { field, value } => self
                .numeric_indexes
                .get(field)
                .and_then(|m| m.get(value))
                .cloned()
                .unwrap_or_default(),

            FilterExpr::NumRange {
                field,
                min,
                max,
                min_excl,
                max_excl,
            } => {
                let Some(btree) = self.numeric_indexes.get(field) else {
                    return RoaringBitmap::new();
                };
                // `BTreeMap::range` PANICS when start > end, or when start ==
                // end with either bound excluded -- and a panic on a shard
                // thread aborts the whole process (moon#664). The parser
                // rejects those shapes, but this stays total anyway: the bug
                // existed precisely because only one of the two ever checked,
                // and `FilterExpr` is constructible from more than one parser.
                if min > max || (min == max && (*min_excl || *max_excl)) {
                    return RoaringBitmap::new();
                }
                let lo = if *min_excl {
                    Bound::Excluded(*min)
                } else {
                    Bound::Included(*min)
                };
                let hi = if *max_excl {
                    Bound::Excluded(*max)
                } else {
                    Bound::Included(*max)
                };
                let mut result = RoaringBitmap::new();
                for (_k, bm) in btree.range((lo, hi)) {
                    result |= bm;
                }
                result
            }

            FilterExpr::BoolEq { field, value } => {
                let tag_val = if *value {
                    Bytes::from_static(b"true")
                } else {
                    Bytes::from_static(b"false")
                };
                self.tag_indexes
                    .get(field)
                    .and_then(|m| m.get(&tag_val))
                    .cloned()
                    .unwrap_or_default()
            }

            FilterExpr::GeoRadius {
                field,
                lon,
                lat,
                radius_km,
            } => {
                let field_str = std::str::from_utf8(field).unwrap_or("");
                let lat_field = Bytes::from(format!("{field_str}__lat"));
                let lon_field = Bytes::from(format!("{field_str}__lon"));

                // Bounding-box pre-filter (cheap BTreeMap range queries)
                let delta_lat = radius_km / 111.0;
                let cos_lat = lat.to_radians().cos();
                let delta_lon = if cos_lat.abs() < 1e-10 {
                    180.0 // near poles, use full longitude range
                } else {
                    radius_km / (111.0 * cos_lat)
                };

                let lat_min = OrderedFloat(*lat - delta_lat);
                let lat_max = OrderedFloat(*lat + delta_lat);
                let lon_min = OrderedFloat(*lon - delta_lon);
                let lon_max = OrderedFloat(*lon + delta_lon);

                let lat_bm = self
                    .numeric_indexes
                    .get(&lat_field)
                    .map(|btree| {
                        let mut bm = RoaringBitmap::new();
                        for (_k, b) in btree.range(lat_min..=lat_max) {
                            bm |= b;
                        }
                        bm
                    })
                    .unwrap_or_default();

                let lon_bm = self
                    .numeric_indexes
                    .get(&lon_field)
                    .map(|btree| {
                        let mut bm = RoaringBitmap::new();
                        for (_k, b) in btree.range(lon_min..=lon_max) {
                            bm |= b;
                        }
                        bm
                    })
                    .unwrap_or_default();

                let candidates = lat_bm & lon_bm;

                // Haversine post-filter for exact distance
                let mut result = RoaringBitmap::new();
                for id in candidates.iter() {
                    if let (Some(c_lat), Some(c_lon)) = (
                        self.lookup_numeric_value(&lat_field, id),
                        self.lookup_numeric_value(&lon_field, id),
                    ) {
                        if haversine_km(*lat, *lon, c_lat, c_lon) <= *radius_km {
                            result.insert(id);
                        }
                    }
                }
                result
            }

            FilterExpr::And(left, right) => {
                let left_bm = self.evaluate_bitmap_with(left, total_vectors, bm25);
                let right_bm = self.evaluate_bitmap_with(right, total_vectors, bm25);
                left_bm & right_bm
            }

            FilterExpr::Or(left, right) => {
                let left_bm = self.evaluate_bitmap_with(left, total_vectors, bm25);
                let right_bm = self.evaluate_bitmap_with(right, total_vectors, bm25);
                left_bm | right_bm
            }

            FilterExpr::Not(inner) => {
                let inner_bm = self.evaluate_bitmap_with(inner, total_vectors, bm25);
                let mut universe = RoaringBitmap::new();
                if total_vectors > 0 {
                    universe.insert_range(0..total_vectors);
                }
                universe - inner_bm
            }

            FilterExpr::TextMatch { field, terms } => {
                if self.schema.as_ref().is_some_and(|s| s.is_bm25_text(field)) {
                    return bm25
                        .and_then(|resolve| resolve(field, terms))
                        .unwrap_or_default();
                }
                #[cfg(feature = "text-index")]
                {
                    // Tokenize/stem each query term through the same pipeline
                    let stemmed: Vec<String> = terms
                        .iter()
                        .flat_map(|t| {
                            crate::vector::filter::text_index::TextIndex::tokenize(
                                std::str::from_utf8(t).unwrap_or(""),
                            )
                        })
                        .collect();
                    self.text_indexes.search(field, &stemmed)
                }
                #[cfg(not(feature = "text-index"))]
                {
                    let _ = (field, terms);
                    // Text matching disabled — return empty bitmap
                    RoaringBitmap::new()
                }
            }
        }
    }
    /// Look up the numeric value stored for a specific internal_id in a given field.
    ///
    /// Iterates the BTreeMap entries for `field` to find one whose bitmap contains `internal_id`.
    /// Returns the first matching value (each internal_id typically has exactly one value per field).
    fn lookup_numeric_value(&self, field: &Bytes, internal_id: u32) -> Option<f64> {
        let btree = self.numeric_indexes.get(field)?;
        for (val, bm) in btree {
            if bm.contains(internal_id) {
                return Some(val.0);
            }
        }
        None
    }
}

/// Haversine distance between two points in kilometers.
///
/// Formula: a = sin^2(dlat/2) + cos(lat1)*cos(lat2)*sin^2(dlon/2)
///          d = 2 * R * asin(sqrt(a))
/// where R = 6371.0 km (Earth mean radius).
fn haversine_km(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    const R: f64 = 6371.0;
    let dlat = (lat2 - lat1).to_radians();
    let dlon = (lon2 - lon1).to_radians();
    let lat1_r = lat1.to_radians();
    let lat2_r = lat2.to_radians();
    let a = (dlat / 2.0).sin().powi(2) + lat1_r.cos() * lat2_r.cos() * (dlon / 2.0).sin().powi(2);
    2.0 * R * a.sqrt().asin()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// moon#1194 red test: the auto-index path passes zero-copy slices of the
    /// connection's RESP read buffer. HEAD stored `field.clone()` /
    /// `value.clone()` (for EVERY document in the forward map), pinning the
    /// whole shared buffer allocation; every stored key must now be an owned
    /// copy that does not point into the caller's buffer.
    #[test]
    fn stored_keys_do_not_pin_the_callers_buffer() {
        let mut idx = PayloadIndex::new();
        let buf = Bytes::from(vec![b'x'; 1 << 20]); // stands in for a read buffer
        let mut frame = Vec::new();
        frame.extend_from_slice(b"categoryelectronicspricedeep");
        let frame = {
            let mut v = buf.to_vec();
            v[..frame.len()].copy_from_slice(&frame);
            Bytes::from(v)
        };
        let lo = frame.as_ptr() as usize;
        let hi = lo + frame.len();
        let inside = |b: &Bytes| (b.as_ptr() as usize) >= lo && (b.as_ptr() as usize) < hi;
        for id in 0..3u32 {
            idx.insert_tag(&frame.slice(0..8), &frame.slice(8..19), id);
            idx.insert_numeric(&frame.slice(19..24), 10.0 + id as f64, id);
        }
        for (f, vals) in &idx.tag_indexes {
            assert!(!inside(f), "tag field key pins the read buffer");
            for v in vals.keys() {
                assert!(!inside(v), "tag value key pins the read buffer");
            }
        }
        for f in idx.numeric_indexes.keys() {
            assert!(!inside(f), "numeric field key pins the read buffer");
        }
        for fields in idx.doc_values.values() {
            for (f, dv) in fields {
                assert!(!inside(f), "forward-map field key pins the read buffer");
                for t in &dv.tags {
                    assert!(!inside(t), "forward-map tag value pins the read buffer");
                }
            }
        }
        // Interned: the forward map shares the inverted map's allocation.
        let stored = idx
            .tag_indexes
            .values()
            .next()
            .unwrap()
            .keys()
            .next()
            .unwrap()
            .as_ptr();
        for fields in idx.doc_values.values() {
            for dv in fields.values() {
                for t in &dv.tags {
                    assert_eq!(t.as_ptr(), stored);
                }
            }
        }
        // Behaviour unchanged.
        let bm = idx.evaluate_bitmap(
            &FilterExpr::TagEq {
                field: Bytes::from_static(b"category"),
                value: Bytes::from_static(b"electronics"),
            },
            3,
        );
        assert_eq!(bm.len(), 3);
        idx.remove_field(&Bytes::from_static(b"category"), 1);
        assert_eq!(
            idx.evaluate_bitmap(
                &FilterExpr::TagEq {
                    field: Bytes::from_static(b"category"),
                    value: Bytes::from_static(b"electronics"),
                },
                3,
            )
            .len(),
            2
        );
    }

    #[test]
    fn payload_text_flag_defaults_on() {
        assert!(payload_text_flag(None));
        assert!(payload_text_flag(Some("on")));
        assert!(payload_text_flag(Some("")));
        for off in ["off", "OFF", "0", "none", "false", " no "] {
            assert!(!payload_text_flag(Some(off)), "{off}");
        }
    }

    /// moon#1194: values skipped by `tag_value_is_matchable` are exactly the
    /// ones the FT.SEARCH filter parser can never turn into a `TagEq` — a
    /// `{...}` value with a space parses as `TextMatch`. Guards the
    /// invariant against a future parser change.
    #[test]
    fn unmatchable_tag_values_are_unreachable_through_the_parser() {
        use crate::command::vector_search::ft_search::parse::{FilterParse, parse_inline_filter};
        assert!(tag_value_is_matchable(b"electronics"));
        assert!(tag_value_is_matchable(b"https://example.com/a?b=c"));
        assert!(!tag_value_is_matchable(b"two words"));
        assert!(!tag_value_is_matchable(&[0xff, 0xfe, b'a']));
        for q in [
            &b"@content:{some long prose value}=>[KNN 3 @vec $q]"[..],
            &b"@content:{a b}=>[KNN 3 @vec $q]"[..],
        ] {
            // moon#1226: refused outright where no index can answer it.
            let refusal = crate::vector::filter::text_match_refusal::payload_text_unavailable();
            match (parse_inline_filter(q), refusal) {
                (FilterParse::Parsed(FilterExpr::TextMatch { .. }), None) => {}
                (FilterParse::Invalid(msg), Some(why)) => assert_eq!(msg, why),
                (other, _) => {
                    panic!("space-containing tag query must be TextMatch, got {other:?}")
                }
            }
        }
        match parse_inline_filter(b"@content:{oneword}=>[KNN 3 @vec $q]") {
            FilterParse::Parsed(FilterExpr::TagEq { value, .. }) => {
                assert!(tag_value_is_matchable(&value));
            }
            other => panic!("expected TagEq, got {other:?}"),
        }
    }

    /// Cost of retiring documents, as a field's DISTINCT-VALUE COUNT grows.
    ///
    /// `#[ignore]`d: this is a measurement, not an assertion — it exists so the
    /// claim in the commit message is reproducible rather than asserted. Same
    /// harness shape as `text_index::bench_removal_cost_vs_vocabulary` (moon#613),
    /// because moon#614 is the tag/numeric/geo analogue of that defect and the
    /// two numbers should be read the same way.
    ///
    /// One document per distinct value, so each document belongs to exactly ONE
    /// bitmap while the pre-fix `remove_field` must visit all `n` of them.
    /// Report is µs per retired document: **flat means the field's cardinality
    /// no longer matters; linear growth is the quadratic still being there.**
    /// A constant-factor win and a removed quadratic look very different on this
    /// curve, and only the second justifies the extra index.
    ///
    /// Run: `cargo test --release --lib bench_payload_removal -- --ignored --nocapture`
    #[test]
    #[ignore = "measurement harness; run explicitly with --nocapture"]
    fn bench_payload_removal_cost_vs_cardinality() {
        use std::time::Instant;
        let tagf = field("sku");
        let numf = field("price");
        println!(
            "{:<7} {:<12} {:<14} total",
            "docs", "tag µs/doc", "numeric µs/doc"
        );
        for docs in [250_u32, 500, 1000, 2000, 4000] {
            // --- tag field: one distinct value per document ---
            let mut idx = PayloadIndex::new();
            for d in 0..docs {
                idx.insert_tag(&tagf, &Bytes::from(format!("sku-{d}")), d);
            }
            let t0 = Instant::now();
            for d in 0..docs {
                idx.remove_field(&tagf, d);
            }
            let tag_el = t0.elapsed();

            // --- numeric field: one distinct value per document ---
            let mut idx2 = PayloadIndex::new();
            for d in 0..docs {
                idx2.insert_numeric(&numf, f64::from(d), d);
            }
            let t1 = Instant::now();
            for d in 0..docs {
                idx2.remove_field(&numf, d);
            }
            let num_el = t1.elapsed();

            let per = |e: std::time::Duration| e.as_secs_f64() * 1e6 / f64::from(docs);
            println!(
                "{:<7} {:<12.3} {:<14.3} {:?} / {:?}",
                docs,
                per(tag_el),
                per(num_el),
                tag_el,
                num_el
            );
        }
    }

    fn field(s: &str) -> Bytes {
        Bytes::from(s.to_owned())
    }

    /// A declared TAG is matched by its declaration, not by what it looks like.
    #[test]
    fn declared_tags_split_fold_and_never_turn_numeric() {
        let mut idx = PayloadIndex::new();
        let rule = |f: &str, separator, case_sensitive| TagRule {
            field: field(f),
            separator,
            case_sensitive,
        };
        idx.set_tag_rules([rule("u", b',', false), rule("cs", b';', true)].into_iter());
        for (f, v, id) in [
            ("u", "123", 1),
            ("u", "Red, blue", 2),
            ("u", "New York", 3),
            ("cs", "Abc;x,y", 4),
            ("other", "Zed", 5),
        ] {
            idx.insert_declared_tag(&field(f), &field(v), id);
        }
        let hits_in = |idx: &PayloadIndex, f: &str, v: &str| {
            let e = FilterExpr::TagEq {
                field: field(f),
                value: field(v),
            };
            idx.evaluate_bitmap(&e, 10).iter().collect::<Vec<_>>()
        };
        let hits = |f: &str, v: &str| hits_in(&idx, f, v);
        assert_eq!(hits("u", "123"), [1]);
        assert_eq!(hits("u", "red"), [2]);
        assert_eq!(hits("u", "BLUE"), [2]);
        assert_eq!(hits("u", "New York"), [3]);
        assert_eq!(hits("cs", "Abc"), [4]);
        assert_eq!(hits("cs", "x,y"), [4]);
        assert!(hits("cs", "abc").is_empty(), "CASESENSITIVE");
        assert!(hits("other", "Zed").is_empty(), "undeclared: not ours");
        // Replacing one field's value retires every token it had.
        idx.remove_field(&field("u"), 2);
        assert!(hits_in(&idx, "u", "red").is_empty());
        assert!(hits_in(&idx, "u", "blue").is_empty());
    }

    #[test]
    fn test_tag_equality() {
        let mut idx = PayloadIndex::new();
        idx.insert_tag(&field("color"), &field("red"), 0);
        idx.insert_tag(&field("color"), &field("red"), 2);
        idx.insert_tag(&field("color"), &field("blue"), 1);

        let expr = FilterExpr::TagEq {
            field: field("color"),
            value: field("red"),
        };
        let bm = idx.evaluate_bitmap(&expr, 3);
        assert!(bm.contains(0));
        assert!(!bm.contains(1));
        assert!(bm.contains(2));
        assert_eq!(bm.len(), 2);
    }

    #[test]
    fn test_numeric_equality() {
        let mut idx = PayloadIndex::new();
        idx.insert_numeric(&field("price"), 9.99, 0);
        idx.insert_numeric(&field("price"), 19.99, 1);
        idx.insert_numeric(&field("price"), 9.99, 2);

        let expr = FilterExpr::NumEq {
            field: field("price"),
            value: OrderedFloat(9.99),
        };
        let bm = idx.evaluate_bitmap(&expr, 3);
        assert_eq!(bm.len(), 2);
        assert!(bm.contains(0));
        assert!(bm.contains(2));
    }

    #[test]
    fn test_numeric_range() {
        let mut idx = PayloadIndex::new();
        idx.insert_numeric(&field("price"), 5.0, 0);
        idx.insert_numeric(&field("price"), 10.0, 1);
        idx.insert_numeric(&field("price"), 15.0, 2);
        idx.insert_numeric(&field("price"), 20.0, 3);

        let expr = FilterExpr::NumRange {
            field: field("price"),
            min: OrderedFloat(8.0),
            max: OrderedFloat(16.0),
            min_excl: false,
            max_excl: false,
        };
        let bm = idx.evaluate_bitmap(&expr, 4);
        assert_eq!(bm.len(), 2);
        assert!(bm.contains(1)); // 10.0
        assert!(bm.contains(2)); // 15.0
    }

    #[test]
    fn inverted_numeric_range_yields_empty_not_a_panic() {
        // moon#664: `BTreeMap::range` panics by contract when start > end, and
        // Moon's shard-panic policy aborts the WHOLE process. The parser is the
        // contract, but the evaluator has to be total as well -- this bug
        // existed because only one of the two ever checked.
        let mut idx = PayloadIndex::new();
        idx.insert_numeric(&field("price"), 5.0, 0);
        idx.insert_numeric(&field("price"), 15.0, 1);

        let expr = FilterExpr::NumRange {
            field: field("price"),
            min: OrderedFloat(300.0),
            max: OrderedFloat(100.0),
            min_excl: false,
            max_excl: false,
        };
        assert!(idx.evaluate_bitmap(&expr, 2).is_empty());
    }

    #[test]
    fn exclusive_numeric_bounds_drop_the_endpoints() {
        let mut idx = PayloadIndex::new();
        idx.insert_numeric(&field("vt"), 150.0, 0);
        idx.insert_numeric(&field("vt"), 250.0, 1);
        idx.insert_numeric(&field("vt"), 350.0, 2);

        let range = |min: f64, max: f64, min_excl, max_excl| FilterExpr::NumRange {
            field: field("vt"),
            min: OrderedFloat(min),
            max: OrderedFloat(max),
            min_excl,
            max_excl,
        };

        // [100 350] -> all three; [100 (350] -> drops 350.
        assert_eq!(
            idx.evaluate_bitmap(&range(100.0, 350.0, false, false), 3)
                .len(),
            3
        );
        assert_eq!(
            idx.evaluate_bitmap(&range(100.0, 350.0, false, true), 3)
                .len(),
            2
        );
        // [(150 350] -> drops 150.
        assert_eq!(
            idx.evaluate_bitmap(&range(150.0, 350.0, true, false), 3)
                .len(),
            2
        );
        // Both exclusive on the same value is empty, not everything.
        assert!(
            idx.evaluate_bitmap(&range(150.0, 150.0, true, true), 3)
                .is_empty()
        );
        // An exclusive bound on a degenerate range is empty too.
        assert!(
            idx.evaluate_bitmap(&range(250.0, 250.0, true, false), 3)
                .is_empty()
        );
    }

    #[test]
    fn test_and_composition() {
        let mut idx = PayloadIndex::new();
        idx.insert_tag(&field("color"), &field("red"), 0);
        idx.insert_tag(&field("color"), &field("red"), 1);
        idx.insert_numeric(&field("price"), 10.0, 1);
        idx.insert_numeric(&field("price"), 10.0, 2);

        let expr = FilterExpr::And(
            Box::new(FilterExpr::TagEq {
                field: field("color"),
                value: field("red"),
            }),
            Box::new(FilterExpr::NumEq {
                field: field("price"),
                value: OrderedFloat(10.0),
            }),
        );
        let bm = idx.evaluate_bitmap(&expr, 3);
        assert_eq!(bm.len(), 1);
        assert!(bm.contains(1)); // only id 1 is both red and price=10
    }

    #[test]
    fn test_or_composition() {
        let mut idx = PayloadIndex::new();
        idx.insert_tag(&field("color"), &field("red"), 0);
        idx.insert_tag(&field("color"), &field("blue"), 1);

        let expr = FilterExpr::Or(
            Box::new(FilterExpr::TagEq {
                field: field("color"),
                value: field("red"),
            }),
            Box::new(FilterExpr::TagEq {
                field: field("color"),
                value: field("blue"),
            }),
        );
        let bm = idx.evaluate_bitmap(&expr, 2);
        assert_eq!(bm.len(), 2);
    }

    #[test]
    fn test_not_complement() {
        let mut idx = PayloadIndex::new();
        idx.insert_tag(&field("color"), &field("red"), 0);
        idx.insert_tag(&field("color"), &field("red"), 2);

        let expr = FilterExpr::Not(Box::new(FilterExpr::TagEq {
            field: field("color"),
            value: field("red"),
        }));
        let bm = idx.evaluate_bitmap(&expr, 4);
        // Universe is {0,1,2,3}, red is {0,2}, NOT red is {1,3}
        assert_eq!(bm.len(), 2);
        assert!(bm.contains(1));
        assert!(bm.contains(3));
    }

    #[test]
    fn test_empty_index() {
        let idx = PayloadIndex::new();
        let expr = FilterExpr::TagEq {
            field: field("color"),
            value: field("red"),
        };
        let bm = idx.evaluate_bitmap(&expr, 100);
        assert!(bm.is_empty());
    }

    #[test]
    fn test_remove() {
        let mut idx = PayloadIndex::new();
        idx.insert_tag(&field("color"), &field("red"), 0);
        idx.insert_tag(&field("color"), &field("red"), 1);
        idx.insert_numeric(&field("price"), 10.0, 0);
        idx.insert_numeric(&field("price"), 10.0, 1);

        idx.remove(0);

        let tag_expr = FilterExpr::TagEq {
            field: field("color"),
            value: field("red"),
        };
        let bm = idx.evaluate_bitmap(&tag_expr, 2);
        assert_eq!(bm.len(), 1);
        assert!(bm.contains(1));

        let num_expr = FilterExpr::NumEq {
            field: field("price"),
            value: OrderedFloat(10.0),
        };
        let bm = idx.evaluate_bitmap(&num_expr, 2);
        assert_eq!(bm.len(), 1);
        assert!(bm.contains(1));
    }

    #[test]
    fn test_bool_eq_true() {
        let mut idx = PayloadIndex::new();
        idx.insert_tag(&field("active"), &Bytes::from_static(b"true"), 0);
        idx.insert_tag(&field("active"), &Bytes::from_static(b"false"), 1);
        idx.insert_tag(&field("active"), &Bytes::from_static(b"true"), 2);

        let expr = FilterExpr::BoolEq {
            field: field("active"),
            value: true,
        };
        let bm = idx.evaluate_bitmap(&expr, 3);
        assert_eq!(bm.len(), 2);
        assert!(bm.contains(0));
        assert!(!bm.contains(1));
        assert!(bm.contains(2));
    }

    #[test]
    fn test_bool_eq_false() {
        let mut idx = PayloadIndex::new();
        idx.insert_tag(&field("active"), &Bytes::from_static(b"true"), 0);
        idx.insert_tag(&field("active"), &Bytes::from_static(b"false"), 1);
        idx.insert_tag(&field("active"), &Bytes::from_static(b"false"), 2);

        let expr = FilterExpr::BoolEq {
            field: field("active"),
            value: false,
        };
        let bm = idx.evaluate_bitmap(&expr, 3);
        assert_eq!(bm.len(), 2);
        assert!(!bm.contains(0));
        assert!(bm.contains(1));
        assert!(bm.contains(2));
    }

    #[test]
    fn test_geo_radius_basic() {
        let mut idx = PayloadIndex::new();
        let loc = field("location");
        // SF: 37.78, -122.42
        idx.insert_geo(&loc, 37.78, -122.42, 0);
        // NYC: 40.71, -74.01
        idx.insert_geo(&loc, 40.71, -74.01, 1);
        // LA: 34.05, -118.24
        idx.insert_geo(&loc, 34.05, -118.24, 2);

        // Search: center=SF, radius=600km — should match LA (~559km) but not NYC (~4130km)
        let expr = FilterExpr::GeoRadius {
            field: loc,
            lon: -122.42,
            lat: 37.78,
            radius_km: 600.0,
        };
        let bm = idx.evaluate_bitmap(&expr, 3);
        assert!(bm.contains(0), "SF should match (center)");
        assert!(!bm.contains(1), "NYC should NOT match (~4130km)");
        assert!(bm.contains(2), "LA should match (~559km)");
    }

    #[test]
    fn test_geo_radius_empty() {
        let idx = PayloadIndex::new();
        let expr = FilterExpr::GeoRadius {
            field: field("location"),
            lon: -122.42,
            lat: 37.78,
            radius_km: 100.0,
        };
        let bm = idx.evaluate_bitmap(&expr, 0);
        assert!(bm.is_empty());
    }

    #[test]
    fn test_haversine() {
        // SF to LA: approximately 559 km
        let d = super::haversine_km(37.78, -122.42, 34.05, -118.24);
        assert!(
            (d - 559.0).abs() < 10.0,
            "SF-LA distance should be ~559km, got {d}"
        );
    }

    #[test]
    fn test_bool_eq_empty_index() {
        let idx = PayloadIndex::new();
        let expr = FilterExpr::BoolEq {
            field: field("active"),
            value: true,
        };
        let bm = idx.evaluate_bitmap(&expr, 10);
        assert!(bm.is_empty());
    }

    // ---- moon#614: the forward index must not change WHAT is retired, only
    // how much work retiring costs. These attack the bookkeeping directly.

    #[test]
    fn retiring_a_document_drops_the_bitmap_it_emptied() {
        let mut idx = PayloadIndex::new();
        let f = field("sku");
        idx.insert_tag(&f, &Bytes::from_static(b"only-doc-with-this"), 1);
        idx.insert_tag(&f, &Bytes::from_static(b"shared"), 1);
        idx.insert_tag(&f, &Bytes::from_static(b"shared"), 2);
        assert_eq!(idx.tag_indexes[&f].len(), 2);

        idx.remove(1);

        // The value only doc 1 held is gone entirely -- not left behind as an
        // empty bitmap. Retaining it is exactly how the pre-moon#613 text index
        // grew without bound and kept the retire cost quadratic.
        let tags = &idx.tag_indexes[&f];
        assert_eq!(tags.len(), 1, "emptied value bitmap was retained: {tags:?}");
        assert!(tags.contains_key(&Bytes::from_static(b"shared")));
        // And the forward-index entry for the retired document is gone too.
        assert!(!idx.doc_values.contains_key(&1));
    }

    #[test]
    fn retiring_the_last_document_drops_the_field_map() {
        let mut idx = PayloadIndex::new();
        let f = field("price");
        idx.insert_numeric(&f, 9.99, 7);
        idx.remove(7);
        assert!(
            !idx.numeric_indexes.contains_key(&f),
            "field map survived with no documents in it"
        );
        assert!(idx.doc_values.is_empty());
    }

    #[test]
    fn re_inserting_after_a_retire_indexes_the_document_again() {
        let mut idx = PayloadIndex::new();
        let f = field("color");
        let red = Bytes::from_static(b"red");
        idx.insert_tag(&f, &red, 1);
        idx.remove(1);
        idx.insert_tag(&f, &red, 1);

        let hits = idx.evaluate_bitmap(
            &FilterExpr::TagEq {
                field: f.clone(),
                value: red.clone(),
            },
            8,
        );
        assert!(hits.contains(1), "re-insert after retire was not indexed");
        // A second retire must still clear it -- the forward index was rebuilt,
        // not left stale from the first round.
        idx.remove(1);
        let hits = idx.evaluate_bitmap(
            &FilterExpr::TagEq {
                field: f,
                value: red,
            },
            8,
        );
        assert!(hits.is_empty());
    }

    #[test]
    fn inserting_the_same_value_twice_still_retires_in_one_call() {
        let mut idx = PayloadIndex::new();
        let f = field("tag");
        let v = Bytes::from_static(b"v");
        idx.insert_tag(&f, &v, 3);
        idx.insert_tag(&f, &v, 3);
        idx.insert_numeric(&field("n"), 1.0, 3);
        idx.insert_numeric(&field("n"), 1.0, 3);

        // Dedup matters twice over: the retire list must not grow on repeat
        // writes, and one remove must be enough (the bitmap holds one bit).
        assert_eq!(idx.doc_values[&3][&f].tags.len(), 1);
        assert_eq!(idx.doc_values[&3][&field("n")].numerics.len(), 1);

        idx.remove(3);
        assert!(idx.tag_indexes.is_empty());
        assert!(idx.numeric_indexes.is_empty());
    }

    #[test]
    fn retiring_an_unknown_document_is_a_no_op() {
        let mut idx = PayloadIndex::new();
        let f = field("color");
        idx.insert_tag(&f, &Bytes::from_static(b"red"), 1);

        idx.remove(999);
        idx.remove_field(&f, 999);
        idx.remove_field(&field("never-written"), 1);

        let hits = idx.evaluate_bitmap(
            &FilterExpr::TagEq {
                field: f,
                value: Bytes::from_static(b"red"),
            },
            8,
        );
        assert!(
            hits.contains(1),
            "an unrelated retire dropped a live document"
        );
    }

    #[test]
    fn remove_field_leaves_the_documents_other_fields_alone() {
        let mut idx = PayloadIndex::new();
        let color = field("color");
        let size = field("size");
        idx.insert_tag(&color, &Bytes::from_static(b"red"), 1);
        idx.insert_numeric(&size, 42.0, 1);

        idx.remove_field(&color, 1);

        assert!(
            idx.evaluate_bitmap(
                &FilterExpr::NumEq {
                    field: size,
                    value: OrderedFloat(42.0)
                },
                8
            )
            .contains(1),
            "removing one field retired the document from another"
        );
        // The document is still tracked, because it still has a field.
        assert!(idx.doc_values.contains_key(&1));
    }

    #[test]
    fn test_remove_field_tag() {
        let mut idx = PayloadIndex::new();
        idx.insert_tag(&field("color"), &field("red"), 0);
        idx.insert_tag(&field("color"), &field("red"), 1);
        idx.insert_tag(&field("size"), &field("large"), 0);

        // Remove only "color" for id 0
        idx.remove_field(&field("color"), 0);

        let color_expr = FilterExpr::TagEq {
            field: field("color"),
            value: field("red"),
        };
        let bm = idx.evaluate_bitmap(&color_expr, 2);
        assert_eq!(bm.len(), 1);
        assert!(bm.contains(1)); // id 1 still has "red"
        assert!(!bm.contains(0)); // id 0 removed from "color"

        // "size" should be untouched for id 0
        let size_expr = FilterExpr::TagEq {
            field: field("size"),
            value: field("large"),
        };
        let bm = idx.evaluate_bitmap(&size_expr, 2);
        assert!(bm.contains(0), "size should still contain id 0");
    }

    #[test]
    fn test_remove_field_numeric() {
        let mut idx = PayloadIndex::new();
        idx.insert_numeric(&field("price"), 10.0, 0);
        idx.insert_numeric(&field("price"), 10.0, 1);
        idx.insert_numeric(&field("qty"), 5.0, 0);

        // Remove only "price" for id 0
        idx.remove_field(&field("price"), 0);

        let price_expr = FilterExpr::NumEq {
            field: field("price"),
            value: OrderedFloat(10.0),
        };
        let bm = idx.evaluate_bitmap(&price_expr, 2);
        assert_eq!(bm.len(), 1);
        assert!(bm.contains(1));

        // "qty" untouched
        let qty_expr = FilterExpr::NumEq {
            field: field("qty"),
            value: OrderedFloat(5.0),
        };
        let bm = idx.evaluate_bitmap(&qty_expr, 2);
        assert!(bm.contains(0));
    }

    #[test]
    fn test_remove_field_geo() {
        let mut idx = PayloadIndex::new();
        let loc = field("location");
        idx.insert_geo(&loc, 37.78, -122.42, 0);
        idx.insert_tag(&field("type"), &field("office"), 0);

        // Remove "location" for id 0 — should also clear __lat/__lon
        idx.remove_field(&loc, 0);

        let geo_expr = FilterExpr::GeoRadius {
            field: loc,
            lon: -122.42,
            lat: 37.78,
            radius_km: 10.0,
        };
        let bm = idx.evaluate_bitmap(&geo_expr, 1);
        assert!(
            bm.is_empty(),
            "geo filter should find nothing after remove_field"
        );

        // "type" tag untouched
        let type_expr = FilterExpr::TagEq {
            field: field("type"),
            value: field("office"),
        };
        let bm = idx.evaluate_bitmap(&type_expr, 1);
        assert!(bm.contains(0));
    }

    /// `insert_geo` derives the `{field}__lat` / `{field}__lon` sub-field
    /// names from `str::from_utf8(field).unwrap_or("")` -- a non-UTF8 field
    /// name silently collapses to an empty prefix there, landing its geo
    /// entries under the literal keys `"__lat"` / `"__lon"`.
    ///
    /// `remove_field`'s stack-buffer rewrite (moon perf: two `format!`
    /// allocations removed from every call) has to reproduce that exact
    /// fallback or a non-UTF8 geo field's bitmap entries never get retired --
    /// this is the one case a byte-for-byte copy of `field` into the scratch
    /// key would silently diverge from `insert_geo`, so it is pinned here.
    #[test]
    fn remove_field_retires_geo_subfields_for_non_utf8_field_name() {
        let mut idx = PayloadIndex::new();
        // 0x80 alone is not valid UTF-8 (a lone continuation byte).
        let weird_field = Bytes::from_static(&[0x80, 0x81]);
        idx.insert_geo(&weird_field, 37.78, -122.42, 0);

        // Sanity: insert_geo really did fall back to the empty prefix, so
        // this test is exercising the case it claims to.
        assert!(
            idx.doc_values[&0].contains_key(&field("__lat"))
                && idx.doc_values[&0].contains_key(&field("__lon")),
            "test setup assumption broken: insert_geo's UTF-8 fallback changed"
        );

        idx.remove_field(&weird_field, 0);

        assert!(
            !idx.doc_values.contains_key(&0),
            "remove_field left a stale forward-index entry for a non-UTF8 geo field"
        );
        assert!(
            idx.numeric_indexes.is_empty(),
            "remove_field failed to retire a non-UTF8 geo field's __lat/__lon bitmaps"
        );

        let geo_expr = FilterExpr::GeoRadius {
            field: weird_field,
            lon: -122.42,
            lat: 37.78,
            radius_km: 10.0,
        };
        let bm = idx.evaluate_bitmap(&geo_expr, 1);
        assert!(
            bm.is_empty(),
            "a non-UTF8 geo field was still findable after remove_field"
        );
    }

    /// Per-call overhead of `remove_field` on a plain (non-geo) field held at
    /// FIXED cardinality, so `O(values written)` (already O(1) since
    /// moon#614) doesn't dominate. This isolates the constant-factor cost the
    /// two `format!` heap allocations used to add to EVERY call, geo or not.
    ///
    /// Run: `cargo test --release --lib bench_remove_field_call_overhead -- --ignored --nocapture`
    #[test]
    #[ignore = "measurement harness; run explicitly with --nocapture"]
    fn bench_remove_field_call_overhead() {
        use std::time::Instant;
        let f = field("status");
        let ok = Bytes::from_static(b"ok");
        let iters = 2_000_000_u32;
        let mut idx = PayloadIndex::new();
        // Warm the allocator identically before timing either side of an A/B.
        for _ in 0..1000 {
            idx.insert_tag(&f, &ok, 0);
            idx.remove_field(&f, 0);
        }
        let t0 = Instant::now();
        for i in 0..iters {
            let id = i % 4;
            idx.insert_tag(&f, &ok, id);
            idx.remove_field(&f, id);
        }
        let el = t0.elapsed();
        println!(
            "{iters} insert_tag+remove_field cycles: {:?} total, {:.1} ns/cycle",
            el,
            el.as_nanos() as f64 / f64::from(iters)
        );
    }
}
