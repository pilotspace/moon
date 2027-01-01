#![no_main]
use std::sync::LazyLock;

use bytes::Bytes;
use libfuzzer_sys::fuzz_target;
use moon::command::vector_search::ft_search::fuzz_prefilter;
use moon::vector::filter::PayloadIndex;

/// Fuzz the KNN prefilter grammar and its evaluation.
///
/// Any client sends this text, and a panic on a shard thread aborts the whole
/// process. Reading it is not the only risk: an inverted or empty range that
/// parses panics later, in `BTreeMap::range` (moon#664).
///
/// The input picks tokens, not bytes, so that nested and combined conditions
/// are within reach; see `ft_create_args` for why that matters.
const TOKENS: &[&str] = &[
    "@t:{a}", "@t:{a|b}", "@n:[1 5]", "@n:[(1 (1]", "@n:[5 1]", "@n:[-inf +inf]", "@g:[1 2 3 km]",
    "@x:(red apple)", "@x:\"red\"", "@t", ":", "{", "}", "[", "]", "(", ")", "|", "-", "*", " ",
    "\\", "\"", "@", "a", "1", "(1", "inf", "nan", "1e308", "-1", " km", "\u{e9}", "true",
];

static INDEX: LazyLock<PayloadIndex> = LazyLock::new(|| {
    let mut index = PayloadIndex::new();
    for id in 0..8u32 {
        index.insert_tag(&Bytes::from_static(b"t"), &Bytes::from_static(b"a"), id);
        index.insert_numeric(&Bytes::from_static(b"n"), f64::from(id), id);
        index.insert_geo(&Bytes::from_static(b"g"), 2.0, 1.0, id);
        index.insert_text(&Bytes::from_static(b"x"), b"red apple", id);
    }
    index
});

fuzz_target!(|data: &[u8]| {
    let mut query = String::new();
    for &b in data.iter().take(256) {
        query.push_str(TOKENS[b as usize % TOKENS.len()]);
    }
    query.push_str("=>[KNN 3 @v $q]");
    fuzz_prefilter(query.as_bytes(), &INDEX, 8);
    fuzz_prefilter(data, &INDEX, 8);
});
