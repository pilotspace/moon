#![no_main]
use bytes::Bytes;
use libfuzzer_sys::fuzz_target;
use moon::command::vector_search::ft_aggregate::parse_aggregate_args;
use moon::protocol::Frame;
use moon::text::aggregate::{AggregateRow, AggregateStep, AggregateValue};

/// Fuzz `FT.AGGREGATE` arguments, and run each `FILTER` that parses on a row.
///
/// The arguments are walked with a hand-rolled cursor and the filter is a
/// small expression language; any client sends both, and a panic on a shard
/// thread aborts the whole process. One byte picks one argument.
const VOCAB: &[&str] = &[
    "LOAD", "GROUPBY", "REDUCE", "COUNT", "SUM", "AVG", "SORTBY", "LIMIT", "FILTER", "WITHCURSOR",
    "MAXIDLE", "DIALECT", "SCORER", "TIMEOUT", "PARAMS", "AS", "ASC", "DESC", "MAX", "*", "0", "1",
    "2", "3", "-1", "99999999999999999999", "", "@n", "@t", "@__key", "@n>1", "!exists(@n)",
    "exists(@gone) || @t=='x'", "(@n>=1 && @n<5)", "@n==", "((((", "!!!!@n", "@t==NULL", "'x",
    "@t=='\\'", "nope(@n)", "$.a[0]",
];

fuzz_target!(|data: &[u8]| {
    let bulk = |s: &str| Frame::BulkString(Bytes::copy_from_slice(s.as_bytes()));
    let mut args = vec![bulk("idx"), bulk("*")];
    args.extend(data.iter().take(64).map(|&b| bulk(VOCAB[b as usize % VOCAB.len()])));
    let mut raw = vec![bulk("idx"), bulk("*"), bulk("FILTER")];
    raw.push(Frame::BulkString(Bytes::copy_from_slice(data)));
    let row: AggregateRow = [
        (Bytes::from_static(b"n"), AggregateValue::Str(Bytes::from_static(b"3"))),
        (Bytes::from_static(b"t"), AggregateValue::Str(Bytes::from_static(b"x"))),
    ]
    .into_iter()
    .collect();
    for args in [args, raw] {
        let Ok(parsed) = parse_aggregate_args(&args) else {
            continue;
        };
        for step in &parsed.pipeline {
            if let AggregateStep::Filter(filter) = step {
                let _ = filter.accepts(&row);
            }
        }
    }
});
