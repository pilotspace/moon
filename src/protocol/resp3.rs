//! RESP2 -> RESP3 reply-shape policy.
//!
//! Split deliberately in two halves (ADD task `resp3-type-fidelity`):
//!
//! 1. [`resp3_shape_of`] CLASSIFIES a command into a [`Resp3Shape`] from its
//!    name and arguments. Pure, allocation-free, never looks at the reply.
//! 2. [`apply_shape`] APPLIES that shape to the reply.
//!
//! The split exists because the two halves do not always run in the same
//! place. On the local path both happen at dispatch exit. On the cross-shard
//! path the reply comes back on a batch whose metadata carries only the
//! command NAME — the arguments are long gone — so classification happens at
//! ENQUEUE time and the 1-byte `Copy` tag rides along in `RemoteMeta`. Carrying
//! the arguments instead would mean an allocation per remote command on the
//! shard hot path, which `CLAUDE.md` forbids in `src/server/conn/`.
//!
//! Every shape below is transcribed from a live sweep against redis-server
//! 8.6.1 — never from Moon's own prior behavior. The predecessor of this
//! module (`maybe_convert_resp3`) keyed only on the command name, which is why
//! it could not express the rule that actually governs half these replies:
//! `WITHSCORES`, `WITHVALUES` and a `<count>` argument change the reply SHAPE.

use super::{Frame, FrameVec};

/// The RESP3 shape a command's reply must take.
///
/// `Copy` and one byte wide so the cross-shard batch can carry it by value.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub enum Resp3Shape {
    /// Pass through unchanged. The default for every unlisted command, so
    /// adding a command to the policy is always opt-in and never implicit.
    #[default]
    None,
    /// Flat `[k, v, k, v]` array -> Map. HGETALL, CONFIG GET, XINFO STREAM.
    Map,
    /// Array -> Set. SMEMBERS/SINTER/SUNION/SDIFF, and SPOP with a count.
    Set,
    /// Bulk -> Double. ZSCORE, ZINCRBY.
    Double,
    /// `[bulk, bulk]` -> `[double, double]`, preserving Null. ZMSCORE.
    DoubleArray,
    /// Flat `[member, score, ...]` -> `[[member, double], ...]`.
    /// The WITHSCORES/WITHVALUES family, and ZPOPMIN/ZPOPMAX with a count.
    ScoredPairs,
    /// `[member, score]` -> `[member, double]`, NOT wrapped.
    /// ZPOPMIN/ZPOPMAX with no count — Redis keeps this one flat.
    /// Also `[rank, score]` for ZRANK/ZREVRANK WITHSCORE: the converter only
    /// ever touches the SECOND element, so the Integer rank rides through.
    ScoredFlat,
    /// `[key, member, score]` -> `[key, member, double]`. BZPOPMIN/BZPOPMAX.
    ///
    /// Its own shape rather than a case of [`Resp3Shape::ScoredFlat`] because
    /// the key prefix moves the score by one: a blocking pop names the key
    /// that served it, which the non-blocking twin has no need to (moon#559).
    KeyedScoredFlat,
    /// `[key, [[member, score], ...]]` -> the same with double scores.
    /// ZMPOP/BZMPOP — pair-nested in RESP2 already, so only the score re-types.
    KeyedScoredPairs,
    /// Flat `[field, value, ...]` -> `[[field, value], ...]`, values untouched.
    /// HRANDFIELD WITHVALUES. Note this is an array of pairs, NOT a Map —
    /// the inversion that made redis-py raise on Moon.
    ValuePairs,
    /// `[[x, y], ...]` -> `[[double, double], ...]`, preserving Null. GEOPOS.
    CoordPairs,
    /// `[[name, entries], ...]` -> `%{name: entries}`. XREAD/XREADGROUP.
    ///
    /// Only the OUTER container re-types: the entry ids and their field/value
    /// pairs stay BulkStrings in both protocols (moon#577).
    StreamMap,
    /// `[[member, .., [x, y]], ...]` -> the same with Double coordinates.
    /// The GEOSEARCH/GEORADIUS family with WITHCOORD (moon#568).
    GeoCoords,
    /// Any reply -> the same in a one-element array. JSON.TYPE.
    Wrapped,
    /// Bulk holding a JSON number, or a list of them -> array of Integer,
    /// Double and Null. JSON.NUMINCRBY/JSON.NUMMULTBY.
    JsonNumbers,
    /// Bulk -> VerbatimString. INFO, LOLWUT, CLIENT INFO, CLIENT LIST,
    /// MEMORY DOCTOR.
    Verbatim,
}

/// True when `args` contains `token`, case-insensitively.
#[inline]
fn has_token(args: &[Frame], token: &[u8]) -> bool {
    args.iter().any(|a| match a {
        Frame::BulkString(b) | Frame::SimpleString(b) => b.eq_ignore_ascii_case(token),
        _ => false,
    })
}

/// True when `ZADD`'s option list contains `INCR`.
///
/// Positional, not [`has_token`]: after the leading flags every remaining
/// argument is a score or a MEMBER, and a member may legitimately be the text
/// `INCR` (`ZADD z 1 INCR` adds a member called INCR and replies `:1`). Only
/// the flag run is scanned, and it stops at the first argument that is not a
/// flag — exactly where Redis's own parser stops.
#[inline]
fn zadd_has_incr(args: &[Frame]) -> bool {
    // args[0] is the key.
    for a in args.iter().skip(1) {
        let (Frame::BulkString(b) | Frame::SimpleString(b)) = a else {
            return false;
        };
        if b.eq_ignore_ascii_case(b"INCR") {
            return true;
        }
        if !(b.eq_ignore_ascii_case(b"NX")
            || b.eq_ignore_ascii_case(b"XX")
            || b.eq_ignore_ascii_case(b"GT")
            || b.eq_ignore_ascii_case(b"LT")
            || b.eq_ignore_ascii_case(b"CH"))
        {
            return false;
        }
    }
    false
}

/// True when `args[idx]` equals `token`, case-insensitively.
#[inline]
fn arg_is(args: &[Frame], idx: usize, token: &[u8]) -> bool {
    match args.get(idx) {
        Some(Frame::BulkString(b) | Frame::SimpleString(b)) => b.eq_ignore_ascii_case(token),
        _ => false,
    }
}

/// Classify a command into the RESP3 shape its reply must take.
///
/// `cmd_upper` must already be uppercase. `args` EXCLUDES the command name.
/// Allocation-free, and never inspects the reply.
#[inline]
pub fn resp3_shape_of(cmd_upper: &[u8], args: &[Frame]) -> Resp3Shape {
    match cmd_upper {
        // ---- unconditional ------------------------------------------------
        b"HGETALL" => Resp3Shape::Map,
        b"SMEMBERS" | b"SINTER" | b"SUNION" | b"SDIFF" => Resp3Shape::Set,
        b"ZSCORE" | b"ZINCRBY" => Resp3Shape::Double,
        b"ZMSCORE" => Resp3Shape::DoubleArray,
        b"GEOPOS" => Resp3Shape::CoordPairs,
        b"JSON.TYPE" => Resp3Shape::Wrapped,
        b"JSON.NUMINCRBY" | b"JSON.NUMMULTBY" => Resp3Shape::JsonNumbers,
        // XREAD/XREADGROUP are keyed by STREAM NAME on RESP3 (moon#577). The
        // shape is unconditional: every mode of both commands answers the same
        // `[[name, entries], ...]` container, and the miss — a null array,
        // identical in both protocols — is returned by `apply_shape` before any
        // converter sees it.
        b"XREAD" | b"XREADGROUP" => Resp3Shape::StreamMap,

        // `INFO` and `LOLWUT` are Verbatim in every argument form: Redis
        // replies through `addReplyVerbatim` regardless of the section list or
        // `VERSION` selector, so these are unconditional rather than
        // arg-dependent. Both were `$` on Moon until moon#462.
        b"INFO" | b"LOLWUT" => Resp3Shape::Verbatim,

        // ---- container commands: only ONE subcommand converts --------------
        // `CONFIG GET` is a Map; CONFIG SET/RESETSTAT/REWRITE are not.
        b"CONFIG" if arg_is(args, 0, b"GET") => Resp3Shape::Map,
        // `CLIENT INFO` and `CLIENT LIST` are Verbatim strings; every other
        // CLIENT subcommand keeps its own type (CLIENT ID is Integer, CLIENT
        // GETNAME is Bulk-or-Null). `LIST` was documented here as "Bulk" on the
        // strength of reading Moon rather than the oracle — redis-8.6.1 sends
        // `=` for it, in every TYPE/ID filter form (moon#462).
        b"CLIENT" if arg_is(args, 0, b"INFO") || arg_is(args, 0, b"LIST") => Resp3Shape::Verbatim,
        // `MEMORY DOCTOR` is Verbatim. `MEMORY MALLOC-STATS` is NOT — it looks
        // like the same kind of human-readable blob but Redis sends it through
        // `addReplyBulkCString`, verified on 8.6.1. `MEMORY STATS` is a Map
        // built by its own handler and `MEMORY USAGE` an Integer.
        b"MEMORY" if arg_is(args, 0, b"DOCTOR") => Resp3Shape::Verbatim,
        // `XINFO STREAM` is a Map; XINFO GROUPS/CONSUMERS are arrays of maps
        // and are converted by their own handler, not here.
        b"XINFO" if arg_is(args, 0, b"STREAM") => Resp3Shape::Map,

        // ---- arg-dependent: the modifier decides the shape -----------------
        // Without WITHSCORES these are flat arrays of members, and converting
        // them would be just as wrong as not converting the WITHSCORES form.
        b"ZRANGE" | b"ZREVRANGE" | b"ZRANGEBYSCORE" | b"ZREVRANGEBYSCORE" | b"ZRANGEBYLEX"
        | b"ZREVRANGEBYLEX" | b"ZDIFF" | b"ZUNION" | b"ZINTER" | b"ZRANDMEMBER"
            if has_token(args, b"WITHSCORES") =>
        {
            Resp3Shape::ScoredPairs
        }
        b"HRANDFIELD" if has_token(args, b"WITHVALUES") => Resp3Shape::ValuePairs,

        // The GEO radius family with WITHCOORD: Redis emits the coordinate
        // pair through `addReplyHumanLongDouble`, i.e. Doubles on RESP3
        // (moon#568). WITHDIST is NOT in this rule — it goes through
        // `addReplyDoubleDistance`, a `%.4f` BulkString in both protocols.
        //
        // `has_token` can fire on a MEMBER literally named WITHCOORD
        // (`GEORADIUSBYMEMBER key WITHCOORD 300 km`). That costs nothing: with
        // no real WITHCOORD option the reply is a flat array of member names,
        // and `geo_coords` only rewrites an entry whose LAST element is a
        // 2-element array, so such a reply passes through untouched.
        b"GEOSEARCH"
        | b"GEORADIUS"
        | b"GEORADIUS_RO"
        | b"GEORADIUSBYMEMBER"
        | b"GEORADIUSBYMEMBER_RO"
            if has_token(args, b"WITHCOORD") =>
        {
            Resp3Shape::GeoCoords
        }

        // ZPOPMIN/ZPOPMAX: `<count>` present -> wrapped pairs; absent -> ONE
        // flat [member, score] pair. Redis really does change the nesting on
        // the presence of the count.
        b"ZPOPMIN" | b"ZPOPMAX" => {
            if args.len() >= 2 {
                Resp3Shape::ScoredPairs
            } else {
                Resp3Shape::ScoredFlat
            }
        }

        // The BLOCKING pops are NOT that rule (moon#559). Their arguments are
        // `key [key ...] timeout`, so `args.len() >= 2` is true for the
        // simplest possible call — the old shared arm therefore classified
        // every BZPOPMIN as ScoredPairs, and a 3-element reply is odd, so the
        // pair-wrapper passed it through and the score stayed a BulkString.
        // The reply is one flat `[key, member, score]` however many keys were
        // asked for; there is no count form.
        b"BZPOPMIN" | b"BZPOPMAX" => Resp3Shape::KeyedScoredFlat,

        // ZMPOP/BZMPOP: `[key, [[member, score], ...]]`. Already pair-nested on
        // RESP2, so unlike ZPOPMIN nothing re-nests — only the score re-types.
        b"ZMPOP" | b"BZMPOP" => Resp3Shape::KeyedScoredPairs,

        // ZRANK/ZREVRANK WITHSCORE -> `[integer rank, double score]`.
        // Positional: `ZRANK key member` takes exactly one member, so a member
        // literally named WITHSCORE is only the modifier in the third slot.
        // (Moon does not implement WITHSCORE yet — moon#521/PR #564. The rule
        // is here so the reply is right the day it lands, and it is inert
        // until then: the classifier answers on arguments, and the converter
        // passes through anything that is not the shape it expects.)
        b"ZRANK" | b"ZREVRANK" if args.len() == 3 && arg_is(args, 2, b"WITHSCORE") => {
            Resp3Shape::ScoredFlat
        }

        // `ZADD key ... INCR ... ` replies with the member's NEW SCORE, which
        // Redis sends as a Double (and as a Null when NX/XX/GT/LT suppressed
        // the update — `apply_shape` passes nulls through untouched). Without
        // INCR the reply is an Integer count and must not be touched.
        // (Moon does not implement ZADD INCR yet — the arity check rejects it.
        // Same forward-compatibility argument as ZRANK WITHSCORE above.)
        b"ZADD" if zadd_has_incr(args) => Resp3Shape::Double,

        // SPOP/SRANDMEMBER-style count switch: `SPOP key` is a single Bulk,
        // `SPOP key <count>` is a Set.
        b"SPOP" if args.len() >= 2 => Resp3Shape::Set,

        _ => Resp3Shape::None,
    }
}

/// Apply a classified shape to a reply.
///
/// Returns `response` untouched when the protocol is RESP2, when the reply is
/// an Error or Null, or when the reply does not have the arity the shape
/// expects. A conversion never panics, never truncates and never partially
/// rewrites a reply — a malformed inner reply is passed through whole.
#[inline]
pub fn apply_shape(shape: Resp3Shape, response: Frame, proto: u8) -> Frame {
    if proto < 3 || shape == Resp3Shape::None {
        return response;
    }
    // Errors and nulls are shape-independent and always pass through.
    //
    // `NullArray` is listed explicitly rather than left to the converters'
    // `other => other` arms. Those arms do preserve it today, but this guard
    // is where the doc comment above promises nulls are untouched, and the
    // commands that reach it with a null array are real: BZPOPMIN/BZPOPMAX
    // carry a shape and answer `NullArray` on timeout (moon#482).
    if matches!(&response, Frame::Error(_) | Frame::Null | Frame::NullArray) {
        // `JSON.TYPE` of a missing key or path is a list holding null.
        if shape == Resp3Shape::Wrapped && !matches!(response, Frame::Error(_)) {
            return Frame::Array(vec![Frame::Null].into());
        }
        return response;
    }

    match shape {
        Resp3Shape::None => response,
        Resp3Shape::Map => array_to_map(response),
        Resp3Shape::Set => array_to_set(response),
        Resp3Shape::Double => bulk_to_double(response),
        Resp3Shape::DoubleArray => map_elements(response, bulk_to_double),
        Resp3Shape::ScoredPairs => pair_wrap(response, true),
        Resp3Shape::ScoredFlat => scored_flat(response),
        Resp3Shape::KeyedScoredFlat => keyed_scored_flat(response),
        Resp3Shape::KeyedScoredPairs => keyed_scored_pairs(response),
        Resp3Shape::ValuePairs => pair_wrap(response, false),
        Resp3Shape::CoordPairs => {
            map_elements(response, |inner| map_elements(inner, bulk_to_double))
        }
        Resp3Shape::StreamMap => stream_map(response),
        Resp3Shape::GeoCoords => map_elements(response, geo_coords),
        Resp3Shape::Verbatim => bulk_to_verbatim(response),
        Resp3Shape::Wrapped => Frame::Array(vec![response].into()),
        Resp3Shape::JsonNumbers => json_numbers(response),
    }
}

/// `3` -> `[3]` and `[3,null,1.5]` -> the same as an array.
fn json_numbers(frame: Frame) -> Frame {
    use serde_json::Value;
    let Frame::BulkString(text) = &frame else {
        return frame;
    };
    let number = |v: &Value| match (v.as_i64(), v.as_f64()) {
        (Some(i), _) => Frame::Integer(i),
        (None, Some(f)) => Frame::Double(f),
        (None, None) => Frame::Null,
    };
    match serde_json::from_slice(text) {
        Ok(Value::Array(items)) => Frame::Array(items.iter().map(number).collect()),
        Ok(one @ Value::Number(_)) => Frame::Array(std::iter::once(number(&one)).collect()),
        _ => frame,
    }
}

/// Flat `[k, v, k, v]` -> `%{k: v, k: v}`.
fn array_to_map(frame: Frame) -> Frame {
    match frame {
        // An EMPTY array converts too: `HGETALL nosuchkey` and `CONFIG GET
        // nosuchparam` are `%0` in real Redis, not `*0`. Emptiness must never
        // change the reply TYPE — the miss path is the one clients hit most.
        Frame::Array(items) if items.len() % 2 == 0 => {
            let mut pairs = Vec::with_capacity(items.len() / 2);
            let mut iter = items.into_iter();
            while let (Some(k), Some(v)) = (iter.next(), iter.next()) {
                pairs.push((k, v));
            }
            Frame::Map(pairs)
        }
        other => other,
    }
}

fn array_to_set(frame: Frame) -> Frame {
    match frame {
        Frame::Array(items) => Frame::Set(items),
        other => other,
    }
}

/// Bulk -> Double. A value that does not parse as a float stays Bulk: a
/// reply we cannot interpret is passed through, never guessed at.
fn bulk_to_double(frame: Frame) -> Frame {
    match frame {
        Frame::BulkString(ref s) => match std::str::from_utf8(s).map(str::parse::<f64>) {
            Ok(Ok(f)) => Frame::Double(f),
            _ => frame,
        },
        other => other,
    }
}

/// Bulk -> VerbatimString with the `txt` encoding hint Redis uses.
fn bulk_to_verbatim(frame: Frame) -> Frame {
    match frame {
        Frame::BulkString(data) => Frame::VerbatimString {
            encoding: *b"txt",
            data,
        },
        other => other,
    }
}

/// Apply `f` to every element of an array, leaving the array itself intact.
fn map_elements(frame: Frame, f: impl Fn(Frame) -> Frame) -> Frame {
    match frame {
        Frame::Array(items) => Frame::Array(items.into_iter().map(f).collect()),
        other => other,
    }
}

/// Flat `[a, b, a, b]` -> `[[a, b], [a, b]]`.
///
/// With `score = true` the second element of each pair becomes a Double
/// (WITHSCORES); with `false` it is left alone (WITHVALUES).
///
/// An odd element count means the reply is not the flat pair list this shape
/// expects — it is returned unchanged rather than losing its tail.
fn pair_wrap(frame: Frame, score: bool) -> Frame {
    match frame {
        Frame::Array(items) if items.len() % 2 == 0 => {
            // Halving the outer length: the new Vec is half the size of the
            // one being consumed, never a second full-size copy.
            let mut out: Vec<Frame> = Vec::with_capacity(items.len() / 2);
            let mut iter = items.into_iter();
            while let (Some(a), Some(b)) = (iter.next(), iter.next()) {
                let b = if score { bulk_to_double(b) } else { b };
                out.push(Frame::Array(FrameVec::from_vec(vec![a, b])));
            }
            Frame::Array(FrameVec::from_vec(out))
        }
        other => other,
    }
}

/// `[member, score]` -> `[member, Double(score)]`, nesting untouched.
fn scored_flat(frame: Frame) -> Frame {
    match frame {
        Frame::Array(items) if items.len() == 2 => {
            let mut iter = items.into_iter();
            // SAFETY-FREE: length checked above, so both nexts are Some.
            let (Some(m), Some(s)) = (iter.next(), iter.next()) else {
                return Frame::Array(FrameVec::new());
            };
            Frame::Array(FrameVec::from_vec(vec![m, bulk_to_double(s)]))
        }
        other => other,
    }
}

/// `[key, member, score]` -> `[key, member, Double(score)]` (BZPOPMIN/BZPOPMAX).
///
/// Anything that is not exactly three elements is passed through: the only
/// other replies these commands produce are the timeout null and an error,
/// both of which `apply_shape` already returned before reaching here.
fn keyed_scored_flat(frame: Frame) -> Frame {
    match frame {
        Frame::Array(items) if items.len() == 3 => {
            let mut iter = items.into_iter();
            let (Some(k), Some(m), Some(s)) = (iter.next(), iter.next(), iter.next()) else {
                // Unreachable: the length is checked above. Returning the
                // empty array rather than unwrapping keeps the "never panics
                // on a reply" promise structural.
                return Frame::Array(FrameVec::new());
            };
            Frame::Array(FrameVec::from_vec(vec![k, m, bulk_to_double(s)]))
        }
        other => other,
    }
}

/// `[[name, entries], ...]` -> `%{name: entries}` (XREAD/XREADGROUP, moon#577).
///
/// Only converts when EVERY element is a 2-element array — the exact container
/// the stream readers build. Anything else is passed through whole rather than
/// half-rewritten, keeping `apply_shape`'s promise that a reply it does not
/// recognise is never mangled.
///
/// An empty outer array converts to `%0`: emptiness must not change a reply's
/// TYPE (the rule `array_to_map` states for HGETALL). Moon's readers answer the
/// miss with a null array, not an empty one, so this arm is defensive.
fn stream_map(frame: Frame) -> Frame {
    match frame {
        Frame::Array(items)
            if items
                .iter()
                .all(|it| matches!(it, Frame::Array(pair) if pair.len() == 2)) =>
        {
            let mut pairs = Vec::with_capacity(items.len());
            for item in items {
                let Frame::Array(pair) = item else {
                    // Unreachable: the guard above checked every element.
                    // Structural rather than an unwrap, per the never-panics rule.
                    return Frame::Array(FrameVec::new());
                };
                let mut it = pair.into_iter();
                let (Some(name), Some(entries)) = (it.next(), it.next()) else {
                    return Frame::Array(FrameVec::new());
                };
                pairs.push((name, entries));
            }
            Frame::Map(pairs)
        }
        other => other,
    }
}

/// One GEO result entry `[member, ..., [x, y]]` -> the same with Double
/// coordinates (moon#568).
///
/// Redis's reply builder emits the optional extras in a FIXED order — dist,
/// hash, then coords — regardless of the order the client wrote the options,
/// so the coordinate pair is always the LAST element when WITHCOORD is on.
/// Only a trailing 2-element array is rewritten, which is why a reply that
/// carries no coordinates at all (a flat member name, or `[member, dist]`)
/// falls through unchanged.
fn geo_coords(frame: Frame) -> Frame {
    match frame {
        Frame::Array(items) if matches!(items.last(), Some(Frame::Array(xy)) if xy.len() == 2) => {
            let last = items.len() - 1;
            let mut out: Vec<Frame> = Vec::with_capacity(items.len());
            for (i, item) in items.into_iter().enumerate() {
                out.push(if i == last {
                    map_elements(item, bulk_to_double)
                } else {
                    item
                });
            }
            Frame::Array(FrameVec::from_vec(out))
        }
        other => other,
    }
}

/// `[key, [[member, score], ...]]` -> the same with Double scores (ZMPOP/BZMPOP).
///
/// The element list is already pair-nested on the wire in RESP2, so this only
/// re-types the second member of each inner pair — via [`scored_flat`], the
/// same helper ZPOPMIN uses, so the two cannot drift.
fn keyed_scored_pairs(frame: Frame) -> Frame {
    match frame {
        Frame::Array(items) if items.len() == 2 => {
            let mut iter = items.into_iter();
            let (Some(k), Some(elems)) = (iter.next(), iter.next()) else {
                return Frame::Array(FrameVec::new());
            };
            Frame::Array(FrameVec::from_vec(vec![
                k,
                map_elements(elems, scored_flat),
            ]))
        }
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::framevec;
    use bytes::Bytes;

    fn bulk(s: &'static str) -> Frame {
        Frame::BulkString(Bytes::from_static(s.as_bytes()))
    }

    fn args(list: &[&'static str]) -> Vec<Frame> {
        list.iter().map(|s| bulk(s)).collect()
    }

    // ---- classification ---------------------------------------------------

    #[test]
    fn withscores_decides_the_shape_not_the_command_name() {
        assert_eq!(
            resp3_shape_of(b"ZRANGE", &args(&["z", "0", "-1", "WITHSCORES"])),
            Resp3Shape::ScoredPairs
        );
        assert_eq!(
            resp3_shape_of(b"ZRANGE", &args(&["z", "0", "-1"])),
            Resp3Shape::None,
            "plain ZRANGE must stay a flat array"
        );
        // Case-insensitive, as the wire allows.
        assert_eq!(
            resp3_shape_of(b"ZRANGE", &args(&["z", "0", "-1", "withscores"])),
            Resp3Shape::ScoredPairs
        );
    }

    #[test]
    fn hrandfield_withvalues_is_pairs_never_a_map() {
        assert_eq!(
            resp3_shape_of(b"HRANDFIELD", &args(&["h", "1", "WITHVALUES"])),
            Resp3Shape::ValuePairs
        );
        assert_eq!(
            resp3_shape_of(b"HRANDFIELD", &args(&["h", "1"])),
            Resp3Shape::None
        );
    }

    #[test]
    fn zpopmin_nesting_depends_on_the_count() {
        assert_eq!(
            resp3_shape_of(b"ZPOPMIN", &args(&["z"])),
            Resp3Shape::ScoredFlat
        );
        assert_eq!(
            resp3_shape_of(b"ZPOPMIN", &args(&["z", "2"])),
            Resp3Shape::ScoredPairs
        );
    }

    #[test]
    fn blocking_pops_are_keyed_not_the_zpopmin_rule() {
        // moon#559. `BZPOPMIN key timeout` is TWO arguments, so the old
        // shared arm with ZPOPMIN read the timeout as a count and answered
        // ScoredPairs — which silently did nothing to a 3-element reply.
        for cmd in [&b"BZPOPMIN"[..], b"BZPOPMAX"] {
            assert_eq!(
                resp3_shape_of(cmd, &args(&["z", "0"])),
                Resp3Shape::KeyedScoredFlat,
                "{} must not inherit ZPOPMIN's count rule",
                String::from_utf8_lossy(cmd)
            );
            // Many keys, same reply shape — the key list never re-nests it.
            assert_eq!(
                resp3_shape_of(cmd, &args(&["z1", "z2", "z3", "0"])),
                Resp3Shape::KeyedScoredFlat
            );
        }
        for cmd in [&b"ZMPOP"[..], b"BZMPOP"] {
            assert_eq!(
                resp3_shape_of(cmd, &args(&["1", "z", "MIN"])),
                Resp3Shape::KeyedScoredPairs,
                "{} answers [key, [[member, score], ...]]",
                String::from_utf8_lossy(cmd)
            );
        }
    }

    #[test]
    fn zrank_withscore_is_positional() {
        assert_eq!(
            resp3_shape_of(b"ZRANK", &args(&["z", "m", "WITHSCORE"])),
            Resp3Shape::ScoredFlat
        );
        assert_eq!(
            resp3_shape_of(b"ZREVRANK", &args(&["z", "m", "withscore"])),
            Resp3Shape::ScoredFlat
        );
        assert_eq!(
            resp3_shape_of(b"ZRANK", &args(&["z", "m"])),
            Resp3Shape::None,
            "plain ZRANK is an Integer and must not be touched"
        );
        assert_eq!(
            resp3_shape_of(b"ZRANK", &args(&["z", "WITHSCORE"])),
            Resp3Shape::None,
            "a MEMBER named WITHSCORE is not the modifier — the modifier is \
             the third argument, and this reply is a bare Integer"
        );
    }

    #[test]
    fn zadd_incr_is_a_double_and_only_in_the_flag_run() {
        assert_eq!(
            resp3_shape_of(b"ZADD", &args(&["z", "INCR", "1", "m"])),
            Resp3Shape::Double
        );
        assert_eq!(
            resp3_shape_of(b"ZADD", &args(&["z", "GT", "CH", "incr", "1", "m"])),
            Resp3Shape::Double,
            "INCR anywhere in the LEADING flag run counts"
        );
        assert_eq!(
            resp3_shape_of(b"ZADD", &args(&["z", "1", "m"])),
            Resp3Shape::None,
            "plain ZADD replies an Integer count"
        );
        assert_eq!(
            resp3_shape_of(b"ZADD", &args(&["z", "1", "INCR"])),
            Resp3Shape::None,
            "a MEMBER named INCR is not the flag — the flag run ended at `1`"
        );
        assert_eq!(
            resp3_shape_of(b"ZADD", &args(&["z", "GT", "1", "a", "2", "INCR"])),
            Resp3Shape::None,
            "and it is still a member two pairs later"
        );
    }

    #[test]
    fn spop_count_switches_to_a_set() {
        assert_eq!(resp3_shape_of(b"SPOP", &args(&["s"])), Resp3Shape::None);
        assert_eq!(resp3_shape_of(b"SPOP", &args(&["s", "2"])), Resp3Shape::Set);
    }

    #[test]
    fn only_the_named_subcommand_converts() {
        assert_eq!(
            resp3_shape_of(b"CONFIG", &args(&["GET", "maxmemory"])),
            Resp3Shape::Map
        );
        assert_eq!(
            resp3_shape_of(b"CONFIG", &args(&["SET", "maxmemory", "0"])),
            Resp3Shape::None
        );
        assert_eq!(
            resp3_shape_of(b"CLIENT", &args(&["INFO"])),
            Resp3Shape::Verbatim
        );
        assert_eq!(
            resp3_shape_of(b"CLIENT", &args(&["LIST"])),
            Resp3Shape::Verbatim
        );
        assert_eq!(resp3_shape_of(b"CLIENT", &args(&["ID"])), Resp3Shape::None);
        assert_eq!(
            resp3_shape_of(b"MEMORY", &args(&["DOCTOR"])),
            Resp3Shape::Verbatim
        );
        // Looks like the same kind of human-readable blob and is NOT verbatim
        // on redis-8.6.1 — the reason this policy is transcribed from a live
        // sweep instead of inferred from what a reply "obviously" is.
        assert_eq!(
            resp3_shape_of(b"MEMORY", &args(&["MALLOC-STATS"])),
            Resp3Shape::None
        );
        assert_eq!(
            resp3_shape_of(b"MEMORY", &args(&["STATS"])),
            Resp3Shape::None,
            "MEMORY STATS is built as a Map by its own handler, not converted here"
        );
        assert_eq!(
            resp3_shape_of(b"XINFO", &args(&["STREAM", "s"])),
            Resp3Shape::Map
        );
        assert_eq!(
            resp3_shape_of(b"XINFO", &args(&["GROUPS", "s"])),
            Resp3Shape::None
        );
    }

    #[test]
    fn info_and_lolwut_are_verbatim_in_every_argument_form() {
        // Redis replies through `addReplyVerbatim` regardless of the section
        // list or VERSION selector, so a classifier keyed on argument count
        // would be wrong. Verified against redis-server 8.6.1.
        for a in [
            vec![],
            args(&["server"]),
            args(&["server", "clients"]),
            args(&["all"]),
        ] {
            assert_eq!(resp3_shape_of(b"INFO", &a), Resp3Shape::Verbatim, "{a:?}");
        }
        assert_eq!(resp3_shape_of(b"LOLWUT", &[]), Resp3Shape::Verbatim);
        assert_eq!(
            resp3_shape_of(b"LOLWUT", &args(&["VERSION", "5"])),
            Resp3Shape::Verbatim
        );
    }

    #[test]
    fn predicates_are_not_in_the_policy_at_all() {
        // The predecessor converted all seven of these to Boolean. Redis
        // 8.6.1 answers Integer for every one, verified on the wire.
        for cmd in [
            &b"SISMEMBER"[..],
            b"HEXISTS",
            b"EXPIRE",
            b"PEXPIRE",
            b"PERSIST",
            b"SETNX",
            b"MSETNX",
        ] {
            assert_eq!(
                resp3_shape_of(cmd, &args(&["k", "v"])),
                Resp3Shape::None,
                "{} must not be converted",
                String::from_utf8_lossy(cmd)
            );
        }
    }

    #[test]
    fn incrbyfloat_is_not_in_the_policy_at_all() {
        // Redis keeps these Bulk so no precision is lost in a float round-trip.
        assert_eq!(
            resp3_shape_of(b"INCRBYFLOAT", &args(&["f", "0.1"])),
            Resp3Shape::None
        );
        assert_eq!(
            resp3_shape_of(b"HINCRBYFLOAT", &args(&["h", "f", "0.1"])),
            Resp3Shape::None
        );
    }

    #[test]
    fn an_unlisted_command_is_never_converted() {
        assert_eq!(resp3_shape_of(b"GET", &args(&["k"])), Resp3Shape::None);
        assert_eq!(resp3_shape_of(b"NOSUCHCMD", &[]), Resp3Shape::None);
    }

    // ---- application ------------------------------------------------------

    #[test]
    fn resp2_is_never_converted() {
        let arr = Frame::Array(framevec![bulk("k"), bulk("v")]);
        assert_eq!(apply_shape(Resp3Shape::Map, arr.clone(), 2), arr);
        assert_eq!(apply_shape(Resp3Shape::ScoredPairs, arr.clone(), 2), arr);
    }

    #[test]
    fn errors_and_nulls_pass_through_every_shape() {
        let err = Frame::Error(Bytes::from_static(b"WRONGTYPE nope"));
        assert_eq!(apply_shape(Resp3Shape::ScoredPairs, err.clone(), 3), err);
        assert_eq!(apply_shape(Resp3Shape::Map, err.clone(), 3), err);
        assert_eq!(
            apply_shape(Resp3Shape::Double, Frame::Null, 3),
            Frame::Null,
            "ZSCORE of an absent member stays Null"
        );
    }

    #[test]
    fn scored_pairs_wraps_and_doubles() {
        let flat = Frame::Array(framevec![bulk("a"), bulk("1"), bulk("b"), bulk("2")]);
        let got = apply_shape(Resp3Shape::ScoredPairs, flat, 3);
        assert_eq!(
            got,
            Frame::Array(framevec![
                Frame::Array(framevec![bulk("a"), Frame::Double(1.0)]),
                Frame::Array(framevec![bulk("b"), Frame::Double(2.0)]),
            ])
        );
    }

    #[test]
    fn value_pairs_wraps_without_doubling() {
        let flat = Frame::Array(framevec![bulk("f"), bulk("v")]);
        let got = apply_shape(Resp3Shape::ValuePairs, flat, 3);
        assert_eq!(
            got,
            Frame::Array(framevec![Frame::Array(framevec![bulk("f"), bulk("v")])]),
            "HRANDFIELD values are opaque strings and must not become Doubles"
        );
    }

    #[test]
    fn an_odd_element_count_passes_through_whole() {
        // A malformed inner reply must not lose its tail or panic.
        let odd = Frame::Array(framevec![bulk("a"), bulk("1"), bulk("b")]);
        assert_eq!(
            apply_shape(Resp3Shape::ScoredPairs, odd.clone(), 3),
            odd,
            "an odd-length scored reply is returned unchanged, not truncated"
        );
    }

    #[test]
    fn an_empty_map_reply_is_an_empty_map_not_an_empty_array() {
        // Oracle (redis-server 8.6.1, RESP3): `HGETALL nosuchkey` -> `%0\r\n`,
        // `CONFIG GET nosuchparam` -> `%0\r\n`. An empty result is still a map;
        // emptiness must not silently change the reply TYPE, or a client that
        // dispatches on the type byte breaks on exactly the miss path.
        assert_eq!(
            apply_shape(Resp3Shape::Map, Frame::Array(framevec![]), 3),
            Frame::Map(Vec::new()),
            "an empty map-shaped reply must serialize as %0, never *0"
        );
    }

    #[test]
    fn an_empty_scored_reply_stays_an_empty_array() {
        let empty = Frame::Array(framevec![]);
        assert_eq!(
            apply_shape(Resp3Shape::ScoredPairs, empty.clone(), 3),
            empty
        );
    }

    #[test]
    fn scored_flat_keeps_the_nesting() {
        let flat = Frame::Array(framevec![bulk("a"), bulk("1.5")]);
        assert_eq!(
            apply_shape(Resp3Shape::ScoredFlat, flat, 3),
            Frame::Array(framevec![bulk("a"), Frame::Double(1.5)]),
            "ZPOPMIN with no count is NOT wrapped"
        );
    }

    #[test]
    fn keyed_scored_flat_types_only_the_score() {
        let flat = Frame::Array(framevec![bulk("z"), bulk("a"), bulk("1.5")]);
        assert_eq!(
            apply_shape(Resp3Shape::KeyedScoredFlat, flat, 3),
            Frame::Array(framevec![bulk("z"), bulk("a"), Frame::Double(1.5)]),
            "BZPOPMIN keeps [key, member] as BulkStrings and re-types only the score"
        );

        // The timeout reply, which BZPOPMIN answers far more often than a hit.
        assert_eq!(
            apply_shape(Resp3Shape::KeyedScoredFlat, Frame::NullArray, 3),
            Frame::NullArray
        );
        // A reply that is not the expected arity passes through whole.
        let odd = Frame::Array(framevec![bulk("z"), bulk("a")]);
        assert_eq!(
            apply_shape(Resp3Shape::KeyedScoredFlat, odd.clone(), 3),
            odd
        );
        // RESP2 is never touched.
        let flat = Frame::Array(framevec![bulk("z"), bulk("a"), bulk("1.5")]);
        assert_eq!(
            apply_shape(Resp3Shape::KeyedScoredFlat, flat.clone(), 2),
            flat
        );
    }

    #[test]
    fn keyed_scored_pairs_types_every_inner_score() {
        let reply = Frame::Array(framevec![
            bulk("z"),
            Frame::Array(framevec![
                Frame::Array(framevec![bulk("a"), bulk("1")]),
                Frame::Array(framevec![bulk("b"), bulk("2.5")]),
            ]),
        ]);
        assert_eq!(
            apply_shape(Resp3Shape::KeyedScoredPairs, reply, 3),
            Frame::Array(framevec![
                bulk("z"),
                Frame::Array(framevec![
                    Frame::Array(framevec![bulk("a"), Frame::Double(1.0)]),
                    Frame::Array(framevec![bulk("b"), Frame::Double(2.5)]),
                ]),
            ]),
            "ZMPOP/BZMPOP re-type the score of EVERY popped element"
        );

        assert_eq!(
            apply_shape(Resp3Shape::KeyedScoredPairs, Frame::NullArray, 3),
            Frame::NullArray,
            "ZMPOP on an empty key stays the null it was"
        );
    }

    #[test]
    fn double_array_preserves_null() {
        let arr = Frame::Array(framevec![bulk("1.5"), Frame::Null]);
        assert_eq!(
            apply_shape(Resp3Shape::DoubleArray, arr, 3),
            Frame::Array(framevec![Frame::Double(1.5), Frame::Null]),
            "ZMSCORE keeps Null for an absent member"
        );
    }

    #[test]
    fn coord_pairs_doubles_both_axes() {
        let arr = Frame::Array(framevec![Frame::Array(framevec![
            bulk("13.361389"),
            bulk("38.115556")
        ])]);
        assert_eq!(
            apply_shape(Resp3Shape::CoordPairs, arr, 3),
            Frame::Array(framevec![Frame::Array(framevec![
                Frame::Double(13.361389),
                Frame::Double(38.115556)
            ])])
        );
    }

    #[test]
    fn an_unparseable_score_stays_bulk() {
        let flat = Frame::Array(framevec![bulk("a"), bulk("notafloat")]);
        assert_eq!(
            apply_shape(Resp3Shape::ScoredPairs, flat, 3),
            Frame::Array(framevec![Frame::Array(framevec![
                bulk("a"),
                bulk("notafloat")
            ])]),
            "a score we cannot parse is left alone; the rest of the reply still converts"
        );
    }

    #[test]
    fn map_and_set_and_verbatim() {
        assert_eq!(
            apply_shape(
                Resp3Shape::Map,
                Frame::Array(framevec![bulk("k"), bulk("v")]),
                3
            ),
            Frame::Map(vec![(bulk("k"), bulk("v"))])
        );
        assert_eq!(
            apply_shape(Resp3Shape::Set, Frame::Array(framevec![bulk("a")]), 3),
            Frame::Set(framevec![bulk("a")])
        );
        assert_eq!(
            apply_shape(Resp3Shape::Verbatim, bulk("id=1 addr=x"), 3),
            Frame::VerbatimString {
                encoding: *b"txt",
                data: Bytes::from_static(b"id=1 addr=x"),
            }
        );
    }

    // ---- moon#577: XREAD/XREADGROUP are a Map keyed by stream name --------

    /// The reply container the stream readers build: `[[name, entries], ...]`.
    fn stream_reply() -> Frame {
        Frame::Array(framevec![Frame::Array(framevec![
            bulk("st"),
            Frame::Array(framevec![Frame::Array(framevec![
                bulk("1-1"),
                Frame::Array(framevec![bulk("f"), bulk("v")]),
            ])]),
        ])])
    }

    #[test]
    fn xread_family_classifies_as_a_stream_map() {
        for cmd in [&b"XREAD"[..], b"XREADGROUP"] {
            assert_eq!(
                resp3_shape_of(cmd, &args(&["COUNT", "10", "STREAMS", "st", "0"])),
                Resp3Shape::StreamMap,
                "{} must carry the StreamMap shape",
                String::from_utf8_lossy(cmd)
            );
        }
        // Neighbours in the same command family must NOT be swept up: XRANGE
        // and XINFO GROUPS keep their arrays.
        assert_eq!(
            resp3_shape_of(b"XRANGE", &args(&["st", "-", "+"])),
            Resp3Shape::None
        );
        assert_eq!(
            resp3_shape_of(b"XINFO", &args(&["GROUPS", "st"])),
            Resp3Shape::None
        );
    }

    #[test]
    fn stream_map_rekeys_only_the_outer_container() {
        let Frame::Map(pairs) = apply_shape(Resp3Shape::StreamMap, stream_reply(), 3) else {
            panic!("XREAD must convert to a Map on RESP3");
        };
        assert_eq!(pairs.len(), 1);
        assert_eq!(pairs[0].0, bulk("st"), "the map key is the stream NAME");
        // The entries below are untouched: only the container re-types.
        assert_eq!(
            pairs[0].1,
            Frame::Array(framevec![Frame::Array(framevec![
                bulk("1-1"),
                Frame::Array(framevec![bulk("f"), bulk("v")]),
            ])])
        );
    }

    #[test]
    fn stream_map_leaves_resp2_and_the_miss_alone() {
        assert_eq!(
            apply_shape(Resp3Shape::StreamMap, stream_reply(), 2),
            stream_reply(),
            "RESP2 keeps the array-of-pairs form"
        );
        assert_eq!(
            apply_shape(Resp3Shape::StreamMap, Frame::NullArray, 3),
            Frame::NullArray,
            "XREAD's miss is a null array in both protocols"
        );
    }

    #[test]
    fn stream_map_passes_through_anything_that_is_not_pairs() {
        // A reply whose elements are not all 2-element arrays is returned
        // WHOLE — never half-converted, never truncated.
        let odd = Frame::Array(framevec![Frame::Array(framevec![bulk("st")])]);
        assert_eq!(apply_shape(Resp3Shape::StreamMap, odd.clone(), 3), odd);
        let flat = Frame::Array(framevec![bulk("st")]);
        assert_eq!(apply_shape(Resp3Shape::StreamMap, flat.clone(), 3), flat);
    }

    // ---- moon#568: GEO WITHCOORD coordinates are Doubles ------------------

    #[test]
    fn geo_family_classifies_only_with_withcoord() {
        for cmd in [
            &b"GEOSEARCH"[..],
            b"GEORADIUS",
            b"GEORADIUS_RO",
            b"GEORADIUSBYMEMBER",
            b"GEORADIUSBYMEMBER_RO",
        ] {
            assert_eq!(
                resp3_shape_of(cmd, &args(&["k", "1", "2", "3", "m", "WITHCOORD"])),
                Resp3Shape::GeoCoords,
                "{} WITHCOORD must carry the GeoCoords shape",
                String::from_utf8_lossy(cmd)
            );
            assert_eq!(
                resp3_shape_of(cmd, &args(&["k", "1", "2", "3", "m", "WITHDIST"])),
                Resp3Shape::None,
                "{} WITHDIST alone re-types nothing",
                String::from_utf8_lossy(cmd)
            );
        }
        // GEOSEARCHSTORE replies with an Integer and must never be classified.
        assert_eq!(
            resp3_shape_of(b"GEOSEARCHSTORE", &args(&["d", "s", "WITHCOORD"])),
            Resp3Shape::None
        );
    }

    #[test]
    fn geo_coords_converts_the_trailing_pair_in_every_option_layout() {
        // WITHCOORD only: [member, [lon, lat]]
        let one = Frame::Array(framevec![Frame::Array(framevec![
            bulk("Palermo"),
            Frame::Array(framevec![bulk("13.36"), bulk("38.11")]),
        ])]);
        assert_eq!(
            apply_shape(Resp3Shape::GeoCoords, one, 3),
            Frame::Array(framevec![Frame::Array(framevec![
                bulk("Palermo"),
                Frame::Array(framevec![Frame::Double(13.36), Frame::Double(38.11)]),
            ])])
        );

        // All three: [member, dist, hash, [lon, lat]] — Redis's fixed order.
        // The distance stays a BulkString and the hash stays an Integer.
        let all = Frame::Array(framevec![Frame::Array(framevec![
            bulk("Palermo"),
            bulk("190.4424"),
            Frame::Integer(3_479_099_956_230_698),
            Frame::Array(framevec![bulk("13.36"), bulk("38.11")]),
        ])]);
        assert_eq!(
            apply_shape(Resp3Shape::GeoCoords, all, 3),
            Frame::Array(framevec![Frame::Array(framevec![
                bulk("Palermo"),
                bulk("190.4424"),
                Frame::Integer(3_479_099_956_230_698),
                Frame::Array(framevec![Frame::Double(13.36), Frame::Double(38.11)]),
            ])])
        );
    }

    #[test]
    fn json_type_of_nothing_is_a_list_of_null() {
        for nothing in [Frame::Null, Frame::NullArray] {
            assert_eq!(
                apply_shape(Resp3Shape::Wrapped, nothing, 3),
                Frame::Array(vec![Frame::Null].into())
            );
        }
        let error = Frame::Error(Bytes::from_static(b"ERR"));
        assert_eq!(apply_shape(Resp3Shape::Wrapped, error.clone(), 3), error);
    }

    #[test]
    fn geo_coords_leaves_coordless_replies_alone() {
        // The member-named-WITHCOORD trap: the classifier fires on the token,
        // the converter must still not touch a reply that has no coordinates.
        let flat = Frame::Array(framevec![bulk("WITHCOORD")]);
        assert_eq!(apply_shape(Resp3Shape::GeoCoords, flat.clone(), 3), flat);

        // WITHDIST-shaped entry: the last element is a Bulk, not a pair.
        let dist = Frame::Array(framevec![Frame::Array(framevec![
            bulk("Palermo"),
            bulk("190.4424"),
        ])]);
        assert_eq!(apply_shape(Resp3Shape::GeoCoords, dist.clone(), 3), dist);

        // RESP2 is untouched.
        let one = Frame::Array(framevec![Frame::Array(framevec![
            bulk("Palermo"),
            Frame::Array(framevec![bulk("13.36"), bulk("38.11")]),
        ])]);
        assert_eq!(apply_shape(Resp3Shape::GeoCoords, one.clone(), 2), one);
    }
}
