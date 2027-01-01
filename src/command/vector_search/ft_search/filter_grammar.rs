//! The KNN prefilter grammar: the `<prefilter>` of `<prefilter>=>[KNN …]` and
//! the explicit `FILTER` clause.
//!
//! ```text
//!   union     = intersect ( '|' intersect )*
//!   intersect = factor+                          (implicit AND)
//!   factor    = '-' factor | '(' union ')' | '*' | '@' name ':' value
//!   value     = '{' tag ( '|' tag )* '}'
//!             | '[' bound bound ']' | '[' lon lat radius [unit] ']'
//!             | '(' words ( '|' words )* ')' | '"' words '"' | word
//! ```
//!
//! A backslash makes the next byte literal inside a tag or a word, which is how
//! RedisVL sends every tag holding a space or punctuation. Anything this
//! grammar cannot honour exactly — a prefix or fuzzy word, an unknown unit — is
//! a parse failure: the caller answers an error, never a wider search
//! (moon#648).

use bytes::Bytes;
use ordered_float::OrderedFloat;

use super::parse::{MAX_KNN_FILTER_CONDITIONS, parse_numeric_bound, parse_plain_number};
use crate::vector::filter::FilterExpr;

/// Parenthesis / negation nesting limit: bounds the recursion here and in the
/// evaluator, which walks the same tree.
const MAX_DEPTH: usize = 32;

/// A parsed prefilter.
#[derive(Debug)]
pub(super) enum FilterTree {
    /// Every document (`*`): no constraint at all.
    All,
    Expr(FilterExpr),
}

/// `None` = the filter cannot be honoured as written.
pub(super) fn parse_filter_tree(s: &[u8]) -> Option<FilterTree> {
    let mut p = Parser {
        s: std::str::from_utf8(s).ok()?.as_bytes(),
        pos: 0,
        leaves: 0,
    };
    let tree = p.union(0)?;
    p.skip_ws();
    (p.pos == p.s.len()).then_some(tree)
}

struct Parser<'a> {
    s: &'a [u8],
    pos: usize,
    leaves: usize,
}

fn and(a: FilterTree, b: FilterTree) -> FilterTree {
    match (a, b) {
        (FilterTree::All, x) | (x, FilterTree::All) => x,
        (FilterTree::Expr(a), FilterTree::Expr(b)) => {
            FilterTree::Expr(FilterExpr::And(Box::new(a), Box::new(b)))
        }
    }
}

fn or(a: FilterTree, b: FilterTree) -> FilterTree {
    match (a, b) {
        (FilterTree::Expr(a), FilterTree::Expr(b)) => {
            FilterTree::Expr(FilterExpr::Or(Box::new(a), Box::new(b)))
        }
        _ => FilterTree::All,
    }
}

/// Split on unescaped `sep`, dropping the escapes. Each part comes back with
/// whether it held an unescaped space once trimmed.
fn split_unescaped(s: &[u8], sep: u8) -> Option<Vec<(String, bool)>> {
    let mut parts: Vec<Vec<(u8, bool)>> = vec![Vec::new()];
    let mut it = s.iter().copied();
    while let Some(b) = it.next() {
        let (b, escaped) = if b == b'\\' {
            (it.next()?, true)
        } else {
            (b, false)
        };
        if b == sep && !escaped {
            parts.push(Vec::new());
        } else if let Some(cur) = parts.last_mut() {
            cur.push((b, escaped));
        }
    }
    let blank = |x: &(u8, bool)| x.0.is_ascii_whitespace() && !x.1;
    parts
        .into_iter()
        .map(|p| {
            let start = p.iter().position(|x| !blank(x))?;
            let end = p.iter().rposition(|x| !blank(x))? + 1;
            let p = &p[start..end];
            let text = String::from_utf8(p.iter().map(|x| x.0).collect()).ok()?;
            Some((text, p.iter().any(blank)))
        })
        .collect()
}

impl Parser<'_> {
    fn peek(&self) -> Option<u8> {
        self.s.get(self.pos).copied()
    }

    fn skip_ws(&mut self) {
        while self.peek().is_some_and(|b| b.is_ascii_whitespace()) {
            self.pos += 1;
        }
    }

    fn eat(&mut self, b: u8) -> bool {
        let hit = self.peek() == Some(b);
        self.pos += usize::from(hit);
        hit
    }

    /// The bytes up to the next unescaped `close`, which is consumed.
    fn until(&mut self, close: u8) -> Option<&[u8]> {
        let start = self.pos;
        while let Some(b) = self.peek() {
            if b == close {
                self.pos += 1;
                return Some(&self.s[start..self.pos - 1]);
            }
            self.pos += if b == b'\\' { 2 } else { 1 };
        }
        None
    }

    fn union(&mut self, depth: usize) -> Option<FilterTree> {
        let mut acc = self.intersect(depth)?;
        loop {
            self.skip_ws();
            if !self.eat(b'|') {
                return Some(acc);
            }
            acc = or(acc, self.intersect(depth)?);
        }
    }

    fn intersect(&mut self, depth: usize) -> Option<FilterTree> {
        let mut acc = self.factor(depth)?;
        loop {
            self.skip_ws();
            if matches!(self.peek(), None | Some(b'|' | b')')) {
                return Some(acc);
            }
            acc = and(acc, self.factor(depth)?);
        }
    }

    fn factor(&mut self, depth: usize) -> Option<FilterTree> {
        if depth >= MAX_DEPTH {
            return None;
        }
        self.skip_ws();
        let b = self.peek()?;
        self.pos += 1;
        match b {
            b'-' => match self.factor(depth + 1)? {
                FilterTree::Expr(e) => Some(FilterTree::Expr(FilterExpr::Not(Box::new(e)))),
                FilterTree::All => None,
            },
            b'(' => {
                let inner = self.union(depth + 1)?;
                self.skip_ws();
                self.eat(b')').then_some(inner)
            }
            b'*' => Some(FilterTree::All),
            b'@' => self.condition().map(FilterTree::Expr),
            _ => None,
        }
    }

    fn leaf(&mut self, e: FilterExpr) -> Option<FilterExpr> {
        self.leaves += 1;
        (self.leaves <= MAX_KNN_FILTER_CONDITIONS).then_some(e)
    }

    /// OR the alternatives of one `{a|b}` / `(a|b)` value.
    fn any_of(
        &mut self,
        alts: Vec<(String, bool)>,
        make: impl Fn(String, bool) -> Option<FilterExpr>,
    ) -> Option<FilterExpr> {
        let mut acc: Option<FilterExpr> = None;
        for (text, multi) in alts {
            let e = make(text, multi)?;
            let e = self.leaf(e)?;
            acc = Some(match acc {
                Some(prev) => FilterExpr::Or(Box::new(prev), Box::new(e)),
                None => e,
            });
        }
        acc
    }

    fn condition(&mut self) -> Option<FilterExpr> {
        let start = self.pos;
        while self.peek().is_some_and(|b| {
            !matches!(b, b':' | b'{' | b'[' | b'(' | b'"') && !b.is_ascii_whitespace()
        }) {
            self.pos += 1;
        }
        let name = &self.s[start..self.pos];
        if name.is_empty() {
            return None;
        }
        let field = Bytes::copy_from_slice(name);
        self.eat(b':');
        self.skip_ws();
        let open = self.peek()?;
        match open {
            b'{' => {
                self.pos += 1;
                let alts = split_unescaped(self.until(b'}')?, b'|')?;
                self.any_of(alts, |text, multi| Some(tag_condition(&field, text, multi)))
            }
            b'[' => {
                self.pos += 1;
                let body = std::str::from_utf8(self.until(b']')?).ok()?;
                let e = range_condition(field, body)?;
                self.leaf(e)
            }
            b'(' | b'"' => {
                self.pos += 1;
                let close = if open == b'(' { b')' } else { b'"' };
                let alts = split_unescaped(self.until(close)?, b'|')?;
                self.any_of(alts, |text, _| words_condition(&field, &text))
            }
            _ => {
                let start = self.pos;
                while self
                    .peek()
                    .is_some_and(|b| !b.is_ascii_whitespace() && !matches!(b, b'|' | b')' | b'('))
                {
                    self.pos += if self.peek() == Some(b'\\') { 2 } else { 1 };
                }
                let word = self.s.get(start..self.pos)?;
                let alts = split_unescaped(word, b'|')?;
                self.any_of(alts, |text, _| words_condition(&field, &text))
            }
        }
    }
}

/// One tag value. Unescaped spaces keep moon's own meaning, a full-text match
/// on the field; a tag that holds a space is written `New\ York`.
fn tag_condition(field: &Bytes, text: String, multi_word: bool) -> FilterExpr {
    let field = field.clone();
    if multi_word {
        let terms = text
            .split_whitespace()
            .map(|t| Bytes::from(t.to_owned()))
            .collect();
        FilterExpr::TextMatch { field, terms }
    } else if text.eq_ignore_ascii_case("true") {
        FilterExpr::BoolEq { field, value: true }
    } else if text.eq_ignore_ascii_case("false") {
        FilterExpr::BoolEq {
            field,
            value: false,
        }
    } else {
        FilterExpr::TagEq {
            field,
            value: Bytes::from(text),
        }
    }
}

/// `@field:(words)`: every word must match. Quotes only group — moon keeps no
/// word positions, so a phrase matches documents holding all of its words.
fn words_condition(field: &Bytes, text: &str) -> Option<FilterExpr> {
    let text = text.trim_matches('"');
    if text.contains(['*', '%', '"', '(', '@', '{', '[', '~']) {
        return None;
    }
    let terms: Vec<Bytes> = text
        .split_whitespace()
        .map(|t| (!t.starts_with('-')).then(|| Bytes::from(t.to_owned())))
        .collect::<Option<_>>()?;
    (!terms.is_empty()).then(|| FilterExpr::TextMatch {
        field: field.clone(),
        terms,
    })
}

/// `[min max]`, or the geo radius `[lon lat radius]` / `[lon lat radius unit]`
/// (kilometres when no unit is given).
fn range_condition(field: Bytes, body: &str) -> Option<FilterExpr> {
    let parts: Vec<&str> = body.split_whitespace().collect();
    if parts.len() == 2 {
        let (min, min_excl) = parse_numeric_bound(parts[0])?;
        let (max, max_excl) = parse_numeric_bound(parts[1])?;
        // An inverted range is REJECTED, not swapped and not tolerated:
        // `BTreeMap::range(min..=max)` panics when start > end, and a
        // shard-thread panic aborts the whole process (moon#664). Plain
        // `min > max`, with no is-finite conjunct, so `[+inf 5]` is caught too.
        if min > max {
            return None;
        }
        return Some(
            if (min - max).abs() < f64::EPSILON && !min_excl && !max_excl {
                FilterExpr::NumEq {
                    field,
                    value: OrderedFloat(min),
                }
            } else {
                FilterExpr::NumRange {
                    field,
                    min: OrderedFloat(min),
                    max: OrderedFloat(max),
                    min_excl,
                    max_excl,
                }
            },
        );
    }
    let km_per_unit = match parts.get(3) {
        None => 1.0,
        Some(u) if u.eq_ignore_ascii_case("km") => 1.0,
        Some(u) if u.eq_ignore_ascii_case("m") => 0.001,
        Some(u) if u.eq_ignore_ascii_case("mi") => 1.609_344,
        Some(u) if u.eq_ignore_ascii_case("ft") => 0.000_304_8,
        Some(_) => return None,
    };
    if !(3..=4).contains(&parts.len()) {
        return None;
    }
    Some(FilterExpr::GeoRadius {
        field,
        lon: parse_plain_number(parts[0])?,
        lat: parse_plain_number(parts[1])?,
        radius_km: parse_plain_number(parts[2])? * km_per_unit,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A compact rendering, so a case reads as input → tree.
    fn show(e: &FilterExpr) -> String {
        let s = |b: &Bytes| String::from_utf8_lossy(b).into_owned();
        match e {
            FilterExpr::TagEq { field, value } => format!("{}={}", s(field), s(value)),
            FilterExpr::BoolEq { field, value } => format!("{}=?{value}", s(field)),
            FilterExpr::NumEq { field, value } => format!("{}=#{value}", s(field)),
            FilterExpr::NumRange {
                field,
                min,
                max,
                min_excl,
                max_excl,
            } => {
                let (l, r) = (
                    if *min_excl { "(" } else { "[" },
                    if *max_excl { ")" } else { "]" },
                );
                format!("{}{l}{min},{max}{r}", s(field))
            }
            FilterExpr::GeoRadius {
                field, radius_km, ..
            } => format!("{}~{radius_km}", s(field)),
            FilterExpr::TextMatch { field, terms } => {
                format!(
                    "{}:{}",
                    s(field),
                    terms.iter().map(s).collect::<Vec<_>>().join("+")
                )
            }
            FilterExpr::And(a, b) => format!("({} & {})", show(a), show(b)),
            FilterExpr::Or(a, b) => format!("({} | {})", show(a), show(b)),
            FilterExpr::Not(a) => format!("!{}", show(a)),
        }
    }

    /// The left column is RedisVL 0.35's own output for each filter helper.
    #[test]
    fn reads_every_filter_redisvl_writes() {
        for (q, want) in [
            (r"@u:{a\ b\-c\.d\@e}", "u=a b-c.d@e"),
            ("@u:{b|a}", "(u=b | u=a)"),
            ("(-@u:{a})", "!u=a"),
            ("@n:[5 5]", "n=#5"),
            ("(-@n:[5 5])", "!n=#5"),
            ("@n:[(5 +inf]", "n(5,inf]"),
            ("@n:[-inf 5.5]", "n[-inf,5.5]"),
            ("@txt:(hello)", "txt:hello"),
            (r#"@txt:("hello moon")"#, "txt:hello+moon"),
            (r#"(-@txt:"hello")"#, "!txt:hello"),
            ("@txt:(a|b)", "(txt:a | txt:b)"),
            ("(@u:{a} @n:[(3 +inf])", "(u=a & n(3,inf])"),
            ("(@u:{a} | @n:[(3 +inf])", "(u=a | n(3,inf])"),
            ("((@u:{a} | @u:{b}) (-@n:[3 3]))", "((u=a | u=b) & !n=#3)"),
            ("@g:[1 2 3 km]", "g~3"),
            // `|` binds looser than juxtaposition.
            ("@u:{a} @u:{b} | @u:{c}", "((u=a & u=b) | u=c)"),
            ("(*) @u:{a}", "u=a"),
            // Moon's own spellings keep their meaning.
            ("@body:{red apple}", "body:red+apple"),
            ("@on:{TRUE}", "on=?true"),
        ] {
            match parse_filter_tree(q.as_bytes()) {
                Some(FilterTree::Expr(e)) => assert_eq!(show(&e), want, "{q}"),
                other => panic!("{q}: {other:?}"),
            }
        }
        assert!(matches!(parse_filter_tree(b"(*)"), Some(FilterTree::All)));
        assert!(matches!(
            parse_filter_tree(b"(@u:{a} | *)"),
            Some(FilterTree::All)
        ));
    }

    /// Never a silently wider search: all of these are refused.
    #[test]
    fn refuses_what_it_cannot_honour() {
        let deep = format!("{}@u:{{a}}{}", "(".repeat(40), ")".repeat(40));
        let negs = format!("{}@u:{{a}}", "-".repeat(10_000));
        for q in [
            "",
            "()",
            "(@u:{a}",
            "@u:{a})",
            "@u:{a",
            "@u:{}",
            "@u:{a|}",
            "@u:{a} |",
            "-*",
            "@txt:(he*)",
            "@txt:(%%helo%%)",
            "@txt:(a -b)",
            "@n:[5 1]",
            "@n:[+inf 5]",
            "@n:[1]",
            "@g:[1 2 3 parsec]",
            "u:{a}",
            "@u:{a} garbage",
            "@u:{a\\",
            "@:{a}",
            &deep,
            &negs,
        ] {
            assert!(parse_filter_tree(q.as_bytes()).is_none(), "{q:.60}");
        }
    }
}
