//! The `FILTER` expression of `FT.AGGREGATE`.
//!
//! `@f` fields, number and string literals, `NULL`; `==` `!=` `<` `<=` `>`
//! `>=`; `&&`, `||`, `!`, parentheses; `exists(@f)`. Arithmetic and the other
//! functions of RediSearch are refused, never ignored: a filter that silently
//! passes everything is a wrong answer.

#![cfg(feature = "text-index")]

use std::cmp::Ordering;

use bytes::Bytes;

use crate::text::aggregate::{AggregateRow, AggregateValue, row_get};

/// Deepest nesting of parentheses and `!`.
const MAX_DEPTH: usize = 32;

#[derive(Debug, Clone, PartialEq)]
pub struct RowFilter(Expr);

#[derive(Debug, Clone, PartialEq)]
enum Expr {
    Any(Vec<Expr>),
    All(Vec<Expr>),
    Not(Box<Expr>),
    Exists(Bytes),
    Compare(Operand, Cmp, Operand),
    /// A value by itself: true unless missing, empty or zero.
    Truthy(Operand),
}

#[derive(Debug, Clone, PartialEq)]
enum Operand {
    /// Without the `@`.
    Field(Bytes),
    Number(f64),
    Text(Bytes),
    Null,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Cmp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl RowFilter {
    /// # Errors
    /// What is wrong with the expression.
    pub fn parse(text: &[u8]) -> Result<Self, &'static str> {
        let mut p = Parser {
            text,
            at: 0,
            depth: 0,
        };
        let expr = p.any()?;
        p.skip_spaces();
        if p.at < text.len() {
            return Err("unsupported FILTER expression");
        }
        Ok(Self(expr))
    }

    /// Call `f` with the name of each field the expression reads.
    pub fn each_field(&self, f: &mut impl FnMut(&Bytes)) {
        self.0.each_field(f);
    }

    /// The same filter for an index whose fields hold numbers where `numeric`
    /// says so: a quoted number compares with those as a number. With any other
    /// field it compares as text, so that the tag `001` is not `'1'`.
    #[must_use]
    pub fn for_fields(&self, numeric: &impl Fn(&Bytes) -> bool) -> Self {
        Self(self.0.for_fields(numeric))
    }

    #[must_use]
    pub fn accepts(&self, row: &AggregateRow) -> bool {
        self.0.holds(row)
    }
}

impl Expr {
    fn each_field(&self, f: &mut impl FnMut(&Bytes)) {
        let mut operand = |o: &Operand| {
            if let Operand::Field(name) = o {
                f(name);
            }
        };
        match self {
            Self::Any(all) | Self::All(all) => all.iter().for_each(|e| e.each_field(f)),
            Self::Not(e) => e.each_field(f),
            Self::Exists(name) => f(name),
            Self::Compare(a, _, b) => {
                operand(a);
                operand(b);
            }
            Self::Truthy(o) => operand(o),
        }
    }

    fn for_fields(&self, numeric: &impl Fn(&Bytes) -> bool) -> Self {
        let all = |list: &[Self]| list.iter().map(|e| e.for_fields(numeric)).collect();
        let beside = |one: &Operand, other: &Operand| match (one, other) {
            (Operand::Text(t), Operand::Field(name)) if numeric(name) => {
                number_in(t).map_or_else(|| one.clone(), Operand::Number)
            }
            _ => one.clone(),
        };
        match self {
            Self::Any(list) => Self::Any(all(list)),
            Self::All(list) => Self::All(all(list)),
            Self::Not(e) => Self::Not(Box::new(e.for_fields(numeric))),
            Self::Compare(a, cmp, b) => Self::Compare(beside(a, b), *cmp, beside(b, a)),
            Self::Exists(_) | Self::Truthy(_) => self.clone(),
        }
    }

    fn holds(&self, row: &AggregateRow) -> bool {
        match self {
            Self::Any(any) => any.iter().any(|e| e.holds(row)),
            Self::All(all) => all.iter().all(|e| e.holds(row)),
            Self::Not(e) => !e.holds(row),
            Self::Exists(name) => row_get(row, name).is_some_and(|v| !is_null(v)),
            Self::Compare(a, cmp, b) => {
                let quoted = [a, b].iter().any(|o| matches!(o, Operand::Text(_)));
                let (a, b) = (a.value(row), b.value(row));
                let order = match (is_null(&a), is_null(&b)) {
                    (true, true) => Some(Ordering::Equal),
                    (true, false) | (false, true) => None,
                    (false, false) => match (&a, &b) {
                        (AggregateValue::Str(a), AggregateValue::Str(b)) if quoted => {
                            Some(a.cmp(b))
                        }
                        _ => compare(&a, &b),
                    },
                };
                match (cmp, order) {
                    (Cmp::Ne, None) => true,
                    (_, None) => false,
                    (Cmp::Eq, Some(o)) => o.is_eq(),
                    (Cmp::Ne, Some(o)) => o.is_ne(),
                    (Cmp::Lt, Some(o)) => o.is_lt(),
                    (Cmp::Le, Some(o)) => o.is_le(),
                    (Cmp::Gt, Some(o)) => o.is_gt(),
                    (Cmp::Ge, Some(o)) => o.is_ge(),
                }
            }
            Self::Truthy(o) => match o.value(row) {
                AggregateValue::Null => false,
                AggregateValue::Str(s) => !s.is_empty() && number_in(&s) != Some(0.0),
                v => number(&v) != Some(0.0),
            },
        }
    }
}

impl Operand {
    fn value(&self, row: &AggregateRow) -> AggregateValue {
        match self {
            Self::Field(name) => row_get(row, name).cloned().unwrap_or(AggregateValue::Null),
            Self::Number(n) => AggregateValue::Float((*n).into()),
            Self::Text(t) => AggregateValue::Str(t.clone()),
            Self::Null => AggregateValue::Null,
        }
    }
}

fn is_null(v: &AggregateValue) -> bool {
    matches!(v, AggregateValue::Null)
}

fn number_in(s: &[u8]) -> Option<f64> {
    std::str::from_utf8(s).ok()?.trim().parse().ok()
}

fn number(v: &AggregateValue) -> Option<f64> {
    match v {
        AggregateValue::Null => None,
        AggregateValue::Int(n) => Some(*n as f64),
        AggregateValue::Float(f) => Some(f.into_inner()),
        AggregateValue::Str(s) => number_in(s),
    }
}

/// As numbers when both are, as text when both are text, else not at all.
fn compare(a: &AggregateValue, b: &AggregateValue) -> Option<Ordering> {
    if let (Some(a), Some(b)) = (number(a), number(b)) {
        return a.partial_cmp(&b);
    }
    match (a, b) {
        (AggregateValue::Str(a), AggregateValue::Str(b)) => Some(a.cmp(b)),
        _ => None,
    }
}

struct Parser<'a> {
    text: &'a [u8],
    at: usize,
    depth: usize,
}

impl Parser<'_> {
    fn skip_spaces(&mut self) {
        while self.text.get(self.at).is_some_and(u8::is_ascii_whitespace) {
            self.at += 1;
        }
    }

    fn eat(&mut self, token: &[u8]) -> bool {
        self.skip_spaces();
        let found = self
            .text
            .get(self.at..)
            .is_some_and(|t| t.starts_with(token));
        if found {
            self.at += token.len();
        }
        found
    }

    fn any(&mut self) -> Result<Expr, &'static str> {
        let mut parts = vec![self.all()?];
        while self.eat(b"||") {
            parts.push(self.all()?);
        }
        Ok(one_or(parts, Expr::Any))
    }

    fn all(&mut self) -> Result<Expr, &'static str> {
        let mut parts = vec![self.term()?];
        while self.eat(b"&&") {
            parts.push(self.term()?);
        }
        Ok(one_or(parts, Expr::All))
    }

    fn nested(
        &mut self,
        f: impl FnOnce(&mut Self) -> Result<Expr, &'static str>,
    ) -> Result<Expr, &'static str> {
        if self.depth >= MAX_DEPTH {
            return Err("FILTER expression is nested too deeply");
        }
        self.depth += 1;
        let out = f(self);
        self.depth -= 1;
        out
    }

    fn term(&mut self) -> Result<Expr, &'static str> {
        self.skip_spaces();
        if self.text.get(self.at) == Some(&b'!') {
            self.at += 1;
            return Ok(Expr::Not(Box::new(self.nested(Self::term)?)));
        }
        if self.eat(b"(") {
            let inner = self.nested(Self::any)?;
            return if self.eat(b")") {
                Ok(inner)
            } else {
                Err("missing ) in FILTER expression")
            };
        }
        let left = match self.operand()? {
            Ok(operand) => operand,
            Err(exists) => return Ok(exists),
        };
        for (token, cmp) in [
            (&b"=="[..], Cmp::Eq),
            (b"!=", Cmp::Ne),
            (b"<=", Cmp::Le),
            (b">=", Cmp::Ge),
            (b"<", Cmp::Lt),
            (b">", Cmp::Gt),
        ] {
            if self.eat(token) {
                return match self.operand()? {
                    Ok(right) => Ok(Expr::Compare(left, cmp, right)),
                    Err(_) => Err("unsupported FILTER expression"),
                };
            }
        }
        Ok(Expr::Truthy(left))
    }

    /// An operand, or the one function there is.
    fn operand(&mut self) -> Result<Result<Operand, Expr>, &'static str> {
        const BAD: &str = "unsupported FILTER expression";
        self.skip_spaces();
        let rest = self.text.get(self.at..).unwrap_or_default();
        match rest.first() {
            Some(b'@') => {
                self.at += 1;
                self.field().map(|f| Ok(Operand::Field(f)))
            }
            Some(&quote @ (b'"' | b'\'')) => {
                let mut out = Vec::new();
                let mut bytes = rest.iter().enumerate().skip(1);
                while let Some((i, &b)) = bytes.next() {
                    if b == quote {
                        self.at += i + 1;
                        return Ok(Ok(Operand::Text(Bytes::from(out))));
                    }
                    let b = if b == b'\\' {
                        *bytes.next().ok_or(BAD)?.1
                    } else {
                        b
                    };
                    out.push(b);
                }
                Err("unterminated string in FILTER expression")
            }
            Some(b'0'..=b'9' | b'-' | b'+' | b'.') => {
                let len = rest
                    .iter()
                    .enumerate()
                    .take_while(|&(i, b)| {
                        b.is_ascii_digit()
                            || matches!(b, b'.' | b'e' | b'E')
                            || (matches!(b, b'-' | b'+')
                                && (i == 0 || matches!(rest[i - 1], b'e' | b'E')))
                    })
                    .count();
                self.at += len;
                number_in(&rest[..len])
                    .map(|n| Ok(Operand::Number(n)))
                    .ok_or(BAD)
            }
            Some(b) if b.is_ascii_alphabetic() => {
                let len = rest.iter().take_while(|b| b.is_ascii_alphabetic()).count();
                let word = &rest[..len];
                self.at += len;
                if word.eq_ignore_ascii_case(b"NULL") {
                    return Ok(Ok(Operand::Null));
                }
                if word.eq_ignore_ascii_case(b"exists") && self.eat(b"(") && self.eat(b"@") {
                    let field = self.field()?;
                    if self.eat(b")") {
                        return Ok(Err(Expr::Exists(field)));
                    }
                }
                Err(BAD)
            }
            _ => Err(BAD),
        }
    }

    fn field(&mut self) -> Result<Bytes, &'static str> {
        let rest = self.text.get(self.at..).unwrap_or_default();
        let len = rest
            .iter()
            .take_while(|b| b.is_ascii_alphanumeric() || **b == b'_' || !b.is_ascii())
            .count();
        if len == 0 {
            return Err("unsupported FILTER expression");
        }
        self.at += len;
        Ok(Bytes::copy_from_slice(&rest[..len]))
    }
}

fn one_or(mut parts: Vec<Expr>, many: impl FnOnce(Vec<Expr>) -> Expr) -> Expr {
    match parts.pop() {
        Some(only) if parts.is_empty() => only,
        Some(last) => {
            parts.push(last);
            many(parts)
        }
        None => many(parts),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row() -> AggregateRow {
        let text = |s: &'static str| AggregateValue::Str(Bytes::from_static(s.as_bytes()));
        let mut row = AggregateRow::new();
        for (name, value) in [
            ("@n", text("3")),
            ("s", text("abc")),
            ("zero", text("0")),
            ("gone", AggregateValue::Null),
            ("count", AggregateValue::Int(7)),
        ] {
            row.push((Bytes::from_static(name.as_bytes()), value));
        }
        row
    }

    #[test]
    fn expressions_are_evaluated() {
        for (text, want) in [
            ("exists(@n)", true),
            ("!exists(@n)", false),
            ("!exists(@gone)", true),
            ("!exists(@never)", true),
            ("@n == 3", true),
            ("@n==3.0", true),
            ("@n != 3", false),
            ("@n > 2 && @n < 4", true),
            ("@n > 5 || @count >= 7", true),
            ("@n > 5 || @s == 'abc' && @count == 8", false),
            ("(@n > 5 || @s == 'abc') && @count == 7", true),
            ("!(@n > 5)", true),
            ("@s == \"a\\bc\"", true),
            ("@s > 'abb'", true),
            ("@s == 3", false),
            ("@s != 3", true),
            ("@gone == NULL", true),
            ("@n != NULL", true),
            ("@gone < 1", false),
            ("@s", true),
            ("@zero", false),
            ("@gone", false),
            ("-1e2 < @n", true),
        ] {
            let filter = RowFilter::parse(text.as_bytes()).expect(text);
            assert_eq!(filter.accepts(&row()), want, "{text}");
        }
    }

    /// As Redis 8: see `RowFilter::for_fields`.
    #[test]
    fn a_quoted_number_is_text_except_beside_a_numeric_field() {
        for (text, as_text, as_number) in [
            ("@n == '3'", true, true),
            ("@n == '3.0'", false, true),
            ("'03' == @n", false, true),
            ("@n < '10'", false, true),
            ("!(@n == '3.0') || @n == 'x'", true, false),
            ("@count == '7'", true, true),
        ] {
            let filter = RowFilter::parse(text.as_bytes()).expect(text);
            assert_eq!(filter.accepts(&row()), as_text, "{text}");
            let filter = filter.for_fields(&|name| name.ends_with(b"n"));
            assert_eq!(filter.accepts(&row()), as_number, "{text}");
        }
    }

    #[test]
    fn what_is_not_supported_is_refused() {
        let deep = "(".repeat(40);
        let nots = "!".repeat(40_000);
        for text in [
            "",
            "@",
            "@n + 1 > 2",
            "@n ==",
            "upper(@s) == 'ABC'",
            "exists(@n",
            "exists('n')",
            "(@n",
            "@n)",
            "'open",
            "@s == exists(@n)",
            "--1 == 1",
            deep.as_str(),
            nots.as_str(),
        ] {
            assert!(RowFilter::parse(text.as_bytes()).is_err(), "{text}");
        }
    }

    #[test]
    fn the_fields_it_reads_are_listed() {
        let filter = RowFilter::parse(b"exists(@a) && (@b > @c || !@d)").expect("parses");
        let mut names = Vec::new();
        filter.each_field(&mut |f| names.push(f.clone()));
        assert_eq!(names, ["a", "b", "c", "d"]);
    }
}
