//! JSONPath, as RedisJSON reads it: `$`-rooted paths that select any number of
//! values, and the older `.a.b` / `a[0]` form that names one.
//!
//! No step selects a value twice, so a result never outgrows the document
//! however long the path is. Redis repeats a value that a path names twice
//! (`$[0,0]`), and can be made to double its work with every such step. A
//! filter may only look at a fixed place under the element it tests.

use serde_json::Value;

/// Longest accepted path. Every step can cost a walk over the document.
const MAX_PATH_BYTES: usize = 4096;
/// Most `..` in one path, each of which walks the whole document.
const MAX_DESCENTS: usize = 8;
/// Deepest nesting in a filter, of parentheses and of filters in its operands.
/// The parser recurses: without a limit a path could exhaust a shard's stack.
const MAX_FILTER_DEPTH: usize = 16;

/// One way down from a value to a part of it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Step {
    Key(String),
    Index(usize),
}

#[derive(Debug, Clone, PartialEq)]
enum Selector {
    Keys(Vec<String>),
    Indexes(Vec<i64>),
    Slice {
        start: Option<i64>,
        end: Option<i64>,
        step: usize,
    },
    All,
    Filter(Filter),
}

#[derive(Debug, Clone, PartialEq)]
struct Segment {
    /// Written after `..`: applies to the value and everything inside it.
    descend: bool,
    selector: Selector,
}

/// A parsed path.
#[derive(Debug, Clone, PartialEq)]
pub struct Path {
    segments: Vec<Segment>,
    legacy: bool,
}

#[derive(Debug, Clone, PartialEq)]
enum Filter {
    Or(Vec<Filter>),
    And(Vec<Filter>),
    Exists(Vec<PathStep>),
    Compare(Operand, Cmp, Operand),
}

#[derive(Debug, Clone, PartialEq)]
enum PathStep {
    Key(String),
    Index(i64),
}

#[derive(Debug, Clone, PartialEq)]
enum Operand {
    Literal(Value),
    /// A fixed place under the tested element (`@.a[0]`).
    Here(Vec<PathStep>),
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

/// Where a path could not be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("ERR invalid JSON path at position {0}")]
pub struct PathError(pub usize);

/// A selected value and how to reach it from the root.
#[derive(Debug, Clone)]
pub struct Node<'a> {
    pub value: &'a Value,
    pub steps: Vec<Step>,
}

impl Path {
    /// # Errors
    /// The position of the first byte that is not part of a path.
    pub fn parse(text: &str) -> Result<Self, PathError> {
        if text.len() > MAX_PATH_BYTES {
            return Err(PathError(MAX_PATH_BYTES));
        }
        let mut p = Parser {
            text,
            bytes: text.as_bytes(),
            at: 0,
        };
        let legacy = !(text == "$" || text.starts_with("$.") || text.starts_with("$["));
        let mut segments = Vec::new();
        if !legacy {
            p.at = 1;
        } else if text == "." {
            p.at = 1;
        } else if !(text.starts_with('.') || text.starts_with('[')) {
            segments.push(Segment {
                descend: false,
                selector: Selector::Keys(vec![p.name()?]),
            });
        }
        while p.at < p.bytes.len() {
            segments.push(p.segment()?);
        }
        if segments.iter().filter(|s| s.descend).count() > MAX_DESCENTS {
            return Err(PathError(text.len()));
        }
        Ok(Self { segments, legacy })
    }

    /// Written in the older form, whose commands answer one value, not a list.
    #[must_use]
    pub fn is_legacy(&self) -> bool {
        self.legacy
    }

    #[must_use]
    pub fn is_root(&self) -> bool {
        self.segments.is_empty()
    }

    /// Every value the path selects, once.
    #[must_use]
    pub fn select<'a>(&self, root: &'a Value) -> Vec<Node<'a>> {
        let mut nodes = vec![Node {
            value: root,
            steps: Vec::new(),
        }];
        for segment in &self.segments {
            if segment.descend {
                nodes = with_descendants(nodes);
            }
            let mut next = Vec::new();
            for node in &nodes {
                segment.selector.apply(node, &mut next);
            }
            nodes = next;
        }
        nodes
    }

    /// Where the path leads in `root`, sorted, leaving out what lies inside
    /// another result.
    #[must_use]
    pub fn places(&self, root: &Value) -> Vec<Vec<Step>> {
        let mut all: Vec<Vec<Step>> = self.select(root).into_iter().map(|n| n.steps).collect();
        all.sort_unstable();
        let mut kept: Vec<Vec<Step>> = Vec::with_capacity(all.len());
        for steps in all {
            // Sorted, so a value comes right after the one that contains it.
            if !kept.last().is_some_and(|outer| steps.starts_with(outer)) {
                kept.push(steps);
            }
        }
        kept
    }

    /// The first value the path selects.
    #[must_use]
    pub fn first<'a>(&self, root: &'a Value) -> Option<&'a Value> {
        // The usual path names one place: no list, no allocation.
        let mut at = root;
        for segment in &self.segments {
            at = match (&segment.selector, segment.descend) {
                (Selector::Keys(k), false) if k.len() == 1 => at.get(k.first()?)?,
                (Selector::Indexes(i), false) if i.len() == 1 => element(at, *i.first()?)?,
                _ => return self.select(root).first().map(|n| n.value),
            };
        }
        Some(at)
    }

    /// The path without its last step, and the object key that step names:
    /// where a value the path does not find yet would be added.
    #[must_use]
    pub fn split_new_key(&self) -> Option<(Path, &str)> {
        let (last, parent) = self.segments.split_last()?;
        match &last.selector {
            Selector::Keys(k) if k.len() == 1 && !last.descend => Some((
                Path {
                    segments: parent.to_vec(),
                    legacy: self.legacy,
                },
                k.first()?,
            )),
            _ => None,
        }
    }

    /// Names exactly one place, existing or not.
    #[must_use]
    pub fn is_static(&self) -> bool {
        self.segments.iter().all(|s| {
            !s.descend
                && match &s.selector {
                    Selector::Keys(k) => k.len() == 1,
                    Selector::Indexes(i) => i.len() == 1,
                    _ => false,
                }
        })
    }

    /// Whether the last step is a single array position.
    #[must_use]
    pub fn ends_in_index(&self) -> bool {
        matches!(
            self.segments.last(),
            Some(Segment { descend: false, selector: Selector::Indexes(i) }) if i.len() == 1
        )
    }
}

/// The value `steps` leads to.
#[must_use]
pub fn resolve_mut<'a>(root: &'a mut Value, steps: &[Step]) -> Option<&'a mut Value> {
    steps.iter().try_fold(root, |at, step| match step {
        Step::Key(k) => at.get_mut(k.as_str()),
        Step::Index(i) => at.get_mut(*i),
    })
}

/// Take the values at `places`, as [`Path::places`] gives them, out of their
/// containers. One pass over each container that changes:
/// taking members out one at a time moves all that follow, every time.
pub fn remove_all(root: &mut Value, places: &[Vec<Step>]) {
    remove_below(root, places, 0);
}

/// [`remove_all`] for places that share their first `depth` steps, which lead
/// to `at`.
fn remove_below(at: &mut Value, places: &[Vec<Step>], depth: usize) {
    // One group for each child that goes or has something inside it that does.
    let groups: Vec<&[Vec<Step>]> = places
        .chunk_by(|a, b| a.get(depth) == b.get(depth))
        .collect();
    let step_of = |group: &&[Vec<Step>]| group.first().and_then(|steps| steps.get(depth)).cloned();
    let steps: Vec<Option<Step>> = groups.iter().map(step_of).collect();
    let keep = |step: Step, child: &mut Value| {
        let Ok(i) = steps.binary_search(&Some(step)) else {
            return true;
        };
        match groups.get(i) {
            Some([only]) if only.len() == depth + 1 => false,
            Some(group) => {
                remove_below(child, group, depth + 1);
                true
            }
            None => true,
        }
    };
    match at {
        Value::Object(map) => map.retain(|k, v| keep(Step::Key(k.clone()), v)),
        Value::Array(items) => {
            let mut i = 0;
            items.retain_mut(|v| {
                i += 1;
                keep(Step::Index(i - 1), v)
            });
        }
        _ => {}
    }
}

/// `nodes` and everything inside them, each value once.
fn with_descendants(nodes: Vec<Node<'_>>) -> Vec<Node<'_>> {
    fn walk<'a>(
        node: Node<'a>,
        seen: &mut std::collections::HashSet<*const Value>,
        out: &mut Vec<Node<'a>>,
    ) {
        if !seen.insert(std::ptr::from_ref(node.value)) {
            return;
        }
        let at = out.len();
        out.push(node);
        let Some(node) = out.get(at).cloned() else {
            return;
        };
        let mut children = Vec::new();
        Selector::All.apply(&node, &mut children);
        for child in children {
            walk(child, seen, out);
        }
    }
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::new();
    for node in nodes {
        walk(node, &mut seen, &mut out);
    }
    out
}

/// Array element `i`, counted from the end when negative. As in Redis, a
/// negative position before the start means the first element.
fn element(value: &Value, i: i64) -> Option<&Value> {
    let items = value.as_array()?;
    items.get(position(i, items.len())?)
}

fn position(i: i64, len: usize) -> Option<usize> {
    let len = i64::try_from(len).ok()?;
    usize::try_from(if i < 0 {
        i.saturating_add(len).max(0)
    } else {
        i
    })
    .ok()
    .filter(|&i| (i as i64) < len)
}

impl Selector {
    fn apply<'a>(&self, node: &Node<'a>, out: &mut Vec<Node<'a>>) {
        let mut push = |value: &'a Value, step: Step| {
            let mut steps = Vec::with_capacity(node.steps.len() + 1);
            steps.extend_from_slice(&node.steps);
            steps.push(step);
            out.push(Node { value, steps });
        };
        match (self, node.value) {
            (Self::Keys(keys), Value::Object(map)) => {
                let mut seen = std::collections::HashSet::new();
                for key in keys {
                    if (keys.len() == 1 || seen.insert(key))
                        && let Some(v) = map.get(key)
                    {
                        push(v, Step::Key(key.clone()));
                    }
                }
            }
            (Self::Indexes(list), Value::Array(items)) => {
                // A list can name one element twice, also as `0` and `-3`.
                let mut seen = std::collections::HashSet::new();
                for &i in list {
                    if let Some(i) = position(i, items.len())
                        && (list.len() == 1 || seen.insert(i))
                        && let Some(v) = items.get(i)
                    {
                        push(v, Step::Index(i));
                    }
                }
            }
            (Self::Slice { start, end, step }, Value::Array(items)) => {
                let (from, to) = slice_bounds(*start, *end, items.len());
                for i in (from..to).step_by(*step) {
                    if let Some(v) = items.get(i) {
                        push(v, Step::Index(i));
                    }
                }
            }
            (Self::All, Value::Object(map)) => {
                for (k, v) in map {
                    push(v, Step::Key(k.clone()));
                }
            }
            (Self::All, Value::Array(items)) => {
                for (i, v) in items.iter().enumerate() {
                    push(v, Step::Index(i));
                }
            }
            (Self::Filter(f), Value::Array(items)) => {
                for (i, v) in items.iter().enumerate() {
                    if f.accepts(v) {
                        push(v, Step::Index(i));
                    }
                }
            }
            (Self::Filter(f), Value::Object(map)) => {
                for (k, v) in map {
                    if f.accepts(v) {
                        push(v, Step::Key(k.clone()));
                    }
                }
            }
            _ => {}
        }
    }
}

fn slice_bounds(start: Option<i64>, end: Option<i64>, len: usize) -> (usize, usize) {
    let clamp = |i: i64| {
        let i = if i < 0 {
            i.saturating_add(len as i64).max(0)
        } else {
            i
        };
        usize::try_from(i).unwrap_or(len).min(len)
    };
    (clamp(start.unwrap_or(0)), end.map_or(len, clamp))
}

fn walk_fixed<'a>(from: &'a Value, steps: &[PathStep]) -> Option<&'a Value> {
    steps.iter().try_fold(from, |at, step| match step {
        PathStep::Key(k) => at.get(k.as_str()),
        PathStep::Index(i) => element(at, *i),
    })
}

impl Filter {
    fn accepts(&self, element: &Value) -> bool {
        match self {
            Self::Or(any) => any.iter().any(|f| f.accepts(element)),
            Self::And(all) => all.iter().all(|f| f.accepts(element)),
            Self::Exists(steps) => walk_fixed(element, steps).is_some(),
            Self::Compare(a, cmp, b) => match (a.value(element), b.value(element)) {
                (Some(a), Some(b)) => cmp.holds(a, b),
                // What is missing differs from everything, as in Redis.
                _ => *cmp == Cmp::Ne,
            },
        }
    }
}

impl Operand {
    fn value<'a>(&'a self, element: &'a Value) -> Option<&'a Value> {
        match self {
            Self::Literal(v) => Some(v),
            Self::Here(steps) => walk_fixed(element, steps),
        }
    }
}

impl Cmp {
    fn holds(self, a: &Value, b: &Value) -> bool {
        use std::cmp::Ordering;
        let order = match (a, b) {
            (Value::Number(x), Value::Number(y)) => compare_numbers(x, y),
            (Value::String(x), Value::String(y)) => Some(x.cmp(y)),
            _ => None,
        };
        match self {
            Self::Eq => order.map_or_else(|| a == b, Ordering::is_eq),
            Self::Ne => order.map_or_else(|| a != b, Ordering::is_ne),
            Self::Lt => order.is_some_and(Ordering::is_lt),
            Self::Le => order.is_some_and(Ordering::is_le),
            Self::Gt => order.is_some_and(Ordering::is_gt),
            Self::Ge => order.is_some_and(Ordering::is_ge),
        }
    }
}

fn compare_numbers(a: &serde_json::Number, b: &serde_json::Number) -> Option<std::cmp::Ordering> {
    match (a.as_i64(), b.as_i64()) {
        (Some(x), Some(y)) => Some(x.cmp(&y)),
        _ => a.as_f64()?.partial_cmp(&b.as_f64()?),
    }
}

struct Parser<'a> {
    text: &'a str,
    bytes: &'a [u8],
    at: usize,
}

impl Parser<'_> {
    fn fail<T>(&self) -> Result<T, PathError> {
        Err(PathError(self.at))
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.at).copied()
    }

    fn eat(&mut self, token: &str) -> bool {
        let found = self
            .bytes
            .get(self.at..)
            .is_some_and(|rest| rest.starts_with(token.as_bytes()));
        if found {
            self.at += token.len();
        }
        found
    }

    fn expect(&mut self, token: &str) -> Result<(), PathError> {
        if self.eat(token) { Ok(()) } else { self.fail() }
    }

    fn spaces(&mut self) {
        while self.peek() == Some(b' ') {
            self.at += 1;
        }
    }

    /// An unquoted key: everything up to the next piece of syntax.
    fn name(&mut self) -> Result<String, PathError> {
        let start = self.at;
        while self.peek().is_some_and(|b| {
            !matches!(
                b,
                b'.' | b'['
                    | b']'
                    | b'('
                    | b')'
                    | b' '
                    | b'='
                    | b'!'
                    | b'<'
                    | b'>'
                    | b'&'
                    | b'|'
                    | b'"'
                    | b'\''
                    | b','
                    | b'*'
                    | b'?'
                    | b'@'
            )
        }) {
            self.at += 1;
        }
        // Every stop byte is ASCII, so this never cuts a character.
        match self.text.get(start..self.at) {
            Some(name) if !name.is_empty() => Ok(name.to_owned()),
            _ => self.fail(),
        }
    }

    fn segment(&mut self) -> Result<Segment, PathError> {
        let descend = self.eat("..");
        let dotted = descend || self.eat(".");
        let selector = if self.peek() == Some(b'[') {
            self.bracket(0)?
        } else if !dotted {
            return self.fail();
        } else if self.eat("*") {
            Selector::All
        } else {
            Selector::Keys(vec![self.name()?])
        };
        Ok(Segment { descend, selector })
    }

    /// `depth`: how many filters and parentheses are open around it.
    fn bracket(&mut self, depth: usize) -> Result<Selector, PathError> {
        self.expect("[")?;
        self.spaces();
        let selector = match self.peek() {
            Some(b'*') => {
                self.at += 1;
                Selector::All
            }
            Some(b'?') => {
                self.at += 1;
                self.spaces();
                Selector::Filter(self.any_of(depth)?)
            }
            Some(b'"' | b'\'') => {
                let mut keys = vec![self.quoted()?];
                self.spaces();
                while self.eat(",") {
                    self.spaces();
                    keys.push(self.quoted()?);
                    self.spaces();
                }
                Selector::Keys(keys)
            }
            _ => self.positions()?,
        };
        self.spaces();
        self.expect("]")?;
        Ok(selector)
    }

    fn positions(&mut self) -> Result<Selector, PathError> {
        let start = self.integer()?;
        self.spaces();
        if self.eat(":") {
            self.spaces();
            let end = self.integer()?;
            self.spaces();
            let mut step = 1;
            if self.eat(":") {
                self.spaces();
                step = match self.integer()? {
                    None => 1,
                    Some(n) => usize::try_from(n)
                        .ok()
                        .filter(|&n| n > 0)
                        .ok_or(PathError(self.at))?,
                };
            }
            return Ok(Selector::Slice { start, end, step });
        }
        let Some(first) = start else {
            return self.fail();
        };
        let mut list = vec![first];
        while self.eat(",") {
            self.spaces();
            match self.integer()? {
                Some(i) => list.push(i),
                None => return self.fail(),
            }
            self.spaces();
        }
        Ok(Selector::Indexes(list))
    }

    fn integer(&mut self) -> Result<Option<i64>, PathError> {
        let start = self.at;
        if self.peek() == Some(b'-') {
            self.at += 1;
        }
        while self.peek().is_some_and(|b| b.is_ascii_digit()) {
            self.at += 1;
        }
        match self.text.get(start..self.at) {
            Some("") | None => Ok(None),
            Some(digits) => digits.parse().map(Some).map_err(|_| PathError(start)),
        }
    }

    fn quoted(&mut self) -> Result<String, PathError> {
        let Some(quote @ (b'"' | b'\'')) = self.peek() else {
            return self.fail();
        };
        self.at += 1;
        let mut out = Vec::new();
        loop {
            match self.peek() {
                None => return self.fail(),
                Some(b) if b == quote => break,
                Some(b'\\') => {
                    self.at += 1;
                    out.push(match self.peek() {
                        Some(b'n') => b'\n',
                        Some(b't') => b'\t',
                        Some(b'r') => b'\r',
                        Some(b) => b,
                        None => return self.fail(),
                    });
                }
                Some(b) => out.push(b),
            }
            self.at += 1;
        }
        self.at += 1;
        String::from_utf8(out).map_err(|_| PathError(self.at))
    }

    fn any_of(&mut self, depth: usize) -> Result<Filter, PathError> {
        let mut list = vec![self.all_of(depth)?];
        while self.eat("||") {
            self.spaces();
            list.push(self.all_of(depth)?);
        }
        Ok(one_or(list, Filter::Or))
    }

    fn all_of(&mut self, depth: usize) -> Result<Filter, PathError> {
        let mut list = vec![self.term(depth)?];
        while self.eat("&&") {
            self.spaces();
            list.push(self.term(depth)?);
        }
        Ok(one_or(list, Filter::And))
    }

    fn term(&mut self, depth: usize) -> Result<Filter, PathError> {
        if depth > MAX_FILTER_DEPTH {
            return self.fail();
        }
        if self.eat("(") {
            self.spaces();
            let inner = self.any_of(depth + 1)?;
            self.expect(")")?;
            self.spaces();
            return Ok(inner);
        }
        let left = self.operand(depth)?;
        self.spaces();
        let cmp = [
            ("==", Cmp::Eq),
            ("!=", Cmp::Ne),
            ("<=", Cmp::Le),
            (">=", Cmp::Ge),
            ("<", Cmp::Lt),
            (">", Cmp::Gt),
        ]
        .into_iter()
        .find_map(|(token, cmp)| self.eat(token).then_some(cmp));
        let filter = match (cmp, left) {
            (Some(cmp), left) => {
                self.spaces();
                Filter::Compare(left, cmp, self.operand(depth)?)
            }
            (None, Operand::Here(steps)) => Filter::Exists(steps),
            (None, Operand::Literal(_)) => return self.fail(),
        };
        self.spaces();
        Ok(filter)
    }

    fn operand(&mut self, depth: usize) -> Result<Operand, PathError> {
        match self.peek() {
            Some(b'@') => {
                self.at += 1;
                let mut steps = Vec::new();
                loop {
                    if self.peek() == Some(b'.') {
                        self.at += 1;
                        steps.push(PathStep::Key(self.name()?));
                    } else if self.peek() == Some(b'[') {
                        match self.bracket(depth + 1)? {
                            Selector::Keys(mut k) if k.len() == 1 => {
                                steps.extend(k.pop().map(PathStep::Key));
                            }
                            Selector::Indexes(i) if i.len() == 1 => {
                                steps.extend(i.first().copied().map(PathStep::Index));
                            }
                            _ => return self.fail(),
                        }
                    } else {
                        return Ok(Operand::Here(steps));
                    }
                }
            }
            Some(b'"' | b'\'') => self.quoted().map(|s| Operand::Literal(Value::String(s))),
            _ => {
                let start = self.at;
                while self
                    .peek()
                    .is_some_and(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'+'))
                {
                    self.at += 1;
                }
                let literal = self.text.get(start..self.at).unwrap_or_default();
                serde_json::from_str(literal)
                    .map(Operand::Literal)
                    .map_err(|_| PathError(start))
            }
        }
    }
}

fn one_or(mut list: Vec<Filter>, many: fn(Vec<Filter>) -> Filter) -> Filter {
    if list.len() == 1
        && let Some(only) = list.pop()
    {
        return only;
    }
    many(list)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn all(doc: &Value, path: &str) -> Value {
        let nodes = Path::parse(path).unwrap().select(doc);
        for n in &nodes {
            let mut copy = doc.clone();
            assert_eq!(resolve_mut(&mut copy, &n.steps).unwrap(), n.value, "{path}");
        }
        nodes.iter().map(|n| n.value.clone()).collect()
    }

    #[test]
    fn paths_select_what_redisjson_selects() {
        let d = json!({"a": 1, "b": [1, 2.5, {"a": "x", "é k": null}], "n": {"a": [3]}});
        for (path, want) in [
            ("$", json!([d])),
            (".", json!([d])),
            ("$.a", json!([1])),
            ("a", json!([1])),
            (".b[0]", json!([1])),
            ("b[2].a", json!(["x"])),
            ("$..a", json!([1, "x", [3]])),
            ("$.b[-1]['é k']", json!([null])),
            ("$[\"a\", 'b'][0]", json!([1])),
            ("$.b[0:2]", json!([1, 2.5])),
            ("$.b[::2]", json!([1, {"a": "x", "é k": null}])),
            ("$.b[-2:]", json!([2.5, {"a": "x", "é k": null}])),
            ("$.b[5:9]", json!([])),
            ("$.b[0,2,9].a", json!(["x"])),
            ("$.b[-9]", json!([1])),
            ("$.b[-9,0,0]", json!([1])),
            ("$['a','a']", json!([1])),
            ("$.b[?(@.a != 'x')]", json!([1, 2.5])),
            ("$.b[?(@.zz != @.yy && @ == 1)]", json!([1])),
            ("$.b[?(@.zz == @.yy)]", json!([])),
            ("$.n.*", json!([[3]])),
            ("$.n.a.b", json!([])),
            ("$.b[?(@>1)]", json!([2.5])),
            ("$.b[?(@.a==\"x\" && @['é k']==null)].a", json!(["x"])),
            ("$.b[?(@.a)].a", json!(["x"])),
            ("$.b[?@ == 1 || (@ > 2 && @ < 3)]", json!([1, 2.5])),
            ("$.b[?(@ != 1)]", json!([2.5, {"a": "x", "é k": null}])),
            ("$..[?(@ == 3)]", json!([3])),
        ] {
            assert_eq!(all(&d, path), want, "{path}");
            let first = Path::parse(path).unwrap().first(&d).cloned();
            assert_eq!(first.as_ref(), want.get(0), "{path}");
        }
    }

    #[test]
    fn what_is_not_a_path_is_an_error() {
        for bad in [
            "",
            "$.",
            "$..",
            "$.[",
            "$[",
            "$[]",
            "$['a",
            "$[1",
            "$[a]",
            "$.a]",
            "$.a b",
            "$[1:2:0]",
            "$[1:2:-1]",
            "$[?()]",
            "$[?(@.a=1)]",
            "$[?(1)]",
            "$[?(@..a)]",
            "$[?(@.*)]",
            "$[?(@",
            "$[99999999999999999999]",
            "a..",
            "$a[",
            "$..a..a..a..a..a..a..a..a..a",
        ] {
            assert!(Path::parse(bad).is_err(), "{bad}");
        }
        assert!(Path::parse(&"$.a".repeat(5000)).is_err());
        // Anything a filter can nest stops at the depth limit, long before the
        // stack does.
        for open in ["(", "@[?", "(@[?", "@[?(", "1==@[?", "@.a[?"] {
            for n in [100, MAX_PATH_BYTES / open.len() - 1] {
                let path = format!("$[?{}@", open.repeat(n));
                assert!(Path::parse(&path).is_err(), "{open} x{n}");
            }
        }
        let deepest = |n| format!("$[?{}@{}]", "(".repeat(n), ")".repeat(n));
        assert!(Path::parse(&deepest(MAX_FILTER_DEPTH)).is_ok());
        assert!(Path::parse(&deepest(MAX_FILTER_DEPTH + 1)).is_err());
    }

    #[test]
    fn removing_takes_exactly_what_was_selected() {
        let d = json!({"a": [0, {"x": 1, "y": 2}, 2, [3, 4]], "b": {"x": 5}, "c": 6});
        for (path, want) in [
            (
                "$.a[0,2]",
                json!({"a": [{"x": 1, "y": 2}, [3, 4]], "b": {"x": 5}, "c": 6}),
            ),
            (
                "$..x",
                json!({"a": [0, {"y": 2}, 2, [3, 4]], "b": {}, "c": 6}),
            ),
            (
                "$..[0]",
                json!({"a": [{"x": 1, "y": 2}, 2, [4]], "b": {"x": 5}, "c": 6}),
            ),
            ("$.*", json!({})),
            ("$.no", d.clone()),
        ] {
            let mut doc = d.clone();
            let places = Path::parse(path).unwrap().places(&d);
            remove_all(&mut doc, &places);
            assert_eq!(doc, want, "{path}");
        }
    }

    #[test]
    fn repeated_steps_do_not_multiply() {
        let mut d = json!(1);
        for _ in 0..100 {
            d = json!([d]);
        }
        let path = format!("${}", "[0,0]".repeat(100));
        assert_eq!(all(&d, &path), json!([1]));
    }

    #[test]
    fn repeated_descents_visit_a_value_once() {
        let mut d = json!(1);
        for _ in 0..100 {
            d = json!({ "a": d });
        }
        assert_eq!(all(&d, "$..a..a..a..a..a..a").as_array().unwrap().len(), 95);
    }
}
