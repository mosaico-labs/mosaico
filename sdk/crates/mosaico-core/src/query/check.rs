//! The checks on a query before it is sent: the names of its fields, and the operators and values
//! of its conditions.

use std::borrow::Cow;
use std::collections::HashSet;

use super::filter::{
    Aggregator, CatalogKey, Condition, Entry, Operand, Operator, Query, QueryExpression, QueryValue,
};
use super::rewrite;
use crate::error::{Error, Result};

pub(crate) const MAX_PATTERN_BYTES: usize = 256;
const MAX_METADATA_IN: usize = 50;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Selector {
    At(usize),
    Any,
    All,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FieldPath<'a> {
    pub(crate) tag: &'a str,
    pub(crate) segments: Vec<&'a str>,
    pub(crate) selector: Option<Selector>,
}

impl FieldPath<'_> {
    pub(crate) fn is_timestamp(&self) -> bool {
        self.selector.is_none() && self.segments == [crate::ontology::TIMESTAMP_COLUMN]
    }
}

fn valid_name(name: &str) -> bool {
    !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

pub(crate) fn parse_field(field: &str) -> std::result::Result<FieldPath<'_>, &'static str> {
    const SELECTOR: &str = "a list selector must be '[?]', '[!]' or '[N]'";
    let (tag, path) = field
        .split_once('.')
        .ok_or("it must be '<ontology tag>.<field>'")?;
    if !valid_name(tag) {
        return Err("the ontology tag must be letters, digits or '_'");
    }
    let mut segments = Vec::new();
    let mut selector = None;
    for segment in path.split('.') {
        let (name, index) = match segment.find('[') {
            None => (segment, None),
            Some(at) => {
                let content = segment[at..]
                    .strip_prefix('[')
                    .and_then(|rest| rest.strip_suffix(']'))
                    .ok_or(SELECTOR)?;
                let index = match content {
                    "?" => Selector::Any,
                    "!" => Selector::All,
                    n => Selector::At(n.parse::<usize>().map_err(|_| SELECTOR)?),
                };
                (&segment[..at], Some(index))
            }
        };
        if !valid_name(name) {
            return Err("each field name must be letters, digits or '_'");
        }
        if let Some(index) = index {
            if selector.is_some() {
                return Err("only one list selector is allowed");
            }
            selector = Some(index);
        }
        segments.push(name);
    }
    Ok(FieldPath {
        tag,
        segments,
        selector,
    })
}

pub(crate) fn valid_metadata_key(key: &str) -> bool {
    !key.is_empty()
        && !key.contains("--")
        && !key.contains("***")
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b" _-*[].".contains(&b))
}

pub(crate) fn valid_accessors(key: &str) -> bool {
    key.split('.').all(|segment| {
        let Some(at) = segment.find('[') else {
            return true;
        };
        let mut rest = &segment[at..];
        while let Some(inner) = rest.strip_prefix('[') {
            let Some(end) = inner.find(']') else {
                return false;
            };
            if !valid_subscript(&inner[..end]) {
                return false;
            }
            rest = &inner[end + 1..];
        }
        rest.is_empty()
    })
}

#[derive(Clone, Copy, PartialEq)]
enum Token {
    Number(f64),
    Last,
    To,
    Minus,
    Star,
}

fn valid_subscript(content: &str) -> bool {
    let Some(tokens) = subscript_tokens(content.as_bytes()) else {
        return false;
    };
    if tokens == [Token::Star] {
        return true;
    }
    let mut parser = Subscript {
        tokens: &tokens,
        at: 0,
    };
    let Some(first) = parser.expr() else {
        return false;
    };
    let last = if parser.eat(Token::To) {
        parser.expr()
    } else {
        Some(first)
    };
    let in_range = |bound: Option<f64>| {
        bound.is_none_or(|value| {
            (f64::from(i32::MIN)..=f64::from(i32::MAX)).contains(&value.trunc())
        })
    };
    parser.at == tokens.len() && last.is_some_and(|last| in_range(first) && in_range(last))
}

fn subscript_tokens(bytes: &[u8]) -> Option<Vec<Token>> {
    let mut tokens = Vec::new();
    let mut at = 0;
    while let Some(&byte) = bytes.get(at) {
        let token = match byte {
            b' ' => {
                at += 1;
                continue;
            }
            b'-' | b'*' => {
                at += 1;
                if byte == b'-' {
                    Token::Minus
                } else {
                    Token::Star
                }
            }
            b'0'..=b'9' => Token::Number(number(bytes, &mut at)?),
            _ => {
                let start = at;
                while bytes
                    .get(at)
                    .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
                {
                    at += 1;
                }
                match bytes[start..at].to_ascii_lowercase().as_slice() {
                    b"last" => Token::Last,
                    b"to" => Token::To,
                    _ => return None,
                }
            }
        };
        tokens.push(token);
    }
    Some(tokens)
}

fn number(bytes: &[u8], at: &mut usize) -> Option<f64> {
    let digits = |at: &mut usize, radix: u32| {
        let (mut value, mut seen) = (0f64, false);
        while let Some(&byte) = bytes.get(*at) {
            let next_is_digit = || {
                bytes
                    .get(*at + 1)
                    .is_some_and(|b| char::from(*b).is_digit(radix))
            };
            if byte == b'_' && seen && next_is_digit() {
                *at += 1;
                continue;
            }
            let Some(digit) = char::from(byte).to_digit(radix) else {
                break;
            };
            value = value * f64::from(radix) + f64::from(digit);
            seen = true;
            *at += 1;
        }
        seen.then_some(value)
    };
    let radix = match bytes.get(*at + 1).map(u8::to_ascii_lowercase) {
        Some(b'x') if bytes[*at] == b'0' => 16,
        Some(b'o') if bytes[*at] == b'0' => 8,
        Some(b'b') if bytes[*at] == b'0' => 2,
        _ => 10,
    };
    let mut value = match radix {
        10 if bytes[*at] == b'0' => {
            *at += 1;
            0.0
        }
        10 => digits(at, 10)?,
        _ => {
            *at += 2;
            digits(at, radix)?
        }
    };
    if radix == 10 && matches!(bytes.get(*at), Some(b'e' | b'E')) {
        *at += 1;
        let negative = bytes.get(*at) == Some(&b'-');
        *at += usize::from(negative);
        let exponent = digits(at, 10)?;
        if value != 0.0 {
            value *= 10f64.powf(if negative { -exponent } else { exponent });
        }
    }
    match bytes.get(*at) {
        Some(b) if b.is_ascii_alphanumeric() || *b == b'_' => None,
        _ => Some(value),
    }
}

struct Subscript<'a> {
    tokens: &'a [Token],
    at: usize,
}

#[allow(
    clippy::option_option,
    reason = "the outer None marks a syntax error and the inner None a value that depends on `last`"
)]
impl Subscript<'_> {
    fn eat(&mut self, token: Token) -> bool {
        let found = self.tokens.get(self.at) == Some(&token);
        self.at += usize::from(found);
        found
    }

    fn expr(&mut self) -> Option<Option<f64>> {
        let mut value = self.term()?;
        while self.eat(Token::Minus) {
            let right = self.term()?;
            value = value.zip(right).map(|(left, right)| left - right);
        }
        Some(value)
    }

    fn term(&mut self) -> Option<Option<f64>> {
        let mut value = self.unary()?;
        while self.eat(Token::Star) {
            let right = self.unary()?;
            value = value.zip(right).map(|(left, right)| left * right);
        }
        Some(value)
    }

    fn unary(&mut self) -> Option<Option<f64>> {
        let token = *self.tokens.get(self.at)?;
        self.at += 1;
        match token {
            Token::Minus => Some(self.unary()?.map(|value| -value)),
            Token::Number(value) => Some(Some(value)),
            Token::Last => Some(None),
            Token::To | Token::Star => None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Text,
    Timestamp,
    Any,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scope {
    Catalog,
    SequenceName,
    TopicName,
    Metadata,
    Ontology,
}

type Fault = Cow<'static, str>;

const WRONG_TYPE: Option<Fault> = Some(Cow::Borrowed("wrong type"));
const UNSUPPORTED: Option<Fault> = Some(Cow::Borrowed("unsupported operation"));

fn op_error(field: &str, reason: &str) -> Error {
    Error::invalid_argument(format!("operation error :: field `{field}` has {reason}"))
}

fn aggregator_error(field: &str, reason: &str) -> Error {
    Error::invalid_argument(format!("aggregator error on field `{field}`: {reason}"))
}

fn is_scalar(value: &QueryValue) -> bool {
    matches!(
        value,
        QueryValue::Integer(_)
            | QueryValue::Float(_)
            | QueryValue::Text(_)
            | QueryValue::Boolean(_)
    )
}

fn fits(kind: Kind, value: &QueryValue) -> bool {
    match kind {
        Kind::Text => matches!(value, QueryValue::Text(_)),
        Kind::Timestamp => matches!(value, QueryValue::Integer(_)),
        Kind::Any => true,
    }
}

fn ordered(kind: Kind, value: &QueryValue) -> bool {
    match kind {
        Kind::Text => false,
        Kind::Timestamp => true,
        Kind::Any => matches!(
            value,
            QueryValue::Integer(_) | QueryValue::Float(_) | QueryValue::Text(_)
        ),
    }
}

fn elements(value: &QueryValue) -> Option<Vec<QueryValue>> {
    Some(match value {
        QueryValue::IntegerArray(values) => {
            values.iter().copied().map(QueryValue::Integer).collect()
        }
        QueryValue::FloatArray(values) => values.iter().copied().map(QueryValue::Float).collect(),
        QueryValue::TextArray(values) => values.iter().cloned().map(QueryValue::Text).collect(),
        QueryValue::BooleanArray(values) => {
            values.iter().copied().map(QueryValue::Boolean).collect()
        }
        _ => return None,
    })
}

fn after(min: &QueryValue, max: &QueryValue) -> bool {
    match (min, max) {
        (QueryValue::Integer(a), QueryValue::Integer(b)) => a > b,
        (QueryValue::Float(a), QueryValue::Float(b)) => a > b,
        (QueryValue::Text(a), QueryValue::Text(b)) => a > b,
        (QueryValue::Boolean(a), QueryValue::Boolean(b)) => a > b,
        _ => false,
    }
}

fn bounds(operand: &Operand) -> Option<(QueryValue, QueryValue)> {
    match operand {
        Operand::One(value) => {
            let [min, max]: [QueryValue; 2] = elements(value)?.try_into().ok()?;
            Some((min, max))
        }
        Operand::None => None,
    }
}

fn first_element(operand: &Operand) -> Option<QueryValue> {
    match operand {
        Operand::One(value) => match elements(value) {
            Some(items) => items.into_iter().next(),
            None => Some(value.clone()),
        },
        Operand::None => None,
    }
}

pub(crate) fn unclosed_class(pattern: &str) -> bool {
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        if c == '[' && !chars.by_ref().any(|inside| inside == ']') {
            return true;
        }
    }
    false
}

fn pattern_fault(pattern: &str, scope: Scope) -> Option<Fault> {
    if pattern.is_empty() {
        return Some("match pattern cannot be empty".into());
    }
    if scope == Scope::Ontology {
        return None;
    }
    let (bytes, slash) = match scope {
        Scope::SequenceName => (rewrite::sequence_pattern(pattern).len(), ""),
        Scope::TopicName if rewrite::needs_slash(pattern) => {
            (pattern.len() + 1, " with the '/' that starts topic names")
        }
        _ => (pattern.len(), ""),
    };
    if bytes > MAX_PATTERN_BYTES {
        return Some(
            format!(
                "match pattern too long ({bytes} bytes{slash}, the limit is {MAX_PATTERN_BYTES})"
            )
            .into(),
        );
    }
    if unclosed_class(pattern) {
        return Some(
            "match pattern conversion to POSIX regex error: unclosed character class".into(),
        );
    }
    if scope == Scope::Metadata
        && let Some(refused) = pattern.chars().find(|c| matches!(c, '"' | '\\'))
    {
        return Some(
            format!(
                "match pattern conversion to POSIX regex error: '{refused}' is not supported in user metadata patterns"
            )
            .into(),
        );
    }
    None
}

fn has_nul(value: &QueryValue) -> bool {
    match value {
        QueryValue::Text(text) => text.contains('\0'),
        QueryValue::TextArray(texts) => texts.iter().any(|text| text.contains('\0')),
        _ => false,
    }
}

fn condition_fault(condition: &Condition, kind: Kind, scope: Scope) -> Option<Fault> {
    operation_fault(condition, kind, scope).or_else(|| server_fault(condition, scope))
}

fn server_fault(condition: &Condition, scope: Scope) -> Option<Fault> {
    let values: &[&QueryValue] = match &condition.operand {
        Operand::None => &[],
        Operand::One(value) => &[value],
    };
    let pattern = scope == Scope::Ontology && condition.op == Operator::Match;
    if !pattern && values.iter().any(|value| has_nul(value)) {
        return Some("unsupported value: text cannot contain NUL characters".into());
    }
    if scope == Scope::Metadata
        && condition.op == Operator::In
        && let [value] = values
        && let Some(items) = elements(value)
        && items.len() > MAX_METADATA_IN
    {
        return Some(
            format!(
                "unsupported operation: user metadata IN takes at most {MAX_METADATA_IN} values, found {}",
                items.len()
            )
            .into(),
        );
    }
    None
}

fn operation_fault(condition: &Condition, kind: Kind, scope: Scope) -> Option<Fault> {
    let one = match &condition.operand {
        Operand::One(value) => Some(value),
        Operand::None => None,
    };
    match condition.op {
        Operator::Ex | Operator::Nex if scope == Scope::Ontology => {
            Some("unsupported operation: ex and nex apply only to user metadata".into())
        }
        Operator::Ex | Operator::Nex => {
            one.map(|_| "unsupported operation: ex and nex take no value".into())
        }
        Operator::Eq | Operator::Neq => match one {
            Some(value) if !fits(kind, value) => WRONG_TYPE,
            Some(value) if scope == Scope::Metadata && !is_scalar(value) => Some(
                "unsupported operation: user metadata conditions do not support list values".into(),
            ),
            Some(_) => None,
            None => WRONG_TYPE,
        },
        Operator::Lt | Operator::Leq | Operator::Gt | Operator::Geq => match one {
            Some(value) if !fits(kind, value) => WRONG_TYPE,
            Some(value) if !is_scalar(value) || !ordered(kind, value) => UNSUPPORTED,
            Some(_) => None,
            None => WRONG_TYPE,
        },
        Operator::Between | Operator::Outside => {
            let Some((min, max)) = bounds(&condition.operand) else {
                return WRONG_TYPE;
            };
            if std::mem::discriminant(&min) != std::mem::discriminant(&max)
                || !fits(kind, &min)
                || !is_scalar(&min)
            {
                return WRONG_TYPE;
            }
            if after(&min, &max) {
                return Some("empty range".into());
            }
            if !ordered(kind, &min) {
                return UNSUPPORTED;
            }
            None
        }
        Operator::In => {
            let Some(items) = one.and_then(elements) else {
                return WRONG_TYPE;
            };
            if items.iter().any(|item| !fits(kind, item)) {
                return WRONG_TYPE;
            }
            if items.is_empty() {
                return Some("in operator requires at least one value".into());
            }
            if kind == Kind::Timestamp {
                return UNSUPPORTED;
            }
            None
        }
        Operator::Match => match one {
            Some(value) if !fits(kind, value) => WRONG_TYPE,
            Some(QueryValue::Text(pattern)) => pattern_fault(pattern, scope),
            Some(_) => UNSUPPORTED,
            None => WRONG_TYPE,
        },
    }
}

fn aggregator_fault(
    aggregator: Aggregator,
    condition: &Condition,
    listed: bool,
) -> Option<&'static str> {
    let picks_sample = matches!(
        aggregator,
        Aggregator::Max | Aggregator::Min | Aggregator::First | Aggregator::Last
    );
    let operation = match condition.op {
        Operator::Match => picks_sample,
        _ => true,
    };
    if !operation {
        return Some("unsupported operation for the given aggregator");
    }
    let value = match condition.op {
        Operator::Eq | Operator::Neq => match &condition.operand {
            Operand::One(value) => Some(value.clone()),
            Operand::None => None,
        },
        _ => first_element(&condition.operand),
    };
    let supported = match value {
        Some(QueryValue::Integer(_) | QueryValue::Float(_)) => true,
        Some(QueryValue::Text(_)) => picks_sample,
        _ => false,
    };
    if !supported {
        return Some("unsupported value type for the given aggregator");
    }
    if listed {
        return Some("unsupported aggregator on list fields");
    }
    None
}

fn expression(expression: &QueryExpression) -> Result<()> {
    let field = expression.field.as_str();
    if let Some(reason) = condition_fault(&expression.condition, Kind::Any, Scope::Ontology) {
        return Err(op_error(field, &reason));
    }
    let path = parse_field(field)
        .map_err(|reason| Error::invalid_argument(format!("bad field `{field}`: {reason}")))?;
    if let Some(aggregator) = expression.aggregator
        && let Some(reason) =
            aggregator_fault(aggregator, &expression.condition, path.selector.is_some())
    {
        return Err(aggregator_error(field, reason));
    }
    Ok(())
}

fn label(scope: &str, key: &CatalogKey) -> String {
    match key {
        CatalogKey::Name => format!("{scope}.name"),
        CatalogKey::CreatedAt => format!("{scope}.created_at"),
        CatalogKey::OntologyTag => format!("{scope}.ontology_tag"),
        CatalogKey::SerializationFormat => format!("{scope}.serialization_format"),
        CatalogKey::Metadata(name) | CatalogKey::Unknown(name) => name.clone(),
    }
}

fn catalog(scope: &str, entries: &[(CatalogKey, Entry)]) -> Result<()> {
    let mut seen = HashSet::new();
    for (key, entry) in entries {
        if !seen.insert(key) {
            return Err(Error::invalid_argument(format!(
                "query builder already contains the key '{}': a key can appear only once per query",
                key.name()
            )));
        }
        let (kind, pattern) = match key {
            CatalogKey::Name if scope == "topic" => (Kind::Text, Scope::TopicName),
            CatalogKey::Name => (Kind::Text, Scope::SequenceName),
            CatalogKey::OntologyTag | CatalogKey::SerializationFormat => {
                (Kind::Text, Scope::Catalog)
            }
            CatalogKey::CreatedAt => (Kind::Timestamp, Scope::Catalog),
            CatalogKey::Metadata(name) => {
                if !valid_metadata_key(name) || !valid_accessors(name) {
                    return Err(Error::invalid_argument(format!(
                        "Found invalid key in user metadata query filter: {name}"
                    )));
                }
                (Kind::Any, Scope::Metadata)
            }
            CatalogKey::Unknown(name) => {
                return Err(Error::invalid_argument(format!(
                    "unknown {scope} field '{name}'"
                )));
            }
        };
        match entry {
            Entry::Condition(condition) => {
                if let Some(reason) = condition_fault(condition, kind, pattern) {
                    return Err(op_error(&label(scope, key), &reason));
                }
            }
            Entry::Created(range) => {
                if range.is_all() {
                    return Err(Error::invalid_argument(format!(
                        "{}: at least one of the start and the end is required",
                        label(scope, key)
                    )));
                }
                range.check()?;
            }
        }
    }
    Ok(())
}

pub(crate) fn check(query: &Query) -> Result<()> {
    if let Some(part) = query.repeated {
        return Err(Error::invalid_argument(format!(
            "duplicate query type detected: '{part}': a query takes at most one of each type"
        )));
    }
    if let Some(sequence) = &query.sequence {
        catalog("sequence", &sequence.entries)?;
    }
    if let Some(topic) = &query.topic {
        catalog("topic", &topic.entries)?;
    }
    if let Some(ontology) = &query.ontology {
        ontology.expressions.iter().try_for_each(expression)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ErrorKind;
    use crate::query::{QueryOntologyCatalog, QuerySequence, QueryTopic, QueryableField};

    fn field(expression: QueryExpression) -> Result<()> {
        Query::new()
            .append(QueryOntologyCatalog::new().with_expression(expression))
            .check()
    }

    fn message(result: Result<()>) -> String {
        let error = result.expect_err("expected an error");
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        error.to_string()
    }

    fn x() -> QueryableField {
        QueryableField::new("IMU.a.x")
    }

    fn raw(op: Operator, value: impl Into<QueryValue>) -> Condition {
        Condition::new(op, Some(value.into()))
    }

    fn raw_x(op: Operator, value: impl Into<QueryValue>) -> Result<()> {
        field(QueryExpression::new("IMU.a.x", None, raw(op, value)))
    }

    #[test]
    fn path_grammar() {
        for good in [
            "IMU.acceleration.x",
            "IMU.timestamp_ns",
            "RobotJoint.positions[?]",
            "RobotJoint.positions[!]",
            "RobotJoint.positions[3]",
            "RobotJoint.positions[+5]",
            "Tf.transforms[?].header.frame_id",
        ] {
            assert!(parse_field(good).is_ok(), "{good}");
        }
        for bad in [
            "IMU",
            "IMU.",
            ".x",
            "IMU..x",
            "IMU.acc-x",
            "IMU[?].x",
            "IMU.a[?].b[?]",
            "IMU.a[-1]",
            "IMU.a[]",
            "IMU.a[?",
            "IMU.a[1]x",
            "IMU.[?]",
            "I M U.x",
        ] {
            assert!(parse_field(bad).is_err(), "{bad}");
        }
        let path = parse_field("Tf.transforms[2].header.frame_id").unwrap();
        assert_eq!(path.tag, "Tf");
        assert_eq!(path.segments, ["transforms", "header", "frame_id"]);
        assert_eq!(path.selector, Some(Selector::At(2)));
        assert!(parse_field("IMU.timestamp_ns").unwrap().is_timestamp());
        assert!(
            !parse_field("IMU.header.timestamp_ns")
                .unwrap()
                .is_timestamp()
        );
        assert!(
            message(field(QueryableField::new("IMU.a..b").gt(1)))
                .starts_with("bad field `IMU.a..b`")
        );
    }

    #[test]
    fn metadata_keys() {
        for good in [
            "robot", "a.b", "a b", "task_*", "a.*", "b-1", "list[0]", "a**",
        ] {
            assert!(valid_metadata_key(good), "{good}");
        }
        for bad in ["", "a--b", "a***", "a/b", "a\"b", "ä", "a:b"] {
            assert!(!valid_metadata_key(bad), "{bad}");
        }
        for good in [
            "a", "a]", "]", "a[0]", "a[0][1]", "a[*].b", "[0]", "a.[0]", "a[last]",
        ] {
            assert!(valid_accessors(good), "{good}");
        }
        for bad in [
            "[", "a[", "a[0", "a[0]b", "a[]", "a[ ]", "a[[0]]", "a[0]].b", "x.a[0][",
        ] {
            assert!(!valid_accessors(bad), "{bad}");
        }
        let query =
            Query::new().append(QuerySequence::new().with_user_metadata("a/b", Condition::eq(1)));
        assert!(message(query.check()).contains("invalid key in user metadata"));
        let label = Query::new()
            .append(QueryTopic::new().with_user_metadata("robot", raw(Operator::Lt, true)));
        assert_eq!(
            message(label.check()),
            "operation error :: field `robot` has unsupported operation"
        );
    }

    #[test]
    fn metadata_subscripts() {
        for good in [
            "last",
            "0 to 1",
            "last-1",
            "1e1",
            "0x1",
            "1_0",
            "2*3",
            " 1 ",
            "-1",
            "last - 1",
            "0 to last",
            "1e-1",
            "0o7",
            "0b1",
            "1E1",
            "0X1",
            "LAST",
            "0 TO 1",
            "- 1",
            "1 - - 1",
            "last*2",
            "2*last",
            "-last",
            "0x1_f",
            "1e0_1",
            "2 * 3",
            "2147483647",
            "-2147483648",
            "1e9",
            "0e400",
            "*",
        ] {
            assert!(valid_accessors(&format!("a[{good}]")), "{good}");
        }
        for bad in [
            "first",
            "_",
            "a",
            "01",
            "00",
            "1__0",
            "_1",
            "1_",
            "0x",
            "1e",
            "TO",
            "last last",
            "1 2",
            "1-",
            "-",
            "*1",
            "1*",
            "**",
            "* *",
            "to",
            "0 to",
            "to 1",
            "0 to 1 to 2",
            "1e1e1",
            "1x",
            "0x1g",
            "0x_1",
            "1_e1",
            "1 e1",
            "last-",
            "*-1",
            "-*",
            "0b2",
            "0o8",
            "0xg",
            "2147483648",
            "-2147483649",
            "9223372036854775808",
            "1e400",
            "65536*65536",
            "1e10",
            "1e1_0",
            "0 to 2147483648",
        ] {
            assert!(!valid_accessors(&format!("a[{bad}]")), "{bad}");
        }
    }

    #[test]
    fn match_limits() {
        let check = |pattern: &str| {
            Query::new()
                .append(QueryTopic::new().with_name_match(pattern))
                .check()
        };
        assert_eq!(
            message(check("")),
            "operation error :: field `topic.name` has match pattern cannot be empty"
        );
        assert!(check(&"a".repeat(255)).is_ok());
        assert!(message(check(&"a".repeat(256))).contains(
            "match pattern too long (257 bytes with the '/' that starts topic names, the limit is 256)"
        ));
        assert!(check(&format!("*{}", "a".repeat(255))).is_ok());
        assert!(check(&format!("/{}", "a".repeat(255))).is_ok());
        assert!(check(&format!("/{}", "a".repeat(256))).is_err());
        assert!(check(&"é".repeat(127)).is_ok());
        assert!(check(&"é".repeat(128)).is_err());
        let sequence = |pattern: &str| {
            Query::new()
                .append(QuerySequence::new().with_name_match(pattern))
                .check()
        };
        assert!(sequence(&"a".repeat(256)).is_ok());
        assert!(sequence(&format!("//{}", "a".repeat(256))).is_ok());
        assert!(message(sequence(&"a".repeat(257))).contains("(257 bytes, the limit is 256)"));
        assert!(message(check("/imu_[0-9")).contains("unclosed character class"));
        assert!(check("/imu_[0-9]*").is_ok());
        assert!(check("[]]").is_ok());
    }

    #[test]
    fn quote_in_match() {
        let metadata = Query::new()
            .append(QueryTopic::new().with_user_metadata("robot", Condition::match_("a\"b")));
        assert!(message(metadata.check()).contains("not supported in user metadata"));
        let name = Query::new().append(QueryTopic::new().with_name_match("a\"b"));
        assert!(name.check().is_ok());
        assert!(field(QueryableField::new("IMU.header.frame_id").match_("a\"b")).is_ok());
    }

    #[test]
    fn backslash_in_match() {
        for pattern in ["x\\q", "x\\", "\\d"] {
            let metadata = Query::new().append(
                QuerySequence::new().with_user_metadata("owner", Condition::match_(pattern)),
            );
            assert!(message(metadata.check()).contains("'\\' is not supported in user metadata"));
        }
        let name = Query::new().append(QueryTopic::new().with_name_match("x\\q"));
        assert!(name.check().is_ok());
        assert!(field(QueryableField::new("IMU.header.frame_id").match_("x\\q")).is_ok());
    }

    #[test]
    fn ontology_patterns() {
        assert!(field(x().match_("a".repeat(300))).is_ok());
        assert!(field(x().match_("[ab")).is_ok());
        assert!(message(field(x().match_(""))).contains("match pattern cannot be empty"));
    }

    #[test]
    fn nul_text() {
        let name = Query::new().append(QuerySequence::new().with_name("a\0b"));
        assert!(message(name.check()).contains("cannot contain NUL"));
        let list = Query::new()
            .append(QueryTopic::new().with_user_metadata("robot", Condition::in_(["a", "b\0"])));
        assert!(message(list.check()).contains("cannot contain NUL"));
        assert!(
            message(field(QueryableField::new("IMU.header.frame_id").eq("a\0"))).contains("NUL")
        );
        assert!(field(QueryableField::new("IMU.header.frame_id").match_("a\0*")).is_ok());
    }

    #[test]
    fn metadata_in_limit() {
        let check = |n: i64| {
            Query::new()
                .append(QueryTopic::new().with_user_metadata("k", Condition::in_(0..n)))
                .check()
        };
        assert!(check(50).is_ok());
        assert!(message(check(51)).contains("at most 50 values, found 51"));
        assert!(field(x().in_(0..500)).is_ok());
    }

    #[test]
    fn metadata_lists() {
        let check = |condition: Condition| {
            Query::new()
                .append(QuerySequence::new().with_user_metadata("robot", condition))
                .check()
        };
        assert!(message(check(Condition::eq([1, 2]))).contains("do not support list values"));
        assert!(message(check(Condition::neq(Vec::<String>::new()))).contains("list values"));
        assert!(check(Condition::in_([1, 2])).is_ok());
        assert!(check(Condition::between(1, 2)).is_ok());
        assert!(check(Condition::eq(1)).is_ok());
        assert!(field(x().eq([1, 2])).is_ok());
    }

    #[test]
    fn value_types() {
        assert!(field(x().gt(5)).is_ok());
        assert!(field(x().gt("text")).is_ok());
        assert_eq!(
            message(raw_x(Operator::Gt, true)),
            "operation error :: field `IMU.a.x` has unsupported operation"
        );
        assert!(message(raw_x(Operator::Gt, [1, 2])).contains("unsupported operation"));
        assert!(field(x().eq([1, 2])).is_ok());
        assert!(field(x().eq(true)).is_ok());
        assert!(field(x().match_("x*")).is_ok());
        assert!(message(raw_x(Operator::Match, 3)).contains("unsupported operation"));
        let missing = QueryExpression::new("IMU.a.x", None, Condition::new(Operator::Eq, None));
        assert!(message(field(missing)).contains("wrong type"));
    }

    #[test]
    fn existence_on_data() {
        for aggregator in [None, Some(Aggregator::Max)] {
            for exists in [true, false] {
                let ex = QueryExpression::new("IMU.a.x", aggregator, Condition::ex(exists));
                assert_eq!(
                    message(field(ex)),
                    "operation error :: field `IMU.a.x` has unsupported operation: ex and nex apply only to user metadata"
                );
            }
        }
        let metadata = QueryTopic::new().with_user_metadata("robot", Condition::ex(false));
        assert!(Query::new().append(metadata).check().is_ok());
    }

    #[test]
    fn existence_value() {
        for op in [Operator::Ex, Operator::Nex] {
            let condition = Condition::new(op, Some(QueryValue::Boolean(false)));
            let part = QueryTopic::new().with_user_metadata("robot", condition);
            assert_eq!(
                message(Query::new().append(part).check()),
                "operation error :: field `robot` has unsupported operation: ex and nex take no value"
            );
        }
    }

    #[test]
    fn range_order() {
        assert!(field(x().between(1, 2)).is_ok());
        assert!(field(x().between(2, 2)).is_ok());
        assert!(message(field(x().between(3, 2))).contains("empty range"));
        assert!(field(x().between(f64::NAN, 1.0)).is_ok());
        assert!(field(x().outside(0.0, -0.0)).is_ok());
        assert!(message(raw_x(Operator::Between, [false, true])).contains("unsupported operation"));
        assert!(message(raw_x(Operator::Between, [true, false])).contains("empty range"));
        let triple = QueryExpression::new(
            "IMU.a.x",
            None,
            Condition::new(
                Operator::Between,
                Some(QueryValue::IntegerArray(vec![1, 2, 3])),
            ),
        );
        assert!(message(field(triple)).contains("wrong type"));
        let array = Condition::new(
            Operator::Between,
            Some(QueryValue::IntegerArray(vec![1, 2])),
        );
        assert_eq!(array, Condition::between(1, 2));
    }

    #[test]
    fn empty_in() {
        let empty: Vec<i64> = Vec::new();
        assert!(message(field(x().in_(empty))).contains("at least one value"));
        assert!(message(raw_x(Operator::In, 3)).contains("wrong type"));
        assert!(field(x().in_([true, false])).is_ok());
    }

    #[test]
    fn catalog_fields() {
        let sequence = |condition: Condition| {
            Query::new()
                .append(QuerySequence::new().with_condition("name", condition))
                .check()
        };
        assert!(sequence(Condition::neq("a")).is_ok());
        assert!(sequence(Condition::in_(["a", "b"])).is_ok());
        assert!(sequence(Condition::ex(true)).is_ok());
        assert_eq!(
            message(sequence(Condition::eq(3))),
            "operation error :: field `sequence.name` has wrong type"
        );
        assert!(message(sequence(Condition::lt("a"))).contains("unsupported operation"));
        assert!(message(sequence(Condition::in_([1, 2]))).contains("wrong type"));
        let created = |condition: Condition| {
            Query::new()
                .append(QueryTopic::new().with_condition("created_at_ns", condition))
                .check()
        };
        assert!(created(Condition::geq(5)).is_ok());
        assert!(created(Condition::between(1, 2)).is_ok());
        assert_eq!(
            message(created(Condition::geq(5.0))),
            "operation error :: field `topic.created_at` has wrong type"
        );
        assert!(message(created(Condition::in_([1, 2]))).contains("unsupported operation"));
        assert!(message(created(Condition::match_("1*"))).contains("wrong type"));
        let unknown = Query::new()
            .append(QuerySequence::new().with_condition("ontology_tag", Condition::eq("IMU")));
        assert!(message(unknown.check()).contains("unknown sequence field"));
    }

    #[test]
    fn aggregator_rules() {
        assert!(field(x().max().lt(40)).is_ok());
        assert!(field(x().mean().between(1.0, 2.0)).is_ok());
        assert!(field(x().count().in_([1, 2])).is_ok());
        assert!(field(x().first().match_("a*")).is_ok());
        assert!(field(x().last().eq("a")).is_ok());
        assert!(field(x().max().in_(["a", "b"])).is_ok());
        assert_eq!(
            message(field(x().mean().match_("a*"))),
            "aggregator error on field `IMU.a.x`: unsupported operation for the given aggregator"
        );
        assert!(message(field(x().mean().eq("a"))).contains("unsupported value type"));
        for condition in [
            raw(Operator::Eq, true),
            raw(Operator::Eq, [1, 2]),
            raw(Operator::In, [true]),
        ] {
            let max = QueryExpression::new("IMU.a.x", Some(Aggregator::Max), condition);
            assert!(message(field(max)).contains("unsupported value type"));
        }
        assert!(
            message(field(QueryableField::new("IMU.a[?]").max().lt(1)))
                .contains("unsupported aggregator on list fields")
        );
    }

    #[test]
    fn field_twice() {
        let query = Query::new().append(QuerySequence::new().with_name("a").with_name_match("a*"));
        assert!(message(query.check()).contains("already contains the key 'name'"));
        let metadata = Query::new().append(
            QueryTopic::new()
                .with_user_metadata("k", Condition::eq(1))
                .with_condition("user_metadata.k", Condition::eq(2)),
        );
        assert!(message(metadata.check()).contains("already contains the key 'user_metadata.k'"));
        let parts = Query::new()
            .append(QueryTopic::new())
            .append(QueryTopic::new());
        assert!(message(parts.check()).contains("duplicate query type"));
        let catalog = Query::new().append(
            QueryOntologyCatalog::new()
                .with_expression(x().gt(1))
                .with_expression(x().lt(5)),
        );
        assert!(catalog.check().is_ok());
    }

    #[test]
    fn created_range() {
        let created = |range: crate::TimestampRange| {
            Query::new()
                .append(QuerySequence::new().with_created_timestamp(range))
                .check()
        };
        assert!(created((0..10).into()).is_ok());
        assert!(created((0..).into()).is_ok());
        assert!(message(created((5..5).into())).contains("invalid time range"));
        assert!(message(created((..).into())).contains("at least one of the start and the end"));
    }
}
