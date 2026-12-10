use std::borrow::Cow;

use crate::comm::proto;
use crate::error::Result;
use crate::time::{Timestamp, TimestampRange};

macro_rules! named {
    ($enum:ident, $proto:ident, $($variant:ident = $name:literal => $code:ident),+ $(,)?) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        #[non_exhaustive]
        pub enum $enum {
            $($variant),+
        }

        impl $enum {
            pub fn name(self) -> &'static str {
                match self {
                    $(Self::$variant => $name),+
                }
            }

            pub fn from_name(name: &str) -> Option<Self> {
                match name {
                    $($name => Some(Self::$variant),)+
                    _ => None,
                }
            }

            pub(crate) fn to_proto(self) -> i32 {
                match self {
                    $(Self::$variant => proto::query::$proto::$code as i32),+
                }
            }

            #[cfg(test)]
            pub(crate) fn from_proto(code: i32) -> Option<Self> {
                [$(Self::$variant),+].into_iter().find(|value| value.to_proto() == code)
            }
        }
    };
}

named!(
    Operator,
    Operator,
    Eq = "eq" => Eq,
    Neq = "neq" => Ne,
    Lt = "lt" => Lt,
    Leq = "leq" => Le,
    Gt = "gt" => Gt,
    Geq = "geq" => Ge,
    Between = "between" => Between,
    Outside = "outside" => Outside,
    In = "in" => In,
    Match = "match" => Match,
    Ex = "ex" => Ex,
    Nex = "nex" => Nex,
);

named!(
    Aggregator,
    Aggregator,
    Max = "max" => Max,
    Min = "min" => Min,
    Range = "range" => Range,
    Count = "count" => Count,
    CountValid = "count_valid" => CountValid,
    Mean = "mean" => Mean,
    Var = "var" => Var,
    Std = "std" => Std,
    First = "first" => First,
    Last = "last" => Last,
    Rate = "rate" => Rate,
);

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Value {
    Integer(i64),
    Float(f64),
    Text(String),
    Boolean(bool),
    IntegerArray(Vec<i64>),
    FloatArray(Vec<f64>),
    TextArray(Vec<String>),
    BooleanArray(Vec<bool>),
}

impl Value {
    pub(crate) fn to_proto(&self) -> proto::query::Value {
        use proto::query::value::Kind;
        let kind = match self {
            Self::Integer(v) => Kind::Integer(*v),
            Self::Float(v) => Kind::Float(*v),
            Self::Text(v) => Kind::Text(v.clone()),
            Self::Boolean(v) => Kind::Boolean(*v),
            Self::IntegerArray(values) => Kind::IntegerArray(proto::query::IntegerArray {
                values: values.clone(),
            }),
            Self::FloatArray(values) => Kind::FloatArray(proto::query::FloatArray {
                values: values.clone(),
            }),
            Self::TextArray(values) => Kind::TextArray(proto::query::TextArray {
                values: values.clone(),
            }),
            Self::BooleanArray(values) => Kind::BooleanArray(proto::query::BooleanArray {
                values: values.clone(),
            }),
        };
        proto::query::Value { kind: Some(kind) }
    }
}

macro_rules! value_from {
    ($variant:ident, $array:ident, $convert:expr, $($source:ty),+) => {$(
        impl From<$source> for Value {
            fn from(value: $source) -> Self {
                Self::$variant($convert(value))
            }
        }

        impl From<Vec<$source>> for Value {
            fn from(values: Vec<$source>) -> Self {
                Self::$array(values.into_iter().map($convert).collect())
            }
        }

        impl<const N: usize> From<[$source; N]> for Value {
            fn from(values: [$source; N]) -> Self {
                Self::$array(values.into_iter().map($convert).collect())
            }
        }

        impl sealed::Sealed for $source {}

        impl Scalar for $source {
            fn pair(min: Self, max: Self) -> Value {
                Value::$array(vec![$convert(min), $convert(max)])
            }
        }
    )+};
}

pub trait Scalar: sealed::Sealed + Into<Value> {
    #[doc(hidden)]
    fn pair(min: Self, max: Self) -> Value;
}

value_from!(Integer, IntegerArray, i64::from, i64, i32, u32);
value_from!(Float, FloatArray, f64::from, f64, f32);
value_from!(Boolean, BooleanArray, bool::from, bool);
value_from!(Text, TextArray, String::from, String, &str);
value_from!(Integer, IntegerArray, Timestamp::as_ns, Timestamp);

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Operand {
    None,
    One(Value),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Condition {
    pub(crate) op: Operator,
    pub(crate) operand: Operand,
}

impl Condition {
    pub fn new(op: Operator, value: Option<Value>) -> Self {
        let operand = value.map_or(Operand::None, Operand::One);
        Self { op, operand }
    }

    fn one(op: Operator, value: Value) -> Self {
        Self {
            op,
            operand: Operand::One(value),
        }
    }

    pub fn eq(value: impl Into<Value>) -> Self {
        Self::one(Operator::Eq, value.into())
    }

    pub fn neq(value: impl Into<Value>) -> Self {
        Self::one(Operator::Neq, value.into())
    }

    pub fn lt(value: impl Into<Value>) -> Self {
        Self::one(Operator::Lt, value.into())
    }

    pub fn leq(value: impl Into<Value>) -> Self {
        Self::one(Operator::Leq, value.into())
    }

    pub fn gt(value: impl Into<Value>) -> Self {
        Self::one(Operator::Gt, value.into())
    }

    pub fn geq(value: impl Into<Value>) -> Self {
        Self::one(Operator::Geq, value.into())
    }

    pub fn between<T: Scalar>(min: T, max: T) -> Self {
        Self::one(Operator::Between, T::pair(min, max))
    }

    pub fn outside<T: Scalar>(min: T, max: T) -> Self {
        Self::one(Operator::Outside, T::pair(min, max))
    }

    pub fn in_(values: impl Into<Value>) -> Self {
        Self::one(Operator::In, values.into())
    }

    pub fn match_(pattern: impl Into<String>) -> Self {
        Self::one(Operator::Match, Value::Text(pattern.into()))
    }

    pub fn ex(exists: bool) -> Self {
        let op = if exists { Operator::Ex } else { Operator::Nex };
        Self {
            op,
            operand: Operand::None,
        }
    }

    pub fn operator(&self) -> Operator {
        self.op
    }

    pub(crate) fn to_proto(&self) -> proto::query::Condition {
        let value = match &self.operand {
            Operand::None => None,
            Operand::One(value) => Some(value.to_proto()),
        };
        proto::query::Condition {
            op: self.op.to_proto(),
            value,
        }
    }
}

macro_rules! conditions {
    () => {
        pub fn eq(self, value: impl Into<Value>) -> QueryExpression {
            self.expression(Condition::eq(value))
        }

        pub fn neq(self, value: impl Into<Value>) -> QueryExpression {
            self.expression(Condition::neq(value))
        }

        pub fn lt(self, value: impl Into<Value>) -> QueryExpression {
            self.expression(Condition::lt(value))
        }

        pub fn leq(self, value: impl Into<Value>) -> QueryExpression {
            self.expression(Condition::leq(value))
        }

        pub fn gt(self, value: impl Into<Value>) -> QueryExpression {
            self.expression(Condition::gt(value))
        }

        pub fn geq(self, value: impl Into<Value>) -> QueryExpression {
            self.expression(Condition::geq(value))
        }

        pub fn between<T: Scalar>(self, min: T, max: T) -> QueryExpression {
            self.expression(Condition::between(min, max))
        }

        pub fn outside<T: Scalar>(self, min: T, max: T) -> QueryExpression {
            self.expression(Condition::outside(min, max))
        }

        pub fn in_(self, values: impl Into<Value>) -> QueryExpression {
            self.expression(Condition::in_(values))
        }

        pub fn match_(self, pattern: impl Into<String>) -> QueryExpression {
            self.expression(Condition::match_(pattern))
        }
    };
}

#[derive(Debug, Clone)]
pub struct QueryableField {
    path: String,
}

impl QueryableField {
    pub fn new(path: impl Into<String>) -> Self {
        Self { path: path.into() }
    }

    fn aggregated(self, aggregator: Aggregator) -> AggregatedField {
        AggregatedField {
            path: self.path,
            aggregator,
        }
    }

    fn expression(self, condition: Condition) -> QueryExpression {
        QueryExpression {
            field: self.path,
            aggregator: None,
            condition,
        }
    }

    pub fn ex(self, exists: bool) -> QueryExpression {
        self.expression(Condition::ex(exists))
    }

    pub fn max(self) -> AggregatedField {
        self.aggregated(Aggregator::Max)
    }

    pub fn min(self) -> AggregatedField {
        self.aggregated(Aggregator::Min)
    }

    pub fn range(self) -> AggregatedField {
        self.aggregated(Aggregator::Range)
    }

    pub fn count(self) -> AggregatedField {
        self.aggregated(Aggregator::Count)
    }

    pub fn count_valid(self) -> AggregatedField {
        self.aggregated(Aggregator::CountValid)
    }

    pub fn mean(self) -> AggregatedField {
        self.aggregated(Aggregator::Mean)
    }

    pub fn var(self) -> AggregatedField {
        self.aggregated(Aggregator::Var)
    }

    pub fn std(self) -> AggregatedField {
        self.aggregated(Aggregator::Std)
    }

    pub fn first(self) -> AggregatedField {
        self.aggregated(Aggregator::First)
    }

    pub fn last(self) -> AggregatedField {
        self.aggregated(Aggregator::Last)
    }

    pub fn rate(self) -> AggregatedField {
        self.aggregated(Aggregator::Rate)
    }

    conditions!();
}

#[derive(Debug, Clone)]
pub struct AggregatedField {
    path: String,
    aggregator: Aggregator,
}

impl AggregatedField {
    pub fn aggregator(&self) -> Aggregator {
        self.aggregator
    }

    fn expression(self, condition: Condition) -> QueryExpression {
        QueryExpression {
            field: self.path,
            aggregator: Some(self.aggregator),
            condition,
        }
    }

    conditions!();
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueryExpression {
    pub(crate) field: String,
    pub(crate) aggregator: Option<Aggregator>,
    pub(crate) condition: Condition,
}

impl QueryExpression {
    pub fn new(
        field: impl Into<String>,
        aggregator: Option<Aggregator>,
        condition: Condition,
    ) -> Self {
        Self {
            field: field.into(),
            aggregator,
            condition,
        }
    }

    pub fn field(&self) -> &str {
        &self.field
    }

    pub fn aggregator(&self) -> Option<Aggregator> {
        self.aggregator
    }

    pub fn condition(&self) -> &Condition {
        &self.condition
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum CatalogKey {
    Name,
    CreatedAt,
    OntologyTag,
    SerializationFormat,
    Metadata(String),
    Unknown(String),
}

impl CatalogKey {
    fn parse(key: &str, topic: bool) -> Self {
        match key {
            "name" => Self::Name,
            "created_at_ns" => Self::CreatedAt,
            "ontology_tag" if topic => Self::OntologyTag,
            "serialization_format" if topic => Self::SerializationFormat,
            _ => match key.strip_prefix("user_metadata.") {
                Some(name) => Self::Metadata(name.to_owned()),
                None => Self::Unknown(key.to_owned()),
            },
        }
    }

    pub(crate) fn name(&self) -> Cow<'_, str> {
        match self {
            Self::Name => "name".into(),
            Self::CreatedAt => "created_at_ns".into(),
            Self::OntologyTag => "ontology_tag".into(),
            Self::SerializationFormat => "serialization_format".into(),
            Self::Metadata(key) => format!("user_metadata.{key}").into(),
            Self::Unknown(key) => key.as_str().into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Entry {
    Condition(Condition),
    Created(TimestampRange),
}

macro_rules! catalog_part {
    ($name:ident, $topic:literal) => {
        #[derive(Debug, Clone, Default, PartialEq)]
        pub struct $name {
            pub(crate) entries: Vec<(CatalogKey, Entry)>,
        }

        impl $name {
            pub fn new() -> Self {
                Self::default()
            }

            fn push(mut self, key: CatalogKey, entry: Entry) -> Self {
                self.entries.push((key, entry));
                self
            }

            pub fn with_name(self, name: impl Into<String>) -> Self {
                self.push(
                    CatalogKey::Name,
                    Entry::Condition(Condition::eq(name.into())),
                )
            }

            pub fn with_name_match(self, pattern: impl Into<String>) -> Self {
                self.push(
                    CatalogKey::Name,
                    Entry::Condition(Condition::match_(pattern)),
                )
            }

            pub fn with_created_timestamp(self, range: impl Into<TimestampRange>) -> Self {
                self.push(CatalogKey::CreatedAt, Entry::Created(range.into()))
            }

            pub fn with_user_metadata(self, key: impl Into<String>, condition: Condition) -> Self {
                self.push(
                    CatalogKey::Metadata(key.into()),
                    Entry::Condition(condition),
                )
            }

            #[doc(hidden)]
            pub fn with_condition(self, key: &str, condition: Condition) -> Self {
                self.push(CatalogKey::parse(key, $topic), Entry::Condition(condition))
            }
        }
    };
}

catalog_part!(QuerySequence, false);
catalog_part!(QueryTopic, true);

impl QueryTopic {
    pub fn with_ontology_tag(self, ontology_tag: impl Into<String>) -> Self {
        self.push(
            CatalogKey::OntologyTag,
            Entry::Condition(Condition::eq(ontology_tag.into())),
        )
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct QueryOntologyCatalog {
    pub(crate) expressions: Vec<QueryExpression>,
}

impl QueryOntologyCatalog {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_expression(mut self, expression: QueryExpression) -> Self {
        self.expressions.push(expression);
        self
    }

    pub fn expressions(&self) -> &[QueryExpression] {
        &self.expressions
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Query {
    pub(crate) sequence: Option<QuerySequence>,
    pub(crate) topic: Option<QueryTopic>,
    pub(crate) ontology: Option<QueryOntologyCatalog>,
    pub(crate) repeated: Option<&'static str>,
}

impl Query {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn append(mut self, part: impl QueryPart) -> Self {
        part.append_to(&mut self);
        self
    }

    fn set<T>(
        slot: &mut Option<T>,
        value: T,
        name: &'static str,
        repeated: &mut Option<&'static str>,
    ) {
        if slot.is_some() {
            repeated.get_or_insert(name);
        }
        *slot = Some(value);
    }

    pub fn check(&self) -> Result<()> {
        super::check::check(self)
    }
}

mod sealed {
    pub trait Sealed {}
}

pub trait QueryPart: sealed::Sealed {
    #[doc(hidden)]
    fn append_to(self, query: &mut Query);
}

impl sealed::Sealed for QuerySequence {}
impl sealed::Sealed for QueryTopic {}
impl sealed::Sealed for QueryOntologyCatalog {}

impl QueryPart for QuerySequence {
    fn append_to(self, query: &mut Query) {
        Query::set(
            &mut query.sequence,
            self,
            "QuerySequence",
            &mut query.repeated,
        );
    }
}

impl QueryPart for QueryTopic {
    fn append_to(self, query: &mut Query) {
        Query::set(&mut query.topic, self, "QueryTopic", &mut query.repeated);
    }
}

impl QueryPart for QueryOntologyCatalog {
    fn append_to(self, query: &mut Query) {
        Query::set(
            &mut query.ontology,
            self,
            "QueryOntologyCatalog",
            &mut query.repeated,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builders() {
        let query = Query::new()
            .append(QuerySequence::new().with_name_match("run_*"))
            .append(
                QueryTopic::new()
                    .with_ontology_tag("IMU")
                    .with_user_metadata("robot", Condition::eq("galileo")),
            )
            .append(
                QueryOntologyCatalog::new()
                    .with_expression(QueryableField::new("IMU.acceleration.z").gt(11.0))
                    .with_expression(QueryableField::new("IMU.acceleration.z").max().lt(40)),
            );
        let catalog = query.ontology.as_ref().unwrap();
        assert_eq!(catalog.expressions().len(), 2);
        assert_eq!(catalog.expressions()[1].aggregator(), Some(Aggregator::Max));
        assert_eq!(catalog.expressions()[1].condition(), &Condition::lt(40_i64));
        assert_eq!(query.topic.as_ref().unwrap().entries.len(), 2);
        assert_eq!(query.repeated, None);
    }

    #[test]
    fn value_kinds() {
        assert_eq!(Value::from(3), Value::Integer(3));
        assert_eq!(Value::from(2.5_f32), Value::Float(2.5));
        assert_eq!(Value::from([1, 2]), Value::IntegerArray(vec![1, 2]));
        assert_eq!(
            Value::from(vec!["a", "b"]),
            Value::TextArray(vec!["a".into(), "b".into()])
        );
        assert_eq!(Value::from(Timestamp::from_ns(7)), Value::Integer(7));
    }

    #[test]
    fn proto_codes() {
        for code in 0..16 {
            let operator = Operator::from_proto(code);
            assert_eq!(operator.map(Operator::to_proto), operator.and(Some(code)));
            let aggregator = Aggregator::from_proto(code);
            assert_eq!(
                aggregator.map(Aggregator::to_proto),
                aggregator.and(Some(code))
            );
        }
        assert_eq!(Operator::from_proto(2), Some(Operator::Neq));
        assert_eq!(Aggregator::from_proto(11), None);
        assert_eq!(Aggregator::from_proto(14), Some(Aggregator::Count));
        assert_eq!(Operator::from_proto(0), None);
    }

    #[test]
    fn names_round_trip() {
        for name in ["eq", "neq", "between", "match", "nex"] {
            assert_eq!(Operator::from_name(name).map(Operator::name), Some(name));
        }
        for name in ["max", "count_valid", "rate"] {
            assert_eq!(
                Aggregator::from_name(name).map(Aggregator::name),
                Some(name)
            );
        }
        assert_eq!(Operator::from_name("ne"), None);
        assert_eq!(Aggregator::from_name("p50"), None);
    }

    #[test]
    fn part_twice() {
        let query = Query::new()
            .append(QuerySequence::new().with_name("a"))
            .append(QuerySequence::new().with_name("b"));
        assert_eq!(query.repeated, Some("QuerySequence"));
    }
}
