//! The types that build a query: its parts, on the sequences, on the topics and on the data, and
//! the conditions that they hold.

use std::borrow::Cow;

use crate::comm::proto;
use crate::error::Result;
use crate::time::{Timestamp, TimestampRange};

macro_rules! named {
    (
        $(#[$meta:meta])*
        $enum:ident, $proto:ident,
        $($(#[$variant_meta:meta])* $variant:ident = $name:literal => $code:ident),+ $(,)?
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        #[non_exhaustive]
        pub enum $enum {
            $($(#[$variant_meta])* $variant),+
        }

        impl $enum {
            /// Returns the name of the variant in snake case, the one [`Self::from_name`] reads.
            pub fn name(self) -> &'static str {
                match self {
                    $(Self::$variant => $name),+
                }
            }

            /// Returns the variant whose snake-case name is `name`, or `None` if there is none.
            ///
            /// The comparison is exact and case-sensitive.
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
    /// The operator of a [`Condition`]: how the value of a field is compared.
    ///
    /// The operators take these values (see [`Value`]):
    ///
    /// - [`Self::Eq`] and [`Self::Neq`]: one number, text or boolean. On a data field they also
    ///   take a list, compared with a whole list field: equal when both have the same length and
    ///   the same element at every position.
    /// - [`Self::Lt`], [`Self::Leq`], [`Self::Gt`] and [`Self::Geq`]: one number or text, texts
    ///   in lexicographic order. Booleans and lists are refused.
    /// - [`Self::Between`] and [`Self::Outside`]: a list of exactly two values of the same type,
    ///   numbers or texts, such as `Value::IntegerArray(vec![1, 5])`: the lower bound, then the
    ///   upper bound, which must not be smaller.
    /// - [`Self::In`]: a non-empty list of numbers, texts or booleans.
    /// - [`Self::Match`]: a non-empty text pattern, see [`Condition::match_`].
    /// - [`Self::Ex`] and [`Self::Nex`]: no value. A value given with them through
    ///   [`Condition::new`] is ignored, but a text that contains a NUL character is still
    ///   refused.
    ///
    /// User metadata adds a few limits, listed on [`QuerySequence::with_user_metadata`], and
    /// aggregated data fields others, listed on [`AggregatedField`]. These rules are checked by
    /// [`Query::check`]. Whether a value has the type of the data field or of the user-metadata
    /// value it is compared with is left to the server.
    ///
    /// Each variant has a snake-case name, such as `neq` for [`Self::Neq`], given by
    /// [`Self::name`] and read by [`Self::from_name`]. The Python package uses the same names.
    Operator,
    Operator,
    /// Equal to the value (`eq`).
    Eq = "eq" => Eq,
    /// Not equal to the value (`neq`).
    Neq = "neq" => Ne,
    /// Less than the value (`lt`).
    Lt = "lt" => Lt,
    /// Less than or equal to the value (`leq`).
    Leq = "leq" => Le,
    /// Greater than the value (`gt`).
    Gt = "gt" => Gt,
    /// Greater than or equal to the value (`geq`).
    Geq = "geq" => Ge,
    /// Between the two bounds of the value, both included (`between`).
    Between = "between" => Between,
    /// Less than the first bound of the value or greater than the second (`outside`).
    Outside = "outside" => Outside,
    /// Equal to one of the values of the list (`in`).
    In = "in" => In,
    /// Matching the text pattern of the value (`match`).
    Match = "match" => Match,
    /// The field or the user-metadata key exists (`ex`).
    Ex = "ex" => Ex,
    /// The field or the user-metadata key does not exist (`nex`).
    Nex = "nex" => Nex,
);

named!(
    /// A function that combines all the samples of a data field in a topic into one value.
    ///
    /// An aggregated expression, built with the aggregator methods of [`QueryableField`],
    /// compares that one value instead of each sample, so it selects which topics match, but
    /// not the times at which they match. The calls that find those times in a query response,
    /// such as [`crate::QueryResponseItemTopic::clusterize`], leave it out. [`AggregatedField`]
    /// lists the conditions an aggregator takes. A topic whose aggregate can't be computed, such
    /// as the mean of a field that is always null, never matches an expression with that
    /// aggregator.
    ///
    /// On a list field named without a selector, such as `RobotJoint.positions`, the server
    /// takes only [`Self::Max`], [`Self::Min`], [`Self::Range`], [`Self::Count`] and
    /// [`Self::Rate`]; with a selector, such as `RobotJoint.positions[?]`, [`Query::check`]
    /// refuses every aggregator. `Max`, `Min` and `Range` look at the elements of all the lists
    /// of the topic, as one flat sequence of values; `Count` and `Rate` look at the samples,
    /// whatever the length of their lists.
    ///
    /// Each variant has a snake-case name, such as `count_valid` for [`Self::CountValid`],
    /// given by [`Self::name`] and read by [`Self::from_name`]. The Python package uses the
    /// same names.
    Aggregator,
    Aggregator,
    /// The greatest value of the field over the topic (`max`). Texts compare in lexicographic
    /// order.
    Max = "max" => Max,
    /// The smallest value of the field over the topic (`min`). Texts compare in lexicographic
    /// order.
    Min = "min" => Min,
    /// The spread of a numeric field over the topic, its maximum minus its minimum (`range`).
    Range = "range" => Range,
    /// The number of samples of the field over the topic, null and NaN included (`count`).
    Count = "count" => Count,
    /// The number of samples of the field over the topic that are neither null nor NaN
    /// (`count_valid`).
    CountValid = "count_valid" => CountValid,
    /// The mean of the valid samples of a numeric field over the topic (`mean`).
    Mean = "mean" => Mean,
    /// The sample variance, divided by `n - 1`, of the valid samples of a numeric field over
    /// the topic (`var`).
    Var = "var" => Var,
    /// The sample standard deviation of the valid samples of a numeric field over the topic,
    /// the square root of [`Self::Var`] (`std`).
    Std = "std" => Std,
    /// The value of the field at the first timestamp of the topic (`first`).
    First = "first" => First,
    /// The value of the field at the last timestamp of the topic (`last`).
    Last = "last" => Last,
    /// The number of samples per second of the field over the topic, in hertz, null and NaN
    /// included (`rate`): the count minus one, divided by the time from the first to the
    /// last timestamp of the topic.
    Rate = "rate" => Rate,
);

/// A value compared by a [`Condition`]: one number, text or boolean, or a list of them.
///
/// Values are seldom built by hand: the condition builders take any type that converts into a
/// `Value`. `i64`, `i32` and `u32` convert into [`Self::Integer`], `f64` and `f32` into
/// [`Self::Float`], `String` and `&str` into [`Self::Text`], `bool` into [`Self::Boolean`], and
/// a [`Timestamp`] into an integer of nanoseconds. A `Vec` or an array of one of these types
/// converts into the matching list variant, such as [`Self::IntegerArray`].
///
/// [`Operator`] lists the values each operator takes.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Value {
    /// A signed 64-bit integer.
    Integer(i64),
    /// A 64-bit floating-point number.
    Float(f64),
    /// A text.
    Text(String),
    /// A boolean.
    Boolean(bool),
    /// A list of signed 64-bit integers.
    IntegerArray(Vec<i64>),
    /// A list of 64-bit floating-point numbers.
    FloatArray(Vec<f64>),
    /// A list of texts.
    TextArray(Vec<String>),
    /// A list of booleans.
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

/// A type that can be a bound of [`Condition::between`] and [`Condition::outside`].
///
/// It is implemented for `i64`, `i32`, `u32`, `f64`, `f32`, `bool`, `String`, `&str` and
/// [`Timestamp`], and can't be implemented outside this crate. Both bounds have the same type.
/// Boolean bounds compile, but [`Query::check`] refuses them: a range takes numbers, texts or
/// timestamps.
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

/// An operator with the value it compares to, such as "greater than 5".
///
/// A condition applies to a user-metadata key, through [`QuerySequence::with_user_metadata`]
/// and [`QueryTopic::with_user_metadata`]. On data fields, the methods of [`QueryableField`]
/// and [`AggregatedField`] build the same conditions into [`QueryExpression`]s.
///
/// The constructors don't check the value against the operator: [`Query::check`] checks the
/// whole query, and [`crate::MosaicoClient::query`] runs that check before sending anything.
/// [`Operator`] lists the values each operator takes.
#[derive(Debug, Clone, PartialEq)]
pub struct Condition {
    pub(crate) op: Operator,
    pub(crate) operand: Operand,
}

impl Condition {
    /// Builds a condition from an operator and an optional value.
    ///
    /// Unlike the other constructors, it takes any operator with any value, for example when
    /// both are read at run time with [`Operator::from_name`]. [`Query::check`] refuses the
    /// combinations that don't fit, such as a missing value with an operator other than
    /// [`Operator::Ex`] and [`Operator::Nex`]. A value given with these two is ignored, but a
    /// text that contains a NUL character is still refused.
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

    /// Builds a condition that holds when the value of the field equals `value`.
    pub fn eq(value: impl Into<Value>) -> Self {
        Self::one(Operator::Eq, value.into())
    }

    /// Builds a condition that holds when the value of the field differs from `value`.
    pub fn neq(value: impl Into<Value>) -> Self {
        Self::one(Operator::Neq, value.into())
    }

    /// Builds a condition that holds when the value of the field is less than `value`.
    pub fn lt(value: impl Into<Value>) -> Self {
        Self::one(Operator::Lt, value.into())
    }

    /// Builds a condition that holds when the value of the field is less than or equal to
    /// `value`.
    pub fn leq(value: impl Into<Value>) -> Self {
        Self::one(Operator::Leq, value.into())
    }

    /// Builds a condition that holds when the value of the field is greater than `value`.
    pub fn gt(value: impl Into<Value>) -> Self {
        Self::one(Operator::Gt, value.into())
    }

    /// Builds a condition that holds when the value of the field is greater than or equal to
    /// `value`.
    pub fn geq(value: impl Into<Value>) -> Self {
        Self::one(Operator::Geq, value.into())
    }

    /// Builds a condition that holds when the value of the field is between `min` and `max`,
    /// both included.
    ///
    /// `min` must not be greater than `max`: [`Query::check`] refuses an empty range.
    pub fn between<T: Scalar>(min: T, max: T) -> Self {
        Self::one(Operator::Between, T::pair(min, max))
    }

    /// Builds a condition that holds when the value of the field is less than `min` or
    /// greater than `max`.
    ///
    /// `min` must not be greater than `max`, as in [`Self::between`].
    pub fn outside<T: Scalar>(min: T, max: T) -> Self {
        Self::one(Operator::Outside, T::pair(min, max))
    }

    /// Builds a condition that holds when the value of the field equals one of `values`.
    ///
    /// `values` is a non-empty list, such as `[1, 2, 3]` or `vec!["left", "right"]`.
    pub fn in_(values: impl Into<Value>) -> Self {
        Self::one(Operator::In, values.into())
    }

    /// Builds a condition that holds when the text of the field matches `pattern`.
    ///
    /// The pattern is a glob: `*` matches any run of characters, `?` exactly one character,
    /// `[...]` one character of a set or a range, such as `[aeiou]` or `[a-z]`, and `#` one
    /// digit. Any other character matches itself, so a pattern without wildcards matches the
    /// exact text. The pattern must not be empty.
    pub fn match_(pattern: impl Into<String>) -> Self {
        Self::one(Operator::Match, Value::Text(pattern.into()))
    }

    /// Builds a condition that holds when the field exists, if `exists` is `true`, or when it
    /// doesn't, if `exists` is `false`.
    #[must_use]
    pub fn ex(exists: bool) -> Self {
        let op = if exists { Operator::Ex } else { Operator::Nex };
        Self {
            op,
            operand: Operand::None,
        }
    }

    /// Returns the operator of the condition.
    #[must_use]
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
        /// Builds an expression that holds when the value equals `value`, as
        /// [`Condition::eq`].
        pub fn eq(self, value: impl Into<Value>) -> QueryExpression {
            self.expression(Condition::eq(value))
        }

        /// Builds an expression that holds when the value differs from `value`, as
        /// [`Condition::neq`].
        pub fn neq(self, value: impl Into<Value>) -> QueryExpression {
            self.expression(Condition::neq(value))
        }

        /// Builds an expression that holds when the value is less than `value`, as
        /// [`Condition::lt`].
        pub fn lt(self, value: impl Into<Value>) -> QueryExpression {
            self.expression(Condition::lt(value))
        }

        /// Builds an expression that holds when the value is less than or equal to `value`,
        /// as [`Condition::leq`].
        pub fn leq(self, value: impl Into<Value>) -> QueryExpression {
            self.expression(Condition::leq(value))
        }

        /// Builds an expression that holds when the value is greater than `value`, as
        /// [`Condition::gt`].
        pub fn gt(self, value: impl Into<Value>) -> QueryExpression {
            self.expression(Condition::gt(value))
        }

        /// Builds an expression that holds when the value is greater than or equal to
        /// `value`, as [`Condition::geq`].
        pub fn geq(self, value: impl Into<Value>) -> QueryExpression {
            self.expression(Condition::geq(value))
        }

        /// Builds an expression that holds when the value is between `min` and `max`, both
        /// included, as [`Condition::between`].
        pub fn between<T: Scalar>(self, min: T, max: T) -> QueryExpression {
            self.expression(Condition::between(min, max))
        }

        /// Builds an expression that holds when the value is less than `min` or greater than
        /// `max`, as [`Condition::outside`].
        pub fn outside<T: Scalar>(self, min: T, max: T) -> QueryExpression {
            self.expression(Condition::outside(min, max))
        }

        /// Builds an expression that holds when the value equals one of `values`, as
        /// [`Condition::in_`].
        pub fn in_(self, values: impl Into<Value>) -> QueryExpression {
            self.expression(Condition::in_(values))
        }

        /// Builds an expression that holds when the value is a text that matches the glob
        /// `pattern`, as [`Condition::match_`].
        pub fn match_(self, pattern: impl Into<String>) -> QueryExpression {
            self.expression(Condition::match_(pattern))
        }
    };
}

/// A data field of the topics, named by its path, on which data expressions are built.
///
/// The path is the ontology tag of the topics followed by the names of the nested fields,
/// separated by dots, such as `IMU.acceleration.x`. Each name is made of ASCII letters,
/// digits and `_`. One list field of the path may carry a selector: `[N]` for the element at
/// index `N`, counted from 0, `[?]` for at least one element and `[!]` for every element, such
/// as `RobotJoint.positions[?]` or `Detections.items[0].label`. [`Query::check`] refuses a
/// path of another form, but it doesn't know the schema of the data: whether the field exists,
/// and has the type of the value, is left to the server.
///
/// The comparison methods, such as [`Self::gt`], build a [`QueryExpression`] that compares
/// each sample of the field: a topic matches when at least one of its samples satisfies all
/// the expressions of the query on its ontology tag at once (see [`QueryOntologyCatalog`]).
/// The aggregator methods, such as [`Self::max`], give an [`AggregatedField`] instead, whose
/// expressions compare one value computed over the whole topic.
///
/// On the `timestamp_ns` field of a tag, such as `IMU.timestamp_ns`, a float value that holds
/// a whole number is sent as an integer, so that the nanoseconds compare exactly.
#[derive(Debug, Clone)]
pub struct QueryableField {
    path: String,
}

impl QueryableField {
    /// Creates a field from its path, such as `IMU.acceleration.x`.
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

    /// Builds an expression that holds when the data of the topic have the field, if `exists`
    /// is `true`, or don't have it, if `exists` is `false`.
    #[must_use]
    pub fn ex(self, exists: bool) -> QueryExpression {
        self.expression(Condition::ex(exists))
    }

    /// Aggregates the field to its greatest value over the topic, see [`Aggregator::Max`].
    #[must_use]
    pub fn max(self) -> AggregatedField {
        self.aggregated(Aggregator::Max)
    }

    /// Aggregates the field to its smallest value over the topic, see [`Aggregator::Min`].
    #[must_use]
    pub fn min(self) -> AggregatedField {
        self.aggregated(Aggregator::Min)
    }

    /// Aggregates the field to its spread over the topic, see [`Aggregator::Range`].
    #[must_use]
    pub fn range(self) -> AggregatedField {
        self.aggregated(Aggregator::Range)
    }

    /// Aggregates the field to its number of samples, see [`Aggregator::Count`].
    #[must_use]
    pub fn count(self) -> AggregatedField {
        self.aggregated(Aggregator::Count)
    }

    /// Aggregates the field to its number of valid samples, see [`Aggregator::CountValid`].
    #[must_use]
    pub fn count_valid(self) -> AggregatedField {
        self.aggregated(Aggregator::CountValid)
    }

    /// Aggregates the field to its mean over the topic, see [`Aggregator::Mean`].
    #[must_use]
    pub fn mean(self) -> AggregatedField {
        self.aggregated(Aggregator::Mean)
    }

    /// Aggregates the field to its sample variance over the topic, see [`Aggregator::Var`].
    #[must_use]
    pub fn var(self) -> AggregatedField {
        self.aggregated(Aggregator::Var)
    }

    /// Aggregates the field to its sample standard deviation over the topic, see
    /// [`Aggregator::Std`].
    #[must_use]
    pub fn std(self) -> AggregatedField {
        self.aggregated(Aggregator::Std)
    }

    /// Aggregates the field to its value at the first timestamp of the topic, see
    /// [`Aggregator::First`].
    #[must_use]
    pub fn first(self) -> AggregatedField {
        self.aggregated(Aggregator::First)
    }

    /// Aggregates the field to its value at the last timestamp of the topic, see
    /// [`Aggregator::Last`].
    #[must_use]
    pub fn last(self) -> AggregatedField {
        self.aggregated(Aggregator::Last)
    }

    /// Aggregates the field to its number of samples per second, see [`Aggregator::Rate`].
    #[must_use]
    pub fn rate(self) -> AggregatedField {
        self.aggregated(Aggregator::Rate)
    }

    conditions!();
}

/// A data field aggregated over each topic, such as the greatest `IMU.acceleration.x`.
///
/// It is built by the aggregator methods of [`QueryableField`], such as
/// [`QueryableField::max`]. Its comparison methods build a [`QueryExpression`] that compares
/// the one value the [`Aggregator`] computes over all the samples of a topic, so the expression
/// selects which topics match, but not the times at which they match:
/// [`crate::QueryResponseItemTopic::clusterize`], [`crate::QueryResponseItemTopic::intersect`]
/// and [`crate::QueryResponseItem::intersect`] leave aggregated expressions out.
///
/// [`Query::check`] refuses an aggregated expression:
///
/// - on a path with a list selector, such as `RobotJoint.positions[?]`;
/// - with [`Self::match_`], except after [`Aggregator::Max`], [`Aggregator::Min`],
///   [`Aggregator::First`] and [`Aggregator::Last`];
/// - with a boolean value, or with a text value except after those four aggregators;
/// - with a list value, except the list of [`Self::in_`] and the bounds of [`Self::between`]
///   and [`Self::outside`], whose elements follow the same rules.
///
/// There is no `ex` method: an expression built with [`QueryExpression::new`] that pairs an
/// aggregator with [`Operator::Ex`] or [`Operator::Nex`] is refused too. The server refuses the
/// aggregators that don't suit the type of the field, such as [`Aggregator::Mean`] on a text
/// field.
#[derive(Debug, Clone)]
pub struct AggregatedField {
    path: String,
    aggregator: Aggregator,
}

impl AggregatedField {
    /// Returns the aggregator applied to the field.
    #[must_use]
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

/// A condition on a data field, or on an aggregate of the field, for a
/// [`QueryOntologyCatalog`].
///
/// Expressions are usually built by the comparison methods of [`QueryableField`] and
/// [`AggregatedField`].
#[derive(Debug, Clone, PartialEq)]
pub struct QueryExpression {
    pub(crate) field: String,
    pub(crate) aggregator: Option<Aggregator>,
    pub(crate) condition: Condition,
}

impl QueryExpression {
    /// Builds an expression from the path of a field, an optional aggregator and a condition.
    ///
    /// It suits expressions read at run time, with [`Operator::from_name`] and
    /// [`Aggregator::from_name`]. The path follows the form described on [`QueryableField`].
    /// Nothing is checked until the query is checked by [`Query::check`].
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

    /// Returns the path of the field, such as `IMU.acceleration.x`.
    #[must_use]
    pub fn field(&self) -> &str {
        &self.field
    }

    /// Returns the aggregator, or `None` when the condition compares each sample.
    #[must_use]
    pub fn aggregator(&self) -> Option<Aggregator> {
        self.aggregator
    }

    /// Returns the condition.
    #[must_use]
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
    ($(#[$meta:meta])* $name:ident, $topic:literal) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Default, PartialEq)]
        pub struct $name {
            pub(crate) entries: Vec<(CatalogKey, Entry)>,
        }

        impl $name {
            /// Creates a part without conditions, which filters nothing.
            pub fn new() -> Self {
                Self::default()
            }

            fn push(mut self, key: CatalogKey, entry: Entry) -> Self {
                self.entries.push((key, entry));
                self
            }

            /// Adds a condition that holds when the name is exactly `name`.
            #[must_use]
            pub fn with_name(self, name: impl Into<String>) -> Self {
                self.push(
                    CatalogKey::Name,
                    Entry::Condition(Condition::eq(name.into())),
                )
            }

            /// Adds a condition that holds when the name matches the glob `pattern`, described
            /// on [`Condition::match_`].
            ///
            /// The pattern takes at most 256 bytes, counted once its leading `/` is removed or
            /// added as described on [`Self`], and every `[` in it needs a closing `]`.
            #[must_use]
            pub fn with_name_match(self, pattern: impl Into<String>) -> Self {
                self.push(
                    CatalogKey::Name,
                    Entry::Condition(Condition::match_(pattern)),
                )
            }

            /// Adds a condition that holds when the creation time is within `range`, in
            /// nanoseconds since the Unix epoch.
            ///
            /// The start is included and the end excluded, as in every [`TimestampRange`]:
            /// `start..end`, `start..` and `..end` all work, with [`Timestamp`]s or `i64`
            /// nanoseconds. The range needs at least one bound, and its start must be before its
            /// end: [`Query::check`] refuses it otherwise.
            #[must_use]
            pub fn with_created_timestamp(self, range: impl Into<TimestampRange>) -> Self {
                self.push(CatalogKey::CreatedAt, Entry::Created(range.into()))
            }

            /// Adds `condition` on the user-metadata value at `key`.
            ///
            /// The key is a path into the metadata, with `.` between nested keys, such as
            /// `environment.visibility`. In a key, `*` matches one key or a part of it, as in
            /// `status.*` or `status.motor_*`, `**` matches one or more nested keys, and a
            /// subscript in brackets selects the elements of a list, such as `tags[0]`,
            /// `tags[last]`, `tags[0 to 2]` or `tags[*]`. A key is made of ASCII letters,
            /// digits, spaces and the characters `_ - * [ ] .`, without `--` or `***`.
            ///
            /// On user metadata, [`Query::check`] also refuses a list value with
            /// [`Condition::eq`] and [`Condition::neq`], more than 50 values in
            /// [`Condition::in_`], and a [`Condition::match_`] pattern that contains `"` or `\`,
            /// takes more than 256 bytes or leaves a `[` without its `]`.
            #[must_use]
            pub fn with_user_metadata(self, key: impl Into<String>, condition: Condition) -> Self {
                self.push(
                    CatalogKey::Metadata(key.into()),
                    Entry::Condition(condition),
                )
            }

            #[doc(hidden)]
            #[must_use]
            pub fn with_condition(self, key: &str, condition: Condition) -> Self {
                self.push(CatalogKey::parse(key, $topic), Entry::Condition(condition))
            }
        }
    };
}

catalog_part!(
    /// The part of a [`Query`] that filters sequences by name, creation time and user metadata.
    ///
    /// Its conditions combine with a logical AND. Each key, that is the name, the creation time
    /// or one user-metadata key, takes one condition: a second one on the same key, such as
    /// [`Self::with_name`] after [`Self::with_name_match`], makes [`Query::check`] fail. To
    /// bound a key from both sides, use one condition such as [`Condition::between`].
    ///
    /// Names are sent without their leading and trailing `/`, and the patterns of
    /// [`Self::with_name_match`] without their leading `/`, which the 256-byte limit of a
    /// pattern doesn't count.
    QuerySequence,
    false
);
catalog_part!(
    /// The part of a [`Query`] that filters topics by name, ontology tag, creation time and
    /// user metadata.
    ///
    /// Its conditions combine with a logical AND, and each key takes one condition, as in
    /// [`QuerySequence`]. A topic name matches in every sequence: add a [`QuerySequence`] to the
    /// query to choose the sequences.
    ///
    /// Names are normalized as by [`crate::topic_name`] before they are sent, so `imu`, `/imu`
    /// and `/imu/` all name the topic `/imu`. Since topic names start with `/`, a pattern of
    /// [`Self::with_name_match`] whose first character can't match `/`, such as `cam*`, is sent
    /// with a `/` in front of it, as `/cam*`; the 256-byte limit counts that `/`.
    QueryTopic,
    true
);

impl QueryTopic {
    /// Adds a condition that holds when the ontology tag of the topic is exactly
    /// `ontology_tag`, such as `IMU`.
    #[must_use]
    pub fn with_ontology_tag(self, ontology_tag: impl Into<String>) -> Self {
        self.push(
            CatalogKey::OntologyTag,
            Entry::Condition(Condition::eq(ontology_tag.into())),
        )
    }
}

/// The part of a [`Query`] that filters topics by the values of their data.
///
/// Each [`QueryExpression`] names a data field by a path that starts with an ontology tag,
/// such as `IMU.acceleration.x`, so it applies to the topics with that tag. A topic matches
/// when at least one of its samples satisfies all the expressions without an aggregator on its
/// tag at once, and its aggregated values satisfy all the aggregated expressions on its tag.
/// With expressions on several tags, a sequence matches only when each of these tags has a
/// matching topic in it, and the response lists the matching topics of every tag.
///
/// Unlike [`QuerySequence`] and [`QueryTopic`], the same field can appear in several
/// expressions, with or without aggregators. A part without expressions is left out of the
/// query.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct QueryOntologyCatalog {
    pub(crate) expressions: Vec<QueryExpression>,
}

impl QueryOntologyCatalog {
    /// Creates a part without expressions.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds an expression on a data field.
    #[must_use]
    pub fn with_expression(mut self, expression: QueryExpression) -> Self {
        self.expressions.push(expression);
        self
    }

    /// Returns the expressions, in the order they were added.
    #[must_use]
    pub fn expressions(&self) -> &[QueryExpression] {
        &self.expressions
    }
}

/// A query on the catalog and the data of the server, run by [`crate::MosaicoClient::query`].
///
/// A query has up to three parts, added with [`Self::append`]: a [`QuerySequence`] on the
/// sequences, a [`QueryTopic`] on the topics and a [`QueryOntologyCatalog`] on the values of
/// their data. The parts combine with a logical AND: the response lists, grouped by sequence,
/// the topics that satisfy the topic part, in a sequence that satisfies the sequence part, and
/// whose data satisfy the data part. Without a data part, it lists every topic that satisfies
/// the other parts.
///
/// The query is checked before anything is sent, see [`Self::check`]. Parts without conditions
/// are left out, and a query with nothing left gives an empty response without calling the
/// server.
///
/// # Examples
///
/// Find the sequences whose name starts with `test_drive_` and whose metadata report a
/// visibility under 50, with an IMU topic whose acceleration on x went above 5 but never
/// above 20:
///
/// ```rust,no_run
/// # async fn example() -> mosaico_core::Result<()> {
/// use mosaico_core::{
///     Condition, ConnectOptions, MosaicoClient, Query, QueryOntologyCatalog, QuerySequence,
///     QueryableField,
/// };
///
/// let client = MosaicoClient::connect(ConnectOptions::new("localhost", 6726)).await?;
/// let query = Query::new()
///     .append(
///         QuerySequence::new()
///             .with_name_match("test_drive_*")
///             .with_user_metadata("environment.visibility", Condition::lt(50)),
///     )
///     .append(
///         QueryOntologyCatalog::new()
///             .with_expression(QueryableField::new("IMU.acceleration.x").gt(5.0))
///             .with_expression(QueryableField::new("IMU.acceleration.x").max().leq(20.0)),
///     );
/// let response = client.query(&query).await?;
/// println!("{} sequences match", response.len());
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Query {
    pub(crate) sequence: Option<QuerySequence>,
    pub(crate) topic: Option<QueryTopic>,
    pub(crate) ontology: Option<QueryOntologyCatalog>,
    pub(crate) repeated: Option<&'static str>,
}

impl Query {
    /// Creates a query without parts.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a part to the query and returns the query.
    ///
    /// A query takes one part of each kind: after a second part of the same kind,
    /// [`Self::check`] fails.
    #[must_use]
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

    /// Checks the query with the rules of the server, without sending it.
    ///
    /// [`crate::MosaicoClient::query`] runs the same check before any call, so calling it is
    /// only needed to find errors earlier. The check covers the form of the query: what depends
    /// on the stored data, such as a data field that doesn't exist, is left to the server.
    ///
    /// # Errors
    ///
    /// Returns an error of kind [`crate::ErrorKind::InvalidArgument`] that describes the first
    /// problem found, such as:
    ///
    /// - two parts of the same kind, or two conditions on the same key of a [`QuerySequence`]
    ///   or a [`QueryTopic`];
    /// - a value that doesn't suit its operator, as described on [`Operator`], such as a
    ///   [`Condition::between`] whose `min` is greater than its `max`, or a [`Condition::in_`]
    ///   without values;
    /// - an empty match pattern, or a pattern on a name or on user metadata that takes more
    ///   than 256 bytes or leaves a `[` without its `]`;
    /// - a text that contains a NUL character, except in a match pattern on a data field;
    /// - a user-metadata key or condition refused as described on
    ///   [`QuerySequence::with_user_metadata`];
    /// - a creation time range without bounds, or whose start isn't before its end;
    /// - a data field path that doesn't have the form described on [`QueryableField`];
    /// - an aggregated expression refused as described on [`AggregatedField`].
    ///
    /// # Examples
    ///
    /// ```
    /// use mosaico_core::{ErrorKind, Query, QuerySequence};
    ///
    /// let query =
    ///     Query::new().append(QuerySequence::new().with_name("run_1").with_name_match("run_*"));
    /// let error = query.check().unwrap_err();
    /// assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    /// ```
    pub fn check(&self) -> Result<()> {
        super::check::check(self)
    }
}

mod sealed {
    pub trait Sealed {}
}

/// A part of a [`Query`]: a [`QuerySequence`], a [`QueryTopic`] or a [`QueryOntologyCatalog`].
///
/// [`Query::append`] takes any part. The trait is sealed: it can't be implemented outside this
/// crate.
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
