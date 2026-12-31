//! # Search and Filtering Primitives
//!
//! This module provides the building blocks for constructing dynamic, type-safe search queries
//! and filters across sequences, topics, and ontology data.
//!
//! The filtering logic is built hierarchically using four core concepts:
//!
//! -   _Value_: the unit of data.
//!     A [`Value`] represents an integer, float, string, boolean, or array of one of these types.
//!
//! -   _Operation_ ([`Op`]): the logical predicate.
//!     An [`Op`] defines *how* to compare data. It represents specific conditions like equality
//!     (`Eq`), ranges (`Between`), set membership (`In`), or existence (`Ex`).
//!
//! -   _Predicate_ ([`OntologyPredicate`]): the single constraint.
//!     A predicate is formed by binding a specific identifier (a field name or [`OntologyField`])
//!     to an [`Op`]. It asserts a rule for that specific field (e.g., *"temperature > 25.0"*).
//!
//! -   _Filter_: the composite query.
//!     A [`Filter`] is a collection of predicates grouped by domain (Sequence, Topic, Ontology,
//!     ...).
//!     It represents the complete set of criteria required to match a specific resource.
//!

use std::{collections::HashMap, collections::hash_map::Entry};

use mosaicod_core::types;

use crate::Aggregator;

/// Floating point value type alias.
pub type Float = f64;
/// Integer value type alias.
pub type Integer = i64;
/// Timestamp type alias.
pub type Timestamp = types::Timestamp;
/// Text type alias.
pub type Text = String;

#[derive(Debug, thiserror::Error)]
pub enum OpError {
    /// The operand is missing or has an invalid type or shape for the operation or field.
    #[error("wrong type")]
    WrongType,

    /// Unsupported operation.
    #[error("unsupported operation")]
    UnsupportedOperation,

    /// The lower bound of a [`Range`] exceeds its upper bound.
    #[error("empty range")]
    EmptyRange,

    /// An [`Op::In`] comparison requires at least one value.
    #[error("in operator requires at least one value")]
    EmptyIn,

    /// An [`Op::Match`] comparison requires a nonempty pattern.
    #[error("match pattern cannot be empty")]
    EmptyPattern,

    /// An array equality or inequality comparison exceeds the maximum supported list length.
    #[error("list literal exceeds the maximum size of {max} for equality comparison")]
    ListTooLarge { max: usize },

    /// A wildcard pattern in an [`Op::Match`] comparison or in a metadata key name exceeds
    /// the maximum length.
    #[error("match pattern too long")]
    PatternTooLong,

    /// The pattern in an [`Op::Match`] comparison could not be converted to a valid regex.
    #[error("match pattern conversion to POSIX regex error: {0}")]
    MalformedPattern(String),
}

/// A scalar or array value used in filter operands.
#[derive(Debug, Clone, PartialEq, PartialOrd)]
pub enum Value {
    Integer(Integer),
    Float(Float),
    Text(Text),
    Boolean(bool),
    IntegerArray(Vec<Integer>),
    FloatArray(Vec<Float>),
    TextArray(Vec<Text>),
    BooleanArray(Vec<bool>),
}

impl From<&str> for Value {
    fn from(s: &str) -> Self {
        Value::Text(s.to_owned())
    }
}

impl From<String> for Value {
    fn from(s: String) -> Self {
        Value::Text(s)
    }
}

impl From<f64> for Value {
    fn from(n: f64) -> Self {
        Value::Float(n)
    }
}

impl From<i64> for Value {
    fn from(n: i64) -> Self {
        Value::Integer(n)
    }
}

impl From<Timestamp> for Value {
    fn from(n: Timestamp) -> Self {
        Value::Integer(n.into())
    }
}

/// A trait that indicates which combinations of [`Value`]s and [`Op`]s
/// are supported by an implementing type.
///
/// Each method corresponds to a capability check for a particular
/// operation. By default, all operations are unsupported (`false`).
/// Implementors should override the methods for the operations they
/// support.
///
/// These checks are performed at **runtime**.
pub trait IsSupportedOp {
    fn support_eq(&self) -> bool {
        false
    }
    fn support_ordering(&self) -> bool {
        false
    }
    fn support_in(&self) -> bool {
        false
    }
    fn support_match(&self) -> bool {
        false
    }
}

impl IsSupportedOp for Value {
    fn support_eq(&self) -> bool {
        true
    }

    fn support_ordering(&self) -> bool {
        match self {
            Self::Text(_) => true,
            Self::Boolean(_) => false,
            Self::Integer(_) => true,
            Self::Float(_) => true,
            Self::IntegerArray(_)
            | Self::FloatArray(_)
            | Self::TextArray(_)
            | Self::BooleanArray(_) => false,
        }
    }

    fn support_in(&self) -> bool {
        matches!(
            self,
            Self::Integer(_) | Self::Float(_) | Self::Text(_) | Self::Boolean(_)
        )
    }

    fn support_match(&self) -> bool {
        matches!(self, Self::Text(_))
    }
}

impl IsSupportedOp for bool {
    fn support_eq(&self) -> bool {
        true
    }

    fn support_in(&self) -> bool {
        true
    }
}

impl IsSupportedOp for i64 {
    fn support_eq(&self) -> bool {
        true
    }

    fn support_ordering(&self) -> bool {
        true
    }

    fn support_in(&self) -> bool {
        true
    }
}

impl IsSupportedOp for i32 {
    fn support_eq(&self) -> bool {
        true
    }

    fn support_ordering(&self) -> bool {
        true
    }

    fn support_in(&self) -> bool {
        true
    }
}

impl IsSupportedOp for types::Timestamp {
    fn support_eq(&self) -> bool {
        true
    }

    fn support_ordering(&self) -> bool {
        true
    }
}

impl IsSupportedOp for Text {
    fn support_eq(&self) -> bool {
        true
    }

    fn support_in(&self) -> bool {
        true
    }

    fn support_match(&self) -> bool {
        true
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Range<T> {
    pub min: T,
    pub max: T,
}

impl<T> Range<T>
where
    T: PartialOrd,
{
    pub fn try_new(min: T, max: T) -> Result<Self, OpError> {
        if min > max {
            return Err(OpError::EmptyRange);
        }
        Ok(Self { min, max })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum IndexSpecifier {
    /// Access the element at a specific position: `[0]`, `[42]`.
    At(usize),
    /// At least one element must satisfy the predicate: `[?]`.
    Any,
    /// Every element must satisfy the predicate: `[!]`.
    All,
}

impl std::fmt::Display for IndexSpecifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            IndexSpecifier::At(n) => write!(f, "[{n}]"),
            IndexSpecifier::Any => write!(f, "[?]"),
            IndexSpecifier::All => write!(f, "[!]"),
        }
    }
}

/// The position and specifier of the list field within an [`OntologyFieldPath`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ListAccess {
    /// Index into `OntologyFieldPath::segments` of the list field.
    pub segment_index: usize,
    pub specifier: IndexSpecifier,
}

/// The structured representation of an ontology field path after parsing.
///
/// At most one segment may carry a list specifier (`[?]`, `[!]`, `[N]`).
/// After the list field, only plain struct navigation is allowed.
///
/// Examples:
///
/// ```text
/// "x"                     segments: ["x"],                      list_access: None
/// "x[?]"                  segments: ["x"],                      list_access: Some { index: 0, Any }
/// "x[30]"                 segments: ["x"],                      list_access: Some { index: 0, At(30) }
/// "acceleration.x"        segments: ["acceleration","x"],       list_access: None
/// "acceleration.x[!]"     segments: ["acceleration","x"],       list_access: Some { index: 1, All }
/// "acceleration[?].x"     segments: ["acceleration","x"],       list_access: Some { index: 0, Any }
/// "robot.pose[?].acc.x"   segments: ["robot","pose","acc","x"], list_access: Some { index: 1, Any }
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct OntologyFieldPath {
    /// All field name segments in order, without specifiers.
    segments: Vec<String>,
    /// Which segment (if any) is the list field and its specifier.
    pub list_access: Option<ListAccess>,
}

impl OntologyFieldPath {
    /// Returns an iterator over all dot-path segment names in order.
    pub fn field_segments(&self) -> impl Iterator<Item = &str> {
        self.segments.iter().map(|s| s.as_str())
    }

    /// Returns the specifier of the list field, if any.
    pub fn specifier(&self) -> Option<&IndexSpecifier> {
        self.list_access.as_ref().map(|la| &la.specifier)
    }
}

impl std::fmt::Display for OntologyFieldPath {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (i, seg) in self.segments.iter().enumerate() {
            if i > 0 {
                write!(f, ".")?;
            }
            write!(f, "{seg}")?;
            if let Some(la) = &self.list_access
                && la.segment_index == i
            {
                write!(f, "{}", la.specifier)?;
            }
        }
        Ok(())
    }
}

/// Parses a single dot-path segment, splitting the field name from its optional
/// index specifier (e.g. "x[?]" -> name "x", specifier Any).
fn parse_segment(s: &str) -> Result<(String, Option<IndexSpecifier>), ()> {
    match s.find('[') {
        None => Ok((s.to_owned(), None)),
        Some(pos) => {
            let name = s[..pos].to_owned();
            let content = s[pos..]
                .strip_prefix('[')
                .and_then(|r| r.strip_suffix(']'))
                .ok_or(())?;
            let specifier = match content {
                "?" => IndexSpecifier::Any,
                "!" => IndexSpecifier::All,
                n => IndexSpecifier::At(n.parse::<usize>().map_err(|_| ())?),
            };
            Ok((name, Some(specifier)))
        }
    }
}

/// Returns true if `key` contains only ASCII alphanumerics and underscores.
fn valid_key(key: &str) -> bool {
    !key.is_empty() && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct OntologyField {
    tag: String,
    field_path: OntologyFieldPath,
}

impl OntologyField {
    pub fn try_new(v: String) -> Result<Self, super::Error> {
        let (ontology_tag, field_part) = v
            .split_once('.')
            .ok_or_else(|| super::Error::bad_field(v.clone()))?;
        if ontology_tag.is_empty() {
            return Err(super::Error::bad_field(v));
        }
        if !valid_key(ontology_tag) {
            return Err(super::Error::bad_field(v));
        }
        let tag = ontology_tag.to_owned();
        let raw_segments: Vec<&str> = field_part.split('.').collect();

        let mut segments = Vec::with_capacity(raw_segments.len());
        let mut list_access: Option<ListAccess> = None;

        for (i, segment) in raw_segments.iter().enumerate() {
            let (name, specifier) =
                parse_segment(segment).map_err(|_| super::Error::bad_field(v.clone()))?;
            if name.is_empty() || !valid_key(&name) {
                return Err(super::Error::bad_field(v));
            }

            if let Some(specifier) = specifier {
                if list_access.is_some() {
                    return Err(super::Error::bad_field(v));
                }
                list_access = Some(ListAccess {
                    segment_index: i,
                    specifier,
                });
            }
            segments.push(name);
        }

        Ok(Self {
            tag,
            field_path: OntologyFieldPath {
                segments,
                list_access,
            },
        })
    }

    pub fn ontology_tag(&self) -> &str {
        &self.tag
    }

    pub fn field_path(&self) -> &OntologyFieldPath {
        &self.field_path
    }

    pub fn field(&self) -> String {
        self.field_path.to_string()
    }

    pub fn value(&self) -> String {
        self.to_string()
    }

    pub fn field_str(&self) -> String {
        let mut parts = vec![self.tag.as_str()];
        parts.extend(self.field_path.field_segments());
        parts.join(".")
    }
}

impl std::fmt::Display for OntologyField {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}", self.tag, self.field_path)
    }
}

/// A single constraint.
/// A predicate is formed by binding a specific identifier (a field name or [`OntologyField`])
/// to an [`Op`]. It asserts a rule for that specific field (e.g., *"temperature > 25.0"*).
#[derive(Debug, Clone)]
pub struct OntologyPredicate<T>(OntologyField, Op<T>, Option<Aggregator>);

impl<T> OntologyPredicate<T> {
    pub fn ontology_field(&self) -> &OntologyField {
        &self.0
    }

    pub fn op(&self) -> &Op<T> {
        &self.1
    }

    pub fn aggregator(&self) -> &Option<Aggregator> {
        &self.2
    }

    pub fn into_parts(self) -> (OntologyField, Op<T>, Option<Aggregator>) {
        (self.0, self.1, self.2)
    }
}

impl<T> From<(OntologyField, Op<T>, Option<Aggregator>)> for OntologyPredicate<T> {
    fn from(value: (OntologyField, Op<T>, Option<Aggregator>)) -> Self {
        Self(value.0, value.1, value.2)
    }
}

/// A predicate group is defined as a series of ontology fields
/// with associated operations.
#[derive(Debug, Clone)]
pub struct OntologyPredicateGroup<T> {
    pub group: Vec<OntologyPredicate<T>>,
}

impl<T> OntologyPredicateGroup<T> {
    pub fn new(group: Vec<OntologyPredicate<T>>) -> Self {
        Self { group }
    }

    /// Splits the predicates into several groups, one per ontology tag.
    pub fn split_by_ontology_tag(self) -> Vec<OntologyPredicateGroup<T>> {
        let mut map: HashMap<String, OntologyPredicateGroup<T>> = HashMap::new();
        for predicate in self.group {
            let tag = predicate.ontology_field().ontology_tag();
            match map.entry(tag.to_owned()) {
                Entry::Vacant(vacant) => {
                    vacant.insert(Self::new(vec![predicate]));
                }
                Entry::Occupied(mut occupied) => {
                    occupied.get_mut().group.push(predicate);
                }
            }
        }

        map.into_values().collect()
    }

    /// Splits the group in two: the predicates with an aggregator and the plain ones.
    pub fn split_by_aggregator(self) -> (OntologyPredicateGroup<T>, OntologyPredicateGroup<T>) {
        let (aggregated, plain) = self
            .group
            .into_iter()
            .partition(|predicate| predicate.aggregator().is_some());
        (Self::new(aggregated), Self::new(plain))
    }
}

impl<T> Default for OntologyPredicateGroup<T> {
    fn default() -> Self {
        Self { group: Vec::new() }
    }
}

impl<T> IntoIterator for OntologyPredicateGroup<T> {
    type Item = OntologyPredicate<T>;
    type IntoIter = std::vec::IntoIter<OntologyPredicate<T>>;

    fn into_iter(self) -> Self::IntoIter {
        self.group.into_iter()
    }
}

/// A container for dynamic user-defined predicates mapping to ontology data models.
#[derive(Debug, Clone)]
pub struct OntologyFilter {
    ontology: Vec<OntologyPredicate<Value>>,
}

impl OntologyFilter {
    /// Creates a filter containing the given ontology predicates.
    pub fn new(v: Vec<OntologyPredicate<Value>>) -> Self {
        Self { ontology: v }
    }

    /// Creates a filter without ontology predicates.
    pub fn empty() -> Self {
        Self {
            ontology: Vec::new(),
        }
    }

    /// Returns an iterator over the ontology tags.
    pub fn ontology_tags(&self) -> impl Iterator<Item = &str> + '_ {
        self.ontology
            .iter()
            .map(|e| e.ontology_field().ontology_tag())
    }

    /// Returns the predicates as a single group.
    pub fn into_ontology_predicate_group(self) -> OntologyPredicateGroup<Value> {
        OntologyPredicateGroup::new(self.ontology)
    }

    pub fn len(&self) -> usize {
        self.ontology.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ontology.is_empty()
    }
}

/// Represents the logical operator to apply to a field for filtering.
#[derive(Debug, Clone, PartialEq)]
pub enum Op<T> {
    /// Equal.
    Eq(T),
    /// Not equal.
    Neq(T),
    /// Less than or equal.
    Leq(T),
    /// Greater than or equal.
    Geq(T),
    /// Less than.
    Lt(T),
    /// Greater than.
    Gt(T),
    /// Exists.
    Ex,
    /// Not exists.
    Nex,
    /// In between a two value range [a, b] with a <= b.
    Between(Range<T>),
    /// Found in a set.
    In(Vec<T>),
    /// Matches a certain expression.
    Match(T),
    /// Outside a two value range [a, b], the strict complement of `Between`:
    /// v < a or v > b, with a <= b.
    Outside(Range<T>),
}

impl<T> Op<T> {
    /// The representative operand of the operation, the one whose type the field is
    /// compared with: the lower bound of a range, the first item of `In`.
    /// `None` for `Ex` and `Nex` (no operand) and for an empty `In`.
    pub fn operand(&self) -> Option<&T> {
        match self {
            Self::Eq(v)
            | Self::Neq(v)
            | Self::Lt(v)
            | Self::Leq(v)
            | Self::Gt(v)
            | Self::Geq(v)
            | Self::Match(v) => Some(v),
            Self::Between(r) | Self::Outside(r) => Some(&r.min),
            Self::In(items) => items.first(),
            Self::Ex | Self::Nex => None,
        }
    }
}

impl<T> Op<T>
where
    T: IsSupportedOp,
{
    pub fn is_supported_op(&self) -> bool {
        match self {
            Self::Eq(v) => v.support_eq(),
            Op::Neq(v) => v.support_eq(),
            Op::Leq(v) => v.support_ordering(),
            Op::Geq(v) => v.support_ordering(),
            Op::Lt(v) => v.support_ordering(),
            Op::Gt(v) => v.support_ordering(),
            Op::Ex => true,
            Op::Nex => true,
            Op::Between(range) => range.min.support_ordering(),
            Op::Outside(range) => range.min.support_ordering(),
            // (cabba) TODO: check if there is a way to access these methods
            // directly from T
            Op::In(items) => !items.is_empty() && items[0].support_in(),
            Op::Match(v) => v.support_match(),
        }
    }
}

/// The root object representing a complete search query.
///
/// A query allows filtering across three distinct domains:
/// 1. The sequence, as [`SequenceFilter`]
/// 2. The topic, as [`TopicFilter`]
/// 3. The data catalog, represented as [`OntologyFilter`]
///
/// All fields are optional; [`None`] implies no filtering for that domain.
#[derive(Debug, Clone, Default)]
pub struct Filter {
    pub sequence: Option<SequenceFilter>,
    pub topic: Option<TopicFilter>,
    pub ontology: Option<OntologyFilter>,
}

impl Filter {
    /// Returns true if no domain filter is present.
    pub fn is_empty(&self) -> bool {
        self.sequence.is_none() && self.topic.is_none() && self.ontology.is_none()
    }

    pub fn into_parts(
        self,
    ) -> (
        Option<SequenceFilter>,
        Option<TopicFilter>,
        Option<OntologyFilter>,
    ) {
        (self.sequence, self.topic, self.ontology)
    }
}

#[derive(Debug, Clone)]
pub struct SequenceFilter {
    pub name: Option<Op<Text>>,
    pub created_at: Option<Op<Timestamp>>,
    pub user_metadata: HashMap<String, Op<Value>>,
}

impl SequenceFilter {
    pub fn is_empty(&self) -> bool {
        self.name.is_none() && self.created_at.is_none() && self.user_metadata.is_empty()
    }
}

#[derive(Debug, Clone, Default)]
pub struct TopicFilter {
    pub name: Option<Op<Text>>,
    pub created_at: Option<Op<Timestamp>>,
    pub ontology_tag: Option<Op<Text>>,
    pub serialization_format: Option<Op<Text>>,
    pub user_metadata: HashMap<String, Op<Value>>,
}

impl TopicFilter {
    pub fn is_empty(&self) -> bool {
        self.name.is_none()
            && self.created_at.is_none()
            && self.user_metadata.is_empty()
            && self.ontology_tag.is_none()
            && self.serialization_format.is_none()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ontology_field() {
        let oc = OntologyField::try_new("image.info.height".into()).expect("");

        assert_eq!(oc.field(), "info.height");
        assert_eq!(oc.ontology_tag(), "image");
        assert_eq!(oc.value(), "image.info.height");
    }

    #[test]
    fn ontology_field_without_dot_is_error() {
        assert!(OntologyField::try_new("imu".into()).is_err());
        assert!(OntologyField::try_new(String::new()).is_err());
    }

    #[test]
    fn ontology_field_with_empty_parts_is_error() {
        for bad in [".x", "imu.", "imu..x", "imu.acc.", "imu.[?]", "imu.acc.[0]"] {
            assert!(
                OntologyField::try_new(bad.into()).is_err(),
                "`{bad}` should be rejected"
            );
        }
    }

    #[test]
    fn ontology_field_accepts_valid_keys() {
        for good in [
            "image.info.height",
            "imu.acceleration.x",
            "tag.value",
            "image.width[0]",
            "image.info[?]",
            "image.data[!]",
            "_tag._field",
            "1tag.x",
            "tag.1field",
        ] {
            assert!(
                OntologyField::try_new(good.into()).is_ok(),
                "`{good}` should be accepted"
            );
        }
    }

    #[test]
    fn ontology_field_rejects_sql_metacharacters() {
        for bad in [
            "t.x' OR 1=1 OR 'true",
            "t.x'",
            "t.x;",
            "t.x--",
            "t.x y",
            "t.x\"y",
            "t.x\\y",
            "t.x[0]'",
            "t.x[0] OR 1=1",
            "t.x.y'",
            "ta g.x",
            "tag.field-name",
            "tag.field name",
            "t.x/*",
            "t.x*/",
        ] {
            assert!(
                OntologyField::try_new(bad.into()).is_err(),
                "`{bad}` should be rejected"
            );
        }
    }

    #[test]
    fn predicate_grp_split() {
        let grp = OntologyPredicateGroup {
            group: vec![
                (
                    OntologyField::try_new("image.width".into()).unwrap(),
                    Op::Eq(Value::Integer(1200)),
                    Some(Aggregator::Max),
                )
                    .into(),
                (
                    OntologyField::try_new("image.height".into()).unwrap(),
                    Op::Eq(Value::Integer(800)),
                    Some(Aggregator::Max),
                )
                    .into(),
                (
                    OntologyField::try_new("imu.acceleration.x".into()).unwrap(),
                    Op::Geq(Value::Float(8.0)),
                    Some(Aggregator::Max),
                )
                    .into(),
                (
                    OntologyField::try_new("imu.angular_velocity.x".into()).unwrap(),
                    Op::Leq(Value::Float(3.0)),
                    Some(Aggregator::Max),
                )
                    .into(),
            ],
        };

        let splits = grp.split_by_ontology_tag();
        assert_eq!(splits.len(), 2);

        for split in splits {
            assert_eq!(split.group.len(), 2);

            let ontology_tag = split.group[0].ontology_field().ontology_tag();
            assert!(ontology_tag == "image" || ontology_tag == "imu");
        }
    }

    #[test]
    fn list_access_preserves_the_path_and_selects_the_right_segment() {
        let nested = "robot.arm.joints.angle";
        for (input, plain, segment_index, specifier) in [
            (
                "robot.arm.joints[0].angle",
                nested,
                1,
                IndexSpecifier::At(0),
            ),
            ("robot.arm.joints[?].angle", nested, 1, IndexSpecifier::Any),
            ("robot.arm.joints[!].angle", nested, 1, IndexSpecifier::All),
            ("imu.x[!]", "imu.x", 0, IndexSpecifier::All),
            (
                "robot.joints[42].angle",
                "robot.joints.angle",
                0,
                IndexSpecifier::At(42),
            ),
        ] {
            let field = OntologyField::try_new(input.into()).unwrap();
            assert_eq!(field.to_string(), input);
            assert_eq!(field.field_str(), plain);
            assert_eq!(
                field.field_path().list_access,
                Some(ListAccess {
                    segment_index,
                    specifier
                })
            );
        }
    }

    #[test]
    fn invalid_list_access_reports_the_original_field() {
        for path in [
            "robot.arms[?].joints[0].angle",
            "imu.x[]",
            "imu.x[-1]",
            "imu.x[18446744073709551616]",
            "imu.x[0",
            "imu.x[0][1]",
            "imu.x[0]y",
            "imu.x[a]",
        ] {
            assert!(
                matches!(
                    OntologyField::try_new(path.into()),
                    Err(crate::Error::BadField { field, .. }) if field == path
                ),
                "{path}"
            );
        }
    }

    #[test]
    fn split_by_aggregator_separates_otherwise_identical_predicates() {
        let field = OntologyField::try_new("imu.acceleration.x".into()).unwrap();
        let ops = [Op::Gt(Value::Integer(5)), Op::Lt(Value::Integer(10))];
        let plain = ops.clone().map(|op| (field.clone(), op, None));
        let aggregate = ops.map(|op| (field.clone(), op, Some(Aggregator::Max)));
        let parts = |group: OntologyPredicateGroup<Value>| {
            group
                .into_iter()
                .map(OntologyPredicate::into_parts)
                .collect::<Vec<_>>()
        };
        for (first, second) in [(&plain, &aggregate), (&aggregate, &plain)] {
            let predicates = first
                .iter()
                .zip(second)
                .flat_map(|(a, b)| [a.clone().into(), b.clone().into()])
                .collect();
            let (aggregate_group, plain_group) =
                OntologyPredicateGroup::new(predicates).split_by_aggregator();
            assert_eq!(parts(aggregate_group), aggregate);
            assert_eq!(parts(plain_group), plain);
        }
    }

    #[test]
    fn ranges_accept_ordered_and_equal_bounds_but_reject_reversed_bounds() {
        for (min, max) in [(1, 2), (2, 2)] {
            assert_eq!(Range::try_new(min, max).unwrap(), Range { min, max });
        }
        assert!(matches!(Range::try_new(2, 1), Err(OpError::EmptyRange)));
    }

    #[test]
    fn operand_returns_the_representative_value_when_present() {
        let range = Range::try_new(1, 2).unwrap();
        for (op, expected) in [
            (Op::Between(range.clone()), Some(1)),
            (Op::Outside(range), Some(1)),
            (Op::In(vec![2, 3]), Some(2)),
            (Op::In(vec![]), None),
            (Op::Eq(4), Some(4)),
            (Op::Ex, None),
            (Op::Nex, None),
        ] {
            assert_eq!(op.operand(), expected.as_ref(), "{op:?}");
        }
    }

    #[test]
    fn supported_operations_depend_on_the_operand_type() {
        let flags = Range::try_new(Value::Boolean(false), Value::Boolean(true)).unwrap();
        for (op, supported) in [
            (Op::Eq(Value::IntegerArray(vec![1])), true),
            (Op::Neq(Value::Boolean(false)), true),
            (Op::Lt(Value::Boolean(true)), false),
            (Op::Geq(Value::FloatArray(vec![1.0])), false),
            (Op::Gt(Value::Integer(1)), true),
            (Op::Leq(Value::from("a")), true),
            (Op::Match(Value::Integer(1)), false),
            (Op::Match(Value::from("a*")), true),
            (Op::Between(flags.clone()), false),
            (Op::Outside(flags), false),
            (Op::Ex, true),
            (Op::Nex, true),
        ] {
            assert_eq!(op.is_supported_op(), supported, "{op:?}");
        }
        assert!(!Op::In(vec![Timestamp::default()]).is_supported_op());
        assert!(!Op::Lt(Text::from("a")).is_supported_op());
    }

    #[test]
    fn membership_supports_nonempty_scalar_lists() {
        for (values, supported) in [
            (vec![], false),
            (vec![Value::Boolean(false)], true),
            (vec![Value::Integer(1), Value::Integer(2)], true),
            (vec![Value::IntegerArray(vec![1])], false),
        ] {
            let op = Op::In(values);
            assert_eq!(op.is_supported_op(), supported, "{op:?}");
        }
    }

    #[test]
    fn scalar_types_support_their_defined_operations() {
        struct Unsupported;
        impl IsSupportedOp for Unsupported {}

        fn capabilities(value: impl IsSupportedOp) -> [bool; 4] {
            [
                value.support_eq(),
                value.support_ordering(),
                value.support_in(),
                value.support_match(),
            ]
        }

        for (name, actual, expected) in [
            ("default", capabilities(Unsupported), [false; 4]),
            ("bool", capabilities(false), [true, false, true, false]),
            ("integer", capabilities(1_i64), [true, true, true, false]),
            (
                "timestamp",
                capabilities(Timestamp::default()),
                [true, true, false, false],
            ),
            (
                "text",
                capabilities(Text::from("a")),
                [true, false, true, true],
            ),
        ] {
            assert_eq!(actual, expected, "{name}");
        }
    }

    #[test]
    fn ontology_filter_length_matches_its_predicates() {
        let empty = OntologyFilter::empty();
        assert!(empty.is_empty());
        assert_eq!(empty.len(), 0);

        let predicates = [
            (
                OntologyField::try_new("imu.x".into()).unwrap(),
                Op::Eq(Value::Integer(1)),
                None,
            )
                .into(),
            (
                OntologyField::try_new("imu.y".into()).unwrap(),
                Op::Eq(Value::Integer(2)),
                None,
            )
                .into(),
        ];
        for count in 0..=predicates.len() {
            let filter = OntologyFilter::new(predicates[..count].to_vec());
            assert_eq!(filter.len(), count);
            assert_eq!(filter.is_empty(), count == 0);
        }
    }

    #[test]
    fn filter_is_empty_only_when_all_domains_are_absent() {
        assert!(Filter::default().is_empty());

        let sequence = SequenceFilter {
            name: None,
            created_at: None,
            user_metadata: HashMap::new(),
        };
        let topic = TopicFilter::default();
        let ontology = OntologyFilter::empty();

        for filter in [
            Filter {
                sequence: Some(sequence),
                ..Filter::default()
            },
            Filter {
                topic: Some(topic),
                ..Filter::default()
            },
            Filter {
                ontology: Some(ontology),
                ..Filter::default()
            },
        ] {
            assert!(!filter.is_empty(), "{filter:?}");
        }
    }

    #[test]
    fn sequence_filter_is_empty_only_without_conditions() {
        let empty = SequenceFilter {
            name: None,
            created_at: None,
            user_metadata: HashMap::new(),
        };
        assert!(empty.is_empty());

        for filter in [
            SequenceFilter {
                name: Some(Op::Eq("sequence".into())),
                ..empty.clone()
            },
            SequenceFilter {
                created_at: Some(Op::Eq(Timestamp::default())),
                ..empty.clone()
            },
            SequenceFilter {
                user_metadata: HashMap::from([("key".into(), Op::Eq(Value::Integer(1)))]),
                ..empty
            },
        ] {
            assert!(!filter.is_empty(), "{filter:?}");
        }
    }

    #[test]
    fn topic_filter_is_empty_only_without_conditions() {
        assert!(TopicFilter::default().is_empty());

        for filter in [
            TopicFilter {
                name: Some(Op::Eq("topic".into())),
                ..TopicFilter::default()
            },
            TopicFilter {
                created_at: Some(Op::Eq(Timestamp::default())),
                ..TopicFilter::default()
            },
            TopicFilter {
                ontology_tag: Some(Op::Eq("imu".into())),
                ..TopicFilter::default()
            },
            TopicFilter {
                serialization_format: Some(Op::Eq("default".into())),
                ..TopicFilter::default()
            },
            TopicFilter {
                user_metadata: HashMap::from([("key".into(), Op::Eq(Value::Integer(1)))]),
                ..TopicFilter::default()
            },
        ] {
            assert!(!filter.is_empty(), "{filter:?}");
        }
    }
}
