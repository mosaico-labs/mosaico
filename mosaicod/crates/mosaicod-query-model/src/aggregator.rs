use crate::{OntologyField, Op, Value};

#[derive(Debug, thiserror::Error)]
pub enum AggregatorError {
    /// Unsupported aggregator.
    #[error("unsupported aggregator")]
    UnsupportedAggregator,

    /// Unsupported operation.
    #[error("unsupported operation for the given aggregator")]
    UnsupportedOperation,

    /// The aggregator can not be applied to a list field.
    #[error("unsupported aggregator on list fields")]
    UnsupportedListField,

    /// The aggregator can not be computed on the field value type.
    #[error("unsupported value type for the given aggregator")]
    UnsupportedValueType,

    /// The predicate has no aggregator.
    #[error("missing aggregator")]
    MissingAggregator,

    /// The predicate has an aggregator where only plain predicates are allowed.
    #[error("unexpected aggregator")]
    UnexpectedAggregator,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Aggregator {
    Max,
    Min,
    CountValid,
    Range,
    First,
    Last,
    Std,
    Mean,
    Var,
    Rate,
    P50,
    P90,
    P99,
    Count,
}

impl Aggregator {
    /// Returns true if the operand of the aggregator must be numeric whatever the field
    /// type is (e.g. the count or the mean), false if it can be either numeric or text,
    /// following the field type (e.g. the maximum).
    pub fn requires_numeric_operand(&self) -> bool {
        matches!(
            self,
            Self::CountValid
                | Self::Count
                | Self::Range
                | Self::Std
                | Self::Mean
                | Self::Var
                | Self::Rate
                | Self::P50
                | Self::P90
                | Self::P99
        )
    }

    /// Returns true if the aggregator can be computed on a list field, whose stats
    /// are computed on the elements of the lists (e.g. the maximum element), while
    /// the count and the rate are computed on the rows.
    pub fn supports_list_field(&self) -> bool {
        matches!(
            self,
            Self::Max | Self::Min | Self::Range | Self::Count | Self::Rate
        )
    }

    pub fn is_supported_aggregator<T>(&self, op: &Op<T>) -> bool {
        match self {
            Self::Max | Self::Min | Self::First | Self::Last => matches!(
                op,
                Op::Eq(_)
                    | Op::Neq(_)
                    | Op::Lt(_)
                    | Op::Leq(_)
                    | Op::Gt(_)
                    | Op::Geq(_)
                    | Op::In(_)
                    | Op::Between(_)
                    | Op::Outside(_)
                    | Op::Match(_)
            ),
            Self::Range | Self::Std | Self::Var => matches!(
                op,
                Op::Eq(_)
                    | Op::Neq(_)
                    | Op::Lt(_)
                    | Op::Leq(_)
                    | Op::Gt(_)
                    | Op::Geq(_)
                    | Op::In(_)
                    | Op::Between(_)
                    | Op::Outside(_)
            ),
            Self::CountValid
            | Self::Count
            | Self::Mean
            | Self::Rate
            | Self::P50
            | Self::P90
            | Self::P99 => matches!(
                op,
                Op::Eq(_)
                    | Op::Neq(_)
                    | Op::Lt(_)
                    | Op::Leq(_)
                    | Op::Gt(_)
                    | Op::Geq(_)
                    | Op::In(_)
                    | Op::Between(_)
                    | Op::Outside(_)
            ),
        }
    }

    /// Returns true if the type of the representative operand ([`Op::operand`]) is supported
    /// by this aggregator. Returns false if the operation has no operand.
    pub fn is_supported_value(&self, op: &Op<Value>) -> bool {
        match op.operand() {
            // An aggregate produces a scalar value, so array operands are unsupported.
            Some(
                Value::IntegerArray(_)
                | Value::FloatArray(_)
                | Value::TextArray(_)
                | Value::BooleanArray(_),
            ) => false,
            // Only the aggregators selecting one of the samples are defined on text
            Some(Value::Text(_)) => {
                matches!(self, Self::Max | Self::Min | Self::First | Self::Last)
            }
            Some(Value::Boolean(_)) => false,
            Some(Value::Integer(_) | Value::Float(_)) => true,
            None => false,
        }
    }

    /// Checks whether the field path and the operation are compatible with this aggregator.
    ///
    /// # Errors
    ///
    /// Returns [`AggregatorError::UnsupportedOperation`] for an unsupported operation.
    /// For a supported operation, returns [`AggregatorError::UnsupportedValueType`] if its
    /// representative operand ([`Op::operand`]) is absent or has an unsupported type.
    /// If both checks pass, returns [`AggregatorError::UnsupportedListField`] when the field
    /// path has an index specifier.
    pub fn validate(&self, field: &OntologyField, op: &Op<Value>) -> Result<(), AggregatorError> {
        if !self.is_supported_aggregator(op) {
            return Err(AggregatorError::UnsupportedOperation);
        }
        if !self.is_supported_value(op) {
            return Err(AggregatorError::UnsupportedValueType);
        }
        if field.field_path().specifier().is_some() {
            return Err(AggregatorError::UnsupportedListField);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_sample_selectors_accept_text_patterns() {
        let field = OntologyField::try_new("image.encoding".into()).unwrap();
        let pattern = Op::Match(Value::Text("rgb*".into()));
        for aggregator in [
            Aggregator::First,
            Aggregator::Last,
            Aggregator::Max,
            Aggregator::Min,
        ] {
            aggregator
                .validate(&field, &pattern)
                .unwrap_or_else(|error| panic!("{aggregator:?} rejected the pattern with {error}"));
        }
        for aggregator in [
            Aggregator::Mean,
            Aggregator::Range,
            Aggregator::Std,
            Aggregator::Var,
        ] {
            assert!(
                matches!(
                    aggregator.validate(&field, &pattern),
                    Err(AggregatorError::UnsupportedOperation)
                ),
                "{aggregator:?}"
            );
        }
    }

    #[test]
    fn existence_checks_are_unsupported_aggregate_operations() {
        let field = OntologyField::try_new("imu.x".into()).unwrap();
        for op in [Op::Ex, Op::Nex] {
            assert!(
                matches!(
                    Aggregator::Max.validate(&field, &op),
                    Err(AggregatorError::UnsupportedOperation)
                ),
                "{op:?}"
            );
        }
    }

    #[test]
    fn mean_accepts_only_numeric_operands() {
        let field = OntologyField::try_new("imu.x".into()).unwrap();
        Aggregator::Mean
            .validate(&field, &Op::Gt(Value::Float(1.5)))
            .unwrap();
        assert!(matches!(
            Aggregator::Mean.validate(&field, &Op::Eq(Value::Text("rgb".into()))),
            Err(AggregatorError::UnsupportedValueType)
        ));
    }

    #[test]
    fn max_rejects_non_comparable_or_missing_operands() {
        let field = OntologyField::try_new("imu.x".into()).unwrap();
        for op in [
            Op::Eq(Value::IntegerArray(vec![1])),
            Op::Eq(Value::Boolean(true)),
            Op::In(vec![]),
        ] {
            assert!(
                matches!(
                    Aggregator::Max.validate(&field, &op),
                    Err(AggregatorError::UnsupportedValueType)
                ),
                "{op:?}"
            );
        }
    }

    #[test]
    fn aggregator_operand_and_list_requirements() {
        for (aggregator, numeric, lists) in [
            (Aggregator::Max, false, true),
            (Aggregator::Min, false, true),
            (Aggregator::First, false, false),
            (Aggregator::Last, false, false),
            (Aggregator::Count, true, true),
            (Aggregator::Rate, true, true),
            (Aggregator::Range, true, true),
            (Aggregator::CountValid, true, false),
            (Aggregator::Mean, true, false),
            (Aggregator::Std, true, false),
            (Aggregator::Var, true, false),
            (Aggregator::P50, true, false),
            (Aggregator::P90, true, false),
            (Aggregator::P99, true, false),
        ] {
            assert_eq!(
                aggregator.requires_numeric_operand(),
                numeric,
                "{aggregator:?}"
            );
            assert_eq!(aggregator.supports_list_field(), lists, "{aggregator:?}");
        }
    }

    #[test]
    fn aggregates_reject_list_specifiers() {
        for path in [
            "robot.joints[0].angle",
            "robot.joints[?].angle",
            "robot.joints[!].angle",
        ] {
            let field = OntologyField::try_new(path.into()).unwrap();
            assert!(
                matches!(
                    Aggregator::Max.validate(&field, &Op::Gt(Value::Integer(5))),
                    Err(AggregatorError::UnsupportedListField)
                ),
                "{path}"
            );
        }
    }
}
