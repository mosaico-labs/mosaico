use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

use arrow::array::{
    ArrayRef, AsArray, FixedSizeListArray, LargeListArray, ListArray, RecordBatch, StructArray,
};
use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use mosaicod_core::{self as core, constants, types};

#[derive(thiserror::Error, Debug)]
pub enum SchemaError {
    /// Returned when the required `timestamp` field is missing in the provided schema.
    #[error("missing timestamp field in schema")]
    MissingTimestampInSchema,
    #[error("wrong timestamp field type, expected int64")]
    WrongTimestampType,
    /// Returned when the `timestamp` field is nullable: every sample needs a timestamp.
    #[error("nullable timestamp field, expected non-nullable")]
    NullableTimestamp,
    /// Returned when two sibling fields share a name.
    #[error("duplicate field `{0}`")]
    DuplicateField(String),
    /// Returned when a field name doesn't match `[A-Za-z0-9_]+`.
    #[error("invalid field name `{0}`, expected `[A-Za-z0-9_]+`")]
    InvalidFieldName(String),
}

impl core::error::PublicError for SchemaError {
    fn error(&self) -> core::Error {
        core::Error::unsupported_schema(self.to_string())
    }
}

#[derive(Debug)]
pub struct Error(Box<dyn std::error::Error + Send + Sync>);

impl From<arrow::error::ArrowError> for Error {
    fn from(value: arrow::error::ArrowError) -> Self {
        Error(Box::new(value))
    }
}

impl From<parquet::errors::ParquetError> for Error {
    fn from(value: parquet::errors::ParquetError) -> Self {
        Error(Box::new(value))
    }
}

impl core::error::PublicError for Error {
    fn error(&self) -> mosaicod_core::Error {
        core::Error::internal(None)
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "arrow extension error: {}", self.0)
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.0.as_ref())
    }
}

/// Validates that the provided Arrow schema meets certain structural requirements.
///
/// This function performs a series of validation checks on an [`arrow::datatypes::SchemaRef`]
/// to ensure it conforms to the platform conventions.
///
/// # Errors
///
/// Returns the first [`SchemaError`] found if the schema structural requirements are not met.
pub fn check_schema(schema: &SchemaRef) -> Result<(), SchemaError> {
    let rules = [
        timestamp_shape_rule,
        no_duplicates_rule,
        valid_field_names_rule,
    ];
    rules.iter().try_for_each(|rule| rule(schema))
}

fn timestamp_shape_rule(schema: &SchemaRef) -> Result<(), SchemaError> {
    let field = schema.field_with_name(constants::ARROW_SCHEMA_COLUMN_NAME_INDEX_TIMESTAMP);
    let Ok(field) = field else {
        return Err(SchemaError::MissingTimestampInSchema);
    };
    if DataType::Int64 != *field.data_type() {
        return Err(SchemaError::WrongTimestampType);
    }
    if field.is_nullable() {
        return Err(SchemaError::NullableTimestamp);
    }
    Ok(())
}

fn no_duplicates_rule(schema: &SchemaRef) -> Result<(), SchemaError> {
    check_unique_names(schema.fields(), "")
}

/// Checks that sibling names are unique, recursing into structs (also inside lists).
/// `parent` is the path of `fields`, used to report duplicates (e.g. `pose.x`).
fn check_unique_names(fields: &Fields, parent: &str) -> Result<(), SchemaError> {
    let mut seen = HashSet::with_capacity(fields.len());
    for field in fields {
        let path = if parent.is_empty() {
            field.name().clone()
        } else {
            format!("{parent}.{}", field.name())
        };
        if !seen.insert(field.name()) {
            return Err(SchemaError::DuplicateField(path));
        }
        let mut data_type = field.data_type();
        while let DataType::List(inner)
        | DataType::LargeList(inner)
        | DataType::ListView(inner)
        | DataType::LargeListView(inner)
        | DataType::FixedSizeList(inner, _) = data_type
        {
            data_type = inner.data_type();
        }
        if let DataType::Struct(children) = data_type {
            check_unique_names(children, &path)?;
        }
    }
    Ok(())
}

/// Field names are query path segments, so they're limited to `[A-Za-z0-9_]+`.
fn valid_field_names_rule(schema: &SchemaRef) -> Result<(), SchemaError> {
    if let Some(field) = schema
        .flattened_fields()
        .into_iter()
        .find(|f| !is_valid_field_name(f.name()))
    {
        return Err(SchemaError::InvalidFieldName(field.name().clone()));
    }
    Ok(())
}

fn is_valid_field_name(name: &str) -> bool {
    !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// Return a arrow empty schema.
pub fn empty_schema_ref() -> Arc<Schema> {
    Arc::new(Schema::empty())
}

/// Checks if the given Arrow [`DataType`] is considered numeric.
#[must_use]
pub fn is_numeric(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Boolean,
    )
}

/// Checks if the given Arrow [`DataType`] is considered text.
#[must_use]
pub fn is_textual(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Time32(_)
            | DataType::Time64(_)
    )
}

/// Converts an arrow [`Array`](arrow::array::Array) to a text type array (Utf8).
pub fn cast_array_to_textual(array: &ArrayRef) -> Result<ArrayRef, Error> {
    if is_textual(array.data_type()) {
        Ok(arrow_cast::cast(
            array.as_ref(),
            &arrow_schema::DataType::Utf8,
        )?)
    } else {
        Err(arrow::error::ArrowError::CastError(
            "unable to cast arrow array to textual type".to_owned(),
        ))?
    }
}

/// Converts an arrow [`Array`](arrow::array::Array) to a numeric type array (f64).
pub fn cast_array_to_numeric(array: &ArrayRef) -> Result<ArrayRef, Error> {
    if is_numeric(array.data_type()) {
        Ok(arrow_cast::cast(
            array.as_ref(),
            &arrow_schema::DataType::Float64,
        )?)
    } else {
        Err(arrow::error::ArrowError::CastError(
            "unable to cast arrow array to numeric type".to_owned(),
        ))?
    }
}

/// Retrieves a nested array from a [`RecordBatch`] based on a flattened field name.
///
/// For example, given a flattened field name like "user.address.street",
/// this function will traverse the nested structure in the [`RecordBatch`] to
/// retrieve the corresponding [`ArrayRef`].
pub fn array_from_flat_field_name(
    flattened_field_name: &str,
    batch: &RecordBatch,
) -> Result<ArrayRef, Error> {
    let subfields: Vec<&str> = flattened_field_name.split('.').collect();
    if subfields.is_empty() {
        Err(arrow::error::ArrowError::InvalidArgumentError(
            "empty field not supported".to_owned(),
        ))?;
    }

    let top_level_name = subfields[0];
    let mut current_array: ArrayRef =
        Arc::clone(batch.column_by_name(top_level_name).ok_or_else(|| {
            arrow::error::ArrowError::SchemaError(format!(
                "can't find top level field `{0}`",
                top_level_name
            ))
        })?);

    // Iterate and traverse the remaining nested path components
    //
    // *Note*: only structs fields are supported
    for subfield in &subfields[1..] {
        // If the current array is a list, flatten it to reach the inner struct values.
        if let Some(inner) = list_child_values_from_array(&current_array) {
            current_array = inner;
        }

        let struct_array = current_array
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                arrow::error::ArrowError::SchemaError(format!(
                    "can't downcast to struct subfield `{0}` for top level field `{1}`",
                    subfield, top_level_name
                ))
            })?;

        // The fields of a null struct can hold any value: `flatten` makes them null as well
        let (fields, columns) = struct_array.flatten();
        let (pos, _) = fields.find(subfield).ok_or_else(|| {
            arrow::error::ArrowError::SchemaError(format!(
                "can't find subfield `{0}` for top level field `{1}`",
                subfield, top_level_name
            ))
        })?;
        current_array = Arc::clone(&columns[pos]);
    }

    Ok(current_array)
}

pub struct SchemaFlattenerIter {
    // A queue to hold fields, their current name prefix and whether they are inside
    // a list of structs.
    field_queue: VecDeque<(String, FieldRef, bool)>,
}

impl SchemaFlattenerIter {
    fn new(schema: &SchemaRef) -> Self {
        let mut queue = VecDeque::new();

        // Traverse the schema to build a queue of fields
        for field in schema.fields() {
            queue.push_back((String::new(), field.clone(), false));
        }

        SchemaFlattenerIter { field_queue: queue }
    }
}

impl Iterator for SchemaFlattenerIter {
    type Item = (String, (FieldRef, bool));

    fn next(&mut self) -> Option<Self::Item> {
        // Continue looping until the queue is empty OR we find a simple field
        while let Some((prefix, field, in_list)) = self.field_queue.pop_front() {
            let current_name = if prefix.is_empty() {
                field.name().clone()
            } else {
                format!("{}.{}", prefix, field.name())
            };

            match field.data_type() {
                // 1) Struct - Encountered a nested type.
                DataType::Struct(children) => {
                    // Push children onto the front of the queue (DFS-like processing).
                    // We reverse the children before pushing to maintain order when popping from the front.
                    for child_field in children.iter().rev() {
                        self.field_queue.push_front((
                            current_name.clone(),
                            child_field.clone(),
                            in_list,
                        ));
                    }
                    // Skip the struct itself and continue to process its children.
                }
                // 2) List<Struct<...>> - recurse into the struct's children, which hold a list
                //    of values per sample. List<primitive> is yielded as a leaf.
                DataType::List(inner)
                | DataType::LargeList(inner)
                | DataType::FixedSizeList(inner, _) => {
                    let DataType::Struct(children) = inner.data_type() else {
                        return Some((current_name, (field, in_list)));
                    };
                    for child_field in children.iter().rev() {
                        self.field_queue.push_front((
                            current_name.clone(),
                            child_field.clone(),
                            true,
                        ));
                    }
                }
                // 3) Primitive/Leaf Type - This is a field we want to yield.
                _ => {
                    return Some((current_name, (field, in_list)));
                }
            }
        }

        // The queue is empty, so iteration is complete.
        None
    }
}

/// A trait defining an interface for creating a flattened or "squashed" iterator
/// over a nested data structure.
///
/// This trait is used to recursively traverse a hierarchy and yield entries where
/// the entire path to the leaf value is compressed into a single string key.
pub trait SquashedIterator {
    /// The type of the raw value found at the leaf nodes of the nested structure.
    ///
    /// Implementers should define this as the final data type (e.g., `i32`, `String`, or a custom struct).
    type Value;

    /// The concrete iterator type that yields the squashed entries.
    ///
    /// **Crucially, the associated item type of this iterator must be a tuple `(String, Self::Item)`.**
    /// The `String` component represents the full, squashed key identifier (e.g., `"config.server.port"`),
    /// and the `Self::Item` component is the corresponding leaf value.
    type Iter: Iterator<Item = (String, Self::Value)>;

    /// Returns an iterator that yields the single, squashed key identifier (e.g. "a.b.c." or "pose.x") and associated value
    /// for every leaf node in the structure.
    fn squashed_iter(&self) -> Self::Iter;
}

impl SquashedIterator for SchemaRef {
    /// The leaf field and whether it is inside a list of structs
    type Value = (FieldRef, bool);
    type Iter = SchemaFlattenerIter;

    fn squashed_iter(&self) -> Self::Iter {
        SchemaFlattenerIter::new(self)
    }
}

pub fn stats_from_arrow_field(field: &Field) -> types::Stats {
    use types::{NumericStats, Stats, TextualStats};

    match field.data_type() {
        dt if is_numeric(dt) => Stats::Numeric(NumericStats::new()),
        dt if is_textual(dt) => Stats::Textual(TextualStats::new()),
        DataType::List(elem) | DataType::LargeList(elem) | DataType::FixedSizeList(elem, _) => {
            // Descend through any number of nested list layers to reach the
            // innermost element type, then classify by that leaf type.
            let mut leaf = elem.data_type();
            while let DataType::List(inner)
            | DataType::LargeList(inner)
            | DataType::FixedSizeList(inner, _) = leaf
            {
                leaf = inner.data_type();
            }
            if is_textual(leaf) {
                return Stats::ListTextual(TextualStats::new());
            } else if is_numeric(leaf) {
                return Stats::ListNumeric(NumericStats::new());
            }
            Stats::Unsupported
        }
        _ => Stats::Unsupported,
    }
}

/// Extracts the flattened child values array from a list array.
/// Returns None if the array is not a recognized list type.
fn list_child_values_from_array(array: &ArrayRef) -> Option<ArrayRef> {
    use arrow::array::Array;
    if let Some(a) = array.as_any().downcast_ref::<ListArray>() {
        return Some(a.values().clone());
    }
    if let Some(a) = array.as_any().downcast_ref::<LargeListArray>() {
        return Some(a.values().clone());
    }
    if let Some(a) = array.as_any().downcast_ref::<FixedSizeListArray>() {
        return Some(a.values().clone());
    }
    None
}

/// Unwraps any number of nested list layers (e.g. `List<List<f64>>`), returning the
/// innermost values. An array that is not a list, e.g. the field of a list of structs
/// already flattened by `array_from_flat_field_name`, is returned as is.
fn list_leaf_values(array: &ArrayRef) -> ArrayRef {
    let mut current = array.clone();
    while let Some(inner) = list_child_values_from_array(&current) {
        current = inner;
    }
    current
}

/// Inspects an array and updates the provided statistics using SIMD-optimized Arrow compute kernels.
pub fn stats_inspect_array(
    stats: &mut types::Stats,
    array: &ArrayRef,
    first_idx: Option<usize>,
    last_idx: Option<usize>,
) -> Result<(), Error> {
    use arrow::array::Array;
    use arrow::compute;
    use types::Stats;

    match stats {
        Stats::Numeric(stats) => {
            let narray = cast_array_to_numeric(array)?;
            let primitive = narray.as_primitive::<arrow::datatypes::Float64Type>();

            // compute::min/max order nan above every value, and a negative nan below
            let min_val = primitive
                .iter()
                .flatten()
                .filter(|v| !v.is_nan())
                .reduce(f64::min);
            let max_val = primitive
                .iter()
                .flatten()
                .filter(|v| !v.is_nan())
                .reduce(f64::max);

            let null_count = primitive.null_count() as i64;

            let (mut nan_count, mut valid_count, mut sum) = (0i64, 0i64, 0.0);
            for v in primitive.iter().flatten() {
                if v.is_nan() {
                    nan_count += 1;
                } else {
                    valid_count += 1;
                    sum += v;
                }
            }

            let mean = if valid_count > 0 {
                sum / valid_count as f64
            } else {
                0.0
            };
            let m2: f64 = primitive
                .iter()
                .flatten()
                .filter(|v| !v.is_nan())
                .map(|v| (v - mean) * (v - mean))
                .sum();

            stats.merge(min_val, max_val, null_count, nan_count);
            stats.merge_moments(valid_count, mean, m2);

            let value_at = |i: usize| {
                primitive
                    .is_valid(i)
                    .then(|| primitive.value(i))
                    .filter(|v| !v.is_nan())
            };
            if let Some(i) = first_idx {
                stats.first_sample_value = value_at(i);
            }
            if let Some(i) = last_idx {
                stats.last_sample_value = value_at(i);
            }
        }
        Stats::Textual(stats) => {
            let sarray = cast_array_to_textual(array)?;
            let string_array = sarray.as_string::<i32>();

            // Use SIMD-optimized min/max from Arrow compute
            let min_val = compute::min_string(string_array);
            let max_val = compute::max_string(string_array);

            // Count nulls (O(1))
            let null_count = string_array.null_count() as i64;

            stats.merge(min_val, max_val, null_count);
            let value_at = |i: usize| {
                string_array
                    .is_valid(i)
                    .then(|| string_array.value(i).to_owned())
            };
            if let Some(i) = first_idx {
                stats.first_sample_value = value_at(i);
            }
            if let Some(i) = last_idx {
                stats.last_sample_value = value_at(i);
            }
        }
        Stats::ListNumeric(stats) => {
            let flatten_list = list_leaf_values(array);

            let narray = cast_array_to_numeric(&flatten_list)?;
            let primitive = narray.as_primitive::<arrow::datatypes::Float64Type>();
            // compute::min/max order nan above every value, and a negative nan below
            let min_val = primitive
                .iter()
                .flatten()
                .filter(|v| !v.is_nan())
                .reduce(f64::min);
            let max_val = primitive
                .iter()
                .flatten()
                .filter(|v| !v.is_nan())
                .reduce(f64::max);
            let null_count = primitive.null_count() as i64;
            let nan_count = primitive.iter().flatten().filter(|v| v.is_nan()).count() as i64;
            stats.merge(min_val, max_val, null_count, nan_count);
        }
        Stats::ListTextual(stats) => {
            let flatten_list = list_leaf_values(array);

            let sarray = cast_array_to_textual(&flatten_list)?;
            let string_array = sarray.as_string::<i32>();
            let min_val = compute::min_string(string_array);
            let max_val = compute::max_string(string_array);
            let null_count = string_array.null_count() as i64;
            stats.merge(min_val, max_val, null_count);
        }
        Stats::Unsupported => { /* do nothing */ }
    }

    Ok(())
}

/// Row index and timestamp of first and last sample of a batch.
pub type TimestampBounds = ((usize, i64), (usize, i64));

/// Finds the earliest and latest samples of a batch.
pub fn timestamps_bounds(batch: &RecordBatch) -> Result<Option<TimestampBounds>, Error> {
    let ts =
        array_from_flat_field_name(constants::ARROW_SCHEMA_COLUMN_NAME_INDEX_TIMESTAMP, batch)?;
    let ts = ts.as_primitive::<arrow::datatypes::Int64Type>();

    let mut bounds: Option<TimestampBounds> = None;
    for (i, t) in ts.iter().enumerate() {
        let Some(t) = t else { continue };
        bounds = Some(match bounds {
            None => ((i, t), (i, t)),
            Some((first, last)) => (
                if t < first.1 { (i, t) } else { first },
                if t >= last.1 { (i, t) } else { last },
            ),
        });
    }
    Ok(bounds)
}

/// Inspects a [`RecordBatch`] and updates the columns statistics accordingly.
pub fn ontology_model_stats_inspect_record_batch(
    cstats: &mut types::OntologyModelStats,
    batch: &RecordBatch,
    first_idx: Option<usize>,
    last_idx: Option<usize>,
) -> Result<(), Error> {
    for (col_name, stats) in &mut cstats.cols {
        let array = array_from_flat_field_name(col_name, batch)?;
        stats_inspect_array(stats, &array, first_idx, last_idx)?;
    }
    Ok(())
}

/// Creates the empty stats of every leaf field of the schema, keyed by its flattened
/// name (e.g. `pose.x`).
///
/// The kind of the stats (numeric or textual) comes from the type of the leaf, while
/// whether they are list stats comes from its ancestors too: a field inside a list of
/// structs holds a list of values per sample, so it gets the list stats of its leaf
/// type. E.g. with `readings: List<Struct<x: f64>>`, `readings.x` is handled as a
/// `List<f64>`: a sample `[{x: 1}, {x: 4}]` holds `[1, 4]`.
pub fn ontology_model_stats_from_schema(schema: &SchemaRef) -> types::OntologyModelStats {
    let mut cs = types::OntologyModelStats::empty();
    for (squashed_name, (field, in_list)) in schema.squashed_iter() {
        let stats = match stats_from_arrow_field(field.as_ref()) {
            types::Stats::Numeric(stats) if in_list => types::Stats::ListNumeric(stats),
            types::Stats::Textual(stats) if in_list => types::Stats::ListTextual(stats),
            stats => stats,
        };
        cs.cols.insert(squashed_name, stats);
    }
    cs
}

/// Returns the flattened name of the first text field of `batch` with a value that contains
/// a NUL character, which the database cannot store in the stats of the field.
pub fn find_nul_text_field(batch: &RecordBatch) -> Result<Option<String>, Error> {
    let stats = ontology_model_stats_from_schema(&batch.schema());
    for (name, stats) in &stats.cols {
        if !matches!(
            stats,
            types::Stats::Textual(_) | types::Stats::ListTextual(_)
        ) {
            continue;
        }

        let values = list_leaf_values(&array_from_flat_field_name(name, batch)?);
        let text = cast_array_to_textual(&values)?;
        if text
            .as_string::<i32>()
            .iter()
            .flatten()
            .any(|v| v.contains('\0'))
        {
            return Ok(Some(name.clone()));
        }
    }
    Ok(None)
}

#[cfg(any(test, feature = "testing"))]
pub mod testing {
    use arrow::array::{Int64Array, LargeBinaryBuilder, ListBuilder, RecordBatch, StringBuilder};
    use arrow::datatypes::{DataType, Field, Schema};

    use super::*;

    pub fn dummy_empty_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                constants::ARROW_SCHEMA_COLUMN_NAME_INDEX_TIMESTAMP,
                DataType::Int64,
                false,
            ),
            Field::new("value", DataType::Int64, false),
        ]));

        let empty_vec: Vec<i64> = Vec::new();

        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(empty_vec.clone())),
                Arc::new(Int64Array::from(empty_vec)),
            ],
        )
        .unwrap()
    }

    pub fn dummy_batch(
        samples: usize,
        start_ts: i64,
        step_ts: i64,
        start_value: i64,
        step_value: i64,
    ) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                constants::ARROW_SCHEMA_COLUMN_NAME_INDEX_TIMESTAMP,
                DataType::Int64,
                false,
            ),
            Field::new("value", DataType::Int64, false),
        ]));

        let ts_vec: Vec<i64> = (0..samples)
            .map(|i| start_ts + (i as i64) * step_ts)
            .collect();

        let value_vec: Vec<i64> = (0..samples)
            .map(|i| start_value + (i as i64) * step_value)
            .collect();

        assert_eq!(ts_vec.len(), value_vec.len());

        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(ts_vec)),
                Arc::new(Int64Array::from(value_vec)),
            ],
        )
        .unwrap()
    }

    pub fn dummy_binary_batch(
        samples: usize,
        start_ts: i64,
        step_ts: i64,
        binary_min_size: usize,
        binary_max_size: usize,
    ) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                constants::ARROW_SCHEMA_COLUMN_NAME_INDEX_TIMESTAMP,
                DataType::Int64,
                false,
            ),
            Field::new("value", DataType::LargeBinary, false),
        ]));

        let ts_vec: Vec<i64> = (0..samples)
            .map(|i| start_ts + (i as i64) * step_ts)
            .collect();

        let mut value_vec: Vec<Vec<u8>> = vec![];

        let mut data_capacity = 0;

        for _ in 0..samples {
            let size = fastrand::usize(binary_min_size..=binary_max_size);
            let mut v = vec![0u8; size];
            fastrand::fill(&mut v);
            value_vec.push(v);
            data_capacity += size;
        }

        let mut builder = LargeBinaryBuilder::with_capacity(samples, data_capacity);

        for vec in &value_vec {
            builder.append_value(vec);
        }

        assert_eq!(ts_vec.len(), value_vec.len());

        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(ts_vec)),
                Arc::new(builder.finish()),
            ],
        )
        .unwrap()
    }

    /// Returns a dummy batch containing a list of strings for each record.
    pub fn dummy_list_string_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                constants::ARROW_SCHEMA_COLUMN_NAME_INDEX_TIMESTAMP,
                DataType::Int64,
                false,
            ),
            Field::new(
                "value",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                false,
            ),
        ]));

        let mut builder = ListBuilder::new(StringBuilder::new());
        for row in [vec!["a", "b", "c"], vec!["d", "e"]] {
            row.iter().for_each(|s| builder.values().append_value(s));
            builder.append(true);
        }

        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![10000, 10005])),
                Arc::new(builder.finish()),
            ],
        )
        .unwrap()
    }

    pub fn clustering_test_batch(timestamps: &[i64], values: &[i64]) -> RecordBatch {
        assert_eq!(
            timestamps.len(),
            values.len(),
            "timestamps and values must have the same length"
        );

        let schema = Arc::new(Schema::new(vec![
            Field::new(
                constants::ARROW_SCHEMA_COLUMN_NAME_INDEX_TIMESTAMP,
                DataType::Int64,
                false,
            ),
            Field::new("value", DataType::Int64, false),
        ]));

        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(timestamps.to_vec())),
                Arc::new(Int64Array::from(values.to_vec())),
            ],
        )
        .unwrap()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::{Field, Schema};

    use super::*;

    // Helper function to create a schema
    fn create_schema(fields: Vec<Field>) -> Arc<Schema> {
        Arc::new(Schema::new(fields))
    }

    #[test]
    fn find_nul_text_field_in_columns_and_lists() {
        use arrow::array::{Int64Array, ListBuilder, StringArray, StringBuilder};

        let mut tags = ListBuilder::new(StringBuilder::new());
        tags.append_value([Some("ok"), Some("x\0")]);
        let tags = Arc::new(tags.finish()) as ArrayRef;
        let label = |v: &str| Arc::new(StringArray::from(vec![v])) as ArrayRef;
        let ts = Arc::new(Int64Array::from(vec![1])) as ArrayRef;

        let batch = RecordBatch::try_from_iter([
            ("timestamp_ns", ts.clone()),
            ("label", label("a")),
            ("tags", tags),
        ])
        .unwrap();
        assert_eq!(
            find_nul_text_field(&batch).unwrap().as_deref(),
            Some("tags")
        );

        let batch =
            RecordBatch::try_from_iter([("timestamp_ns", ts.clone()), ("label", label("a\0"))])
                .unwrap();
        assert_eq!(
            find_nul_text_field(&batch).unwrap().as_deref(),
            Some("label")
        );

        let batch =
            RecordBatch::try_from_iter([("timestamp_ns", ts), ("label", label("a"))]).unwrap();
        assert_eq!(find_nul_text_field(&batch).unwrap(), None);
    }

    /// Schema with the required 'timestamp' field.
    #[test]
    fn valid_schema_with_timestamp() {
        let fields = vec![
            Field::new("timestamp_ns", DataType::Int64, false),
            Field::new("value", DataType::Float64, true),
        ];
        let schema = create_schema(fields);

        let result = check_schema(&schema);

        // Assert that the function returns Ok(()), indicating a valid schema.
        assert!(
            result.is_ok(),
            "Schema with 'timestamp_ns' should pass validation."
        );
    }

    /// Test case 2: Schema **without** the required 'timestamp' field.
    #[test]
    fn invalid_schema_missing_timestamp() {
        let fields = vec![
            Field::new("id", DataType::UInt64, false),
            Field::new("data", DataType::Utf8, true),
        ];
        let schema = create_schema(fields);

        let result = check_schema(&schema);

        // Assert that the function returns the expected error.
        assert!(result.is_err());
    }

    /// Test case 3: Schema with fields but 'timestamp' field is misspelled or has wrong case.
    #[test]
    fn invalid_schema_misspelled_timestamp() {
        let fields = vec![
            Field::new("TimeStAmP", DataType::Int64, false), // Wrong casing
            Field::new("value", DataType::Float64, true),
        ];
        let schema = create_schema(fields);

        let result = check_schema(&schema);

        // The check uses field_with_name, which is case-sensitive, so it should fail.
        assert!(result.is_err());
    }

    #[test]
    fn duplicate_field() {
        let fields = vec![
            Field::new("timestamp_ns", DataType::Int64, false),
            Field::new("value", DataType::Float64, true),
            Field::new("value", DataType::Float64, true),
        ];
        let schema = create_schema(fields);

        let result = check_schema(&schema);

        assert!(matches!(result, Err(SchemaError::DuplicateField(name)) if name == "value"));
    }

    fn struct_of(names: &[&str]) -> DataType {
        DataType::Struct(
            names
                .iter()
                .map(|n| Field::new(*n, DataType::Float64, true))
                .collect(),
        )
    }

    #[test]
    fn duplicate_nested_field() {
        let cases = [
            (
                "points",
                DataType::new_list(struct_of(&["x", "x"]), true),
                "points.x",
            ),
            (
                "b",
                DataType::Struct(vec![Field::new("a", struct_of(&["x", "x"]), true)].into()),
                "b.a.x",
            ),
        ];
        for (name, data_type, path) in cases {
            let fields = vec![
                Field::new("timestamp_ns", DataType::Int64, false),
                Field::new(name, data_type, true),
            ];
            let schema = create_schema(fields);

            let result = check_schema(&schema);

            assert!(
                matches!(result, Err(SchemaError::DuplicateField(ref p)) if p == path),
                "`{path}` should be rejected"
            );
        }
    }

    #[test]
    fn same_name_under_different_parents() {
        let b = DataType::Struct(vec![Field::new("a", struct_of(&["x"]), true)].into());
        let fields = vec![
            Field::new("timestamp_ns", DataType::Int64, false),
            Field::new("x", DataType::Float64, true),
            Field::new("a", struct_of(&["x"]), true),
            Field::new("b", b, true),
        ];
        let schema = create_schema(fields);

        assert!(check_schema(&schema).is_ok());
    }

    #[test]
    fn invalid_field_name() {
        let cases = [
            ("pose.x", DataType::Float64, "pose.x"),
            ("posé", DataType::Float64, "posé"),
            ("", DataType::Float64, ""),
            ("pose", struct_of(&["x y"]), "x y"),
        ];
        for (name, data_type, rejected) in cases {
            let fields = vec![
                Field::new("timestamp_ns", DataType::Int64, false),
                Field::new(name, data_type, true),
            ];
            let schema = create_schema(fields);

            let result = check_schema(&schema);

            assert!(
                matches!(result, Err(SchemaError::InvalidFieldName(ref n)) if n == rejected),
                "`{rejected}` should be rejected"
            );
        }
    }

    // Helper function to create a simplified schema reference
    fn create_schema_ref(fields: Vec<Field>) -> Arc<Schema> {
        Arc::new(Schema::new(fields))
    }

    #[test]
    fn flat_schema() {
        let fields = vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ];
        let schema_ref = create_schema_ref(fields);

        let flattened_names: Vec<String> =
            schema_ref.squashed_iter().map(|(name, _)| name).collect();

        assert_eq!(flattened_names, vec!["id".to_owned(), "name".to_owned()]);
    }

    #[test]
    fn simple_nested_schema() {
        let address_fields = vec![
            Field::new("street", DataType::Utf8, true),
            Field::new("zip", DataType::Int32, false),
        ];

        let fields = vec![
            Field::new("user_id", DataType::Int64, false),
            Field::new("address", DataType::Struct(address_fields.into()), false),
            Field::new("is_active", DataType::Boolean, false),
        ];
        let schema_ref = create_schema_ref(fields);

        let flattened_names: Vec<String> =
            schema_ref.squashed_iter().map(|(name, _)| name).collect();

        assert_eq!(
            flattened_names,
            vec![
                "user_id".to_owned(),
                "address.street".to_owned(),
                "address.zip".to_owned(),
                "is_active".to_owned(),
            ]
        );
    }

    #[test]
    fn deeply_nested_schema() {
        // user.profile.location.city
        let location_fields = vec![
            Field::new("city", DataType::Utf8, true),
            Field::new("country", DataType::Utf8, false),
        ];

        let profile_fields = vec![
            Field::new("age", DataType::Int16, false),
            Field::new("location", DataType::Struct(location_fields.into()), false),
        ];

        let fields = vec![
            Field::new("id", DataType::Int64, false),
            Field::new("profile", DataType::Struct(profile_fields.into()), false),
        ];
        let schema_ref = create_schema_ref(fields);

        let flattened_names: Vec<String> =
            schema_ref.squashed_iter().map(|(name, _)| name).collect();

        assert_eq!(
            flattened_names,
            vec![
                "id".to_owned(),
                "profile.age".to_owned(),
                "profile.location.city".to_owned(),
                "profile.location.country".to_owned(),
            ]
        );
    }

    #[test]
    fn non_struct_nested_types_are_leafs() {
        // // Arrow List types are complex but are treated as leaf nodes in flattening
        // // unless you specifically wanted to flatten list elements, which is rare.
        // let list_field = Field::new(
        //     "items",
        //     DataType::List(Arc::new(Field::new("element", DataType::Int32, false))),
        //     true,
        // );

        let fields = vec![
            Field::new(
                "list_of_ints",
                DataType::List(Arc::new(Field::new("element", DataType::Int32, false))),
                false,
            ),
            Field::new(
                "map_data",
                DataType::Map(
                    Arc::new(Field::new(
                        "entries",
                        DataType::Struct(
                            vec![
                                Field::new("key", DataType::Utf8, false),
                                Field::new("value", DataType::Int64, false),
                            ]
                            .into(),
                        ),
                        false,
                    )),
                    false,
                ),
                false,
            ),
        ];

        let schema_ref = create_schema_ref(fields);

        let flattened_names: Vec<String> =
            schema_ref.squashed_iter().map(|(name, _)| name).collect();

        // Since the code only recurses on DataType::Struct, List and Map remain as leaf nodes.
        assert_eq!(
            flattened_names,
            vec!["list_of_ints".to_owned(), "map_data".to_owned(),]
        );
    }

    #[test]
    fn list_of_struct_schema() {
        let struct_fields = vec![
            Field::new("x", DataType::Float64, false),
            Field::new("y", DataType::Float64, false),
        ];
        let fields = vec![
            Field::new("timestamp", DataType::Int64, false),
            Field::new(
                "readings",
                DataType::List(Arc::new(Field::new(
                    "item",
                    DataType::Struct(struct_fields.into()),
                    false,
                ))),
                false,
            ),
        ];
        let schema_ref = create_schema_ref(fields);

        let flattened_names: Vec<String> =
            schema_ref.squashed_iter().map(|(name, _)| name).collect();

        assert_eq!(
            flattened_names,
            vec![
                "timestamp".to_owned(),
                "readings.x".to_owned(),
                "readings.y".to_owned(),
            ]
        );
    }

    fn list_of_lists_f32(inner_lists: Vec<Vec<f32>>) -> ArrayRef {
        use arrow::array::{Float32Builder, ListBuilder};

        let mut builder = ListBuilder::new(ListBuilder::new(Float32Builder::new()));
        for inner in inner_lists {
            for v in inner {
                builder.values().values().append_value(v);
            }
            builder.values().append(true);
        }
        builder.append(true);
        Arc::new(builder.finish())
    }

    #[test]
    fn nested_list_of_lists_numeric_stats() {
        let array = list_of_lists_f32(vec![vec![1.0, 2.0, 3.0], vec![-1.0, -2.0, -3.0]]);
        let field = Field::new("ranges", array.data_type().clone(), false);

        let mut stats = stats_from_arrow_field(&field);
        assert!(
            matches!(stats, types::Stats::ListNumeric(_)),
            "List<List<Float32>> must be classified as ListNumeric"
        );

        stats_inspect_array(&mut stats, &array, None, None)
            .expect("nested list stats inspection must not fail");

        let types::Stats::ListNumeric(n) = stats else {
            panic!("expected ListNumeric stats");
        };
        assert_eq!(n.min, -3.0);
        assert_eq!(n.max, 3.0);
    }

    #[test]
    fn triple_nested_list_numeric_stats() {
        use arrow::array::{Float32Builder, ListBuilder};

        // List<List<List<Float32>>> with one row: [[[5.0, 42.0]]]
        let mut builder =
            ListBuilder::new(ListBuilder::new(ListBuilder::new(Float32Builder::new())));
        builder.values().values().values().append_value(5.0);
        builder.values().values().values().append_value(42.0);
        builder.values().values().append(true);
        builder.values().append(true);
        builder.append(true);
        let array: ArrayRef = Arc::new(builder.finish());

        let field = Field::new("deep", array.data_type().clone(), false);
        let mut stats = stats_from_arrow_field(&field);
        assert!(matches!(stats, types::Stats::ListNumeric(_)));

        stats_inspect_array(&mut stats, &array, None, None)
            .expect("triple-nested list stats inspection must not fail");

        let types::Stats::ListNumeric(n) = stats else {
            panic!("expected ListNumeric stats");
        };
        assert_eq!(n.min, 5.0);
        assert_eq!(n.max, 42.0);
    }

    #[test]
    fn numeric_stats_ignore_nan_in_min_max() {
        use arrow::array::{Float64Array, ListArray};
        use arrow::buffer::OffsetBuffer;

        // the Arrow kernels order nan above every value, and a negative nan below every
        // value: neither must hide the min and the max
        let values: ArrayRef = Arc::new(Float64Array::from(vec![1.0, -f64::NAN, 5.0, f64::NAN]));
        let mut stats = stats_from_arrow_field(&Field::new("v", DataType::Float64, true));
        stats_inspect_array(&mut stats, &values, None, None).unwrap();
        let types::Stats::Numeric(n) = &stats else {
            panic!("expected Numeric stats");
        };
        assert_eq!((n.min, n.max, n.nan_count), (1.0, 5.0, 2));

        // the same for the elements of a list: [1, -nan], [5, nan]
        let item = Arc::new(Field::new("item", DataType::Float64, true));
        let list: ArrayRef = Arc::new(
            ListArray::try_new(item, OffsetBuffer::from_lengths([2, 2]), values, None).unwrap(),
        );
        let mut stats = stats_from_arrow_field(&Field::new("l", list.data_type().clone(), true));
        stats_inspect_array(&mut stats, &list, None, None).unwrap();
        let types::Stats::ListNumeric(n) = &stats else {
            panic!("expected ListNumeric stats");
        };
        assert_eq!((n.min, n.max, n.nan_count), (1.0, 5.0, 2));

        // only nan: no min and max
        let values: ArrayRef = Arc::new(Float64Array::from(vec![f64::NAN]));
        let mut stats = stats_from_arrow_field(&Field::new("v", DataType::Float64, true));
        stats_inspect_array(&mut stats, &values, None, None).unwrap();
        let types::Stats::Numeric(n) = &stats else {
            panic!("expected Numeric stats");
        };
        assert_eq!((n.min, n.max, n.nan_count), (f64::MAX, f64::MIN, 1));
    }

    #[test]
    fn list_of_struct_field_ignores_null_structs() {
        use arrow::array::{Float64Array, ListArray};
        use arrow::buffer::{NullBuffer, OffsetBuffer};

        // readings: [{x: 1}, null], [{x: 9}], where the null struct holds x = 100
        let x: ArrayRef = Arc::new(Float64Array::from(vec![1.0, 100.0, 9.0]));
        let fields: arrow::datatypes::Fields =
            vec![Field::new("x", DataType::Float64, true)].into();
        let structs: ArrayRef = Arc::new(
            StructArray::try_new(
                fields.clone(),
                vec![x],
                Some(NullBuffer::from(vec![true, false, true])),
            )
            .unwrap(),
        );
        let item = Arc::new(Field::new("item", DataType::Struct(fields), true));
        let readings: ArrayRef = Arc::new(
            ListArray::try_new(item, OffsetBuffer::from_lengths([2, 1]), structs, None).unwrap(),
        );
        let schema = create_schema(vec![Field::new(
            "readings",
            readings.data_type().clone(),
            false,
        )]);
        let batch = RecordBatch::try_new(schema.clone(), vec![readings]).unwrap();

        let mut cstats = ontology_model_stats_from_schema(&schema);
        ontology_model_stats_inspect_record_batch(&mut cstats, &batch, None, None).unwrap();

        let Some(types::Stats::ListNumeric(n)) = cstats.cols.get("readings.x") else {
            panic!("expected ListNumeric stats for readings.x");
        };
        assert_eq!(n.min, 1.0);
        assert_eq!(n.max, 9.0);
        assert_eq!(n.null_count, 1);
    }

    #[test]
    fn invalid_schema_nullable_timestamp() {
        let fields = vec![
            Field::new("timestamp_ns", DataType::Int64, true),
            Field::new("value", DataType::Float64, true),
        ];
        let schema = create_schema(fields);

        assert!(matches!(
            check_schema(&schema),
            Err(SchemaError::NullableTimestamp)
        ));
    }
}
