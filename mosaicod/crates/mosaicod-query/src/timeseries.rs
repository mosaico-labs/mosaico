//! This module provides the timeseries gateway, a wrapper around the datafusion
//! query engine tailored for reading and processing timeseries data files stored in the
//! application's underlying object store (S3, GCS, etc.).
//!
//! The engine integrates directly with the configured [`store::Store`] to resolve
//! paths and access data sources like Parquet files efficiently.
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::disk_manager::DiskManagerBuilder;
use datafusion::execution::memory_pool::GreedyMemoryPool;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::functions::core::expr_ext::FieldAccessor;
use datafusion::functions::regex::expr_fn::regexp_like;
use datafusion::functions_aggregate::expr_fn::{count, max, min};
use datafusion::functions_nested::expr_fn::{
    array_distinct, array_element, array_has, array_has_any, array_intersect, array_max, array_min,
    cardinality, make_array,
};
use datafusion::prelude::*;
use datafusion::scalar::ScalarValue;
use mosaicod_config::default;
use mosaicod_core::{constants, types};
use mosaicod_rw::ToParquetProperties;
use mosaicod_store as store;
use tracing::trace;

use super::{Error, IndexSpecifier, OntologyField, OntologyPredicateGroup, Op, Value};

/// The folder of a topic grows during the upload, so its listing is never cached.
const LISTING_CACHE_BYTES: usize = 0;

pub type TimeseriesEngineRef = Arc<TimeseriesEngine>;

pub struct TimeseriesEngine {
    runtime: Arc<RuntimeEnv>,
    store: Arc<store::Store>,
}

impl TimeseriesEngine {
    pub fn try_new(store: Arc<store::Store>, memory_limit_bytes: usize) -> Result<Self, Error> {
        let memory_pool = if memory_limit_bytes != 0 {
            Some(Arc::new(GreedyMemoryPool::new(memory_limit_bytes)))
        } else {
            None
        };

        let mut builder = RuntimeEnvBuilder::new()
            .with_object_store_registry(store.registry())
            .with_object_list_cache_limit(LISTING_CACHE_BYTES);

        if let Some(memory_pool) = memory_pool {
            builder = builder
                .with_memory_pool(memory_pool)
                .with_disk_manager_builder(DiskManagerBuilder::default());
        }

        let runtime = Arc::new(builder.build()?);

        Ok(TimeseriesEngine {
            runtime,
            store: store.clone(),
        })
    }

    /// Read time-series data from a single data file.
    ///
    /// See [`TimeseriesEngine::read_folder`] to read all the files of a folder.
    ///
    /// If `batch_size` is provided, the system will use it to configure the batch size
    /// for the query engine. This allows callers to control message sizes based on
    /// pre-computed statistics from the database.
    pub async fn read(
        &self,
        path: impl AsRef<Path>,
        format: types::Format,
        batch_size: Option<usize>,
    ) -> Result<TimeseriesResult, Error> {
        self.read_url(self.file_url(path)?, format, batch_size)
            .await
    }

    /// Read time-series data from all the files in a folder.
    ///
    /// See [`TimeseriesEngine::read`] for `batch_size`.
    pub async fn read_folder(
        &self,
        path: impl AsRef<Path>,
        format: types::Format,
        batch_size: Option<usize>,
    ) -> Result<TimeseriesResult, Error> {
        self.read_url(self.folder_url(path)?, format, batch_size)
            .await
    }

    async fn read_url(
        &self,
        url: url::Url,
        format: types::Format,
        batch_size: Option<usize>,
    ) -> Result<TimeseriesResult, Error> {
        // Use Parquet format strategy for listing options
        let parquet_strategy = format
            .to_parquet_properties()
            .expect("TimeseriesGateway::read requires a Parquet-based format");
        let listing_options = parquet_strategy.listing_options();

        let mut conf = SessionConfig::new()
            // Reduce the number of partition used to avoid management overhead
            .with_target_partitions(1)
            // Collect per-file statistics (moved from `ListingOptions` to the session config)
            .with_collect_statistics(true)
            // Parquet specific optimizations
            .set_bool("datafusion.execution.parquet.pushdown_filters", true)
            .set_bool("datafusion.execution.parquet.reorder_filters", true);

        if let Some(batch_size) = batch_size {
            conf = conf.with_batch_size(batch_size)
        }

        let ctx = SessionContext::new_with_config_rt(conf, self.runtime.clone());

        // we use `data` as internal reference for this context
        ctx.register_listing_table("data", url, listing_options, None, None)
            .await?;

        let df = ctx.table("data").await?.sort(vec![
            col(constants::ARROW_SCHEMA_COLUMN_NAME_INDEX_TIMESTAMP).sort(true, false),
        ])?;

        Ok(TimeseriesResult { data_frame: df })
    }

    fn file_url(&self, path: impl AsRef<Path>) -> Result<url::Url, Error> {
        Ok(self
            .store
            .as_ref()
            .url_schema
            .join(&path.as_ref().to_string_lossy())?)
    }

    /// Returns the URL of a folder, which always ends with `/`.
    ///
    /// DataFusion uses the final `/` to tell folders from files. If it is missing, DataFusion
    /// assumes that the URL is a file and sends a useless request to look for it, before
    /// listing the files in the folder.
    fn folder_url(&self, path: impl AsRef<Path>) -> Result<url::Url, Error> {
        Ok(self
            .store
            .as_ref()
            .url_schema
            .join(&(path.as_ref().to_string_lossy() + "/"))?)
    }

    pub async fn schema(
        &self,
        path: impl AsRef<Path>,
        format: types::Format,
    ) -> Result<SchemaRef, Error> {
        let res = self.read(path, format, None).await?;
        Ok(res.schema())
    }
}

#[derive(Clone)]
pub struct TimeseriesResult {
    data_frame: DataFrame,
}

impl TimeseriesResult {
    pub fn schema(&self) -> SchemaRef {
        Arc::new(self.data_frame.schema().as_arrow().clone())
    }

    pub fn schema_with_metadata(&self, metadata: HashMap<String, String>) -> SchemaRef {
        Arc::new(Schema::new_with_metadata(
            self.data_frame.schema().fields().clone(),
            metadata,
        ))
    }

    pub fn filter_by_timestamp_range(
        mut self,
        ts_range: types::TimestampRange,
    ) -> Result<Self, Error> {
        if let Some(start) = ts_range.start {
            self.data_frame = self.data_frame.filter(
                col(constants::ARROW_SCHEMA_COLUMN_NAME_INDEX_TIMESTAMP).gt_eq(lit(start.as_i64())),
            )?;
        }

        if let Some(end) = ts_range.end {
            self.data_frame = self.data_frame.filter(
                col(constants::ARROW_SCHEMA_COLUMN_NAME_INDEX_TIMESTAMP).lt(lit(end.as_i64())),
            )?;
        }

        Ok(self)
    }

    pub fn filter<V>(self, filter: OntologyPredicateGroup<V>) -> Result<Self, Error>
    where
        V: Into<Value>,
    {
        let schema = self.data_frame.schema().as_arrow().clone();
        let expr = predicate_group_to_df_expr(filter, &schema)?;

        let data_frame = if let Some(expr) = expr {
            // Resolve LambdaVariable.field for any higher-order functions (e.g.
            // array_any_match). The programmatic df.filter() path does not run
            // the SQL analyzer, so lambda variable types must be resolved
            // manually using the current schema before handing the expression
            // to the DataFrame API.
            let expr = expr
                .resolve_lambda_variables(self.data_frame.schema())?
                .data;
            trace!("filter expression: {}", expr);
            self.data_frame.filter(expr)?
        } else {
            self.data_frame
        };

        Ok(TimeseriesResult { data_frame })
    }

    pub async fn stream(self) -> Result<SendableRecordBatchStream, Error> {
        self.data_frame.execute_stream().await.map_err(|e| e.into())
    }

    pub async fn count(self) -> Result<usize, Error> {
        Ok(self.data_frame.count().await?)
    }

    /// Checks if there are any rows matching the current query.
    /// This is more efficient than `count()` when you only need to know if results exist,
    /// as it stops after finding the first matching row.
    pub async fn has_rows(self) -> Result<bool, Error> {
        // Limit to 1 row for early termination - avoids full scan
        let limited = self.data_frame.limit(0, Some(1))?;
        Ok(limited.count().await? > 0)
    }

    /// Returns the timestamp range matching the current query.
    /// Timestamp range represent the timestamp of the first and last occurrence of the
    /// query conditions.
    ///
    /// # Errors
    ///
    /// This function will return a [`Error::DataFusion`] if backend fails or
    /// an [`Error::NullMinMaxTimestamps`] if there is some problem retrieving the
    /// timestamp values (very rare since schema are checked before data upload).
    pub async fn timestamp_range(self) -> Result<Option<types::TimestampRange>, Error> {
        let stats = self.data_frame.aggregate(
            vec![],
            vec![
                min(col(constants::ARROW_SCHEMA_COLUMN_NAME_INDEX_TIMESTAMP)),
                max(col(constants::ARROW_SCHEMA_COLUMN_NAME_INDEX_TIMESTAMP)),
            ],
        )?;

        let batches = stats.collect().await?;

        if let Some(batch) = batches.first() {
            let ts_min = ScalarValue::try_from_array(batch.column(0), 0)?;
            let ts_max = ScalarValue::try_from_array(batch.column(1), 0)?;

            let ts_min = scalar_value_to_timestamp(ts_min);
            let ts_max = scalar_value_to_timestamp(ts_max);

            return match (ts_min, ts_max) {
                (Some(min), Some(max)) => Ok(Some(types::TimestampRange::between(min, max))),
                (None, None) => Ok(None),
                _ => Err(Error::NullMinMaxTimestamps),
            };
        }

        Ok(None)
    }

    /// Returns both the row count and the timestamp range matching the current query, in a
    /// single scan of the underlying data rather than the two independent scans that calling
    /// [`Self::count`] and [`Self::timestamp_range`] separately would perform.
    ///
    /// # Errors
    ///
    /// See [`Self::timestamp_range`].
    pub async fn count_and_timestamp_range(
        self,
    ) -> Result<(usize, Option<types::TimestampRange>), Error> {
        let stats = self.data_frame.aggregate(
            vec![],
            vec![
                count(lit(1i64)),
                min(col(constants::ARROW_SCHEMA_COLUMN_NAME_INDEX_TIMESTAMP)),
                max(col(constants::ARROW_SCHEMA_COLUMN_NAME_INDEX_TIMESTAMP)),
            ],
        )?;

        let batches = stats.collect().await?;

        let Some(batch) = batches.first() else {
            return Ok((0, None));
        };

        let row_count = match ScalarValue::try_from_array(batch.column(0), 0)? {
            ScalarValue::Int64(Some(n)) => n as usize,
            _ => 0,
        };

        let ts_min = ScalarValue::try_from_array(batch.column(1), 0)?;
        let ts_max = ScalarValue::try_from_array(batch.column(2), 0)?;

        let ts_min = scalar_value_to_timestamp(ts_min);
        let ts_max = scalar_value_to_timestamp(ts_max);

        let range = match (ts_min, ts_max) {
            (Some(min), Some(max)) => Some(types::TimestampRange::between(min, max)),
            (None, None) => None,
            _ => return Err(Error::NullMinMaxTimestamps),
        };

        Ok((row_count, range))
    }
}

fn scalar_value_to_timestamp(value: ScalarValue) -> Option<types::Timestamp> {
    match value {
        ScalarValue::Int64(Some(v)) => Some(v.into()),
        _ => None,
    }
}

/// Verifies that `field` resolves to a list type in `schema`.
fn field_schema_is_list(field: &OntologyField, schema: &Schema) -> Result<bool, Error> {
    let parsed = field.field_path();
    let mut segs = parsed.field_segments();

    let Some(first) = segs.next() else {
        return Ok(false);
    };
    let Ok(arrow_field) = schema.field_with_name(first) else {
        return Ok(false);
    };
    let mut dtype = arrow_field.data_type();

    // With a specifier, list_access.segment_index tells us the exact segment
    // that holds the list, navigate only that far and stop (sub-fields inside
    // the list are irrelevant here).
    // Without a specifier, navigate all segments so dtype ends up on the last
    // field, which is the one we want to verify is a list.
    let list_idx = parsed.list_access.as_ref().map(|la| la.segment_index);

    if list_idx != Some(0) {
        for (i, seg) in segs.enumerate() {
            let seg_idx = i + 1;
            match dtype {
                DataType::Struct(fields) => {
                    let Some(f) = fields.iter().find(|f| f.name() == seg) else {
                        return Ok(false);
                    };
                    dtype = f.data_type();
                }
                _ => return Ok(false),
            }
            if list_idx == Some(seg_idx) {
                break;
            }
        }
    }

    let element = match dtype {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => f.data_type(),
        _ => return Ok(false),
    };

    // Lists of lists are not yet supported for filtering.
    if matches!(
        element,
        DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _)
    ) {
        return Err(Error::unsupported_op(field.field()));
    }

    Ok(true)
}

/// Converts an [`OntologyField`] dot-path into a nested DataFusion [`Expr`].
/// Each segment becomes a `.field()` access on the previous one, e.g.
/// `"acceleration.x"` -> `ident("acceleration").field("x")`.
fn unfold_field(field: &OntologyField) -> Expr {
    let parsed = field.field_path();
    let mut all = parsed.field_segments();
    let mut expr = ident(all.next().expect("field has at least one segment"));
    for seg in all {
        expr = expr.field(seg);
    }
    expr
}

fn plain_list_op_to_df_expr<V: Into<Value>>(
    arr: Expr,
    op: Op<V>,
    field_name: &str,
) -> Result<Option<Expr>, Error> {
    Ok(match op {
        Op::Eq(v) => Some(list_value_eq_expr(arr, v.into(), field_name)?),
        Op::Neq(v) => Some(list_value_eq_expr(arr, v.into(), field_name)?.not()),
        _ => return Err(Error::unsupported_op(field_name.to_owned())),
    })
}

/// DataFusion does not support `=` on List columns directly, so we decompose
/// into scalar comparisons. Different-length lists always produce false.
fn list_value_eq_expr(arr: Expr, v: Value, field_name: &str) -> Result<Expr, Error> {
    let (item_exprs, len): (Vec<Expr>, usize) = match v {
        Value::IntegerArray(items) => {
            let n = items.len();
            (items.into_iter().map(lit).collect(), n)
        }
        Value::FloatArray(items) => {
            let n = items.len();
            (items.into_iter().map(lit).collect(), n)
        }
        Value::TextArray(items) => {
            let n = items.len();
            (items.into_iter().map(lit).collect(), n)
        }
        Value::BooleanArray(items) => {
            let n = items.len();
            (items.into_iter().map(lit).collect(), n)
        }
        scalar => return Ok(arr.eq(value_to_df_expr(scalar))),
    };

    let max = default::params().max_size_plain_list_eq.value.get();
    if len > max {
        return Err(Error::list_too_large(field_name.to_owned(), max));
    }

    let len_check = cardinality(arr.clone()).eq(lit(len as u64));
    Ok(item_exprs
        .into_iter()
        .enumerate()
        .fold(len_check, |acc, (i, item_expr)| {
            // array_element uses 1-based indexing
            acc.and(array_element(arr.clone(), lit(i as i64 + 1)).eq(item_expr))
        }))
}

/// Applies a scalar (non-array) operator to a DataFusion expression.
fn scalar_op_to_df_expr<V: Into<Value>>(expr: Expr, op: Op<V>) -> Result<Option<Expr>, Error> {
    Ok(Some(match op {
        Op::Eq(v) => expr.eq(value_to_df_expr(v.into())),
        Op::Neq(v) => expr.not_eq(value_to_df_expr(v.into())),
        Op::Leq(v) => expr.lt_eq(value_to_df_expr(v.into())),
        Op::Geq(v) => expr.gt_eq(value_to_df_expr(v.into())),
        Op::Lt(v) => expr.lt(value_to_df_expr(v.into())),
        Op::Gt(v) => expr.gt(value_to_df_expr(v.into())),
        Op::Ex | Op::Nex =>
        // No-op. Existence of a column is checked previously. Here we are evaluating the content (data values).
        {
            return Ok(None);
        }
        Op::Between(range) => {
            let vmin = value_to_df_expr(range.min.into());
            let vmax = value_to_df_expr(range.max.into());
            expr.clone().gt_eq(vmin).and(expr.lt_eq(vmax))
        }
        Op::Outside(range) => {
            let vmin = value_to_df_expr(range.min.into());
            let vmax = value_to_df_expr(range.max.into());
            expr.clone().lt(vmin).or(expr.gt(vmax))
        }
        Op::In(items) => {
            let list = items
                .into_iter()
                .map(|v| value_to_df_expr(v.into()))
                .collect();
            expr.in_list(list, false)
        }
        Op::Match(v) => {
            let Value::Text(text) = v.into() else {
                return Err(Error::unsupported_op(expr.to_string()));
            };

            let regex_pattern = super::regex::wildcard_to_posix_regex(text.as_str())
                .map_err(|e| super::regex_to_query_error(e, expr.to_string()))?
                .to_string();

            regexp_like(expr, value_to_df_expr(regex_pattern.into()), None)
        }
    }))
}

/// Builds the DataFusion expression for [?], at least one element satisfies the predicate.
fn any_op_to_df_expr<V: Into<Value>>(arr: Expr, op: Op<V>) -> Result<Option<Expr>, Error> {
    Ok(Some(match op {
        Op::Eq(v) => array_has(arr, value_to_df_expr(v.into())),
        Op::Neq(v) => {
            let v = value_to_df_expr(v.into());
            let res = cardinality(array_remove_all(arr, v));
            res.gt(lit(0))
        }
        Op::Gt(v) => array_max(arr).gt(value_to_df_expr(v.into())),
        Op::Geq(v) => array_max(arr).gt_eq(value_to_df_expr(v.into())),
        Op::Lt(v) => array_min(arr).lt(value_to_df_expr(v.into())),
        Op::Leq(v) => array_min(arr).lt_eq(value_to_df_expr(v.into())),
        Op::Between(range) => {
            let vmin = value_to_df_expr(range.min.into());
            let vmax = value_to_df_expr(range.max.into());
            let x = lambda_var("x");
            let body = x.clone().gt_eq(vmin).and(x.lt_eq(vmax));
            array_any_match(arr, lambda(["x"], body))
        }
        Op::Outside(range) => {
            let vmin = value_to_df_expr(range.min.into());
            let vmax = value_to_df_expr(range.max.into());
            let x = lambda_var("x");
            let body = x.clone().lt(vmin).or(x.gt(vmax));
            array_any_match(arr, lambda(["x"], body))
        }
        Op::In(items) => {
            let set = make_array(
                items
                    .into_iter()
                    .map(|v| value_to_df_expr(v.into()))
                    .collect(),
            );
            array_has_any(arr, set)
        }
        Op::Match(v) => {
            let Value::Text(text) = v.into() else {
                return Err(Error::unsupported_op(arr.to_string()));
            };

            let regex_pattern = super::regex::wildcard_to_posix_regex(text.as_str())
                .map_err(|e| super::regex_to_query_error(e, arr.to_string()))?
                .to_string();

            let x = lambda_var("x");
            let body = regexp_like(x, value_to_df_expr(regex_pattern.into()), None);
            array_any_match(arr, lambda(["x"], body))
        }
        Op::Ex | Op::Nex =>
        // No-op. Existence of a column is checked previously. Here we are evaluating the content (data values).
        {
            return Ok(None);
        }
    }))
}

/// Builds the DataFusion expression for [!], every element satisfies the predicate.
fn all_op_to_df_expr<V: Into<Value>>(arr: Expr, op: Op<V>) -> Result<Option<Expr>, Error> {
    Ok(Some(match op {
        Op::Eq(v) => {
            let v = value_to_df_expr(v.into());

            array_min(arr.clone())
                .eq(v.clone())
                .and(array_max(arr).eq(v))
        }
        Op::Neq(v) => array_has(arr, value_to_df_expr(v.into())).not(),
        Op::Gt(v) => array_min(arr).gt(value_to_df_expr(v.into())),
        Op::Geq(v) => array_min(arr).gt_eq(value_to_df_expr(v.into())),
        Op::Lt(v) => array_max(arr).lt(value_to_df_expr(v.into())),
        Op::Leq(v) => array_max(arr).lt_eq(value_to_df_expr(v.into())),
        Op::Between(range) => {
            let vmin = value_to_df_expr(range.min.into());
            let vmax = value_to_df_expr(range.max.into());

            array_min(arr.clone())
                .gt_eq(vmin)
                .and(array_max(arr).lt_eq(vmax))
        }
        Op::Outside(range) => {
            let vmin = value_to_df_expr(range.min.into());
            let vmax = value_to_df_expr(range.max.into());

            // all elements outside [a, b] <-> no element is inside [a, b]
            let x = lambda_var("x");
            let inside = x.clone().gt_eq(vmin).and(x.lt_eq(vmax));
            not(array_any_match(arr, lambda(["x"], inside)))
        }
        Op::In(items) => {
            let set = make_array(
                items
                    .into_iter()
                    .map(|v| value_to_df_expr(v.into()))
                    .collect(),
            );
            let distinct_count = cardinality(array_distinct(arr.clone()));
            let intersect_count = cardinality(array_intersect(arr, set));
            distinct_count.eq(intersect_count)
        }
        Op::Match(v) => {
            // all elements match <-> no element fails to match

            let Value::Text(text) = v.into() else {
                return Err(Error::unsupported_op(arr.to_string()));
            };

            let regex_pattern = super::regex::wildcard_to_posix_regex(text.as_str())
                .map_err(|e| super::regex_to_query_error(e, arr.to_string()))?
                .to_string();

            let x = lambda_var("x");
            let body = not(regexp_like(x, value_to_df_expr(regex_pattern.into()), None));
            not(array_any_match(arr, lambda(["x"], body)))
        }
        Op::Ex | Op::Nex =>
        // No-op. Existence of a column is checked previously. Here we are evaluating the content (data values).
        {
            return Ok(None);
        }
    }))
}

/// Builds the DataFusion expression for the portion of the field path that leads up to
/// (and including) the list column, stopping before any sub-fields that follow the list
/// specifier.
///
/// Examples:
/// - `"pose[?].x"`     ->  `ident("pose")`
/// - `"a.b[?].c.d"`    ->  `ident("a").field("b")`
/// - `"value"`         ->  `ident("value")`.
fn list_col_expr(field: &OntologyField) -> Expr {
    let parsed = field.field_path();
    let list_idx = parsed.list_access.as_ref().map(|la| la.segment_index);
    let mut segs = parsed.field_segments().enumerate();
    let (_, first) = segs.next().expect("field has at least one segment");
    let mut expr = ident(first);
    for (i, seg) in segs {
        if list_idx.is_some_and(|li| i > li) {
            break;
        }
        expr = expr.field(seg);
    }
    expr
}

/// Returns the field-path segments that come *after* the list specifier, i.e. the
/// sub-fields to navigate inside each struct element of the list.
///
/// For `pose[?].x` the list is at segment 0 (`pose`) and the sub-path is `["x"]`.
/// For `a.b[?].c.d` the list is at segment 1 (`b`) and the sub-path is `["c", "d"]`.
/// For `x[?]` (list of primitives, no struct navigation) the sub-path is empty (`[]`).
///
/// An empty result means the predicate targets the list elements directly (e.g. a
/// `List<f64>`), so the existing scalar array functions (`array_max`, `array_has`, …)
/// are sufficient. A non-empty result means struct field access is required inside a
/// lambda, see [`struct_elem_predicate`].
fn inner_field_segs(field: &OntologyField) -> Vec<String> {
    let parsed = field.field_path();
    match &parsed.list_access {
        None => vec![],
        Some(la) => parsed
            .field_segments()
            .enumerate()
            .filter(|(i, _)| *i > la.segment_index)
            .map(|(_, s)| s.to_owned())
            .collect(),
    }
}

/// Applies a sequence of field-name segments to an expression via nested `.field()` calls.
///
/// Used in two contexts:
/// - Inside a lambda body, where `expr` is a `lambda_var("elem")` representing one struct
///   element of the list, and `field_segments` navigates into it (e.g. `elem.field("x")`).
/// - After `array_element`, where `expr` is the result of indexing into a list with `[N]`
///   and `field_segments` navigates into the resulting struct (e.g. `readings[0].field("x")`).
///
/// When `field_segments` is empty this is a no-op and the expression is returned unchanged.
fn chain_field_accesses(mut expr: Expr, field_segments: &[String]) -> Expr {
    for seg in field_segments {
        expr = expr.field(seg.as_str());
    }
    expr
}

/// Builds the predicate body for a lambda operating on a single struct element of a list.
///
/// When filtering `readings[?].x > 3`, DataFusion needs an expression of the form:
///
/// ```text
/// array_any_match(col("readings"), lambda(["elem"], elem.x > 3))
/// ```
///
/// where `elem.x > 3` is the per-element predicate evaluated against each struct in the
/// list. This function builds exactly that predicate: it creates a `lambda_var("elem")`
/// (the placeholder for the current element), navigates into the target sub-field via
/// [`chain_field_accesses`] (e.g. `elem.field("x")`), and then applies the comparison
/// operator (e.g. `.gt(3.0)`).
fn struct_elem_predicate<V: Into<Value>>(
    field_segments: &[String],
    op: Op<V>,
) -> Result<Option<Expr>, Error> {
    let make_fe = || chain_field_accesses(lambda_var("elem"), field_segments);
    Ok(Some(match op {
        Op::Eq(v) => make_fe().eq(value_to_df_expr(v.into())),
        Op::Neq(v) => make_fe().not_eq(value_to_df_expr(v.into())),
        Op::Gt(v) => make_fe().gt(value_to_df_expr(v.into())),
        Op::Geq(v) => make_fe().gt_eq(value_to_df_expr(v.into())),
        Op::Lt(v) => make_fe().lt(value_to_df_expr(v.into())),
        Op::Leq(v) => make_fe().lt_eq(value_to_df_expr(v.into())),
        Op::Between(range) => {
            let vmin = value_to_df_expr(range.min.into());
            let vmax = value_to_df_expr(range.max.into());
            make_fe().gt_eq(vmin).and(make_fe().lt_eq(vmax))
        }
        Op::Outside(range) => {
            let vmin = value_to_df_expr(range.min.into());
            let vmax = value_to_df_expr(range.max.into());
            make_fe().lt(vmin).or(make_fe().gt(vmax))
        }
        Op::In(items) => {
            let list = items
                .into_iter()
                .map(|v| value_to_df_expr(v.into()))
                .collect();
            make_fe().in_list(list, false)
        }
        Op::Match(v) => {
            let Value::Text(text) = v.into() else {
                return Err(Error::unsupported_op(field_segments.join(".")));
            };

            let regex_pattern = super::regex::wildcard_to_posix_regex(text.as_str())
                .map_err(|e| super::regex_to_query_error(e, field_segments.join(".")))?
                .to_string();

            regexp_like(make_fe(), value_to_df_expr(regex_pattern.into()), None)
        }
        Op::Ex | Op::Nex =>
        // No-op. Existence of a column is checked previously. Here we are evaluating the content (data values).
        {
            return Ok(None);
        }
    }))
}

/// Builds the DataFusion expression for `[?]` on a `List<Struct<…>>` column, where the
/// predicate targets a sub-field inside each struct element (e.g. `readings[?].x > 3`).
fn any_op_struct_to_df_expr<V: Into<Value>>(
    arr: Expr,
    field_segments: &[String],
    op: Op<V>,
) -> Result<Option<Expr>, Error> {
    let body = struct_elem_predicate(field_segments, op)?;
    match body {
        None => Ok(None),
        Some(body) => Ok(Some(array_any_match(arr, lambda(["elem"], body)))),
    }
}

/// Builds the DataFusion expression for `[!]` on a `List<Struct<…>>` column.
fn all_op_struct_to_df_expr<V: Into<Value>>(
    arr: Expr,
    field_segments: &[String],
    op: Op<V>,
) -> Result<Option<Expr>, Error> {
    let body = struct_elem_predicate(field_segments, op)?;
    match body {
        None => Ok(None),
        Some(body) => Ok(Some(not(array_any_match(arr, lambda(["elem"], not(body)))))),
    }
}

fn predicate_group_to_df_expr<V>(
    filter: OntologyPredicateGroup<V>,
    schema: &Schema,
) -> Result<Option<Expr>, Error>
where
    V: Into<Value>,
{
    let mut ret: Option<Expr> = None;

    for predicate in filter.into_iter() {
        let (field, op, aggr) = predicate.into_parts();
        // Only plain predicates are allowed here: aggregated predicates must be split out with
        // `split_by_aggregator` and compiled by `TopicAggregateQueryBuilder`
        if aggr.is_some() {
            return Err(Error::AggregatorError {
                field: field.field_str(),
                err: super::AggregatorError::UnexpectedAggregator,
            });
        }
        let parsed = field.field_path();

        let expr = match parsed.specifier() {
            None => {
                let arr = unfold_field(&field);
                if field_schema_is_list(&field, schema)? {
                    plain_list_op_to_df_expr(arr, op, &field.field())
                } else {
                    scalar_op_to_df_expr(arr, op)
                }
            }?,
            Some(IndexSpecifier::At(i)) => {
                if !field_schema_is_list(&field, schema)? {
                    return Err(Error::bad_field_with_message(
                        field.to_string(),
                        "expected list type in `schema'".to_owned(),
                    ));
                } else {
                    // DataFusion array_element uses 1-indexing; apply any sub-field after indexing.
                    let arr = list_col_expr(&field);
                    let sub = inner_field_segs(&field);
                    let elem = chain_field_accesses(array_element(arr, lit(*i as i64 + 1)), &sub);
                    scalar_op_to_df_expr(elem, op)
                }
            }?,
            Some(IndexSpecifier::Any) => {
                if !field_schema_is_list(&field, schema)? {
                    return Err(Error::bad_field_with_message(
                        field.to_string(),
                        "expected list type in `schema'".to_owned(),
                    ));
                } else {
                    let arr = list_col_expr(&field);
                    let sub = inner_field_segs(&field);
                    if sub.is_empty() {
                        any_op_to_df_expr(arr, op)
                    } else {
                        any_op_struct_to_df_expr(arr, &sub, op)
                    }
                }
            }?,
            Some(IndexSpecifier::All) => {
                if !field_schema_is_list(&field, schema)? {
                    return Err(Error::bad_field_with_message(
                        field.to_string(),
                        "expected list type in `schema'".to_owned(),
                    ));
                } else {
                    let arr = list_col_expr(&field);
                    let sub = inner_field_segs(&field);
                    if sub.is_empty() {
                        all_op_to_df_expr(arr, op)
                    } else {
                        all_op_struct_to_df_expr(arr, &sub, op)
                    }
                }
            }?,
        };

        if let Some(expr) = expr {
            if ret.is_none() {
                ret = Some(expr);
            } else {
                ret = Some(ret.unwrap().and(expr));
            }
        }
    }

    Ok(ret)
}

fn value_to_df_expr(v: Value) -> Expr {
    match v {
        Value::Integer(v) => lit(v),
        Value::Float(v) => lit(v),
        Value::Text(v) => lit(v),
        Value::Boolean(v) => lit(v),
        Value::IntegerArray(items) => make_array(items.into_iter().map(lit).collect()),
        Value::FloatArray(items) => make_array(items.into_iter().map(lit).collect()),
        Value::TextArray(items) => make_array(items.into_iter().map(lit).collect()),
        Value::BooleanArray(items) => make_array(items.into_iter().map(lit).collect()),
    }
}

#[cfg(test)]
mod tests {
    use ::arrow::array::{ArrayRef, Int64Array, ListArray, RecordBatch};
    use ::arrow::datatypes::Int64Type;
    use datafusion::datasource::listing::ListingTableUrl;
    use mosaicod_core::traits::AsyncWriteToPath;
    use mosaicod_ext::arrow;
    use mosaicod_store as store;

    use super::super::Range;
    use super::*;

    async fn write_dummy_file(store: &store::Store, file_path: &str) {
        write_batch(
            store,
            file_path,
            arrow::testing::dummy_batch(7, 10000, 5, 1, 1),
        )
        .await;
    }

    async fn write_batch(store: &store::Store, file_path: &str, batch: RecordBatch) {
        let schema = batch.schema().clone();

        use parquet::arrow::arrow_writer::ArrowWriter;

        let mut buffer = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buffer, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        store.write_to_path(file_path, buffer).await.unwrap();
    }

    #[test]
    fn only_folders_are_listed() {
        let store = store::testing::Store::new_random_on_tmp().unwrap();
        let engine = TimeseriesEngine::try_new((*store).clone(), 0).unwrap();

        let folder = ListingTableUrl::parse(engine.folder_url("topic/data").unwrap()).unwrap();
        let file = ListingTableUrl::parse(engine.file_url("topic/0.parquet").unwrap()).unwrap();

        assert!(folder.is_collection());
        assert!(!file.is_collection());
    }

    /// Writes a local parquet file and tries to read and retrieve data in the correct timestamp
    /// range.
    #[tokio::test]
    async fn timeseries_range() {
        mosaicod_config::testing::load();

        let file_path = "dummy_file.parquet";

        let store = store::testing::Store::new_random_on_tmp().unwrap();

        write_dummy_file(&store, file_path).await;

        let ts_gw = TimeseriesEngine::try_new((*store).clone(), 0).unwrap();

        let res = ts_gw
            .read(file_path, types::Format::Default, None)
            .await
            .unwrap();

        let predicate_grp = OntologyPredicateGroup::new(vec![
            (
                OntologyField::try_new("tag.value".to_owned()).unwrap(),
                Op::Between(Range::try_new(3, 5).unwrap()),
                None,
            )
                .into(),
        ]);

        let res = res.filter(predicate_grp).unwrap();

        let ts_range = res.timestamp_range().await.unwrap();

        if let Some(ts) = ts_range {
            assert_eq!(ts.start, Some(10010.into()));
            assert_eq!(ts.end, Some(10020.into()));
        }
    }

    /// Regression test for #1590
    #[tokio::test]
    async fn filter_field_names_are_case_sensitive() {
        mosaicod_config::testing::load();

        let file_path = "mixed_case.parquet";
        let store = store::testing::Store::new_random_on_tmp().unwrap();
        let int = |v: i64| Arc::new(Int64Array::from(vec![v])) as ArrayRef;
        let list = |v: i64| {
            Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>([Some(
                vec![Some(v)],
            )])) as ArrayRef
        };
        let batch = RecordBatch::try_from_iter([
            ("timestamp_ns", int(1)),
            ("K", int(100)),
            ("k", int(1)),
            ("Gains", list(100)),
            ("gains", list(1)),
        ])
        .unwrap();
        write_batch(&store, file_path, batch).await;

        let ts_gw = TimeseriesEngine::try_new((*store).clone(), 0).unwrap();

        for (field, expected) in [
            ("tag.K", 1),
            ("tag.k", 0),
            ("tag.Gains[?]", 1),
            ("tag.gains[?]", 0),
        ] {
            let predicate_grp = OntologyPredicateGroup::new(vec![
                (
                    OntologyField::try_new(field.to_owned()).unwrap(),
                    Op::Between(Range::try_new(50, 150).unwrap()),
                    None,
                )
                    .into(),
            ]);

            let count = ts_gw
                .read(file_path, types::Format::Default, None)
                .await
                .unwrap()
                .filter(predicate_grp)
                .unwrap()
                .count()
                .await
                .unwrap();

            assert_eq!(count, expected, "{field}");
        }
    }

    /// `count_and_timestamp_range()` must return the same values that calling `count()` and
    /// `timestamp_range()` separately would, since `do_get.rs` relies on it as a single-scan
    /// replacement for both.
    #[tokio::test]
    async fn count_and_timestamp_range_matches_separate_calls() {
        mosaicod_config::testing::load();

        let file_path = "dummy_file.parquet";

        let store = store::testing::Store::new_random_on_tmp().unwrap();

        write_dummy_file(&store, file_path).await;

        let ts_gw = TimeseriesEngine::try_new((*store).clone(), 0).unwrap();

        // Unfiltered: all 7 rows (timestamps 10000..=10030 step 5).
        let res = ts_gw
            .read(file_path, types::Format::Default, None)
            .await
            .unwrap();

        let (row_count, range) = res.count_and_timestamp_range().await.unwrap();
        assert_eq!(row_count, 7);
        let range = range.unwrap();
        assert_eq!(range.start, Some(10000.into()));
        assert_eq!(range.end, Some(10030.into()));

        // Filtered to a range matching some rows (10010, 10015, 10020).
        let res = ts_gw
            .read(file_path, types::Format::Default, None)
            .await
            .unwrap()
            .filter_by_timestamp_range(types::TimestampRange::between(10010.into(), 10025.into()))
            .unwrap();

        let (row_count, range) = res.count_and_timestamp_range().await.unwrap();
        assert_eq!(row_count, 3);
        let range = range.unwrap();
        assert_eq!(range.start, Some(10010.into()));
        assert_eq!(range.end, Some(10020.into()));

        // Filtered to a range matching no rows.
        let res = ts_gw
            .read(file_path, types::Format::Default, None)
            .await
            .unwrap()
            .filter_by_timestamp_range(types::TimestampRange::between(20000.into(), 20010.into()))
            .unwrap();

        let (row_count, range) = res.count_and_timestamp_range().await.unwrap();
        assert_eq!(row_count, 0);
        assert!(range.is_none());
    }

    #[tokio::test]
    async fn read_growing_folder() {
        mosaicod_config::testing::load();

        let store = store::testing::Store::new_random_on_tmp().unwrap();

        let ts_gw = TimeseriesEngine::try_new((*store).clone(), 0).unwrap();

        for files in 1..=2 {
            write_dummy_file(&store, &format!("data/{files}.parquet")).await;

            let res = ts_gw
                .read_folder("data", types::Format::Default, None)
                .await
                .unwrap();

            assert_eq!(res.count().await.unwrap(), files * 7);
        }
    }
}
