use mosaicod_query as query;

use super::stats_kind::StatsKind;

/// Builds the query returning the chunks that may match every predicate in a filter,
/// according to their stats.
pub struct ChunkQueryBuilder {
    placeholder_counter: usize,
    predicate_counter: usize,
    /// For each predicate, in order, whether the stats can prove its match
    proof_allowed: std::vec::IntoIter<bool>,

    joins: Vec<String>,
    /// [`MatchConditions::some`] of each predicate
    some: Vec<String>,
    /// [`MatchConditions::all`] of each predicate
    all: Vec<String>,
}

/// Conditions proving that a chunk matches a predicate.
struct MatchConditions {
    /// At least one row satisfies the predicate
    some: String,
    /// Every row of the chunk satisfies the predicate
    all: String,
}

impl ChunkQueryBuilder {
    /// Returns the SQL query and the values to bind, in placeholder order.
    ///
    /// The search is restricted to `on_topic_ids`, or covers every topic if the list is empty.
    ///
    /// # Errors
    ///
    /// Returns an error if a predicate has an empty `in` list, an `in` list with values of
    /// different types or not supported, or an empty `match` pattern.
    pub fn build(
        filter: query::OntologyPredicateGroup<query::Value>,
        on_topic_ids: Vec<i32>,
    ) -> Result<(String, Vec<query::Value>), query::Error> {
        // The list specifiers (`[?]`, `[!]`, `[N]`) change how DataFusion evaluates a predicate,
        // but are not part of the field passed to `compile_clause`: their match is never proven.
        let proves_allowed = filter
            .group
            .iter()
            .map(|p| p.ontology_field().field_path().specifier().is_none())
            .collect::<Vec<_>>();

        let mut qb_chunk = Self {
            placeholder_counter: 1,
            predicate_counter: 0,
            proof_allowed: proves_allowed.into_iter(),

            joins: Vec::new(),
            some: Vec::new(),
            all: Vec::new(),
        };

        let mut values = Vec::new();
        let mut candidates = Vec::new();
        if !on_topic_ids.is_empty() {
            let p = qb_chunk.consume_placeholder();
            candidates.push(format!("chunk.topic_id = ANY({p})"));
            values.push(query::Value::IntegerArray(
                on_topic_ids
                    .into_iter()
                    .map(|id| id as query::Integer)
                    .collect(),
            ));
        }

        let qr = query::ClausesCompiler::new()
            .ontology_predicate_group(filter, &mut qb_chunk)
            .compile()?;

        values.extend(qr.values);
        candidates.extend(qr.clauses);

        let join_clauses = qb_chunk.joins.join("\n");
        let candidate_clauses = if candidates.is_empty() {
            "TRUE".to_owned()
        } else {
            candidates.join("\n AND ")
        };

        let not_all_clauses = qb_chunk
            .all
            .iter()
            .map(|p_all| format!("(NOT ({p_all}))::int"))
            .collect::<Vec<_>>()
            .join(" + ");

        let all_or_some_clauses = qb_chunk
            .all
            .iter()
            .zip(qb_chunk.some)
            .map(|(p_all, p_some)| format!("(({p_all}) OR ({p_some}))"))
            .collect::<Vec<_>>()
            .join("\n AND ");

        let query = build_query(
            not_all_clauses,
            all_or_some_clauses,
            join_clauses,
            candidate_clauses,
        );

        Ok((query, values))
    }

    /// Adds the conditions of a predicate. With `None` its match is never proven.
    fn push_match_conditions(&mut self, clause: Option<MatchConditions>) {
        let cover_predicate = clause.unwrap_or_else(|| MatchConditions {
            some: "FALSE".to_owned(),
            all: "FALSE".to_owned(),
        });
        self.some.push(cover_predicate.some);
        self.all.push(cover_predicate.all);
    }

    fn consume_placeholder(&mut self) -> String {
        let p = format!("${}", self.placeholder_counter);
        self.placeholder_counter += 1;
        p
    }
}

/// Assembles the query of [`ChunkQueryBuilder`].
///
/// `surely_matches` is true when the stats prove that one row satisfies all the predicates: each
/// predicate holds on some row, and at most one (`not_all`) does not hold on every row. With two
/// such predicates, the matching rows could be different.
pub fn build_query(
    not_all: String,
    all_or_some: String,
    joins: String,
    candidates: String,
) -> String {
    format!(
        "SELECT chunk.topic_id, chunk.data_file, topic.serialization_format,
         (chunk.row_count > 0
            AND ({not_all} <= 1)
            AND {all_or_some}) as surely_matches
         FROM chunk_t chunk
         JOIN topic_t topic ON topic.topic_id = chunk.topic_id
         {joins}
         WHERE {candidates}"
    )
}

/// Builds the SQL condition checking that the chunk has numeric or textual stats for the column
/// `col_alias`.
fn stats_exist(col_alias: &str, null_check: &str) -> String {
    let numeric = format!(
        "SELECT 1 FROM column_chunk_numeric_t __stats__
             WHERE __stats__.column_id = {col_alias}.column_id AND __stats__.chunk_id = chunk.chunk_id {null_check}");

    let textual = format!("SELECT 1 FROM column_chunk_textual_t __stats__
             WHERE __stats__.column_id = {col_alias}.column_id AND __stats__.chunk_id = chunk.chunk_id {null_check}");
    format!("(EXISTS ({numeric}) OR EXISTS({textual}))")
}

/// Builds the SQL condition matching the column of an ontology field.
///
/// Splits `field` (`<tag>.<path>`) at the first `.` and binds the tag to `ptag`
/// and the path to `ppath`. Returns the condition on `__column__` and the values
/// to bind, in placeholder order.
///
/// ```ignore
/// let (cond, values) = column_match("imu.acceleration.x", "$1", "$2");
/// // cond:   "__column__.ontology_tag = $1 AND __column__.column_name = $2"
/// // values: [Text("imu"), Text("acceleration.x")]
/// ```
pub(super) fn column_match(field: &str, ptag: &str, ppath: &str) -> (String, Vec<query::Value>) {
    let (tag, path) = field.split_once('.').unwrap_or((field, ""));
    (
        format!("__column__.ontology_tag = {ptag} AND __column__.column_name = {ppath}"),
        vec![
            query::Value::Text(tag.to_owned()),
            query::Value::Text(path.to_owned()),
        ],
    )
}

fn join_column(alias: &str, field: &str, ptag: &str, ppath: &str) -> (String, Vec<query::Value>) {
    let (tag, path) = field.split_once('.').unwrap_or((field, ""));
    (
        format!(
            "JOIN column_t {alias} ON {alias}.ontology_tag = {ptag} AND {alias}.column_name = {ppath}"
        ),
        vec![
            query::Value::Text(tag.to_owned()),
            query::Value::Text(path.to_owned()),
        ],
    )
}

/// Builds the `JOIN` on the stats of the column `col_alias`, from the table for the type of `v`.
fn join_stats(col_alias: &str, stat_alias: &str, v: &query::Value) -> String {
    format!(
        "JOIN {} {stat_alias} ON {stat_alias}.column_id = {col_alias}.column_id AND {stat_alias}.chunk_id = chunk.chunk_id",
        StatsKind::from_value(v).table()
    )
}

#[derive(Clone, Copy, PartialEq)]
enum Comparison {
    Strict,
    NonStrict,
}

/// Returns true if comparing `v` with the stats in Postgres gives the answer DataFusion
/// gives on the rows of the chunk.
///
/// The stats are 64-bit floats, so integers from 2^53 on may be rounded, and Postgres treats
/// `-0.0` and `0.0` as equal while DataFusion does not. Both can only turn different values
/// into equal ones, so a strict comparison that holds on the stats also holds on the rows.
fn same_operand(v: &query::Value, cmp: Comparison) -> bool {
    const MAX_EXACT_FLOAT_INTEGER: u64 = 1 << 53;
    match v {
        query::Value::Integer(i) => {
            cmp == Comparison::Strict || (*i != 0 && i.unsigned_abs() < MAX_EXACT_FLOAT_INTEGER)
        }
        query::Value::Float(f) => !f.is_nan() && (cmp == Comparison::Strict || *f != 0.0),
        query::Value::Text(_) | query::Value::Boolean(_) => true,
        _ => false,
    }
}

/// Builds the [`MatchConditions`] of a predicate with operand `v`, `None` if the stats cannot
/// prove its match.
fn match_conditions(
    proof_allowed: bool,
    stat_alias: &str,
    v: &query::Value,
    op: Comparison,
    some: impl FnOnce(&str, &str) -> String,
    all: impl FnOnce(&str, &str) -> String,
) -> Option<MatchConditions> {
    if !proof_allowed || !same_operand(v, op) {
        return None;
    }

    let (min, max, some_guard, all_guard) = match StatsKind::from_value(v) {
        StatsKind::Numeric => (
            format!("{stat_alias}.min_value"),
            format!("{stat_alias}.max_value"),
            format!(
                "NOT {stat_alias}.is_list AND {stat_alias}.min_value <= {stat_alias}.max_value"
            ),
            format!(
                "NOT {stat_alias}.is_list AND {stat_alias}.null_count = 0 AND {stat_alias}.nan_count = 0"
            ),
        ),
        // DataFusion compares strings byte by byte, as the "C" collation does
        StatsKind::Textual => (
            format!(r#"{stat_alias}.min_value COLLATE "C""#),
            format!(r#"{stat_alias}.max_value COLLATE "C""#),
            format!("NOT {stat_alias}.is_list AND {stat_alias}.null_count < chunk.row_count"),
            format!("NOT {stat_alias}.is_list AND {stat_alias}.null_count = 0"),
        ),
    };

    Some(MatchConditions {
        some: format!("{some_guard} AND ({})", some(&min, &max)),
        all: format!("{all_guard} AND ({})", all(&min, &max)),
    })
}

impl query::CompileClause for ChunkQueryBuilder {
    fn compile_clause<V>(
        &mut self,
        field: &str,
        op: query::Op<V>,
    ) -> Result<query::CompiledClause, query::Error>
    where
        V: Into<query::Value> + query::IsSupportedOp,
    {
        let proof_allowed = self.proof_allowed.next().unwrap_or(false);
        let ptag = self.consume_placeholder();
        let ppath = self.consume_placeholder();

        let i = self.predicate_counter;
        self.predicate_counter += 1;
        let col_alias = format!("__column{i}__");
        let stat_alias = format!("__stats{i}__");
        let (col_join, col_values) = join_column(&col_alias, field, &ptag, &ppath);
        self.joins.push(col_join);

        let mut join_clause = None;
        let (candidate, cover, values) = match op {
            query::Op::Eq(v) => {
                let v = v.into();
                join_clause = Some(join_stats(&col_alias, &stat_alias, &v));
                match &v {
                    // Array equality cannot be pruned with scalar min/max stats; just
                    // check that the column exists in the chunk and let DataFusion filter.
                    query::Value::IntegerArray(_)
                    | query::Value::FloatArray(_)
                    | query::Value::TextArray(_)
                    | query::Value::BooleanArray(_) => ("TRUE".to_owned(), None, vec![]),
                    _ => {
                        let p = self.consume_placeholder();
                        let candidate_clause =
                            format!("{0}.min_value <= {p} AND {0}.max_value >= {p}", stat_alias);

                        let condition_clause = match_conditions(
                            proof_allowed,
                            &stat_alias,
                            &v,
                            Comparison::NonStrict,
                            |min, max| format!("{min} = {p} OR {max} = {p}"),
                            |min, max| format!("{min} = {p} AND {max} = {p}"),
                        );

                        (candidate_clause, condition_clause, vec![v])
                    }
                }
            }
            query::Op::Neq(v) => {
                let v = v.into();
                join_clause = Some(join_stats(&col_alias, &stat_alias, &v));
                match &v {
                    query::Value::IntegerArray(_)
                    | query::Value::FloatArray(_)
                    | query::Value::TextArray(_)
                    | query::Value::BooleanArray(_) => ("TRUE".to_owned(), None, vec![]),
                    _ => {
                        // Skip the chunk only when all its values equal `v`. The form
                        // `min < v OR max > v` would also skip the numeric chunks with only
                        // nulls or NaN, whose placeholder bounds have min > max.
                        let p = self.consume_placeholder();
                        let candidate_clause = format!(
                            "NOT ({0}.min_value = {p} AND {0}.max_value = {p})",
                            stat_alias
                        );
                        let condition_clause = match_conditions(
                            proof_allowed,
                            &stat_alias,
                            &v,
                            Comparison::Strict,
                            |min, max| format!("{min} <> {p} OR {max} <> {p}"),
                            |min, max| format!("{max} < {p} OR {min} > {p}"),
                        );

                        (candidate_clause, condition_clause, vec![v])
                    }
                }
            }
            query::Op::Leq(v) => {
                let v = v.into();
                join_clause = Some(join_stats(&col_alias, &stat_alias, &v));
                let p = self.consume_placeholder();
                let match_conditions = match_conditions(
                    proof_allowed,
                    &stat_alias,
                    &v,
                    Comparison::NonStrict,
                    |min, _| format!("{min} <= {p}"),
                    |_, max| format!("{max} <= {p}"),
                );
                let candidate_clause = format!("{stat_alias}.min_value <= {p}");
                (candidate_clause, match_conditions, vec![v])
            }
            query::Op::Geq(v) => {
                let v = v.into();
                join_clause = Some(join_stats(&col_alias, &stat_alias, &v));
                let p = self.consume_placeholder();
                let candidate_clause = format!("{stat_alias}.max_value >= {p}");
                let condition_clause = match_conditions(
                    proof_allowed,
                    &stat_alias,
                    &v,
                    Comparison::NonStrict,
                    |_, max| format!("{max} >= {p}"),
                    |min, _| format!("{min} >= {p}"),
                );
                (candidate_clause, condition_clause, vec![v])
            }
            query::Op::Lt(v) => {
                let v = v.into();
                join_clause = Some(join_stats(&col_alias, &stat_alias, &v));
                let p = self.consume_placeholder();
                let candidate_clause = format!("{stat_alias}.min_value < {p}");
                let condition_clause = match_conditions(
                    proof_allowed,
                    &stat_alias,
                    &v,
                    Comparison::Strict,
                    |min, _| format!("{min} < {p}"),
                    |_, max| format!("{max} < {p}"),
                );
                (candidate_clause, condition_clause, vec![v])
            }
            query::Op::Gt(v) => {
                let v = v.into();
                join_clause = Some(join_stats(&col_alias, &stat_alias, &v));
                let p = self.consume_placeholder();
                let candidate_clause = format!("{stat_alias}.max_value > {p}");
                let condition_clause = match_conditions(
                    proof_allowed,
                    &stat_alias,
                    &v,
                    Comparison::Strict,
                    |_, max| format!("{max} > {p}"),
                    |min, _| format!("{min} > {p}"),
                );
                (candidate_clause, condition_clause, vec![v])
            }

            query::Op::Ex => {
                let candidate_clause = stats_exist(&col_alias, "");
                (candidate_clause, None, vec![])
            }
            query::Op::Nex => {
                let candidate_clause = stats_exist(&col_alias, "AND __stats__.null_count > 0");
                (candidate_clause, None, vec![])
            }

            query::Op::Between(range) => {
                let vmin = range.min.into();
                let vmax = range.max.into();
                join_clause = Some(join_stats(&col_alias, &stat_alias, &vmin));
                let pmin = self.consume_placeholder();
                let pmax = self.consume_placeholder();
                let candidate_clause = format!(
                    "{0}.min_value <= {pmax} AND {0}.max_value >= {pmin}",
                    stat_alias
                );
                let condition_clause = if same_operand(&vmax, Comparison::NonStrict) {
                    match_conditions(
                        proof_allowed,
                        &stat_alias,
                        &vmin,
                        Comparison::NonStrict,
                        |min, max| {
                            format!(
                                "({min} >= {pmin} AND {min} <= {pmax}) OR ({max} >= {pmin} AND {max} <= {pmax})"
                            )
                        },
                        |min, max| format!("{min} >= {pmin} AND {max} <= {pmax}"),
                    )
                } else {
                    None
                };
                (candidate_clause, condition_clause, vec![vmin, vmax])
            }

            query::Op::Outside(range) => {
                let vmin = range.min.into();
                let vmax = range.max.into();
                join_clause = Some(join_stats(&col_alias, &stat_alias, &vmin));
                let pmin = self.consume_placeholder();
                let pmax = self.consume_placeholder();
                let candidate_clause = format!(
                    "({0}.min_value < {pmin} OR {0}.max_value > {pmax})",
                    stat_alias
                );

                let condition_clause = if same_operand(&vmax, Comparison::Strict) {
                    match_conditions(
                        proof_allowed,
                        &stat_alias,
                        &vmin,
                        Comparison::Strict,
                        |min, max| format!("{min} < {pmin} OR {max} > {pmax}"),
                        |min, max| format!("{max} < {pmin} OR {min} > {pmax}"),
                    )
                } else {
                    None
                };

                (candidate_clause, condition_clause, vec![vmin, vmax])
            }

            query::Op::In(items) => {
                let values: Vec<query::Value> = items.into_iter().map(Into::into).collect();

                if values.is_empty() {
                    return Err(query::Error::empty_in(field.to_owned()));
                }

                // Check if all the values inside array are of same type
                let first = std::mem::discriminant(&values[0]);
                if values.iter().any(|v| std::mem::discriminant(v) != first) {
                    return Err(query::Error::unsupported_op(field.into()));
                }

                let p = self.consume_placeholder();

                let (cast, array_value) = match &values[0] {
                    query::Value::Integer(_) => {
                        let arr: Vec<i64> = values
                            .iter()
                            .map(|v| match v {
                                query::Value::Integer(i) => *i,
                                _ => unreachable!(),
                            })
                            .collect();
                        // float8 because min and max are saved as float8
                        ("float8", query::Value::IntegerArray(arr))
                    }
                    query::Value::Float(_) => {
                        let arr: Vec<f64> = values
                            .iter()
                            .map(|v| match v {
                                query::Value::Float(f) => *f,
                                _ => unreachable!(),
                            })
                            .collect();
                        ("float8", query::Value::FloatArray(arr))
                    }
                    query::Value::Text(_) => {
                        let arr: Vec<String> = values
                            .iter()
                            .map(|v| match v {
                                query::Value::Text(t) => t.clone(),
                                _ => unreachable!(),
                            })
                            .collect();
                        ("text", query::Value::TextArray(arr))
                    }
                    query::Value::Boolean(_) => {
                        let arr: Vec<f64> = values
                            .iter()
                            .map(|v| match v {
                                query::Value::Boolean(b) => {
                                    if *b {
                                        1.0
                                    } else {
                                        0.0
                                    }
                                }
                                _ => unreachable!(),
                            })
                            .collect();
                        ("float8", query::Value::FloatArray(arr))
                    }
                    _ => return Err(query::Error::unsupported_op(field.into())),
                };

                join_clause = Some(join_stats(&col_alias, &stat_alias, &values[0]));
                let candidate_clause = format!(
                    "EXISTS (
                        SELECT 1 FROM UNNEST({p}::{cast}[]) AS v
                        WHERE {0}.min_value <= v AND {0}.max_value >= v
                    )",
                    stat_alias
                );

                let allowed = values
                    .iter()
                    .all(|v| same_operand(v, Comparison::NonStrict));
                let condition_clause = if allowed {
                    match_conditions(
                        proof_allowed,
                        &stat_alias,
                        &values[0],
                        Comparison::NonStrict,
                        |min, max| {
                            format!("{min} = ANY({p}::{cast}[]) OR {max} = ANY({p}::{cast}[])")
                        },
                        |min, max| format!("{min} = {max} AND {min} = ANY({p}::{cast}[])"),
                    )
                } else {
                    None
                };

                (candidate_clause, condition_clause, vec![array_value])
            }
            query::Op::Match(v) => {
                let v = v.into();
                join_clause = Some(join_stats(&col_alias, &stat_alias, &v));

                if let query::Value::Text(text) = &v
                    && text.is_empty()
                {
                    return Err(query::Error::empty_pattern(field.to_owned()));
                }

                // Regex cannot be pruned using [min_value, max_value] stats: even if the pattern
                // falls lexicographically within the range, the chunk may not contain any matching
                // value (e.g. range ["apple", "zebra"] tells us nothing about whether "truck.*"
                // matches any row). All chunks that have the column are kept; DataFusion filters
                // row-by-row at query execution time.
                ("TRUE".to_owned(), None, vec![])
            }
        };

        if let Some(jc) = join_clause {
            self.joins.push(jc);
        }

        self.push_match_conditions(cover);

        // The column placeholders are consumed first, so their values come first
        Ok(query::CompiledClause::new(
            candidate,
            col_values.into_iter().chain(values).collect(),
        ))
    }
}
