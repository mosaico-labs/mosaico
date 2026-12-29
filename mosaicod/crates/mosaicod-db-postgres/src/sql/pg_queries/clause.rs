use mosaicod_query_model::{
    AggregatorError, Error, IsSupportedOp, OntologyPredicateGroup, Op, Value,
};

pub struct CompiledClause {
    pub clause: String,
    pub values: Vec<Value>,
}

impl CompiledClause {
    pub fn new(clause: String, values: Vec<Value>) -> Self {
        Self { clause, values }
    }

    pub fn into_parts(self) -> (String, Vec<Value>) {
        (self.clause, self.values)
    }
}

pub trait CompileClause {
    fn compile_clause<V>(&mut self, field: &str, op: Op<V>) -> Result<CompiledClause, Error>
    where
        V: Into<Value> + IsSupportedOp;
}

#[derive(Debug)]
pub struct CompilerResult {
    pub clauses: Vec<String>,
    pub values: Vec<Value>,
}

impl CompilerResult {
    fn new() -> Self {
        Self {
            clauses: Vec::new(),
            values: Vec::new(),
        }
    }
}

#[derive(Debug)]
pub struct ClausesCompiler {
    result: CompilerResult,
    error: Option<Error>,
}

impl ClausesCompiler {
    pub fn new() -> Self {
        Self {
            result: CompilerResult::new(),
            error: None,
        }
    }

    pub fn expr<F, V>(mut self, field: &str, op: Op<V>, formatter: &mut F) -> Self
    where
        V: Into<Value> + IsSupportedOp,
        F: CompileClause,
    {
        if self.error.is_some() {
            return self;
        }

        let result = formatter.compile_clause(field, op);
        if let Err(err) = result {
            self.error = Some(err);
            return self;
        }

        let (clause, mut values) = result.unwrap().into_parts();

        self.result.clauses.push(clause);
        self.result.values.append(&mut values);

        self
    }

    pub fn ontology_predicate_group<F, V>(
        mut self,
        filter: OntologyPredicateGroup<V>,
        formatter: &mut F,
    ) -> Self
    where
        V: Into<Value> + IsSupportedOp,
        F: CompileClause,
    {
        if self.error.is_some() {
            return self;
        }

        for predicate in filter.into_iter() {
            let (ontology_field, op, aggr) = predicate.into_parts();
            // Only plain predicates are allowed here: aggregated predicates must be split out with
            // `split_by_aggregator` and compiled by `TopicAggregateQueryBuilder`
            if aggr.is_some() {
                self.error = Some(Error::AggregatorError {
                    field: ontology_field.field_str(),
                    err: AggregatorError::UnexpectedAggregator,
                });
                return self;
            }
            self = self.expr(&ontology_field.field_str(), op, formatter);
        }

        self
    }

    pub fn compile(self) -> Result<CompilerResult, Error> {
        if let Some(error) = self.error {
            return Err(error);
        }

        Ok(self.result)
    }
}
