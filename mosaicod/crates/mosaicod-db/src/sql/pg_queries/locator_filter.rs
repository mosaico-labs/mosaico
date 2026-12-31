//! Locator filters applied by the queries that list or search resources.

use mosaicod_core::types::authorization::{LocatorFilter, LocatorFilterKind};
use mosaicod_query as query;
use sqlx::postgres::PgArguments;

use crate::core::DatabaseType;

/// The patterns of a [`LocatorFilter`] that lets some resource through, ready to be bound to a
/// query: the allow patterns converted into one regular expression, and the deny patterns into
/// another, both anchored to match the whole locator.
///
/// Joining keeps the number of regular expressions of a query small whatever the number of
/// patterns: the database compiles each one once, and caches only a few of them.
///
/// A locator passes if it matches `allow`, or `allow` is `None`, and it doesn't match `deny`,
/// or `deny` is `None`.
#[derive(Debug, Default)]
pub(super) struct LocatorPatterns {
    pub allow: Option<String>,
    pub deny: Option<String>,
}

impl LocatorPatterns {
    /// Returns the patterns of `filter`, or `None` if it lets no resource through.
    pub fn new(filter: &LocatorFilter) -> Option<Self> {
        match filter.kind() {
            LocatorFilterKind::AllowAll => Some(Self::default()),
            LocatorFilterKind::DenyAll => None,
            LocatorFilterKind::Patterns { allow, deny } => Some(Self {
                allow: query::globs_to_regex(allow),
                deny: query::globs_to_regex(deny),
            }),
        }
    }

    /// Returns the SQL condition applying the patterns to `column`, with the allow pattern
    /// bound to the placeholder `allow` and the deny pattern to `deny`.
    fn condition(column: &str, allow: usize, deny: usize) -> String {
        format!(
            "(${allow}::text IS NULL OR {column} ~ ${allow}::text) \
             AND (${deny}::text IS NULL OR {column} !~ ${deny}::text)"
        )
    }
}

/// The SQL conditions applying locator filters to a column, with the patterns to bind to them.
#[derive(Debug, Default)]
pub(super) struct LocatorClauses {
    /// One condition for each filter that doesn't let every resource through.
    pub clauses: Vec<String>,
    /// The patterns of the conditions, in the order of their placeholders.
    patterns: Vec<LocatorPatterns>,
}

/// Compiles `filters` into SQL conditions on `column`, numbering their placeholders with
/// `placeholder`. A filter that lets every resource through adds no condition.
///
/// Returns `None` if some filter lets no resource through, so the statement can match nothing.
pub(super) fn compile_locator_filters<'a>(
    column: &str,
    filters: impl IntoIterator<Item = &'a LocatorFilter>,
    mut placeholder: query::Placeholder,
) -> Option<LocatorClauses> {
    let mut compiled = LocatorClauses::default();
    for filter in filters.into_iter().filter(|filter| !filter.allows_all()) {
        let patterns = LocatorPatterns::new(filter)?;
        let allow = placeholder.consume();
        let deny = placeholder.consume();
        compiled
            .clauses
            .push(LocatorPatterns::condition(column, allow, deny));
        compiled.patterns.push(patterns);
    }
    Some(compiled)
}

/// Binds the patterns of compiled locator filters to a statement, in order.
pub(super) fn bind_locator_patterns(
    mut statement: sqlx::query::Query<'_, DatabaseType, PgArguments>,
    compiled: LocatorClauses,
) -> sqlx::query::Query<'_, DatabaseType, PgArguments> {
    for patterns in compiled.patterns {
        statement = statement.bind(patterns.allow).bind(patterns.deny);
    }
    statement
}

#[cfg(test)]
mod tests {
    use mosaicod_core::types::Glob;

    use super::*;

    fn globs(patterns: &[&str]) -> Vec<Glob> {
        patterns.iter().map(|p| p.parse().unwrap()).collect()
    }

    #[test]
    fn allow_all_has_no_patterns() {
        let patterns = LocatorPatterns::new(&LocatorFilter::allow_all()).unwrap();
        assert_eq!(patterns.allow, None);
        assert_eq!(patterns.deny, None);
    }

    #[test]
    fn deny_all_lets_nothing_through() {
        assert!(LocatorPatterns::new(&LocatorFilter::deny_all()).is_none());
    }

    #[test]
    fn patterns_are_converted_joined_and_anchored() {
        let filter = LocatorFilter::patterns(globs(&["run_*", "demo/cam?"]), globs(&["run_#"]));
        let patterns = LocatorPatterns::new(&filter).unwrap();
        assert_eq!(
            patterns.allow.as_deref(),
            Some("(?s)^(?:run_.*|demo/cam.)$")
        );
        assert_eq!(patterns.deny.as_deref(), Some("(?s)^(?:run_[0-9])$"));
    }

    #[test]
    fn regex_syntax_in_patterns_is_literal() {
        let filter = LocatorFilter::patterns(globs(&["run_1)|(.*"]), vec![]);
        let patterns = LocatorPatterns::new(&filter).unwrap();
        assert_eq!(
            patterns.allow.as_deref(),
            Some(r"(?s)^(?:run_1\)\|\(\..*)$")
        );
    }

    #[test]
    fn no_deny_pattern_denies_nothing() {
        let filter = LocatorFilter::patterns(globs(&["run_*"]), vec![]);
        let patterns = LocatorPatterns::new(&filter).unwrap();
        assert_eq!(patterns.deny, None);
    }

    #[test]
    fn compiled_filters_skip_all_and_continue_the_placeholders() {
        let mut placeholder = query::Placeholder::new();
        placeholder.consume();
        let filters = [
            LocatorFilter::allow_all(),
            LocatorFilter::patterns(globs(&["run_*"]), vec![]),
        ];

        let compiled = compile_locator_filters("col", &filters, placeholder.clone()).unwrap();

        assert_eq!(
            compiled.clauses,
            vec![LocatorPatterns::condition("col", 2, 3)]
        );
        assert_eq!(compiled.patterns.len(), 1);
        assert_eq!(placeholder.current(), 4);
    }

    #[test]
    fn compiled_filters_letting_nothing_through_match_nothing() {
        let filters = [LocatorFilter::allow_all(), LocatorFilter::deny_all()];
        assert!(compile_locator_filters("col", &filters, query::Placeholder::new()).is_none());
    }
}
