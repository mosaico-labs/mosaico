//! Authorization of the requests: what a caller is allowed to do, on which resources.
//!
//! Every request is checked by an [`Authorizer`] in two steps: once as a whole, with
//! [`Authorizer::authorize_call`], before its content is validated, then once for each
//! sequence or topic it acts on, with [`Authorizer::authorize_resource`].

use std::collections::BTreeMap;

use super::{Glob, GlobPart, SequenceLocator, TopicLocator};

/// A server endpoint, as seen by an [`Authorizer`].
///
/// The list is not `#[non_exhaustive]`, so an [`Authorizer`] mapping every endpoint to its own
/// rules fails to compile when a new endpoint is added.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Endpoint {
    ListFlights,
    GetFlightInfo,
    GetSchema,
    DoGet,
    DoPut,
    Info,
    Query,
    SequenceCreate,
    SequenceDelete,
    SequenceInfo,
    SequenceMetadata,
    SequenceNotificationCreate,
    SequenceNotificationList,
    SequenceNotificationPurge,
    SessionCreate,
    SessionFinalize,
    /// `session_abort` of a session identified by its UUID.
    SessionAbortByUuid,
    /// `session_abort` of a session identified by its locator.
    SessionAbortByLocator,
    TopicCreate,
    TopicDelete,
    TopicInfo,
    TopicMetadata,
    TopicNotificationCreate,
    TopicNotificationList,
    TopicNotificationPurge,
    TopicFilterClusterize,
    TopicFilterIntersect,
}

impl Endpoint {
    /// Returns the endpoint name used by clients.
    pub fn name(self) -> &'static str {
        match self {
            Self::ListFlights => "list_flights",
            Self::GetFlightInfo => "get_flight_info",
            Self::GetSchema => "get_schema",
            Self::DoGet => "do_get",
            Self::DoPut => "do_put",
            Self::Info => "info",
            Self::Query => "query",
            Self::SequenceCreate => "sequence_create",
            Self::SequenceDelete => "sequence_delete",
            Self::SequenceInfo => "sequence_info",
            Self::SequenceMetadata => "sequence_metadata",
            Self::SequenceNotificationCreate => "sequence_notification_create",
            Self::SequenceNotificationList => "sequence_notification_list",
            Self::SequenceNotificationPurge => "sequence_notification_purge",
            Self::SessionCreate => "session_create",
            Self::SessionFinalize => "session_finalize",
            Self::SessionAbortByUuid | Self::SessionAbortByLocator => "session_abort",
            Self::TopicCreate => "topic_create",
            Self::TopicDelete => "topic_delete",
            Self::TopicInfo => "topic_info",
            Self::TopicMetadata => "topic_metadata",
            Self::TopicNotificationCreate => "topic_notification_create",
            Self::TopicNotificationList => "topic_notification_list",
            Self::TopicNotificationPurge => "topic_notification_purge",
            Self::TopicFilterClusterize => "topic_filter_clusterize",
            Self::TopicFilterIntersect => "topic_filter_intersect",
        }
    }
}

/// A resource a request acts on.
///
/// The session endpoints act on the parent sequence of the session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthResource<'a> {
    Sequence(&'a SequenceLocator),
    Topic(&'a TopicLocator),
}

impl std::fmt::Display for AuthResource<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Sequence(locator) => write!(f, "{locator}"),
            Self::Topic(locator) => write!(f, "{locator}"),
        }
    }
}

/// The outcome of an authorization check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    /// The call or the resource is allowed.
    Allow,
    /// The call or the resource is denied.
    Deny(Denial),
}

/// How a denial is reported to the caller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Denial {
    /// The caller is told it isn't authorized, with this message.
    ///
    /// The message must not name the resource: the resource checked can differ from the one the
    /// caller asked for, e.g. the parent sequence of a session.
    Unauthorized(String),
    /// The caller is answered as if the resource didn't exist, so it can't tell a resource it
    /// may not see from a missing one.
    ///
    /// [`Authorizer::authorize_call`] has no resource to hide: there it is reported as
    /// unauthorized, with a generic message.
    HideResource,
}

/// What a [`LocatorFilter`] of a listing or a search applies to.
///
/// A search asks for the filter of every scope its conditions use, and returns only the
/// resources that pass all of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum FilterScope {
    /// The sequences listed, and the sequences matched by their properties
    /// (name, creation time, etc...).
    Sequence,
    /// The sequences matched by their user metadata.
    SequenceMetadata,
    /// The topics returned, and the topics matched by their properties
    /// (name, creation time, ontology tag, serialization format, etc...).
    Topic,
    /// The topics matched by their user metadata.
    TopicMetadata,
    /// The topics matched by their data.
    TopicData,
}

impl FilterScope {
    /// Returns whether the filter of this scope applies to the locator of the sequences.
    /// Every scope applies either to the sequences or to the topics.
    pub fn applies_to_sequences(self) -> bool {
        match self {
            Self::Sequence | Self::SequenceMetadata => true,
            Self::Topic | Self::TopicMetadata | Self::TopicData => false,
        }
    }

    /// Returns whether the filter of this scope applies to the locator of the topics.
    /// Every scope applies either to the sequences or to the topics.
    pub fn applies_to_topics(self) -> bool {
        !self.applies_to_sequences()
    }
}

/// Which resources a listing or a search may return or match, by their locator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocatorFilter(LocatorFilterKind);

/// The form of a [`LocatorFilter`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LocatorFilterKind {
    /// Every resource.
    AllowAll,
    /// No resource.
    DenyAll,
    /// The resources whose locator matches at least one pattern of `allow` and none of `deny`.
    /// See [`LocatorFilter::patterns`] for the syntax of the patterns.
    Patterns {
        /// A locator must match one of these. Never empty by construction in a [`LocatorFilter`].
        allow: Vec<Glob>,
        /// A locator must match none of these.
        deny: Vec<Glob>,
    },
}

impl LocatorFilter {
    /// Returns a filter letting every resource through.
    pub fn allow_all() -> Self {
        Self(LocatorFilterKind::AllowAll)
    }

    /// Returns a filter letting no resource through.
    pub fn deny_all() -> Self {
        Self(LocatorFilterKind::DenyAll)
    }

    /// Returns a filter letting through the resources whose locator matches at least one
    /// pattern of `allow` and none of `deny`.
    ///
    /// The patterns are those of the `match` operator of a search (see [`Glob`]), and `*`
    /// matches `/` too. For example:
    /// - `run_*` matches every sequence whose name starts with `run_`.
    /// - `run_1/camera/*` every topic of `run_1` under `camera`.
    ///
    /// With no `allow` pattern the returned filter is [`Self::deny_all`], and with a `*` in `allow`
    /// and no `deny` pattern it is [`Self::allow_all`].
    pub fn patterns(allow: Vec<Glob>, deny: Vec<Glob>) -> Self {
        if allow.is_empty() {
            Self::deny_all()
        } else if deny.is_empty()
            && allow
                .iter()
                .any(|pattern| pattern.parts() == [GlobPart::AnyString])
        {
            Self::allow_all()
        } else {
            Self(LocatorFilterKind::Patterns { allow, deny })
        }
    }

    /// Returns the form of the filter.
    pub fn kind(&self) -> &LocatorFilterKind {
        &self.0
    }

    /// Returns whether the filter lets every resource through.
    pub fn allows_all(&self) -> bool {
        matches!(self.0, LocatorFilterKind::AllowAll)
    }

    /// Returns whether the filter lets no resource through.
    pub fn denies_all(&self) -> bool {
        matches!(self.0, LocatorFilterKind::DenyAll)
    }
}

/// The locator filters a search applies, one for each scope its conditions use: a resource is
/// returned or matched only if it passes all of them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LocatorFilters(BTreeMap<FilterScope, LocatorFilter>);

impl LocatorFilters {
    /// Returns the filters on the locator of the sequence.
    pub fn sequences(&self) -> impl Iterator<Item = &LocatorFilter> {
        self.0
            .iter()
            .filter(|(scope, _)| scope.applies_to_sequences())
            .map(|(_, filter)| filter)
    }

    /// Returns the filters on the locator of the topics.
    pub fn topics(&self) -> impl Iterator<Item = &LocatorFilter> {
        self.0
            .iter()
            .filter(|(scope, _)| scope.applies_to_topics())
            .map(|(_, filter)| filter)
    }

    /// Returns whether the filters let every resource through: every filter does, or there is
    /// none.
    pub fn allows_all(&self) -> bool {
        self.0.values().all(LocatorFilter::allows_all)
    }

    /// Returns whether the filters let no resource through: some filter lets none through, so
    /// the search can't match anything.
    pub fn denies_all(&self) -> bool {
        self.0.values().any(LocatorFilter::denies_all)
    }
}

impl FromIterator<(FilterScope, LocatorFilter)> for LocatorFilters {
    fn from_iter<I: IntoIterator<Item = (FilterScope, LocatorFilter)>>(iter: I) -> Self {
        Self(iter.into_iter().collect())
    }
}

/// Decides what the caller of a request is allowed to do.
///
/// An authorizer is built for each request by an authenticator, from the caller's credentials.
pub trait Authorizer: Send + Sync {
    /// Checks a call as a whole, before its content is validated.
    fn authorize_call(&self, endpoint: Endpoint) -> Decision;

    /// Checks one resource a call acts on. Called after [`Self::authorize_call`] allowed the
    /// call, once for each sequence or topic the call reads, writes or deletes.
    fn authorize_resource(&self, endpoint: Endpoint, resource: AuthResource<'_>) -> Decision;

    /// Returns the resources of `scope` that a listing or a search may return or match.
    ///
    /// Used by the endpoints that return lists ([`Endpoint::ListFlights`],
    /// [`Endpoint::Query`]) instead of [`Self::authorize_resource`], so the resources are
    /// filtered by the search itself and a page is never cut short. A resource the caller may
    /// not see must not pass the filter of [`FilterScope::Sequence`] or [`FilterScope::Topic`].
    /// Called after [`Self::authorize_call`] allowed the call.
    fn locator_filter(&self, endpoint: Endpoint, scope: FilterScope) -> LocatorFilter;
}

/// Allows every call and every resource.
pub struct AllowAllAuthorizer;

impl Authorizer for AllowAllAuthorizer {
    fn authorize_call(&self, _endpoint: Endpoint) -> Decision {
        Decision::Allow
    }

    fn authorize_resource(&self, _endpoint: Endpoint, _resource: AuthResource<'_>) -> Decision {
        Decision::Allow
    }

    fn locator_filter(&self, _endpoint: Endpoint, _scope: FilterScope) -> LocatorFilter {
        LocatorFilter::allow_all()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn globs(patterns: &[&str]) -> Vec<Glob> {
        patterns.iter().map(|p| p.parse().unwrap()).collect()
    }

    #[test]
    fn patterns_without_allow_deny_all() {
        let filter = LocatorFilter::patterns(vec![], globs(&["run_*"]));
        assert_eq!(filter, LocatorFilter::deny_all());
        assert!(filter.denies_all());
    }

    #[test]
    fn patterns_allowing_any_locator_allow_all() {
        for allow in [&["run_*", "*"][..], &["**"]] {
            let filter = LocatorFilter::patterns(globs(allow), vec![]);
            assert_eq!(filter, LocatorFilter::allow_all());
            assert!(filter.allows_all());
        }
    }

    #[test]
    fn patterns_restricting_some_locators_are_kept() {
        for (allow, deny) in [(&["*"][..], &["run_9"][..]), (&["run_*"], &[])] {
            let filter = LocatorFilter::patterns(globs(allow), globs(deny));
            assert_eq!(
                filter.kind(),
                &LocatorFilterKind::Patterns {
                    allow: globs(allow),
                    deny: globs(deny),
                }
            );
            assert!(!filter.allows_all() && !filter.denies_all());
        }
    }
}
