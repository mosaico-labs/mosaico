// Empty request.
use mosaicod_core::types;
pub use mosaicod_proto::v1::core::Empty;
// ////////////////////////////////////////////////////////////////////////////
// Notifications
// ////////////////////////////////////////////////////////////////////////////
/// Generic request message used to create notifications.
pub use mosaicod_proto::v1::requests::NotificationCreate;
/// Request used to locate a specific resource by name.
pub use mosaicod_proto::v1::requests::ResourceLocator;
/// Request used to locate several resources of the same kind by name.
pub use mosaicod_proto::v1::requests::ResourceLocators;
// ////////////////////////////////////////////////////////////////////////////
// Sequence
// ////////////////////////////////////////////////////////////////////////////
/// Specialized message used to create a new sequence in the platform.
pub use mosaicod_proto::v1::requests::SequenceCreate;
// ////////////////////////////////////////////////////////////////////////////
// Session
// ////////////////////////////////////////////////////////////////////////////
/// Request used to identify a session with its uuid.
pub use mosaicod_proto::v1::requests::SessionUuid;
/// Parameters for filtering a single topic by ontology and timestamp range,
/// then clustering matching timestamps by a time-gap threshold. Reused
/// (nested) inside [`TopicFilterIntersect::topics`], and directly as the
/// `topic_filter_clusterize` action's own request payload.
pub use mosaicod_proto::v1::requests::TopicClusterizeParams;
// ////////////////////////////////////////////////////////////////////////////
// Topic
// ////////////////////////////////////////////////////////////////////////////
pub use mosaicod_proto::v1::requests::TopicCreate;
/// Request used to abort an open session, identified by its uuid or by its locator.
pub use mosaicod_proto::v1::requests::{SessionAbort, session_abort};
use mosaicod_query as query;

/// Converts a [`SessionAbort`] request into the session to abort.
///
/// Returns an error if neither a UUID nor a locator is set, or if the one set is not valid.
pub fn session_abort_target(
    value: SessionAbort,
) -> Result<types::SessionAbortTarget, crate::Error> {
    use session_abort::Target;

    match value.target {
        Some(Target::SessionUuid(uuid)) => uuid
            .parse()
            .map(types::SessionAbortTarget::Uuid)
            .map_err(|_| {
                crate::Error::DeserializationError(format!("invalid session UUID `{uuid}`"))
            }),
        Some(Target::SessionLocator(locator)) => locator
            .parse()
            .map(types::SessionAbortTarget::Locator)
            .map_err(|_| {
                crate::Error::DeserializationError(format!("invalid session locator `{locator}`"))
            }),
        None => Err(crate::Error::DeserializationError(
            "a session UUID or a session locator is required".to_owned(),
        )),
    }
}

/// Extracts the locators of a batch request, without duplicates and in request order.
///
/// Returns an error if there are no locators or more than [`MAX_BATCH_LOCATORS`].
///
/// [`MAX_BATCH_LOCATORS`]: mosaicod_core::constants::MAX_BATCH_LOCATORS
pub fn batch_locators(value: ResourceLocators) -> Result<Vec<String>, crate::Error> {
    use mosaicod_core::constants::MAX_BATCH_LOCATORS;

    let mut seen = std::collections::HashSet::new();
    let locators: Vec<String> = value
        .locators
        .into_iter()
        .filter(|locator| seen.insert(locator.clone()))
        .collect();

    if locators.is_empty() {
        return Err(crate::Error::DeserializationError(
            "at least one locator is required".to_owned(),
        ));
    }

    if locators.len() > MAX_BATCH_LOCATORS {
        return Err(crate::Error::DeserializationError(format!(
            "at most {MAX_BATCH_LOCATORS} locators are allowed, got {}",
            locators.len()
        )));
    }

    Ok(locators)
}

/// Converts `TopicClusterizeParams.ontology` into a [`query::OntologyFilter`], an
/// absent filter is treated as an empty one.
pub fn topic_clusterize_ontology(
    value: &TopicClusterizeParams,
) -> Result<query::OntologyFilter, crate::Error> {
    crate::ontology_filter_from_proto(value.ontology.clone().unwrap_or_default())
}

/// Typed query filter carried by [`Query`].
pub use mosaicod_proto::v1::query::Filter as QueryFilter;
// ////////////////////////////////////////////////////////////////////////////
// Query
// ////////////////////////////////////////////////////////////////////////////
/// `query` action's request payload, carrying a typed query filter.
pub use mosaicod_proto::v1::requests::Query;
pub use mosaicod_proto::v1::requests::TopicFilterIntersect;

/// Extracts the query filter, an absent filter is treated as an empty one.
pub fn query_filter(value: Query) -> QueryFilter {
    value.filter.unwrap_or_default()
}

// ////////////////////////////////////////////////////////////////////////////
// Metadata schema
// ////////////////////////////////////////////////////////////////////////////
/// `metadata_schema` action's request payload.
pub use mosaicod_proto::v1::requests::MetadataSchema;

/// Converts a [`MetadataSchema`] request into the scope and the filter. An absent filter
/// becomes an empty one, which matches everything.
///
/// # Errors
///
/// Returns an error if the scope is missing or unknown, or if the filter is not valid or has
/// ontology predicates.
pub fn metadata_schema_params(
    value: MetadataSchema,
) -> Result<(types::MetadataScope, query::Filter), crate::Error> {
    use mosaicod_proto::v1::requests::metadata_schema::Scope;

    let scope = match Scope::try_from(value.scope) {
        Ok(Scope::Sequence) => types::MetadataScope::Sequence,
        Ok(Scope::Topic) => types::MetadataScope::Topic,
        Ok(Scope::Unspecified) | Err(_) => {
            return Err(crate::Error::DeserializationError(
                "a scope is required".to_owned(),
            ));
        }
    };

    let filter = value.filter.unwrap_or_default();
    if filter
        .ontology
        .as_ref()
        .is_some_and(|o| !o.predicates.is_empty())
    {
        return Err(crate::Error::DeserializationError(
            "ontology filters are not supported".to_owned(),
        ));
    }

    Ok((scope, crate::query_filter_from_proto(filter)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target(
        target: Option<session_abort::Target>,
    ) -> Result<types::SessionAbortTarget, crate::Error> {
        session_abort_target(SessionAbort { target })
    }

    #[test]
    fn session_abort_target_by_uuid() {
        let uuid = types::Uuid::new();
        let res = target(Some(session_abort::Target::SessionUuid(uuid.to_string())));
        assert!(matches!(res, Ok(types::SessionAbortTarget::Uuid(u)) if u == uuid));
    }

    #[test]
    fn session_abort_target_by_locator() {
        let res = target(Some(session_abort::Target::SessionLocator(
            "my_sequence:01M90B7CMT5198PRK29HF4SHS3".to_owned(),
        )));
        assert!(matches!(
            res,
            Ok(types::SessionAbortTarget::Locator(l)) if l.to_string() == "my_sequence:01M90B7CMT5198PRK29HF4SHS3"
        ));
    }

    fn locators(locators: &[&str]) -> ResourceLocators {
        ResourceLocators {
            locators: locators.iter().map(|l| (*l).to_owned()).collect(),
        }
    }

    #[test]
    fn batch_locators_removes_duplicates_keeping_order() {
        let res = batch_locators(locators(&["b", "a", "b", "c", "a"])).unwrap();
        assert_eq!(res, ["b", "a", "c"]);
    }

    #[test]
    fn batch_locators_rejects_empty_and_oversized_batches() {
        use mosaicod_core::constants::MAX_BATCH_LOCATORS;

        assert!(batch_locators(locators(&[])).is_err());

        let max: Vec<String> = (0..MAX_BATCH_LOCATORS).map(|i| i.to_string()).collect();
        let too_many: Vec<String> = (0..=MAX_BATCH_LOCATORS).map(|i| i.to_string()).collect();
        assert!(batch_locators(ResourceLocators { locators: max }).is_ok());
        assert!(batch_locators(ResourceLocators { locators: too_many }).is_err());
    }

    #[test]
    fn session_abort_target_invalid() {
        for request in [
            None,
            Some(session_abort::Target::SessionUuid("not-a-uuid".to_owned())),
            Some(session_abort::Target::SessionLocator(
                "not a locator".to_owned(),
            )),
        ] {
            assert!(matches!(
                target(request),
                Err(crate::Error::DeserializationError(_))
            ));
        }
    }
}
