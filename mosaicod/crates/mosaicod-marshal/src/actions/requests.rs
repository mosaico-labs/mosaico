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
