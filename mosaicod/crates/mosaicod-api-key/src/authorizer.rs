//! Authorization of the calls with the permissions of an API key.

use mosaicod_core::types::authorization::{
    AuthResource, Authorizer, Decision, Denial, Endpoint, FilterScope, LocatorFilter,
};

use crate::{Permission, Permissions};

/// The [`Authorizer`] of an API key: its permissions apply to every resource, so the whole
/// decision is taken by [`Authorizer::authorize_call`].
#[derive(Debug, Clone, Copy)]
pub struct PermissionsAuthorizer(pub Permissions);

impl Authorizer for PermissionsAuthorizer {
    fn authorize_call(&self, endpoint: Endpoint) -> Decision {
        let Some(permission) = required_permission(endpoint) else {
            return Decision::Allow;
        };

        let (granted, name) = match permission {
            Permission::Read => (self.0.can_read(), "READ"),
            Permission::Write => (self.0.can_write(), "WRITE"),
            Permission::Delete => (self.0.can_delete(), "DELETE"),
        };

        if granted {
            Decision::Allow
        } else {
            Decision::Deny(Denial::Unauthorized(format!(
                "provided API key does not have {name} permission to call the `{}` endpoint.",
                endpoint.name()
            )))
        }
    }

    fn authorize_resource(&self, _endpoint: Endpoint, _resource: AuthResource<'_>) -> Decision {
        Decision::Allow
    }

    fn locator_filter(&self, _endpoint: Endpoint, _scope: FilterScope) -> LocatorFilter {
        LocatorFilter::allow_all()
    }
}

/// Returns the API key permission `endpoint` requires, or `None` if it requires none.
fn required_permission(endpoint: Endpoint) -> Option<Permission> {
    match endpoint {
        Endpoint::ListFlights
        | Endpoint::GetFlightInfo
        | Endpoint::GetSchema
        | Endpoint::DoGet
        | Endpoint::Query
        | Endpoint::SequenceInfo
        | Endpoint::SequenceMetadata
        | Endpoint::SequenceNotificationList
        | Endpoint::TopicInfo
        | Endpoint::TopicMetadata
        | Endpoint::TopicNotificationList
        | Endpoint::TopicFilterClusterize
        | Endpoint::TopicFilterIntersect => Some(Permission::Read),

        Endpoint::DoPut
        | Endpoint::SequenceCreate
        | Endpoint::SequenceNotificationCreate
        | Endpoint::SessionCreate
        | Endpoint::SessionFinalize
        | Endpoint::TopicCreate
        | Endpoint::TopicNotificationCreate => Some(Permission::Write),

        Endpoint::SequenceDelete
        | Endpoint::SequenceNotificationPurge
        | Endpoint::SessionAbortByUuid
        | Endpoint::SessionAbortByLocator
        | Endpoint::TopicDelete
        | Endpoint::TopicNotificationPurge => Some(Permission::Delete),

        Endpoint::Info => None,
    }
}

#[cfg(test)]
mod tests {
    use mosaicod_core::types;

    use super::*;

    const ALL_ENDPOINTS: [Endpoint; 27] = [
        Endpoint::ListFlights,
        Endpoint::GetFlightInfo,
        Endpoint::GetSchema,
        Endpoint::DoGet,
        Endpoint::DoPut,
        Endpoint::Info,
        Endpoint::Query,
        Endpoint::SequenceCreate,
        Endpoint::SequenceDelete,
        Endpoint::SequenceInfo,
        Endpoint::SequenceMetadata,
        Endpoint::SequenceNotificationCreate,
        Endpoint::SequenceNotificationList,
        Endpoint::SequenceNotificationPurge,
        Endpoint::SessionCreate,
        Endpoint::SessionFinalize,
        Endpoint::SessionAbortByUuid,
        Endpoint::SessionAbortByLocator,
        Endpoint::TopicCreate,
        Endpoint::TopicDelete,
        Endpoint::TopicInfo,
        Endpoint::TopicMetadata,
        Endpoint::TopicNotificationCreate,
        Endpoint::TopicNotificationList,
        Endpoint::TopicNotificationPurge,
        Endpoint::TopicFilterClusterize,
        Endpoint::TopicFilterIntersect,
    ];

    #[test]
    fn info_needs_no_permission() {
        let authorizer = PermissionsAuthorizer(Permission::Read.into());
        assert_eq!(authorizer.authorize_call(Endpoint::Info), Decision::Allow);
    }

    /// The permission each endpoint requires, written out independently of
    /// [`required_permission`] to double-check the mapping.
    fn expected_permission(endpoint: Endpoint) -> Option<Permission> {
        match endpoint {
            Endpoint::ListFlights
            | Endpoint::GetFlightInfo
            | Endpoint::GetSchema
            | Endpoint::DoGet
            | Endpoint::Query
            | Endpoint::SequenceInfo
            | Endpoint::SequenceMetadata
            | Endpoint::SequenceNotificationList
            | Endpoint::TopicInfo
            | Endpoint::TopicMetadata
            | Endpoint::TopicNotificationList
            | Endpoint::TopicFilterClusterize
            | Endpoint::TopicFilterIntersect => Some(Permission::Read),

            Endpoint::DoPut
            | Endpoint::SequenceCreate
            | Endpoint::SequenceNotificationCreate
            | Endpoint::SessionCreate
            | Endpoint::SessionFinalize
            | Endpoint::TopicCreate
            | Endpoint::TopicNotificationCreate => Some(Permission::Write),

            Endpoint::SequenceDelete
            | Endpoint::SequenceNotificationPurge
            | Endpoint::SessionAbortByUuid
            | Endpoint::SessionAbortByLocator
            | Endpoint::TopicDelete
            | Endpoint::TopicNotificationPurge => Some(Permission::Delete),

            Endpoint::Info => None,
        }
    }

    #[test]
    fn each_permission_allows_only_its_endpoints() {
        for permission in [Permission::Read, Permission::Write, Permission::Delete] {
            let authorizer = PermissionsAuthorizer(permission.into());
            for endpoint in ALL_ENDPOINTS {
                let expected = match expected_permission(endpoint) {
                    None => true,
                    Some(required) => required == permission,
                };
                let allowed = authorizer.authorize_call(endpoint) == Decision::Allow;
                assert_eq!(allowed, expected, "{permission:?} on {endpoint:?}");
            }
        }
    }

    #[test]
    fn denial_names_the_permission_and_the_endpoint() {
        let authorizer = PermissionsAuthorizer(Permission::Read.into());
        let Decision::Deny(Denial::Unauthorized(reason)) =
            authorizer.authorize_call(Endpoint::SequenceCreate)
        else {
            panic!("sequence_create is allowed without the write permission");
        };
        assert_eq!(
            reason,
            "provided API key does not have WRITE permission to call the `sequence_create` endpoint."
        );
    }

    #[test]
    fn all_permissions_allow_every_endpoint() {
        let authorizer = PermissionsAuthorizer(Permissions::all());
        for endpoint in ALL_ENDPOINTS {
            assert_eq!(authorizer.authorize_call(endpoint), Decision::Allow);
        }
    }

    #[test]
    fn resources_are_always_allowed() {
        let authorizer = PermissionsAuthorizer(Permission::Read.into());
        let sequence: types::SequenceLocator = "sequence".parse().unwrap();
        let topic: types::TopicLocator = "sequence/topic".parse().unwrap();
        for endpoint in ALL_ENDPOINTS {
            assert_eq!(
                authorizer.authorize_resource(endpoint, AuthResource::Sequence(&sequence)),
                Decision::Allow
            );
            assert_eq!(
                authorizer.authorize_resource(endpoint, AuthResource::Topic(&topic)),
                Decision::Allow
            );
        }
    }
}
