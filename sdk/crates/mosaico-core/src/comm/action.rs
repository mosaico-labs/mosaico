//! The names of the actions of the server: the calls that manage sequences, sessions and topics,
//! run queries and handle notifications.

use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ActionKind {
    Info,
    Query,
    SequenceCreate,
    SequenceDelete,
    SequenceInfo,
    SequenceMetadata,
    SequenceNotificationCreate,
    SequenceNotificationList,
    SequenceNotificationPurge,
    SessionAbort,
    SessionCreate,
    SessionFinalize,
    TopicCreate,
    TopicDelete,
    TopicFilterClusterize,
    TopicFilterIntersect,
    TopicInfo,
    TopicMetadata,
    TopicNotificationCreate,
    TopicNotificationList,
    TopicNotificationPurge,
}

impl ActionKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Info => "info",
            Self::Query => "query",
            Self::SequenceCreate => "sequence_create",
            Self::SequenceDelete => "sequence_delete",
            Self::SequenceInfo => "sequence_info",
            Self::SequenceMetadata => "sequence_metadata",
            Self::SequenceNotificationCreate => "sequence_notification_create",
            Self::SequenceNotificationList => "sequence_notification_list",
            Self::SequenceNotificationPurge => "sequence_notification_purge",
            Self::SessionAbort => "session_abort",
            Self::SessionCreate => "session_create",
            Self::SessionFinalize => "session_finalize",
            Self::TopicCreate => "topic_create",
            Self::TopicDelete => "topic_delete",
            Self::TopicFilterClusterize => "topic_filter_clusterize",
            Self::TopicFilterIntersect => "topic_filter_intersect",
            Self::TopicInfo => "topic_info",
            Self::TopicMetadata => "topic_metadata",
            Self::TopicNotificationCreate => "topic_notification_create",
            Self::TopicNotificationList => "topic_notification_list",
            Self::TopicNotificationPurge => "topic_notification_purge",
        }
    }
}

impl fmt::Display for ActionKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
