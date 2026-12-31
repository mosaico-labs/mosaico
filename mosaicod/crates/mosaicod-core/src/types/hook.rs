use super::{SessionMetadata, Timestamp, TopicProperties};

/// An HTTP endpoint that mosaicod sends an event to. See `mosaicod hook`.
#[derive(Debug, Clone, PartialEq)]
pub struct Hook {
    pub id: i32,
    /// Normalized URL, as stored.
    pub url: String,
    pub created_at: Timestamp,
}

/// Something hooks are told about.
#[derive(Clone)]
pub enum HookEvent {
    /// A topic's upload finished and the topic is finalized.
    TopicUploaded(TopicProperties),
    /// A session was finalized.
    SessionUploaded(SessionMetadata),
}

impl HookEvent {
    /// The event's name, as sent to hooks.
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self {
            Self::TopicUploaded(_) => "topic_uploaded",
            Self::SessionUploaded(_) => "session_uploaded",
        }
    }
}
