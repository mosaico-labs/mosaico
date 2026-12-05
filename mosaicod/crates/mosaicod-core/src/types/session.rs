#[derive(Clone)]
pub struct SessionMetadata {
    pub locator: super::SessionLocator,
    pub topics: Vec<super::TopicLocator>,
    pub created_at: super::Timestamp,
    pub completed_at: Option<super::Timestamp>,
}

/// The session to abort, identified with either its UUID or its locator.
#[derive(Debug, Clone)]
pub enum SessionAbortTarget {
    Uuid(super::Uuid),
    Locator(super::SessionLocator),
}

impl std::fmt::Display for SessionAbortTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Uuid(uuid) => write!(f, "session with UUID {uuid}"),
            Self::Locator(locator) => write!(f, "{locator}"),
        }
    }
}
