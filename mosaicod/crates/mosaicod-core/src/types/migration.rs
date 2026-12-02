//! Database migrations, as embedded in the binary and compared with the database.

/// A migration embedded in the binary.
#[derive(Debug, Clone)]
pub struct MigrationScript {
    pub version: i64,
    pub description: String,
    pub sql: String,
}

/// How a migration compares between the binary and the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrationState {
    /// Applied, and identical to the one embedded in the binary.
    Applied,
    /// Embedded in the binary, not applied yet.
    Pending,
    /// Applied, but not embedded in the binary: the database is newer than the binary.
    Unknown,
    /// Applied, but different from the one embedded in the binary.
    Modified,
    /// Started but never completed.
    Failed,
}

impl std::fmt::Display for MigrationState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = match self {
            Self::Applied => "applied",
            Self::Pending => "pending",
            Self::Unknown => "unknown",
            Self::Modified => "modified",
            Self::Failed => "failed",
        };
        write!(f, "{s}")
    }
}

/// The state of a single migration, see [`MigrationState`].
#[derive(Debug, Clone)]
pub struct MigrationStatus {
    pub version: i64,
    /// `None` for a migration unknown to the binary.
    pub description: Option<String>,
    pub state: MigrationState,
}
