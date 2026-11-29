/// A migration embedded in the binary.
#[derive(Debug, Clone)]
pub struct MigrationRecord {
    pub version: i64,
    pub description: String,
    pub sql: String,
    pub checksum: Vec<u8>,
}

/// A migration applied to the database.
#[derive(Debug, Clone)]
pub struct AppliedMigrationRecord {
    pub version: i64,
    pub checksum: Vec<u8>,
    /// Started but never completed.
    pub dirty: bool,
}
