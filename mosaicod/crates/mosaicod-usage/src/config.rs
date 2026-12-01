use mosaicod_core::types;

/// The OTLP/HTTP URL usage reports are posted to.
///
/// Debug builds report to a local collector instead (see `docker/devel`), so that
/// development runs never mix with the data of real installations.
const ENDPOINT: &str = if cfg!(debug_assertions) {
    "http://localhost:4318/v1/logs"
} else {
    "https://telemetry.mosaico.dev/v1/logs"
};

/// What [`UsageReporter::new`](crate::UsageReporter::new) needs.
pub struct Config {
    /// The OTLP/HTTP URL records are posted to.
    pub endpoint: String,

    /// Shared by every process connected to the same database. `None` when it couldn't be
    /// read: records then carry the nil UUID.
    pub installation_id: Option<types::Uuid>,

    /// This process's entry in the instance registry, as `mosaicod ps` shows it. Unique only
    /// within its installation.
    pub instance_id: i32,
}

impl Config {
    /// Reports to Mosaico's endpoint, or to the local collector in debug builds.
    pub fn new(installation_id: Option<types::Uuid>, instance_id: i32) -> Self {
        Self {
            endpoint: ENDPOINT.to_owned(),
            installation_id,
            instance_id,
        }
    }
}
