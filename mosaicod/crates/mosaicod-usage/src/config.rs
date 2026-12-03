use mosaicod_core::types;
use reqwest::Url;

/// What [`UsageReporter::new`](crate::UsageReporter::new) needs.
pub struct Config {
    /// The OTLP/HTTP URL records are posted to.
    pub endpoint: Url,

    /// Shared by every process connected to the same database. `None` when it couldn't be
    /// read: records then carry the nil UUID.
    pub installation_id: Option<types::Uuid>,

    /// This process's entry in the instance registry, as `mosaicod ps` shows it. Unique only
    /// within its installation.
    pub instance_id: i32,
}
