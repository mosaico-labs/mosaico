use mosaicod_core::types;
use reqwest::Url;

/// What [`UsageReporter::new`](crate::UsageReporter::new) needs.
pub struct Config {
    /// The OTLP/HTTP URL records are posted to.
    pub endpoint: Url,

    /// The build of mosaicod that is running, see
    /// [`Params::edition`](mosaicod_config::default::Params::edition).
    pub edition: &'static str,

    /// Shared by every process connected to the same database. `None` when it couldn't be
    /// read: records then carry the nil UUID.
    pub installation_id: Option<types::Uuid>,

    /// When the installation was created. `None` when it couldn't be read.
    pub installation_creation_time: Option<jiff::Timestamp>,

    /// This process's entry in the instance registry, as `mosaicod ps` shows it. Unique only
    /// within its installation.
    pub instance_id: i32,

    /// When this process registered in the instance registry.
    pub instance_creation_time: jiff::Timestamp,

    /// The name of the operating system, or of the distribution on Linux, such as `Ubuntu`.
    /// `None` when it couldn't be read.
    pub os_name: Option<String>,

    /// The version of the operating system, or of the distribution on Linux, such as `24.04`.
    /// `None` when it couldn't be read.
    pub os_version: Option<String>,
}
