//! The pieces of the command line shared by every mosaicod binary.
//!
//! Each binary defines its own CLI with clap: it flattens [`GlobalArgs`] and the command
//! groups of [`crate::command`] it wants ([`crate::command::ServiceCommands`],
//! [`crate::command::UtilityCommands`]) into it, adds its own commands, and hands the
//! parsed command line to [`start`] through [`CommandLine`]. Every command implements
//! [`Execute`].

use std::process::ExitCode;
use std::sync::Arc;

use clap::Args;
use mosaicod_config::{self as config, default};
use mosaicod_core::{self as core, error::PublicResult as Result};
use mosaicod_db as db;
use mosaicod_grpc as grpc;
use mosaicod_log as log;
use tracing::debug;

use crate::{common, print};

/// The flags every mosaicod binary accepts, to add to its CLI with `#[command(flatten)]`.
#[derive(Args, Debug)]
pub struct GlobalArgs {
    /// Path to a config.toml file. Defaults to MOSAICOD_CONFIG_FILE, then
    /// $XDG_CONFIG_HOME/mosaicod/config.toml (or ~/.config/mosaicod/config.toml),
    /// then /etc/mosaicod/config.toml, then no config file.
    #[arg(long, global = true)]
    pub config: Option<std::path::PathBuf>,

    /// Set the log output format. Defaults to MOSAICOD_LOG_FORMAT, then `pretty`.
    #[arg(long, global = true)]
    pub log_format: Option<log::Format>,

    /// Set the log level. Defaults to MOSAICOD_LOG_LEVEL, then `warning`.
    #[arg(long, global = true)]
    pub log_level: Option<log::Level>,
}

/// A function that is called when a command connects to the database. The function receives
/// the connected database as its argument.
///
/// To use it, set [`Context::on_connect`].
pub type OnConnect = Arc<dyn Fn(&db::Database) + Send + Sync>;

/// What the command being run gets from the binary.
pub struct Context {
    pub is_json_output: bool,
    pub grpc_layer: Option<grpc::Layer>,
    /// Authenticates the requests of the server in place of the API keys, whatever the
    /// configuration says about them.
    pub authenticator: Option<grpc::AuthenticatorFactory>,
    /// Each service command calls this function once, after connecting to the database and
    /// running the migrations.
    ///
    /// For example, a binary can set this function to monitor the database connections with
    /// [`db::Database::pool_status`].
    pub on_connect: Option<OnConnect>,
}

impl Context {
    pub fn new(log_settings: LogSettings) -> Self {
        Self {
            is_json_output: matches!(log_settings.format, log::Format::Json),
            grpc_layer: None,
            authenticator: None,
            on_connect: None,
        }
    }

    /// Calls the [`Context::on_connect`] function with `db`. Does nothing if the binary has not
    /// set that function.
    pub(crate) fn connected(&self, db: &db::Database) {
        if let Some(on_connect) = &self.on_connect {
            on_connect(db);
        }
    }
}

/// The log format and level of a run.
#[derive(Debug, Clone, Copy)]
pub struct LogSettings {
    pub format: log::Format,
    pub level: log::Level,
}

/// A command of a mosaicod binary, run by [`start`] once the process is set up.
///
/// A binary implements it for its own enum of commands, delegating each variant to the
/// command it holds.
pub trait Execute {
    fn execute(self, ctx: &Context) -> Result<()>;
}

/// The parsed command line of a mosaicod binary, handed to [`start`]: its global flags
/// and the command to run.
pub trait CommandLine {
    type Command: Execute;

    fn into_parts(self) -> (GlobalArgs, Self::Command);
}

/// Runs the command parsed from the command line: [`prepare`]s the process, sets up the
/// logger with [`init_logger`], then executes the command. On error, prints it and returns a
/// failure exit code.
pub fn start(config: config::ConfigBuilder, cli: impl CommandLine) -> ExitCode {
    let (args, command) = cli.into_parts();

    let result = prepare(config, &args).and_then(|log_settings| {
        init_logger(log_settings, Vec::new())?;
        command.execute(&Context::new(log_settings))
    });

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            print::error(e);
            ExitCode::FAILURE
        }
    }
}

/// Prepares the process to run a command: pins the startup time, loads the configuration
/// from the sources of `config` and sets up the logger.
pub fn prepare(config: config::ConfigBuilder, args: &GlobalArgs) -> Result<LogSettings> {
    common::pin_startup_time();

    common::load_config(config, args.config.as_deref())?;

    let params = default::params();
    let log_settings = LogSettings {
        format: args.log_format.unwrap_or(params.log_format.value),
        level: args.log_level.unwrap_or(params.log_level.value),
    };

    print::set_colors(log_settings.format);

    Ok(log_settings)
}

/// Sets up the logger of the process, plus `layers`, then logs the parameters at debug level.
pub fn init_logger(log_settings: LogSettings, layers: Vec<log::Layer>) -> Result<()> {
    log::init(log_settings.format, log_settings.level, layers)
        .map_err(|e| core::Error::internal(Some(format!("unable to set up the logger: {e}"))))?;

    debug!("{:#?}", default::params());

    Ok(())
}
