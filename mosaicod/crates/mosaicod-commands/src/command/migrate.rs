use std::sync::Arc;

use clap::Subcommand;
use owo_colors::OwoColorize;
use mosaicod_config::default;
use mosaicod_core::{self as core, error::PublicResult as Result, types};
use mosaicod_db as db;
use mosaicod_facade as facade;
use mosaicod_query as query;

use crate::print::{TableRow, print_table};
use crate::{Context, Execute, common};

/// Manage the database migrations.
#[derive(Subcommand, Debug)]
pub enum Migrate {
    /// Apply the pending migrations.
    Apply,

    /// List the applied and pending migrations. Exits with an error if a migration is pending.
    Status,

    /// Print the SQL of the pending migrations, without applying them.
    Show,
}

impl Execute for Migrate {
    fn execute(self, _ctx: &Context) -> Result<()> {
        match self {
            Self::Apply => apply(),
            Self::Status => status(),
            Self::Show => show(),
        }
    }
}

fn apply() -> Result<()> {
    Err(core::Error::unimplemented().into())
}

fn status() -> Result<()> {
    let rt = common::init_runtime()?;
    let context = context(&rt)?;

    let status = rt.block_on(facade::migration::status(&context))?;

    print_table(&status, "No migrations.");
    println!();

    let count = |state| status.iter().filter(|s| s.state == state).count();
    let out_of_sync = count(types::MigrationState::Unknown)
        + count(types::MigrationState::Modified)
        + count(types::MigrationState::Failed);
    let pending = count(types::MigrationState::Pending);

    // TODO: exit with a dedicated code when the database is not up to date.
    if out_of_sync > 0 {
        println!(
            "{}",
            "The database doesn't match this mosaicod version.".red()
        );
    } else if pending > 0 {
        println!("{pending} pending migrations.");
    } else {
        println!("The database is up to date.");
    }

    Ok(())
}

fn show() -> Result<()> {
    Err(core::Error::unimplemented().into())
}

/// The facade context of the migrate commands. The database is opened without applying
/// any migration.
fn context(rt: &tokio::runtime::Runtime) -> Result<facade::Context> {
    let params = default::params();

    let db_config = db::Config {
        db_url: params.db_url.value.parse().map_err(|_| {
            core::Error::invalid_configuration(
                params.db_url.env.clone(),
                "unable to parse".to_owned(),
            )
        })?,
        user: params.db_user.value.clone(),
        password: params.db_password.value.clone(),
        // Here we are using only one connection since it's a CLI command
        max_connections: 1,
    };

    let db = rt.block_on(db::Database::connect(&db_config))?;
    let store = common::init_store()?;
    let ts_gw = Arc::new(query::TimeseriesEngine::try_new(store.clone(), 0)?);

    Ok(facade::Context::new(store, db, ts_gw))
}

impl TableRow for types::MigrationStatus {
    fn headers() -> &'static [&'static str] {
        &["VERSION", "DESCRIPTION", "STATUS"]
    }

    fn cells(&self) -> Vec<String> {
        let state = match self.state {
            types::MigrationState::Applied => self.state.to_string().green().to_string(),
            types::MigrationState::Pending => self.state.to_string().yellow().to_string(),
            types::MigrationState::Unknown
            | types::MigrationState::Modified
            | types::MigrationState::Failed => self.state.to_string().red().to_string(),
        };

        vec![
            self.version.to_string(),
            self.description.as_deref().unwrap_or("-").to_owned(),
            state,
        ]
    }
}
