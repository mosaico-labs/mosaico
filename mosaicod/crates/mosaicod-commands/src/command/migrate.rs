use std::time::Instant;

use anstream::{eprintln, println};
use clap::Subcommand;
use mosaicod_config::default;
use mosaicod_core::{self as core, error::PublicResult as Result, types};
use mosaicod_db as db;
use mosaicod_facade as facade;
use owo_colors::OwoColorize;

use crate::print::{TableRow, print_table};
use crate::{Context, Execute, common};

/// Manage the database migrations.
#[derive(Subcommand, Debug)]
pub enum Migrate {
    /// Apply the pending migrations.
    Apply,

    /// List the migrations and their status. Exits with an error if the database is not up to date.
    Status,

    /// Print the SQL of the pending migrations, without applying them.
    Show,
}

impl Execute for Migrate {
    fn execute(self, _ctx: &Context) -> Result<()> {
        let rt = common::init_runtime()?;
        let config = db_config()?;

        // Opened without checking the migrations: these commands are the ones that fix them.
        let db = rt.block_on(db::Database::connect(&config))?;

        match self {
            Self::Apply => rt.block_on(apply(&db, &config)),
            Self::Status => rt.block_on(status(&db)),
            Self::Show => rt.block_on(show(&db)),
        }
    }
}

async fn apply(db: &db::Database, config: &db::Config) -> Result<()> {
    let start = Instant::now();

    let pending = facade::migration::pending(db).await?;
    if pending.is_empty() {
        println!("Nothing to apply, the database is up to date.");
        return Ok(());
    }

    println!(
        "Applying {} migrations to {}\n",
        pending.len(),
        config.db_url.to_string().yellow()
    );

    let applied = facade::migration::apply(db).await?;
    if applied.is_empty() {
        println!("Nothing applied, another process applied the migrations.");
        return Ok(());
    }

    print_table(&applied, "");
    println!(
        "\nApplied {} migrations in {} ms.",
        applied.len(),
        start.elapsed().as_millis()
    );

    Ok(())
}

async fn status(db: &db::Database) -> Result<()> {
    let status = facade::migration::status(db).await?;

    print_table(&status, "No migrations.");
    println!();

    facade::migration::verify(&status)?;

    println!("The database is up to date.");
    Ok(())
}

/// Prints only SQL on stdout, so that it can be saved to a file or piped to a client.
async fn show(db: &db::Database) -> Result<()> {
    let pending = facade::migration::pending(db).await?;

    if pending.is_empty() {
        eprintln!("No pending migrations.");
        return Ok(());
    }

    for (i, migration) in pending.iter().enumerate() {
        if i > 0 {
            println!();
        }
        println!("-- {} {}", migration.version, migration.description);
        println!("{}", migration.sql.trim_end());
    }

    Ok(())
}

fn db_config() -> Result<db::Config> {
    let params = default::params();

    Ok(db::Config {
        db_url: params.db_url.value.parse().map_err(|_| {
            core::Error::invalid_configuration(
                params.db_url.env.clone(),
                "unable to parse".to_owned(),
            )
        })?,
        user: params.db_user.value.clone(),
        password: params.db_password.value.clone(),
        max_connections: 1,
    })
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

impl TableRow for types::MigrationScript {
    fn headers() -> &'static [&'static str] {
        &["VERSION", "DESCRIPTION"]
    }

    fn cells(&self) -> Vec<String> {
        vec![self.version.to_string(), self.description.clone()]
    }
}
