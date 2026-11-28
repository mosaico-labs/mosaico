use clap::Subcommand;
use mosaicod_core::{self as core, error::PublicResult as Result};

use crate::{Context, Execute};

/// Manage the database migrations.
#[derive(Subcommand, Debug)]
pub enum Migrate {
    /// Apply the pending migrations.
    Apply {
        /// Apply the pending migrations in a transaction, then roll it back.
        #[arg(long, default_value_t = false)]
        dry_run: bool,
    },

    /// List the applied and pending migrations. Exits with an error if a migration is pending.
    Status,

    /// Print the SQL of the pending migrations, without applying them.
    Show,
}

impl Execute for Migrate {
    fn execute(self, _ctx: &Context) -> Result<()> {
        match self {
            Self::Apply { dry_run } => apply(dry_run),
            Self::Status => status(),
            Self::Show => show(),
        }
    }
}

fn apply(_dry_run: bool) -> Result<()> {
    Err(core::Error::unimplemented().into())
}

fn status() -> Result<()> {
    Err(core::Error::unimplemented().into())
}

fn show() -> Result<()> {
    Err(core::Error::unimplemented().into())
}
