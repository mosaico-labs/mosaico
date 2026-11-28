use clap::Subcommand;
use mosaicod_core::error::PublicResult as Result;

use super::{Migrate, Ps};
use crate::{Context, Execute};

/// The commands that support the services without running one, e.g. inspecting the
/// running instances. A binary adds them to its own commands with `#[command(flatten)]`.
#[derive(Subcommand, Debug)]
pub enum UtilityCommands {
    Ps(Ps),
    #[command(subcommand)]
    Migrate(Migrate),
}

impl Execute for UtilityCommands {
    fn execute(self, ctx: &Context) -> Result<()> {
        match self {
            Self::Ps(cmd) => cmd.execute(ctx),
            Self::Migrate(cmd) => cmd.execute(ctx),
        }
    }
}
