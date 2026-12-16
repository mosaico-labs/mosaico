use std::{str::FromStr, sync::Arc};

use anstream::println;
use clap::Subcommand;
use mosaicod_config::default;
use mosaicod_core::{self as core, error::PublicResult as Result, types};
use mosaicod_db as db;
use mosaicod_facade as facade;
use mosaicod_query as query;
use owo_colors::OwoColorize;

use crate::{Context, Execute, common};

/// Manage sequence and topic notifications.
#[derive(Subcommand, Debug)]
pub enum Notification {
    /// List all notifications of a sequence or topic.
    #[command(visible_alias = "list")]
    Ls {
        /// Sequence or topic locator (e.g. `my_sequence` or `my_sequence/my/topic`).
        locator: String,
    },

    /// Delete all notifications of a sequence or topic.
    Purge {
        /// Sequence or topic locator (e.g. `my_sequence` or `my_sequence/my/topic`).
        locator: String,
    },
}

#[derive(Debug, PartialEq, Eq)]
enum ResourceLocator {
    Sequence(types::SequenceLocator),
    Topic(types::TopicLocator),
}

impl FromStr for ResourceLocator {
    type Err = core::Error;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        if s.contains('/') {
            types::TopicLocator::from_str(s).map(Self::Topic)
        } else {
            types::SequenceLocator::from_str(s).map(Self::Sequence)
        }
    }
}

impl Execute for Notification {
    fn execute(self, _ctx: &Context) -> Result<()> {
        notification(self)
    }
}

fn notification(cmd: Notification) -> Result<()> {
    let rt = common::init_runtime()?;
    let store = common::init_store()?;

    let params = default::params();

    let ts_gw = Arc::new(query::TimeseriesEngine::try_new(store.clone(), 0)?);

    let db = common::init_db(
        &rt,
        &db::Config {
            db_url: params.db_url.value.parse().map_err(|_| {
                core::Error::invalid_configuration(
                    params.db_url.env.clone(),
                    "unable to parse".to_string(),
                )
            })?,
            user: params.db_user.value.clone(),
            password: params.db_password.value.clone(),
            // Here we are using only one connection since it's a CLI command
            max_connections: 1,
        },
    )?;

    let context = facade::Context::new(store, db, ts_gw);

    rt.block_on(async {
        match cmd {
            Notification::Ls { locator } => match ResourceLocator::from_str(&locator)? {
                ResourceLocator::Sequence(loc) => {
                    let notifications = facade::sequence::notification_list(&context, loc).await?;
                    print_notification_list(&notifications);
                }
                ResourceLocator::Topic(loc) => {
                    let notifications = facade::topic::notification_list(&context, &loc).await?;
                    print_notification_list(&notifications);
                }
            },

            Notification::Purge { locator } => match ResourceLocator::from_str(&locator)? {
                ResourceLocator::Sequence(loc) => {
                    facade::sequence::notification_purge(&context, &loc).await?;
                }
                ResourceLocator::Topic(loc) => {
                    facade::topic::notification_purge(&context, &loc).await?;
                }
            },
        }

        Ok(())
    })
}

fn print_notification_list<L: types::Locator>(notifications: &[types::Notification<L>]) {
    const W_UUID: usize = 36;
    const W_CREATED: usize = 22;
    const W_TYPE: usize = 8;

    println!(
        "{} {} {} {}",
        format!("{:<W_UUID$}", "UUID").bold(),
        format!("{:<W_CREATED$}", "CREATED").bold(),
        format!("{:<W_TYPE$}", "TYPE").bold(),
        "MESSAGE".bold(),
    );

    for item in notifications {
        println!(
            "{:<W_UUID$} {:<W_CREATED$} {:<W_TYPE$} {}",
            item.uuid,
            item.created_at,
            item.notification_type,
            item.msg.as_deref().unwrap_or(""),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_sequence_locator() {
        let parsed = ResourceLocator::from_str("my_sequence").unwrap();
        assert_eq!(
            parsed,
            ResourceLocator::Sequence(types::SequenceLocator::from_str("my_sequence").unwrap())
        );
    }

    #[test]
    fn parses_topic_locator() {
        let parsed = ResourceLocator::from_str("my_sequence/imu/raw").unwrap();
        assert_eq!(
            parsed,
            ResourceLocator::Topic(types::TopicLocator::from_str("my_sequence/imu/raw").unwrap())
        );
    }

    #[test]
    fn rejects_invalid_locators() {
        assert!(ResourceLocator::from_str("").is_err());
        assert!(ResourceLocator::from_str("my_sequence/").is_err());
        assert!(ResourceLocator::from_str("/imu").is_err());
        assert!(ResourceLocator::from_str("my_sequence:bad").is_err());
    }
}
