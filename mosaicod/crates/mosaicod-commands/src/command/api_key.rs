use std::sync::Arc;

use anstream::println;
use clap::{ArgGroup, Subcommand};
use mosaicod_config::default;
use mosaicod_core::{self as core, error::PublicResult as Result, types};
use mosaicod_db as db;
use mosaicod_facade as facade;
use mosaicod_query as query;
use owo_colors::OwoColorize;
use tracing::error;

use crate::{Context, Execute, common};

/// Manage mosaico API keys.
#[derive(Subcommand, Debug)]
pub enum ApiKey {
    /// Create a new API key with custom parameters.
    #[clap(group(
    ArgGroup::new("expiration")
        .required(false)
        .args(["expires_in", "expires_at"]),
    ))]
    Create {
        /// Specifies permissions for the key. Allowed values are `read`, `write` and `delete`,
        /// combinable with `|` (e.g. `read` or `read|write`).
        #[arg(short, long, required = true)]
        permissions: String,

        /// Define a description for the key.
        #[arg(short, long)]
        description: Option<String>,

        /// Define a time duration, using the ISO8601 format, after which the key in no longer valid (e.g. `P1Y2M3D` 1 year 2 months and 3 days).
        #[arg(long)]
        expires_in: Option<String>,

        /// Define a datetime, using the rfc3339 format, after which the key in no longer valid (e.g 2026-03-27T12:20:00Z).
        #[arg(long)]
        expires_at: Option<String>,
    },

    /// Revoke a key.
    Revoke {
        /// Fingerprints of the keys to revoke.
        /// The fingerprint is the last 8 digits of the API key.
        #[arg(required = true, num_args = 1..)]
        fingerprints: Vec<String>,
    },

    /// Return the status of a key.
    Status {
        /// Fingerprint of the key. The fingerprint are the last 8 digits of
        /// the API key.
        fingerprint: String,
    },

    /// List all keys.
    List,

    /// Purge keys.
    Purge {
        /// If no option is provided, all expired keys are removed.
        /// With --all  or -A, all keys are removed.
        #[arg(short = 'A', long = "all")]
        all: bool,
    },
}

impl Execute for ApiKey {
    fn execute(self, _ctx: &Context) -> Result<()> {
        auth(self)
    }
}

fn auth(auth: ApiKey) -> Result<()> {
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

    let context = facade::Context {
        store: store.clone(),
        db: db.clone(),
        timeseries_querier: ts_gw.clone(),
    };

    match auth {
        ApiKey::Create {
            permissions,
            description,
            expires_in,
            expires_at,
        } => {
            let permissions = permissions.parse()?;

            // Only one at a time between expires_at and expires_in can be set.
            let expiration_datetime: Option<types::Timestamp> = if let Some(expires_in) = expires_in
            {
                Some(
                    types::Timestamp::now()
                        + expires_in
                            .parse::<iso8601::Duration>()
                            .map_err(|e| core::Error::unsupported_time(e.to_string()))?
                            .into(),
                )
            } else if let Some(expires_at) = expires_at {
                let parsed_datetime: types::Timestamp = expires_at
                    .parse::<jiff::Timestamp>()
                    .map_err(|e| core::Error::unsupported_time(e.to_string()))?
                    .try_into()?;

                if parsed_datetime < types::Timestamp::now() {
                    Err(core::Error::unsupported_time(
                        "invalid (past date)".to_owned(),
                    ))?;
                }

                Some(parsed_datetime)
            } else {
                None
            };

            // If no description is provided use the empty string
            let description = description.unwrap_or_default();

            let policy: core::error::PublicResult<types::ApiKey> = rt.block_on(async {
                let handle =
                    facade::auth::create(&context, permissions, description, expiration_datetime)
                        .await?;
                Ok(handle.into())
            });

            let policy = policy?;

            println!("{}", policy.key);
        }

        ApiKey::Revoke { fingerprints } => {
            let res: core::error::PublicResult<()> = rt.block_on(async {
                for fingerprint in fingerprints {
                    let handle = facade::auth::Handle::try_from_fingerprint(&context, &fingerprint)
                        .await
                        .map_err(|_| core::Error::invalid_fingerprint(fingerprint.clone()))?;

                    facade::auth::delete(&context, handle).await?;
                }

                Ok(())
            });

            res?;
        }

        ApiKey::Status { fingerprint } => {
            let res: Result<()> = rt.block_on(async {
                let handle =
                    facade::auth::Handle::try_from_fingerprint(&context, &fingerprint).await?;

                print_authz_policy_details(handle.into());

                Ok(())
            });

            res?;
        }

        ApiKey::List => {
            let res: Result<()> = rt.block_on(async {
                let policies = facade::auth::all_keys(&context).await?;

                print_authz_policy_list(policies);

                Ok(())
            });

            res?;
        }

        ApiKey::Purge { all } => {
            let res: Result<()> = rt.block_on(async {
                let mut errors = Vec::new();
                let keys = facade::auth::all_keys(&context).await?;
                for key in keys.iter().filter(|k| all || k.is_expired()) {
                    let fingerprint = key.token().fingerprint();

                    let result: Result<()> = async {
                        let handle =
                            facade::auth::Handle::try_from_fingerprint(&context, fingerprint)
                                .await?;
                        facade::auth::delete(&context, handle).await?;
                        Ok(())
                    }
                    .await;

                    if let Err(e) = result {
                        errors.push((fingerprint, e));
                    }
                }

                if !errors.is_empty() {
                    for (fingerprint, err) in &errors {
                        error!(fingerprint, ?err);
                    }

                    return Err(core::Error::internal(Some(format!(
                        "failed to purge {} keys",
                        errors.len(),
                    )))
                    .to_public_error());
                }

                Ok(())
            });

            res?
        }
    };

    Ok(())
}

fn print_authz_policy_details(policy: types::ApiKey) {
    let created_datetime: types::DateTime = policy.created_at.into();
    let expired_datetime: Option<types::DateTime> = policy.expires_at.map(|t| t.into());

    println!("{:>13} {}", "CREATED:".bold(), created_datetime);

    println!("{:>13} {}", "PERMISSIONS:".bold(), policy.permission);

    println!(
        "{:>13} {}",
        "EXPIRES:".bold(),
        if let Some(ts) = expired_datetime {
            ts.to_string()
        } else {
            "never".yellow().to_string()
        }
    );

    println!(
        "{:>13} {}",
        "EXPIRED:".bold(),
        if policy.is_expired() {
            "expired".red().to_string()
        } else {
            "valid".green().to_string()
        }
    );

    println!("{:>13} {}", "DESCRIPTION:".bold(), policy.description);
}

fn print_authz_policy_list(policies: Vec<types::ApiKey>) {
    const W_FINGERPRINT: usize = 12;
    const W_CREATED: usize = 22;
    const W_EXPIRES: usize = 22;
    const W_STATUS: usize = 9;
    const W_PERMISSIONS: usize = 18;

    println!(
        "{} {} {} {} {} {}",
        format!("{:<W_FINGERPRINT$}", "FINGERPRINT").bold(),
        format!("{:<W_CREATED$}", "CREATED").bold(),
        format!("{:<W_EXPIRES$}", "EXPIRES").bold(),
        format!("{:<W_STATUS$}", "STATUS").bold(),
        format!("{:<W_PERMISSIONS$}", "PERMISSIONS").bold(),
        "DESCRIPTION".bold(),
    );

    for policy in policies {
        let created: types::DateTime = policy.created_at.into();

        let expires = match policy.expires_at {
            Some(ts) => format!("{:<W_EXPIRES$}", types::DateTime::from(ts).to_string())
                .white()
                .to_string(),
            None => format!("{:<W_EXPIRES$}", "never").yellow().to_string(),
        };

        let status = if policy.is_expired() {
            format!("{:<W_STATUS$}", "expired").red().to_string()
        } else {
            format!("{:<W_STATUS$}", "valid").green().to_string()
        };

        println!(
            "{:<W_FINGERPRINT$} {:<W_CREATED$} {} {} {:<W_PERMISSIONS$} {}",
            policy.token().fingerprint(),
            created.to_string(),
            expires,
            status,
            policy.permission.to_string(),
            policy.description,
        );
    }
}
