//! Helpers for batch actions, which take a list of locators of one kind.

use std::str::FromStr;

use mosaicod_core::{
    self as core,
    error::PublicResult,
    types::authorization::{Decision, Denial},
};
use mosaicod_grpc_common as grpc_common;
use mosaicod_marshal::responses::{self, BatchItemResult};

/// Looks up the resources located by `locators` and returns one item per locator, in the same
/// order.
///
/// Each locator is parsed as a locator of kind `L`: one that is malformed or of another kind
/// becomes an `INVALID_ARGUMENT` item. Each valid one is then checked with `authorize`: a
/// denied one becomes an `UNAUTHORIZED` item, or a `NOT_FOUND` one if the denial hides it.
/// The allowed ones are passed to `lookup` in a single call, which must return one result per
/// locator, in the same order, `None` meaning not found.
pub(crate) async fn lookup<L, T, A, F>(
    locators: Vec<String>,
    authorize: A,
    lookup: F,
) -> grpc_common::Result<Vec<(String, BatchItemResult<T>)>>
where
    L: FromStr<Err = core::Error> + Clone,
    A: Fn(&L) -> Decision,
    F: AsyncFnOnce(Vec<L>) -> PublicResult<Vec<Option<T>>>,
{
    let parsed: Vec<(String, BatchItemResult<L>)> = locators
        .into_iter()
        .map(|locator| {
            let res = match locator.parse::<L>() {
                Ok(parsed) => match authorize(&parsed) {
                    Decision::Allow => Ok(parsed),
                    Decision::Deny(Denial::Unauthorized(reason)) => {
                        Err(responses::batch_item_unauthorized(&reason))
                    }
                    Decision::Deny(Denial::HideResource) => {
                        Err(responses::batch_item_not_found(&locator))
                    }
                },
                Err(err) => Err(responses::batch_item_invalid_argument(&err)),
            };
            (locator, res)
        })
        .collect();

    let valid: Vec<L> = parsed
        .iter()
        .filter_map(|(_, res)| res.as_ref().ok().cloned())
        .collect();
    let valid_count = valid.len();

    let found = lookup(valid).await?;
    if found.len() != valid_count {
        Err(core::Error::internal(Some(format!(
            "batch lookup returned {} results for {valid_count} locators",
            found.len()
        ))))?;
    }
    let mut found = found.into_iter();

    Ok(parsed
        .into_iter()
        .map(|(locator, res)| {
            let item = match res {
                Ok(_) => found
                    .next()
                    .flatten()
                    .ok_or_else(|| responses::batch_item_not_found(&locator)),
                Err(err) => Err(err),
            };
            (locator, item)
        })
        .collect())
}
