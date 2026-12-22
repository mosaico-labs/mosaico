//! Requests for the metadata of sequences and topics, split into calls that are not too large for
//! the server.

use std::collections::{HashMap, HashSet};

use futures::{StreamExt, TryStreamExt, stream};
use prost::Message;

use crate::comm::action::ActionKind;
use crate::comm::connection::Connection;
use crate::comm::proto;
use crate::comm::proto::responses::{
    BatchItemError, batch_item_error, sequence_info_item, topic_info_item, user_metadata_item,
};
use crate::error::{Error, ErrorKind, Result};
use crate::metadata::StoredMetadata;
use crate::read::topic::INFO_CALLS;

/// The most locators that the server accepts in one info or metadata request.
const MAX_BATCH_LOCATORS: usize = 1000;

type Item<T> = (String, Option<std::result::Result<T, BatchItemError>>);

pub(crate) type Items<T> = HashMap<String, Result<T>>;

pub(crate) async fn sequence_infos(
    connection: &Connection,
    locators: &[String],
) -> Result<Items<proto::responses::SequenceInfo>> {
    batch(
        connection,
        ActionKind::SequenceInfo,
        locators,
        |list: proto::responses::SequenceInfoList| {
            list.items
                .into_iter()
                .map(|item| {
                    let result = item.result.map(|result| match result {
                        sequence_info_item::Result::Info(info) => Ok(info),
                        sequence_info_item::Result::Error(error) => Err(error),
                    });
                    (item.locator, result)
                })
                .collect()
        },
    )
    .await
}

pub(crate) async fn topic_infos(
    connection: &Connection,
    locators: &[String],
) -> Result<Items<proto::responses::TopicInfo>> {
    batch(
        connection,
        ActionKind::TopicInfo,
        locators,
        |list: proto::responses::TopicInfoList| {
            list.items
                .into_iter()
                .map(|item| {
                    let result = item.result.map(|result| match result {
                        topic_info_item::Result::Info(info) => Ok(info),
                        topic_info_item::Result::Error(error) => Err(error),
                    });
                    (item.locator, result)
                })
                .collect()
        },
    )
    .await
}

pub(crate) async fn user_metadata(
    connection: &Connection,
    action: ActionKind,
    locator: &str,
) -> Result<StoredMetadata> {
    let mut items = batch(
        connection,
        action,
        &[locator.to_owned()],
        |list: proto::responses::UserMetadataList| {
            list.items
                .into_iter()
                .map(|item| {
                    let result = item.result.map(|result| match result {
                        user_metadata_item::Result::UserMetadata(bytes) => Ok(bytes),
                        user_metadata_item::Result::Error(error) => Err(error),
                    });
                    (item.locator, result)
                })
                .collect()
        },
    )
    .await?;
    let owner = resource(action);
    let bytes = take(&mut items, locator)
        .map_err(|e| e.or_not_found(|| format!("{owner} '{locator}' not found")))?;
    StoredMetadata::from_wire(bytes).map_err(|e| {
        Error::new(
            ErrorKind::Protocol,
            format!("{owner} '{locator}': user metadata is not UTF-8"),
        )
        .with_source(e)
    })
}

pub(crate) fn take<T>(items: &mut Items<T>, locator: &str) -> Result<T> {
    items.remove(locator).unwrap_or_else(|| {
        Err(Error::new(
            ErrorKind::Protocol,
            format!("no answer for '{locator}'"),
        ))
    })
}

async fn batch<R: Message + Default, T>(
    connection: &Connection,
    action: ActionKind,
    locators: &[String],
    items: fn(R) -> Vec<Item<T>>,
) -> Result<Items<T>> {
    let mut seen = HashSet::new();
    let unique: Vec<String> = locators
        .iter()
        .filter(|locator| seen.insert(locator.as_str()))
        .cloned()
        .collect();
    let requests: Vec<_> = unique
        .chunks(MAX_BATCH_LOCATORS)
        .map(|chunk| proto::requests::ResourceLocators {
            locators: chunk.to_vec(),
        })
        .collect();
    let lists: Vec<R> = stream::iter(requests)
        .map(|request| async move { connection.action::<R>(action, &request).await })
        .buffered(INFO_CALLS)
        .try_collect()
        .await?;
    let mut found = HashMap::with_capacity(unique.len());
    for (locator, result) in lists.into_iter().flat_map(items) {
        let result = match result {
            Some(Ok(value)) => Ok(value),
            Some(Err(error)) => Err(item_error(action, &locator, &error)),
            None => Err(Error::new(
                ErrorKind::Protocol,
                format!("'{action}' answer for '{locator}' without a result"),
            )),
        };
        found.insert(locator, result);
    }
    if let Some(missing) = unique.iter().find(|locator| !found.contains_key(*locator)) {
        return Err(Error::new(
            ErrorKind::Protocol,
            format!("'{action}' answer without '{missing}'"),
        ));
    }
    Ok(found)
}

fn resource(action: ActionKind) -> &'static str {
    match action {
        ActionKind::TopicInfo | ActionKind::TopicMetadata => "topic",
        _ => "sequence",
    }
}

fn item_error(action: ActionKind, locator: &str, error: &BatchItemError) -> Error {
    let kind = match error.code() {
        batch_item_error::Code::NotFound => ErrorKind::NotFound,
        batch_item_error::Code::InvalidArgument => ErrorKind::InvalidArgument,
        batch_item_error::Code::Unauthorized => ErrorKind::PermissionDenied,
        batch_item_error::Code::Unspecified => ErrorKind::Protocol,
    };
    let owner = resource(action);
    Error::new(kind, format!("{owner} '{locator}': {}", error.message))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock::{Reply, locators, serve, stored, topic_infos as answer};

    #[tokio::test]
    async fn batches_split_and_dedup() {
        let (connection, mock) = serve(|_, body| answer(body, |_| Some(stored(Some(2), 7)))).await;
        let names: Vec<String> = (0..2500).map(|i| format!("seq/t{i}")).collect();
        let mut asked = names.clone();
        asked.extend(names[..10].iter().cloned());
        let items = topic_infos(&connection, &asked).await.unwrap();
        assert_eq!(items.len(), 2500);
        let sizes: Vec<usize> = mock
            .lookups()
            .iter()
            .map(|(_, locators)| locators.len())
            .collect();
        assert_eq!(sizes, [1000, 1000, 500]);
        assert!(topic_infos(&connection, &[]).await.unwrap().is_empty());
        assert_eq!(mock.lookups().len(), 3);
    }

    #[tokio::test]
    async fn item_errors_typed() {
        let (connection, _mock) = serve(|_, body| {
            let items = locators(body)
                .into_iter()
                .map(|locator| {
                    let code = match locator.as_str() {
                        "missing" => batch_item_error::Code::NotFound.into(),
                        "bad" => batch_item_error::Code::InvalidArgument.into(),
                        "denied" => batch_item_error::Code::Unauthorized.into(),
                        "unset" => batch_item_error::Code::Unspecified.into(),
                        _ => 99,
                    };
                    proto::responses::SequenceInfoItem {
                        locator,
                        result: Some(sequence_info_item::Result::Error(BatchItemError {
                            code,
                            message: "why".to_owned(),
                        })),
                    }
                })
                .collect();
            Reply::Bodies(vec![
                proto::responses::SequenceInfoList { items }.encode_to_vec(),
            ])
        })
        .await;
        let asked = ["missing", "bad", "denied", "unset", "new"].map(str::to_owned);
        let mut items = sequence_infos(&connection, &asked).await.unwrap();
        let errors = asked.each_ref().map(|locator| {
            let error = take(&mut items, locator).unwrap_err();
            (error.kind(), error.to_string())
        });
        assert_eq!(
            errors,
            [
                (ErrorKind::NotFound, "sequence 'missing': why".to_owned()),
                (ErrorKind::InvalidArgument, "sequence 'bad': why".to_owned()),
                (
                    ErrorKind::PermissionDenied,
                    "sequence 'denied': why".to_owned()
                ),
                (ErrorKind::Protocol, "sequence 'unset': why".to_owned()),
                (ErrorKind::Protocol, "sequence 'new': why".to_owned()),
            ]
        );
    }

    #[tokio::test]
    async fn missing_item_refused() {
        let (connection, _mock) = serve(|_, _| {
            Reply::Bodies(vec![
                proto::responses::UserMetadataList::default().encode_to_vec(),
            ])
        })
        .await;
        let error = user_metadata(&connection, ActionKind::TopicMetadata, "seq/a")
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Protocol);
        assert_eq!(error.to_string(), "'topic_metadata' answer without 'seq/a'");
    }
}
