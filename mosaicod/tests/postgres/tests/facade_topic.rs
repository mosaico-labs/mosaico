//! Tests that use PostgreSQL lock contention to control facade operation order.

use std::{sync::Arc, time::Duration};

use mosaicod_core::{self as core, error::PublicResult as Result, types};
use mosaicod_db as db;
use mosaicod_ext as ext;
use mosaicod_facade::{Context, sequence, session, topic};
use mosaicod_query as query;
use mosaicod_store as store;

const RACE_TIMEOUT: Duration = Duration::from_secs(15);
const LOCK_POLL_INTERVAL: Duration = Duration::from_millis(10);

/// The caller must bound the wait because a missing lock leaves no waiter to observe.
async fn wait_for_waiter(tx: &mut db::Tx<'_>, blocker: i32) -> i32 {
    loop {
        let waiter = db::testing::postgres::waiting_pid(tx, blocker)
            .await
            .unwrap();
        if let Some(pid) = waiter {
            return pid;
        }
        tokio::time::sleep(LOCK_POLL_INTERVAL).await;
    }
}

/// Pauses the first operation until PostgreSQL confirms that the second is waiting for it.
/// Both operations access the topic table after locking the session.
async fn race_on_session<A, B>(
    database: &db::Database,
    first: impl Future<Output = Result<A>>,
    second: impl Future<Output = Result<B>>,
) -> (Result<A>, Result<B>) {
    let mut timeout_message = "first operation did not reach the topic table";
    tokio::time::timeout(RACE_TIMEOUT, async {
        let mut gate = database.transaction().await.unwrap();
        let pid = db::testing::postgres::lock_topic_table(&mut gate)
            .await
            .unwrap();
        tokio::pin!(first, second);
        let first_pid = tokio::select! {
            result = &mut first => panic!(
                "first operation ended before reaching the topic table: {outcome:?}",
                outcome = result.map(|_| ())
            ),
            pid = wait_for_waiter(&mut gate, pid) => pid,
        };
        timeout_message = "second operation did not block on the session lock";
        tokio::select! {
            result = &mut second => panic!(
                "second operation did not wait for the session: {outcome:?}",
                outcome = result.map(|_| ())
            ),
            _ = wait_for_waiter(&mut gate, first_pid) => (),
        }
        timeout_message = "session race did not finish after observing the session lock";
        gate.rollback().await.unwrap();
        futures::join!(first, second)
    })
    .await
    .expect(timeout_message)
}

#[db::testing::test]
async fn topic_creation_and_session_finalize_serialize(pool: db::testing::Pool) {
    mosaicod_config::testing::load();
    let store = store::testing::Store::new_random_on_tmp().unwrap();
    let engine = Arc::new(query::TimeseriesEngine::try_new((*store).clone(), 0).unwrap());
    let context = Context::new(
        (*store).clone(),
        (*db::testing::Database::new(pool)).clone(),
        engine,
    );
    let sequence = "test_sequence".parse().unwrap();
    sequence::try_create(&context, &sequence, None)
        .await
        .unwrap();
    let (_, uuid) = session::try_create(&context, sequence).await.unwrap();
    let locator = "test_sequence/first".parse().unwrap();
    let (created, finalized) = Box::pin(race_on_session(
        &context.db,
        topic::try_create(
            &context,
            &locator,
            &uuid,
            "dummy",
            types::Format::Default,
            None,
        ),
        session::finalize(&context, &uuid),
    ))
    .await;
    let topic_uuid = created.unwrap();
    let err = finalized
        .err()
        .expect("the new topic needs an upload")
        .error();
    assert!(matches!(err.kind(), core::ErrorKind::MissingDoPut(_)));

    let writer = topic::writer(
        context.clone(),
        locator,
        &topic_uuid,
        ext::arrow::testing::dummy_empty_batch().schema(),
    )
    .await
    .unwrap();
    let err = tokio::time::timeout(RACE_TIMEOUT, session::finalize(&context, &uuid))
        .await
        .expect("session finalization blocked on an active upload")
        .err()
        .expect("upload still in progress")
        .error();
    assert!(matches!(
        err.kind(),
        core::ErrorKind::TopicUploadInProgress(_)
    ));
    writer.finalize().await.unwrap();

    let late = "test_sequence/late".parse().unwrap();
    let (finalized, created) = Box::pin(race_on_session(
        &context.db,
        session::finalize(&context, &uuid),
        topic::try_create(
            &context,
            &late,
            &uuid,
            "dummy",
            types::Format::Default,
            None,
        ),
    ))
    .await;
    assert!(matches!(
        finalized.unwrap(),
        session::FinalizeOutcome::Finalized(_)
    ));
    let err = created.unwrap_err().error();
    assert!(matches!(
        err.kind(),
        core::ErrorKind::SessionAlreadyFinalized(_)
    ));
}
