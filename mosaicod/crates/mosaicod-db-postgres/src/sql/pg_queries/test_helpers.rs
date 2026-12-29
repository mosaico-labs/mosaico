//! Shared fixtures and time limits for PostgreSQL query tests.

use std::time::Duration;

use mosaicod_core::types;

use crate::{AsExec, sequence_create, session_create, topic_create};

/// Limits how long a contention test waits for concurrent work to finish.
pub(super) const WAIT_TIMEOUT: Duration = Duration::from_secs(5);

/// Creates one topic for each name, all in the same sequence, and returns their ids.
pub(super) async fn create_topics<const N: usize>(
    cx: &mut impl AsExec,
    names: [&str; N],
) -> [i32; N] {
    let sequence = sequence_create(
        cx,
        &"my_sequence".parse().unwrap(),
        &"/my/path/in/store".to_owned().into(),
        None,
    )
    .await
    .unwrap();
    let session = session_create(cx, &types::SessionLocator::new(sequence.locator()))
        .await
        .unwrap();

    let mut ids = [0; N];
    for (id, name) in ids.iter_mut().zip(names) {
        *id = topic_create(
            cx,
            &format!("my_sequence/{name}").parse().unwrap(),
            session.uuid(),
            "dummy",
            "default",
            None,
            None,
        )
        .await
        .unwrap()
        .topic_id;
    }
    ids
}
