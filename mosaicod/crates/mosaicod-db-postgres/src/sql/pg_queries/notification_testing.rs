//! Queries for testing notification persistence.

use crate::{Error, core::AsExec};

/// Counts notification rows, including any without a corresponding sequence.
///
/// # Errors
///
/// Returns an error if the query fails.
pub async fn sequence_notification_count(exe: &mut impl AsExec) -> Result<i64, Error> {
    Ok(
        sqlx::query_scalar("SELECT COUNT(*) FROM sequence_notification_t")
            .fetch_one(exe.as_exec())
            .await?,
    )
}

#[cfg(test)]
mod tests {
    use mosaicod_core::types::NotificationType;

    use super::*;
    use crate::core::{Sealed, testing};

    #[sqlx::test(migrator = "testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn sequence_notification_count_tracks_physical_rows(pool: testing::Pool) {
        let database = testing::Database::new(pool);
        let locator = "my_sequence".parse().unwrap();
        let mut tx = database.transaction().await.unwrap();
        let sequence = crate::sequence_create(
            &mut tx,
            &locator,
            &"/my/path/in/store".to_owned().into(),
            None,
        )
        .await
        .unwrap();

        assert_eq!(sequence_notification_count(&mut tx).await.unwrap(), 0);
        let first = crate::sequence_notification_create(
            &mut tx,
            &locator,
            NotificationType::Error,
            "first",
        )
        .await
        .unwrap();
        let second = crate::sequence_notification_create(
            &mut tx,
            &locator,
            NotificationType::Error,
            "second",
        )
        .await
        .unwrap();
        assert_eq!(sequence_notification_count(&mut tx).await.unwrap(), 2);

        // Temporarily remove the foreign key to exercise counting orphan rows.
        sqlx::query("ALTER TABLE sequence_notification_t DROP CONSTRAINT fk_sequence")
            .execute(tx.as_exec())
            .await
            .unwrap();
        let deleted = sqlx::query("DELETE FROM sequence_t WHERE sequence_id=$1")
            .bind(sequence.sequence_id)
            .execute(tx.as_exec())
            .await
            .unwrap();
        assert_eq!(deleted.rows_affected(), 1);
        assert_eq!(sequence_notification_count(&mut tx).await.unwrap(), 2);

        crate::sequence_notification_delete(&mut tx, first.sequence_notification_id)
            .await
            .unwrap();
        assert_eq!(sequence_notification_count(&mut tx).await.unwrap(), 1);
        crate::sequence_notification_delete(&mut tx, second.sequence_notification_id)
            .await
            .unwrap();
        assert_eq!(sequence_notification_count(&mut tx).await.unwrap(), 0);
        tx.rollback().await.unwrap();
    }
}
