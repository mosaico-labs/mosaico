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
