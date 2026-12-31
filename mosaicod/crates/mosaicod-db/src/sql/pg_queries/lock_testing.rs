//! Helpers for testing PostgreSQL lock contention.

use crate::{
    Error,
    core::{Sealed, Tx},
};

/// Locks the topic table exclusively and returns the PID of the transaction's connection.
///
/// # Errors
///
/// Returns a database error if the lock or PID lookup fails.
pub async fn lock_topic_table(tx: &mut Tx<'_>) -> Result<i32, Error> {
    sqlx::query("LOCK TABLE topic_t IN ACCESS EXCLUSIVE MODE")
        .execute(tx.as_exec())
        .await?;
    backend_pid(tx).await
}

/// Returns the PID of the transaction's PostgreSQL connection.
/// # Errors
/// Returns a database error if the lookup fails.
pub async fn backend_pid(tx: &mut Tx<'_>) -> Result<i32, Error> {
    Ok(sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(tx.as_exec())
        .await?)
}

/// Returns the PID of a connection whose lock request is blocked by `blocker`, if any.
///
/// # Errors
///
/// Returns a database error if the lock query fails.
pub async fn waiting_pid(tx: &mut Tx<'_>, blocker: i32) -> Result<Option<i32>, Error> {
    Ok(sqlx::query_scalar(
        "SELECT pid FROM pg_locks WHERE NOT granted AND $1 = ANY(pg_blocking_pids(pid))",
    )
    .bind(blocker)
    .fetch_optional(tx.as_exec())
    .await?)
}
