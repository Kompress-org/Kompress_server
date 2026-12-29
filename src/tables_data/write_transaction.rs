//! The way to change rows that formulas can read.
//!
//! [`begin`] isolates the transaction: of two saves that each read what the
//! other one changes, only one commits. [`commit`] first calculates every
//! result that reads the changed rows. [`retry`] runs an attempt again after
//! such a conflict, so an attempt keeps its effects inside its transaction.

use std::future::Future;

use sqlx::{PgPool, Postgres, Transaction};
use tonic::Status;
use uuid::Uuid;

use super::operations::live_results;
use super::retry::{
    TRANSACTION_MAX_ATTEMPTS, is_retryable_transaction_failure, wait_before_transaction_retry,
};

pub(crate) async fn begin(pool: &PgPool) -> Result<Transaction<'static, Postgres>, Status> {
    let mut tx = pool.begin().await.map_err(crate::error::database)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .execute(&mut *tx)
        .await
        .map_err(crate::error::database)?;
    Ok(tx)
}

/// Keep the read-plan gate through commit, including request cancellation.
pub(crate) async fn commit_schema(
    mut tx: Transaction<'static, Postgres>,
    actor: Option<Uuid>,
    change: crate::catalog::shared::read_plan_cache::SchemaChange,
) -> Result<(), Status> {
    live_results::settle(&mut tx, actor).await?;
    change.commit(tx).await.map_err(crate::error::database)
}

/// Settle live results while an abandoned setup can still be cancelled.
pub(crate) async fn commit_setup(
    mut tx: Transaction<'static, Postgres>,
    actor: Option<Uuid>,
    setup: crate::catalog::shared::read_plan_cache::Setup,
) -> Result<(), Status> {
    live_results::settle(&mut tx, actor).await?;
    setup.commit(tx).await.map_err(crate::error::database)
}

/// A backup or another server can still hold locks when we start making tables.
pub(crate) async fn wait_long_for_locks(tx: &mut Transaction<'_, Postgres>) -> Result<(), Status> {
    sqlx::query("SELECT set_config('lock_timeout', $1, true)")
        .bind(format!("{}s", crate::db::SETUP_WAIT.as_secs()))
        .execute(&mut **tx)
        .await
        .map_err(crate::error::database)?;
    Ok(())
}

pub(crate) async fn commit(
    mut tx: Transaction<'_, Postgres>,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    live_results::settle(&mut tx, actor).await?;
    tx.commit().await.map_err(crate::error::database)
}

pub(crate) async fn retry<T, Attempt, Running>(mut attempt: Attempt) -> Result<T, Status>
where
    Attempt: FnMut() -> Running,
    Running: Future<Output = Result<T, Status>>,
{
    let mut failed = 0;
    loop {
        match attempt().await {
            Err(status)
                if failed + 1 < TRANSACTION_MAX_ATTEMPTS
                    && is_retryable_transaction_failure(&status) =>
            {
                failed += 1;
                wait_before_transaction_retry(failed).await;
            }
            result => return result,
        }
    }
}
