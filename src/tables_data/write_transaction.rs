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

pub(crate) async fn commit(
    mut tx: Transaction<'_, Postgres>,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    live_results::settle(&mut tx, actor).await?;
    tx.commit().await.map_err(crate::error::database)
}

/// Only an outer record write has an initiating workspace. Schema changes,
/// imports, maintenance and rerunning formulas cannot request versions.
pub(crate) async fn commit_rows(
    mut tx: Transaction<'_, Postgres>,
    actor: Option<Uuid>,
    profile: &str,
) -> Result<(), Status> {
    live_results::settle(&mut tx, actor).await?;
    super::operations::record_versions::finish(&mut tx, actor, profile).await?;
    tx.commit().await.map_err(crate::error::database)
}

/// Optional work can fail independently of an invoice seal. A transaction
/// conflict still invalidates the entire attempt, including earlier steps.
pub(crate) enum OnFailure<'a> {
    Abort,
    Report(&'a mut Vec<Status>),
}

impl OnFailure<'_> {
    pub(crate) async fn run<T: Default>(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        work: impl AsyncFnOnce(&mut Transaction<'_, Postgres>) -> Result<T, Status>,
    ) -> Result<T, Status> {
        let Self::Report(errors) = self else { return work(tx).await };
        let mut point = sqlx::Acquire::begin(tx).await.map_err(crate::error::database)?;
        match work(&mut point).await {
            Ok(value) => {
                point.commit().await.map_err(crate::error::database)?;
                Ok(value)
            }
            Err(error) if is_retryable_transaction_failure(&error) => Err(error),
            Err(error) => {
                point.rollback().await.map_err(crate::error::database)?;
                errors.push(error);
                Ok(T::default())
            }
        }
    }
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
