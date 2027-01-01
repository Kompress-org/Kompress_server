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
        let again = |result: &Result<T, Status>| {
            failed + 1 < TRANSACTION_MAX_ATTEMPTS
                && result.as_ref().is_err_and(is_retryable_transaction_failure)
        };
        // Boxed, because an attempt can be large and is handed on from here.
        let result = crate::diagnostics::attempt(Box::pin(attempt()), again).await;
        if !again(&result) {
            return result;
        }
        failed += 1;
        wait_before_transaction_retry(failed).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::diagnostics::test_log::Log;
    use crate::error::{internal, reported};

    const FAILED: &str = "request failed internally";
    const REPEATED: &str = "attempt failed and runs again";

    fn conflict() -> Status {
        internal(reported("40001", "súbežná zmena"))
    }

    #[tokio::test(start_paused = true)]
    async fn a_retry_that_succeeds_reports_no_conflict() {
        let log = Log::capture();
        let mut attempts = 0;
        let saved = retry(|| {
            attempts += 1;
            let attempt = attempts;
            async move { if attempt < 3 { Err(conflict()) } else { Ok(attempt) } }
        })
        .await;
        assert_eq!(saved.unwrap(), 3);
        assert!(log.lines(FAILED).is_empty(), "{:?}", log.lines(FAILED));
        let repeated = log.lines(REPEATED);
        assert_eq!(repeated.len(), 2);
        for line in repeated {
            assert!(line.contains("DEBUG") && line.contains("sqlstate=\"40001\""), "{line}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_last_conflict_is_reported_once_under_the_returned_reference() {
        let log = Log::capture();
        let mut attempts = 0;
        let status = retry(|| {
            attempts += 1;
            async { Err::<(), _>(conflict()) }
        })
        .await
        .unwrap_err();
        assert_eq!(attempts, TRANSACTION_MAX_ATTEMPTS);
        assert_eq!(log.lines(REPEATED).len(), TRANSACTION_MAX_ATTEMPTS - 1);
        let failed = log.lines(FAILED);
        assert_eq!(failed.len(), 1, "{failed:?}");
        let (_, reference) = status.message().split_once("(reference: ").unwrap();
        let reference = reference.trim_end_matches(')');
        assert!(failed[0].contains("ERROR") && failed[0].contains(reference), "{failed:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn the_last_attempt_reports_its_other_failures_once() {
        let log = Log::capture();
        let mut attempts = 0;
        let status = retry(|| {
            attempts += 1;
            async { Err::<(), _>(internal("the disk is full")) }
        })
        .await
        .unwrap_err();
        assert_eq!((status.code(), attempts), (tonic::Code::Internal, 1));
        assert_eq!(log.lines(FAILED).len(), 1);

        // Optional work fails in both attempts, and the second one is kept.
        let log = Log::capture();
        let mut attempts = 0;
        retry(|| {
            attempts += 1;
            let first = attempts == 1;
            async move {
                drop(internal("the preview is missing"));
                if first { Err(conflict()) } else { Ok(()) }
            }
        })
        .await
        .unwrap();
        let failed = log.lines(FAILED);
        assert_eq!(failed.len(), 1, "{failed:?}");
        assert!(failed[0].contains("the preview is missing"), "{failed:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_retry_inside_another_one_leaves_its_last_conflict_to_it() {
        let log = Log::capture();
        let mut attempts = 0;
        retry(|| {
            attempts += 1;
            let first = attempts == 1;
            retry(move || async move { if first { Err(conflict()) } else { Ok(()) } })
        })
        .await
        .unwrap();
        assert_eq!(attempts, 2);
        assert!(log.lines(FAILED).is_empty(), "{:?}", log.lines(FAILED));
        assert_eq!(log.lines(REPEATED).len(), TRANSACTION_MAX_ATTEMPTS);
    }
}
