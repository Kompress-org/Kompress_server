use common::grpc_error::{ERROR_REASON_METADATA_KEY, ROW_STALE_REASON};

pub(crate) const TRANSACTION_MAX_ATTEMPTS: usize = 10;

/// A stale review needs the user, so running it again cannot help.
pub(crate) fn is_retryable_transaction_failure(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::Aborted
        && status
            .metadata()
            .get(ERROR_REASON_METADATA_KEY)
            .is_none_or(|reason| reason != ROW_STALE_REASON)
}

/// Only somebody else's work was in the way, a conflict or a wait that took too
/// long. It says nothing about the data, and the same can succeed later.
pub(crate) fn is_passing_failure(status: &tonic::Status) -> bool {
    is_retryable_transaction_failure(status) || status.code() == tonic::Code::DeadlineExceeded
}

pub(crate) async fn wait_before_transaction_retry(failed_attempt: usize) {
    let exponent = failed_attempt.min(8) as u32;
    let base_delay_ms = 1_u64 << exponent;
    let jitter_ms = rand::random_range(0..=base_delay_ms);
    tokio::time::sleep(std::time::Duration::from_millis(base_delay_ms + jitter_ms)).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::fake_database::database_error;

    #[test]
    fn a_wait_that_took_too_long_passes_but_is_not_repeated_at_once() {
        let waited = crate::error::internal(database_error("55P03", "canceling statement due to lock timeout"));
        assert!(is_passing_failure(&waited));
        assert!(!is_retryable_transaction_failure(&waited));
        assert!(is_passing_failure(&crate::error::internal(database_error("40P01", "deadlock detected"))));
        for words in ["deadlock detected", "canceling statement due to lock timeout"] {
            assert!(!is_passing_failure(&crate::error::internal(words)));
        }
        assert!(!is_passing_failure(&tonic::Status::failed_precondition("The year is closed")));
        let mut stale = tonic::Status::aborted("Open the row again");
        stale.metadata_mut().insert(ERROR_REASON_METADATA_KEY, ROW_STALE_REASON.parse().unwrap());
        assert!(!is_passing_failure(&stale));
    }

    /// Runs an attempt that fails once with `failure` and counts the attempts.
    async fn attempts_after(failure: impl Fn() -> tonic::Status) -> (usize, Result<(), tonic::Status>) {
        let attempts = std::cell::Cell::new(0);
        let result = crate::tables_data::write_transaction::retry(|| {
            attempts.set(attempts.get() + 1);
            let result = if attempts.get() == 1 { Err(failure()) } else { Ok(()) };
            async move { result }
        }).await;
        (attempts.get(), result)
    }

    #[tokio::test]
    async fn a_conflict_runs_again_whatever_was_said_about_it() {
        for code in ["40001", "40P01"] {
            let (attempts, result) = attempts_after(|| {
                crate::error::internal_with("Failed to lock quantity ledger", database_error(code, "iný text"))
            }).await;
            result.unwrap();
            assert_eq!(attempts, 2);
        }
    }

    #[tokio::test]
    async fn words_and_stale_reviews_do_not_run_again() {
        for words in [
            "Insert failed: could not serialize access due to concurrent update",
            "Failed to lock quantity ledger: deadlock detected",
            "Failed to update the row: SQLSTATE 40001",
        ] {
            let (attempts, result) = attempts_after(|| crate::error::internal(words)).await;
            assert_eq!((attempts, result.unwrap_err().code()), (1, tonic::Code::Internal), "{words}");
        }
        let (attempts, result) = attempts_after(|| {
            crate::error::database(database_error("23505", r#"duplicate value "deadlock detected""#))
        }).await;
        assert_eq!((attempts, result.unwrap_err().code()), (1, tonic::Code::Internal));
        // Only the person who reviewed can confirm the new state.
        let (attempts, result) = attempts_after(|| crate::modules::stale_change(tonic::Status::aborted("The template changed"))).await;
        assert_eq!((attempts, result.unwrap_err().code()), (1, tonic::Code::Aborted));
        let (attempts, result) = attempts_after(|| tonic::Status::failed_precondition("The preview is out of date")).await;
        assert_eq!((attempts, result.unwrap_err().code()), (1, tonic::Code::FailedPrecondition));
    }
}
