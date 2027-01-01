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
    use crate::error::{internal, internal_with, reported};

    #[test]
    fn a_wait_that_took_too_long_passes_but_is_not_repeated_at_once() {
        let waited = internal(reported("55P03", "zámok nebol voľný včas"));
        assert!(is_passing_failure(&waited));
        assert!(!is_retryable_transaction_failure(&waited));
        assert!(is_passing_failure(&internal(reported("40P01", "zistené uviaznutie"))));
        assert!(!is_passing_failure(&tonic::Status::failed_precondition("The year is closed")));
        let mut stale = tonic::Status::aborted("Open the row again");
        stale.metadata_mut().insert(ERROR_REASON_METADATA_KEY, ROW_STALE_REASON.parse().unwrap());
        assert!(!is_passing_failure(&stale));
    }

    #[test]
    fn retryable_transaction_failures_include_serialization_and_deadlock_codes() {
        for code in ["40001", "40P01"] {
            for status in [
                internal(reported(code, "súbežná zmena")),
                internal_with("Failed to lock quantity ledger", reported(code, "súbežná zmena")),
            ] {
                assert!(is_retryable_transaction_failure(&status), "expected a retry for {code}");
            }
        }
        for error in [
            reported("23505", "deadlock detected"),
            reported("23514", "could not serialize access"),
            sqlx::Error::RowNotFound,
        ] {
            assert!(!is_retryable_transaction_failure(&internal(error)));
        }
        assert!(!is_retryable_transaction_failure(&internal("deadlock detected")));
    }
}
