use common::grpc_error::{ERROR_REASON_METADATA_KEY, PROTECTION_STALE_REASON, ROW_STALE_REASON};

pub(crate) const TRANSACTION_MAX_ATTEMPTS: usize = 10;

/// A stale review needs the user, so running it again cannot help.
pub(crate) fn is_retryable_transaction_failure(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::Aborted
        && status
            .metadata()
            .get(ERROR_REASON_METADATA_KEY)
            .is_none_or(|reason| reason != ROW_STALE_REASON && reason != PROTECTION_STALE_REASON)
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

    #[test]
    fn a_wait_that_took_too_long_passes_but_is_not_repeated_at_once() {
        let waited = crate::error::internal("canceling statement due to lock timeout");
        assert!(is_passing_failure(&waited));
        assert!(!is_retryable_transaction_failure(&waited));
        assert!(is_passing_failure(&crate::error::internal("deadlock detected")));
        assert!(!is_passing_failure(&tonic::Status::failed_precondition("The year is closed")));
        let mut stale = tonic::Status::aborted("Open the row again");
        stale.metadata_mut().insert(ERROR_REASON_METADATA_KEY, ROW_STALE_REASON.parse().unwrap());
        assert!(!is_passing_failure(&stale));
    }

    #[test]
    fn retryable_transaction_failures_include_serialization_and_deadlock_codes() {
        for message in [
            "Insert failed: could not serialize access due to concurrent update",
            "database error SQLSTATE 40001",
            "database error code: \"40001\"",
            "Failed to lock quantity ledger: deadlock detected at line 123",
            "database error SQLSTATE 40P01",
            "database error code: \"40P01\"",
        ] {
            assert!(
                is_retryable_transaction_failure(&crate::error::internal(message)),
                "expected retryable transaction failure: {message}"
            );
        }
        assert!(!is_retryable_transaction_failure(&crate::error::internal(
            "unique constraint violation"
        )));
        assert!(!is_retryable_transaction_failure(&crate::error::internal(
            r#"constraint violation for value "deadlock detected""#
        )));
        assert!(!is_retryable_transaction_failure(&crate::error::internal(
            r#"constraint violation for value "could not serialize access""#
        )));
    }
}
