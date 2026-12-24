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

pub(crate) async fn wait_before_transaction_retry(failed_attempt: usize) {
    let exponent = failed_attempt.min(8) as u32;
    let base_delay_ms = 1_u64 << exponent;
    let jitter_ms = rand::random_range(0..=base_delay_ms);
    tokio::time::sleep(std::time::Duration::from_millis(base_delay_ms + jitter_ms)).await;
}

#[cfg(test)]
mod tests {
    use super::is_retryable_transaction_failure;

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
