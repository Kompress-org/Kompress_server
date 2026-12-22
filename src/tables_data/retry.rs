pub(crate) const TRANSACTION_MAX_ATTEMPTS: usize = 10;

/// A stale review is `Aborted` too, but names its reason and only the user can renew it.
pub(crate) fn is_retryable_transaction_failure(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::Aborted
        && status.metadata().get(common::grpc_error::ERROR_REASON_METADATA_KEY).is_none()
}

/// Runs a write again from its start after a concurrent one made it fail. The attempt must
/// begin its own transaction and have no effect outside it before it commits.
pub(crate) async fn retry_transaction<T, F>(write: &'static str, mut attempt: impl FnMut() -> F) -> Result<T, tonic::Status>
where
    F: Future<Output = Result<T, tonic::Status>>,
{
    for failed in 1..TRANSACTION_MAX_ATTEMPTS {
        match attempt().await {
            Err(status) if is_retryable_transaction_failure(&status) => {
                tracing::warn!(write, attempt = failed, "Retrying table-data transaction");
                wait_before_transaction_retry(failed).await;
            }
            result => return result,
        }
    }
    attempt().await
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
        assert!(!is_retryable_transaction_failure(&crate::tables_data::operations::owner_move::stale()));
    }

    #[tokio::test]
    async fn an_overtaken_write_runs_again_and_a_refused_one_does_not() {
        for (conflicts, message, runs) in [(2, "could not serialize access", 3), (99, "deadlock detected", 10), (99, "refused", 1)] {
            let mut count = 0;
            let result = super::retry_transaction("test", || {
                count += 1;
                let result = if count > conflicts { Ok(()) } else { Err(crate::error::internal(message)) };
                async move { result }
            })
            .await;
            assert_eq!((count, result.is_ok()), (runs, runs == 3), "{message}");
        }
    }
}
