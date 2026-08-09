use std::fmt::Display;
use tonic::Status;
use uuid::Uuid;

/// Records the full internal failure and returns a client-safe gRPC status.
pub fn internal(detail: impl Display) -> Status {
    let error_id = Uuid::new_v4();
    let detail = detail.to_string();
    tracing::error!(%error_id, error = %detail, "request failed internally");
    if is_retryable_transaction_detail(&detail) {
        return Status::aborted(format!(
            "Concurrent database transaction conflict (reference: {error_id})"
        ));
    }
    Status::internal(format!("Internal server error (reference: {error_id})"))
}

fn is_retryable_transaction_detail(detail: &str) -> bool {
    database_message_starts_with(detail, "could not serialize access")
        || detail.contains("SQLSTATE 40001")
        || detail.contains("code: \"40001\"")
        || database_message_starts_with(detail, "deadlock detected")
        || detail.contains("SQLSTATE 40P01")
        || detail.contains("code: \"40P01\"")
}

fn database_message_starts_with(detail: &str, expected: &str) -> bool {
    detail.rsplit_once(": ").map_or_else(
        || detail.starts_with(expected),
        |(_, database_message)| database_message.starts_with(expected),
    )
}

#[cfg(test)]
mod tests {
    #[test]
    fn internal_details_are_not_returned_to_the_client() {
        let status = super::internal("password=secret database=production");

        assert_eq!(status.code(), tonic::Code::Internal);
        assert!(status.message().starts_with("Internal server error (reference: "));
        assert!(!status.message().contains("secret"));
        assert!(!status.message().contains("production"));
    }
}
