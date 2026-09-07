use std::fmt::Display;
use tonic::Status;
use uuid::Uuid;

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct InternalErrorDetail(String);

/// Records the full internal failure and returns a client-safe gRPC status.
pub fn internal(detail: impl Display) -> Status {
    internal_with_visibility(
        detail,
        crate::diagnostics::may_reveal_internal_error_details(),
    )
}

/// Records the full internal failure and optionally returns its detail to the client.
pub fn internal_with_details(detail: impl Display, reveal_detail: bool) -> Status {
    internal_with_visibility(detail, reveal_detail)
}

fn internal_with_visibility(detail: impl Display, reveal_detail: bool) -> Status {
    let error_id = Uuid::new_v4();
    let detail = detail.to_string();
    tracing::error!(%error_id, error = %detail, "request failed internally");
    crate::diagnostics::record_internal_error(error_id, detail.clone());
    let mut status = if is_retryable_transaction_detail(&detail) {
        Status::aborted(format!(
            "Concurrent database transaction conflict (reference: {error_id})"
        ))
    } else if reveal_detail {
        Status::internal(format!(
            "Internal server error: {detail} (reference: {error_id})"
        ))
    } else {
        Status::internal(format!("Internal server error (reference: {error_id})"))
    };
    status.set_source(std::sync::Arc::new(InternalErrorDetail(detail)));
    status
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
    fn internal_causes_survive_in_process_without_leaking_into_grpc_responses() {
        for (detail, code) in [
            ("Profile cleanup failed: database relation is missing", tonic::Code::Internal),
            ("Profile cleanup failed: deadlock detected", tonic::Code::Aborted),
        ] {
            let status = super::internal_with_details(detail, false);
            assert_eq!(status.code(), code);
            assert_eq!(std::error::Error::source(&status).unwrap().to_string(), detail);
            assert!(format!("{status:?}").contains(detail));

            let mut headers = Default::default();
            status.add_header(&mut headers).unwrap();
            let received = tonic::Status::from_header_map(&headers).unwrap();
            assert_eq!(received.code(), code);
            assert_eq!(received.message(), status.message());
            assert!(std::error::Error::source(&received).is_none());
            assert!(!format!("{received:?}").contains(detail));
        }
    }

    #[test]
    fn internal_details_are_not_returned_to_the_client() {
        let status = super::internal("password=secret database=production");

        assert_eq!(status.code(), tonic::Code::Internal);
        assert!(status.message().starts_with("Internal server error (reference: "));
        assert!(!status.message().contains("secret"));
        assert!(!status.message().contains("production"));
    }

    #[test]
    fn authorized_internal_details_are_returned() {
        let status = super::internal_with_details("database relation is missing", true);

        assert_eq!(status.code(), tonic::Code::Internal);
        assert!(status.message().contains("database relation is missing"));
        assert!(status.message().contains("reference: "));
    }

    #[test]
    fn unauthorized_internal_details_remain_hidden() {
        let status = super::internal_with_details("database relation is missing", false);

        assert_eq!(status.code(), tonic::Code::Internal);
        assert!(status.message().starts_with("Internal server error (reference: "));
        assert!(!status.message().contains("database relation is missing"));
    }
}
