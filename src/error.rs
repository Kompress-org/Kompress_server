use std::fmt::Display;
use rusty_money::MoneyError;
use tonic::{Code, Status};
use uuid::Uuid;

pub(crate) fn money(error: MoneyError) -> Status {
    Status::out_of_range(error.to_string())
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct InternalErrorDetail(String);

/// Records the full internal failure and returns its detail and reference to the client.
pub fn internal(detail: impl Display) -> Status {
    let detail = detail.to_string();
    if let Some(key) = gave_up_waiting(&detail) {
        return waited_too_long(key, detail);
    }
    if is_retryable_transaction_detail(&detail) {
        recorded_status(
            Code::Aborted,
            "Concurrent database transaction conflict",
            detail,
        )
    } else {
        recorded_status(Code::Internal, "Internal server error", detail)
    }
}

/// Deferred ledger constraints can fail on either SET CONSTRAINTS or COMMIT.
/// Classify them while SQLx still exposes PostgreSQL's structured diagnostics.
fn ledger_violation(error: &sqlx::Error) -> Option<Status> {
    let db = error.as_database_error()?;
    (db.is_check_violation() && db.constraint() == Some("quantity_ledger_nonnegative"))
        .then(|| crate::i18n::status(Code::FailedPrecondition, "server-ledger-negative-balance"))
}

pub(crate) fn database(error: sqlx::Error) -> Status {
    ledger_violation(&error).unwrap_or_else(|| internal(error))
}

pub(crate) fn database_with(context: &'static str) -> impl FnOnce(sqlx::Error) -> Status {
    move |error| ledger_violation(&error).unwrap_or_else(|| internal(format!("{context}: {error}")))
}

/// The server works, only the wait for a connection or for somebody else's
/// change was too long. The person can simply try again.
fn gave_up_waiting(detail: &str) -> Option<&'static str> {
    if database_message_starts_with(detail, "pool timed out while waiting for an open connection") {
        Some("server-error-connections-busy")
    } else if database_message_starts_with(detail, "canceling statement due to lock timeout") {
        Some("server-error-change-running")
    } else {
        None
    }
}

/// For a wait that ended here and not in the database.
pub(crate) fn change_running(detail: &str) -> Status {
    waited_too_long("server-error-change-running", detail.to_string())
}

pub(crate) fn setup_not_started() -> Status {
    waited_too_long("server-error-setup-not-started", "Still waiting for work to finish".into())
}

/// A setup of many tables is undone as a whole, so it says what helps more than
/// trying again at once.
pub(crate) fn setup_gave_up(status: Status) -> Status {
    if status.code() != Code::DeadlineExceeded {
        return status;
    }
    let detail = std::error::Error::source(&status)
        .map_or_else(|| status.message().to_string(), |cause| cause.to_string());
    waited_too_long("server-error-setup-gave-up", detail)
}

fn waited_too_long(key: &'static str, detail: String) -> Status {
    tracing::warn!(error = %detail, "request gave up waiting");
    let mut status = crate::i18n::status(Code::DeadlineExceeded, key);
    status.set_source(std::sync::Arc::new(InternalErrorDetail(detail)));
    status
}

pub fn data_loss(detail: impl Display) -> Status {
    server_failure(Code::DataLoss, "Stored server data is inconsistent", detail)
}

pub fn unavailable(detail: impl Display) -> Status {
    server_failure(Code::Unavailable, "Server temporarily unavailable", detail)
}

pub fn deadline_exceeded(detail: impl Display) -> Status {
    server_failure(Code::DeadlineExceeded, "Server operation timed out", detail)
}

fn server_failure(code: Code, label: &str, detail: impl Display) -> Status {
    recorded_status(code, label, detail.to_string())
}

pub fn from_error(error: &(dyn std::error::Error + 'static)) -> Status {
    let mut detail = error.to_string();
    let mut source = Some(error);
    while let Some(cause) = source {
        if let Some(status) = cause.downcast_ref::<sqlx::Error>().and_then(ledger_violation) {
            return status;
        }
        if let Some(status) = cause.downcast_ref::<Status>() {
            let recorded = std::error::Error::source(status)
                .is_some_and(|source| source.is::<InternalErrorDetail>());
            if recorded
                || !matches!(
                    status.code(),
                    Code::Internal
                        | Code::Unknown
                        | Code::DataLoss
                        | Code::Unavailable
                        | Code::DeadlineExceeded
                )
            {
                return status.clone();
            }
            let mut detail = status.message().to_string();
            let mut source = std::error::Error::source(status);
            while let Some(cause) = source {
                detail.push_str(": ");
                detail.push_str(&cause.to_string());
                source = cause.source();
            }
            return match status.code() {
                Code::DataLoss => data_loss(detail),
                Code::Unavailable => unavailable(detail),
                Code::DeadlineExceeded => deadline_exceeded(detail),
                Code::Unknown => server_failure(Code::Unknown, "Unknown server error", detail),
                _ => internal(detail),
            };
        }
        source = cause.source();
        if let Some(cause) = source {
            detail.push_str(": ");
            detail.push_str(&cause.to_string());
        }
    }
    internal(detail)
}

pub(crate) fn panic_detail(payload: &(dyn std::any::Any + Send)) -> &str {
    if let Some(message) = payload.downcast_ref::<String>() {
        message.as_str()
    } else if let Some(message) = payload.downcast_ref::<&str>() {
        message
    } else {
        "panic with a non-string payload"
    }
}

fn recorded_status(code: Code, _label: &str, detail: String) -> Status {
    let error_id = Uuid::new_v4();
    tracing::error!(%error_id, error = %detail, "request failed internally");
    crate::diagnostics::record_internal_error(error_id, detail.clone());
    let key = match code {
        Code::Aborted => "server-error-conflict-reference",
        Code::DataLoss => "server-error-data-reference",
        Code::Unavailable => "server-error-unavailable-reference",
        Code::DeadlineExceeded => "server-error-timeout-reference",
        Code::Unknown => "server-error-unknown-reference",
        _ => "server-error-internal-reference",
    };
    let mut status = crate::i18n::status_args(code, key, &[("reference", error_id.to_string()), ("detail", detail.clone())]);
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
    fn a_long_wait_is_explained_and_is_no_internal_error() {
        for (detail, message) in [
            ("pool timed out while waiting for an open connection", "The server is busy with other requests."),
            ("Failed to fetch tables: pool timed out while waiting for an open connection", "The server is busy with other requests."),
            (
                "Failed to lock module selection: error returned from database: canceling statement due to lock timeout",
                "Another change of the tables or of the same data is still running.",
            ),
        ] {
            let status = super::internal(detail);
            assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{detail}");
            assert!(status.message().starts_with(message), "{}", status.message());
            assert!(!status.message().contains("timed out") && !status.message().contains("reference"));
            assert_eq!(std::error::Error::source(&status).unwrap().to_string(), detail);
            // It keeps its words on the way through the layers and is not tried again on its own.
            assert_eq!(super::from_error(&status).message(), status.message());
            assert!(!crate::tables_data::retry::is_retryable_transaction_failure(&status));
        }
        let undone = super::setup_gave_up(super::internal("canceling statement due to lock timeout"));
        assert_eq!(undone.code(), tonic::Code::DeadlineExceeded);
        assert!(undone.message().contains("nothing was saved"), "{}", undone.message());
        assert_eq!(super::setup_gave_up(tonic::Status::not_found("No year")).message(), "No year");
        let structured = super::from_error(&sqlx::Error::PoolTimedOut);
        assert_eq!(structured.code(), tonic::Code::DeadlineExceeded);
    }

    #[test]
    fn wrapped_status_keeps_its_reference_and_original_cause() {
        let original = super::internal("database connection refused");
        let message = original.message().to_string();
        let wrapped = anyhow::Error::new(original).context("Loading validation rules failed");
        let returned = super::from_error(wrapped.as_ref());

        assert_eq!(returned.message(), message);
        assert_eq!(
            std::error::Error::source(&returned).unwrap().to_string(),
            "database connection refused"
        );
        assert!(returned.message().contains("database connection refused"));
    }

    #[test]
    fn error_chain_is_retained_in_the_diagnostic() {
        let error =
            anyhow::anyhow!("database connection refused").context("Loading document failed");
        let status = super::from_error(error.as_ref());
        let diagnostic = std::error::Error::source(&status).unwrap().to_string();

        assert_eq!(
            diagnostic,
            "Loading document failed: database connection refused"
        );
        assert!(status.message().contains("Loading document failed: database connection refused"));
    }

    #[test]
    fn expected_status_is_not_reclassified_as_internal() {
        let error = anyhow::Error::new(tonic::Status::not_found("Table not found"));
        assert_eq!(
            super::from_error(error.as_ref()).code(),
            tonic::Code::NotFound
        );
    }

    #[test]
    fn server_failure_codes_have_references_and_causes() {
        for code in [
            tonic::Code::Internal,
            tonic::Code::Unknown,
            tonic::Code::DataLoss,
            tonic::Code::Unavailable,
            tonic::Code::DeadlineExceeded,
        ] {
            let raw = tonic::Status::new(code, "backend secret failure");
            let status = super::from_error(&raw);
            assert_eq!(status.code(), code);
            let reference = status
                .message()
                .split("reference: ")
                .nth(1)
                .unwrap()
                .trim_end_matches(')');
            uuid::Uuid::parse_str(reference).unwrap();
            assert!(status.message().contains("secret"));
            assert_eq!(
                std::error::Error::source(&status).unwrap().to_string(),
                "backend secret failure"
            );
            assert_eq!(super::from_error(&status).message(), status.message());
        }
    }

    #[test]
    fn panic_messages_are_preserved() {
        assert_eq!(
            super::panic_detail(&"engine initialization failed"),
            "engine initialization failed"
        );
        assert_eq!(
            super::panic_detail(&String::from("engine clone failed")),
            "engine clone failed"
        );
        assert_eq!(
            super::panic_detail(&42_u32),
            "panic with a non-string payload"
        );
    }

    #[test]
    fn internal_causes_survive_in_process_and_grpc_responses() {
        for (detail, code) in [
            (
                "Profile cleanup failed: database relation is missing",
                tonic::Code::Internal,
            ),
            (
                "Profile cleanup failed: deadlock detected",
                tonic::Code::Aborted,
            ),
        ] {
            let status = super::internal(detail);
            assert_eq!(status.code(), code);
            assert_eq!(
                std::error::Error::source(&status).unwrap().to_string(),
                detail
            );
            assert!(format!("{status:?}").contains(detail));

            let mut headers = Default::default();
            status.add_header(&mut headers).unwrap();
            let received = tonic::Status::from_header_map(&headers).unwrap();
            assert_eq!(received.code(), code);
            assert_eq!(received.message(), status.message());
            assert!(std::error::Error::source(&received).is_none());
            assert!(received.message().contains(detail));
        }
    }

    #[test]
    fn internal_details_and_reference_are_returned_to_the_client() {
        let status = super::internal("Blueprint reference to unresolved global table 'company_directory'");

        assert_eq!(status.code(), tonic::Code::Internal);
        assert!(
            status
                .message()
                .starts_with("Internal server error: Blueprint reference to unresolved global table 'company_directory' (reference: ")
        );
        assert!(status.message().contains("company_directory"));
    }

    #[tokio::test]
    async fn request_context_preserves_details_and_reference() {
        let status = crate::diagnostics::in_request(
            uuid::Uuid::new_v4(),
            "/example.Service/Call".to_string(),
            async { super::internal("database relation is missing") },
        )
        .await;
        assert!(status.message().contains("reference: "));
        assert!(status.message().contains("database relation is missing"));
        assert_eq!(
            std::error::Error::source(&status).unwrap().to_string(),
            "database relation is missing"
        );
    }
}
