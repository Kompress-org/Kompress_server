use std::any::Any;
use std::error::Error;
use std::fmt::Display;
use rusty_money::MoneyError;
use sqlx::migrate::MigrateError;
use tonic::{Code, Status};
use uuid::Uuid;

pub(crate) fn money(error: MoneyError) -> Status {
    Status::out_of_range(error.to_string())
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct InternalErrorDetail(String);

/// A database failure that says nothing about the data. Somebody else's work was
/// in the way, and the same can succeed later.
#[derive(Clone, Copy, Debug)]
enum Passing {
    /// PostgreSQL ended one of two transactions that got in each other's way.
    Conflict,
    /// Somebody else's change held the rows or tables for too long.
    ChangeRunning,
    /// No connection of the pool became free in time.
    ConnectionsBusy,
}

impl Passing {
    /// PostgreSQL words its messages in the language of the database, so only
    /// the SQLx variant and the SQLSTATE decide.
    fn of(error: &sqlx::Error) -> Option<Self> {
        if matches!(error, sqlx::Error::PoolTimedOut) {
            return Some(Self::ConnectionsBusy);
        }
        match error.as_database_error()?.code().as_deref() {
            // serialization_failure, deadlock_detected
            Some("40001" | "40P01") => Some(Self::Conflict),
            // lock_not_available
            Some("55P03") => Some(Self::ChangeRunning),
            _ => None,
        }
    }
}

/// Only somebody else's work was in the way of this query.
pub(crate) fn is_passing(error: &sqlx::Error) -> bool {
    Passing::of(error).is_some()
}

/// For an answer that leaves out PostgreSQL's own words. They depend on the
/// language of the database and can name internal objects, the SQLSTATE does
/// not. The words go to the log only. `None` is a real failure.
pub(crate) fn passing_by_code(context: &str, error: &sqlx::Error) -> Option<Status> {
    let passing = Passing::of(error)?;
    tracing::warn!(%error, context, "another change was in the way");
    let detail = match error.as_database_error().and_then(|database| database.code()) {
        Some(code) => format!("{context}: SQLSTATE {code}"),
        None => context.to_string(),
    };
    Some(failed_status(Some(passing), detail))
}

/// Records the full internal failure and returns its detail and reference to the client.
/// Pass a database error as it is. Once it is text, nobody can tell a conflict
/// or a long wait from a real failure.
pub fn internal(detail: impl Display + 'static) -> Status {
    let text = detail.to_string();
    failed(&detail, text)
}

/// Like [`internal`], with what the server was doing in front of the error.
pub(crate) fn internal_with(context: impl Display, error: impl Display + 'static) -> Status {
    let mut text = format!("{context}: {error}");
    for cause in errors_in(&error).skip(1) {
        push_cause(&mut text, cause);
    }
    failed(&error, text)
}

fn failed(cause: &dyn Any, detail: String) -> Status {
    // A failure on its way through the layers keeps its reference and its kind.
    if let Some(status) = errors_in(cause)
        .filter_map(|error| error.downcast_ref::<Status>())
        .find(|status| is_recorded(status))
    {
        return status.clone();
    }
    let passing = errors_in(cause)
        .filter_map(|error| error.downcast_ref::<sqlx::Error>())
        .find_map(Passing::of);
    failed_status(passing, detail)
}

/// The error and its causes, for the types that can carry a database failure.
fn errors_in(cause: &dyn Any) -> impl Iterator<Item = &(dyn Error + 'static)> {
    let error: Option<&(dyn Error + 'static)> =
        if let Some(error) = cause.downcast_ref::<sqlx::Error>() {
            Some(error)
        } else if let Some(error) = cause.downcast_ref::<Status>() {
            Some(error)
        } else if let Some(error) = cause.downcast_ref::<MigrateError>() {
            Some(error)
        } else if let Some(error) = cause.downcast_ref::<anyhow::Error>() {
            Some(error.as_ref())
        } else {
            None
        };
    std::iter::successors(error, |error| (*error).source())
}

/// Many errors already write their cause behind their own words.
fn push_cause(detail: &mut String, cause: &(dyn Error + 'static)) {
    let cause = cause.to_string();
    if !detail.ends_with(&cause) {
        detail.push_str(": ");
        detail.push_str(&cause);
    }
}

fn failed_status(passing: Option<Passing>, detail: String) -> Status {
    match passing {
        Some(Passing::ConnectionsBusy) => waited_too_long("server-error-connections-busy", detail),
        Some(Passing::ChangeRunning) => waited_too_long("server-error-change-running", detail),
        Some(Passing::Conflict) => recorded_status(
            Code::Aborted,
            "Concurrent database transaction conflict",
            detail,
        ),
        None => recorded_status(Code::Internal, "Internal server error", detail),
    }
}

fn is_recorded(status: &Status) -> bool {
    status.source().is_some_and(|source| source.is::<InternalErrorDetail>())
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
    move |error| ledger_violation(&error).unwrap_or_else(|| internal_with(context, error))
}

/// For a wait that ended here and not in the database.
pub(crate) fn change_running(detail: &str) -> Status {
    waited_too_long("server-error-change-running", detail.to_string())
}

/// The server works, only the wait for a connection or for somebody else's
/// change was too long. The person can simply try again.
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

pub fn from_error(error: &(dyn Error + 'static)) -> Status {
    let mut detail = error.to_string();
    let mut passing = None;
    let mut source = Some(error);
    while let Some(cause) = source {
        if let Some(database) = cause.downcast_ref::<sqlx::Error>() {
            if let Some(status) = ledger_violation(database) {
                return status;
            }
            passing = passing.or_else(|| Passing::of(database));
        }
        if let Some(status) = cause.downcast_ref::<Status>() {
            if is_recorded(status)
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
            let mut source = status.source();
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
                _ => failed_status(passing, detail),
            };
        }
        source = cause.source();
        if let Some(cause) = source {
            push_cause(&mut detail, cause);
        }
    }
    failed_status(passing, detail)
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

/// An error as PostgreSQL reports it, in whatever language the database speaks.
#[cfg(test)]
pub(crate) fn reported(code: &'static str, message: &'static str) -> sqlx::Error {
    #[derive(Debug, thiserror::Error)]
    #[error("{message}")]
    struct Reported {
        code: &'static str,
        message: &'static str,
    }

    impl sqlx::error::DatabaseError for Reported {
        fn message(&self) -> &str {
            self.message
        }

        fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
            Some(self.code.into())
        }

        fn as_error(&self) -> &(dyn Error + Send + Sync + 'static) {
            self
        }

        fn as_error_mut(&mut self) -> &mut (dyn Error + Send + Sync + 'static) {
            self
        }

        fn into_error(self: Box<Self>) -> Box<dyn Error + Send + Sync + 'static> {
            self
        }

        fn kind(&self) -> sqlx::error::ErrorKind {
            sqlx::error::ErrorKind::Other
        }
    }

    sqlx::Error::Database(Box::new(Reported { code, message }))
}

#[cfg(test)]
mod tests {
    use super::reported;

    #[test]
    fn the_sqlstate_decides_in_every_database_language_and_layer() {
        for (code, message, expected) in [
            ("40001", "nebolo možné serializovať prístup", tonic::Code::Aborted),
            ("40P01", "zistené uviaznutie", tonic::Code::Aborted),
            ("55P03", "ruším príkaz, zámok nebol voľný včas", tonic::Code::DeadlineExceeded),
            // The same English words under another SQLSTATE mean nothing.
            ("23514", "could not serialize access", tonic::Code::Internal),
            ("P0001", "deadlock detected", tonic::Code::Internal),
            ("57014", "canceling statement due to lock timeout", tonic::Code::Internal),
        ] {
            let error = || reported(code, message);
            let wrapped = || anyhow::Error::new(error()).context("Loading document failed");
            for status in [
                super::internal(error()),
                super::internal_with("Failed to save the row", error()),
                super::database(error()),
                super::database_with("Failed to save the row")(error()),
                super::from_error(&error()),
                super::internal_with("Failed to save the row", wrapped()),
                super::from_error(wrapped().as_ref()),
                super::internal(sqlx::migrate::MigrateError::ExecuteMigration(error(), 1)),
            ] {
                assert_eq!(status.code(), expected, "{code}: {status:?}");
                assert!(std::error::Error::source(&status).unwrap().to_string().ends_with(message));
            }
            assert_eq!(super::internal(wrapped()).code(), expected, "{code}");
        }
    }

    #[test]
    fn an_answer_by_code_is_the_same_for_every_database_message() {
        let messages = [
            "could not serialize access due to concurrent update",
            "nebolo možné serializovať prístup",
            "zistené uviaznutie v tabuľke \"firma\".\"c_17\"",
        ];
        for message in messages {
            for code in ["40001", "40P01"] {
                let status = super::passing_by_code("Failed to update the row", &reported(code, message)).unwrap();
                assert!(crate::tables_data::retry::is_retryable_transaction_failure(&status));
                let (shown, reference) = status.message().split_once(" (reference: ").unwrap();
                assert_eq!(
                    shown,
                    format!("Concurrent database transaction conflict: Failed to update the row: SQLSTATE {code}")
                );
                uuid::Uuid::parse_str(reference.trim_end_matches(')')).unwrap();
                // Neither the recorded detail nor another layer brings the words back.
                let recorded = std::error::Error::source(&status).unwrap().to_string();
                assert_eq!(recorded, format!("Failed to update the row: SQLSTATE {code}"));
                assert_eq!(super::from_error(&status).message(), status.message());
            }
            let waited = super::passing_by_code("Failed to update the row", &reported("55P03", message)).unwrap();
            assert_eq!(waited.code(), tonic::Code::DeadlineExceeded);
            assert_eq!(
                waited.message(),
                "Another change of the tables or of the same data is still running. Try again in a moment."
            );
            let recorded = std::error::Error::source(&waited).unwrap().to_string();
            assert_eq!(recorded, "Failed to update the row: SQLSTATE 55P03");
            assert!(super::passing_by_code("Failed to update the row", &reported("XX000", message)).is_none());
        }
    }

    #[test]
    fn words_alone_never_make_a_failure_pass() {
        for detail in [
            "Failed to save the row: deadlock detected",
            "could not serialize access due to concurrent update",
            "database error SQLSTATE 40001",
            "canceling statement due to lock timeout",
            "pool timed out while waiting for an open connection",
        ] {
            assert_eq!(super::internal(detail).code(), tonic::Code::Internal, "{detail}");
            let raw = tonic::Status::internal(detail);
            assert_eq!(super::from_error(&raw).code(), tonic::Code::Internal, "{detail}");
        }
    }

    #[test]
    fn a_long_wait_is_explained_and_is_no_internal_error() {
        let locked = || reported("55P03", "canceling statement due to lock timeout");
        for (status, message, detail) in [
            (
                super::internal(sqlx::Error::PoolTimedOut),
                "The server is busy with other requests.",
                "pool timed out while waiting for an open connection",
            ),
            (
                super::internal_with("Failed to fetch tables", sqlx::Error::PoolTimedOut),
                "The server is busy with other requests.",
                "Failed to fetch tables: pool timed out while waiting for an open connection",
            ),
            (
                super::internal_with("Failed to lock module selection", locked()),
                "Another change of the tables or of the same data is still running.",
                "Failed to lock module selection: error returned from database: canceling statement due to lock timeout",
            ),
        ] {
            assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{detail}");
            assert!(status.message().starts_with(message), "{}", status.message());
            assert!(!status.message().contains("timed out") && !status.message().contains("reference"));
            assert_eq!(std::error::Error::source(&status).unwrap().to_string(), detail);
            // It keeps its words on the way through the layers and is not tried again on its own.
            assert_eq!(super::from_error(&status).message(), status.message());
            assert!(!crate::tables_data::retry::is_retryable_transaction_failure(&status));
        }
        let structured = super::from_error(&sqlx::Error::PoolTimedOut);
        assert_eq!(structured.code(), tonic::Code::DeadlineExceeded);
    }

    #[test]
    fn a_recorded_failure_keeps_its_kind_inside_other_errors() {
        for error in [reported("40001", "zmena"), sqlx::Error::PoolTimedOut, sqlx::Error::PoolClosed] {
            let original = super::internal(error);
            for again in [
                super::internal(original.clone()),
                super::internal_with("Failed to load the table", original.clone()),
                super::internal(sqlx::Error::Decode(original.clone().into())),
                super::internal_with("Search rebuild failed", anyhow::Error::new(original.clone())),
            ] {
                assert_eq!(again.code(), original.code());
                assert_eq!(again.message(), original.message());
            }
        }
    }

    #[test]
    fn a_cause_is_written_once() {
        let error = || reported("42601", "syntaktická chyba");
        let once = "error returned from database: syntaktická chyba";
        let wrapped = anyhow::Error::new(error()).context("Loading document failed");
        for (status, detail) in [
            (super::internal(error()), once.to_string()),
            (super::from_error(&error()), once.to_string()),
            (super::internal_with("Import failed", error()), format!("Import failed: {once}")),
            (super::internal_with("Import failed", wrapped), format!("Import failed: Loading document failed: {once}")),
        ] {
            assert_eq!(std::error::Error::source(&status).unwrap().to_string(), detail);
        }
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
        for (status, detail, code) in [
            (
                super::internal("Profile cleanup failed: database relation is missing"),
                "Profile cleanup failed: database relation is missing",
                tonic::Code::Internal,
            ),
            (
                super::internal_with("Profile cleanup failed", reported("40P01", "deadlock detected")),
                "Profile cleanup failed: error returned from database: deadlock detected",
                tonic::Code::Aborted,
            ),
        ] {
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
