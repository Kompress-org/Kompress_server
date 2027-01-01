use std::any::Any;
use std::error::Error;
use std::fmt::Display;
use rusty_money::MoneyError;
use tonic::{Code, Status};
use uuid::Uuid;

pub(crate) fn money(error: MoneyError) -> Status {
    Status::out_of_range(error.to_string())
}

/// The recorded failure behind a status. It keeps what interrupted the work, so
/// that a status which passes through more layers is still recognised.
#[derive(thiserror::Error)]
#[error("{detail}")]
struct InternalErrorDetail {
    detail: String,
    interruption: Option<Interruption>,
}

impl std::fmt::Debug for InternalErrorDetail {
    /// A status prints its source this way, also in details people read.
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_tuple("InternalErrorDetail").field(&self.detail).finish()
    }
}

/// Somebody else's work was in the way. Nothing is wrong with the request or
/// with the data, and the same can succeed later.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Interruption {
    /// Two transactions collided and the database undid this one.
    Conflict,
    /// No connection became free in time.
    ConnectionsBusy,
    /// Somebody else's change did not finish in time.
    ChangeRunning,
}

impl Interruption {
    /// Goes by the error type and SQLSTATE and never by the words. They depend
    /// on the language of the database and can repeat what somebody typed.
    fn of(error: &sqlx::Error) -> Option<Self> {
        if matches!(error, sqlx::Error::PoolTimedOut) {
            return Some(Self::ConnectionsBusy);
        }
        match error.as_database_error()?.code()?.as_ref() {
            "40001" | "40P01" => Some(Self::Conflict),
            "55P03" => Some(Self::ChangeRunning),
            _ => None,
        }
    }

    /// Looks through all causes, whatever context was added on the way.
    fn behind(error: &(dyn Error + 'static)) -> Option<Self> {
        std::iter::successors(Some(error), |cause| (**cause).source()).find_map(|cause| {
            match cause.downcast_ref::<sqlx::Error>() {
                Some(error) => Self::of(error),
                None => cause.downcast_ref::<InternalErrorDetail>()?.interruption,
            }
        })
    }

    /// A text says nothing about its origin, so only an error can have one.
    fn of_cause(cause: &dyn Any) -> Option<Self> {
        if let Some(error) = cause.downcast_ref::<sqlx::Error>() {
            Self::behind(error)
        } else if let Some(error) = cause.downcast_ref::<anyhow::Error>() {
            Self::behind(error.as_ref())
        } else if let Some(error) = cause.downcast_ref::<sqlx::migrate::MigrateError>() {
            Self::behind(error)
        } else if let Some(error) = cause.downcast_ref::<Box<dyn Error + Send + Sync>>() {
            Self::behind(error.as_ref())
        } else if let Some(status) = cause.downcast_ref::<Status>() {
            Self::behind(status)
        } else if let Some(error) = cause.downcast_ref::<crate::auth::error::AuthError>() {
            Self::behind(error)
        } else {
            None
        }
    }
}

/// Records the full internal failure and returns its detail and reference to the client.
///
/// Give it the error itself. Once an error is part of a text, nobody can tell a
/// conflict that should run again from a real failure.
pub fn internal(cause: impl Display + 'static) -> Status {
    failed(Interruption::of_cause(&cause), cause.to_string())
}

/// [`internal`] with what the server was doing in front.
pub fn internal_with(context: impl Display, cause: impl Display + 'static) -> Status {
    failed(Interruption::of_cause(&cause), format!("{context}: {cause}"))
}

/// [`internal_with`] that names every cause of the error.
pub(crate) fn internal_chain(context: impl Display, error: anyhow::Error) -> Status {
    failed(Interruption::behind(error.as_ref()), format!("{context}: {error:#}"))
}

/// A database error described by other words than its own.
pub(crate) fn internal_as(detail: impl Display, error: &sqlx::Error) -> Status {
    failed(Interruption::behind(error), detail.to_string())
}

fn failed(interruption: Option<Interruption>, detail: String) -> Status {
    let waited_for = match interruption {
        Some(Interruption::ConnectionsBusy) => "server-error-connections-busy",
        Some(Interruption::ChangeRunning) => "server-error-change-running",
        Some(Interruption::Conflict) => return recorded_status(Code::Aborted, interruption, detail),
        None => return recorded_status(Code::Internal, None, detail),
    };
    // The server works, only the wait was too long. The person can simply try again.
    tracing::warn!(error = %detail, "request gave up waiting");
    let mut status = crate::i18n::status(Code::DeadlineExceeded, waited_for);
    status.set_source(std::sync::Arc::new(InternalErrorDetail { detail, interruption }));
    status
}

/// For an error type that can keep a database error only as text.
pub(crate) fn is_interruption(error: &sqlx::Error) -> bool {
    Interruption::behind(error).is_some()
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
    failed(Some(Interruption::ChangeRunning), detail.to_string())
}

pub fn data_loss(detail: impl Display) -> Status {
    recorded_status(Code::DataLoss, None, detail.to_string())
}

pub fn unavailable(detail: impl Display) -> Status {
    recorded_status(Code::Unavailable, None, detail.to_string())
}

pub fn deadline_exceeded(detail: impl Display) -> Status {
    recorded_status(Code::DeadlineExceeded, None, detail.to_string())
}

pub fn from_error(error: &(dyn std::error::Error + 'static)) -> Status {
    let interruption = Interruption::behind(error);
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
                Code::Unknown => recorded_status(Code::Unknown, None, detail),
                _ => failed(interruption, detail),
            };
        }
        source = cause.source();
        if let Some(cause) = source {
            detail.push_str(": ");
            detail.push_str(&cause.to_string());
        }
    }
    failed(interruption, detail)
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

fn recorded_status(code: Code, interruption: Option<Interruption>, detail: String) -> Status {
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
    status.set_source(std::sync::Arc::new(InternalErrorDetail { detail, interruption }));
    status
}

#[cfg(test)]
pub(crate) mod fake_database;

#[cfg(test)]
mod tests {
    use super::fake_database::database_error;
    use crate::modules::exchange_rates::ExchangeRateError;

    fn is_retried(status: &tonic::Status) -> bool {
        crate::tables_data::retry::is_retryable_transaction_failure(status)
    }

    /// The same words once from the database and once from anywhere else. A
    /// person can type them, and a message of the database can quote them.
    #[test]
    fn words_alone_are_never_a_conflict_or_a_wait() {
        for words in [
            "could not serialize access due to concurrent update",
            "deadlock detected",
            "Insert failed: error returned from database: could not serialize access due to concurrent update",
            "Failed to update the row: SQLSTATE 40001",
            r#"PgDatabaseError { severity: Error, code: "40P01", message: "deadlock detected" }"#,
            "pool timed out while waiting for an open connection",
            "error returned from database: canceling statement due to lock timeout",
        ] {
            let quoted = database_error("22P02", words);
            let statuses = [
                super::internal(words),
                super::internal(words.to_string()),
                super::internal_with("Failed to store the row", words),
                super::internal(anyhow::anyhow!(words)),
                super::from_error(anyhow::anyhow!(words).context("Loading failed").as_ref()),
                super::from_error(&tonic::Status::internal(words)),
                super::database(quoted),
            ];
            for status in statuses {
                assert_eq!(status.code(), tonic::Code::Internal, "{words}");
                assert!(!is_retried(&status), "{words}");
            }
        }
    }

    #[test]
    fn the_code_decides_in_any_language_of_the_database() {
        for (code, words) in [("40001", "nepodarilo sa serializovať prístup"), ("40P01", "holtpont észlelve")] {
            let status = super::internal(database_error(code, words));
            assert_eq!(status.code(), tonic::Code::Aborted);
            assert!(is_retried(&status));
            assert!(status.message().starts_with("Concurrent database transaction conflict: "), "{}", status.message());
            assert!(status.message().contains(words) && status.message().contains("reference: "));
        }
        assert_eq!(super::internal(database_error("57014", "canceling statement due to user request")).code(), tonic::Code::Internal);
    }

    #[test]
    fn context_does_not_hide_a_conflict() {
        let conflict = || database_error("40001", "could not serialize access");
        let wrapped = |error: sqlx::Error| anyhow::Error::new(error).context("Loading links failed").context("Saving failed");
        let statuses = [
            super::internal_with("Failed to store the row", conflict()),
            super::internal_with(format!("Failed to store '{}'", "goods"), conflict()),
            super::database(conflict()),
            super::database_with("Failed to store the row")(conflict()),
            super::internal(wrapped(conflict())),
            super::internal_with("Import failed", wrapped(conflict())),
            super::internal_chain("DB error", wrapped(conflict())),
            super::from_error(wrapped(conflict()).as_ref()),
            super::internal(sqlx::migrate::MigrateError::Execute(conflict())),
            super::internal(crate::auth::error::AuthError::DatabaseError(conflict())),
            // A status on its way through another layer, as an error and as a cause.
            super::internal_with("Failed to read the columns", super::database(conflict())),
            super::internal(sqlx::Error::Decode(Box::new(super::database(conflict())))),
            super::from_error(anyhow::Error::new(super::database(conflict())).context("Loading failed").as_ref()),
            match ExchangeRateError::from(conflict()) {
                ExchangeRateError::Internal(status) => status,
                other => panic!("{other}"),
            },
        ];
        for (index, status) in statuses.into_iter().enumerate() {
            assert_eq!(status.code(), tonic::Code::Aborted, "{index}");
            assert!(is_retried(&status), "{index}");
        }
    }

    #[test]
    fn the_context_stands_in_front_of_the_error() {
        let status = super::internal_with("Failed to store the row", database_error("40P01", "deadlock detected"));
        let detail = "Failed to store the row: error returned from database: deadlock detected";
        assert_eq!(std::error::Error::source(&status).unwrap().to_string(), detail);
        assert!(status.message().contains(detail));
        let chain = anyhow::anyhow!("the rule is missing").context("Loading rules failed");
        let status = super::internal_chain("DB error", chain);
        assert_eq!(std::error::Error::source(&status).unwrap().to_string(), "DB error: Loading rules failed: the rule is missing");
        // Values of a row can stand in the words of the database, so they can be left out.
        let status = super::internal_as("Failed to update the row: SQLSTATE 40001", &database_error("40001", "secret value"));
        assert_eq!(status.code(), tonic::Code::Aborted);
        assert!(!format!("{status:?}").contains("secret value"));
    }

    #[test]
    fn a_long_wait_is_explained_and_is_no_internal_error() {
        let lock = || database_error("55P03", "canceling statement due to lock timeout");
        let busy = "The server is busy with other requests.";
        let running = "Another change of the tables or of the same data is still running.";
        for (status, message, detail) in [
            (super::internal(sqlx::Error::PoolTimedOut), busy, "pool timed out while waiting for an open connection"),
            (
                super::internal_with("Failed to fetch tables", sqlx::Error::PoolTimedOut), busy,
                "Failed to fetch tables: pool timed out while waiting for an open connection",
            ),
            (
                super::internal_with("Failed to lock module selection", lock()), running,
                "Failed to lock module selection: error returned from database: canceling statement due to lock timeout",
            ),
            (super::change_running("a setup waited too long for readers"), running, "a setup waited too long for readers"),
        ] {
            assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{detail}");
            assert!(status.message().starts_with(message), "{}", status.message());
            assert!(!status.message().contains("timed out") && !status.message().contains("reference"));
            assert_eq!(std::error::Error::source(&status).unwrap().to_string(), detail);
            // It keeps its words on the way through the layers and is not tried again on its own.
            assert_eq!(super::from_error(&status).message(), status.message());
            assert!(!is_retried(&status));
        }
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
        for (status, detail, code) in [
            (
                super::internal("Profile cleanup failed: database relation is missing"),
                "Profile cleanup failed: database relation is missing",
                tonic::Code::Internal,
            ),
            (
                super::internal_with("Profile cleanup failed", database_error("40P01", "deadlock detected")),
                "Profile cleanup failed: error returned from database: deadlock detected",
                tonic::Code::Aborted,
            ),
        ] {
            assert_eq!(status.code(), code);
            assert_eq!(
                std::error::Error::source(&status).unwrap().to_string(),
                detail
            );
            assert!(format!("{status:?}").contains(&format!("InternalErrorDetail({detail:?})")));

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
