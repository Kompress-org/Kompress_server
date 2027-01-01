use std::error::Error;
use std::fmt::Display;
use rusty_money::MoneyError;
use sqlx::error::{BoxDynError, DatabaseError};
use tonic::{Code, Status};
use uuid::Uuid;

pub(crate) fn money(error: MoneyError) -> Status {
    Status::out_of_range(error.to_string())
}

/// The recorded words of a failure. tonic never sends the source of a status, so
/// they stay in the server.
#[derive(Debug, thiserror::Error)]
#[error("{detail}")]
struct InternalErrorDetail {
    detail: String,
    /// The reference and the words the client got. A wait that took too long has none.
    answer: Option<(Uuid, String)>,
}

/// Records a failure of the server and returns its reference to the client.
/// Takes text and errors. Pass an error as it is, because once it is text,
/// nobody can tell a conflict or a long wait from a real failure.
///
/// An `anyhow::Error` goes through [`from_error`]. Its conversion into a boxed
/// error hides the type of the outermost error.
pub fn internal(error: impl Into<BoxDynError>) -> Status {
    let error: BoxDynError = error.into();
    failed(String::new(), &*error)
}

/// Like [`internal`], with what the server was doing in front of the error.
pub(crate) fn internal_with(context: impl Display, error: impl Into<BoxDynError>) -> Status {
    let error: BoxDynError = error.into();
    failed(context.to_string(), &*error)
}

pub(crate) fn database(error: sqlx::Error) -> Status {
    internal(error)
}

/// Like [`internal`], but an answer that is meant for the client stays as it is.
pub fn from_error(error: &(dyn Error + 'static)) -> Status {
    anyhow::Chain::new(error)
        .filter_map(|cause| cause.downcast_ref::<Status>())
        .find(|status| !is_server_failure(status.code()))
        .cloned()
        .unwrap_or_else(|| failed(String::new(), error))
}

/// Decides by the types in the error chain. PostgreSQL words its messages in the
/// language of the database, so the words decide nothing.
fn failed(mut detail: String, error: &(dyn Error + 'static)) -> Status {
    let mut code = Code::Internal;
    let mut database = None;
    let mut connections_busy = false;
    for cause in anyhow::Chain::new(error) {
        let words = match cause.downcast_ref::<Status>() {
            // On its way through the layers a failure keeps its kind and its reference.
            Some(status) if is_recorded(status) => return status.clone(),
            Some(status) => {
                if is_server_failure(status.code()) {
                    code = status.code();
                }
                status.message().to_string()
            }
            None => cause.to_string(),
        };
        connections_busy |= matches!(cause.downcast_ref::<sqlx::Error>(), Some(sqlx::Error::PoolTimedOut));
        // The source of `sqlx::Error::Database` is this box, whatever is around it.
        database = database.or_else(|| cause.downcast_ref::<Box<dyn DatabaseError>>());
        // Many errors already write their cause behind their own words.
        if !detail.ends_with(&words) {
            if !detail.is_empty() {
                detail.push_str(": ");
            }
            detail.push_str(&words);
        }
    }
    if connections_busy {
        return waited_too_long("server-error-connections-busy", detail, None);
    }
    let Some(database) = database else {
        return server_failure(code, detail);
    };
    // Deferred ledger constraints can fail on either SET CONSTRAINTS or COMMIT.
    if database.is_check_violation() && database.constraint() == Some("quantity_ledger_nonnegative") {
        return crate::i18n::status(Code::FailedPrecondition, "server-ledger-negative-balance");
    }
    let sqlstate = database.code();
    let sqlstate = sqlstate.as_deref();
    let state = sqlstate.unwrap_or_default();
    // The words of PostgreSQL can name internal objects, its SQLSTATE cannot.
    let shown = detail.replace(&database.to_string(), &format!("SQLSTATE {state}"));
    // SQLx has an `ErrorKind` for violated constraints only.
    match state {
        // lock_not_available
        "55P03" => waited_too_long("server-error-change-running", detail, sqlstate),
        // serialization_failure, deadlock_detected
        "40001" | "40P01" => recorded_status(Code::Aborted, shown, detail, sqlstate),
        _ => recorded_status(code, shown, detail, sqlstate),
    }
}

fn is_recorded(status: &Status) -> bool {
    status.source().is_some_and(|source| source.is::<InternalErrorDetail>())
}

fn is_server_failure(code: Code) -> bool {
    matches!(
        code,
        Code::Internal
            | Code::Unknown
            | Code::DataLoss
            | Code::Unavailable
            | Code::DeadlineExceeded
    )
}

/// For a wait that ended here and not in the database.
pub(crate) fn change_running(detail: &str) -> Status {
    waited_too_long("server-error-change-running", detail.to_string(), None)
}

/// The server works, only the wait for a connection or for somebody else's
/// change was too long. The person can simply try again.
fn waited_too_long(key: &'static str, detail: String, sqlstate: Option<&str>) -> Status {
    tracing::warn!(sqlstate, error = %detail, "request gave up waiting");
    let mut status = crate::i18n::status(Code::DeadlineExceeded, key);
    status.set_source(std::sync::Arc::new(InternalErrorDetail { detail, answer: None }));
    status
}

pub fn data_loss(detail: impl Display) -> Status {
    server_failure(Code::DataLoss, detail.to_string())
}

pub fn unavailable(detail: impl Display) -> Status {
    server_failure(Code::Unavailable, detail.to_string())
}

/// Asks the caller to repeat its work later, whatever failed. A failure that
/// already has a reference keeps it and is not recorded a second time.
pub(crate) fn repeat_later(failure: Status) -> Status {
    match failure.source().and_then(|source| source.downcast_ref::<InternalErrorDetail>()) {
        Some(InternalErrorDetail { detail, answer: Some((reference, shown)) }) => {
            answer(Code::Unavailable, *reference, shown.clone(), detail.clone())
        }
        _ => unavailable(failure.message()),
    }
}

pub fn deadline_exceeded(detail: impl Display) -> Status {
    server_failure(Code::DeadlineExceeded, detail.to_string())
}

fn server_failure(code: Code, detail: String) -> Status {
    recorded_status(code, detail.clone(), detail, None)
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

/// The client sees what is `shown`. The log and the diagnostics keep the detail.
fn recorded_status(code: Code, shown: String, error: String, sqlstate: Option<&str>) -> Status {
    let error_id = Uuid::new_v4();
    // Clients can read the diagnostics by their reference. The SQLSTATE says all
    // about a conflict, so the words of PostgreSQL stay in the log.
    let detail = if code == Code::Aborted { shown.clone() } else { error.clone() };
    crate::diagnostics::report(crate::diagnostics::Failure {
        reference_id: error_id,
        sqlstate: sqlstate.map(str::to_owned),
        error,
        detail: detail.clone(),
        context: tracing::Span::current(),
    });
    answer(code, error_id, shown, detail)
}

/// What the client gets for a failure that is recorded under this reference.
fn answer(code: Code, reference: Uuid, shown: String, detail: String) -> Status {
    let key = match code {
        Code::Aborted => "server-error-conflict-reference",
        Code::DataLoss => "server-error-data-reference",
        Code::Unavailable => "server-error-unavailable-reference",
        Code::DeadlineExceeded => "server-error-timeout-reference",
        Code::Unknown => "server-error-unknown-reference",
        _ => "server-error-internal-reference",
    };
    let arguments = [("reference", reference.to_string()), ("detail", shown.clone())];
    let mut status = crate::i18n::status_args(code, key, &arguments);
    status.set_source(std::sync::Arc::new(InternalErrorDetail { detail, answer: Some((reference, shown)) }));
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
    use crate::diagnostics::test_log::Log;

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
                super::from_error(&error()),
                super::from_error(anyhow::Error::new(error()).as_ref()),
                super::from_error(wrapped().as_ref()),
                super::internal(sqlx::migrate::MigrateError::ExecuteMigration(error(), 1)),
            ] {
                assert_eq!(status.code(), expected, "{code}: {status:?}");
                let recorded = std::error::Error::source(&status).unwrap().to_string();
                assert_eq!(recorded.ends_with(message), expected != tonic::Code::Aborted, "{recorded}");
            }
        }
    }

    #[test]
    fn a_client_sees_the_sqlstate_and_never_the_words_of_the_database() {
        let words = "nebolo možné zmeniť tabuľku \"firma\".\"c_17\"";
        for (code, label) in [
            ("40001", "Concurrent database transaction conflict"),
            ("40P01", "Concurrent database transaction conflict"),
            ("42P01", "Internal server error"),
        ] {
            let error = || reported(code, words);
            let migration = sqlx::migrate::MigrateError::ExecuteMigration(error(), 1);
            let import = anyhow::Error::new(error()).context("Import failed");
            for (status, context) in [
                (super::internal(error()), ""),
                (super::internal_with("Failed to update the row", error()), "Failed to update the row: "),
                (super::internal(migration), "while executing migration 1: "),
                (super::from_error(import.as_ref()), "Import failed: "),
            ] {
                let (shown, reference) = status.message().split_once(" (reference: ").unwrap();
                assert_eq!(shown, format!("{label}: {context}error returned from database: SQLSTATE {code}"));
                uuid::Uuid::parse_str(reference.trim_end_matches(')')).unwrap();
                // The client translates the message from these arguments.
                let arguments = status.metadata().get_bin("kompress-message-args-bin").unwrap().to_bytes().unwrap();
                assert!(!String::from_utf8(arguments.to_vec()).unwrap().contains("c_17"));
                // Another layer does not bring the words back.
                assert_eq!(super::internal_with("Import failed", status.clone()).message(), status.message());
                let recorded = std::error::Error::source(&status).unwrap().to_string();
                if code == "42P01" {
                    assert!(recorded.ends_with(words));
                } else {
                    // The record of a conflict has no words, and neither has text made of the whole status.
                    assert_eq!(recorded, format!("{context}error returned from database: SQLSTATE {code}"));
                    assert!(!format!("{status} {status:?}").contains("c_17"));
                }
            }
        }
        let waited = super::internal_with("Failed to update the row", reported("55P03", words));
        assert_eq!(
            waited.message(),
            "Another change of the tables or of the same data is still running. Try again in a moment."
        );
    }

    #[test]
    fn the_log_has_the_sqlstate_next_to_the_words_of_the_database() {
        let log = Log::capture();
        for code in ["42P01", "40001", "55P03"] {
            super::internal_with("Failed to load the table", reported(code, "tabuľka \"firma\" chýba"));
        }
        super::internal("Column has no public alias mapping");

        let failed = log.lines("request failed internally");
        let waited = log.lines("request gave up waiting");
        assert_eq!((failed.len(), waited.len()), (3, 1), "{failed:?} {waited:?}");
        for (line, code) in [(&failed[0], "42P01"), (&failed[1], "40001"), (&waited[0], "55P03")] {
            assert!(line.contains(&format!("sqlstate=\"{code}\"")), "{line}");
            assert!(line.contains("Failed to load the table: error returned from database: tabuľka \"firma\" chýba"), "{line}");
        }
        // Without an answer of PostgreSQL there is nothing to name.
        assert!(!failed[2].contains("sqlstate"), "{}", failed[2]);
    }

    #[test]
    fn a_failure_that_is_repeated_later_keeps_its_only_reference() {
        let words = "nebolo možné zmeniť tabuľku \"firma\"";
        for code in ["40001", "42P01"] {
            let log = Log::capture();
            let original = super::internal_with("Failed to store the reply", reported(code, words));
            let later = super::repeat_later(original.clone());
            assert_eq!(later.code(), tonic::Code::Unavailable);
            let (shown, reference) = later.message().split_once(" (reference: ").unwrap();
            assert_eq!(
                shown,
                format!("Server temporarily unavailable: Failed to store the reply: error returned from database: SQLSTATE {code}"),
            );
            assert!(original.message().ends_with(reference));
            assert_eq!(later.metadata().get("kompress-message-key").unwrap(), "server-error-unavailable-reference");
            let arguments = later.metadata().get_bin("kompress-message-args-bin").unwrap().to_bytes().unwrap();
            assert!(!String::from_utf8(arguments.to_vec()).unwrap().contains("firma"));
            let recorded = |status: &tonic::Status| std::error::Error::source(status).unwrap().to_string();
            assert_eq!(recorded(&later), recorded(&original));
            // Another layer keeps it too.
            assert_eq!(super::internal_with("Sending failed", later.clone()).message(), later.message());
            assert_eq!(log.lines("request failed internally").len(), 1);
        }

        // These have no reference yet, so they get their first one.
        for failure in [
            super::internal_with("Failed to store the reply", reported("55P03", words)),
            tonic::Status::invalid_argument("Unknown field"),
        ] {
            let log = Log::capture();
            let later = super::repeat_later(failure.clone());
            assert_eq!(later.code(), tonic::Code::Unavailable);
            let shown = format!("Server temporarily unavailable: {} (reference: ", failure.message());
            assert!(later.message().starts_with(&shown), "{}", later.message());
            assert!(!format!("{later:?}").contains("firma"), "{later:?}");
            assert_eq!(log.lines("request failed internally").len(), 1);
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
                super::from_error(anyhow::Error::new(original.clone()).context("Search rebuild failed").as_ref()),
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
            (super::from_error(wrapped.as_ref()), format!("Loading document failed: {once}")),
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
        // Here the server says that its own work failed.
        let failed = super::internal_with("Loading the table failed", tonic::Status::not_found("Table not found"));
        assert_eq!(failed.code(), tonic::Code::Internal);
        assert!(failed.message().contains("Loading the table failed: Table not found"));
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
                "Profile cleanup failed: error returned from database: SQLSTATE 40P01",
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
