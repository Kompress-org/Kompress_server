use std::cell::RefCell;
use std::future::Future;
use std::pin::pin;
use std::sync::OnceLock;

use sqlx::PgPool;
use tokio::sync::mpsc;
use uuid::Uuid;

pub mod grpc;

#[derive(Clone, Debug)]
struct RequestContext {
    user_id: Uuid,
    grpc_method: String,
}

#[derive(Debug)]
struct InternalErrorRecord {
    reference_id: Uuid,
    user_id: Option<Uuid>,
    grpc_method: Option<String>,
    detail: String,
}

/// A failure of the server as the log and the diagnostics keep it.
#[derive(Debug)]
pub(crate) struct Failure {
    pub reference_id: Uuid,
    pub sqlstate: Option<String>,
    /// Everything that is known. It can have the words of PostgreSQL and stays in the log.
    pub error: String,
    /// What the diagnostics give to everybody who holds the reference.
    pub detail: String,
    /// Where it happened, for the log only.
    pub context: tracing::Span,
}

impl Failure {
    fn record(self) {
        tracing::error!(
            parent: &self.context,
            error_id = %self.reference_id,
            sqlstate = self.sqlstate.as_deref(),
            error = %self.error,
            "request failed internally"
        );
        record_internal_error(self.reference_id, self.detail);
    }
}

/// The failures of one attempt. They wait for its result, because after a
/// conflict the same work runs again and nobody gets their references.
#[derive(Default)]
struct Attempt(RefCell<Vec<Failure>>);

impl Drop for Attempt {
    /// This attempt was the last one, or the request ended before its result.
    fn drop(&mut self) {
        for failure in self.0.take() {
            report(failure);
        }
    }
}

tokio::task_local! {
    static REQUEST_CONTEXT: RequestContext;
    static ATTEMPT: Attempt;
}

static INTERNAL_ERROR_SENDER: OnceLock<mpsc::Sender<InternalErrorRecord>> = OnceLock::new();

pub fn init_internal_error_recorder(pool: PgPool) {
    let (sender, mut receiver) = mpsc::channel::<InternalErrorRecord>(1024);
    if INTERNAL_ERROR_SENDER.set(sender).is_err() {
        return;
    }
    tokio::spawn(async move {
        while let Some(record) = receiver.recv().await {
            if let Err(error) = sqlx::query!(
                r#"INSERT INTO internal_errors (reference_id, user_id, username, grpc_method, detail)
                   VALUES ($1, $2, (SELECT username FROM users WHERE id = $2), $3, $4)"#,
                record.reference_id,
                record.user_id,
                record.grpc_method.as_deref(),
                &record.detail,
            )
            .execute(&pool)
            .await
            {
                tracing::error!(%error, "failed to persist internal error diagnostic");
            }
        }
    });
}

pub async fn in_request<F>(user_id: Uuid, grpc_method: String, future: F) -> F::Output
where
    F: Future,
{
    REQUEST_CONTEXT
        .scope(
            RequestContext {
                user_id,
                grpc_method,
            },
            future,
        )
        .await
}

/// Logs and records a failure, inside an [`attempt`] only once that is the last one.
pub(crate) fn report(failure: Failure) {
    let mut failure = Some(failure);
    let _ = ATTEMPT.try_with(|attempt| attempt.0.borrow_mut().extend(failure.take()));
    if let Some(failure) = failure {
        failure.record();
    }
}

/// Runs work that the caller repeats when `again` says so about its result.
/// The failures of such an attempt are for debugging only.
pub(crate) async fn attempt<F: Future>(work: F, again: impl FnOnce(&F::Output) -> bool) -> F::Output {
    let mut work = pin!(ATTEMPT.scope(Attempt::default(), work));
    let result = work.as_mut().await;
    if again(&result) && let Some(attempt) = work.as_mut().take_value() {
        for failure in attempt.0.take() {
            tracing::debug!(
                parent: &failure.context,
                sqlstate = failure.sqlstate.as_deref(),
                error = %failure.error,
                "attempt failed and runs again"
            );
        }
    }
    result
}

fn record_internal_error(reference_id: Uuid, detail: String) {
    let context = REQUEST_CONTEXT.try_with(Clone::clone).ok();
    let record = InternalErrorRecord {
        reference_id,
        user_id: context.as_ref().map(|context| context.user_id),
        grpc_method: context.map(|context| context.grpc_method),
        detail,
    };
    let Some(sender) = INTERNAL_ERROR_SENDER.get() else {
        return;
    };
    if let Err(error) = sender.try_send(record) {
        tracing::error!(%error, "internal error diagnostic queue is full or closed");
    }
}

/// What a test writes to the log of the server.
#[cfg(test)]
pub(crate) mod test_log {
    use std::sync::{Arc, Mutex};

    /// Captures the log of this thread, where a test runs all its work.
    pub(crate) struct Log {
        text: Writer,
        _capture: tracing::subscriber::DefaultGuard,
        _second: tracing::Dispatch,
    }

    #[derive(Clone, Default)]
    struct Writer(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Writer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl Log {
        pub(crate) fn capture() -> Self {
            // With a single subscriber, tracing asks only the thread that writes a line
            // first. That can be another test, and nothing would be captured here.
            let second = tracing::Dispatch::new(tracing_subscriber::registry());
            let text = Writer::default();
            let writer = text.clone();
            let subscriber = tracing_subscriber::fmt()
                .with_max_level(tracing::Level::DEBUG)
                .with_ansi(false)
                .with_writer(move || writer.clone())
                .finish();
            Self { text, _capture: tracing::subscriber::set_default(subscriber), _second: second }
        }

        /// The lines with this message, oldest first.
        pub(crate) fn lines(&self, message: &str) -> Vec<String> {
            let text = String::from_utf8(self.text.0.lock().unwrap().clone()).unwrap();
            text.lines().filter(|line| line.contains(message)).map(str::to_owned).collect()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::test_log::Log;

    #[tokio::test(start_paused = true)]
    async fn a_cancelled_attempt_still_reports_what_failed() {
        let log = Log::capture();
        let work = async {
            drop(crate::error::internal("the disk is full"));
            std::future::pending::<()>().await;
        };
        let attempt = super::attempt(work, |()| true);
        assert!(tokio::time::timeout(std::time::Duration::from_secs(1), attempt).await.is_err());

        let failed = log.lines("request failed internally");
        assert_eq!(failed.len(), 1, "{failed:?}");
        assert!(failed[0].contains("ERROR") && failed[0].contains("the disk is full"), "{failed:?}");
    }
}
