use std::future::Future;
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

tokio::task_local! {
    static REQUEST_CONTEXT: RequestContext;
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

pub fn record_internal_error(reference_id: Uuid, detail: String) {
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
