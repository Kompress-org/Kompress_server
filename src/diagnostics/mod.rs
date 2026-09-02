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
    reveal_internal_error_details: bool,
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
            if let Err(error) = sqlx::query(
                r#"INSERT INTO internal_errors (reference_id, user_id, username, grpc_method, detail)
                   VALUES ($1, $2, (SELECT username FROM users WHERE id = $2), $3, $4)"#,
            )
            .bind(record.reference_id)
            .bind(record.user_id)
            .bind(record.grpc_method.as_deref())
            .bind(&record.detail)
            .execute(&pool)
            .await
            {
                tracing::error!(%error, "failed to persist internal error diagnostic");
            }
        }
    });
}

pub async fn in_request<F>(
    user_id: Uuid,
    grpc_method: String,
    reveal_internal_error_details: bool,
    future: F,
) -> F::Output
where
    F: Future,
{
    REQUEST_CONTEXT
        .scope(
            RequestContext {
                user_id,
                grpc_method,
                reveal_internal_error_details,
            },
            future,
        )
        .await
}

pub fn may_reveal_internal_error_details() -> bool {
    REQUEST_CONTEXT
        .try_with(|context| context.reveal_internal_error_details)
        .unwrap_or(false)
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
