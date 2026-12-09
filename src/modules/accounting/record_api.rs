use common::proto::kompress::tables_data::{
    PostTableDataRequest, PostTableDataResponse, PutTableDataRequest, PutTableDataResponse,
};
use sqlx::PgPool;
use tokio::sync::mpsc;
use tonic::Status;
use uuid::Uuid;

use crate::search::IndexCommand;

pub async fn post_accounting_table_data_idempotent_for_timezone(
    db_pool: &PgPool,
    request: PostTableDataRequest,
    actor_id: Uuid,
    idempotency_key: Uuid,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<PostTableDataResponse, Status> {
    crate::capabilities::runtime::selection::require_enabled(
        db_pool,
        &request.profile_name,
        "accounting",
    )
    .await?;
    crate::tables_data::operations::post_table_data::post_table_data_idempotent_with_options_for_timezone(
        db_pool,
        request,
        None,
        actor_id,
        idempotency_key,
        indexer_tx,
        user_timezone,
        phone_country,
    )
    .await
}

pub async fn put_accounting_table_data_for_actor_timezone(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    actor_id: Uuid,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
    confirmed: bool,
    expected_affected_profiles: Vec<String>,
) -> Result<PutTableDataResponse, Status> {
    crate::capabilities::runtime::selection::require_enabled(
        db_pool,
        &request.profile_name,
        "accounting",
    )
    .await?;
    crate::tables_data::operations::put_table_data::put_table_data_with_confirmation_for_timezone(
        db_pool,
        request,
        indexer_tx,
        user_timezone,
        phone_country,
        confirmed,
        expected_affected_profiles,
        None,
        Some(actor_id),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn selection_table(pool: &PgPool) {
        sqlx::query("CREATE TABLE profile_modules (scope_name TEXT NOT NULL, module_id TEXT NOT NULL, PRIMARY KEY (scope_name, module_id))")
            .execute(pool).await.unwrap();
    }

    #[sqlx::test(migrations = false)]
    async fn disabled_accounting_requests_reject_before_the_record_pipeline(pool: PgPool) {
        selection_table(&pool).await;
        let (indexer, _receiver) = mpsc::channel(1);
        let error = post_accounting_table_data_idempotent_for_timezone(
            &pool,
            PostTableDataRequest {
                profile_name: "books".into(),
                table_name: "entries".into(),
                ..Default::default()
            },
            Uuid::new_v4(),
            Uuid::new_v4(),
            &indexer,
            "UTC",
            None,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(error.message().contains("accounting"));
        let error = put_accounting_table_data_for_actor_timezone(
            &pool,
            PutTableDataRequest {
                profile_name: "books".into(),
                table_name: "entries".into(),
                ..Default::default()
            },
            Uuid::new_v4(),
            &indexer,
            "UTC",
            None,
            false,
            Vec::new(),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(error.message().contains("accounting"));
    }

}
