use crate::currency_conversion::CurrencyConversionOptions;
use common::proto::komp_ac::tables_data::{
    PostTableDataRequest, PostTableDataResponse, PutTableDataRequest, PutTableDataResponse,
};
use sqlx::PgPool;
use tokio::sync::mpsc;
use tonic::Status;
use uuid::Uuid;

use crate::capabilities::RowOptions;
use crate::search::IndexCommand;

pub(super) fn posting_options(selection: CurrencyConversionOptions) -> RowOptions {
    crate::capabilities::RowOptionsRequest::Accounting(selection).prepare()
}

pub async fn post_accounting_table_data_idempotent_for_timezone(
    db_pool: &PgPool,
    request: PostTableDataRequest,
    conversion_options: CurrencyConversionOptions,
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
        Some(posting_options(conversion_options)),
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
    conversion_options: CurrencyConversionOptions,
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
        Some(posting_options(conversion_options)),
        Some(actor_id),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capabilities::{
        RowContext, RowInput, RowMutation, RowPhase, TableContext, registry,
    };
    use crate::catalog::shared::row_data::{ColumnNames, PhysicalRow};
    use prost::Message;

    #[test]
    fn posting_options_require_accounting_after_cloning() {
        let selection = CurrencyConversionOptions {
            module_id: "treasury".into(),
            options_json: r#"{"schedule":"monthly"}"#.into(),
        };
        let original = posting_options(selection.clone());
        let options = original.clone();
        drop(original);
        assert_eq!(options.fingerprint(), selection.encode_to_vec());
        let payload = options.values().accounting.as_deref().unwrap();
        assert_eq!(&payload.0, &selection);
        let disabled = registry().selected(&[]).unwrap();
        assert_eq!(
            disabled
                .validate_row_options(Some(options.values()))
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
        disabled.validate_row_options(None).unwrap();
        registry()
            .selected(&["accounting".into()])
            .unwrap()
            .validate_row_options(Some(options.values()))
            .unwrap();
        assert!(
            registry()
                .selected(&["exchange_rates".into()])
                .unwrap()
                .validate_row_options(Some(options.values()))
                .is_err()
        );
    }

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
            CurrencyConversionOptions::default(),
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
            CurrencyConversionOptions::default(),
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

    #[sqlx::test(migrations = false)]
    async fn write_hooks_recheck_required_modules_after_selection_changes(pool: PgPool) {
        selection_table(&pool).await;
        sqlx::query(
            "INSERT INTO profile_modules (scope_name, module_id) VALUES ('books', 'accounting')",
        )
        .execute(&pool)
        .await
        .unwrap();
        let options = posting_options(CurrencyConversionOptions::default());
        crate::capabilities::for_profile(&pool, "books")
            .await
            .unwrap()
            .validate_row_options(Some(options.values()))
            .unwrap();
        sqlx::query("DELETE FROM profile_modules WHERE scope_name = 'books'")
            .execute(&pool)
            .await
            .unwrap();
        let table = TableContext {
            schema_id: 1,
            profile_name: "books",
            table_definition_id: 1,
            table_name: "entries",
            qualified_table: "books.entries",
        };
        let names = ColumnNames::default();
        let mut data = PhysicalRow::from_storage(std::collections::HashMap::new());
        let mut input = RowInput {
            reference_match: common::proto::komp_ac::tables_data::ImportReferenceMatch::Key,
            table,
            mutation: RowMutation::Insert,
            columns: &[],
            names: &names,
            data: &mut data,
            options: Some(options.values()),
        };
        let registry = registry();
        let error = registry.row_input(&pool, &mut input).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        let mut tx = pool.begin().await.unwrap();
        let error = registry
            .prepare_write(&mut tx, &mut input)
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        let context = RowContext {
            table,
            mutation: RowMutation::Update,
            record_id: Some(1),
            revision: 1,
            actor_id: None,
            previous: None,
            changes: None,
            options: Some(options.values()),
        };
        let error = registry
            .row(&mut tx, RowPhase::BeforeWrite, &context)
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        input.options = None;
        registry.prepare_write(&mut tx, &mut input).await.unwrap();
        tx.rollback().await.unwrap();
    }
}
