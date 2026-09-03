use crate::common::{setup_isolated_db, unique_profile_name};
use common::proto::komp_ac::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use common::proto::komp_ac::tables_data::tables_data_server::TablesData;
use common::proto::komp_ac::tables_data::{
    BeginTableDataImportRequest, CommitTableDataImportRequest, CommitTableDataImportResponse,
    StageTableDataImportRequest, TableDataImportRow,
};
use prost_types::Value;
use prost_types::value::Kind;
use server::table_definition::post_table_definition;
use server::tables_data::grpc::TablesDataService;
use std::collections::HashMap;
use tokio::sync::mpsc;
use tonic::Request;
use uuid::Uuid;

const TABLE_NAME: &str = "deleted_required_import";
const REQUIRED_COLUMN: &str = "C.Uctu";

struct ImportContext {
    pool: sqlx::PgPool,
    profile_name: String,
    actor_id: Uuid,
    service: TablesDataService,
    table_revision: i64,
}

fn import_request<T>(actor_id: Uuid, message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.extensions_mut().insert(server::auth::jwt::Claims {
        sub: actor_id,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    request
        .extensions_mut()
        .insert(server::auth::middleware::AuthenticatedUser {
            id: actor_id,
            role: server::auth::rbac::SUPERADMIN.to_string(),
        });
    request
}

async fn import_context() -> ImportContext {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: "ecb".to_string(),
            global: false,
            profile_name: profile_name.clone(),
            table_name: TABLE_NAME.to_string(),
            columns: vec![ColumnDefinition {
                required: true,
                name: REQUIRED_COLUMN.to_string(),
                field_type: server::table_definition::models::ACCOUNT_BALANCE_SIDE_FIELD_TYPE
                    .to_string(),
                rounding: 0,
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
            }],
            row_display_columns: Vec::new(),
            accounting_currency: "EUR".to_string(),
            ..Default::default()
        },
    )
    .await
    .expect("table with required account balance side must be created");

    server::auth::rbac::init_rbac(&pool)
        .await
        .expect("RBAC must initialize");
    let actor_id = sqlx::query_scalar("SELECT id FROM users WHERE role = 'superadmin'")
        .fetch_one(&pool)
        .await
        .expect("test superadmin must exist");
    let table_revision = sqlx::query_scalar::<_, i64>(
        r#"SELECT definition.import_revision
           FROM table_definitions definition
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = $1 AND definition.table_name = $2"#,
    )
    .bind(&profile_name)
    .bind(TABLE_NAME)
    .fetch_one(&pool)
    .await
    .expect("import contract revision must exist");
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let service = TablesDataService {
        db_pool: pool.clone(),
        indexer_tx,
    };
    ImportContext {
        pool,
        profile_name,
        actor_id,
        service,
        table_revision,
    }
}

async fn commit_import(
    context: &ImportContext,
    deleted: bool,
    include_required_as_null: bool,
) -> Result<CommitTableDataImportResponse, tonic::Status> {
    let import_id = context
        .service
        .begin_table_data_import(import_request(
            context.actor_id,
            BeginTableDataImportRequest {
                profile_name: context.profile_name.clone(),
            },
        ))
        .await?
        .into_inner()
        .import_id;
    let mut data = HashMap::from([(
        "deleted".to_string(),
        Value {
            kind: Some(Kind::BoolValue(deleted)),
        },
    )]);
    if include_required_as_null {
        data.insert(
            REQUIRED_COLUMN.to_string(),
            Value {
                kind: Some(Kind::NullValue(0)),
            },
        );
    }
    context
        .service
        .stage_table_data_import(import_request(
            context.actor_id,
            StageTableDataImportRequest {
                import_id: import_id.clone(),
                table_name: TABLE_NAME.to_string(),
                rows: vec![TableDataImportRow { data }],
                expected_table_revision: context.table_revision,
            },
        ))
        .await?;
    Ok(context
        .service
        .commit_table_data_import(import_request(
            context.actor_id,
            CommitTableDataImportRequest { import_id },
        ))
        .await?
        .into_inner())
}

#[tokio::test]
#[parallel(db)]
async fn deleted_import_accepts_empty_required_account_balance_side() {
    let context = import_context().await;

    let committed = commit_import(&context, true, true)
        .await
        .expect("deleted import row must accept an empty required column");
    assert_eq!(committed.inserted_rows, 1);
    assert_eq!(committed.warnings.len(), 1);
    assert_eq!(committed.warnings[0].row_index, 0);
    assert_eq!(committed.warnings[0].table_name, TABLE_NAME);
    assert_eq!(
        committed.warnings[0].message,
        "Deleted row omitted required column 'C.Uctu'"
    );

    let stored = sqlx::query_as::<_, (bool, Option<String>)>(sqlx::AssertSqlSafe(format!(
        "SELECT deleted, \"1\" FROM \"{}\".\"{}\"",
        context.profile_name, TABLE_NAME
    )))
    .fetch_one(&context.pool)
    .await
    .expect("imported deleted row must be stored");
    assert_eq!(stored, (true, None));
}

#[tokio::test]
#[parallel(db)]
async fn deleted_import_accepts_omitted_required_account_balance_side() {
    let context = import_context().await;

    let committed = commit_import(&context, true, false)
        .await
        .expect("deleted import row must accept an omitted required column");

    assert_eq!(committed.inserted_rows, 1);
    assert_eq!(committed.warnings.len(), 1);
    assert_eq!(committed.warnings[0].row_index, 0);
    assert_eq!(
        committed.warnings[0].message,
        "Deleted row omitted required column 'C.Uctu'"
    );
}

#[tokio::test]
#[parallel(db)]
async fn active_import_defaults_empty_required_account_balance_side_to_either() {
    let context = import_context().await;

    let committed = commit_import(&context, false, true)
        .await
        .expect("active import row must default an empty account balance side");

    assert_eq!(committed.inserted_rows, 1);
    let stored = sqlx::query_scalar::<_, Option<String>>(sqlx::AssertSqlSafe(format!(
        "SELECT \"1\" FROM \"{}\".\"{}\"",
        context.profile_name, TABLE_NAME
    )))
    .fetch_one(&context.pool)
    .await
    .expect("imported account balance side must be stored");
    assert_eq!(stored.as_deref(), Some("either"));
}

#[tokio::test]
#[parallel(db)]
async fn active_import_defaults_omitted_required_account_balance_side_to_either() {
    let context = import_context().await;

    let committed = commit_import(&context, false, false)
        .await
        .expect("active import row must default an omitted account balance side");

    assert_eq!(committed.inserted_rows, 1);
    let stored = sqlx::query_scalar::<_, Option<String>>(sqlx::AssertSqlSafe(format!(
        "SELECT \"1\" FROM \"{}\".\"{}\"",
        context.profile_name, TABLE_NAME
    )))
    .fetch_one(&context.pool)
    .await
    .expect("imported account balance side must be stored");
    assert_eq!(stored.as_deref(), Some("either"));
}
