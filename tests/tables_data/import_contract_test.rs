//! Rows are prepared for one table at one import revision. Another table can
//! take its name, even with the same revision, and must never receive them.

use crate::common::{import_contract, reviewed_deletion, setup_isolated_db, unique_profile_name};
use common::cell_input::value_writes;
use common::domain::ImportContractRef;
use common::proto::kompress::common::{CellValue, cell_value::Kind};
use common::proto::kompress::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use common::proto::kompress::tables_data::tables_data_server::TablesData;
use common::proto::kompress::tables_data::{
    BeginTableDataImportRequest, CommitTableDataImportRequest, StageTableDataImportRequest,
    TableDataImportRow,
};
use server::db::DatabaseContext;
use server::table_definition::{delete_table, post_table_definition};
use server::tables_data::grpc::TablesDataService;
use tonic::{Code, Request, Status};
use uuid::Uuid;

const TABLE: &str = "items";

struct Import {
    pool: DatabaseContext,
    profile: String,
    service: TablesDataService,
    actor: Uuid,
    id: String,
}

fn request<T>(actor: Uuid, message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.extensions_mut().insert(server::auth::jwt::Claims { sub: actor, exp: i64::MAX, iat: 0, epoch: 0 });
    request
}

async fn create(pool: &DatabaseContext, profile: &str, table: &str) -> ImportContractRef {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            profile_name: profile.into(),
            table_name: table.into(),
            columns: vec![ColumnDefinition {
                name: "label".into(),
                field_type: "text".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    import_contract(pool, profile, table).await
}

/// Deletes the table and makes the same one again under its name.
async fn replace(import: &Import) -> ImportContractRef {
    let deletion = reviewed_deletion(&import.pool, &import.profile, TABLE, false).await;
    delete_table(&import.pool, deletion, false).await.unwrap();
    create(&import.pool, &import.profile, TABLE).await
}

impl Import {
    async fn begin() -> (Self, ImportContractRef) {
        let pool = setup_isolated_db().await;
        let _ = server::auth::rbac::init_rbac(&pool).await;
        let profile = unique_profile_name();
        let contract = create(&pool, &profile, TABLE).await;
        let actor = sqlx::query_scalar("SELECT id FROM users WHERE role = 'superadmin'").fetch_one(&pool).await.unwrap();
        let (indexer_tx, _) = tokio::sync::mpsc::channel(16);
        let service = TablesDataService { db_pool: pool.clone(), indexer_tx };
        let id = service
            .begin_table_data_import(request(actor, BeginTableDataImportRequest {
                profile_name: profile.clone(),
            }))
            .await
            .unwrap()
            .into_inner()
            .import_id;
        (Self { pool, profile, service, actor, id }, contract)
    }

    fn chunk(&self, contract: ImportContractRef, label: &str) -> StageTableDataImportRequest {
        let row = TableDataImportRow {
            data: value_writes([("label".into(), CellValue { kind: Some(Kind::Text(label.into())) })]),
            ..Default::default()
        };
        contract.stage_request(self.id.clone(), TABLE.into(), vec![row])
    }

    async fn stage(&self, chunk: StageTableDataImportRequest) -> Result<(), Status> {
        self.service.stage_table_data_import(request(self.actor, chunk)).await.map(drop)
    }

    async fn commit(&self) -> Result<i64, Status> {
        let commit = CommitTableDataImportRequest { import_id: self.id.clone() };
        let response = self.service.commit_table_data_import(request(self.actor, commit)).await?;
        Ok(response.into_inner().inserted_rows)
    }

    async fn labels(&self) -> Vec<String> {
        let column: String = sqlx::query_scalar(
            "SELECT c.physical_name FROM table_definition_columns c
             WHERE c.table_definition_id = $1 AND c.display_name = 'label'",
        )
        .bind(import_contract(&self.pool, &self.profile, TABLE).await.table_id.get())
        .fetch_one(&self.pool)
        .await
        .unwrap();
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT \"{column}\" FROM \"{}\".\"{TABLE}\" ORDER BY id",
            self.profile
        )))
        .fetch_all(&self.pool)
        .await
        .unwrap()
    }

    async fn staged(&self) -> i64 {
        sqlx::query_scalar(
            "SELECT (SELECT COUNT(*) FROM table_data_import_staged_rows)
                  + (SELECT COUNT(*) FROM table_data_import_staged_tables)",
        )
        .fetch_one(&self.pool)
        .await
        .unwrap()
    }
}

fn refused(result: Result<impl std::fmt::Debug, Status>, code: Code) -> Status {
    let error = result.unwrap_err();
    assert_eq!(error.code(), code, "{error:?}");
    error
}

#[tokio::test]
#[parallel(db)]
async fn rows_prepared_for_a_replaced_table_are_refused_from_the_first_chunk() {
    let (import, prepared) = Import::begin().await;
    let current = replace(&import).await;
    assert_ne!(current.table_id, prepared.table_id);
    assert_eq!(current.revision, prepared.revision, "the revision alone cannot tell them apart");

    let error = refused(import.stage(import.chunk(prepared, "old")).await, Code::FailedPrecondition);
    assert!(error.message().contains(TABLE), "{}", error.message());
    assert_eq!(import.staged().await, 0);

    import.stage(import.chunk(current, "new")).await.unwrap();
    assert_eq!(import.commit().await.unwrap(), 1);
    assert_eq!(import.labels().await, ["new"]);
    // A repeated commit answers with the first result.
    assert_eq!(import.commit().await.unwrap(), 1);
    assert_eq!(import.labels().await, ["new"]);
}

#[tokio::test]
#[parallel(db)]
async fn a_table_replaced_after_the_first_chunk_receives_nothing() {
    let (import, prepared) = Import::begin().await;
    import.stage(import.chunk(prepared, "first")).await.unwrap();
    let current = replace(&import).await;
    refused(import.stage(import.chunk(prepared, "second")).await, Code::FailedPrecondition);
    // The import belongs to the table its first chunk was prepared for.
    refused(import.stage(import.chunk(current, "second")).await, Code::FailedPrecondition);
    refused(import.commit().await, Code::FailedPrecondition);
    assert!(import.labels().await.is_empty());
}

#[tokio::test]
#[parallel(db)]
async fn every_chunk_names_its_table_and_revision() {
    let (import, contract) = Import::begin().await;
    let chunk = || import.chunk(contract, "row");
    for incomplete in [
        StageTableDataImportRequest { table_id: 0, ..chunk() },
        StageTableDataImportRequest { table_id: -1, ..chunk() },
        StageTableDataImportRequest { expected_import_revision: 0, ..chunk() },
    ] {
        refused(import.stage(incomplete).await, Code::InvalidArgument);
    }
    import.stage(chunk()).await.unwrap();
    refused(import.stage(StageTableDataImportRequest { table_id: 0, ..chunk() }).await, Code::InvalidArgument);
    assert_eq!(import.commit().await.unwrap(), 1);
}

#[tokio::test]
#[parallel(db)]
async fn a_table_of_another_name_or_profile_is_not_the_prepared_one() {
    let (import, contract) = Import::begin().await;
    let sibling = create(&import.pool, &import.profile, "others").await;
    let foreign = create(&import.pool, &unique_profile_name(), TABLE).await;
    for other in [sibling, foreign] {
        assert_ne!(other.table_id, contract.table_id);
        refused(import.stage(import.chunk(other, "row")).await, Code::FailedPrecondition);
    }
    assert_eq!(import.staged().await, 0);
}

#[tokio::test]
#[parallel(db)]
async fn a_later_revision_of_the_same_table_is_refused_at_every_step() {
    let (import, contract) = Import::begin().await;
    import.stage(import.chunk(contract, "first")).await.unwrap();
    sqlx::query("UPDATE table_definitions SET import_revision = import_revision + 1 WHERE id = $1")
        .bind(contract.table_id.get())
        .execute(&import.pool)
        .await
        .unwrap();
    refused(import.stage(import.chunk(contract, "second")).await, Code::FailedPrecondition);
    refused(import.commit().await, Code::FailedPrecondition);
    assert!(import.labels().await.is_empty());
}
