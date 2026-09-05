// tests/tables_data/post/link_display_value_test.rs
//! A link may be given as the name the target table displays its rows under,
//! not only as that row's id. These tests pin what "the name" means -- the
//! target's own `row_display_columns`, joined the way every picker joins them
//! -- and pin the two refusals that keep an unattended import honest: a name
//! nothing answers to, and a name two rows answer to.

use server::db::DatabaseContext;
use crate::common::{setup_isolated_db, unique_profile_name};
use common::proto::komp_ac::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use common::proto::komp_ac::tables_data::tables_data_server::TablesData;
use common::proto::komp_ac::tables_data::{
    AbortTableDataImportRequest, BeginTableDataImportRequest, CommitTableDataImportRequest,
    GetTableDataRequest, PostTableDataRequest, StageTableDataImportRequest, TableDataImportRow,
};
use prost_types::Value;
use prost_types::value::Kind;
use server::table_definition::post_table_definition;
use server::tables_data::grpc::TablesDataService;
use server::tables_data::{get_table_data, post_table_data};
use std::collections::HashMap;
use tokio::sync::mpsc;
use tonic::Request;
use uuid::Uuid;

const LINK_ALIAS: &str = "category";
const PARENT_TABLE: &str = "categories";
const CHILD_TABLE: &str = "products";

struct LinkedTables {
    pool: DatabaseContext,
    profile_name: String,
}

fn column(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        linked_value: None,
        required: false,
        name: name.to_string(),
        field_type: field_type.to_string(),
        rounding: 0,
        quantity_ledger: false,
        boolean_ledger: 0,
        currency: String::new(),
    }
}

fn text(value: &str) -> Value {
    Value {
        kind: Some(Kind::StringValue(value.to_string())),
    }
}

async fn import_contract_revision(
    pool: &DatabaseContext,
    profile_name: &str,
    table_name: &str,
) -> i64 {
    sqlx::query_scalar::<_, i64>(
        r#"SELECT definition.import_revision
           FROM table_definitions definition
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = $1 AND definition.table_name = $2"#,
    )
    .bind(profile_name)
    .bind(table_name)
    .fetch_one(pool)
    .await
    .expect("import contract revision must exist")
}

async fn bump_table_definition_revision(
    pool: &DatabaseContext,
    profile_name: &str,
    table_name: &str,
) {
    sqlx::query(
        r#"UPDATE table_definitions definition
           SET row_display_columns = row_display_columns
           FROM schemas profile
           WHERE profile.id = definition.schema_id
             AND profile.name = $1
             AND definition.table_name = $2"#,
    )
    .bind(profile_name)
    .bind(table_name)
    .execute(pool)
    .await
    .expect("test must change the table definition revision");
}

/// A parent whose rows are displayed under `parent_display_columns`, and a
/// child that links to it.
async fn linked_tables(
    parent_columns: Vec<ColumnDefinition>,
    parent_display_columns: Vec<String>,
) -> LinkedTables {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: "ecb".to_string(),
            global: false,
            profile_name: profile_name.clone(),
            table_name: PARENT_TABLE.to_string(),
            columns: parent_columns,
            row_display_columns: parent_display_columns,
            accounting_currency: "EUR".to_string(),
            ..Default::default()
        },
    )
    .await
    .expect("parent table must be created");

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: "ecb".into(),
            global: false,
            profile_name: profile_name.clone(),
            table_name: CHILD_TABLE.to_string(),
            columns: vec![
                column("label", "text"),
                column(LINK_ALIAS, &format!("link({PARENT_TABLE})")),
            ],
            row_display_columns: vec!["label".to_string()],
            accounting_currency: "EUR".to_string(),
            ..Default::default()
        },
    )
    .await
    .expect("child table must be created");

    LinkedTables { pool, profile_name }
}

/// The common shape: one text display column, named `name`.
async fn tables_displayed_by_name() -> LinkedTables {
    linked_tables(vec![column("name", "text")], vec!["name".to_string()]).await
}

async fn insert_parent(context: &LinkedTables, values: &[(&str, &str)]) -> i64 {
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let data = values
        .iter()
        .map(|(column, value)| ((*column).to_string(), text(value)))
        .collect::<HashMap<_, _>>();

    post_table_data(
        &context.pool,
        PostTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: PARENT_TABLE.to_string(),
            data,
        },
        &indexer_tx,
    )
    .await
    .expect("parent row must be insertable")
    .inserted_id
}

/// Inserts a child whose link column carries `link_value`, returning what the
/// stored row ended up holding for that link.
async fn insert_child_link(
    context: &LinkedTables,
    label: &str,
    link_value: &str,
) -> Result<String, tonic::Status> {
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let mut data = HashMap::new();
    data.insert("label".to_string(), text(label));
    data.insert(LINK_ALIAS.to_string(), text(link_value));

    let inserted = post_table_data(
        &context.pool,
        PostTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: CHILD_TABLE.to_string(),
            data,
        },
        &indexer_tx,
    )
    .await?;

    let row = get_table_data(
        &context.pool,
        GetTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: CHILD_TABLE.to_string(),
            id: inserted.inserted_id,
        },
    )
    .await
    .expect("the inserted child must be readable");

    Ok(row.data[LINK_ALIAS].clone())
}

#[tokio::test]
#[parallel(db)]
async fn a_link_given_as_the_display_value_stores_that_rows_id() {
    let context = tables_displayed_by_name().await;
    let parent_id = insert_parent(&context, &[("name", "aaa")]).await;

    let stored = insert_child_link(&context, "a product", "aaa")
        .await
        .expect("a link given by name must be accepted");

    assert_eq!(
        stored,
        parent_id.to_string(),
        "the link must hold the id of the row displayed as 'aaa'"
    );
}

#[tokio::test]
#[parallel(db)]
async fn an_id_is_still_an_id() {
    // What an export writes is what an import must be able to read back, so a
    // numeric link value has to keep meaning the row id and nothing else.
    let context = tables_displayed_by_name().await;
    let parent_id = insert_parent(&context, &[("name", "aaa")]).await;

    let stored = insert_child_link(&context, "a product", &parent_id.to_string())
        .await
        .expect("a link given by id must keep working");

    assert_eq!(stored, parent_id.to_string());
}

#[tokio::test]
#[parallel(db)]
async fn several_display_columns_join_with_single_spaces() {
    let context = linked_tables(
        vec![column("name", "text"), column("ico", "text")],
        vec!["name".to_string(), "ico".to_string()],
    )
    .await;
    let parent_id = insert_parent(&context, &[("name", "Acme s.r.o."), ("ico", "12313")]).await;

    let stored = insert_child_link(&context, "a product", "Acme s.r.o. 12313")
        .await
        .expect("the joined display value must be accepted");

    assert_eq!(stored, parent_id.to_string());
}

#[tokio::test]
#[parallel(db)]
async fn an_empty_display_column_drops_out_of_the_name() {
    // A row missing its second display column reads the same as a table that
    // never had one, which is how the label is written everywhere else.
    let context = linked_tables(
        vec![column("name", "text"), column("ico", "text")],
        vec!["name".to_string(), "ico".to_string()],
    )
    .await;
    let parent_id = insert_parent(&context, &[("name", "Acme s.r.o.")]).await;

    let stored = insert_child_link(&context, "a product", "Acme s.r.o.")
        .await
        .expect("a row with one display value must be nameable by it");

    assert_eq!(stored, parent_id.to_string());
}

#[tokio::test]
#[parallel(db)]
async fn a_name_no_row_answers_to_is_refused() {
    let context = tables_displayed_by_name().await;
    insert_parent(&context, &[("name", "aaa")]).await;

    let error = insert_child_link(&context, "a product", "bbb")
        .await
        .expect_err("a name nothing answers to must be refused");

    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    // The caller has to be able to find the offending cell in their file, so
    // the column, the target table and the value all have to be in the message.
    for expected in [LINK_ALIAS, PARENT_TABLE, "bbb"] {
        assert!(
            error.message().contains(expected),
            "the refusal must name '{expected}', got: {}",
            error.message()
        );
    }
}

#[tokio::test]
#[parallel(db)]
async fn a_name_two_rows_answer_to_is_refused() {
    let context = tables_displayed_by_name().await;
    insert_parent(&context, &[("name", "aaa")]).await;
    insert_parent(&context, &[("name", "aaa")]).await;

    let error = insert_child_link(&context, "a product", "aaa")
        .await
        .expect_err("an ambiguous name must be refused rather than resolved to the first row");

    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(
        error.message().contains("more than one row"),
        "the refusal must say the name is ambiguous, got: {}",
        error.message()
    );
}

#[tokio::test]
#[parallel(db)]
async fn a_target_with_no_display_columns_says_so() {
    let context = linked_tables(vec![column("name", "text")], Vec::new()).await;
    insert_parent(&context, &[("name", "aaa")]).await;

    let error = insert_child_link(&context, "a product", "aaa")
        .await
        .expect_err("a target that names no display columns cannot be linked to by name");

    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(
        error.message().contains("row display columns"),
        "the refusal must point at the missing configuration, got: {}",
        error.message()
    );
}

#[tokio::test]
#[parallel(db)]
async fn a_deleted_row_cannot_be_linked_to_by_name() {
    let context = tables_displayed_by_name().await;
    let parent_id = insert_parent(&context, &[("name", "aaa")]).await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE \"{}\".\"{}\" SET deleted = TRUE WHERE id = $1",
        context.profile_name, PARENT_TABLE
    )))
    .bind(parent_id)
    .execute(&context.pool)
    .await
    .expect("the parent row must be markable as deleted");

    let error = insert_child_link(&context, "a product", "aaa")
        .await
        .expect_err("a deleted row must not answer to its name");

    assert_eq!(error.code(), tonic::Code::InvalidArgument);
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

#[tokio::test]
#[parallel(db)]
async fn staged_import_failure_rolls_back_and_success_consumes_the_session() {
    let context = tables_displayed_by_name().await;
    let _ = server::auth::rbac::init_rbac(&context.pool).await;
    insert_parent(&context, &[("name", "aaa")]).await;
    let numeric_parent_id = insert_parent(&context, &[("name", "12345")]).await;
    let actor_id: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE role = 'superadmin'")
        .fetch_one(&context.pool)
        .await
        .expect("test superadmin must exist");
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let service = TablesDataService {
        db_pool: context.pool.clone(),
        indexer_tx,
    };
    let row = |label: &str, link: &str| {
        let mut data = HashMap::new();
        data.insert("label".to_string(), text(label));
        data.insert(LINK_ALIAS.to_string(), text(link));
        TableDataImportRow { data, link_display_columns: Vec::new() }
    };
    let display_row = |label: &str, link: &str| {
        let mut row = row(label, link);
        row.link_display_columns.push(LINK_ALIAS.to_string());
        row
    };

    let expected_table_revision =
        import_contract_revision(&context.pool, &context.profile_name, CHILD_TABLE).await;
    let import_id = service
        .begin_table_data_import(import_request(
            actor_id,
            BeginTableDataImportRequest {
                profile_name: context.profile_name.clone(),
            },
        ))
        .await
        .expect("import session must begin")
        .into_inner()
        .import_id;
    service
        .stage_table_data_import(import_request(
            actor_id,
            StageTableDataImportRequest {
                import_id: import_id.clone(),
                table_name: CHILD_TABLE.to_string(),
                rows: vec![row("valid", "aaa"), row("invalid", "missing")],
                expected_table_revision,
            },
        ))
        .await
        .expect("invalid application data may be staged");
    service
        .commit_table_data_import(import_request(
            actor_id,
            CommitTableDataImportRequest {
                import_id: import_id.clone(),
            },
        ))
        .await
        .expect_err("commit must fail on the invalid second row");

    let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*)::BIGINT FROM \"{}\".\"{}\"",
        context.profile_name, CHILD_TABLE
    )))
    .fetch_one(&context.pool)
    .await
    .expect("child rows must be countable");
    assert_eq!(count, 0);
    service
        .abort_table_data_import(import_request(
            actor_id,
            AbortTableDataImportRequest { import_id },
        ))
        .await
        .expect("failed staged import must remain abortable");

    let import_id = service
        .begin_table_data_import(import_request(
            actor_id,
            BeginTableDataImportRequest {
                profile_name: context.profile_name.clone(),
            },
        ))
        .await
        .expect("replacement import session must begin")
        .into_inner()
        .import_id;
    service
        .stage_table_data_import(import_request(
            actor_id,
            StageTableDataImportRequest {
                import_id: import_id.clone(),
                table_name: CHILD_TABLE.to_string(),
                rows: vec![
                    row("first", "aaa"),
                    row("second", "aaa"),
                    display_row("numeric display", "12345"),
                ],
                expected_table_revision,
            },
        ))
        .await
        .expect("valid rows must stage");
    let committed = service
        .commit_table_data_import(import_request(
            actor_id,
            CommitTableDataImportRequest {
                import_id: import_id.clone(),
            },
        ))
        .await
        .expect("valid staged import must commit")
        .into_inner();
    assert_eq!(committed.inserted_rows, 3);
    let imported_numeric_row_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM \"{}\".\"{}\" WHERE label = 'numeric display'",
        context.profile_name, CHILD_TABLE
    )))
    .fetch_one(&context.pool)
    .await
    .expect("numeric display value import must create its child row");
    let imported_numeric_row = get_table_data(
        &context.pool,
        GetTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: CHILD_TABLE.to_string(),
            id: imported_numeric_row_id,
        },
    )
    .await
    .expect("numeric display value import must be readable");
    assert_eq!(imported_numeric_row.data[LINK_ALIAS], numeric_parent_id.to_string());
    let repeated = service
        .commit_table_data_import(import_request(
            actor_id,
            CommitTableDataImportRequest {
                import_id: import_id.clone(),
            },
        ))
        .await
        .expect("a lost commit response must be safely retryable")
        .into_inner();
    assert_eq!(repeated.inserted_rows, 3);
    assert!(
        !service
            .abort_table_data_import(import_request(
                actor_id,
                AbortTableDataImportRequest { import_id },
            ))
            .await
            .expect("post-commit abort lookup must succeed")
            .into_inner()
            .success
    );
}

#[tokio::test]
#[parallel(db)]
async fn import_refuses_a_changed_table_definition_at_stage_and_commit() {
    let context = tables_displayed_by_name().await;
    let _ = server::auth::rbac::init_rbac(&context.pool).await;
    insert_parent(&context, &[("name", "aaa")]).await;
    let actor_id: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE role = 'superadmin'")
        .fetch_one(&context.pool)
        .await
        .expect("test superadmin must exist");
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let service = TablesDataService {
        db_pool: context.pool.clone(),
        indexer_tx,
    };
    let row = || TableDataImportRow {
        data: HashMap::from([
            ("label".to_string(), text("one")),
            (LINK_ALIAS.to_string(), text("aaa")),
        ]),
        link_display_columns: Vec::new(),
    };

    let stale_revision = import_contract_revision(
        &context.pool,
        &context.profile_name,
        CHILD_TABLE,
    )
    .await;
    bump_table_definition_revision(&context.pool, &context.profile_name, CHILD_TABLE).await;
    let import_id = service
        .begin_table_data_import(import_request(
            actor_id,
            BeginTableDataImportRequest {
                profile_name: context.profile_name.clone(),
            },
        ))
        .await
        .expect("import session must begin")
        .into_inner()
        .import_id;
    let missing_revision = service
        .stage_table_data_import(import_request(
            actor_id,
            StageTableDataImportRequest {
                import_id: import_id.clone(),
                table_name: CHILD_TABLE.to_string(),
                rows: vec![row()],
                expected_table_revision: 0,
            },
        ))
        .await
        .expect_err("staging must require an import-contract revision");
    assert_eq!(missing_revision.code(), tonic::Code::InvalidArgument);
    let stale = service
        .stage_table_data_import(import_request(
            actor_id,
            StageTableDataImportRequest {
                import_id: import_id.clone(),
                table_name: CHILD_TABLE.to_string(),
                rows: vec![row()],
                expected_table_revision: stale_revision,
            },
        ))
        .await
        .expect_err("staging must reject a stale descriptor revision");
    assert_eq!(stale.code(), tonic::Code::FailedPrecondition);
    service
        .abort_table_data_import(import_request(
            actor_id,
            AbortTableDataImportRequest { import_id },
        ))
        .await
        .expect("stale import must remain abortable");

    let current_revision = import_contract_revision(
        &context.pool,
        &context.profile_name,
        CHILD_TABLE,
    )
    .await;
    let import_id = service
        .begin_table_data_import(import_request(
            actor_id,
            BeginTableDataImportRequest {
                profile_name: context.profile_name.clone(),
            },
        ))
        .await
        .expect("replacement import session must begin")
        .into_inner()
        .import_id;
    service
        .stage_table_data_import(import_request(
            actor_id,
            StageTableDataImportRequest {
                import_id: import_id.clone(),
                table_name: CHILD_TABLE.to_string(),
                rows: vec![row()],
                expected_table_revision: current_revision,
            },
        ))
        .await
        .expect("current descriptor revision must stage");
    bump_table_definition_revision(&context.pool, &context.profile_name, CHILD_TABLE).await;
    let changed = service
        .commit_table_data_import(import_request(
            actor_id,
            CommitTableDataImportRequest { import_id },
        ))
        .await
        .expect_err("commit must reject a definition changed after staging");
    assert_eq!(changed.code(), tonic::Code::FailedPrecondition);

    let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*)::BIGINT FROM \"{}\".\"{}\"",
        context.profile_name, CHILD_TABLE
    )))
    .fetch_one(&context.pool)
    .await
    .expect("child rows must be countable");
    assert_eq!(count, 0);
}
