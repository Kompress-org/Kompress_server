use crate::common::{setup_isolated_db, superadmin_request, unique_profile_name};
use common::proto::kompress::table_definition::{
    ColumnDefinition, GetProfileDetailsRequest, PostTableDefinitionRequest,
    SetRowDisplayColumnsRequest,
};
use common::proto::kompress::tables_data::GetTableDataRequest;
use server::db::DatabaseContext;
use server::table_definition::{
    get_profile_details, post_table_definition, set_row_display_columns,
};
use server::tables_data::get_table_data;
use tonic::Code;

async fn create_table(pool: &DatabaseContext, profile_name: &str) {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.to_string(),
            table_name: "records".to_string(),
            accounting_currency: String::new(),
            rate_source_id: String::new(),
            columns: vec![
                ColumnDefinition {
                    name: "code".to_string(),
                    field_type: "text".to_string(),
                    ..Default::default()
                },
                ColumnDefinition {
                    name: "name".to_string(),
                    field_type: "text".to_string(),
                    ..Default::default()
                },
            ],
            row_display_columns: vec!["code".to_string()],
            ..Default::default()
        },
    )
    .await
    .expect("table should be created");
}

#[tokio::test]
#[parallel(db)]
async fn changes_row_display_columns_after_rows_have_been_stored() {
    let pool = setup_isolated_db().await;
    let pool = server::db::DatabaseContext::new(pool.pool().clone());
    if let Err(error) = server::auth::rbac::init_rbac(&pool).await {
        assert!(
            server::auth::rbac::enforce(
                server::auth::rbac::SUPERADMIN,
                server::auth::rbac::area::TABLE,
                server::auth::rbac::MANAGE,
            )
            .expect("RBAC must be initialized before reading profile details"),
            "Superadmin must manage table definitions after RBAC initialization: {error}",
        );
    }
    let profile_name = unique_profile_name();
    create_table(&pool, &profile_name).await;

    let insert = format!(
        r#"INSERT INTO "{profile_name}"."records" ("1", "2") VALUES ('C-1', 'First') RETURNING id"#
    );
    let row_id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(insert))
        .fetch_one(&pool)
        .await
        .expect("a row should be stored before the presentation change");

    let read_request = GetTableDataRequest {
        profile_name: profile_name.clone(),
        table_name: "records".to_string(),
        id: row_id,
    };
    for _ in 0..2 {
        let row = get_table_data(&pool, read_request.clone()).await.unwrap();
        assert_eq!(row.row_display_values, ["C-1"]);
    }

    let updated = set_row_display_columns(
        &pool,
        SetRowDisplayColumnsRequest {
            profile_name: profile_name.clone(),
            table_name: "records".to_string(),
            row_display_columns: vec!["name".to_string(), "code".to_string()],
            expected_table_revision: 1,
        },
    )
    .await
    .expect("row display metadata should be editable on a populated table");
    assert_eq!(updated.row_display_columns, ["name", "code"]);
    assert_eq!(updated.table_revision, 2);
    let row = get_table_data(&pool, read_request.clone()).await.unwrap();
    assert_eq!(row.row_display_values, ["First", "C-1"]);

    let details = get_profile_details(
        &pool,
        superadmin_request(GetProfileDetailsRequest {
            profile_name: profile_name.clone(),
        }),
    )
    .await
    .expect("updated details should load")
    .into_inner();
    let table = details
        .tables
        .iter()
        .find(|table| table.name == "records")
        .expect("table should be present");
    assert_eq!(table.row_display_columns, ["name", "code"]);

    let count_sql = format!(r#"SELECT COUNT(*) FROM "{profile_name}"."records""#);
    let stored_rows = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(count_sql))
        .fetch_one(&pool)
        .await
        .expect("stored rows should remain readable");
    assert_eq!(stored_rows, 1);

    let unchanged = set_row_display_columns(
        &pool,
        SetRowDisplayColumnsRequest {
            profile_name: profile_name.clone(),
            table_name: "records".to_string(),
            row_display_columns: vec!["name".to_string(), "code".to_string()],
            expected_table_revision: 2,
        },
    )
    .await
    .expect("repeating the current selection should be a no-op");
    assert_eq!(unchanged.table_revision, 2);

    let stale = set_row_display_columns(
        &pool,
        SetRowDisplayColumnsRequest {
            profile_name,
            table_name: "records".to_string(),
            row_display_columns: vec!["code".to_string()],
            expected_table_revision: 1,
        },
    )
    .await
    .expect_err("a stale display edit should be refused");
    assert_eq!(stale.code(), Code::FailedPrecondition);
    let row = get_table_data(&pool, read_request).await.unwrap();
    assert_eq!(row.row_display_values, ["First", "C-1"]);
}

#[tokio::test]
#[parallel(db)]
async fn rejects_unknown_and_duplicate_row_display_columns() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();
    create_table(&pool, &profile_name).await;

    let duplicate = set_row_display_columns(
        &pool,
        SetRowDisplayColumnsRequest {
            profile_name: profile_name.clone(),
            table_name: "records".to_string(),
            row_display_columns: vec!["name".to_string(), "name".to_string()],
            expected_table_revision: 1,
        },
    )
    .await
    .expect_err("duplicate display columns should be refused");
    assert_eq!(duplicate.code(), Code::InvalidArgument);

    let unknown = set_row_display_columns(
        &pool,
        SetRowDisplayColumnsRequest {
            profile_name,
            table_name: "records".to_string(),
            row_display_columns: vec!["missing".to_string()],
            expected_table_revision: 1,
        },
    )
    .await
    .expect_err("unknown display columns should be refused");
    assert_eq!(unknown.code(), Code::InvalidArgument);
}
