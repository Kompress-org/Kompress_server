use crate::common::{setup_isolated_db, superadmin_request, unique_profile_name};
use common::proto::kompress::table_definition::{
    ColumnDefinition, GetProfileDetailsRequest, PostTableDefinitionRequest, SetTableIndexesRequest,
};
use server::db::DatabaseContext;
use server::table_definition::{get_profile_details, post_table_definition, set_table_indexes};
use tonic::Code;

fn text_column(name: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.to_string(),
        field_type: "text".to_string(),
        ..Default::default()
    }
}

async fn create_table(pool: &DatabaseContext, profile_name: &str) {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.to_string(),
            table_name: "records".to_string(),
            accounting_currency: String::new(),
            rate_source_id: String::new(),
            columns: vec![text_column("code"), text_column("name")],
            indexes: vec!["code".to_string()],
            ..Default::default()
        },
    )
    .await
    .expect("table should be created");
}

#[tokio::test]
#[parallel(db)]
async fn changes_indexes_after_rows_have_been_stored() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();
    create_table(&pool, &profile_name).await;

    let insert =
        format!(r#"INSERT INTO "{profile_name}"."records" ("1", "2") VALUES ('C-1', 'First')"#);
    sqlx::query(sqlx::AssertSqlSafe(insert))
        .execute(&pool)
        .await
        .expect("a row should be stored before changing indexes");

    let updated = set_table_indexes(
        &pool,
        SetTableIndexesRequest {
            profile_name: profile_name.clone(),
            table_name: "records".to_string(),
            indexes: vec!["name".to_string()],
            expected_table_revision: 1,
        },
    )
    .await
    .expect("indexes should be editable on a populated table");
    assert_eq!(updated.indexes, ["name"]);
    assert_eq!(updated.table_revision, 2);

    let physical_indexes = sqlx::query_scalar::<_, String>(
        r#"SELECT indexname FROM pg_indexes
           WHERE schemaname = $1 AND tablename = 'records'"#,
    )
    .bind(&profile_name)
    .fetch_all(&pool)
    .await
    .expect("physical indexes should load");
    assert!(
        physical_indexes
            .iter()
            .any(|index| index == "idx_records_2")
    );
    assert!(
        !physical_indexes
            .iter()
            .any(|index| index == "idx_records_1")
    );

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
    assert_eq!(table.indexes, ["name"]);

    let count_sql = format!(r#"SELECT COUNT(*) FROM "{profile_name}"."records""#);
    let stored_rows = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(count_sql))
        .fetch_one(&pool)
        .await
        .expect("stored rows should remain readable");
    assert_eq!(stored_rows, 1);

    let unchanged = set_table_indexes(
        &pool,
        SetTableIndexesRequest {
            profile_name: profile_name.clone(),
            table_name: "records".to_string(),
            indexes: vec!["name".to_string()],
            expected_table_revision: 2,
        },
    )
    .await
    .expect("repeating the current indexes should be a no-op");
    assert_eq!(unchanged.table_revision, 2);

    let stale = set_table_indexes(
        &pool,
        SetTableIndexesRequest {
            profile_name,
            table_name: "records".to_string(),
            indexes: vec!["code".to_string()],
            expected_table_revision: 1,
        },
    )
    .await
    .expect_err("a stale index edit should be refused");
    assert_eq!(stale.code(), Code::FailedPrecondition);
}

#[tokio::test]
#[parallel(db)]
async fn rejects_unknown_duplicate_and_automatic_indexes() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();
    create_table(&pool, &profile_name).await;

    let duplicate = set_table_indexes(
        &pool,
        SetTableIndexesRequest {
            profile_name: profile_name.clone(),
            table_name: "records".to_string(),
            indexes: vec!["name".to_string(), "name".to_string()],
            expected_table_revision: 1,
        },
    )
    .await
    .expect_err("duplicate indexes should be refused");
    assert_eq!(duplicate.code(), Code::InvalidArgument);

    let unknown = set_table_indexes(
        &pool,
        SetTableIndexesRequest {
            profile_name: profile_name.clone(),
            table_name: "records".to_string(),
            indexes: vec!["missing".to_string()],
            expected_table_revision: 1,
        },
    )
    .await
    .expect_err("unknown index columns should be refused");
    assert_eq!(unknown.code(), Code::InvalidArgument);

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "linked_records".to_string(),
            columns: vec![ColumnDefinition {
                name: "record".to_string(),
                field_type: "link(records)".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .expect("linked table should be created");
    let automatic = set_table_indexes(
        &pool,
        SetTableIndexesRequest {
            profile_name,
            table_name: "linked_records".to_string(),
            indexes: vec!["record".to_string()],
            expected_table_revision: 1,
        },
    )
    .await
    .expect_err("automatic link indexes should not become user-managed");
    assert_eq!(automatic.code(), Code::InvalidArgument);
}
