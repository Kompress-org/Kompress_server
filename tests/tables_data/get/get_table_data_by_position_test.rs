use server::db::DatabaseContext;
// tests/tables_data/handlers/get_table_data_by_position_test.rs
use crate::common::{resolve_db_column_name, setup_isolated_db};
use common::proto::kompress::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use common::proto::kompress::tables_data::{
    GetAdjacentTableDataRequest, GetLastTableDataRequest, GetTableDataByPositionRequest,
    RowIdDirection, RowNavigationMode,
};
use rstest::{fixture, rstest};
use server::table_definition::post_table_definition;
use server::tables_data::{
    get_adjacent_table_data, get_last_table_data, get_table_data_by_position,
};
use tonic;

#[fixture]
async fn pool() -> DatabaseContext {
    setup_isolated_db().await
}

#[fixture]
async fn closed_pool(#[future] pool: DatabaseContext) -> DatabaseContext {
    let pool = pool.await;
    pool.close().await;
    pool
}

async fn setup_test_environment(pool: &DatabaseContext) -> (String, String, i64) {
    // Create unique profile and table names
    let profile_name = format!("test_profile_{}", jiff::Timestamp::now().as_nanosecond());
    let table_name = format!("test_table_{}", jiff::Timestamp::now().as_nanosecond());

    // Use the table definition handler to create the table properly
    let request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        columns: vec![ColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "firma".to_string(),
            field_type: "text".to_string(),
            currency: String::new(),
        }],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };

    post_table_definition(pool, request).await.unwrap();

    // Get the schema_id for cleanup
    let schema_id = sqlx::query_scalar!("SELECT id FROM schemas WHERE name = $1", profile_name)
        .fetch_one(pool)
        .await
        .unwrap();

    (profile_name, table_name, schema_id)
}

async fn cleanup_test_environment(pool: &DatabaseContext, schema_id: i64, profile_name: &str) {
    let mut tx = pool.begin().await.unwrap();

    // Cleanup order matters!
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"DROP SCHEMA IF EXISTS "{}" CASCADE"#,
        profile_name
    )))
    .execute(&mut *tx)
    .await
    .unwrap();

    sqlx::query!(
        "DELETE FROM table_definitions WHERE schema_id = $1",
        schema_id
    )
    .execute(&mut *tx)
    .await
    .unwrap();

    sqlx::query!("DELETE FROM schemas WHERE id = $1", schema_id)
        .execute(&mut *tx)
        .await
        .unwrap();

    tx.commit().await.unwrap();
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_last_table_data_and_id_navigation_skip_deleted_rows(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let (profile_name, table_name, schema_id) = setup_test_environment(&pool).await;
    let firma_column = resolve_db_column_name(&pool, &profile_name, &table_name, "firma").await;

    let first_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}") VALUES ('First') RETURNING id"#,
        profile_name, table_name, firma_column
    )))
    .fetch_one(&pool)
    .await
    .unwrap();
    let deleted_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}", deleted) VALUES ('Deleted', TRUE) RETURNING id"#,
        profile_name, table_name, firma_column
    )))
    .fetch_one(&pool)
    .await
    .unwrap();
    let last_visible_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}") VALUES ('Last visible') RETURNING id"#,
        profile_name, table_name, firma_column
    )))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(first_id < deleted_id && deleted_id < last_visible_id);

    let response = get_last_table_data(
        &pool,
        GetLastTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: table_name.clone(),
            navigation_mode: RowNavigationMode::Id as i32,
        },
    )
    .await
    .unwrap();

    assert_eq!(response.last_id, last_visible_id);
    let navigation = response.navigation.unwrap();
    assert_eq!(navigation.current, last_visible_id as u64);
    assert_eq!(navigation.total, last_visible_id as u64);
    assert_eq!(
        response.row.unwrap().data["id"],
        last_visible_id.to_string()
    );

    let next = get_adjacent_table_data(
        &pool,
        GetAdjacentTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: table_name.clone(),
            anchor_id: first_id,
            direction: RowIdDirection::Next as i32,
            navigation_mode: RowNavigationMode::Id as i32,
            anchor_position: first_id as u64,
        },
    )
    .await
    .unwrap();
    assert_eq!(next.row.unwrap().data["id"], last_visible_id.to_string());
    assert_eq!(next.navigation.unwrap().total, last_visible_id as u64);

    let previous = get_adjacent_table_data(
        &pool,
        GetAdjacentTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: table_name.clone(),
            anchor_id: last_visible_id,
            direction: RowIdDirection::Previous as i32,
            navigation_mode: RowNavigationMode::Id as i32,
            anchor_position: last_visible_id as u64,
        },
    )
    .await
    .unwrap();
    assert_eq!(previous.row.unwrap().data["id"], first_id.to_string());

    let after_last = get_adjacent_table_data(
        &pool,
        GetAdjacentTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: table_name.clone(),
            anchor_id: last_visible_id,
            direction: RowIdDirection::Next as i32,
            navigation_mode: RowNavigationMode::Id as i32,
            anchor_position: last_visible_id as u64,
        },
    )
    .await
    .unwrap();
    assert!(after_last.row.is_none(), "soft-deleted ids must be skipped");

    cleanup_test_environment(&pool, schema_id, &profile_name).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_last_table_data_returns_no_row_for_empty_table(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let (profile_name, table_name, schema_id) = setup_test_environment(&pool).await;

    let response = get_last_table_data(
        &pool,
        GetLastTableDataRequest {
            profile_name: profile_name.clone(),
            table_name,
            navigation_mode: RowNavigationMode::Position as i32,
        },
    )
    .await
    .unwrap();

    assert_eq!(response.last_id, 0);
    assert!(response.row.is_none());
    let navigation = response.navigation.unwrap();
    assert_eq!(navigation.current, 1);
    assert_eq!(navigation.total, 0);

    cleanup_test_environment(&pool, schema_id, &profile_name).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_retrieves_correct_record_by_position(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let (profile_name, table_name, schema_id) = setup_test_environment(&pool).await;
    let firma_column = resolve_db_column_name(&pool, &profile_name, &table_name, "firma").await;

    // Insert test data
    let mut tx = pool.begin().await.unwrap();
    let id1: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}") VALUES ('Test 1') RETURNING id"#,
        profile_name, table_name, firma_column
    )))
    .fetch_one(&mut *tx)
    .await
    .unwrap();

    let id2: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}") VALUES ('Test 2') RETURNING id"#,
        profile_name, table_name, firma_column
    )))
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();

    // Test position 1
    let request = GetTableDataByPositionRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        position: 1,
        record_id: 0,
        navigation_mode: RowNavigationMode::Position as i32,
    };
    let response = get_table_data_by_position(&pool, request).await.unwrap();
    assert_eq!(response.data["id"], id1.to_string());
    let navigation = response.navigation.unwrap();
    assert_eq!(navigation.current, 1);
    assert_eq!(navigation.total, 2);

    // Test position 2
    let request = GetTableDataByPositionRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        position: 2,
        record_id: 0,
        navigation_mode: RowNavigationMode::Position as i32,
    };
    let response = get_table_data_by_position(&pool, request).await.unwrap();
    assert_eq!(response.data["id"], id2.to_string());
    let navigation = response.navigation.unwrap();
    assert_eq!(navigation.current, 2);
    assert_eq!(navigation.total, 2);

    let response = get_table_data_by_position(
        &pool,
        GetTableDataByPositionRequest {
            profile_name: profile_name.clone(),
            table_name: table_name.clone(),
            position: 0,
            record_id: id2,
            navigation_mode: RowNavigationMode::Position as i32,
        },
    )
    .await
    .unwrap();
    let navigation = response.navigation.unwrap();
    assert_eq!(navigation.current, 2);
    assert_eq!(navigation.total, 2);

    cleanup_test_environment(&pool, schema_id, &profile_name).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_excludes_deleted_records(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let (profile_name, table_name, schema_id) = setup_test_environment(&pool).await;
    let firma_column = resolve_db_column_name(&pool, &profile_name, &table_name, "firma").await;

    // Insert test data
    let mut tx = pool.begin().await.unwrap();
    let id1: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}") VALUES ('Test 1') RETURNING id"#,
        profile_name, table_name, firma_column
    )))
    .fetch_one(&mut *tx)
    .await
    .unwrap();

    // Insert and delete a record
    let deleted_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}") VALUES ('Deleted') RETURNING id"#,
        profile_name, table_name, firma_column
    )))
    .fetch_one(&mut *tx)
    .await
    .unwrap();

    let id2: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}") VALUES ('Test 2') RETURNING id"#,
        profile_name, table_name, firma_column
    )))
    .fetch_one(&mut *tx)
    .await
    .unwrap();

    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"UPDATE "{}"."{}" SET deleted = true WHERE id = $1"#,
        profile_name, table_name
    )))
    .bind(deleted_id)
    .execute(&mut *tx)
    .await
    .unwrap();

    tx.commit().await.unwrap();

    // Test positions
    let request = GetTableDataByPositionRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        position: 1,
        record_id: 0,
        navigation_mode: RowNavigationMode::Position as i32,
    };
    let response = get_table_data_by_position(&pool, request).await.unwrap();
    assert_eq!(response.data["id"], id1.to_string());

    let request = GetTableDataByPositionRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        position: 2,
        record_id: 0,
        navigation_mode: RowNavigationMode::Position as i32,
    };
    let response = get_table_data_by_position(&pool, request).await.unwrap();
    assert_eq!(response.data["id"], id2.to_string());

    cleanup_test_environment(&pool, schema_id, &profile_name).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_invalid_position(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let (profile_name, table_name, schema_id) = setup_test_environment(&pool).await;
    let firma_column = resolve_db_column_name(&pool, &profile_name, &table_name, "firma").await;

    // Test position 0
    let request = GetTableDataByPositionRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        position: 0,
        record_id: 0,
        navigation_mode: RowNavigationMode::Position as i32,
    };
    let result = get_table_data_by_position(&pool, request).await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::InvalidArgument);

    // Test negative position
    let request = GetTableDataByPositionRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        position: -1,
        record_id: 0,
        navigation_mode: RowNavigationMode::Position as i32,
    };
    let result = get_table_data_by_position(&pool, request).await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::InvalidArgument);

    cleanup_test_environment(&pool, schema_id, &profile_name).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_position_out_of_bounds(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let (profile_name, table_name, schema_id) = setup_test_environment(&pool).await;
    let firma_column = resolve_db_column_name(&pool, &profile_name, &table_name, "firma").await;

    // Insert one record
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}") VALUES ('Test 1')"#,
        profile_name, table_name, firma_column
    )))
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();

    // Test position beyond count
    let request = GetTableDataByPositionRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        position: 2,
        record_id: 0,
        navigation_mode: RowNavigationMode::Position as i32,
    };
    let result = get_table_data_by_position(&pool, request).await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::NotFound);

    cleanup_test_environment(&pool, schema_id, &profile_name).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_table_not_in_profile(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let (profile_name, _, schema_id) = setup_test_environment(&pool).await;

    // Test with non-existent table
    let request = GetTableDataByPositionRequest {
        profile_name,
        table_name: "non_existent_table".to_string(),
        position: 1,
        record_id: 0,
        navigation_mode: RowNavigationMode::Position as i32,
    };
    let result = get_table_data_by_position(&pool, request).await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::NotFound);

    cleanup_test_environment(&pool, schema_id, "dummy_table").await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_profile_not_found(#[future] pool: DatabaseContext) {
    let pool = pool.await;

    let request = GetTableDataByPositionRequest {
        profile_name: "nonexistent_profile".to_string(),
        table_name: "adresar".to_string(),
        position: 1,
        record_id: 0,
        navigation_mode: RowNavigationMode::Position as i32,
    };
    let result = get_table_data_by_position(&pool, request).await;

    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::NotFound);
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_database_error(#[future] closed_pool: DatabaseContext) {
    let closed_pool = closed_pool.await;
    let request = GetTableDataByPositionRequest {
        profile_name: "test".to_string(),
        table_name: "test".to_string(),
        position: 1,
        record_id: 0,
        navigation_mode: RowNavigationMode::Position as i32,
    };
    let result = get_table_data_by_position(&closed_pool, request).await;

    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::Internal);
}
