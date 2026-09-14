use server::db::DatabaseContext;
use std::time::{SystemTime, UNIX_EPOCH};

use common::proto::komp_ac::table_definition::{
    ColumnDefinition, PostTableDefinitionRequest, PutTableDefinitionRequest,
};
use server::table_definition::{post_table_definition, put_table_definition};
use tonic::Code;

use crate::common::setup_isolated_db;

fn unique_profile_name(prefix: &str) -> String {
    format!(
        "{}_{}",
        prefix,
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time should be after unix epoch")
            .as_nanos()
    )
}

fn text_column(name: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.to_string(),
        field_type: "text".to_string(),
        ..Default::default()
    }
}

async fn create_table(pool: &DatabaseContext, profile_name: &str) -> i64 {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            table_name: "orders".to_string(),
            profile_name: profile_name.to_string(),
            accounting_currency: String::new(),
            rate_source_id: String::new(),
            columns: vec![text_column("number"), text_column("obsolete")],
            indexes: vec!["obsolete".to_string()],
            row_display_columns: vec!["obsolete".to_string()],
            ..Default::default()
        },
    )
    .await
    .expect("table creation should succeed");

    sqlx::query_scalar::<_, i64>(
        r#"SELECT definition.id
           FROM table_definitions definition
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = $1 AND definition.table_name = 'orders'"#,
    )
    .bind(profile_name)
    .fetch_one(pool)
    .await
    .expect("table definition should exist")
}

async fn column(pool: &DatabaseContext, table_id: i64, display_name: &str) -> (i64, String) {
    sqlx::query_as::<_, (i64, String)>(
        r#"SELECT id, physical_name
           FROM table_definition_columns
           WHERE table_definition_id = $1 AND display_name = $2"#,
    )
    .bind(table_id)
    .bind(display_name)
    .fetch_one(pool)
    .await
    .expect("column should exist")
}

#[tokio::test]
#[parallel(db)]
async fn put_atomically_removes_and_adds_columns_on_an_empty_table() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("put_definition");
    let table_id = create_table(&pool, &profile_name).await;
    let obsolete = column(&pool, table_id, "obsolete").await;

    let error = put_table_definition(
        &pool,
        PutTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
            remove_column_ids: vec![obsolete.0],
            expected_row_version: 1,
            ..Default::default()
        },
    ).await.expect_err("an empty destination name must be rejected");
    assert_eq!(error.code(), Code::InvalidArgument);

    let response = put_table_definition(
        &pool,
        PutTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
            new_table_name: "orders".to_string(),
            remove_column_ids: vec![obsolete.0],
            add_columns: vec![ColumnDefinition {
                name: "note".to_string(),
                field_type: "text".to_string(),
                required: true,
                ..Default::default()
            }],
            add_indexes: vec!["note".to_string()],
            expected_row_version: 1,
            ..Default::default()
        },
    )
    .await
    .expect("empty table should be structurally editable");

    assert!(response.success);
    assert_eq!(response.removed_column_ids, [obsolete.0]);
    assert!(response.row_version > 1);
    assert!(response.sql.contains("DROP COLUMN"));
    assert!(response.sql.contains("ADD COLUMN"));

    let columns = sqlx::query_as::<_, (String, String)>(
        r#"SELECT display_name, physical_name
           FROM table_definition_columns
           WHERE table_definition_id = $1
           ORDER BY ordinal"#,
    )
    .bind(table_id)
    .fetch_all(&pool)
    .await
    .expect("updated columns should load");
    assert_eq!(
        columns.iter().map(|row| row.0.as_str()).collect::<Vec<_>>(),
        ["number", "note"]
    );
    assert!(
        !columns
            .iter()
            .any(|row| row.1 == obsolete.1 && row.0 == "obsolete")
    );

    let stored = sqlx::query_as::<_, (serde_json::Value, serde_json::Value, Vec<String>)>(
        "SELECT columns, indexes, row_display_columns FROM table_definitions WHERE id = $1",
    )
    .bind(table_id)
    .fetch_one(&pool)
    .await
    .expect("updated definition should load");
    let definitions: Vec<ColumnDefinition> =
        serde_json::from_value(stored.0).expect("stored columns should parse");
    assert_eq!(
        definitions
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>(),
        ["number", "note"]
    );
    assert_eq!(
        serde_json::from_value::<Vec<String>>(stored.1).expect("indexes should parse"),
        ["note"]
    );
    assert!(
        stored.2.is_empty(),
        "removed display column must be cleaned"
    );

    let note = column(&pool, table_id, "note").await;
    let required = sqlx::query_scalar::<_, bool>(
        r#"SELECT (config ->> 'required')::boolean
           FROM table_validation_rules
           WHERE table_def_id = $1 AND data_key = $2"#,
    )
    .bind(table_id)
    .bind(note.1)
    .fetch_one(&pool)
    .await
    .expect("new validation metadata should exist");
    assert!(required);
}

#[tokio::test]
#[parallel(db)]
async fn put_renames_an_empty_table_and_releases_its_old_physical_names() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("put_definition_rename");
    let table_id = create_table(&pool, &profile_name).await;

    let response = put_table_definition(
        &pool,
        PutTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
            new_table_name: "purchases".to_string(),
            expected_row_version: 1,
            ..Default::default()
        },
    )
    .await
    .expect("an empty table should be renameable");

    assert!(response.success);
    assert!(response.sql.contains("RENAME TO \"purchases\""));
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT table_name FROM table_definitions WHERE id = $1")
            .bind(table_id)
            .fetch_one(&pool)
            .await
            .expect("renamed definition should load"),
        "purchases"
    );
    let physical_tables = sqlx::query_scalar::<_, String>(
        "SELECT tablename FROM pg_tables WHERE schemaname = $1 ORDER BY tablename",
    )
    .bind(&profile_name)
    .fetch_all(&pool)
    .await
    .expect("physical tables should load");
    assert!(physical_tables.iter().any(|name| name == "purchases"));
    assert!(!physical_tables.iter().any(|name| name == "orders"));

    let indexes = sqlx::query_scalar::<_, String>(
        "SELECT indexname FROM pg_indexes WHERE schemaname = $1 AND tablename = 'purchases'",
    )
    .bind(&profile_name)
    .fetch_all(&pool)
    .await
    .expect("renamed indexes should load");
    assert!(indexes.iter().any(|name| name == "purchases_pkey"));
    assert!(
        indexes
            .iter()
            .any(|name| name.starts_with("idx_purchases_"))
    );
    assert!(!indexes.iter().any(|name| name.contains("orders")));

    // Old schema-level index names no longer collide when the released table
    // name is used again.
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            table_name: "orders".to_string(),
            profile_name,
            columns: vec![text_column("number")],
            indexes: vec!["number".to_string()],
            ..Default::default()
        },
    )
    .await
    .expect("the old table name should be reusable");
}

#[tokio::test]
#[parallel(db)]
async fn put_rejects_a_table_with_even_one_physical_row_and_rolls_back_every_change() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("put_definition_data");
    let table_id = create_table(&pool, &profile_name).await;
    let obsolete = column(&pool, table_id, "obsolete").await;

    let insert = format!(r#"INSERT INTO "{}"."orders" DEFAULT VALUES"#, profile_name);
    sqlx::query(sqlx::AssertSqlSafe(insert))
        .execute(&pool)
        .await
        .expect("test row should be inserted");

    let error = put_table_definition(
        &pool,
        PutTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
            new_table_name: "orders".to_string(),
            remove_column_ids: vec![obsolete.0],
            add_columns: vec![text_column("note")],
            expected_row_version: 1,
            ..Default::default()
        },
    )
    .await
    .expect_err("a non-empty table must not be structurally edited");
    assert_eq!(error.code(), Code::FailedPrecondition);

    let names = sqlx::query_scalar::<_, String>(
        r#"SELECT display_name
           FROM table_definition_columns
           WHERE table_definition_id = $1
           ORDER BY ordinal"#,
    )
    .bind(table_id)
    .fetch_all(&pool)
    .await
    .expect("original metadata should remain");
    assert_eq!(names, ["number", "obsolete"]);
}

#[tokio::test]
#[parallel(db)]
async fn put_rejects_a_stale_definition_revision() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("put_definition_stale");
    let table_id = create_table(&pool, &profile_name).await;
    let obsolete = column(&pool, table_id, "obsolete").await;
    sqlx::query("UPDATE table_definitions SET indexes = indexes WHERE id = $1")
        .bind(table_id)
        .execute(&pool)
        .await
        .expect("revision should advance");

    let error = put_table_definition(
        &pool,
        PutTableDefinitionRequest {
            profile_name,
            table_name: "orders".to_string(),
            new_table_name: "orders".to_string(),
            remove_column_ids: vec![obsolete.0],
            expected_row_version: 1,
            ..Default::default()
        },
    )
    .await
    .expect_err("stale edit must be rejected");
    assert_eq!(error.code(), Code::FailedPrecondition);
}
