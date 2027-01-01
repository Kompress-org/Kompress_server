use server::db::DatabaseContext;

use common::proto::kompress::table_definition::{
    ColumnDefinition, EmptyTableColumn, EmptyTableDefinition, PostTableDefinitionRequest,
    PutTableDefinitionRequest, empty_table_column::Column,
};
use server::table_definition::{post_table_definition, put_table_definition};
use tonic::Code;

use crate::common::setup_isolated_db;

fn unique_profile_name(prefix: &str) -> String {
    format!("{}_{}", prefix, jiff::Timestamp::now().as_nanosecond())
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
            expected_table_revision: 1,
            ..Default::default()
        },
    )
    .await
    .expect_err("an empty destination name must be rejected");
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
            expected_table_revision: 1,
            ..Default::default()
        },
    )
    .await
    .expect("empty table should be structurally editable");

    assert!(response.success);
    assert_eq!(response.removed_column_ids, [obsolete.0]);
    assert!(response.table_revision > 1);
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
            expected_table_revision: 1,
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
            expected_table_revision: 1,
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
            expected_table_revision: 1,
            ..Default::default()
        },
    )
    .await
    .expect_err("stale edit must be rejected");
    assert_eq!(error.code(), Code::FailedPrecondition);
}

fn retain(id: i64) -> EmptyTableColumn {
    EmptyTableColumn {
        column: Some(Column::ExistingColumnId(id)),
    }
}

fn new(column: ColumnDefinition) -> EmptyTableColumn {
    EmptyTableColumn {
        column: Some(Column::NewColumn(column)),
    }
}

async fn replacement_request(
    pool: &DatabaseContext,
    profile: &str,
    table_id: i64,
    columns: Vec<EmptyTableColumn>,
) -> PutTableDefinitionRequest {
    let expected_table_revision =
        sqlx::query_scalar::<_, i64>("SELECT row_revision FROM table_definitions WHERE id = $1")
            .bind(table_id)
            .fetch_one(pool)
            .await
            .unwrap();
    PutTableDefinitionRequest {
        profile_name: profile.to_string(),
        table_name: "orders".to_string(),
        new_table_name: "orders".to_string(),
        expected_table_revision,
        replacement: Some(EmptyTableDefinition { columns }),
        ..Default::default()
    }
}

async fn physical_alias_order(pool: &DatabaseContext, profile: &str, table_id: i64) -> Vec<String> {
    sqlx::query_scalar::<_, String>(
        r#"SELECT column_meta.display_name
           FROM pg_attribute attribute
           JOIN pg_class relation ON relation.oid = attribute.attrelid
           JOIN pg_namespace schema ON schema.oid = relation.relnamespace
           JOIN table_definition_columns column_meta ON column_meta.physical_name = attribute.attname
             AND column_meta.table_definition_id = $2
           WHERE schema.nspname = $1 AND relation.relname = 'orders'
             AND attribute.attnum > 0 AND NOT attribute.attisdropped
           ORDER BY attribute.attnum"#,
    ).bind(profile).bind(table_id).fetch_all(pool).await.unwrap()
}

async fn catalog_alias_order(pool: &DatabaseContext, table_id: i64) -> Vec<String> {
    sqlx::query_scalar("SELECT display_name FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY ordinal")
        .bind(table_id).fetch_all(pool).await.unwrap()
}

async fn physical_attributes(pool: &DatabaseContext, profile: &str) -> Vec<(String, i16)> {
    sqlx::query_as(
        "SELECT attname::text, attnum FROM pg_attribute WHERE attrelid = $1::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum",
    ).bind(format!(r#""{profile}"."orders""#)).fetch_all(pool).await.unwrap()
}

#[tokio::test]
#[parallel(db)]
async fn replacement_changes_ordinals_and_preserves_physical_columns_aliases_and_indexes() {
    let pool = setup_isolated_db().await;
    let profile = unique_profile_name("replace_order");
    let table_id = create_table(&pool, &profile).await;
    let a = column(&pool, table_id, "number").await;
    let b = column(&pool, table_id, "obsolete").await;
    let relation = format!(r#""{profile}"."orders""#);
    let oid_before = sqlx::query_scalar::<_, i64>("SELECT $1::regclass::oid::bigint")
        .bind(&relation)
        .fetch_one(&pool)
        .await
        .unwrap();
    let index_before = sqlx::query_scalar::<_, String>(
        "SELECT indexdef FROM pg_indexes WHERE schemaname = $1 AND tablename = 'orders' AND indexdef LIKE $2",
    ).bind(&profile).bind(format!("% (\"{}\")", b.1)).fetch_one(&pool).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"ALTER TABLE {relation} ALTER COLUMN "{}" SET DEFAULT 'kept'"#,
        b.1,
    )))
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"ALTER TABLE {relation} ALTER COLUMN "{}" SET NOT NULL"#,
        b.1,
    )))
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"ALTER TABLE {relation} ADD CONSTRAINT keep_b CHECK ("{}" <> 'forbidden')"#,
        b.1,
    )))
    .execute(&pool)
    .await
    .unwrap();
    let attributes_before = physical_attributes(&pool, &profile).await;
    let mut request = replacement_request(
        &pool,
        &profile,
        table_id,
        vec![retain(a.0), new(text_column("middle")), retain(b.0)],
    )
    .await;
    request.add_indexes = vec!["middle".into()];
    let response = put_table_definition(&pool, request).await.unwrap();
    assert!(response.success);
    assert!(response.removed_column_ids.is_empty());
    assert_eq!(
        catalog_alias_order(&pool, table_id).await,
        ["number", "middle", "obsolete"]
    );
    assert_eq!(
        physical_alias_order(&pool, &profile, table_id).await,
        ["number", "obsolete", "middle"]
    );
    let attributes_after = physical_attributes(&pool, &profile).await;
    assert_eq!(
        &attributes_after[..attributes_before.len()],
        attributes_before.as_slice()
    );
    assert_eq!(attributes_after.len(), attributes_before.len() + 1);
    assert_eq!(column(&pool, table_id, "number").await, a);
    assert_eq!(column(&pool, table_id, "obsolete").await, b);
    let oid_after = sqlx::query_scalar::<_, i64>("SELECT $1::regclass::oid::bigint")
        .bind(&relation)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(oid_before, oid_after);
    let indexes = sqlx::query_scalar::<_, String>(
        "SELECT indexdef FROM pg_indexes WHERE schemaname = $1 AND tablename = 'orders'",
    )
    .bind(&profile)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert!(indexes.contains(&index_before));
    let middle = column(&pool, table_id, "middle").await;
    assert!(
        indexes
            .iter()
            .any(|sql| sql.ends_with(&format!("(\"{}\")", middle.1)))
    );
    let stored: serde_json::Value =
        sqlx::query_scalar("SELECT columns FROM table_definitions WHERE id = $1")
            .bind(table_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        stored
            .as_array()
            .unwrap()
            .iter()
            .map(|column| column["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["number", "middle", "obsolete"]
    );
    let saved: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO {relation} DEFAULT VALUES RETURNING "{}""#,
        b.1,
    )))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(saved, "kept");
    let error = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO {relation} ("{}") VALUES (NULL)"#,
        b.1,
    )))
    .execute(&pool)
    .await
    .unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("23502")
    );
    let error = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO {relation} ("{}") VALUES ('forbidden')"#,
        b.1,
    )))
    .execute(&pool)
    .await
    .unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("23514")
    );
}

#[tokio::test]
#[parallel(db)]
async fn replacement_preserves_incoming_and_outgoing_managed_foreign_keys() {
    let pool = setup_isolated_db().await;
    let profile = unique_profile_name("replace_links");
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: "partners".into(),
            columns: vec![text_column("name")],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            columns: vec![
                text_column("number"),
                ColumnDefinition {
                    name: "partner".into(),
                    field_type: "link(partners)".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: "children".into(),
            columns: vec![ColumnDefinition {
                name: "order".into(),
                field_type: "link(orders)".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let table_id = sqlx::query_scalar::<_, i64>(
        "SELECT definition.id FROM table_definitions definition JOIN schemas schema ON schema.id = definition.schema_id WHERE schema.name = $1 AND definition.table_name = 'orders'",
    ).bind(&profile).fetch_one(&pool).await.unwrap();
    let a = column(&pool, table_id, "number").await;
    let b = column(&pool, table_id, "partner").await;
    let link_before = sqlx::query_as::<_, (i64, String)>(
        "SELECT linked_table_id, version_column_name FROM table_definition_links WHERE column_id = $1",
    ).bind(b.0).fetch_one(&pool).await.unwrap();
    let request = replacement_request(
        &pool,
        &profile,
        table_id,
        vec![retain(a.0), new(text_column("middle")), retain(b.0)],
    )
    .await;
    put_table_definition(&pool, request).await.unwrap();
    assert_eq!(column(&pool, table_id, "partner").await, b);
    let link_after = sqlx::query_as::<_, (i64, String)>(
        "SELECT linked_table_id, version_column_name FROM table_definition_links WHERE column_id = $1",
    ).bind(b.0).fetch_one(&pool).await.unwrap();
    assert_eq!(link_before, link_after);
    let partner_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{profile}"."partners" DEFAULT VALUES RETURNING id"#,
    )))
    .fetch_one(&pool)
    .await
    .unwrap();
    let order_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{profile}"."orders" ("{}") VALUES ($1) RETURNING id"#,
        b.1,
    )))
    .bind(partner_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{profile}"."children" ("1") VALUES ($1)"#,
    )))
    .bind(order_id)
    .execute(&pool)
    .await
    .unwrap();
    let outgoing_error = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{profile}"."orders" ("{}") VALUES (-1)"#,
        b.1,
    )))
    .execute(&pool)
    .await
    .unwrap_err();
    assert_eq!(
        outgoing_error
            .as_database_error()
            .unwrap()
            .code()
            .as_deref(),
        Some("23503")
    );
    let incoming_error = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{profile}"."children" ("1") VALUES (-1)"#,
    )))
    .execute(&pool)
    .await
    .unwrap_err();
    assert_eq!(
        incoming_error
            .as_database_error()
            .unwrap()
            .code()
            .as_deref(),
        Some("23503")
    );
}

#[tokio::test]
#[parallel(db)]
async fn replacement_blocks_referenced_removal_but_allows_ordinal_changes() {
    let pool = setup_isolated_db().await;
    let profile = unique_profile_name("replace_guard");
    let table_id = create_table(&pool, &profile).await;
    let a = column(&pool, table_id, "number").await;
    let b = column(&pool, table_id, "obsolete").await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"ALTER TABLE "{profile}"."orders" ADD CONSTRAINT referenced_key UNIQUE ("{}")"#,
        b.1,
    )))
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"CREATE TABLE "{profile}"."external_link" (value TEXT CONSTRAINT external_fk REFERENCES "{profile}"."orders" ("{}"))"#, b.1,
    ))).execute(&pool).await.unwrap();
    let request = replacement_request(
        &pool,
        &profile,
        table_id,
        vec![retain(a.0), new(text_column("replacement"))],
    )
    .await;
    let error = put_table_definition(&pool, request).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("external_fk"));
    assert!(error.message().contains("type 'text'"));
    assert!(error.message().contains("redirect"));
    assert_eq!(
        physical_alias_order(&pool, &profile, table_id).await,
        ["number", "obsolete"]
    );
    assert_eq!(column(&pool, table_id, "obsolete").await, b);

    let request = replacement_request(
        &pool,
        &profile,
        table_id,
        vec![retain(a.0), new(text_column("middle")), retain(b.0)],
    )
    .await;
    let revision = request.expected_table_revision;
    put_table_definition(&pool, request).await.unwrap();
    assert_eq!(
        catalog_alias_order(&pool, table_id).await,
        ["number", "middle", "obsolete"]
    );
    assert_eq!(
        physical_alias_order(&pool, &profile, table_id).await,
        ["number", "obsolete", "middle"]
    );
    let after: i64 = sqlx::query_scalar("SELECT row_revision FROM table_definitions WHERE id = $1")
        .bind(table_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(after > revision);
    let error = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{profile}"."external_link" (value) VALUES ('missing')"#,
    )))
    .execute(&pool)
    .await
    .unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("23503")
    );
}

#[tokio::test]
#[parallel(db)]
async fn replacement_reorders_ordinals_without_rebuilding_dependent_views() {
    let pool = setup_isolated_db().await;
    let profile = unique_profile_name("replace_view");
    let table_id = create_table(&pool, &profile).await;
    let a = column(&pool, table_id, "number").await;
    let b = column(&pool, table_id, "obsolete").await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"CREATE VIEW "{profile}"."dependent_view" AS SELECT "{}" FROM "{profile}"."orders""#,
        b.1,
    )))
    .execute(&pool)
    .await
    .unwrap();
    let request =
        replacement_request(&pool, &profile, table_id, vec![retain(b.0), retain(a.0)]).await;
    let attributes_before = physical_attributes(&pool, &profile).await;
    let response = put_table_definition(&pool, request).await.unwrap();
    assert!(response.sql.is_empty());
    assert_eq!(
        catalog_alias_order(&pool, table_id).await,
        ["obsolete", "number"]
    );
    assert_eq!(
        physical_attributes(&pool, &profile).await,
        attributes_before
    );
    assert_eq!(
        physical_alias_order(&pool, &profile, table_id).await,
        ["number", "obsolete"]
    );
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT * FROM "{profile}"."dependent_view""#
    )))
    .fetch_all(&pool)
    .await
    .unwrap();
}

#[tokio::test]
#[parallel(db)]
async fn replacement_can_remove_and_change_an_unreferenced_column_type() {
    let pool = setup_isolated_db().await;
    let profile = unique_profile_name("replace_type");
    let table_id = create_table(&pool, &profile).await;
    let a = column(&pool, table_id, "number").await;
    let b = column(&pool, table_id, "obsolete").await;
    let request = replacement_request(
        &pool,
        &profile,
        table_id,
        vec![
            new(ColumnDefinition {
                name: "obsolete".into(),
                field_type: "int".into(),
                ..Default::default()
            }),
            retain(a.0),
        ],
    )
    .await;
    let response = put_table_definition(&pool, request).await.unwrap();
    assert_eq!(response.removed_column_ids, [b.0]);
    let replacement = column(&pool, table_id, "obsolete").await;
    assert_ne!(replacement.0, b.0);
    assert_eq!(
        catalog_alias_order(&pool, table_id).await,
        ["obsolete", "number"]
    );
    assert_eq!(
        physical_alias_order(&pool, &profile, table_id).await,
        ["number", "obsolete"]
    );
    let data_type: String = sqlx::query_scalar(
        "SELECT data_type FROM information_schema.columns WHERE table_schema = $1 AND table_name = 'orders' AND column_name = $2",
    ).bind(&profile).bind(&replacement.1).fetch_one(&pool).await.unwrap();
    assert_eq!(data_type, "integer");
}

#[tokio::test]
#[parallel(db)]
async fn replacement_validates_ids_aliases_stale_versions_and_physical_rows() {
    let pool = setup_isolated_db().await;
    let profile = unique_profile_name("replace_validation");
    let table_id = create_table(&pool, &profile).await;
    let a = column(&pool, table_id, "number").await;
    let b = column(&pool, table_id, "obsolete").await;
    for entries in [
        vec![retain(a.0), retain(a.0), retain(b.0)],
        vec![retain(a.0), retain(i64::MAX)],
        vec![retain(0)],
        vec![EmptyTableColumn { column: None }],
        vec![
            retain(a.0),
            retain(b.0),
            new(text_column("NEW")),
            new(text_column("new")),
        ],
        vec![
            retain(a.0),
            retain(b.0),
            new(ColumnDefinition {
                name: "unknown".into(),
                field_type: "unknown_type".into(),
                ..Default::default()
            }),
        ],
    ] {
        let request = replacement_request(&pool, &profile, table_id, entries).await;
        let error = put_table_definition(&pool, request).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument);
        assert_eq!(
            physical_alias_order(&pool, &profile, table_id).await,
            ["number", "obsolete"]
        );
    }
    let mut request =
        replacement_request(&pool, &profile, table_id, vec![retain(a.0), retain(b.0)]).await;
    request.add_columns = vec![text_column("mixed")];
    assert_eq!(
        put_table_definition(&pool, request)
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    let request =
        replacement_request(&pool, &profile, table_id, vec![retain(b.0), retain(a.0)]).await;
    sqlx::query("UPDATE table_definitions SET columns = columns WHERE id = $1")
        .bind(table_id)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        put_table_definition(&pool, request)
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{profile}"."orders" (deleted) VALUES (TRUE)"#
    )))
    .execute(&pool)
    .await
    .unwrap();
    let request =
        replacement_request(&pool, &profile, table_id, vec![retain(b.0), retain(a.0)]).await;
    assert_eq!(
        put_table_definition(&pool, request)
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        physical_alias_order(&pool, &profile, table_id).await,
        ["number", "obsolete"]
    );
}

#[tokio::test]
#[parallel(db)]
async fn replacement_keeps_renamed_and_physical_looking_aliases_separate_from_ids() {
    use common::proto::kompress::table_definition::{
        ColumnPresentation, SetColumnPresentationRequest,
    };
    let pool = setup_isolated_db().await;
    let profile = unique_profile_name("replace_aliases");
    let table_id = create_table(&pool, &profile).await;
    let a = column(&pool, table_id, "number").await;
    let b = column(&pool, table_id, "obsolete").await;
    server::table_definition::set_column_presentation(
        &pool,
        SetColumnPresentationRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            expected_table_revision: 1,
            columns: vec![
                ColumnPresentation {
                    column_id: b.0,
                    alias: "Renamed".into(),
                },
                ColumnPresentation {
                    column_id: a.0,
                    alias: b.1.clone(),
                },
            ],
        },
    )
    .await
    .unwrap();
    let request = replacement_request(
        &pool,
        &profile,
        table_id,
        vec![retain(a.0), new(text_column(&a.1)), retain(b.0)],
    )
    .await;
    put_table_definition(&pool, request).await.unwrap();
    assert_eq!(
        catalog_alias_order(&pool, table_id).await,
        [b.1.clone(), a.1.clone(), "Renamed".into()]
    );
    assert_eq!(
        physical_alias_order(&pool, &profile, table_id).await,
        [b.1.clone(), "Renamed".into(), a.1.clone()]
    );
    let mappings: Vec<(i64, i32, String, String, String)> = sqlx::query_as(
        "SELECT id, ordinal, physical_name, display_name, canonical_display_name FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY ordinal",
    ).bind(table_id).fetch_all(&pool).await.unwrap();
    assert_eq!(mappings[0], (a.0, 1, a.1.clone(), b.1.clone(), b.1.clone()));
    assert_eq!(
        mappings[2],
        (b.0, 3, b.1.clone(), "Renamed".into(), "renamed".into())
    );
    assert_eq!(column(&pool, table_id, &b.1).await, a);
    assert_eq!(column(&pool, table_id, "Renamed").await, b);
    assert_ne!(column(&pool, table_id, &a.1).await.1, a.1);
}

#[tokio::test]
#[parallel(db)]
async fn replacement_retains_generated_companions_with_their_parent() {
    let pool = setup_isolated_db().await;
    let profile = unique_profile_name("replace_companions");
    let table_id = create_table(&pool, &profile).await;
    let a = column(&pool, table_id, "number").await;
    let b = column(&pool, table_id, "obsolete").await;
    let request = replacement_request(
        &pool,
        &profile,
        table_id,
        vec![
            retain(a.0),
            new(ColumnDefinition {
                name: "phone".into(),
                field_type: "phone".into(),
                ..Default::default()
            }),
            retain(b.0),
        ],
    )
    .await;
    put_table_definition(&pool, request).await.unwrap();
    let phone = column(&pool, table_id, "phone").await;
    let companions = sqlx::query_as::<_, (i64, String, String)>(
        "SELECT id, physical_name, display_name FROM table_definition_columns WHERE table_definition_id = $1 AND generated_from_physical_column = $2 ORDER BY ordinal",
    ).bind(table_id).bind(&phone.1).fetch_all(&pool).await.unwrap();
    assert!(!companions.is_empty());
    let attributes_before = physical_attributes(&pool, &profile).await;
    let request = replacement_request(
        &pool,
        &profile,
        table_id,
        vec![retain(phone.0), retain(b.0), retain(a.0)],
    )
    .await;
    put_table_definition(&pool, request).await.unwrap();
    let after = sqlx::query_as::<_, (i64, String, String)>(
        "SELECT id, physical_name, display_name FROM table_definition_columns WHERE table_definition_id = $1 AND generated_from_physical_column = $2 ORDER BY ordinal",
    ).bind(table_id).bind(&phone.1).fetch_all(&pool).await.unwrap();
    assert_eq!(companions, after);
    let mut expected = vec!["phone".to_string()];
    expected.extend(companions.iter().map(|column| column.2.clone()));
    expected.extend(["obsolete".to_string(), "number".to_string()]);
    assert_eq!(catalog_alias_order(&pool, table_id).await, expected);
    assert_eq!(
        physical_attributes(&pool, &profile).await,
        attributes_before
    );
    let request = replacement_request(
        &pool,
        &profile,
        table_id,
        vec![
            retain(phone.0),
            retain(companions[0].0),
            retain(b.0),
            retain(a.0),
        ],
    )
    .await;
    assert_eq!(
        put_table_definition(&pool, request)
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
}
