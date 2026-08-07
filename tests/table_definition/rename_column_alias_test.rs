use crate::common::setup_isolated_db;
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, DeleteTableRequest, PostTableDefinitionRequest, RenameColumnAliasRequest,
};
use server::table_definition::handlers::delete_table::delete_table;
use server::table_definition::handlers::post_table_definition::post_table_definition;
use server::table_definition::handlers::rename_column_alias::rename_column_alias;
use sqlx::{PgPool, Row};
use std::time::{SystemTime, UNIX_EPOCH};
use tonic::Code;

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

async fn create_table(pool: &PgPool, profile_name: &str, table_name: &str) -> i64 {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            accounting_currency: "EUR".into(),
            profile_name: profile_name.to_string(),
            table_name: table_name.to_string(),
            columns: vec![
                ColumnDefinition {
                    quantity_ledger: false,
                    rounding: 0,
                    name: "amount".to_string(),
                    field_type: "text".to_string(),
                    currency: String::new(),
                },
                ColumnDefinition {
                    quantity_ledger: false,
                    rounding: 0,
                    name: "status".to_string(),
                    field_type: "text".to_string(),
                    currency: String::new(),
                },
            ],
            indexes: vec![],
            row_display_columns: Vec::new(),
        },
    )
    .await
    .expect("failed to create test table");

    sqlx::query_scalar!(
        r#"
        SELECT td.id
        FROM table_definitions td
        JOIN schemas s ON td.schema_id = s.id
        WHERE s.name = $1 AND td.table_name = $2
        "#,
        profile_name,
        table_name
    )
    .fetch_one(pool)
    .await
    .expect("failed to fetch created table id")
}

#[tokio::test]
#[parallel(db)]
async fn rename_column_alias_records_history_and_keeps_it_after_table_delete() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("rename_history");
    let table_id = create_table(&pool, &profile_name, "orders").await;

    rename_column_alias(
        &pool,
        RenameColumnAliasRequest {
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
            old_column_name: "amount".to_string(),
            new_column_name: "total_amount".to_string(),
        },
    )
    .await
    .expect("rename should succeed");

    let history_rows = sqlx::query(
        r#"
        SELECT profile_name, table_definition_id, table_name, old_column_name, new_column_name
        FROM column_alias_rename_history
        WHERE table_definition_id = $1
        ORDER BY id
        "#,
    )
    .bind(table_id)
    .fetch_all(&pool)
    .await
    .expect("failed to load rename history");

    assert_eq!(history_rows.len(), 1);
    let row = &history_rows[0];
    assert_eq!(
        row.try_get::<String, _>("profile_name")
            .expect("profile_name should exist"),
        profile_name
    );
    assert_eq!(
        row.try_get::<i64, _>("table_definition_id")
            .expect("table_definition_id should exist"),
        table_id
    );
    assert_eq!(
        row.try_get::<String, _>("table_name")
            .expect("table_name should exist"),
        "orders"
    );
    assert_eq!(
        row.try_get::<String, _>("old_column_name")
            .expect("old_column_name should exist"),
        "amount"
    );
    assert_eq!(
        row.try_get::<String, _>("new_column_name")
            .expect("new_column_name should exist"),
        "total_amount"
    );

    delete_table(
        &pool,
        DeleteTableRequest {
            profile_name,
            table_name: "orders".to_string(),
        },
    )
    .await
    .expect("table delete should succeed");

    let remaining_history = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM column_alias_rename_history WHERE table_definition_id = $1",
    )
    .bind(table_id)
    .fetch_one(&pool)
    .await
    .expect("failed to count rename history after delete");

    assert_eq!(remaining_history, 1);
}

#[tokio::test]
#[parallel(db)]
async fn rename_column_alias_does_not_record_history_when_transaction_fails() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("rename_history_failure");
    let table_id = create_table(&pool, &profile_name, "orders").await;

    let err = rename_column_alias(
        &pool,
        RenameColumnAliasRequest {
            profile_name,
            table_name: "orders".to_string(),
            old_column_name: "amount".to_string(),
            new_column_name: "status".to_string(),
        },
    )
    .await
    .expect_err("rename should fail for duplicate alias");

    assert_eq!(err.code(), Code::AlreadyExists);

    let history_count = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM column_alias_rename_history WHERE table_definition_id = $1",
    )
    .bind(table_id)
    .fetch_one(&pool)
    .await
    .expect("failed to count rename history");

    assert_eq!(history_count, 0);
}

/// An invoice names both a supplier and a buyer in one address book. Each is a
/// column, so each carries an alias, and renaming one renames only that one.
#[tokio::test]
#[parallel(db)]
async fn a_link_is_aliased_and_renamed_like_any_other_column() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("link_alias");

    create_table(&pool, &profile_name, "adresar").await;

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            accounting_currency: "EUR".into(),
            profile_name: profile_name.clone(),
            table_name: "faktura".into(),
            columns: vec![
                ColumnDefinition {
                    quantity_ledger: false,
                    rounding: 0,
                    name: "dodavatel".to_string(),
                    field_type: "link(adresar)".to_string(),
                    currency: String::new(),
                },
                ColumnDefinition {
                    quantity_ledger: false,
                    rounding: 0,
                    name: "odberatel".to_string(),
                    field_type: "link(adresar)".to_string(),
                    currency: String::new(),
                },
            ],
            indexes: vec![],
            row_display_columns: Vec::new(),
        },
    )
    .await
    .expect("two links to one table are two columns");

    // Both links exist, physically named by ordinal like every other column.
    let links = sqlx::query(
        r#"SELECT tdc.display_name, tdc.physical_name
           FROM table_definition_links tdl
           JOIN table_definition_columns tdc ON tdc.id = tdl.column_id
           JOIN table_definitions td ON td.id = tdl.source_table_id
           JOIN schemas s ON s.id = td.schema_id
           WHERE s.name = $1 AND td.table_name = 'faktura'
           ORDER BY tdc.ordinal"#,
    )
    .bind(&profile_name)
    .fetch_all(&pool)
    .await
    .expect("links should be readable");

    assert_eq!(links.len(), 2);
    assert_eq!(
        links[0].get::<String, _>("display_name"),
        "dodavatel".to_string()
    );
    assert_eq!(
        links[1].get::<String, _>("display_name"),
        "odberatel".to_string()
    );
    let supplier_physical = links[0].get::<String, _>("physical_name");

    rename_column_alias(
        &pool,
        RenameColumnAliasRequest {
            profile_name: profile_name.clone(),
            table_name: "faktura".into(),
            old_column_name: "dodavatel".into(),
            new_column_name: "predajca".into(),
        },
    )
    .await
    .expect("a link renames like any other column");

    let renamed = sqlx::query(
        r#"SELECT tdc.display_name, tdc.physical_name
           FROM table_definition_links tdl
           JOIN table_definition_columns tdc ON tdc.id = tdl.column_id
           JOIN table_definitions td ON td.id = tdl.source_table_id
           JOIN schemas s ON s.id = td.schema_id
           WHERE s.name = $1 AND td.table_name = 'faktura'
           ORDER BY tdc.ordinal"#,
    )
    .bind(&profile_name)
    .fetch_all(&pool)
    .await
    .expect("links should still be readable");

    assert_eq!(
        renamed[0].get::<String, _>("display_name"),
        "predajca".to_string()
    );
    // The other link is untouched, and the physical column never moved.
    assert_eq!(
        renamed[1].get::<String, _>("display_name"),
        "odberatel".to_string()
    );
    assert_eq!(
        renamed[0].get::<String, _>("physical_name"),
        supplier_physical
    );
}

/// A link added to an existing table is a link, not a bare BIGINT: it brings
/// its foreign key, its index, and its metadata row with it.
#[tokio::test]
#[parallel(db)]
async fn a_link_added_to_an_existing_table_creates_its_foreign_key() {
    use common::proto::komp_ac::table_definition::AddTableColumnsRequest;
    use server::table_definition::handlers::add_table_columns::add_table_columns;

    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("late_link");

    create_table(&pool, &profile_name, "adresar").await;
    let faktura_id = create_table(&pool, &profile_name, "faktura").await;

    add_table_columns(
        &pool,
        AddTableColumnsRequest {
            profile_name: profile_name.clone(),
            table_name: "faktura".into(),
            columns: vec![ColumnDefinition {
                quantity_ledger: false,
                rounding: 0,
                name: "dodavatel".to_string(),
                field_type: "link(adresar)".to_string(),
                currency: String::new(),
            }],
            indexes: vec![],
        },
    )
    .await
    .expect("a link can be added to an existing table");

    // The metadata row exists and points at the right table.
    let linked: String = sqlx::query_scalar(
        r#"SELECT linked.table_name
           FROM table_definition_links tdl
           JOIN table_definitions linked ON linked.id = tdl.linked_table_id
           JOIN table_definition_columns tdc ON tdc.id = tdl.column_id
           WHERE tdl.source_table_id = $1 AND tdc.display_name = 'dodavatel'"#,
    )
    .bind(faktura_id)
    .fetch_one(&pool)
    .await
    .expect("the added link should have a metadata row");
    assert_eq!(linked, "adresar");

    // Postgres has the constraint, not just a loose BIGINT.
    let fk_count: i64 = sqlx::query_scalar(
        r#"SELECT count(*)
           FROM information_schema.table_constraints
           WHERE table_schema = $1
             AND table_name = 'faktura'
             AND constraint_type = 'FOREIGN KEY'"#,
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .expect("constraints should be readable");
    assert_eq!(fk_count, 1, "the added link must be a real foreign key");

    // And the index it promises.
    let index_count: i64 = sqlx::query_scalar(
        r#"SELECT count(*) FROM pg_indexes
           WHERE schemaname = $1 AND tablename = 'faktura'
             AND indexname LIKE 'idx_faktura_%_fk'"#,
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .expect("indexes should be readable");
    assert_eq!(index_count, 1, "the added link must be indexed");
}

/// The `_id` suffix is free for aliases now that no column name is derived
/// from a table name.
#[tokio::test]
#[parallel(db)]
async fn a_column_alias_may_end_in_id() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("alias_id");

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            accounting_currency: "EUR".into(),
            profile_name: profile_name.clone(),
            table_name: "faktura".into(),
            columns: vec![ColumnDefinition {
                quantity_ledger: false,
                rounding: 0,
                name: "external_id".to_string(),
                field_type: "text".to_string(),
                currency: String::new(),
            }],
            indexes: vec![],
            row_display_columns: Vec::new(),
        },
    )
    .await
    .expect("an alias ending in _id is allowed");
}

/// A link is returned once, by its alias. The physical ordinal is internal and
/// must never reach a response.
#[tokio::test]
#[parallel(db)]
async fn a_link_is_returned_once_and_never_by_its_ordinal() {
    use common::proto::komp_ac::tables_data::{GetTableDataRequest, PostTableDataRequest};
    use server::indexer::IndexCommand;
    use server::tables_data::handlers::get_table_data::get_table_data;
    use server::tables_data::handlers::post_table_data::post_table_data;
    use prost_types::value::Kind;
    use prost_types::Value;
    use std::collections::HashMap;
    use tokio::sync::mpsc;

    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("link_once");

    create_table(&pool, &profile_name, "adresar").await;
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            accounting_currency: "EUR".into(),
            profile_name: profile_name.clone(),
            table_name: "faktura".into(),
            columns: vec![
                ColumnDefinition {
                    quantity_ledger: false,
                    rounding: 0,
                    name: "odberatel".to_string(),
                    field_type: "link(adresar)".to_string(),
                    currency: String::new(),
                },
                ColumnDefinition {
                    quantity_ledger: false,
                    rounding: 0,
                    name: "cislo".to_string(),
                    field_type: "text".to_string(),
                    currency: String::new(),
                },
            ],
            indexes: vec![],
            row_display_columns: Vec::new(),
        },
    )
    .await
    .expect("table with a link");

    let (indexer_tx, mut indexer_rx) = mpsc::channel::<IndexCommand>(32);
    tokio::spawn(async move { while indexer_rx.recv().await.is_some() {} });

    let mut data = HashMap::new();
    data.insert(
        "cislo".to_string(),
        Value {
            kind: Some(Kind::StringValue("2026/001".to_string())),
        },
    );
    let inserted = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "faktura".into(),
            data,
        },
        &indexer_tx,
    )
    .await
    .expect("a row with the link left empty");

    let response = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "faktura".into(),
            id: inserted.inserted_id,
        },
    )
    .await
    .expect("data should be readable");

    let keys = response.data.keys().cloned().collect::<Vec<_>>();
    assert!(
        keys.iter().any(|key| key == "odberatel"),
        "the link is returned by its alias, got {keys:?}"
    );
    assert!(
        !keys.iter().any(|key| key.parse::<i32>().is_ok()),
        "no physical ordinal may leak into a response, got {keys:?}"
    );
}

/// The `_id` suffix is free for table names too: nothing builds a column name
/// out of a table name any more.
#[tokio::test]
#[parallel(db)]
async fn a_table_name_may_end_in_id() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("table_id");

    create_table(&pool, &profile_name, "external_id").await;

    // And it can be linked to like any other table.
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            accounting_currency: "EUR".into(),
            profile_name: profile_name.clone(),
            table_name: "faktura".into(),
            columns: vec![ColumnDefinition {
                quantity_ledger: false,
                rounding: 0,
                name: "zdroj".to_string(),
                field_type: "link(external_id)".to_string(),
                currency: String::new(),
            }],
            indexes: vec![],
            row_display_columns: Vec::new(),
        },
    )
    .await
    .expect("a table whose name ends in _id can be linked to");
}
