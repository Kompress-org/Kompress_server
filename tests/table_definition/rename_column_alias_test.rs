use crate::common::{
    SingleColumnAliasChange, provision_accounting, set_single_column_alias, setup_isolated_db,
    superadmin_request,
};
use common::cell_input::value_writes;
use common::proto::kompress::table_definition::{
    AddTableColumnsRequest, ColumnDefinition, ColumnPresentation, DeleteTableRequest,
    PostTableDefinitionRequest, SetColumnPresentationRequest,
};
use common::proto::kompress::table_structure::GetTableStructureRequest;
use server::catalog::shared::object_naming::MAX_TABLE_NAME_LENGTH;
use server::db::DatabaseContext;
use server::table_definition::delete_table;
use server::table_definition::set_column_presentation;
use server::table_definition::{add_table_columns, post_table_definition};
use server::table_structure::get_table_structure;
use sqlx::Row;
use tonic::Code;

fn unique_profile_name(prefix: &str) -> String {
    format!("{}_{}", prefix, jiff::Timestamp::now().as_nanosecond())
}

async fn create_table(pool: &DatabaseContext, profile_name: &str, table_name: &str) -> i64 {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile_name.to_string(),
            table_name: table_name.to_string(),
            columns: vec![
                ColumnDefinition {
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
                    name: "amount".to_string(),
                    field_type: "text".to_string(),
                    currency: String::new(),
                },
                ColumnDefinition {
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
                    name: "status".to_string(),
                    field_type: "text".to_string(),
                    currency: String::new(),
                },
            ],
            unique_groups: Vec::new(),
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
async fn presentation_preserves_unicode_aliases_and_rejects_equivalent_spellings() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("unicode_alias");
    let table_id = create_table(&pool, &profile_name, "orders").await;
    let columns = sqlx::query_as::<_, (i64, String)>(
        "SELECT id, display_name FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY ordinal",
    )
    .bind(table_id)
    .fetch_all(&pool)
    .await
    .unwrap();

    let duplicate = set_column_presentation(
        &pool,
        SetColumnPresentationRequest {
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
            columns: vec![
                ColumnPresentation {
                    column_id: columns[0].0,
                    alias: "Apple".to_string(),
                },
                ColumnPresentation {
                    column_id: columns[1].0,
                    alias: "APPLE🙂".to_string(),
                },
            ],
            expected_row_version: 1,
        },
    )
    .await
    .expect_err("equivalent aliases must conflict");
    assert_eq!(duplicate.code(), Code::AlreadyExists);

    let updated = set_column_presentation(
        &pool,
        SetColumnPresentationRequest {
            profile_name,
            table_name: "orders".to_string(),
            columns: vec![
                ColumnPresentation {
                    column_id: columns[0].0,
                    alias: "APPLE🙂".to_string(),
                },
                ColumnPresentation {
                    column_id: columns[1].0,
                    alias: "State, final.".to_string(),
                },
            ],
            expected_row_version: 1,
        },
    )
    .await
    .expect("readable Unicode aliases must be accepted");

    assert_eq!(updated.columns[0].alias, "APPLE🙂");
    assert_eq!(updated.columns[1].alias, "State, final.");

    let canonical_names = sqlx::query_scalar::<_, String>(
        "SELECT canonical_display_name FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY ordinal",
    )
    .bind(table_id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(canonical_names, vec!["apple", "state, final."]);

    let database_duplicate = sqlx::query(
        "UPDATE table_definition_columns SET canonical_display_name = 'apple' WHERE id = $1",
    )
    .bind(columns[1].0)
    .execute(&pool)
    .await
    .expect_err("the database must enforce canonical alias uniqueness");
    assert_eq!(
        database_duplicate
            .as_database_error()
            .unwrap()
            .code()
            .as_deref(),
        Some("23505")
    );
}

#[tokio::test]
#[parallel(db)]
async fn presentation_reorders_and_renames_without_changing_physical_identity() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("presentation");
    let table_id = create_table(&pool, &profile_name, "orders").await;
    let rows = sqlx::query_as::<_, (i64, String, String)>(
        "SELECT id, physical_name, display_name FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY ordinal",
    )
    .bind(table_id)
    .fetch_all(&pool)
    .await
    .expect("columns must load");

    let updated = set_column_presentation(
        &pool,
        SetColumnPresentationRequest {
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
            columns: vec![
                ColumnPresentation {
                    column_id: rows[1].0,
                    alias: "customer".to_string(),
                },
                ColumnPresentation {
                    column_id: rows[0].0,
                    alias: "amount".to_string(),
                },
            ],
            expected_row_version: 1,
        },
    )
    .await
    .expect("presentation must update");
    assert_eq!(updated.row_version, 2);

    let stale = set_column_presentation(
        &pool,
        SetColumnPresentationRequest {
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
            columns: vec![
                ColumnPresentation {
                    column_id: rows[0].0,
                    alias: "amount".to_string(),
                },
                ColumnPresentation {
                    column_id: rows[1].0,
                    alias: "status".to_string(),
                },
            ],
            expected_row_version: 1,
        },
    )
    .await
    .expect_err("a stale presentation must not overwrite the newer one");
    assert_eq!(stale.code(), Code::FailedPrecondition);

    let presented = sqlx::query_as::<_, (i64, String, String, i32)>(
        "SELECT id, physical_name, display_name, ordinal FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY ordinal",
    )
    .bind(table_id)
    .fetch_all(&pool)
    .await
    .expect("updated columns must load");
    assert_eq!(
        presented[0],
        (rows[1].0, rows[1].1.clone(), "customer".to_string(), 1)
    );
    assert_eq!(
        presented[1],
        (rows[0].0, rows[0].1.clone(), "amount".to_string(), 2)
    );

    let stored: serde_json::Value =
        sqlx::query_scalar("SELECT columns FROM table_definitions WHERE id = $1")
            .bind(table_id)
            .fetch_one(&pool)
            .await
            .expect("table definition must load");
    let columns: Vec<ColumnDefinition> =
        serde_json::from_value(stored).expect("columns must parse");
    assert_eq!(
        columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>(),
        ["customer", "amount"]
    );

    let structure = get_table_structure(
        &pool,
        GetTableStructureRequest {
            profile_name: profile_name.clone(),
            table_names: vec!["orders".to_string()],
        },
    )
    .await
    .expect("structure must load");
    let public_user_columns = structure.table_structures["orders"]
        .columns
        .iter()
        .filter(|column| column.column_id != 0)
        .map(|column| (column.column_id, column.name.as_str()))
        .collect::<Vec<_>>();
    assert_eq!(
        public_user_columns,
        [(rows[1].0, "customer"), (rows[0].0, "amount")]
    );

    add_table_columns(
        &pool,
        AddTableColumnsRequest {
            nonnegative_ledger_columns: Vec::new(),
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
            columns: vec![ColumnDefinition {
                name: "note".to_string(),
                field_type: "text".to_string(),
                ..Default::default()
            }],
            indexes: Vec::new(),
            generated_aliases: Vec::new(),
        },
    )
    .await
    .expect("a new column must append after a reorder");
    let appended = sqlx::query_as::<_, (String, String, i32)>(
        "SELECT physical_name, display_name, ordinal FROM table_definition_columns WHERE table_definition_id = $1 AND display_name = 'note'",
    )
    .bind(table_id)
    .fetch_one(&pool)
    .await
    .expect("appended column must load");
    assert_eq!(appended, ("3".to_string(), "note".to_string(), 3));
}

#[tokio::test]
#[parallel(db)]
async fn accounting_account_link_alias_is_renameable() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("account_alias");
    provision_accounting(&pool, &profile_name).await;
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: "ecb".into(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: "EUR".to_string(),
            profile_name: profile_name.clone(),
            table_name: "entries".to_string(),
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
                name: "accounting".to_string(),
                field_type: "accounting".to_string(),
                currency: "EUR".to_string(),
            }],
            unique_groups: Vec::new(),
            indexes: Vec::new(),
            row_display_columns: Vec::new(),
        },
    )
    .await
    .expect("accounting table must be created");

    set_single_column_alias(
        &pool,
        SingleColumnAliasChange {
            profile_name: profile_name.clone(),
            table_name: "entries".to_string(),
            old_column_name: "account".to_string(),
            new_column_name: "ledger_account".to_string(),
        },
    )
    .await
    .expect("the accounting account link must rename by alias");

    let link = sqlx::query_as::<_, (String, String)>(
        r#"SELECT column_definition.display_name, target.table_name
           FROM table_definition_links link
           JOIN table_definition_columns column_definition ON column_definition.id = link.column_id
           JOIN table_definitions source ON source.id = link.source_table_id
           JOIN table_definitions target ON target.id = link.linked_table_id
           JOIN schemas schema_definition ON schema_definition.id = source.schema_id
           WHERE schema_definition.name = $1 AND source.table_name = 'entries'"#,
    )
    .bind(profile_name)
    .fetch_one(&pool)
    .await
    .expect("renamed accounting link metadata must remain readable");
    assert_eq!(
        link,
        ("ledger_account".to_string(), "ledger_accounts".to_string())
    );
}

#[tokio::test]
#[parallel(db)]
async fn set_single_column_alias_records_history_and_keeps_it_after_table_delete() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("rename_history");
    let table_id = create_table(&pool, &profile_name, "orders").await;

    set_single_column_alias(
        &pool,
        SingleColumnAliasChange {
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
        SELECT profile_name, table_definition_id, table_name, old_alias, new_alias
        FROM alias_change_history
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
        row.try_get::<String, _>("old_alias")
            .expect("old_alias should exist"),
        "amount"
    );
    assert_eq!(
        row.try_get::<String, _>("new_alias")
            .expect("new_alias should exist"),
        "total_amount"
    );

    delete_table(
        &pool,
        DeleteTableRequest {
            expected_removed_navigations: Vec::new(),
            expected_table_revision: server::table_definition::get_table_deletion_plan(
                &pool,
                common::proto::kompress::table_definition::GetTableDeletionPlanRequest {
                    profile_name: profile_name.clone(),
                    table_name: "orders".to_string(),
                },
            ).await.expect("deletion plan should load").table_revision,
            profile_name,
            table_name: "orders".to_string(),
        },
        true,
    )
    .await
    .expect("table delete should succeed");

    let remaining_history = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM alias_change_history WHERE table_definition_id = $1",
    )
    .bind(table_id)
    .fetch_one(&pool)
    .await
    .expect("failed to count rename history after delete");

    assert_eq!(remaining_history, 1);
}

#[tokio::test]
#[parallel(db)]
async fn set_single_column_alias_may_exceed_the_table_name_budget() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("rename_long_alias");
    create_table(&pool, &profile_name, "orders").await;
    let long_alias = "a".repeat(MAX_TABLE_NAME_LENGTH + 1);

    set_single_column_alias(
        &pool,
        SingleColumnAliasChange {
            profile_name,
            table_name: "orders".to_string(),
            old_column_name: "amount".to_string(),
            new_column_name: long_alias,
        },
    )
    .await
    .expect("a column alias has the full identifier budget");
}

#[tokio::test]
#[parallel(db)]
async fn set_single_column_alias_does_not_record_history_when_transaction_fails() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("rename_history_failure");
    let table_id = create_table(&pool, &profile_name, "orders").await;

    let err = set_single_column_alias(
        &pool,
        SingleColumnAliasChange {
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
        "SELECT COUNT(*) FROM alias_change_history WHERE table_definition_id = $1",
    )
    .bind(table_id)
    .fetch_one(&pool)
    .await
    .expect("failed to count rename history");

    assert_eq!(history_count, 0);
}

#[tokio::test]
#[parallel(db)]
async fn validation_storage_keeps_the_real_column_name_across_alias_rename() {
    use common::proto::kompress::table_definition::AddTableColumnsRequest;
    use common::proto::kompress::table_validation::{
        FieldValidation, GetTableValidationRequest, LockFieldValidationRequest,
        UpdateFieldValidationRequest, table_validation_service_server::TableValidationService,
    };
    use server::table_definition::add_table_columns;
    use server::table_validation::grpc::TableValidationSvc;

    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("validation_real_name");
    let table_id = create_table(&pool, &profile_name, "orders").await;
    add_table_columns(
        &pool,
        AddTableColumnsRequest {
            nonnegative_ledger_columns: Vec::new(),
            generated_aliases: Vec::new(),
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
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
                name: "reference".to_string(),
                field_type: "text".to_string(),
                currency: String::new(),
            }],
            indexes: Vec::new(),
        },
    )
    .await
    .expect("a late column should be added");
    let physical_name: String = sqlx::query_scalar(
        r#"SELECT physical_name FROM table_definition_columns
           WHERE table_definition_id = $1 AND display_name = 'amount'"#,
    )
    .bind(table_id)
    .fetch_one(&pool)
    .await
    .expect("amount should have a real column name");
    let default_validation_keys: Vec<String> = sqlx::query_scalar(
        "SELECT data_key FROM table_validation_rules WHERE table_def_id = $1 ORDER BY data_key",
    )
    .bind(table_id)
    .fetch_all(&pool)
    .await
    .expect("default validations should be readable");
    let physical_column_names: Vec<String> = sqlx::query_scalar(
        "SELECT physical_name FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY physical_name",
    )
    .bind(table_id)
    .fetch_all(&pool)
    .await
    .expect("real column names should be readable");
    assert_eq!(default_validation_keys, physical_column_names);
    let mismatched_config_keys: i64 = sqlx::query_scalar(
        r#"SELECT COUNT(*) FROM table_validation_rules
           WHERE table_def_id = $1 AND config->>'data_key' <> data_key"#,
    )
    .bind(table_id)
    .fetch_one(&pool)
    .await
    .expect("stored validation config keys should be readable");
    assert_eq!(mismatched_config_keys, 0);
    let service = TableValidationSvc { db: pool.clone() };

    let physical_input = service
        .update_field_validation(superadmin_request(UpdateFieldValidationRequest {
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
            data_key: physical_name.clone(),
            validation: Some(FieldValidation { required_by: Vec::new(),
                data_key: String::new(),
                limits: None,
                pattern: None,
                allowed_values: None,
                external_validation_enabled: false,
                mask: None,
                required: true,
                locked: false,
            }),
            update_mask: Some(prost_types::FieldMask {
                paths: [
                    "limits",
                    "pattern",
                    "allowed_values",
                    "external_validation_enabled",
                    "mask",
                    "required",
                    "locked",
                ]
                .into_iter()
                .map(String::from)
                .collect(),
            }),
        }))
        .await
        .expect_err("the public API must reject a real column name");
    assert_eq!(physical_input.code(), Code::InvalidArgument);

    service
        .update_field_validation(superadmin_request(UpdateFieldValidationRequest {
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
            data_key: "amount".to_string(),
            validation: Some(FieldValidation { required_by: Vec::new(),
                data_key: "ignored".to_string(),
                limits: None,
                pattern: None,
                allowed_values: None,
                external_validation_enabled: false,
                mask: None,
                required: true,
                locked: false,
            }),
            update_mask: Some(prost_types::FieldMask {
                paths: [
                    "limits",
                    "pattern",
                    "allowed_values",
                    "external_validation_enabled",
                    "mask",
                    "required",
                    "locked",
                ]
                .into_iter()
                .map(String::from)
                .collect(),
            }),
        }))
        .await
        .expect("the API should accept the alias");

    let stored_before: (String, String) = sqlx::query_as(
        r#"SELECT data_key, config->>'data_key'
           FROM table_validation_rules
           WHERE table_def_id = $1 AND data_key = $2"#,
    )
    .bind(table_id)
    .bind(&physical_name)
    .fetch_one(&pool)
    .await
    .expect("validation should be stored by real column name");
    assert_eq!(stored_before.0, physical_name);
    assert_eq!(stored_before.1, physical_name);

    service
        .lock_field_validation(superadmin_request(LockFieldValidationRequest {
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
            data_key: "amount".to_string(),
        }))
        .await
        .expect("locking validation should use the alias at the API boundary");

    set_single_column_alias(
        &pool,
        SingleColumnAliasChange {
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
            old_column_name: "amount".to_string(),
            new_column_name: "total_amount".to_string(),
        },
    )
    .await
    .expect("alias rename should not touch validation storage");

    let stored_after: (String, String) = sqlx::query_as(
        r#"SELECT data_key, config->>'data_key'
           FROM table_validation_rules
           WHERE table_def_id = $1 AND data_key = $2"#,
    )
    .bind(table_id)
    .bind(&physical_name)
    .fetch_one(&pool)
    .await
    .expect("validation should still use the same real column name");
    assert_eq!(stored_after, stored_before);

    let response = service
        .get_table_validation(superadmin_request(GetTableValidationRequest {
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
        }))
        .await
        .expect("the public API should map the real name back to the current alias")
        .into_inner();
    assert_eq!(response.fields.len(), 1);
    assert_eq!(response.fields[0].data_key, "total_amount");

    let old_alias = service
        .update_field_validation(superadmin_request(UpdateFieldValidationRequest {
            profile_name,
            table_name: "orders".to_string(),
            data_key: "amount".to_string(),
            validation: Some(FieldValidation { required_by: Vec::new(),
                data_key: String::new(),
                limits: None,
                pattern: None,
                allowed_values: None,
                external_validation_enabled: false,
                mask: None,
                required: true,
                locked: false,
            }),
            update_mask: Some(prost_types::FieldMask {
                paths: [
                    "limits",
                    "pattern",
                    "allowed_values",
                    "external_validation_enabled",
                    "mask",
                    "required",
                    "locked",
                ]
                .into_iter()
                .map(String::from)
                .collect(),
            }),
        }))
        .await
        .expect_err("the old alias must stop working immediately");
    assert_eq!(old_alias.code(), Code::InvalidArgument);
}

#[tokio::test]
#[parallel(db)]
async fn populated_table_data_uses_only_the_current_alias_at_the_api_boundary() {
    use common::proto::kompress::tables_data::{
        GetTableDataRequest, PostTableDataRequest, PutTableDataRequest,
    };
    use common::proto::kompress::common::CellValue as Value;
    use common::proto::kompress::common::cell_value::Kind;
    use server::search::IndexCommand;
    use server::tables_data::get_table_data;
    use server::tables_data::post_table_data;
    use server::tables_data::put_table_data;
    use std::collections::HashMap;
    use tokio::sync::mpsc;

    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("populated_alias");
    let table_id = create_table(&pool, &profile_name, "orders").await;
    let physical_name: String = sqlx::query_scalar(
        r#"SELECT physical_name FROM table_definition_columns
           WHERE table_definition_id = $1 AND display_name = 'amount'"#,
    )
    .bind(table_id)
    .fetch_one(&pool)
    .await
    .expect("amount should have a real column name");
    let (indexer_tx, mut indexer_rx) = mpsc::channel::<IndexCommand>(8);
    tokio::spawn(async move { while indexer_rx.recv().await.is_some() {} });
    let value = |text: &str| Value {
        kind: Some(Kind::Text(text.to_string())),
    };

    let inserted = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
            data: value_writes([("amount".to_string(), value("before"))]),
        },
        &indexer_tx,
    )
    .await
    .expect("the original alias should write the real column");

    set_single_column_alias(
        &pool,
        SingleColumnAliasChange {
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
            old_column_name: "amount".to_string(),
            new_column_name: "total_amount".to_string(),
        },
    )
    .await
    .expect("an alias should be renameable after rows exist");

    let response = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
            id: inserted.inserted_id,
        },
    )
    .await
    .expect("the existing row should be readable through the new alias");
    assert_eq!(
        response.data.get("total_amount"),
        Some(&"before".to_string())
    );
    assert!(!response.data.contains_key("amount"));
    assert!(!response.data.contains_key(&physical_name));

    for rejected_name in ["amount".to_string(), physical_name.clone()] {
        let error = post_table_data(
            &pool,
            PostTableDataRequest {
                profile_name: profile_name.clone(),
                table_name: "orders".to_string(),
                data: value_writes([(rejected_name, value("rejected"))]),
            },
            &indexer_tx,
        )
        .await
        .expect_err("old aliases and real names must both be rejected");
        assert_eq!(error.code(), Code::InvalidArgument);
    }

    let physical_update = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
            id: inserted.inserted_id,
            data: value_writes([(physical_name, value("rejected"))]),
            expected_revision: inserted.row_revision,
        },
        &indexer_tx,
    )
    .await
    .expect_err("PUT must reject a real column name too");
    assert_eq!(physical_update.code(), Code::InvalidArgument);

    put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
            id: inserted.inserted_id,
            data: value_writes([("total_amount".to_string(), value("updated"))]),
            expected_revision: inserted.row_revision,
        },
        &indexer_tx,
    )
    .await
    .expect("PUT should accept the current alias");

    post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name,
            table_name: "orders".to_string(),
            data: value_writes([("total_amount".to_string(), value("after"))]),
        },
        &indexer_tx,
    )
    .await
    .expect("the new alias should write the unchanged real column");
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
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile_name.clone(),
            table_name: "faktura".into(),
            columns: vec![
                ColumnDefinition {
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
                    name: "dodavatel".to_string(),
                    field_type: "link(adresar)".to_string(),
                    currency: String::new(),
                },
                ColumnDefinition {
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
                    name: "odberatel".to_string(),
                    field_type: "link(adresar)".to_string(),
                    currency: String::new(),
                },
            ],
            unique_groups: Vec::new(),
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

    set_single_column_alias(
        &pool,
        SingleColumnAliasChange {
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
    use common::proto::kompress::table_definition::AddTableColumnsRequest;
    use server::table_definition::add_table_columns;

    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("late_link");

    create_table(&pool, &profile_name, "adresar").await;
    let faktura_id = create_table(&pool, &profile_name, "faktura").await;

    add_table_columns(
        &pool,
        AddTableColumnsRequest {
            nonnegative_ledger_columns: Vec::new(),
            generated_aliases: Vec::new(),
            profile_name: profile_name.clone(),
            table_name: "faktura".into(),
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
    let linked: (String, String) = sqlx::query_as(
        r#"SELECT linked.table_name, tdl.version_column_name
           FROM table_definition_links tdl
           JOIN table_definitions linked ON linked.id = tdl.linked_table_id
           JOIN table_definition_columns tdc ON tdc.id = tdl.column_id
           WHERE tdl.source_table_id = $1 AND tdc.display_name = 'dodavatel'"#,
    )
    .bind(faktura_id)
    .fetch_one(&pool)
    .await
    .expect("the added link should have a metadata row");
    assert_eq!(linked.0, "adresar");
    let version_column_exists: bool = sqlx::query_scalar(
        r#"SELECT EXISTS (
               SELECT 1 FROM information_schema.columns
               WHERE table_schema = $1 AND table_name = 'faktura' AND column_name = $2
           )"#,
    )
    .bind(&profile_name)
    .bind(&linked.1)
    .fetch_one(&pool)
    .await
    .expect("link version column should be readable");
    assert!(
        version_column_exists,
        "the added link must have a hidden version column"
    );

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
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile_name.clone(),
            table_name: "faktura".into(),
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
                name: "external_id".to_string(),
                field_type: "text".to_string(),
                currency: String::new(),
            }],
            unique_groups: Vec::new(),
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
    use common::proto::kompress::tables_data::{GetTableDataRequest, PostTableDataRequest};
    use common::proto::kompress::common::CellValue as Value;
    use common::proto::kompress::common::cell_value::Kind;
    use server::search::IndexCommand;
    use server::tables_data::get_table_data;
    use server::tables_data::post_table_data;
    use std::collections::HashMap;
    use tokio::sync::mpsc;

    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("link_once");

    create_table(&pool, &profile_name, "adresar").await;
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile_name.clone(),
            table_name: "faktura".into(),
            columns: vec![
                ColumnDefinition {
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
                    name: "odberatel".to_string(),
                    field_type: "link(adresar)".to_string(),
                    currency: String::new(),
                },
                ColumnDefinition {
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
                    name: "cislo".to_string(),
                    field_type: "text".to_string(),
                    currency: String::new(),
                },
            ],
            unique_groups: Vec::new(),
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
            kind: Some(Kind::Text("2026/001".to_string())),
        },
    );
    let inserted = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "faktura".into(),
            data: value_writes(data),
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
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile_name.clone(),
            table_name: "faktura".into(),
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
                name: "zdroj".to_string(),
                field_type: "link(external_id)".to_string(),
                currency: String::new(),
            }],
            unique_groups: Vec::new(),
            indexes: vec![],
            row_display_columns: Vec::new(),
        },
    )
    .await
    .expect("a table whose name ends in _id can be linked to");
}

/// A link added later is validated the same way one declared at creation is,
/// and validated *before* the table is altered: a bad request must not leave
/// half an ALTER behind or surface as a database error.
#[tokio::test]
#[parallel(db)]
async fn a_late_link_is_validated_before_the_table_is_altered() {
    use common::proto::kompress::table_definition::AddTableColumnsRequest;
    use server::table_definition::add_table_columns;
    use tonic::Code;

    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("late_link_guard");
    create_table(&pool, &profile_name, "faktura").await;

    let add = |name: &str, field_type: &str| AddTableColumnsRequest {
        nonnegative_ledger_columns: Vec::new(),
        generated_aliases: Vec::new(),
        profile_name: profile_name.clone(),
        table_name: "faktura".into(),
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
            name: name.to_string(),
            field_type: field_type.to_string(),
            currency: String::new(),
        }],
        indexes: vec![],
    };

    let error = add_table_columns(&pool, add("ja", "link(faktura)"))
        .await
        .expect_err("a table cannot link to itself");
    assert_eq!(error.code(), Code::InvalidArgument);
    assert!(error.message().contains("cannot point at the table"));

    let error = add_table_columns(&pool, add("ucet", "link(ledger_accounts)"))
        .await
        .expect_err("the account relationship is not a table link");
    assert_eq!(error.code(), Code::InvalidArgument);

    let error = add_table_columns(&pool, add("kdesi", "link(neexistuje)"))
        .await
        .expect_err("a link needs a target that exists");
    assert_eq!(
        error.code(),
        Code::NotFound,
        "a missing target is a bad request, not a database error"
    );

    // None of the rejected requests may have altered the table.
    let columns: Vec<String> = sqlx::query_scalar(
        r#"SELECT column_name::TEXT FROM information_schema.columns
           WHERE table_schema = $1 AND table_name = 'faktura'"#,
    )
    .bind(&profile_name)
    .fetch_all(&pool)
    .await
    .expect("columns should be readable");
    for rejected in ["ja", "ucet", "kdesi"] {
        assert!(
            !columns.iter().any(|column| column == rejected),
            "a rejected link must leave no column behind, got {columns:?}"
        );
    }
}

/// Renaming a link alias moves the word a script writes in its *first*
/// argument. The dependency itself is kept correct by the column id it stores,
/// which the rename does not move; the text rewrite is what keeps the stored
/// script readable.
#[tokio::test]
#[parallel(db)]
async fn renaming_a_link_alias_leaves_the_scripts_that_travel_it_alone() {
    use common::proto::kompress::table_script::table_script_server::TableScript;
    use common::proto::kompress::table_script::{GetTableScriptsRequest, PostTableScriptRequest};
    use server::table_script::grpc::TableScriptService;
    use server::table_script::post_table_script;

    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("link_alias_rewrite");

    create_table(&pool, &profile_name, "adresar").await;
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile_name.clone(),
            table_name: "faktura".into(),
            columns: vec![
                ColumnDefinition {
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
                    name: "total".into(),
                    field_type: "text".into(),
                    currency: String::new(),
                },
                ColumnDefinition {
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
                    name: "dodavatel".into(),
                    field_type: "link(adresar)".into(),
                    currency: String::new(),
                },
                ColumnDefinition {
                    link_conditions: Vec::new(),
                    link_mode: common::proto::kompress::table_definition::LinkMode::Copied as i32,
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
                    name: "odberatel".into(),
                    field_type: "link(adresar)".into(),
                    currency: String::new(),
                },
            ],
            unique_groups: Vec::new(),
            indexes: vec![],
            row_display_columns: Vec::new(),
        },
    )
    .await
    .expect("an invoice may name one address book twice");

    let faktura_id = sqlx::query_scalar::<_, i64>(
        r#"SELECT td.id FROM table_definitions td
           JOIN schemas s ON s.id = td.schema_id
           WHERE s.name = $1 AND td.table_name = 'faktura'"#,
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .expect("the invoice table should exist");

    let script_id = post_table_script(
        &pool,
        PostTableScriptRequest {
            table_definition_id: faktura_id,
            target_column: "total".into(),
            script: r#"(steel_get_column "odberatel" "amount")"#.into(),
            description: String::new(),
            enforcement: Default::default(),
            display_equation: String::new(),
        },
    )
    .await
    .expect("a script may travel a named link")
    .id;

    let link_before = sqlx::query_scalar::<_, Option<i64>>(
        "SELECT link_column_id FROM script_dependencies WHERE script_id = $1",
    )
    .bind(script_id)
    .fetch_one(&pool)
    .await
    .expect("the dependency should be stored");
    let script_before =
        sqlx::query_scalar::<_, String>("SELECT script FROM table_scripts WHERE id = $1")
            .bind(script_id)
            .fetch_one(&pool)
            .await
            .expect("the script should be stored");

    set_single_column_alias(
        &pool,
        SingleColumnAliasChange {
            profile_name: profile_name.clone(),
            table_name: "faktura".into(),
            old_column_name: "odberatel".into(),
            new_column_name: "kupujuci".into(),
        },
    )
    .await
    .expect("a link renames like any other column");

    let (script, link_after) = sqlx::query_as::<_, (String, Option<i64>)>(
        r#"SELECT ts.script, sd.link_column_id
           FROM table_scripts ts
           JOIN script_dependencies sd ON sd.script_id = ts.id
           WHERE ts.id = $1"#,
    )
    .bind(script_id)
    .fetch_one(&pool)
    .await
    .expect("the script and its dependency should survive the rename");

    assert_eq!(
        script, script_before,
        "a stored script names real columns, so renaming an alias leaves it untouched"
    );
    assert_eq!(
        link_after, link_before,
        "the dependency points at a column id, which a rename does not move"
    );

    // What the outside world is handed is built from those real names, so it
    // speaks the alias the column carries now.
    let service = TableScriptService {
        db_pool: pool.pool().clone(),
    };
    let scripts = service
        .get_table_scripts(superadmin_request(GetTableScriptsRequest {
            profile_name: profile_name.clone(),
            table_name: "faktura".into(),
        }))
        .await
        .expect("the table's scripts should be readable")
        .into_inner()
        .scripts;

    let stored = scripts
        .iter()
        .find(|stored| stored.id == script_id)
        .expect("the script should still be there");
    assert_eq!(
        stored.script, r#"(steel_get_column "kupujuci" "amount")"#,
        "the script should read the way its author would write it now"
    );
    assert_eq!(
        stored
            .dependencies
            .first()
            .expect("the dependency should be reported")
            .name_in_script,
        "kupujuci",
        "the dependency should name the link the way it is named now"
    );
}

#[tokio::test]
#[parallel(db)]
async fn ledger_accounts_column_presentation_allows_renaming_with_currency_column() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("ledger_accounts_alias");
    provision_accounting(&pool, &profile_name).await;

    let (table_id, row_revision): (i64, i64) = sqlx::query_as(
        r#"SELECT td.id, td.row_revision
           FROM table_definitions td
           JOIN schemas s ON td.schema_id = s.id
           WHERE s.name = $1 AND td.table_name = 'ledger_accounts' AND td.deleted = FALSE"#,
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .expect("ledger_accounts should be provisioned for the profile");

    let columns: Vec<(i64, String, String, Option<String>)> = sqlx::query_as(
        r#"SELECT id, physical_name, display_name, currency_fill
           FROM table_definition_columns
           WHERE table_definition_id = $1
             AND (scope_schema_id IS NULL
                  OR scope_schema_id = (SELECT id FROM schemas WHERE name = $2))
           ORDER BY ordinal"#,
    )
    .bind(table_id)
    .bind(&profile_name)
    .fetch_all(&pool)
    .await
    .expect("ledger_accounts columns should exist");

    assert!(
        columns
            .iter()
            .any(|(_, physical, _, fill)| physical == "denomination_currency" && fill.is_none()),
        "module currency columns intentionally have no row currency fill"
    );

    let requested: Vec<ColumnPresentation> = columns
        .iter()
        .rev()
        .map(|(id, physical, display_name, _)| ColumnPresentation {
            column_id: *id,
            alias: if physical == "denomination_currency" {
                "Account currency".to_string()
            } else {
                display_name.clone()
            },
        })
        .collect();

    let response = set_column_presentation(
        &pool,
        SetColumnPresentationRequest {
            profile_name: profile_name.clone(),
            table_name: "ledger_accounts".to_string(),
            columns: requested.clone(),
            expected_row_version: row_revision,
        },
    )
    .await
    .expect("renaming columns on ledger_accounts must succeed");

    assert!(response.success);
    assert_eq!(response.columns, requested);
}
