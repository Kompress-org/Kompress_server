#[path = "common/mod.rs"]
mod test_support;

use common::proto::komp_ac::table_definition::{
    ApplyInvoiceTemplateTableRequest, ColumnDefinition, GeneratedColumnAlias,
    InvoiceTemplateAccountingRole, InvoiceTemplateFieldBinding,
    InvoiceTemplateTableDefinition, PostTableDefinitionRequest,
};
use serde_json::json;
use sqlx::postgres::PgPoolOptions;
use server::document_data::{
    DocumentDataChangeKind, DocumentDataRunInput, DocumentDataSnapshotInput,
    TypstTemplateVersionInput, create_run, list_enabled_typst_templates,
    register_typst_template_version, save_snapshot_version,
};
use server::table_definition::{apply_invoice_template_table, post_table_definition};

use crate::test_support::{setup_isolated_db, test_profile_name, unique_profile_name};

#[tokio::test]
async fn generated_document_pins_immutable_data_source_and_compiler_versions() {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    let schema_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(profile_name)
        .fetch_one(&pool)
        .await
        .unwrap();

    let first = register_typst_template_version(
        &pool,
        template_input("#let invoice = 1", "typst 0.13.1"),
    )
    .await
    .unwrap();
    let reused = register_typst_template_version(
        &pool,
        template_input("#let invoice = 1", "typst 0.13.1"),
    )
    .await
    .unwrap();
    assert_eq!(reused.id, first.id);
    assert_eq!(reused.version, 1);

    let changed = register_typst_template_version(
        &pool,
        template_input("#let invoice = 2", "typst 0.13.1"),
    )
    .await
    .unwrap();
    assert_eq!(changed.version, 2);

    let compiler_changed = register_typst_template_version(
        &pool,
        template_input("#let invoice = 2", "typst 0.14.0"),
    )
    .await
    .unwrap();
    assert_eq!(compiler_changed.version, 3);

    let run = create_run(
        &pool,
        DocumentDataRunInput {
            schema_id,
            created_by: None,
        },
    )
    .await
    .unwrap();
    let saved = save_snapshot_version(
        &pool,
        DocumentDataSnapshotInput {
            document_run_id: run.id,
            schema_id,
            source_records: json!([{"table_def_id": 10, "record_id": 55}]),
            template_version_id: first.id,
            data: json!({"number": "INV-001", "total": "42.00"}),
            change_kind: DocumentDataChangeKind::Generated,
            changed_by: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(saved.snapshot.template_version_id, first.id);

    assert!(first.source_code.ends_with("#let invoice = 1"));
    assert_eq!(saved.snapshot.data["number"], "INV-001");

    assert!(
        sqlx::query(
            "UPDATE document_data_snapshots SET data = '{\"number\":\"changed\"}'::jsonb WHERE id = $1",
        )
        .bind(saved.snapshot.id)
        .execute(&pool)
        .await
        .is_err()
    );
    assert!(
        sqlx::query(
            "UPDATE document_data_snapshots SET version_number = version_number + 1 WHERE id = $1",
        )
        .bind(saved.snapshot.id)
        .execute(&pool)
        .await
        .is_err()
    );
    assert!(
        sqlx::query(
            "UPDATE document_data_snapshots SET created_at = created_at + INTERVAL '1 second' WHERE id = $1",
        )
        .bind(saved.snapshot.id)
        .execute(&pool)
        .await
        .is_err()
    );
    assert!(
        sqlx::query(
            "UPDATE typst_template_versions SET source_code = '#let changed = true' WHERE id = $1",
        )
        .bind(first.id)
        .execute(&pool)
        .await
        .is_err()
    );
}

#[tokio::test]
async fn admin_applies_typed_template_tables_and_order_independent_accounting_bindings() {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
    server::app::install_exchange_rate_sources().expect("Exchange-rate sources must install");
    dotenvy::from_filename(".env_test").ok();
    let database_url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL must be set");
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&database_url)
        .await
        .expect("Failed to connect to the test database");
    sqlx::migrate!()
        .run(&pool)
        .await
        .expect("Migrations failed in the test database");
    let pool = server::db::DatabaseContext::uncached(pool);
    let profile_name = unique_profile_name();
    crate::test_support::enable_profile_modules(&pool, &profile_name, &["accounting", "exchange_rates"]).await;
    let template_name = format!("xaa_{}", uuid::Uuid::new_v4().simple());
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "chart_of_accounts".to_string(),
            columns: vec![ColumnDefinition {
                name: "account".to_string(),
                field_type: "account".to_string(),
                ..Default::default()
            }],
            accounting_currency: "EUR".to_string(),
            rate_source_id: "ecb".to_string(),
            row_display_columns: vec!["account".to_string()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let template = register_typst_template_version(
        &pool,
        TypstTemplateVersionInput {
            template_name: template_name.clone(),
            input_table_name: "sales_invoice".to_string(),
            source_code: r#"#let komp_ac_fields = (
                "footer.credit",
                "header.number",
                "items[].quantity",
                "posting.account",
                "description",
                "dates.tax_point",
                "summary.debit",
            )"#
            .to_string(),
            typst_compiler_version: "typst 0.13.1".to_string(),
            created_by: None,
        },
    )
    .await
    .unwrap();
    let response = apply_invoice_template_table(
        &pool,
        ApplyInvoiceTemplateTableRequest {
            profile_name: profile_name.clone(),
            template_name: template_name.clone(),
            template_version_id: template.id,
            tables: vec![
                InvoiceTemplateTableDefinition {
                    collection_path: String::new(),
                    definition: Some(PostTableDefinitionRequest {
                        profile_name: profile_name.clone(),
                        table_name: "sales_invoice".to_string(),
                        columns: vec![
                            ColumnDefinition {
                                name: "invoice_number".to_string(),
                                field_type: "text".to_string(),
                                required: true,
                                ..Default::default()
                            },
                            ColumnDefinition {
                                name: "accounting".to_string(),
                                field_type: "accounting".to_string(),
                                currency: "EUR".to_string(),
                                ..Default::default()
                            },
                        ],
                        accounting_currency: "EUR".to_string(),
                        rate_source_id: "ecb".to_string(),
                        row_display_columns: vec!["invoice_number".to_string()],
                        generated_aliases: vec![
                            GeneratedColumnAlias {
                                generated_name: "debit".to_string(),
                                alias: "debit_total".to_string(),
                            },
                            GeneratedColumnAlias {
                                generated_name: "credit".to_string(),
                                alias: "credit_total".to_string(),
                            },
                        ],
                        ..Default::default()
                    }),
                },
                InvoiceTemplateTableDefinition {
                    collection_path: "items[]".to_string(),
                    definition: Some(PostTableDefinitionRequest {
                        profile_name: profile_name.clone(),
                        table_name: "sales_invoice_items".to_string(),
                        columns: vec![
                            ColumnDefinition {
                                name: "sales_invoice".to_string(),
                                field_type: "link(sales_invoice)".to_string(),
                                required: true,
                                ..Default::default()
                            },
                            ColumnDefinition {
                                name: "quantity".to_string(),
                                field_type: "int".to_string(),
                                ..Default::default()
                            },
                        ],
                        accounting_currency: "EUR".to_string(),
                        rate_source_id: "ecb".to_string(),
                        ..Default::default()
                    }),
                },
            ],
            field_bindings: vec![
                accounting_binding(
                    "posting.account",
                    InvoiceTemplateAccountingRole::InvoiceTemplateAccountingAccount,
                ),
                accounting_binding(
                    "footer.credit",
                    InvoiceTemplateAccountingRole::InvoiceTemplateAccountingCredit,
                ),
                regular_binding("items[].quantity", "items[]", "quantity"),
                regular_binding("header.number", "", "invoice_number"),
                accounting_binding(
                    "summary.debit",
                    InvoiceTemplateAccountingRole::InvoiceTemplateAccountingDebit,
                ),
                accounting_binding(
                    "description",
                    InvoiceTemplateAccountingRole::InvoiceTemplateAccountingName,
                ),
                accounting_binding(
                    "dates.tax_point",
                    InvoiceTemplateAccountingRole::InvoiceTemplateAccountingTaxPointDate,
                ),
            ],
        },
    )
    .await
    .unwrap();
    assert_eq!(response.template_version_id, template.id);
    assert_eq!(response.tables.len(), 2);

    let visible = list_enabled_typst_templates(&pool, &profile_name)
        .await
        .unwrap();
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0].template_name, template_name);
    assert_eq!(visible[0].id, template.id);

    let bindings = sqlx::query_as::<_, (String, String, String, Option<String>)>(
        r#"SELECT binding.field_path, definition.table_name,
                  column_mapping.display_name, binding.accounting_role
           FROM invoice_template_field_bindings binding
           JOIN table_definitions definition ON definition.id = binding.table_definition_id
           JOIN table_definition_columns column_mapping
             ON column_mapping.id = binding.column_definition_id
           JOIN schemas profile ON profile.id = binding.schema_id
           WHERE profile.name = $1 AND binding.template_version_id = $2
           ORDER BY binding.ordinal"#,
    )
    .bind(&profile_name)
    .bind(template.id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(bindings.len(), 7);
    assert_eq!(bindings[0], ("posting.account".into(), "sales_invoice".into(), "account".into(), Some("account".into())));
    assert_eq!(bindings[1], ("footer.credit".into(), "sales_invoice".into(), "credit_total".into(), Some("credit".into())));
    assert_eq!(bindings[2], ("items[].quantity".into(), "sales_invoice_items".into(), "quantity".into(), None));
    assert_eq!(bindings[4], ("summary.debit".into(), "sales_invoice".into(), "debit_total".into(), Some("debit".into())));

    let types = sqlx::query_as::<_, (String, String)>(
        r#"SELECT binding.field_path, column_mapping.field_type
           FROM invoice_template_field_bindings binding
           JOIN table_definition_columns column_mapping
             ON column_mapping.id = binding.column_definition_id
           WHERE binding.template_version_id = $1
           ORDER BY binding.field_path"#,
    )
    .bind(template.id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert!(types.contains(&("items[].quantity".to_string(), "int".to_string())));
    assert!(types.contains(&("dates.tax_point".to_string(), "date".to_string())));
    assert!(types.contains(&("summary.debit".to_string(), "money".to_string())));
}

fn regular_binding(path: &str, scope: &str, column: &str) -> InvoiceTemplateFieldBinding {
    InvoiceTemplateFieldBinding {
        field_path: path.to_string(),
        collection_path: scope.to_string(),
        column_name: column.to_string(),
        accounting_role: InvoiceTemplateAccountingRole::Unspecified.into(),
        source_table_name: String::new(),
        source_column_name: String::new(),
    }
}

fn accounting_binding(
    path: &str,
    role: InvoiceTemplateAccountingRole,
) -> InvoiceTemplateFieldBinding {
    InvoiceTemplateFieldBinding {
        field_path: path.to_string(),
        collection_path: String::new(),
        column_name: String::new(),
        accounting_role: role.into(),
        source_table_name: String::new(),
        source_column_name: String::new(),
    }
}

fn template_input(source_code: &str, compiler: &str) -> TypstTemplateVersionInput {
    TypstTemplateVersionInput {
        template_name: "invoice.typ".to_string(),
        input_table_name: "sales_invoice".to_string(),
        source_code: format!(
            "#let komp_ac_fields = (\"invoice.number\",)\n{source_code}"
        ),
        typst_compiler_version: compiler.to_string(),
        created_by: None,
    }
}
