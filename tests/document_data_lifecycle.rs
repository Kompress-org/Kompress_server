#[path = "common/mod.rs"]
mod test_support;

use common::proto::komp_ac::table_definition::{
    AddTableColumnsRequest, ColumnDefinition, PostTableDefinitionRequest,
};
use serde_json::json;
use server::document_data::{
    DocumentDataChangeKind, DocumentDataRunInput, DocumentDataSnapshotInput,
    GeneratedDocumentInput, TypstTemplateVersionInput, create_run, generate_document,
    list_enabled_typst_templates, list_latest_document_archive_snapshots, list_typst_templates,
    register_typst_template_version, save_snapshot_version,
};
use server::table_definition::{
    add_table_columns, create_invoice_template_table, post_table_definition,
};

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
async fn enabling_a_global_template_installs_tables_and_generation_uses_its_version() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "customers".to_string(),
            columns: vec![ColumnDefinition {
                name: "name".to_string(),
                field_type: "TEXT".to_string(),
                required: true,
                rounding: 0,
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
            }],
            indexes: Vec::new(),
            global: false,
            accounting_currency: "EUR".to_string(),
            rate_source_id: "ecb".to_string(),
            foreign_currencies: Vec::new(),
            row_display_columns: vec!["name".to_string()],
            generated_aliases: Vec::new(),
        },
    )
    .await
    .unwrap();
    let xaa = register_typst_template_version(
        &pool,
        TypstTemplateVersionInput {
            template_name: "xaa".to_string(),
            input_table_name: "sales_invoice".to_string(),
            source_code: r#"#let komp_ac_fields = ("invoice.pieces",)"#.to_string(),
            typst_compiler_version: "typst 0.13.1".to_string(),
            created_by: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(xaa.version, 1);
    register_typst_template_version(
        &pool,
        TypstTemplateVersionInput {
            template_name: "xbb".to_string(),
            input_table_name: "credit_note".to_string(),
            source_code: r#"#let komp_ac_fields = ("credit_note.number",)"#.to_string(),
            typst_compiler_version: "typst 0.13.1".to_string(),
            created_by: None,
        },
    )
    .await
    .unwrap();
    let global_search = list_typst_templates(&pool, "xaa", 20).await.unwrap();
    assert_eq!(global_search.len(), 1);
    assert_eq!(global_search[0].template_name, "xaa");
    create_invoice_template_table(
        &pool,
        common::proto::komp_ac::table_definition::CreateInvoiceTemplateTableRequest {
            profile_name: profile_name.clone(),
            template_name: "xaa".to_string(),
            row_display_columns: vec!["pieces".to_string()],
        },
    )
    .await
    .unwrap();
    add_table_columns(
        &pool,
        AddTableColumnsRequest {
            profile_name: profile_name.clone(),
            table_name: "sales_invoice".to_string(),
            columns: vec![ColumnDefinition {
                name: "manual_note".to_string(),
                field_type: "text".to_string(),
                required: false,
                ..Default::default()
            }],
            indexes: Vec::new(),
            generated_aliases: Vec::new(),
        },
    )
    .await
    .unwrap();
    let xaa_latest = register_typst_template_version(
        &pool,
        TypstTemplateVersionInput {
            template_name: "xaa".to_string(),
            input_table_name: "sales_invoice".to_string(),
            source_code: r#"#let komp_ac_fields = (
                "invoice.number",
                "invoice.discount",
            )"#
                .to_string(),
            typst_compiler_version: "typst 0.13.1".to_string(),
            created_by: None,
        },
    )
    .await
    .unwrap();
    let visible = list_enabled_typst_templates(&pool, &profile_name)
        .await
        .unwrap();
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0].template_name, "xaa");
    assert_eq!(visible[0].id, xaa_latest.id);
    let existing_columns = sqlx::query_as::<_, (String, bool, bool)>(
        r#"SELECT column_mapping.display_name, column_mapping.hidden_from_forms,
                  column_mapping.invoice_template_managed
           FROM table_definition_columns column_mapping
           JOIN table_definitions definition
             ON definition.id = column_mapping.table_definition_id
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = $1 AND definition.table_name = 'sales_invoice'
           ORDER BY column_mapping.ordinal"#,
    )
    .bind(&profile_name)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        existing_columns,
        [
            ("pieces".to_string(), true, true),
            ("manual_note".to_string(), false, false),
            ("number".to_string(), false, true),
            ("discount".to_string(), false, true),
        ]
    );

    let new_profile_name = unique_profile_name();
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: new_profile_name.clone(),
            table_name: "customers".to_string(),
            columns: vec![ColumnDefinition {
                name: "name".to_string(),
                field_type: "TEXT".to_string(),
                required: true,
                rounding: 0,
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
            }],
            indexes: Vec::new(),
            global: false,
            accounting_currency: "EUR".to_string(),
            rate_source_id: "ecb".to_string(),
            foreign_currencies: Vec::new(),
            row_display_columns: vec!["name".to_string()],
            generated_aliases: Vec::new(),
        },
    )
    .await
    .unwrap();
    create_invoice_template_table(
        &pool,
        common::proto::komp_ac::table_definition::CreateInvoiceTemplateTableRequest {
            profile_name: new_profile_name.clone(),
            template_name: "xaa".to_string(),
            row_display_columns: vec!["number".to_string()],
        },
    )
    .await
    .unwrap();
    let new_columns = sqlx::query_as::<_, (String, bool, bool)>(
        r#"SELECT column_mapping.display_name, column_mapping.hidden_from_forms,
                  column_mapping.invoice_template_managed
           FROM table_definition_columns column_mapping
           JOIN table_definitions definition
             ON definition.id = column_mapping.table_definition_id
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = $1 AND definition.table_name = 'sales_invoice'
           ORDER BY column_mapping.ordinal"#,
    )
    .bind(&new_profile_name)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        new_columns,
        [
            ("number".to_string(), false, true),
            ("discount".to_string(), false, true),
        ]
    );

    let (schema_id, source_table_definition_id) =
        sqlx::query_as::<_, (i64, i64)>(
            r#"SELECT profile.id, definition.id
               FROM schemas profile
               JOIN table_definitions definition ON definition.schema_id = profile.id
               WHERE profile.name = $1 AND definition.table_name = 'sales_invoice'"#,
        )
        .bind(&profile_name)
        .fetch_one(&pool)
        .await
        .unwrap();
    let insert_source = format!(
        r#"INSERT INTO "{profile_name}"."sales_invoice" ("1") VALUES ('INV-001') RETURNING id"#
    );
    let source_record_id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(insert_source))
        .fetch_one(&pool)
        .await
        .unwrap();

    let generation = GeneratedDocumentInput {
        schema_id,
        profile_name: profile_name.clone(),
        source_table_definition_id,
        source_table_name: "sales_invoice".to_string(),
        source_record_id,
        source_records: json!([{
            "profile_name": profile_name.clone(),
            "table_name": "sales_invoice",
            "table_def_id": source_table_definition_id,
            "record_id": source_record_id
        }]),
        template_name: "xaa".to_string(),
        expected_template_version_id: xaa_latest.id,
        data: json!({"number": "INV-001"}),
        created_by: None,
    };
    let mut stale_generation = generation.clone();
    stale_generation.expected_template_version_id = xaa.id;
    let stale_error = generate_document(&pool, stale_generation).await.unwrap_err();
    assert!(stale_error.to_string().contains("enabled invoice template changed"));

    let generated = generate_document(&pool, generation).await.unwrap();

    assert_eq!(generated.template_version.id, xaa_latest.id);
    let scoped_archive = list_latest_document_archive_snapshots(
        &pool,
        None,
        None,
        Some(profile_name.clone()),
        Some("sales_invoice".to_string()),
        10,
    )
    .await
    .unwrap();
    assert_eq!(scoped_archive.len(), 1);
    assert_eq!(scoped_archive[0].document_run_id, generated.snapshot.document_run_id);
    let unrelated_archive = list_latest_document_archive_snapshots(
        &pool,
        None,
        None,
        Some(profile_name.clone()),
        Some("customers".to_string()),
        10,
    )
    .await
    .unwrap();
    assert!(unrelated_archive.is_empty());
    let local_enablement = format!(
        r#"SELECT template_name, applied_template_version_id, input_table_name, root_table_definition_id
           FROM "{profile_name}"."enabled_invoice_templates""#
    );
    let enabled = sqlx::query_as::<_, (String, i64, String, i64)>(sqlx::AssertSqlSafe(
        local_enablement,
    ))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(enabled.0, "xaa");
    assert_eq!(enabled.1, xaa_latest.id);
    assert_eq!(enabled.2, "sales_invoice");
    assert_eq!(enabled.3, source_table_definition_id);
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
