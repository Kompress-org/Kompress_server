#[path = "common/mod.rs"]
mod test_support;

use common::proto::komp_ac::table_definition::{
    ApplyInvoiceTemplateTableRequest, ColumnDefinition, GeneratedColumnAlias,
    InvoiceTemplateFieldBinding,
    InvoiceTemplateTableDefinition, PostTableDefinitionRequest,
};
use serde_json::json;
use server::documents::{
    DocumentDataSnapshotInput, DocumentFormat, DocumentState, FinalizeDocumentInput,
    GeneratedDocumentInput, DocumentTemplateVersionInput, generate_document, finalize_document,
    get_archived_document, get_latest_snapshot_for_run, get_snapshot_version_for_run,
    list_enabled_document_templates, register_document_template_version, save_snapshot_version,
};
use server::table_definition::{apply_invoice_template_table, post_table_definition};

use crate::test_support::{setup_isolated_db, test_profile_name, unique_profile_name};

#[tokio::test]
async fn profile_scoped_drafts_finalize_into_an_immutable_global_archive() {
    use common::proto::komp_ac::document_data::SourceRecord;
    use common::proto::komp_ac::tables_data::PostTableDataRequest;

    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    test_support::enable_profile_modules(&pool, &profile_name, &["documents_text"]).await;
    let template_name = format!("invoice_{}", uuid::Uuid::new_v4().simple());
    let input = DocumentTemplateVersionInput {
        template_name: template_name.clone(), input_table_name: "sales_invoice".into(),
        format: DocumentFormat::PlainText, source_code: "Invoice {{invoice.number}}".into(),
        renderer_version: server::modules::documents_text::template::VERSION.into(), created_by: None,
    };
    let template = register_document_template_version(&pool, input.clone()).await.unwrap();
    let reused = register_document_template_version(&pool, input.clone()).await.unwrap();
    assert_eq!(reused.id, template.id);
    let changed = register_document_template_version(&pool, DocumentTemplateVersionInput {
        source_code: "Invoice no. {{invoice.number}}".into(), ..input
    }).await.unwrap();
    assert_eq!(changed.version, 2);
    let applied = apply_invoice_template_table(&pool, ApplyInvoiceTemplateTableRequest {
        profile_name: profile_name.clone(), template_name: template_name.clone(), template_version_id: template.id,
        tables: vec![InvoiceTemplateTableDefinition {
            collection_path: String::new(),
            definition: Some(PostTableDefinitionRequest {
                profile_name: profile_name.clone(), table_name: "sales_invoice".into(),
                columns: vec![ColumnDefinition { name: "number".into(), field_type: "text".into(), ..Default::default() }],
                row_display_columns: vec!["number".into()], ..Default::default()
            }),
        }],
        field_bindings: vec![regular_binding("invoice.number", "", "number")],
    }).await.unwrap();
    assert_eq!(applied.template_version_id, template.id);
    let table_id: i64 = sqlx::query_scalar(
        "SELECT definition.id FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id WHERE profile.name = $1 AND definition.table_name = 'sales_invoice'",
    ).bind(&profile_name).fetch_one(&pool).await.unwrap();
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    let inserted = server::tables_data::post_table_data(&pool, PostTableDataRequest {
        profile_name: profile_name.clone(), table_name: "sales_invoice".into(),
        data: std::collections::HashMap::from([("number".into(), prost_types::Value {
            kind: Some(prost_types::value::Kind::StringValue("INV-001".into())),
        })]),
    }, &indexer).await.unwrap();
    let draft = generate_document(&pool, GeneratedDocumentInput {
        profile_name: profile_name.clone(), template_name, expected_template_version_id: template.id,
        source_records: vec![SourceRecord {
            profile_name: profile_name.clone(), table_name: "sales_invoice".into(),
            table_def_id: table_id, record_id: inserted.inserted_id,
        }],
        data: json!({"invoice": {"number": "INV-001"}}), created_by: None,
    }).await.unwrap().snapshot;
    assert_eq!(draft.state, DocumentState::Draft);
    let archived: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM document_archive WHERE document_run_id = $1")
        .bind(draft.document_run_id).fetch_one(&pool).await.unwrap();
    assert_eq!(archived, 0);
    let update = DocumentDataSnapshotInput {
        profile_name: profile_name.clone(), document_run_id: draft.document_run_id,
        expected_version_number: 1, data: json!({"invoice": {"number": "INV-002"}}), changed_by: None,
    };
    let revised = save_snapshot_version(&pool, update.clone()).await.unwrap();
    assert_eq!(revised.version_number, 2);
    assert!(save_snapshot_version(&pool, update).await.is_err());
    let old = get_snapshot_version_for_run(&pool, &profile_name, draft.document_run_id, Some(1)).await.unwrap().unwrap();
    assert_eq!(old.data["invoice"]["number"], "INV-001");
    assert_eq!(old.template_version_id, template.id);
    let finalize = FinalizeDocumentInput {
        profile_name: profile_name.clone(), document_run_id: draft.document_run_id,
        expected_version_number: 1, rendered_output: vec![], renderer_version: String::new(), finalized_by: None,
    };
    assert!(finalize_document(&pool, finalize.clone()).await.is_err());
    let finalize = FinalizeDocumentInput { expected_version_number: 2, ..finalize };
    let (archive_id, _) = finalize_document(&pool, finalize.clone()).await.unwrap();
    assert!(finalize_document(&pool, finalize).await.is_err());
    assert!(save_snapshot_version(&pool, DocumentDataSnapshotInput {
        profile_name: profile_name.clone(), document_run_id: draft.document_run_id,
        expected_version_number: 2, data: json!({"invoice": {"number": "changed"}}), changed_by: None,
    }).await.is_err());
    let archive = get_archived_document(&pool, &profile_name, archive_id).await.unwrap().unwrap();
    assert_eq!(archive.output, b"Invoice INV-002");
    assert_eq!(archive.template_version.id, template.id);
    assert_eq!(archive.snapshot.state, DocumentState::Finalized);
    assert!(sqlx::query("UPDATE document_archive SET output = $1 WHERE id = $2")
        .bind(b"changed".as_slice()).bind(archive_id).execute(&pool).await.is_err());
    assert!(sqlx::query("DELETE FROM document_archive WHERE id = $1")
        .bind(archive_id).execute(&pool).await.is_err());
    assert!(sqlx::query("UPDATE document_template_versions SET source_code = 'changed' WHERE id = $1")
        .bind(template.id).execute(&pool).await.is_err());

    let other_profile = unique_profile_name();
    test_support::enable_profile_modules(&pool, &other_profile, &["documents_typst"]).await;
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: other_profile.clone(), table_name: "notes".into(),
        columns: vec![ColumnDefinition { name: "text".into(), field_type: "text".into(), ..Default::default() }],
        row_display_columns: vec!["text".into()], ..Default::default()
    }).await.unwrap();
    assert!(get_latest_snapshot_for_run(&pool, &other_profile, draft.document_run_id).await.unwrap().is_none());
    assert!(get_archived_document(&pool, &other_profile, archive_id).await.unwrap().is_none());
    use common::proto::komp_ac::tables_data::{GetTableDataCountRequest, GetTableDataRequest};
    let metadata = server::tables_data::get_table_data(&pool, GetTableDataRequest {
        profile_name: profile_name.clone(), table_name: "document_archive".into(), id: archive_id,
    }).await.unwrap();
    assert_eq!(metadata.data["format"], "plain_text");
    for hidden in ["data", "source_records", "template_source", "output", "schema_id"] {
        assert!(!metadata.data.contains_key(hidden));
    }
    assert!(server::tables_data::get_table_data(&pool, GetTableDataRequest {
        profile_name: other_profile.clone(), table_name: "document_archive".into(), id: archive_id,
    }).await.is_err());
    for (profile, table, expected) in [
        (&profile_name, "document_runs", 1), (&profile_name, "document_snapshots", 2),
        (&profile_name, "document_archive", 1), (&other_profile, "document_archive", 0),
    ] {
        assert_eq!(server::tables_data::get_table_data_count(&pool, GetTableDataCountRequest {
            profile_name: profile.clone(), table_name: table.into(),
        }).await.unwrap().count, expected);
    }
    let indexed: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM search_index_outbox WHERE profile_name = $1 AND table_name IN ('document_runs', 'document_snapshots', 'document_archive')")
        .bind(&profile_name).fetch_one(&pool).await.unwrap();
    assert_eq!(indexed, 4);
    let typst = register_document_template_version(&pool, template_input("#let invoice = 1", "typst 0.13.1")).await.unwrap();
    assert_eq!(typst.format, DocumentFormat::Typst);
    assert!(apply_invoice_template_table(&pool, ApplyInvoiceTemplateTableRequest {
        profile_name, template_name: typst.template_name, template_version_id: typst.id,
        tables: vec![], field_bindings: vec![],
    }).await.is_err());
}

#[tokio::test]
async fn both_formats_copy_template_configuration_and_shared_sources_without_history() {
    use common::proto::komp_ac::table_definition::{
        CopyProfileRequest, ExportProfileBlueprintRequest, ImportProfileBlueprintRequest,
        PlanProfileBlueprintImportRequest, SetModuleConfigurationRequest, ModuleScope, module_scope,
        table_definition_server::TableDefinition,
    };
    use server::table_definition::{copy_profile, export_profile_blueprint, import_profile_blueprint, plan_profile_blueprint_import};

    let pool = setup_isolated_db().await;
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&pool).await.unwrap();
    let shared_table = format!("doc_c_{}", uuid::Uuid::new_v4().simple());
    post_table_definition(&pool, PostTableDefinitionRequest {
        global: true, table_name: shared_table.clone(),
        columns: vec![ColumnDefinition { name: "Company Name".into(), field_type: "text".into(), ..Default::default() }],
        row_display_columns: vec!["Company Name".into()], ..Default::default()
    }).await.unwrap();
    let shared = insert_source_row(&pool, "global", &shared_table, &[("Company Name", "Shared customer")]).await;
    let template_name = format!("doc_template_{}", uuid::Uuid::new_v4().simple());
    for format in [DocumentFormat::Typst, DocumentFormat::PlainText] {
        let profile = unique_profile_name();
        test_support::enable_profile_modules(&pool, &profile, &[format.module_id()]).await;
        let template = register_document_template_version(&pool, DocumentTemplateVersionInput {
            template_name: template_name.clone(), input_table_name: "invoices".into(), format,
            source_code: match format {
                DocumentFormat::Typst => "#let komp_ac_fields = (\"invoice.number\", \"buyer.name\")".into(),
                DocumentFormat::PlainText => "{{invoice.number}} / {{buyer.name}}".into(),
            },
            renderer_version: match format {
                DocumentFormat::Typst => "typst 0.13.1".into(),
                DocumentFormat::PlainText => server::modules::documents_text::template::VERSION.into(),
            }, created_by: None,
        }).await.unwrap();
        let mut buyer = regular_binding("buyer.name", "", "Buyer");
        buyer.source_table_name = shared_table.clone();
        buyer.source_column_name = "Company Name".into();
        apply_invoice_template_table(&pool, ApplyInvoiceTemplateTableRequest {
            profile_name: profile.clone(), template_name: template_name.clone(), template_version_id: template.id,
            tables: vec![InvoiceTemplateTableDefinition {
                collection_path: String::new(), definition: Some(PostTableDefinitionRequest {
                    profile_name: profile.clone(), table_name: "invoices".into(),
                    columns: vec![
                        ColumnDefinition { name: "Invoice No".into(), field_type: "text".into(), ..Default::default() },
                        ColumnDefinition { name: "Buyer".into(), field_type: format!("link({shared_table})"), ..Default::default() },
                    ], row_display_columns: vec!["Invoice No".into()], ..Default::default()
                }),
            }],
            field_bindings: vec![regular_binding("invoice.number", "", "Invoice No"), buyer],
        }).await.unwrap();
        let bindings = server::documents::list_document_template_field_bindings(&pool, &profile, template.id).await.unwrap();
        assert_eq!(bindings[0].column_name, "Invoice No");
        assert_eq!(bindings[1].source_profile_name, "global");
        assert_eq!(bindings[1].source_column_name, "Company Name");
        let invoice = insert_source_row(&pool, &profile, "invoices", &[("Invoice No", "D-001"), ("Buyer", &shared.record_id.to_string())]).await;
        let generated = generate_document(&pool, GeneratedDocumentInput {
            profile_name: profile.clone(), template_name: template_name.clone(), expected_template_version_id: template.id,
            source_records: vec![invoice, shared.clone()],
            data: json!({"invoice": {"number": "D-001"}, "buyer": {"name": "Shared customer"}}), created_by: None,
        }).await.unwrap();
        let finalize = FinalizeDocumentInput {
            profile_name: profile.clone(), document_run_id: generated.snapshot.document_run_id, expected_version_number: 1,
            rendered_output: if format == DocumentFormat::Typst { b"%PDF-1.7\nfixture".to_vec() } else { vec![] },
            renderer_version: if format == DocumentFormat::Typst { template.renderer_version.clone() } else { String::new() },
            finalized_by: None,
        };
        if format == DocumentFormat::Typst {
            assert!(finalize_document(&pool, FinalizeDocumentInput { renderer_version: "wrong compiler".into(), ..finalize.clone() }).await.is_err());
        }
        let (archive_id, _) = finalize_document(&pool, finalize).await.unwrap();
        post_table_definition(&pool, PostTableDefinitionRequest {
            profile_name: profile.clone(), table_name: "archive_references".into(),
            columns: vec![ColumnDefinition {
                name: "Final document".into(), field_type: "link(document_archive)".into(), ..Default::default()
            }], row_display_columns: vec!["Final document".into()], ..Default::default()
        }).await.unwrap();
        let reference = insert_source_row(&pool, &profile, "archive_references", &[("Final document", &archive_id.to_string())]).await;
        let reference = server::tables_data::get_table_data(&pool, common::proto::komp_ac::tables_data::GetTableDataRequest {
            profile_name: profile.clone(), table_name: "archive_references".into(), id: reference.record_id,
        }).await.unwrap();
        assert_eq!(reference.resolved_links["Final document"].saved.as_ref().unwrap().version, 1);
        let copied = unique_profile_name();
        copy_profile(&pool, CopyProfileRequest {
            source_profile_name: profile.clone(), target_profile_name: copied.clone(), table_names: vec![],
        }).await.unwrap();
        let exported = export_profile_blueprint(&pool, ExportProfileBlueprintRequest {
            profile_name: profile.clone(), table_names: vec![],
        }).await.unwrap();
        assert_eq!(exported.templates, 1);
        let contract: serde_json::Value = serde_json::from_str(&exported.blueprint_json).unwrap();
        assert_eq!(contract["modules"], json!([format.module_id()]));
        let imported = unique_profile_name();
        let plan = plan_profile_blueprint_import(&pool, PlanProfileBlueprintImportRequest {
            target_profile_name: imported.clone(), blueprint_json: exported.blueprint_json.clone(),
        }).await.unwrap();
        assert!(plan.can_import, "{:?}", plan.actions);
        let result = import_profile_blueprint(&pool, ImportProfileBlueprintRequest {
            target_profile_name: imported.clone(), blueprint_json: exported.blueprint_json,
            expected_plan_sha256: plan.plan_sha256,
        }, actor).await.unwrap();
        assert_eq!(result.templates_reused, 1);
        for target in [copied, imported] {
            let enabled = list_enabled_document_templates(&pool, &target).await.unwrap();
            assert_eq!(enabled.len(), 1);
            assert_eq!(enabled[0].id, template.id);
            assert_eq!(enabled[0].format, format);
            let bindings = server::documents::list_document_template_field_bindings(&pool, &target, template.id).await.unwrap();
            assert_eq!(bindings[1].source_table_definition_id, Some(shared.table_def_id));
            assert_eq!(bindings[1].source_profile_name, "global");
            assert!(server::documents::list_documents(&pool, &target, None, None, None, 10).await.unwrap().is_empty());
            assert!(get_archived_document(&pool, &target, archive_id).await.unwrap().is_none());
            let linked_profile: String = sqlx::query_scalar(
                "SELECT target_profile.name FROM table_definition_links link
                 JOIN table_definitions source ON source.id = link.source_table_id
                 JOIN schemas source_profile ON source_profile.id = source.schema_id
                 JOIN table_definitions target ON target.id = link.linked_table_id
                 JOIN schemas target_profile ON target_profile.id = target.schema_id
                 WHERE source_profile.name = $1 AND source.table_name = 'archive_references'",
            ).bind(&target).fetch_one(&pool).await.unwrap();
            assert_eq!(linked_profile, target);
            let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
            assert!(server::tables_data::post_table_data(&pool, common::proto::komp_ac::tables_data::PostTableDataRequest {
                profile_name: target.clone(), table_name: "archive_references".into(),
                data: std::collections::HashMap::from([("Final document".into(), prost_types::Value {
                    kind: Some(prost_types::value::Kind::StringValue(archive_id.to_string())),
                })]),
            }, &indexer).await.is_err());
            let service = server::table_definition::grpc::TableDefinitionService::new(pool.clone());
            let error = service.set_module_configuration(test_support::superadmin_request(SetModuleConfigurationRequest {
                data_access_updates: Vec::new(),
                accounting_currency: String::new(),
                scope: Some(ModuleScope { target: Some(module_scope::Target::ProfileName(target)) }), enabled_modules: vec![],
            })).await.unwrap_err();
            assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        }
    }
}

#[tokio::test]
async fn shared_documents_isolate_profiles_using_the_same_template() {
    use common::proto::komp_ac::table_definition::{
        DeleteProfileRequest, ModuleScope, SetModuleConfigurationRequest, module_scope,
        table_definition_server::TableDefinition,
    };
    use common::proto::komp_ac::tables_data::GetTableDataRequest;
    use server::documents::{list_documents, list_document_template_field_bindings, render_text_document};

    let pool = setup_isolated_db().await;
    server::db::migrate(pool.pool()).await.unwrap();
    let versions_before: Vec<i64> = sqlx::query_scalar("SELECT version FROM public._sqlx_migrations_documents ORDER BY version")
        .fetch_all(&pool).await.unwrap();
    let profiles = [unique_profile_name(), unique_profile_name()];
    for profile in &profiles {
        test_support::enable_profile_modules(&pool, profile, &["documents_text"]).await;
    }
    let template = register_document_template_version(&pool, DocumentTemplateVersionInput {
        template_name: format!("shared_{}", uuid::Uuid::new_v4().simple()),
        input_table_name: "invoices".into(), format: DocumentFormat::PlainText,
        source_code: "Invoice {{invoice.number}}".into(),
        renderer_version: server::modules::documents_text::template::VERSION.into(), created_by: None,
    }).await.unwrap();
    let mut drafts = Vec::new();
    for (index, profile) in profiles.iter().enumerate() {
        let alias = format!("Number {}", index + 1);
        apply_invoice_template_table(&pool, ApplyInvoiceTemplateTableRequest {
            profile_name: profile.clone(), template_name: template.template_name.clone(), template_version_id: template.id,
            tables: vec![InvoiceTemplateTableDefinition {
                collection_path: String::new(), definition: Some(PostTableDefinitionRequest {
                    profile_name: profile.clone(), table_name: "invoices".into(),
                    columns: vec![ColumnDefinition { name: alias.clone(), field_type: "TEXT".into(), ..Default::default() }],
                    row_display_columns: vec![alias.clone()], ..Default::default()
                }),
            }],
            field_bindings: vec![regular_binding("invoice.number", "", &alias)],
        }).await.unwrap();
        let source = insert_source_row(&pool, profile, "invoices", &[(&alias, "123")]).await;
        drafts.push(generate_document(&pool, GeneratedDocumentInput {
            profile_name: profile.clone(), template_name: template.template_name.clone(),
            expected_template_version_id: template.id, source_records: vec![source],
            data: json!({"invoice": {"number": index + 1}}), created_by: None,
        }).await.unwrap().snapshot);
    }
    assert_ne!(drafts[0].document_run_id, drafts[1].document_run_id);
    for (index, profile) in profiles.iter().enumerate() {
        let other = &drafts[1 - index];
        let own = &drafts[index];
        let bindings = list_document_template_field_bindings(&pool, profile, template.id).await.unwrap();
        assert_eq!(bindings.len(), 1);
        assert_eq!(bindings[0].column_name, format!("Number {}", index + 1));
        assert_eq!(list_enabled_document_templates(&pool, profile).await.unwrap().len(), 1);
        let listed = list_documents(&pool, profile, Some(&template.template_name), None, None, 10).await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].document_run_id, own.document_run_id);
        assert!(get_latest_snapshot_for_run(&pool, profile, other.document_run_id).await.unwrap().is_none());
        assert!(get_snapshot_version_for_run(&pool, profile, other.document_run_id, Some(1)).await.unwrap().is_none());
        assert!(render_text_document(&pool, profile, other.document_run_id, 1).await.is_err());
        assert!(save_snapshot_version(&pool, DocumentDataSnapshotInput {
            profile_name: profile.clone(), document_run_id: other.document_run_id, expected_version_number: 1,
            data: json!({"invoice": {"number": "intrusion"}}), changed_by: None,
        }).await.is_err());
        assert!(finalize_document(&pool, FinalizeDocumentInput {
            profile_name: profile.clone(), document_run_id: other.document_run_id, expected_version_number: 1,
            rendered_output: vec![], renderer_version: String::new(), finalized_by: None,
        }).await.is_err());
        let mut metadata_ids = vec![
            ("document_runs", own.document_run_id, other.document_run_id),
            ("document_snapshots", own.id, other.id),
        ];
        for table in ["enabled_document_templates", "document_template_bindings"] {
            let (own_id, other_id): (i64, i64) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT own.id, other.id FROM {table} own CROSS JOIN {table} other WHERE own.schema_id = $1 AND other.schema_id = $2"
            ))).bind(own.schema_id).bind(other.schema_id).fetch_one(&pool).await.unwrap();
            assert_ne!(own_id, other_id);
            metadata_ids.push((table, own_id, other_id));
        }
        for (table, own_id, other_id) in metadata_ids {
            let metadata = server::tables_data::get_table_data(&pool, GetTableDataRequest {
                profile_name: profile.clone(), table_name: table.into(), id: own_id,
            }).await.unwrap();
            assert!(!metadata.data.contains_key("schema_id"));
            assert!(!metadata.data.contains_key("data"));
            assert!(server::tables_data::get_table_data(&pool, GetTableDataRequest {
                profile_name: profile.clone(), table_name: table.into(), id: other_id,
            }).await.is_err());
            let owners: Vec<String> = sqlx::query_scalar(
                "SELECT profile_name FROM search_index_outbox WHERE table_name = $1 AND row_id = $2",
            ).bind(table).bind(own_id).fetch_all(&pool).await.unwrap();
            assert_eq!(owners, [profile.clone()]);
        }
        let no_local_storage: bool = sqlx::query_scalar(
            "SELECT to_regclass(format('%I.document_runs', $1::TEXT)) IS NULL
                AND to_regclass(format('%I.enabled_document_templates', $1::TEXT)) IS NULL",
        ).bind(profile).fetch_one(&pool).await.unwrap();
        assert!(no_local_storage);
    }
    let first = &drafts[0];
    let update = DocumentDataSnapshotInput {
        profile_name: profiles[0].clone(), document_run_id: first.document_run_id, expected_version_number: 1,
        data: json!({"invoice": {"number": "revised"}}), changed_by: None,
    };
    let (left, right) = tokio::join!(save_snapshot_version(&pool, update.clone()), save_snapshot_version(&pool, update));
    assert_ne!(left.is_ok(), right.is_ok());
    assert_eq!(get_latest_snapshot_for_run(&pool, &profiles[0], first.document_run_id).await.unwrap().unwrap().version_number, 2);
    assert_eq!(get_latest_snapshot_for_run(&pool, &profiles[1], drafts[1].document_run_id).await.unwrap().unwrap().version_number, 1);
    let error = sqlx::query(
        "INSERT INTO document_snapshots (schema_id, document_run_id, template_version_id, source_records, data, data_sha256, change_kind, version_number)
         SELECT $1, document_run_id, template_version_id, source_records, data, data_sha256, change_kind, 99
         FROM document_snapshots WHERE id = $2",
    ).bind(drafts[1].schema_id).bind(first.id).execute(&pool).await.unwrap_err();
    assert_eq!(error.as_database_error().unwrap().code().as_deref(), Some("23503"));
    let (archive, _) = finalize_document(&pool, FinalizeDocumentInput {
        profile_name: profiles[0].clone(), document_run_id: first.document_run_id, expected_version_number: 2,
        rendered_output: vec![], renderer_version: String::new(), finalized_by: None,
    }).await.unwrap();
    assert!(get_archived_document(&pool, &profiles[1], archive).await.unwrap().is_none());
    let error = sqlx::query("UPDATE document_runs SET archive_id = $1 WHERE id = $2")
        .bind(archive).bind(drafts[1].document_run_id).execute(&pool).await.unwrap_err();
    assert_eq!(error.as_database_error().unwrap().code().as_deref(), Some("23503"));

    let empty = unique_profile_name();
    sqlx::query("INSERT INTO schemas (name) VALUES ($1)").bind(&empty).execute(&pool).await.unwrap();
    test_support::enable_profile_modules(&pool, &empty, &["documents_text"]).await;
    let service = server::table_definition::grpc::TableDefinitionService::new(pool.clone());
    service.set_module_configuration(test_support::superadmin_request(SetModuleConfigurationRequest {
        data_access_updates: Vec::new(),
        accounting_currency: String::new(),
        scope: Some(ModuleScope { target: Some(module_scope::Target::ProfileName(empty.clone())) }),
        enabled_modules: vec![],
    })).await.unwrap();
    test_support::enable_profile_modules(&pool, &empty, &["documents_text"]).await;
    server::table_definition::delete_profile(&pool, DeleteProfileRequest { profile_name: empty }).await.unwrap();
    assert!(server::table_definition::delete_profile(&pool, DeleteProfileRequest { profile_name: profiles[0].clone() }).await.is_err());
    assert!(get_archived_document(&pool, &profiles[0], archive).await.unwrap().is_some());
    server::db::migrate(pool.pool()).await.unwrap();
    let versions_after: Vec<i64> = sqlx::query_scalar("SELECT version FROM public._sqlx_migrations_documents ORDER BY version")
        .fetch_all(&pool).await.unwrap();
    assert_eq!(versions_after, versions_before);
}

async fn insert_source_row(
    pool: &server::db::DatabaseContext,
    profile: &str,
    table: &str,
    values: &[(&str, &str)],
) -> common::proto::komp_ac::document_data::SourceRecord {
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    let inserted = server::tables_data::post_table_data(pool, common::proto::komp_ac::tables_data::PostTableDataRequest {
        profile_name: profile.into(), table_name: table.into(),
        data: values.iter().map(|(name, value)| ((*name).into(), prost_types::Value {
            kind: Some(prost_types::value::Kind::StringValue((*value).into())),
        })).collect(),
    }, &indexer).await.unwrap();
    let table_def_id = sqlx::query_scalar(
        "SELECT definition.id FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id WHERE profile.name = $1 AND definition.table_name = $2",
    ).bind(profile).bind(table).fetch_one(pool).await.unwrap();
    common::proto::komp_ac::document_data::SourceRecord {
        profile_name: profile.into(), table_name: table.into(), table_def_id, record_id: inserted.inserted_id,
    }
}

#[tokio::test]
async fn admin_applies_typed_template_tables_and_order_independent_accounting_bindings() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();
    crate::test_support::enable_profile_modules(&pool, &profile_name, &["accounting", "exchange_rates", "documents_typst"]).await;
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
    let template = register_document_template_version(
        &pool,
        DocumentTemplateVersionInput {
            format: DocumentFormat::Typst,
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
            renderer_version: "typst 0.13.1".to_string(),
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
                                generated_name: "name".to_string(),
                                alias: "5".to_string(),
                            },
                            GeneratedColumnAlias {
                                generated_name: "tax_point_date".to_string(),
                                alias: "Tax date".to_string(),
                            },
                            GeneratedColumnAlias {
                                generated_name: "account".to_string(),
                                alias: "Posting account".to_string(),
                            },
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
                    "account",
                ),
                accounting_binding(
                    "footer.credit",
                    "credit",
                ),
                regular_binding("items[].quantity", "items[]", "quantity"),
                regular_binding("header.number", "", "invoice_number"),
                accounting_binding(
                    "summary.debit",
                    "debit",
                ),
                accounting_binding(
                    "description",
                    "name",
                ),
                accounting_binding(
                    "dates.tax_point",
                    "tax_point_date",
                ),
            ],
        },
    )
    .await
    .unwrap();
    assert_eq!(response.template_version_id, template.id);
    assert_eq!(response.tables.len(), 2);

    let visible = list_enabled_document_templates(&pool, &profile_name)
        .await
        .unwrap();
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0].template_name, template_name);
    assert_eq!(visible[0].id, template.id);

    let binding_table = "document_template_bindings";
    let bindings = sqlx::query_as::<_, (String, String, String, Option<String>)>(
        sqlx::AssertSqlSafe(format!(r#"SELECT binding.field_path, definition.table_name,
                  column_mapping.display_name, binding.module_role
           FROM {binding_table} binding
           JOIN table_definitions definition ON definition.id = binding.table_definition_id
           JOIN table_definition_columns column_mapping
             ON column_mapping.id = binding.column_definition_id
           JOIN schemas profile ON profile.id = binding.schema_id
           WHERE profile.name = $1 AND binding.template_version_id = $2
           ORDER BY binding.ordinal"#)),
    )
    .bind(&profile_name)
    .bind(template.id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(bindings.len(), 7);
    assert_eq!(bindings[0], ("posting.account".into(), "sales_invoice".into(), "Posting account".into(), Some("accounting:account".into())));
    assert_eq!(bindings[1], ("footer.credit".into(), "sales_invoice".into(), "credit_total".into(), Some("accounting:credit".into())));
    assert_eq!(bindings[2], ("items[].quantity".into(), "sales_invoice_items".into(), "quantity".into(), None));
    assert_eq!(bindings[4], ("summary.debit".into(), "sales_invoice".into(), "debit_total".into(), Some("accounting:debit".into())));
    assert_eq!(bindings[5], ("description".into(), "sales_invoice".into(), "5".into(), Some("accounting:name".into())));
    assert_eq!(bindings[6], ("dates.tax_point".into(), "sales_invoice".into(), "Tax date".into(), Some("accounting:tax_point_date".into())));

    let types = sqlx::query_as::<_, (String, String)>(
        sqlx::AssertSqlSafe(format!(r#"SELECT binding.field_path, column_mapping.field_type
           FROM {binding_table} binding
           JOIN table_definition_columns column_mapping
             ON column_mapping.id = binding.column_definition_id
           WHERE binding.template_version_id = $1
           ORDER BY binding.field_path"#)),
    )
    .bind(template.id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert!(types.contains(&("items[].quantity".to_string(), "int".to_string())));
    assert!(types.contains(&("dates.tax_point".to_string(), "date".to_string())));
    assert!(types.contains(&("summary.debit".to_string(), "money".to_string())));

    let (table_id, row_revision): (i64, i64) = sqlx::query_as(
        "SELECT definition.id, definition.row_revision FROM table_definitions definition
         JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = $1 AND definition.table_name = 'sales_invoice'",
    ).bind(&profile_name).fetch_one(&pool).await.unwrap();
    let roles: (String, String, String, String, String) = sqlx::query_as(
        "SELECT name_physical_column, tax_point_date_physical_column, account_physical_column,
                debit_physical_column, credit_physical_column
         FROM table_accounting_definitions WHERE table_definition_id = $1",
    ).bind(table_id).fetch_one(&pool).await.unwrap();
    let binding_sql = "SELECT binding.field_path, binding.column_definition_id, column_mapping.physical_name, binding.module_role
                       FROM document_template_bindings binding
                       JOIN table_definition_columns column_mapping ON column_mapping.id = binding.column_definition_id
                       WHERE binding.table_definition_id = $1 AND binding.template_version_id = $2
                       ORDER BY binding.ordinal";
    let identities: Vec<(String, i64, String, Option<String>)> = sqlx::query_as(binding_sql)
        .bind(table_id).bind(template.id).fetch_all(&pool).await.unwrap();
    for (path, role, physical) in [
        ("description", "name", &roles.0),
        ("dates.tax_point", "tax_point_date", &roles.1),
        ("posting.account", "account", &roles.2),
        ("summary.debit", "debit", &roles.3),
        ("footer.credit", "credit", &roles.4),
    ] {
        let binding = identities.iter().find(|binding| binding.0 == path).unwrap();
        assert_eq!(&binding.2, physical);
        assert_eq!(binding.3.as_deref(), Some(format!("accounting:{role}").as_str()));
    }

    let columns: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY ordinal DESC",
    ).bind(table_id).fetch_all(&pool).await.unwrap();
    server::table_definition::set_column_presentation(&pool,
        common::proto::komp_ac::table_definition::SetColumnPresentationRequest {
            profile_name: profile_name.clone(), table_name: "sales_invoice".into(),
            expected_row_version: row_revision,
            columns: columns.iter().map(|id| common::proto::komp_ac::table_definition::ColumnPresentation {
                column_id: *id, alias: format!("Renamed {id}"),
            }).collect(),
        },
    ).await.unwrap();
    let after: Vec<(String, i64, String, Option<String>)> = sqlx::query_as(binding_sql)
        .bind(table_id).bind(template.id).fetch_all(&pool).await.unwrap();
    assert_eq!(after, identities);
    let visible = server::documents::list_document_template_field_bindings(&pool, &profile_name, template.id).await.unwrap();
    for (path, column_id, _, _) in &identities {
        let binding = visible.iter().find(|binding| &binding.field_path == path).unwrap();
        assert_eq!(binding.column_name, format!("Renamed {column_id}"));
    }

    let exported = server::table_definition::export_profile_blueprint(&pool,
        common::proto::komp_ac::table_definition::ExportProfileBlueprintRequest {
            profile_name: profile_name.clone(), ..Default::default()
        },
    ).await.unwrap();
    let plan = server::table_definition::plan_profile_blueprint_import(&pool,
        common::proto::komp_ac::table_definition::PlanProfileBlueprintImportRequest {
            target_profile_name: unique_profile_name(), blueprint_json: exported.blueprint_json,
        },
    ).await.unwrap();
    assert!(plan.can_import, "{:?}", plan.actions);
}

fn regular_binding(path: &str, scope: &str, column: &str) -> InvoiceTemplateFieldBinding {
    InvoiceTemplateFieldBinding {
        field_path: path.to_string(),
        collection_path: scope.to_string(),
        column_name: column.to_string(),
        module_role: None,
        source_table_name: String::new(),
        source_column_name: String::new(),
    }
}

fn accounting_binding(
    path: &str,
    role: &str,
) -> InvoiceTemplateFieldBinding {
    InvoiceTemplateFieldBinding {
        field_path: path.to_string(),
        collection_path: String::new(),
        column_name: String::new(),
        module_role: Some(common::proto::komp_ac::table_definition::ModuleColumnRole { module_id: "accounting".into(), name: role.into() }),
        source_table_name: String::new(),
        source_column_name: String::new(),
    }
}

fn template_input(source_code: &str, compiler: &str) -> DocumentTemplateVersionInput {
    DocumentTemplateVersionInput {
        format: DocumentFormat::Typst,
        template_name: "invoice.typ".to_string(),
        input_table_name: "sales_invoice".to_string(),
        source_code: format!(
            "#let komp_ac_fields = (\"invoice.number\",)\n{source_code}"
        ),
        renderer_version: compiler.to_string(),
        created_by: None,
    }
}
