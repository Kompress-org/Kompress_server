use super::*;
use common::cell_input::value_writes;
use common::proto::kompress::companies::{companies_server::Companies, *};
use server::modules::companies::grpc::CompaniesService;
use tokio_util::sync::CancellationToken;

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn company_sources_follow_modules_enabled_later_and_manual_scope_is_separate(pool: PgPool) {
    let (db, actor) = setup(&pool).await;
    // The test database also serves as the data database for SK and CZ registry lookups.
    let sk_sql = include_str!("../../migrations/data/20261110114837_companies_sk.sql").replacen(
        "CREATE FUNCTION company_search_fold",
        "CREATE OR REPLACE FUNCTION company_search_fold",
        1,
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(sk_sql))
        .execute(&pool)
        .await
        .unwrap();
    sqlx::raw_sql(include_str!(
        "../../migrations/data/20261110181956_companies_cz.sql"
    ))
    .execute(&pool)
    .await
    .unwrap();
    sqlx::raw_sql(
        "INSERT INTO sk_sync (feed, full_export_on) VALUES ('rpo', DATE '2026-10-31');
         INSERT INTO cz_sync (feed, applied_through) VALUES ('file', DATE '2026-10-31');",
    )
    .execute(&pool)
    .await
    .unwrap();
    server::table_definition::post_table_definition(
        &db,
        td::PostTableDefinitionRequest {
            profile_name: "directories".into(),
            table_name: "notes".into(),
            columns: vec![td::ColumnDefinition {
                name: "Note".into(),
                field_type: "text".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    ).await.unwrap();
    set_modules(&db, actor, "directories", &["companies"])
        .await.unwrap();
    let (indexer, _receiver) = tokio::sync::mpsc::channel(16);
    let disabled_service = CompaniesService::new(db.clone(), pool.clone(), indexer.clone(), CancellationToken::new()).unwrap();
    assert_eq!(disabled_service.list_company_sources(request(actor, ListCompanySourcesRequest {
        profile_name: "directories".into(),
    })).await.unwrap_err().code(), Code::FailedPrecondition);
    set_modules(&db, actor, "directories", &["company_directory"])
        .await
        .unwrap();
    let service = CompaniesService::new(db.clone(), pool.clone(), indexer.clone(), CancellationToken::new()).unwrap();
    let list = || ListCompanySourcesRequest { profile_name: "directories".into() };
    assert_eq!(
        service.list_company_sources(request(actor, list())).await.unwrap().into_inner().directories,
        vec![CompanyDirectory::Manual as i32]
    );
    assert_eq!(
        service.list_company_sources(Request::new(list())).await.unwrap_err().code(),
        Code::Unauthenticated
    );
    set_modules(&db, actor, "directories", &["company_directory", "companies"])
        .await
        .unwrap();
    assert_eq!(
        service.list_company_sources(request(actor, list())).await.unwrap().into_inner().directories,
        vec![CompanyDirectory::International as i32, CompanyDirectory::Manual as i32]
    );
    let search = |directory: CompanyDirectory| SearchCompaniesRequest {
        profile_name: "directories".into(),
        query: "Shared".into(),
        registry_lookup: RegistryLookup::SavedOnly.into(),
        directory: directory.into(),
    };
    assert_eq!(
        service.search_companies(request(actor, search(CompanyDirectory::Sk))).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        service.search_companies(request(actor, search(CompanyDirectory::Cz))).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    set_modules(&db, actor, "directories", &["company_directory", "companies", "companies_sk"])
        .await.unwrap();
    assert_eq!(
        service.list_company_sources(request(actor, list())).await.unwrap().into_inner().directories,
        vec![CompanyDirectory::Sk as i32, CompanyDirectory::International as i32, CompanyDirectory::Manual as i32]
    );
    set_modules(&db, actor, "directories", &["company_directory", "companies", "companies_sk", "companies_cz"])
        .await
        .unwrap();
    assert_eq!(
        service.list_company_sources(request(actor, list())).await.unwrap().into_inner().directories,
        vec![CompanyDirectory::Sk as i32, CompanyDirectory::Cz as i32, CompanyDirectory::International as i32, CompanyDirectory::Manual as i32]
    );
    for country in ["CZ", "DE"] {
        server::tables_data::post_table_data(
            &db,
            data::PostTableDataRequest {
                profile_name: "directories".into(),
                table_name: "company_directory".into(),
                data: value_writes([
                    ("name".into(), text("Shared name")),
                    ("country_code".into(), text(country)),
                    ("source".into(), crate::test_support::integer_cell(CompanySource::Gleif as i64)),
                    ("source_id".into(), text("spoofed")),
                ]),
            },
            &indexer,
        )
        .await
        .unwrap();
    }
    sqlx::query("UPDATE company_directory SET registration_number = NULL, address = NULL, street = NULL,
            postal_code = NULL, city = NULL, vat_id = NULL, tax_id = NULL, legal_form = NULL, status = NULL,
            headquarters_address = NULL, registration_authority = NULL")
        .execute(&pool).await.unwrap();
    let found = service.search_companies(request(actor, search(CompanyDirectory::Manual)))
        .await.unwrap().into_inner();
    assert_eq!(found.suggestions.len(), 2);
    for row in found.suggestions {
        let details = row.details.as_ref().unwrap();
        assert!(details.address.is_empty());
        assert!(details.registration_number.is_empty());
        assert_eq!(details.status, CompanyStatus::default() as i32);
        assert_eq!(row.key.as_ref().unwrap().source, CompanySource::Manual as i32);
        let selection = service.select_company(request(actor, SelectCompanyRequest {
            profile_name: "directories".into(), directory: CompanyDirectory::Manual.into(),
            key: row.key.clone(), preview: row.details,
        })).await.unwrap().into_inner();
        assert_eq!(selection.id.to_string(), row.key.unwrap().id);
    }
    for directory in [CompanyDirectory::Sk, CompanyDirectory::Cz, CompanyDirectory::International] {
        assert!(service.search_companies(request(actor, search(directory)))
            .await.unwrap().into_inner().suggestions.is_empty());
    }
    let rows = TablesDataService { db_pool: db.clone(), indexer_tx: indexer.clone() };
    let writer = support::data_writer(&pool, &["directories"]).await;
    let manual_id: i64 = sqlx::query_scalar("SELECT id FROM company_directory WHERE source = $1 ORDER BY id LIMIT 1")
        .bind(CompanySource::Manual as i32).fetch_one(&pool).await.unwrap();
    let manual_revision: i64 = sqlx::query_scalar("SELECT row_revision FROM company_directory WHERE id = $1")
        .bind(manual_id).fetch_one(&pool).await.unwrap();
    let update = |data| data::PutTableDataRequest {
        profile_name: "directories".into(), table_name: "company_directory".into(),
        id: manual_id, expected_revision: manual_revision, data: value_writes(data),
    };
    assert_eq!(rows.put_table_data(request(writer, update(HashMap::from([
        ("source".into(), crate::test_support::integer_cell(CompanySource::Gleif as i64)),
    ])))).await.unwrap_err().code(), Code::PermissionDenied);
    assert_eq!(rows.put_table_data(request(writer, update(HashMap::from([
        ("source_id".into(), text("changed")),
    ])))).await.unwrap_err().code(), Code::PermissionDenied);
    for (column, value) in [("name", ""), ("name", "bad\nname"), ("country_code", "sk")] {
        assert_eq!(rows.put_table_data(request(writer, update(HashMap::from([
            (column.into(), text(value)),
        ])))).await.unwrap_err().code(), Code::InvalidArgument);
    }
    let updated = rows.put_table_data(request(writer, update(HashMap::from([
        ("address".into(), text("Updated manual address")),
        ("source".into(), crate::test_support::integer_cell(CompanySource::Manual as i64)),
        ("source_id".into(), text("")),
    ])))).await.unwrap().into_inner();
    rows.delete_table_data(request(writer, data::DeleteTableDataRequest {
        profile_name: "directories".into(), table_name: "company_directory".into(),
        record_id: manual_id, expected_revision: updated.record_revision,
    })).await.unwrap();
    assert_eq!(service.search_companies(request(actor, search(CompanyDirectory::Manual)))
        .await.unwrap().into_inner().suggestions.len(), 1);
    set_modules(&db, actor, "directories", &["company_directory", "companies_sk", "companies_cz"])
        .await.unwrap();
    assert_eq!(
        service.list_company_sources(request(actor, list())).await.unwrap().into_inner().directories,
        vec![CompanyDirectory::Sk as i32, CompanyDirectory::Cz as i32, CompanyDirectory::Manual as i32]
    );
    assert_eq!(service.search_companies(request(actor, search(CompanyDirectory::International)))
        .await.unwrap_err().code(), Code::FailedPrecondition);
    set_modules(&db, actor, "directories", &["company_directory", "companies_cz"])
        .await.unwrap();
    assert_eq!(
        service.list_company_sources(request(actor, list())).await.unwrap().into_inner().directories,
        vec![CompanyDirectory::Cz as i32, CompanyDirectory::Manual as i32]
    );
    assert_eq!(service.search_companies(request(actor, search(CompanyDirectory::Sk)))
        .await.unwrap_err().code(), Code::FailedPrecondition);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn companies_verify_manual_sources_isolate_profiles_and_reuse_directory_rows(
    pool: PgPool,
) {
    let (db, actor) = setup(&pool).await;
    for profile in ["first", "second"] {
        set_modules(&db, actor, profile, &["company_directory"])
            .await
            .unwrap();
    }
    let (indexer, _receiver) = tokio::sync::mpsc::channel(16);
    let id = server::tables_data::post_table_data(
        &db,
        data::PostTableDataRequest {
            profile_name: "first".into(),
            table_name: "company_directory".into(),
            data: value_writes([
                ("name".into(), text("Manual company")),
                ("registration_number".into(), text("00123456")),
                ("country_code".into(), text("SK")),
                ("address".into(), text("Original address")),
            ]),
        },
        &indexer,
    )
    .await
    .unwrap()
    .inserted_id;
    let service = CompaniesService::new(db.clone(), pool.clone(), indexer.clone(), CancellationToken::new()).unwrap();
    let search = |profile: &str| SearchCompaniesRequest {
        profile_name: profile.into(),
        query: "Manual".into(),
        registry_lookup: RegistryLookup::SavedOnly.into(),
        directory: CompanyDirectory::Manual.into(),
    };
    assert_eq!(
        service
            .search_companies(Request::new(search("first")))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    let found = service
        .search_companies(request(actor, search("first")))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(found.suggestions.len(), 1);
    assert!(
        service
            .search_companies(request(actor, search("second")))
            .await
            .unwrap()
            .into_inner()
            .suggestions
            .is_empty()
    );
    let suggestion = found.suggestions[0].clone();
    assert_eq!(suggestion.key.as_ref().unwrap().id, id.to_string());
    let mut selection = SelectCompanyRequest {
        directory: CompanyDirectory::Manual.into(),
        profile_name: "first".into(),
        key: suggestion.key,
        preview: suggestion.details,
    };
    selection.preview.as_mut().unwrap().name = "Untrusted client value".into();
    let changed = service
        .select_company(request(actor, selection.clone()))
        .await
        .unwrap()
        .into_inner();
    assert!(changed.preview_changed);
    assert_eq!(changed.id, 0);
    assert_eq!(changed.details.as_ref().unwrap().name, "Manual company");
    selection.preview = changed.details;
    let first = service
        .select_company(request(actor, selection.clone()))
        .await
        .unwrap()
        .into_inner();
    assert!(!first.preview_changed);
    assert!(first.id > 0);
    assert_eq!(
        service
            .select_company(request(actor, selection.clone()))
            .await
            .unwrap()
            .into_inner()
            .id,
        first.id
    );
    selection.profile_name = "second".into();
    assert_eq!(
        service
            .select_company(request(actor, selection.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    selection.profile_name = "first".into();
    sqlx::query("UPDATE company_directory SET address = 'New address' WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
    let changed = service
        .select_company(request(actor, selection.clone()))
        .await
        .unwrap()
        .into_inner();
    assert!(changed.preview_changed);
    selection.preview = changed.details;
    let second = service
        .select_company(request(actor, selection))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(first.id, id);
    assert_eq!(first.id, second.id);
    let previous: String =
        sqlx::query_scalar("SELECT address FROM company_directory WHERE id = $1")
            .bind(first.id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(previous, "New address");

    server::table_definition::post_table_definition(
        &db,
        td::PostTableDefinitionRequest {
            profile_name: "first".into(),
            table_name: "orders".into(),
            columns: vec![
                td::ColumnDefinition {
                    name: "Company".into(),
                    field_type: "link(company_directory)".into(),
                    ..Default::default()
                },
                td::ColumnDefinition {
                    name: "Company name".into(),
                    linked_value: Some(td::LinkedValueDefinition {
                        link_column: "Company".into(),
                        source_column: "name".into(),
                        ..Default::default()
                    }),
                    row_currency: None,
                    ledger_postings: Vec::new(),
                    ..Default::default()
                },
                td::ColumnDefinition {
                    name: "Company registration".into(),
                    linked_value: Some(td::LinkedValueDefinition {
                        link_column: "Company".into(),
                        source_column: "registration_number".into(),
                        ..Default::default()
                    }),
                    row_currency: None,
                    ledger_postings: Vec::new(),
                    ..Default::default()
                },
                td::ColumnDefinition {
                    name: "Company country".into(),
                    linked_value: Some(td::LinkedValueDefinition {
                        link_column: "Company".into(),
                        source_column: "country_code".into(),
                        ..Default::default()
                    }),
                    row_currency: None,
                    ledger_postings: Vec::new(),
                    ..Default::default()
                },
                td::ColumnDefinition {
                    name: "Company address".into(),
                    linked_value: Some(td::LinkedValueDefinition {
                        link_column: "Company".into(),
                        source_column: "address".into(),
                        ..Default::default()
                    }),
                    row_currency: None,
                    ledger_postings: Vec::new(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let order = server::tables_data::post_table_data(
        &db,
        data::PostTableDataRequest {
            profile_name: "first".into(),
            table_name: "orders".into(),
            data: value_writes([("Company".into(), crate::test_support::link_cell(first.id))]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let rows = TablesDataService {
        db_pool: db.clone(),
        indexer_tx: indexer.clone(),
    };
    let order = rows
        .get_table_data(request(
            actor,
            data::GetTableDataRequest {
                profile_name: "first".into(),
                table_name: "orders".into(),
                id: order.inserted_id,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(order.data["Company name"], "Manual company");
    assert_eq!(order.data["Company registration"], "00123456");
    assert_eq!(order.data["Company country"], "SK");
    assert_eq!(order.data["Company address"], "New address");

    // A manual directory edit uses exactly the same review path, with no registry enabled.
    let revision: i64 = sqlx::query_scalar("SELECT row_revision FROM company_directory WHERE id = $1")
        .bind(id).fetch_one(&pool).await.unwrap();
    server::tables_data::put_table_data(&db, data::PutTableDataRequest {
        profile_name: "first".into(), table_name: "company_directory".into(),
        id, expected_revision: revision, data: value_writes([("name".into(), text("Updated manually"))]),
    }, &indexer).await.unwrap();
    let changes = service.list_company_updates(request(actor, ListCompanyUpdatesRequest {
        target: Some(CompanyLinkTarget {
            profile_name: "first".into(), table_name: "orders".into(), link_column: "Company".into(),
        }),
        ..Default::default()
    })).await.unwrap().into_inner().updates;
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].source(), CompanySource::Manual);
    assert!(!changes[0].requires_impact_review);
    let link = changes[0].link.as_ref().unwrap();
    assert_eq!(link.effective.as_ref().unwrap().data["name"], "Manual company");
    assert_eq!(link.available_update.as_ref().unwrap().data["name"], "Updated manually");
    assert!(changes[0].proposal.is_some());
    server::tables_data::post_table_data(
        &db,
        data::PostTableDataRequest {
            profile_name: "first".into(),
            table_name: "orders".into(),
            data: value_writes([(
                "Company".into(),
                common::proto::kompress::common::CellValue {
                    kind: Some(common::proto::kompress::common::cell_value::Kind::Empty(common::proto::kompress::common::Empty {})),
                },
            )]),
        },
        &indexer,
    )
    .await
    .unwrap();
    assert!(
        server::tables_data::post_table_data(
            &db,
            data::PostTableDataRequest {
                profile_name: "first".into(),
                table_name: "company_directory".into(),
                data: HashMap::new(),
            },
            &indexer
        )
        .await
        .is_err()
    );

    set_modules(&db, actor, "second", &[]).await.unwrap();
    assert_eq!(
        service
            .search_companies(request(actor, search("second")))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn global_tables_link_to_the_global_company_directory(pool: PgPool) {
    let (db, actor) = setup(&pool).await;
    set_modules(&db, actor, "global", &["company_directory"])
        .await
        .unwrap();
    server::table_definition::post_table_definition(
        &db,
        td::PostTableDefinitionRequest {
            profile_name: "global".into(),
            global: true,
            table_name: "partners".into(),
            columns: vec![
                td::ColumnDefinition {
                    name: "Company".into(),
                    field_type: "link(company_directory)".into(),
                    ..Default::default()
                },
                td::ColumnDefinition {
                    name: "Company name".into(),
                    linked_value: Some(td::LinkedValueDefinition {
                        link_column: "Company".into(),
                        source_column: "name".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let (indexer, _receiver) = tokio::sync::mpsc::channel(16);
    server::tables_data::post_table_data(
        &db,
        data::PostTableDataRequest {
            profile_name: "global".into(),
            table_name: "company_directory".into(),
            data: value_writes([
                ("name".into(), text("Global company")),
                ("country_code".into(), text("SK")),
            ]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let service = CompaniesService::new(db.clone(), pool.clone(), indexer.clone(), CancellationToken::new()).unwrap();
    let found = service
        .search_companies(request(actor, SearchCompaniesRequest {
            profile_name: "global".into(),
            query: "Global".into(),
            registry_lookup: RegistryLookup::SavedOnly.into(),
            directory: CompanyDirectory::Manual.into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(found.suggestions.len(), 1);
    let suggestion = found.suggestions[0].clone();
    let selection = service
        .select_company(request(actor, SelectCompanyRequest {
            profile_name: "global".into(),
            directory: CompanyDirectory::Manual.into(),
            key: suggestion.key,
            preview: suggestion.details,
        }))
        .await
        .unwrap()
        .into_inner();
    let owner: String = sqlx::query_scalar(
        "SELECT schema.name FROM company_directory company JOIN schemas schema ON schema.id = company.schema_id WHERE company.id = $1",
    )
    .bind(selection.id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(owner, "global");
    let partner = server::tables_data::post_table_data(
        &db,
        data::PostTableDataRequest {
            profile_name: "global".into(),
            table_name: "partners".into(),
            // The GUI sends the chosen source together with the company.
            data: value_writes([
                ("Company".into(), crate::test_support::link_cell(selection.id)),
                ("Company source".into(), text("Manual entry")),
            ]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let rows = TablesDataService {
        db_pool: db.clone(),
        indexer_tx: indexer.clone(),
    };
    let partner = rows
        .get_table_data(request(actor, data::GetTableDataRequest {
            profile_name: "global".into(),
            table_name: "partners".into(),
            id: partner.inserted_id,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(partner.data["Company name"], "Global company");
    // A global table and a profile table never share a name.
    assert_eq!(
        set_modules(&db, actor, "first", &["company_directory"])
            .await
            .unwrap_err()
            .code(),
        Code::AlreadyExists
    );
}

#[sqlx::test]
async fn blueprints_create_global_tables_linking_to_the_global_company_directory(pool: PgPool) {
    let (db, actor) = setup(&pool).await;
    set_modules(&db, actor, "global", &["company_directory"])
        .await
        .unwrap();
    server::table_definition::post_table_definition(
        &db,
        td::PostTableDefinitionRequest {
            profile_name: "global".into(),
            global: true,
            table_name: "partners".into(),
            columns: vec![td::ColumnDefinition {
                name: "Company".into(),
                field_type: "link(company_directory)".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    server::table_definition::post_table_definition(
        &db,
        td::PostTableDefinitionRequest {
            profile_name: "books".into(),
            table_name: "orders".into(),
            columns: vec![
                td::ColumnDefinition {
                    name: "Partner".into(),
                    field_type: "link(partners)".into(),
                    ..Default::default()
                },
                td::ColumnDefinition {
                    name: "Company".into(),
                    linked_value: Some(td::LinkedValueDefinition {
                        link_column: "Partner".into(),
                        source_column: "Company".into(),
                        mode: td::LinkMode::Lookup.into(),
                        overridable: false,
                    }),
                    ..Default::default()
                },
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let exported = server::table_definition::export_profile_blueprint(
        &db,
        td::ExportProfileBlueprintRequest {
            profile_name: "books".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(!exported.blueprint_json.contains("Company source"));
    assert_no_register_lists(&pool, "global", 1).await;
    // A global table the destination does not have yet, so the import creates it.
    let mut blueprint: serde_json::Value =
        serde_json::from_str(&exported.blueprint_json.replace("partners", "suppliers")).unwrap();
    let suppliers = blueprint["tables"].as_array().unwrap().iter().position(|table| table["name"] == "suppliers").unwrap();
    // What stays in the file when only the list is taken out of a rule.
    blueprint["tables"][suppliers]["validations"] = serde_json::json!([{ "column": "Company source", "changes": {} }]);
    let blueprint_json = blueprint.to_string();
    let plan = server::table_definition::plan_profile_blueprint_import(
        &db,
        td::PlanProfileBlueprintImportRequest {
            keep_existing_tables: Vec::new(),
            target_profile_name: "books_copy".into(),
            blueprint_json: blueprint_json.clone(),
        },
    )
    .await
    .unwrap();
    assert!(plan.can_import, "{:?}", plan.actions);
    server::table_definition::import_profile_blueprint(
        &db,
        td::ImportProfileBlueprintRequest {
            keep_existing_tables: Vec::new(),
            target_profile_name: "books_copy".into(),
            blueprint_json,
            expected_plan_sha256: plan.plan_sha256,
        },
        actor,
    )
    .await
    .unwrap();
    let target: String = sqlx::query_scalar(
        "SELECT target.table_name FROM table_definition_links link
         JOIN table_definitions owner ON owner.id = link.source_table_id
         JOIN table_definitions target ON target.id = link.linked_table_id
         WHERE owner.table_name = 'suppliers' AND owner.is_global",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(target, "company_directory");
    assert_no_register_lists(&pool, "global", 2).await;
    assert_no_register_lists(&pool, "books_copy", 1).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn registry_refresh_keeps_accepted_values_and_advances_only_approved_links(pool: PgPool) {
    let (db, actor) = setup(&pool).await;
    let sk = include_str!("../../migrations/data/20261110114837_companies_sk.sql")
        .replacen("CREATE FUNCTION company_search_fold", "CREATE OR REPLACE FUNCTION company_search_fold", 1);
    sqlx::raw_sql(sqlx::AssertSqlSafe(sk)).execute(&pool).await.unwrap();
    sqlx::raw_sql(
        "INSERT INTO sk_sync (feed, full_export_on) VALUES ('rpo', DATE '2026-10-31');
         INSERT INTO sk_registry (rpo_id, ico, name, address, street, postal_code, city, legal_form,
                                  registration_authority, exported_on, payload)
         VALUES (42, '12345678', 'Original', '', '', '', 'Town', '', '', DATE '2026-10-31', '{}')",
    ).execute(&pool).await.unwrap();
    set_modules(&db, actor, "global", &["company_directory", "companies_sk"]).await.unwrap();
    server::table_definition::post_table_definition(&db, td::PostTableDefinitionRequest {
        profile_name: "global".into(), global: true, table_name: "partners".into(),
        columns: vec![
            td::ColumnDefinition { name: "Supplier".into(), field_type: "link(company_directory)".into(), ..Default::default() },
            td::ColumnDefinition { name: "Contact".into(), field_type: "text".into(), ..Default::default() },
            td::ColumnDefinition {
                name: "Mailing city".into(),
                linked_value: Some(td::LinkedValueDefinition {
                    link_column: "Supplier".into(), source_column: "city".into(),
                    mode: td::LinkMode::Copied.into(), overridable: true,
                }),
                ..Default::default()
            },
            td::ColumnDefinition {
                name: "Company name".into(),
                linked_value: Some(td::LinkedValueDefinition {
                    link_column: "Supplier".into(), source_column: "name".into(), ..Default::default()
                }),
                ..Default::default()
            },
        ],
        ..Default::default()
    }).await.unwrap();
    let (indexer, _receiver) = tokio::sync::mpsc::channel(16);
    let service = CompaniesService::new(db.clone(), pool.clone(), indexer.clone(), CancellationToken::new()).unwrap();
    let original = service.select_company(request(actor, SelectCompanyRequest {
        profile_name: "global".into(), directory: CompanyDirectory::Sk.into(),
        key: Some(CompanyKey { source: CompanySource::SlovakRpo.into(), id: "42".into() }),
        preview: Some(CompanyDetails {
            name: "Original".into(), registration_number: "12345678".into(), country_code: "SK".into(),
            city: "Town".into(), status: CompanyStatus::Active.into(), ..Default::default()
        }),
    })).await.unwrap().into_inner();
    assert!(original.id > 0);
    assert_eq!(original.record_revision, 1);
    let mut ids = Vec::new();
    for contact in ["Anna", "Martin"] {
        let saved = server::tables_data::post_table_data(&db, data::PostTableDataRequest {
            profile_name: "global".into(), table_name: "partners".into(),
            data: HashMap::from([
                ("Supplier".into(), crate::test_support::accept_link(original.id, original.record_revision)),
                ("Supplier source".into(), text("Slovakia (RPO)").into()),
                ("Contact".into(), text(contact).into()),
                ("Mailing city".into(), crate::test_support::manual_cell(text("Local override"))),
            ]),
        }, &indexer).await.unwrap();
        ids.push(saved.inserted_id);
    }
    let target = CompanyLinkTarget {
        profile_name: "global".into(), table_name: "partners".into(), link_column: "Supplier".into(),
    };
    let admin = actor;
    let actor: Uuid = sqlx::query_scalar(
        "INSERT INTO users (username, role, phone_country) VALUES ('reviewer', 'accountant', 'SK') RETURNING id",
    ).fetch_one(&pool).await.unwrap();
    sqlx::query(
        "INSERT INTO role_permissions (role, object, action) VALUES
         ('accountant', 'data:global/*', 'read'), ('accountant', 'data:global/partners', 'update')",
    ).execute(&pool).await.unwrap();
    rbac::reload(&pool).await.unwrap();
    let check = |after_row_id, page_size| request(actor, ListCompanyUpdatesRequest {
        target: Some(target.clone()), after_row_id, page_size,
    });
    let apply = |approvals| request(actor, ApplyCompanyUpdatesRequest {
        target: Some(target.clone()), approvals,
    });
    let approval = |change: &CompanyUpdate| CompanyUpdateApproval {
        proposal: change.proposal, ..Default::default()
    };
    service.reconcile().await.unwrap();
    assert!(service.list_company_updates(check(0, 0)).await.unwrap().into_inner().updates.is_empty());
    sqlx::query("UPDATE sk_registry SET name = 'Renamed' WHERE rpo_id = 42").execute(&pool).await.unwrap();
    // Importer changes do not leak through to a copied link until the directory advances.
    service.reconcile().await.unwrap();
    assert!(service.list_company_updates(check(0, 0)).await.unwrap().into_inner().updates.is_empty());
    service.sync_directory().await.unwrap();
    service.reconcile().await.unwrap();
    let mut read_only = service.watch_company_updates(request(admin, WatchCompanyUpdatesRequest {}))
        .await.unwrap().into_inner();
    assert!(futures::StreamExt::next(&mut read_only).await.unwrap().unwrap().groups.is_empty());
    drop(read_only);
    let mut notifications = service.watch_company_updates(request(actor, WatchCompanyUpdatesRequest {}))
        .await.unwrap().into_inner();
    let summary = futures::StreamExt::next(&mut notifications).await.unwrap().unwrap();
    assert_eq!(summary.groups.len(), 1);
    assert_eq!(summary.groups[0].target.as_ref(), Some(&target));
    assert_eq!(summary.groups[0].count, 2);
    drop(notifications);
    let first = service.list_company_updates(check(0, 1)).await.unwrap().into_inner();
    assert_eq!(first.next_after_row_id, ids[0]);
    let stale_selection = server::tables_data::post_table_data(&db, data::PostTableDataRequest {
        profile_name: "global".into(), table_name: "partners".into(),
        data: HashMap::from([
            ("Supplier".into(), crate::test_support::accept_link(original.id, original.record_revision)),
            ("Contact".into(), text("Stale selection").into()),
        ]),
    }, &indexer).await;
    assert_eq!(stale_selection.err().unwrap().code(), tonic::Code::FailedPrecondition);
    assert!(!first.updates[0].requires_impact_review);
    let offer = first.updates[0].proposal.as_ref().unwrap();
    assert_eq!((offer.company_id, offer.accepted_revision, offer.proposed_revision), (original.id, 1, 2));
    let link = first.updates[0].link.as_ref().unwrap();
    assert_eq!(link.status(), data::ResolvedTableLinkStatus::Superseded);
    assert_eq!(link.effective.as_ref().unwrap().data["name"], "Original");
    let newer = link.available_update.as_ref().unwrap();
    assert_eq!(newer.changed_fields, ["name"]);
    assert_eq!(newer.data["name"], "Renamed");
    let rows = TablesDataService { db_pool: db.clone(), indexer_tx: indexer.clone() };
    let partner = rows.get_table_data(request(actor, data::GetTableDataRequest {
        profile_name: "global".into(), table_name: "partners".into(), id: ids[0],
    })).await.unwrap().into_inner();
    assert_eq!(&partner.resolved_links["Supplier"], link);
    sqlx::query("UPDATE sk_registry SET city = 'Elsewhere' WHERE rpo_id = 42").execute(&pool).await.unwrap();
    assert_eq!(service.list_company_updates(check(0, 1)).await.unwrap().into_inner(), first);
    service.sync_directory().await.unwrap();
    let stale = service.apply_company_updates(apply(vec![approval(&first.updates[0])])).await.unwrap().into_inner();
    assert_eq!(stale.results[0].outcome(), CompanyApplyOutcome::Stale);
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM company_directory WHERE source_id = '42'")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(count, 1);
    service.reconcile().await.unwrap();
    // Retaining a chosen source and the same company does not require the provider module.
    set_modules(&db, admin, "global", &["company_directory"]).await.unwrap();
    // Restart with no access to the mirror. Both notifications and decisions use the local versions.
    let unavailable = sqlx::postgres::PgPoolOptions::new().connect_lazy_with(sqlx::postgres::PgConnectOptions::new());
    unavailable.close().await;
    let offline = CompaniesService::new(db.clone(), unavailable, indexer.clone(), CancellationToken::new()).unwrap();
    let changes = offline.list_company_updates(check(0, 0)).await.unwrap().into_inner().updates;
    offline.reconcile().await.unwrap();
    let mut updates = offline.watch_company_updates(request(actor, WatchCompanyUpdatesRequest {}))
        .await.unwrap().into_inner();
    assert_eq!(futures::StreamExt::next(&mut updates).await.unwrap().unwrap().groups[0].count, 2);
    drop(updates);
    assert_eq!(changes.len(), 2);
    for change in &changes {
        let baseline = change.link.as_ref().unwrap().accepted.as_ref().unwrap();
        assert_eq!(baseline.data["name"], "Original");
        assert_eq!(baseline.source_revision, 1);
    }
    assert_eq!(changes[0].proposal.as_ref().unwrap().proposed_revision, 3);
    let mut wrong = approval(&changes[0]);
    wrong.proposal.as_mut().unwrap().accepted_revision = 2;
    let refused = service.apply_company_updates(apply(vec![wrong])).await.unwrap().into_inner();
    assert_eq!(refused.results[0].outcome(), CompanyApplyOutcome::Stale);
    let mut wrong_revision = approval(&changes[0]);
    wrong_revision.proposal.as_mut().unwrap().company_revision += 1;
    let refused = offline.apply_company_updates(apply(vec![wrong_revision])).await.unwrap().into_inner();
    assert_eq!(refused.results[0].outcome(), CompanyApplyOutcome::Stale);
    let saved = offline.apply_company_updates(apply(vec![approval(&changes[0])])).await.unwrap().into_inner();
    assert_eq!(saved.results[0].outcome(), CompanyApplyOutcome::Applied, "{saved:?}");
    for (id, name, contact) in [(ids[0], "Renamed", "Anna"), (ids[1], "Original", "Martin")] {
        let row = rows.get_table_data(request(actor, data::GetTableDataRequest {
            profile_name: "global".into(), table_name: "partners".into(), id,
        })).await.unwrap().into_inner();
        assert_eq!(row.data["Company name"], name);
        assert_eq!(row.data["Contact"], contact);
        assert_eq!(row.data["Mailing city"], "Local override");
        let company = &row.resolved_links["Supplier"];
        assert_eq!(company.id, original.id);
        assert_eq!(company.effective.as_ref().unwrap().source_revision, if id == ids[0] { 3 } else { 1 });
    }
    service.reconcile().await.unwrap();
    let page = service.list_company_updates(check(0, 1)).await.unwrap().into_inner();
    assert_eq!(page.updates[0].row_id, ids[1]);
    assert_eq!(page.next_after_row_id, 0);
    let batch = service.apply_company_updates(apply(changes.iter().map(approval).collect())).await.unwrap().into_inner();
    assert_eq!(batch.results[0].outcome(), CompanyApplyOutcome::Stale);
    assert_eq!(batch.results[1].outcome(), CompanyApplyOutcome::Applied);
    for result in [&batch.results[1], &saved.results[0]] {
        assert_eq!((result.company_id, result.revision), (original.id, 3));
    }
    service.reconcile().await.unwrap();
    assert!(service.list_company_updates(check(0, 0)).await.unwrap().into_inner().updates.is_empty());

    set_modules(&db, admin, "global", &["company_directory", "companies_sk"]).await.unwrap();
    // A return to earlier content is a new event. Unaccepted references stay unchanged.
    sqlx::query("UPDATE sk_registry SET name = 'Original', city = 'Town' WHERE rpo_id = 42")
        .execute(&pool).await.unwrap();
    service.sync_directory().await.unwrap();
    service.reconcile().await.unwrap();
    let returned = service.list_company_updates(check(0, 0)).await.unwrap().into_inner().updates;
    assert_eq!(returned.len(), 2);
    assert_eq!(returned[0].proposal.as_ref().unwrap().proposed_revision, 4);
    let mut decline = approval(&returned[0]);
    decline.keep_current = true;
    let kept = offline.apply_company_updates(apply(vec![decline])).await.unwrap().into_inner();
    assert_eq!(kept.results[0].outcome(), CompanyApplyOutcome::Kept);
    assert_eq!(kept.results[0].revision, 3);
    service.reconcile().await.unwrap();
    let remaining = service.list_company_updates(check(0, 0)).await.unwrap().into_inner().updates;
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].row_id, ids[1]);
    let replay = service.apply_company_updates(apply(vec![approval(&returned[0])])).await.unwrap().into_inner();
    assert_eq!(replay.results[0].outcome(), CompanyApplyOutcome::Stale);
    sqlx::query("UPDATE sk_registry SET name = 'Changed again' WHERE rpo_id = 42")
        .execute(&pool).await.unwrap();
    service.sync_directory().await.unwrap();
    service.reconcile().await.unwrap();
    let offered = service.list_company_updates(check(0, 0)).await.unwrap().into_inner().updates;
    assert_eq!(offered.len(), 2);
    assert!(offered.iter().all(|change| change.proposal.as_ref().unwrap().accepted_revision == 3));
    service.apply_company_updates(apply(offered.iter().map(approval).collect())).await.unwrap();
    service.reconcile().await.unwrap();
    assert!(service.list_company_updates(check(0, 0)).await.unwrap().into_inner().updates.is_empty());
    // Two changes between approvals can restore every visible value.
    for name in ["Intermediate", "Changed again"] {
        sqlx::query("UPDATE sk_registry SET name = $1 WHERE rpo_id = 42").bind(name).execute(&pool).await.unwrap();
        service.sync_directory().await.unwrap();
    }
    let repeated = service.list_company_updates(check(0, 0)).await.unwrap().into_inner().updates;
    assert_eq!(repeated.len(), 2);
    for change in &repeated {
        let link = change.link.as_ref().unwrap();
        assert_eq!(link.status(), data::ResolvedTableLinkStatus::Superseded);
        assert!(link.available_update.as_ref().unwrap().changed_fields.is_empty());
        assert_eq!(link.available_update.as_ref().unwrap().source_revision, 7);
    }
    let accepted = service.apply_company_updates(apply(repeated.iter().map(approval).collect())).await.unwrap().into_inner();
    assert!(accepted.results.iter().all(|result| result.outcome() == CompanyApplyOutcome::Applied));
    sqlx::query("UPDATE sk_registry SET parse_error = 'incomplete data' WHERE rpo_id = 42").execute(&pool).await.unwrap();
    service.sync_directory().await.unwrap();
    assert!(service.list_company_updates(check(0, 0)).await.unwrap().into_inner().updates.is_empty());
    sqlx::query("UPDATE sk_registry SET parse_error = NULL, removed_on = DATE '2026-11-01' WHERE rpo_id = 42")
        .execute(&pool).await.unwrap();
    service.sync_directory().await.unwrap();
    service.reconcile().await.unwrap();
    let missing = service.list_company_updates(check(0, 0)).await.unwrap().into_inner();
    assert_eq!(missing.updates.len(), 2);
    assert!(missing.updates.iter().all(|u| u.outcome() == CompanyCheckOutcome::NotFound && u.proposal.is_none()));

    offline.sync_directory().await.unwrap();
    assert_eq!(offline.list_company_updates(check(0, 0)).await.unwrap().into_inner(), missing);

    for (id, level) in [(ids[0], "frozen"), (ids[1], "sealed")] {
        sqlx::query(
            "INSERT INTO table_row_locks (schema_id, table_definition_id, row_id, owner_module, owner_ref, lock_level)
             SELECT schema_id, id, $1, 'test', 'review', $2 FROM table_definitions
             WHERE is_global AND table_name = 'partners'",
        ).bind(id).bind(level).execute(&pool).await.unwrap();
    }
    service.reconcile().await.unwrap();
    let mut notifications = service.watch_company_updates(request(actor, WatchCompanyUpdatesRequest {}))
        .await.unwrap().into_inner();
    assert!(futures::StreamExt::next(&mut notifications).await.unwrap().unwrap().groups.is_empty());
    drop(notifications);
    sqlx::query("DELETE FROM table_row_locks WHERE owner_module = 'test' AND lock_level = 'frozen'")
        .execute(&pool).await.unwrap();
    service.reconcile().await.unwrap();
    let reopened = service.list_company_updates(check(0, 0)).await.unwrap().into_inner();
    assert_eq!(reopened.updates.len(), 1);
    assert_eq!(reopened.updates[0].row_id, ids[0]);

    // Reappearance with the same facts clears the notice without inventing a version.
    sqlx::query("UPDATE sk_registry SET removed_on = NULL WHERE rpo_id = 42").execute(&pool).await.unwrap();
    service.sync_directory().await.unwrap();
    assert!(offline.list_company_updates(check(0, 0)).await.unwrap().into_inner().updates.is_empty());
    let version: i64 = sqlx::query_scalar("SELECT registry_details_revision FROM company_directory WHERE id = $1")
        .bind(original.id).fetch_one(&pool).await.unwrap();
    assert_eq!(version, 7);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn company_acceptance_reviews_script_effects_and_rechecks_the_exact_proposal(pool: PgPool) {
    review_company_acceptance(pool, false).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn company_acceptance_preserves_manual_links_and_skips_automatic_script_results(pool: PgPool) {
    review_company_acceptance(pool, true).await;
}

async fn review_company_acceptance(pool: PgPool, scripted_supplier: bool) {
    let (db, admin) = setup(&pool).await;
    set_modules(&db, admin, "first", &["company_directory"]).await.unwrap();
    server::table_definition::post_table_definition(&db, td::PostTableDefinitionRequest {
        profile_name: "first".into(), table_name: "orders".into(),
        columns: vec![
            td::ColumnDefinition { name: "Supplier".into(), field_type: "link(company_directory)".into(), ..Default::default() },
            td::ColumnDefinition { name: "Label".into(), field_type: "text".into(), ..Default::default() },
        ],
        ..Default::default()
    }).await.unwrap();
    let table_id = sqlx::query_scalar(
        "SELECT id FROM table_definitions WHERE schema_id = (SELECT id FROM schemas WHERE name = 'first') AND table_name = 'orders'",
    ).fetch_one(&pool).await.unwrap();
    server::table_script::post_table_script(&pool, common::proto::kompress::table_script::PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "Label".into(),
        script: r#"(steel_get_column "Supplier" "name")"#.into(),
        ..Default::default()
    }).await.unwrap();

    let (indexer, _receiver) = tokio::sync::mpsc::channel(16);
    let company = server::tables_data::post_table_data(&db, data::PostTableDataRequest {
        profile_name: "first".into(), table_name: "company_directory".into(),
        data: value_writes([("name".into(), text("Before")), ("country_code".into(), text("SK"))]),
    }, &indexer).await.unwrap();
    let supplier = crate::test_support::link_cell(company.inserted_id);
    let supplier = if scripted_supplier {
        server::table_script::post_table_script(&pool, common::proto::kompress::table_script::PostTableScriptRequest {
            table_definition_id: table_id,
            target_column: "Supplier".into(),
            script: format!("(begin {})", company.inserted_id),
            enforcement: common::blueprint::ScriptEnforcement::Overridable.to_proto(),
            ..Default::default()
        }).await.unwrap();
        // Both rows point to the same company. Only the manual one can accept a version.
        server::tables_data::post_table_data(&db, data::PostTableDataRequest {
            profile_name: "first".into(), table_name: "orders".into(),
            data: HashMap::from([
                ("Supplier".into(), crate::test_support::automatic_cell()),
                ("Label".into(), text("Before").into()),
            ]),
        }, &indexer).await.unwrap();
        crate::test_support::manual_cell(supplier)
    } else {
        supplier.into()
    };
    let order = server::tables_data::post_table_data(&db, data::PostTableDataRequest {
        profile_name: "first".into(), table_name: "orders".into(),
        data: HashMap::from([
            ("Supplier".into(), supplier),
            ("Label".into(), text("Before").into()),
        ]),
    }, &indexer).await.unwrap();
    server::tables_data::put_table_data(&db, data::PutTableDataRequest {
        profile_name: "first".into(), table_name: "company_directory".into(),
        id: company.inserted_id, expected_revision: company.record_revision,
        data: value_writes([("name".into(), text("After"))]),
    }, &indexer).await.unwrap();

    let actor = crate::test_support::data_writer(&pool, "first").await;
    let service = CompaniesService::new(db.clone(), pool.clone(), indexer, CancellationToken::new()).unwrap();
    let target = CompanyLinkTarget {
        profile_name: "first".into(), table_name: "orders".into(), link_column: "Supplier".into(),
    };
    let changes = service.list_company_updates(request(actor, ListCompanyUpdatesRequest {
        target: Some(target.clone()), ..Default::default()
    })).await.unwrap().into_inner().updates;
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].row_id, order.inserted_id);
    assert!(changes[0].requires_impact_review);
    let proposal = changes[0].proposal.unwrap();
    let preview = |proposal| request(actor, PreviewCompanyUpdateRequest {
        target: Some(target.clone()), proposal: Some(proposal), ..Default::default()
    });
    let apply = |token: &str| request(actor, ApplyCompanyUpdatesRequest {
        target: Some(target.clone()),
        approvals: vec![CompanyUpdateApproval {
            proposal: Some(proposal), preview_token: token.into(), ..Default::default()
        }],
    });
    let read = || server::tables_data::get_table_data(&db, data::GetTableDataRequest {
        profile_name: "first".into(), table_name: "orders".into(), id: order.inserted_id,
    });
    let unreviewed = service.apply_company_updates(apply("")).await.unwrap().into_inner();
    assert_eq!(unreviewed.results[0].outcome(), CompanyApplyOutcome::Rejected);
    let mut stale = proposal;
    stale.company_revision += 1;
    assert_eq!(service.preview_company_update(preview(stale)).await.unwrap_err().code(), Code::Aborted);
    let impact = service.preview_company_update(preview(proposal)).await.unwrap().into_inner();
    assert!(!impact.preview_token.is_empty());
    let label = impact.changes.iter().find(|change| change.column == "Label").unwrap();
    assert_eq!(label.before, Some(text("Before")));
    assert_eq!(label.after, Some(text("After")));
    assert_eq!(read().await.unwrap().data["Label"], "Before");
    let wrong = service.apply_company_updates(apply("wrong token")).await.unwrap().into_inner();
    assert_eq!(wrong.results[0].outcome(), CompanyApplyOutcome::Stale);
    assert_eq!(read().await.unwrap().data["Label"], "Before");
    let saved = service.apply_company_updates(apply(&impact.preview_token)).await.unwrap().into_inner();
    assert_eq!(saved.results[0].outcome(), CompanyApplyOutcome::Applied, "{saved:?}");
    let accepted = read().await.unwrap();
    assert_eq!(accepted.data["Label"], "After");
    assert_eq!(accepted.value_overrides.iter().any(|entry| entry.column == "Supplier"), scripted_supplier);
    let replay = service.apply_company_updates(apply(&impact.preview_token)).await.unwrap().into_inner();
    assert_eq!(replay.results[0].outcome(), CompanyApplyOutcome::Stale);
}

async fn assert_no_register_lists(pool: &PgPool, profile: &str, expected: i64) {
    let (columns, lists): (i64, i64) = sqlx::query_as(
        "SELECT COUNT(*), COUNT(*) FILTER (WHERE a.column_id IS NOT NULL OR v.config->>'allowed_values' IS NOT NULL)
         FROM table_definition_columns c
         JOIN table_definitions t ON t.id = c.table_definition_id
         JOIN schemas s ON s.id = t.schema_id
         LEFT JOIN column_option_value_aliases a ON a.column_id = c.id
         LEFT JOIN table_validation_rules v ON v.table_def_id = t.id AND v.data_key = c.physical_name
         WHERE s.name = $1 AND c.field_type = $2",
    ).bind(profile).bind(common::field_type::FieldType::CompanySource.to_string())
        .fetch_one(pool).await.unwrap();
    assert_eq!((columns, lists), (expected, 0));
}

async fn seed_old_register_choices(pool: &PgPool) -> &'static str {
    let legacy = "SK/CZ (RPO / ARES)";
    for (value, label) in [("sk", legacy), ("international", "International (GLEIF)"), ("manual", "Manual entry")] {
        sqlx::query(
            "INSERT INTO column_option_value_aliases (column_id, canonical_value, display_alias, canonical_display_alias)
             SELECT c.id, $1, $2, $3 FROM table_definition_columns c JOIN table_definitions t ON t.id = c.table_definition_id
             WHERE t.table_name = 'adresar' AND c.display_name = 'Firma source'",
        ).bind(value).bind(label).bind(common::alias::canonical_alias(label)).execute(pool).await.unwrap();
    }
    let seeded = sqlx::query(
        "UPDATE table_validation_rules v SET config = jsonb_set(config, '{allowed_values}', $1)
         FROM table_definition_columns c JOIN table_definitions t ON t.id = c.table_definition_id
         WHERE t.table_name = 'adresar' AND c.display_name = 'Firma source'
           AND v.table_def_id = t.id AND v.data_key = c.physical_name",
    ).bind(serde_json::json!({"values": ["sk", "international", "manual"], "allow_empty": true, "case_insensitive": false}))
        .execute(pool).await.unwrap();

    assert_eq!(seeded.rows_affected(), 1);
    legacy
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn year_blueprint_reuses_global_adresar_with_old_register_choices(pool: PgPool) {
    let (db, actor) = setup(&pool).await;
    set_modules(&db, actor, "global", &["company_directory"]).await.unwrap();
    server::table_definition::post_table_definition(&db, td::PostTableDefinitionRequest {
        profile_name: "global".into(), global: true, table_name: "adresar".into(),
        columns: vec![td::ColumnDefinition {
            name: "Firma".into(), field_type: "link(company_directory)".into(), ..Default::default()
        }],
        ..Default::default()
    }).await.unwrap();
    seed_old_register_choices(&pool).await;
    server::table_definition::post_table_definition(&db, td::PostTableDefinitionRequest {
        profile_name: "first".into(), table_name: "Zakazka".into(),
        columns: vec![
            td::ColumnDefinition {
                name: "Odberatel".into(), field_type: "link(adresar)".into(), ..Default::default()
            },
            td::ColumnDefinition {
                name: "Firma".into(),
                linked_value: Some(td::LinkedValueDefinition {
                    link_column: "Odberatel".into(), source_column: "Firma".into(),
                    mode: td::LinkMode::Lookup.into(), overridable: false,
                }),
                ..Default::default()
            },
        ],
        ..Default::default()
    }).await.unwrap();
    let exported = server::table_definition::export_profile_blueprint(&db, td::ExportProfileBlueprintRequest {
        profile_name: "first".into(), ..Default::default()
    }).await.unwrap();
    let blueprint_json = exported.blueprint_json;
    assert!(!blueprint_json.contains("Firma source"));
    let mut external: serde_json::Value = serde_json::from_str(&blueprint_json).unwrap();
    let tables = external["tables"].as_array_mut().unwrap();
    tables.retain(|table| table["name"] != "adresar");
    let orders = tables.iter_mut().find(|table| table["name"] == "Zakazka").unwrap();
    orders["option_aliases"] = serde_json::json!({
        "Firma source": [{ "canonical_value": "sk", "display_alias": "Obsolete" }]
    });
    let error = server::table_definition::plan_profile_blueprint_import(&db, td::PlanProfileBlueprintImportRequest {
        target_profile_name: "next_year".into(), blueprint_json: external.to_string(), ..Default::default()
    }).await.unwrap_err();
    assert!(error.message().contains("Zakazka.Firma source"));

    let mut old: serde_json::Value = serde_json::from_str(&blueprint_json).unwrap();
    let directory = old["tables"].as_array().unwrap().iter().position(|table| table["name"] == "adresar").unwrap();
    old["tables"][directory]["validations"] = serde_json::json!([{ "column": "Firma source", "changes": {
        "allowed_values": { "values": ["sk", "international", "manual"], "allow_empty": true, "case_insensitive": false }
    } }]);
    let error = server::table_definition::plan_profile_blueprint_import(&db, td::PlanProfileBlueprintImportRequest {
        target_profile_name: "next_year".into(), blueprint_json: old.to_string(), ..Default::default()
    }).await.unwrap_err();
    assert!(error.message().contains("adresar.Firma source"));
    // Only the list is taken out, as the refusal asks. The empty rule stays in the file.
    old["tables"][directory]["validations"][0]["changes"].as_object_mut().unwrap().remove("allowed_values");
    let blueprint_json = old.to_string();

    let plan = server::table_definition::plan_profile_blueprint_import(&db, td::PlanProfileBlueprintImportRequest {
        target_profile_name: "next_year".into(), blueprint_json: blueprint_json.clone(), ..Default::default()
    }).await.unwrap();
    assert!(plan.can_import, "{:?}", plan.actions);
    server::table_definition::import_profile_blueprint(&db, td::ImportProfileBlueprintRequest {
        target_profile_name: "next_year".into(), blueprint_json, expected_plan_sha256: plan.plan_sha256,
        ..Default::default()
    }, actor).await.unwrap();
    assert_no_register_lists(&pool, "next_year", 1).await;
    let details = server::table_definition::get_profile_details(&pool, request(actor, td::GetProfileDetailsRequest {
        profile_name: "next_year".into(),
    })).await.unwrap().into_inner();
    for name in ["adresar", "Zakazka"] {
        let table = details.tables.iter().find(|table| table.name == name).unwrap();
        let options = &table.column_behaviors["Firma source"].company_source_options;
        assert_eq!(options.len(), 4);
        assert_eq!(options[0].value, "Slovakia (RPO)");
        assert_eq!(options[1].value, "Czechia (ARES)");
    }
    let old_name: String = sqlx::query_scalar(
        "SELECT a.display_alias FROM column_option_value_aliases a
         JOIN table_definition_columns c ON c.id = a.column_id
         JOIN table_definitions t ON t.id = c.table_definition_id
         WHERE t.is_global AND t.table_name = 'adresar' AND c.display_name = 'Firma source' AND a.canonical_value = 'sk'",
    ).fetch_one(&pool).await.unwrap();
    assert_eq!(old_name, "SK/CZ (RPO / ARES)");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn register_validation_patch_uses_the_stored_requirement_outside_the_mask(pool: PgPool) {
    use common::proto::kompress::table_validation::{
        self as validation, table_validation_service_server::TableValidationService,
    };
    let (db, actor) = setup(&pool).await;
    set_modules(&db, actor, "first", &["company_directory"]).await.unwrap();
    server::table_definition::post_table_definition(&db, td::PostTableDefinitionRequest {
        profile_name: "first".into(), table_name: "adresar".into(),
        columns: vec![td::ColumnDefinition {
            name: "Firma".into(), field_type: "link(company_directory)".into(), ..Default::default()
        }],
        ..Default::default()
    }).await.unwrap();
    sqlx::query(
        "UPDATE table_validation_rules v SET config = jsonb_set(config, '{required}', 'true')
         FROM table_definition_columns c WHERE c.display_name = 'Firma source'
           AND v.table_def_id = c.table_definition_id AND v.data_key = c.physical_name",
    ).execute(&pool).await.unwrap();
    let service = server::table_validation::grpc::TableValidationSvc { db };
    let get = || request(actor, validation::GetTableValidationRequest {
        profile_name: "first".into(), table_name: "adresar".into(),
    });
    let mut field = service.get_table_validation(get()).await.unwrap().into_inner().fields
        .into_iter().find(|field| field.data_key == "Firma source").unwrap();
    assert!(field.required);
    assert!(!field.allowed_values.as_ref().unwrap().allow_empty);
    field.required = false;
    service.update_field_validation(request(actor, validation::UpdateFieldValidationRequest {
        profile_name: "first".into(), table_name: "adresar".into(), data_key: "Firma source".into(),
        validation: Some(field),
        update_mask: Some(prost_types::FieldMask { paths: vec!["allowed_values".into()] }),
    })).await.unwrap();
    let saved = service.get_table_validation(get()).await.unwrap().into_inner();
    assert!(saved.fields.iter().any(|field| field.data_key == "Firma source" && field.required));
    assert_no_register_lists(&pool, "first", 1).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn company_sources_ignore_old_lists_for_writes_links_settings_and_year_copy(pool: PgPool) {
    use common::proto::kompress::table_validation::{
        self as validation, table_validation_service_server::TableValidationService,
    };
    let (db, actor) = setup(&pool).await;
    set_modules(&db, actor, "first", &["company_directory", "companies_sk", "companies_cz"]).await.unwrap();
    let company = td::ColumnDefinition {
        name: "Firma".into(), field_type: "link(company_directory)".into(), ..Default::default()
    };
    server::table_definition::post_table_definition(&db, td::PostTableDefinitionRequest {
        profile_name: "first".into(), table_name: "adresar".into(),
        columns: vec![company.clone()], ..Default::default()
    }).await.unwrap();
    server::table_definition::add_table_columns(&db, td::AddTableColumnsRequest {
        profile_name: "first".into(), table_name: "notes".into(), columns: vec![company],
        generated_aliases: vec![td::GeneratedColumnAlias {
            generated_name: "Firma source".into(), alias: "Register".into(),
        }],
        ..Default::default()
    }).await.unwrap();
    for (name, mode) in [("orders", td::LinkMode::Lookup), ("copies", td::LinkMode::Copied)] {
        server::table_definition::post_table_definition(&db, td::PostTableDefinitionRequest {
            profile_name: "first".into(), table_name: name.into(),
            columns: vec![
                td::ColumnDefinition { name: "Buyer".into(), field_type: "link(adresar)".into(), ..Default::default() },
                td::ColumnDefinition {
                    name: "Firma".into(),
                    linked_value: Some(td::LinkedValueDefinition {
                        link_column: "Buyer".into(), source_column: "Firma".into(),
                        mode: mode.into(), overridable: false,
                    }),
                    ..Default::default()
                },
            ],
            ..Default::default()
        }).await.unwrap();
    }
    assert_no_register_lists(&pool, "first", 4).await;
    sqlx::query(
        "DELETE FROM table_validation_rules v USING table_definition_columns c
         WHERE v.table_def_id = c.table_definition_id AND v.data_key = c.physical_name
           AND c.display_name = 'Register'",
    ).execute(&pool).await.unwrap();

    let (indexer, _receiver) = tokio::sync::mpsc::channel(32);
    let insert = |id, source: &str| data::PostTableDataRequest {
        profile_name: "first".into(), table_name: "adresar".into(),
        data: value_writes([
            ("Firma".into(), crate::test_support::link_cell(id)),
            ("Firma source".into(), text(source)),
        ]),
    };
    let mut ids = Vec::new();
    for (source, country) in [(CompanySource::SlovakRpo, "SK"), (CompanySource::CzechAres, "CZ")] {
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO company_directory (schema_id, source, source_id, name, country_code)
             SELECT id, $1, '42', 'Customer', $2 FROM schemas WHERE name = 'first' RETURNING id",
        ).bind(source as i32).bind(country).fetch_one(&pool).await.unwrap();
        ids.push(id);
    }
    let old = server::tables_data::post_table_data(&pool, insert(ids[0], "Slovakia (RPO)"), &indexer).await.unwrap();
    let legacy = seed_old_register_choices(&pool).await;
    let details = server::table_definition::get_profile_details(&pool, request(actor, td::GetProfileDetailsRequest {
        profile_name: "first".into(),
    })).await.unwrap().into_inner();
    let service = server::table_validation::grpc::TableValidationSvc { db: db.clone() };
    let labels = ["Slovakia (RPO)", "Czechia (ARES)", "International (GLEIF)", "Manual entry"];
    for (table, name) in [("adresar", "Firma source"), ("notes", "Register"), ("orders", "Firma source"), ("copies", "Firma source")] {
        let detail = details.tables.iter().find(|t| t.name == table).unwrap();
        let behavior = &detail.column_behaviors[name];
        assert_eq!(behavior.company_source_options.iter().map(|o| o.value.as_str()).collect::<Vec<_>>(), labels);
        assert_eq!(behavior.option_value_aliases.iter().map(|o| o.alias.as_str()).collect::<Vec<_>>(), labels);
        let rules = service.get_table_validation(request(actor, validation::GetTableValidationRequest {
            profile_name: "first".into(), table_name: table.into(),
        })).await.unwrap().into_inner();
        let rule = rules.fields.iter().find(|rule| rule.data_key == name).unwrap();
        assert_eq!(rule.allowed_values.as_ref().unwrap().values, labels);
        if table == "notes" {
            let mut replace = validation::ReplaceTableValidationRequest {
                profile_name: "first".into(), table_name: table.into(), fields: rules.fields,
            };
            service.replace_table_validation(request(actor, replace.clone())).await.unwrap();
            let field = replace.fields.iter_mut().find(|field| field.data_key == name).unwrap();
            field.allowed_values.as_mut().unwrap().values.pop();
            let error = service.replace_table_validation(request(actor, replace)).await.unwrap_err();
            assert!(error.message().contains("notes.Register"));
        }
    }
    let detail = details.tables.iter().find(|t| t.name == "adresar").unwrap();
    let error = server::table_definition::set_column_option_aliases(&db, td::SetColumnOptionAliasesRequest {
        profile_name: "first".into(), table_name: "adresar".into(),
        column_id: detail.column_behaviors["Firma source"].column_id,
        expected_table_revision: detail.table_revision, aliases: Vec::new(),
    }).await.unwrap_err();
    assert!(error.message().contains("adresar.Firma source"));
    // The Validation page always sends every rule, with no list when none was entered.
    let lock = |allowed_values| service.update_field_validation(request(actor, validation::UpdateFieldValidationRequest {
        profile_name: "first".into(), table_name: "notes".into(), data_key: "Register".into(),
        validation: Some(validation::FieldValidation { locked: true, allowed_values, ..Default::default() }),
        update_mask: Some(prost_types::FieldMask {
            paths: ["limits", "pattern", "allowed_values", "external_validation_enabled", "mask", "required", "locked"]
                .map(String::from).to_vec(),
        }),
    }));
    let error = lock(Some(validation::AllowedValues { values: vec![labels[0].into()], allow_empty: true, case_insensitive: false }))
        .await.unwrap_err();
    assert!(error.message().contains("notes.Register"));
    assert!(!error.message().contains("blueprint"));
    lock(None).await.unwrap();
    let rules = service.get_table_validation(request(actor, validation::GetTableValidationRequest {
        profile_name: "first".into(), table_name: "notes".into(),
    })).await.unwrap().into_inner();
    let rule = rules.fields.iter().find(|rule| rule.data_key == "Register").unwrap();
    assert!(rule.locked);
    assert_eq!(rule.allowed_values.as_ref().unwrap().values, labels);

    for rejected in [legacy, labels[1], labels[2]] {
        assert!(server::tables_data::post_table_data(&pool, insert(ids[0], rejected), &indexer).await.is_err());
    }
    let new = server::tables_data::post_table_data(&pool, insert(ids[1], labels[1]), &indexer).await.unwrap();
    for (id, label) in [(old.inserted_id, labels[0]), (new.inserted_id, labels[1])] {
        for table in ["orders", "copies"] {
            let row = server::tables_data::post_table_data(&pool, data::PostTableDataRequest {
                profile_name: "first".into(), table_name: table.into(),
                data: value_writes([("Buyer".into(), crate::test_support::link_cell(id))]),
            }, &indexer).await.unwrap();
            let read = server::tables_data::get_table_data(&db, data::GetTableDataRequest {
                profile_name: "first".into(), table_name: table.into(), id: row.inserted_id,
            }).await.unwrap();
            assert_eq!(read.data["Firma source"], label);
            assert_eq!(read.resolved_links["Buyer"].effective.as_ref().unwrap().data["Firma source"], label);
        }
    }
    let stored: Vec<String> = sqlx::query_scalar(r#"SELECT "2" FROM first.adresar ORDER BY id"#)
        .fetch_all(&pool).await.unwrap();
    assert_eq!(stored, ["sk", "cz"]);
    server::table_definition::copy_profile(&db, td::CopyProfileRequest {
        source_profile_name: "first".into(), target_profile_name: "next_year".into(), table_names: vec![],
    }).await.unwrap();
    assert_no_register_lists(&pool, "next_year", 4).await;
}
