use super::*;
use common::proto::kompress::common::{AcceptLink, CellWrite, cell_write::Operation};
use common::proto::kompress::table_definition::{
    self as td, table_definition_server::TableDefinition,
};
use uuid::Uuid;

fn authenticated<T>(actor: Uuid, value: T) -> Request<T> {
    let mut request = Request::new(value);
    request.extensions_mut().insert(crate::auth::jwt::Claims {
        sub: actor,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    request
}

#[test]
fn unavailable_feeds_only_block_snapshots_that_would_lose_identifiers() {
    let empty = CompanyDetails::default();
    let mut saved = CompanyDetails { tax_id: "123".into(), ..Default::default() };
    assert!(!loses_unverified_tax_id(&empty, &empty, (false, false)));
    assert!(loses_unverified_tax_id(&saved, &empty, (false, false)));
    assert!(!loses_unverified_tax_id(&saved, &empty, (true, false)));
    saved.vat_id = "SK123".into();
    assert!(loses_unverified_tax_id(&saved, &empty, (true, false)));
    assert!(!loses_unverified_tax_id(&saved, &empty, (true, true)));
    assert!(!loses_unverified_tax_id(&saved, &saved, (false, false)));
}

#[sqlx::test(migrations = false)]
async fn an_open_update_stream_ends_when_the_server_stops(pool: PgPool) {
    crate::db::migrate(&pool).await.unwrap();
    let actor: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&pool).await.unwrap();
    let db = crate::db::DatabaseContext::uncached(pool.clone());
    let (indexer, _commands) = tokio::sync::mpsc::channel(1);
    let shutdown = CancellationToken::new();
    let service = CompaniesService::new(db, pool, indexer, shutdown.clone()).unwrap();
    let mut updates = service.watch_company_updates(authenticated(actor, WatchCompanyUpdatesRequest {}))
        .await.unwrap().into_inner();
    assert!(futures::StreamExt::next(&mut updates).await.unwrap().unwrap().groups.is_empty());

    shutdown.cancel();
    let ended = tokio::time::timeout(Duration::from_secs(10), futures::StreamExt::next(&mut updates));
    assert!(ended.await.unwrap().is_none());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn cached_server_registry_details_are_authoritative_and_keep_full_payload(pool: PgPool) {
    crate::db::migrate(&pool).await.unwrap();
    // The test database also serves as the data database: the Czech mirror with one company.
    sqlx::raw_sql("CREATE EXTENSION IF NOT EXISTS pg_trgm").execute(&pool).await.unwrap();
    sqlx::raw_sql(include_str!("../../../migrations/data/20261110181956_companies_cz.sql"))
        .execute(&pool).await.unwrap();
    sqlx::raw_sql("INSERT INTO cz_legal_forms (code, name) VALUES ('121', 'Akciová společnost');
        INSERT INTO cz_sync (feed, applied_through) VALUES ('file', DATE '2026-10-31');
        INSERT INTO cz_registry (ico, name, legal_form, address, street, postal_code, city, established_on, terminated_on, payload, updated_on)
            VALUES ('00000123', 'Verified provider', '121', 'Address', 'Street 1', '11000', 'Town', DATE '2003-08-26', NULL, '{}', DATE '2026-10-31'),
                ('00123456', 'Server verified company', '', '', '', '', '', NULL, NULL, '{}', DATE '2026-10-31'),
                ('00000999', 'Old name', '121', '', '', '', '', NULL, NULL, '{}', DATE '2026-10-31'),
                ('00000777', 'Closed company', '121', '', '', '', '', NULL, DATE '2026-10-30', '{}', DATE '2026-10-31')")
        .execute(&pool).await.unwrap();
    match rbac::init_rbac(&pool).await {
        Ok(()) => {}
        Err(crate::auth::error::AuthError::ConfigError(message))
            if message == "RBAC already initialized" =>
        {
            rbac::reload(&pool).await.unwrap();
        }
        Err(error) => panic!("{error}"),
    }
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let db = crate::db::DatabaseContext::uncached(pool.clone());
    crate::table_definition::post_table_definition(
        &db,
        td::PostTableDefinitionRequest {
            profile_name: "company_test".into(),
            table_name: "notes".into(),
            columns: vec![td::ColumnDefinition {
                name: "Note".into(),
                field_type: "text".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    crate::table_definition::grpc::TableDefinitionService::new(db.clone())
        .set_module_configuration(authenticated(
            actor,
            td::SetModuleConfigurationRequest {
                scope: Some(td::ModuleScope {
                    target: Some(td::module_scope::Target::ProfileName("company_test".into())),
                }),
                enabled_modules: vec!["company_directory".into(), "companies".into(), "companies_sk".into(), "companies_cz".into()],
                ..Default::default()
            },
        ))
        .await
        .unwrap();
    crate::table_definition::post_table_definition(&db, td::PostTableDefinitionRequest {
        profile_name: "company_test".into(), table_name: "orders".into(),
        columns: vec![td::ColumnDefinition {
            name: "Buyer".into(), field_type: "link(company_directory)".into(), ..Default::default()
        }],
        ..Default::default()
    }).await.unwrap();
    let details = crate::table_definition::get_profile_details(&pool, authenticated(actor,
        td::GetProfileDetailsRequest { profile_name: "company_test".into() },
    )).await.unwrap().into_inner();
    let orders = details.tables.iter().find(|table| table.name == "orders").unwrap();
    assert_eq!(orders.columns.len(), 2);
    assert_eq!(orders.column_behaviors["Buyer source"].company_source_options.len(), 4);
    let payload = serde_json::json!({"ico": "00123456", "obchodniJmeno": "Server verified company",
        "extra": {"preserved": true}});
    let record = RegistryRecord {
        key: CompanyKey { source: CompanySource::CzechAres.into(), id: "00123456".into() },
        details: CompanyDetails {
            name: "Server verified company".into(), registration_number: "00123456".into(),
            country_code: "CZ".into(), vat_id: "CZ00123456".into(), status: CompanyStatus::Active.into(), ..Default::default()
        },
        payload: payload.clone(),
    };
    let service = CompaniesService::new(db.clone(), pool.clone(), tokio::sync::mpsc::channel(16).0, CancellationToken::new()).unwrap();
    service
        .recent
        .lock()
        .unwrap()
        .push_back((Instant::now(), record.clone()));
    let mut selection = SelectCompanyRequest {
        directory: CompanyDirectory::Cz.into(),
        profile_name: "company_test".into(),
        key: record.suggestion().key,
        preview: Some(CompanyDetails {
            name: "Client spoof".into(),
            ..record.details.clone()
        }),
    };
    let response = service
        .select_company(authenticated(actor, selection.clone()))
        .await
        .unwrap()
        .into_inner();
    assert!(response.preview_changed);
    assert_eq!(response.id, 0);
    assert_eq!(response.details, Some(record.details.clone()));
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM company_directory")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0);
    // The search shows the local copy without a DIČ; a DIČ the client made up is not confirmed.
    let searched = crate::modules::companies_cz::detail(&pool, "00123456").await.unwrap().unwrap();
    selection.preview = Some(CompanyDetails { vat_id: "CZ99999999".into(), ..searched.clone() });
    let response = service.select_company(authenticated(actor, selection.clone())).await.unwrap().into_inner();
    assert!(response.preview_changed);
    assert_eq!(response.id, 0);
    selection.preview = Some(searched);
    let response = service
        .select_company(authenticated(actor, selection.clone()))
        .await
        .unwrap()
        .into_inner();
    assert!(response.id > 0);
    assert!(!response.preview_changed);
    assert_eq!(response.details.as_ref().unwrap().vat_id, "CZ00123456");
    let (indexer, _receiver) = tokio::sync::mpsc::channel(16);
    let rows = crate::tables_data::grpc::TablesDataService {
        db_pool: db.clone(), indexer_tx: indexer,
    };
    use common::proto::kompress::tables_data::{self as data, tables_data_server::TablesData};
    let revision: i64 = sqlx::query_scalar("SELECT row_revision FROM company_directory WHERE id = $1")
        .bind(response.id).fetch_one(&pool).await.unwrap();
    assert_eq!(rows.put_table_data(authenticated(actor, data::PutTableDataRequest {
        profile_name: "company_test".into(), table_name: "company_directory".into(),
        id: response.id, expected_revision: revision,
        data: common::cell_input::value_writes([("name".into(), common::proto::kompress::common::CellValue {
            kind: Some(common::proto::kompress::common::cell_value::Kind::Text("Edited snapshot".into())),
        })]),
    })).await.unwrap_err().code(), tonic::Code::PermissionDenied);
    assert_eq!(rows.delete_table_data(authenticated(actor, data::DeleteTableDataRequest {
        profile_name: "company_test".into(), table_name: "company_directory".into(),
        record_id: response.id, expected_revision: revision,
    })).await.unwrap_err().code(), tonic::Code::PermissionDenied);
    assert_eq!(
        service
            .select_company(authenticated(actor, selection.clone()))
            .await
            .unwrap()
            .into_inner()
            .id,
        response.id
    );
    let unchanged_revision: i64 = sqlx::query_scalar("SELECT row_revision FROM company_directory WHERE id = $1")
        .bind(response.id).fetch_one(&pool).await.unwrap();
    assert_eq!(unchanged_revision, revision);
    crate::tables_data::post_table_data(&db, data::PostTableDataRequest {
        profile_name: "company_test".into(), table_name: "orders".into(),
        data: HashMap::from([("Buyer".into(), CellWrite {
            operation: Some(Operation::AcceptLink(AcceptLink { id: response.id, reviewed_revision: response.record_revision })),
        })]),
    }, &rows.indexer_tx).await.unwrap();
    // A delayed provider response cannot replace a newer ARES observation.
    let key = selection.key.as_ref().unwrap();
    let original = response.details.as_ref().unwrap();
    let renamed = CompanyDetails {
        name: "Newer ARES name".into(), status: CompanyStatus::Terminated.into(),
        terminated_on: "2026-10-10".into(), vat_id: String::new(), ..original.clone()
    };
    let schema = sqlx::query_scalar("SELECT schema_id FROM company_directory WHERE id = $1")
        .bind(response.id).fetch_one(&pool).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    let changed = store_company(&mut tx, "company_test", schema, key, &renamed, Some(revision)).await.unwrap();
    assert_eq!(changed, (response.id, 2));
    assert_eq!(store_company(&mut tx, "company_test", schema, key, &renamed, Some(revision)).await.unwrap(), changed);
    let stale = store_company(&mut tx, "company_test", schema, key, original, Some(revision)).await.unwrap_err();
    assert_eq!(stale.code(), tonic::Code::Aborted);
    tx.commit().await.unwrap();
    // The accepted ARES details belong to the buyer link. Registry refresh
    // must not require a separate historical company record.
    let page = service.list_company_updates(authenticated(actor, ListCompanyUpdatesRequest {
        target: Some(CompanyLinkTarget {
            profile_name: "company_test".into(), table_name: "orders".into(), link_column: "Buyer".into(),
        }),
        ..Default::default()
    })).await.unwrap().into_inner();
    assert_eq!(page.updates.len(), 1);
    let change = &page.updates[0];
    assert_eq!(change.outcome(), CompanyCheckOutcome::Terminated);
    assert_eq!(change.source(), CompanySource::CzechAres);
    let link = change.link.as_ref().unwrap();
    let baseline = link.accepted.as_ref().unwrap();
    assert_eq!(baseline.data["name"], original.name);
    assert_eq!(baseline.source_revision, revision);
    assert_eq!(link.effective.as_ref(), Some(baseline));
    let newer = link.available_update.as_ref().unwrap();
    assert_eq!(newer.changed_fields, ["name", "status", "terminated_on", "vat_id"]);
    assert_eq!(newer.data["terminated_on"], "2026-10-10");
    assert_eq!(change.proposal.unwrap().proposed_revision, 2);
    for (directory, source, id, country) in [
        (
            CompanyDirectory::Cz,
            CompanySource::CzechAres,
            "00000123",
            "CZ",
        ),
        (
            CompanyDirectory::International,
            CompanySource::Gleif,
            "54930084UKLVMY22DS16",
            "DE",
        ),
    ] {
        let record = RegistryRecord {
            key: CompanyKey {
                source: source.into(),
                id: id.into(),
            },
            details: CompanyDetails {
                name: "Verified provider".into(),
                registration_number: "00000123".into(),
                country_code: country.into(),
                address: "Address".into(),
                street: "Street 1".into(),
                postal_code: "11000".into(),
                city: "Town".into(),
                vat_id: "VAT123".into(),
                legal_form: "121".into(),
                status: CompanyStatus::Active.into(),
                established_on: "2003-08-26".into(),
                ..Default::default()
            },
            payload: serde_json::json!({"provider_record": id}),
        };
        service
            .recent
            .lock()
            .unwrap()
            .push_back((Instant::now(), record.clone()));
        let request = SelectCompanyRequest {
            profile_name: "company_test".into(),
            directory: directory.into(),
            key: Some(record.key.clone()),
            // The client confirms what it was shown: Czech legal forms by name, and no DIČ.
            preview: Some(CompanyDetails {
                legal_form: if directory == CompanyDirectory::Cz {
                    "Akciová společnost".into()
                } else {
                    record.details.legal_form.clone()
                },
                vat_id: if directory == CompanyDirectory::Cz {
                    String::new()
                } else {
                    record.details.vat_id.clone()
                },
                ..record.details.clone()
            }),
        };
        let result = service
            .select_company(authenticated(actor, request.clone()))
            .await
            .unwrap()
            .into_inner();
        assert!(result.id > 0);
        assert!(!result.preview_changed);
        if directory == CompanyDirectory::International {
            let stored: serde_json::Value = sqlx::query_scalar(
                "SELECT payload FROM registry WHERE source = $1 AND source_id = $2",
            )
            .bind(source as i32)
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(stored, record.payload);
        } else {
            // Czech legal form codes are saved by name.
            let legal_form: String =
                sqlx::query_scalar("SELECT legal_form FROM company_directory WHERE id = $1")
                    .bind(result.id)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(legal_form, "Akciová společnost");
            // The DIČ the user did not see is still saved from ARES.
            let vat_id: String = sqlx::query_scalar("SELECT vat_id FROM company_directory WHERE id = $1")
                .bind(result.id).fetch_one(&pool).await.unwrap();
            assert_eq!(vat_id, "VAT123");
        }
        let saved = service
            .search_companies(authenticated(
                actor,
                SearchCompaniesRequest {
                    profile_name: "company_test".into(),
                    query: id.into(),
                    directory: directory.into(),
                    registry_lookup: RegistryLookup::SavedOnly.into(),
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(
            saved
                .suggestions
                .iter()
                .any(|row| row.key.as_ref() == Some(&record.key))
        );
        let other_directory = if directory == CompanyDirectory::Cz {
            CompanyDirectory::International
        } else {
            CompanyDirectory::Cz
        };
        let error = service
            .select_company(authenticated(
                actor,
                SelectCompanyRequest {
                    directory: other_directory.into(),
                    ..request
                },
            ))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }
    let local = crate::modules::companies_cz::detail(&pool, "00000123").await.unwrap().unwrap();
    let moved = CompanyDetails {
        city: "New town".into(),
        address: "New address".into(),
        status: CompanyStatus::Inactive.into(),
        legal_form: "121".into(),
        ..local.clone()
    };
    let (fresh, searched) = service.czech_details(local, moved).await.unwrap();
    assert!(searched.is_none());
    assert_eq!(fresh.city, "New town");
    assert_eq!(fresh.address, "New address");
    assert_eq!(fresh.status(), CompanyStatus::Inactive);
    assert_eq!(fresh.legal_form, "Akciová společnost");

    let payload = serde_json::json!({
        "ico": "00000123", "obchodniJmeno": "Verified provider", "dic": "CZ00000123",
        "seznamRegistraci": { "stavZdrojeRos": "NEAKTIVNI" },
    });
    sqlx::query("UPDATE cz_registry SET payload = $1 WHERE ico = '00000123'")
        .bind(payload).execute(&pool).await.unwrap();
    let mirror = crate::modules::companies_cz::refresh_details(&pool, &["00000123".into()]).await.unwrap();
    assert_eq!(mirror[0].0.status(), CompanyStatus::Inactive);
    assert_eq!(mirror[0].1.as_deref(), Some("CZ00000123"));

    // Renamed in ARES since the last sync: the ARES details are shown and saved once confirmed.
    let renamed = RegistryRecord {
        key: CompanyKey { source: CompanySource::CzechAres.into(), id: "00000999".into() },
        details: CompanyDetails {
            name: "New name".into(), registration_number: "00000999".into(), country_code: "CZ".into(),
            vat_id: "CZ00000999".into(), legal_form: "121".into(), status: CompanyStatus::Active.into(),
            ..Default::default()
        },
        payload: serde_json::json!({}),
    };
    service.recent.lock().unwrap().push_back((Instant::now(), renamed.clone()));
    let mut pick = SelectCompanyRequest {
        profile_name: "company_test".into(),
        directory: CompanyDirectory::Cz.into(),
        key: Some(renamed.key.clone()),
        preview: crate::modules::companies_cz::detail(&pool, "00000999").await.unwrap(),
    };
    let shown = service.select_company(authenticated(actor, pick.clone())).await.unwrap().into_inner();
    assert!(shown.preview_changed);
    let shown = shown.details.unwrap();
    assert_eq!((shown.name.as_str(), shown.vat_id.as_str(), shown.legal_form.as_str()),
        ("New name", "CZ00000999", "Akciová společnost"));
    pick.preview = Some(shown);
    assert!(service.select_company(authenticated(actor, pick)).await.unwrap().into_inner().id > 0);
    // Terminated after the user searched: shown as terminated for confirmation and saved so.
    let closed = RegistryRecord {
        key: CompanyKey { source: CompanySource::CzechAres.into(), id: "00000777".into() },
        details: CompanyDetails {
            name: "Closed company".into(), registration_number: "00000777".into(), country_code: "CZ".into(),
            legal_form: "121".into(), status: CompanyStatus::Terminated.into(), ..Default::default()
        },
        payload: serde_json::json!({}),
    };
    service.recent.lock().unwrap().push_back((Instant::now(), closed.clone()));
    let searched = CompanyDetails {
        status: CompanyStatus::Active.into(),
        terminated_on: String::new(),
        ..crate::modules::companies_cz::detail(&pool, "00000777").await.unwrap().unwrap()
    };
    let mut pick = SelectCompanyRequest {
        profile_name: "company_test".into(),
        directory: CompanyDirectory::Cz.into(),
        key: Some(closed.key.clone()),
        preview: Some(searched),
    };
    let shown = service.select_company(authenticated(actor, pick.clone())).await.unwrap().into_inner();
    assert!(shown.preview_changed);
    let shown = shown.details.unwrap();
    assert_eq!((shown.status, shown.terminated_on.as_str()), (CompanyStatus::Terminated as i32, "2026-10-30"));
    pick.preview = Some(shown);
    let saved = service.select_company(authenticated(actor, pick)).await.unwrap().into_inner();
    let status: i32 = sqlx::query_scalar("SELECT status FROM company_directory WHERE id = $1")
        .bind(saved.id).fetch_one(&pool).await.unwrap();
    assert_eq!(status, CompanyStatus::Terminated as i32);
    selection.key.as_mut().unwrap().source = 100;
    assert_eq!(
        service
            .select_company(authenticated(actor, selection))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
}
