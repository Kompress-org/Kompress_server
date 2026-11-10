use super::*;
use common::proto::komp_ac::table_definition::{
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

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn cached_server_registry_details_are_authoritative_and_keep_full_payload(pool: PgPool) {
    crate::db::migrate(&pool).await.unwrap();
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
                enabled_modules: vec!["company_directory".into(), "companies".into(), "companies_sk_cz".into()],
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
        generated_aliases: vec![td::GeneratedColumnAlias {
            generated_name: "Buyer source".into(), alias: "Search in".into(),
        }],
        ..Default::default()
    }).await.unwrap();
    let details = crate::table_definition::get_profile_details(&pool, authenticated(actor,
        td::GetProfileDetailsRequest { profile_name: "company_test".into() },
    )).await.unwrap().into_inner();
    let orders = details.tables.iter().find(|table| table.name == "orders").unwrap();
    assert_eq!(orders.column_behaviors["Buyer"].sourced_by, "Search in");
    let selector = &orders.column_behaviors["Search in"];
    assert!(!selector.read_only);
    assert_eq!(selector.value_source_options.len(), 3);
    let manual = selector.value_source_options.iter().find(|option|
        option.directory == CompanyDirectory::Manual as i32).unwrap();
    assert_eq!(manual.kind, td::ValueSourceKind::Company as i32);
    assert_eq!(manual.value, "Manual entry");
    let payload = serde_json::json!({"id": 123, "identifiers": [{"value": "00123456"}],
        "fullNames": [{"value": "Server verified company"}], "extra": {"preserved": true}});
    let record = common::company_registry::parse_record(payload.clone()).unwrap();
    let service = CompaniesService::new(pool.clone()).unwrap();
    service
        .recent
        .lock()
        .unwrap()
        .push_back((Instant::now(), record.clone()));
    let mut selection = SelectCompanyRequest {
        directory: CompanyDirectory::SkCz.into(),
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
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM skcz_registry")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0);
    selection.preview = response.details;
    let response = service
        .select_company(authenticated(actor, selection.clone()))
        .await
        .unwrap()
        .into_inner();
    assert!(response.id > 0);
    assert!(!response.preview_changed);
    let (indexer, _receiver) = tokio::sync::mpsc::channel(16);
    let rows = crate::tables_data::grpc::TablesDataService {
        db_pool: db.clone(), indexer_tx: indexer,
    };
    use common::proto::komp_ac::tables_data::{self as data, tables_data_server::TablesData};
    let revision: i64 = sqlx::query_scalar("SELECT row_revision FROM company_directory WHERE id = $1")
        .bind(response.id).fetch_one(&pool).await.unwrap();
    assert_eq!(rows.put_table_data(authenticated(actor, data::PutTableDataRequest {
        profile_name: "company_test".into(), table_name: "company_directory".into(),
        id: response.id, expected_revision: revision,
        data: std::collections::HashMap::from([("name".into(), common::proto::komp_ac::common::CellValue {
            kind: Some(common::proto::komp_ac::common::cell_value::Kind::Text("Edited snapshot".into())),
        })]),
    })).await.unwrap_err().code(), tonic::Code::PermissionDenied);
    assert_eq!(rows.delete_table_data(authenticated(actor, data::DeleteTableDataRequest {
        profile_name: "company_test".into(), table_name: "company_directory".into(),
        record_id: response.id, expected_revision: revision,
    })).await.unwrap_err().code(), tonic::Code::PermissionDenied);
    let stored: serde_json::Value = sqlx::query_scalar(
        "SELECT payload FROM skcz_registry WHERE source = 1 AND source_id = '123'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(stored, payload);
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
    for (directory, source, id, country) in [
        (
            CompanyDirectory::SkCz,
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
            preview: Some(record.details.clone()),
        };
        let result = service
            .select_company(authenticated(actor, request.clone()))
            .await
            .unwrap()
            .into_inner();
        assert!(result.id > 0);
        let stored: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT payload FROM {} WHERE source = $1 AND source_id = $2",
            registry_table(source).unwrap()
        )))
        .bind(source as i32)
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(stored, record.payload);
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
        let other_directory = if directory == CompanyDirectory::SkCz {
            CompanyDirectory::International
        } else {
            CompanyDirectory::SkCz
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
