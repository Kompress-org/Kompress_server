use super::*;
use common::proto::komp_ac::companies::{companies_server::Companies, *};
use server::modules::companies::grpc::CompaniesService;

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn companies_verify_manual_sources_isolate_profiles_and_preserve_selected_details(
    pool: PgPool,
) {
    let (db, actor) = setup(&pool).await;
    for profile in ["first", "second"] {
        set_modules(&db, actor, profile, &["companies"])
            .await
            .unwrap();
    }
    let (indexer, _receiver) = tokio::sync::mpsc::channel(16);
    let id = server::tables_data::post_table_data(
        &db,
        data::PostTableDataRequest {
            profile_name: "first".into(),
            table_name: "manual_companies".into(),
            data: HashMap::from([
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
    let service = CompaniesService::new(pool.clone()).unwrap();
    let search = |profile: &str| SearchCompaniesRequest {
        profile_name: profile.into(),
        query: "Manual".into(),
        registry_lookup: RegistryLookup::SavedOnly.into(),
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
    assert_eq!(suggestion.key.unwrap().id, id);
    let mut selection = SelectCompanyRequest {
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
    sqlx::query("UPDATE manual_companies SET address = 'New address' WHERE id = $1")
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
    assert_ne!(first.id, second.id);
    let previous: String =
        sqlx::query_scalar("SELECT address FROM company_selections WHERE id = $1")
            .bind(first.id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(previous, "Original address");

    server::table_definition::post_table_definition(
        &db,
        td::PostTableDefinitionRequest {
            profile_name: "first".into(),
            table_name: "orders".into(),
            columns: vec![
                td::ColumnDefinition {
                    name: "Company".into(),
                    field_type: "link(company_selections)".into(),
                    ..Default::default()
                },
                td::ColumnDefinition {
                    name: "Company name".into(),
                    linked_value: Some(td::LinkedValueDefinition {
                        link_column: "Company".into(),
                        source_column: "name".into(),
                    }),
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
            data: HashMap::from([("Company".into(), text(&first.id.to_string()))]),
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
    server::tables_data::post_table_data(
        &db,
        data::PostTableDataRequest {
            profile_name: "first".into(),
            table_name: "orders".into(),
            data: HashMap::new(),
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
                table_name: "company_selections".into(),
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
