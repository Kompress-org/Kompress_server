use super::support::{configuration, configure, module_scope, profile_snapshot};
use super::*;

async fn registered_ids(db: &DatabaseContext, profile: &str) -> Vec<(i64, String)> {
    sqlx::query_as(
        "SELECT t.id, t.table_name FROM table_definitions t
         JOIN schemas p ON p.id = t.schema_id
         JOIN table_storage_bindings b ON b.table_definition_id = t.id
         WHERE p.name = $1 AND b.owner_module <> 'core' ORDER BY t.id",
    )
    .bind(profile)
    .fetch_all(db)
    .await
    .unwrap()
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn data_grants_do_not_authorize_module_configuration(pool: PgPool) {
    let (db, admin) = setup(&pool).await;
    let writer = lifecycle_writer(&pool).await;
    let service = TableDefinitionService::new(db.clone());
    let before = [
        profile_snapshot(&db, "first").await,
        profile_snapshot(&db, "second").await,
    ];
    for profile in ["first", "second", "global"] {
        assert_eq!(
            service
                .get_module_configuration(request(
                    writer,
                    td::GetModuleConfigurationRequest {
                        scope: module_scope(profile),
                    }
                ))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
        assert_eq!(
            configure(&db, writer, profile, &["exchange_rates"])
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
    }
    assert_eq!(profile_snapshot(&db, "first").await, before[0]);
    assert_eq!(profile_snapshot(&db, "second").await, before[1]);
    assert!(
        configuration(&db, admin, "global")
            .await
            .effective_modules
            .is_empty()
    );
    assert_eq!(
        configuration(&db, admin, "first").await.effective_modules,
        ["documents_text"]
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn invalid_configuration_requests_preserve_both_profiles(pool: PgPool) {
    let (db, admin) = setup(&pool).await;
    let db = DatabaseContext::new(db.pool().clone());
    let service = TableDefinitionService::new(db.clone());
    let before = [
        profile_snapshot(&db, "first").await,
        profile_snapshot(&db, "second").await,
    ];
    let cases = [
        (None, vec![], Code::InvalidArgument),
        (
            Some(td::ModuleScope { target: None }),
            vec![],
            Code::InvalidArgument,
        ),
        (module_scope(""), vec![], Code::InvalidArgument),
        (
            Some(td::ModuleScope {
                target: Some(td::module_scope::Target::ProfileName("public".into())),
            }),
            vec![],
            Code::InvalidArgument,
        ),
        (
            module_scope("first"),
            vec!["unknown_module"],
            Code::FailedPrecondition,
        ),
        (
            module_scope("first"),
            vec!["documents_text", "documents_text"],
            Code::InvalidArgument,
        ),
        (
            module_scope("first"),
            vec!["documents_text", "documents_typst"],
            Code::FailedPrecondition,
        ),
        (
            module_scope("global"),
            vec!["documents_text", "documents_typst"],
            Code::FailedPrecondition,
        ),
        (module_scope("missing"), vec![], Code::NotFound),
    ];
    for (scope, modules, expected) in cases {
        let error = service
            .set_module_configuration(request(
                admin,
                td::SetModuleConfigurationRequest {
                    data_access_updates: Vec::new(),
                    scope,
                    enabled_modules: modules.into_iter().map(str::to_string).collect(),
                    accounting_currency: String::new(),
                },
            ))
            .await
            .unwrap_err();
        assert_eq!(error.code(), expected, "{error}");
        assert_eq!(profile_snapshot(&db, "first").await, before[0]);
        assert_eq!(profile_snapshot(&db, "second").await, before[1]);
        assert!(
            configuration(&db, admin, "global")
                .await
                .selected_modules
                .is_empty()
        );
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn disconnecting_an_empty_profile_ignores_other_profiles_rows_and_preserves_registration_ids(
    pool: PgPool,
) {
    let (db, admin) = setup(&pool).await;
    let db = DatabaseContext::new(db.pool().clone());
    let second_row: i64 = sqlx::query_scalar(
        "INSERT INTO doc_runs (schema_id) SELECT id FROM schemas WHERE name = 'second' RETURNING id",
    ).fetch_one(&pool).await.unwrap();
    let (indexer, _receiver) = tokio::sync::mpsc::channel(32);
    let rows = TablesDataService {
        db_pool: db.clone(),
        indexer_tx: indexer,
    };
    let read = |profile: &str| data::GetTableDataRequest {
        profile_name: profile.into(),
        table_name: "doc_runs".into(),
        id: second_row,
    };
    let second_public = rows
        .get_table_data(request(admin, read("second")))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        rows.get_table_data(request(admin, read("first")))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    let second_before = profile_snapshot(&db, "second").await;
    let first_ids = registered_ids(&db, "first").await;
    assert!(!first_ids.is_empty());
    configure(&db, admin, "first", &[]).await.unwrap();
    assert!(
        configuration(&db, admin, "first")
            .await
            .effective_modules
            .is_empty()
    );
    assert_eq!(
        rows.get_table_data(request(admin, read("first")))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    assert_eq!(
        rows.get_table_data(request(admin, read("second")))
            .await
            .unwrap()
            .into_inner(),
        second_public
    );
    assert_eq!(profile_snapshot(&db, "second").await, second_before);
    let active: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM table_definitions WHERE id = ANY($1) AND deleted = FALSE",
    )
    .bind(first_ids.iter().map(|(id, _)| *id).collect::<Vec<_>>())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(active, 0);
    let core_tables: Vec<String> = sqlx::query_scalar(
        "SELECT t.table_name FROM table_definitions t
         JOIN schemas p ON p.id = t.schema_id
         JOIN table_storage_bindings b ON b.table_definition_id = t.id
         WHERE p.name = 'first' AND b.owner_module = 'core' AND t.deleted = FALSE ORDER BY t.table_name",
    ).fetch_all(&pool).await.unwrap();
    assert_eq!(core_tables, ["quantity_ledger"]);
    for modules in [
        &["documents_text"][..],
        &["documents_text"][..],
        &["documents_typst"][..],
    ] {
        configure(&db, admin, "first", modules).await.unwrap();
        assert_eq!(registered_ids(&db, "first").await, first_ids);
        assert_eq!(
            configuration(&db, admin, "first").await.effective_modules,
            modules
        );
        assert_eq!(
            rows.get_table_data_count(request(
                admin,
                data::GetTableDataCountRequest {
                    profile_name: "first".into(),
                    table_name: "doc_runs".into(),
                }
            ))
            .await
            .unwrap()
            .into_inner()
            .count,
            0
        );
        assert_eq!(profile_snapshot(&db, "second").await, second_before);
    }
    assert_eq!(
        rows.get_table_data(request(admin, read("first")))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    assert_eq!(
        rows.get_table_data(request(admin, read("second")))
            .await
            .unwrap()
            .into_inner(),
        second_public
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn failed_module_replacement_keeps_the_previous_module_and_its_catalog(pool: PgPool) {
    let (db, admin) = setup(&pool).await;
    sqlx::query(
        "INSERT INTO doc_runs (schema_id) SELECT id FROM schemas WHERE name = 'first'",
    )
    .execute(&pool)
    .await
    .unwrap();
    let before = [
        profile_snapshot(&db, "first").await,
        profile_snapshot(&db, "second").await,
    ];
    for modules in [&[][..], &["documents_typst"][..], &["exchange_rates"][..]] {
        assert_eq!(
            configure(&db, admin, "first", modules)
                .await
                .unwrap_err()
                .code(),
            Code::FailedPrecondition
        );
        assert_eq!(
            configuration(&db, admin, "first").await.effective_modules,
            ["documents_text"]
        );
        assert_eq!(profile_snapshot(&db, "first").await, before[0]);
        assert_eq!(profile_snapshot(&db, "second").await, before[1]);
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn defaults_are_copied_once_and_new_profiles_can_disable_them(pool: PgPool) {
    let (db, admin) = setup(&pool).await;
    server::app::install_exchange_rate_sources().unwrap();
    configure(&db, admin, "global", &["exchange_rates", "documents_typst"])
        .await
        .unwrap();
    let first = configure(&db, admin, "first", &[]).await.unwrap();
    assert!(first.effective_modules.is_empty());
    configure(&db, admin, "second", &["documents_text", "exchange_rates"])
        .await
        .unwrap();
    server::table_definition::post_table_definition(
        &db,
        td::PostTableDefinitionRequest {
            profile_name: "future".into(),
            table_name: "notes".into(),
            accounting_currency: "EUR".into(),
            rate_source_id: "ecb".into(),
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
    let future_ids = registered_ids(&db, "future").await;
    assert!(future_ids.iter().any(|(_, table)| table == "doc_runs"));
    assert!(
        future_ids
            .iter()
            .any(|(_, table)| table == "conversions")
    );
    configure(&db, admin, "global", &[]).await.unwrap();
    assert!(
        configuration(&db, admin, "first")
            .await
            .effective_modules
            .is_empty()
    );
    assert_eq!(
        configuration(&db, admin, "second").await.effective_modules,
        ["exchange_rates", "documents_text"]
    );
    assert_eq!(
        configuration(&db, admin, "future").await.effective_modules,
        ["exchange_rates", "documents_typst"]
    );
    configure(&db, admin, "global", &["exchange_rates", "documents_typst"])
        .await
        .unwrap();
    configure(&db, admin, "future", &[]).await.unwrap();
    assert!(
        configuration(&db, admin, "future")
            .await
            .effective_modules
            .is_empty()
    );
    server::table_definition::post_table_definition(
        &db,
        td::PostTableDefinitionRequest {
            profile_name: "future".into(),
            table_name: "more_notes".into(),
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
    assert!(
        configuration(&db, admin, "future")
            .await
            .effective_modules
            .is_empty()
    );
    let local_ids = registered_ids(&db, "second").await;
    server::db::migrate(&pool).await.unwrap();
    assert_eq!(registered_ids(&db, "second").await, local_ids);
    assert!(
        configuration(&db, admin, "future")
            .await
            .effective_modules
            .is_empty()
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn changing_defaults_does_not_touch_existing_profiles_even_with_conflicting_tables(
    pool: PgPool,
) {
    let (db, admin) = setup(&pool).await;
    server::db::migrate_modules(&pool, &["exchange_rates".into()])
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO table_definitions (schema_id, table_name, table_kind, columns, indexes, deleted)
         SELECT id, 'conversions', 'system_locked', '[]', '[]', TRUE FROM schemas WHERE name = 'second'",
    ).execute(&pool).await.unwrap();
    let before = [
        profile_snapshot(&db, "first").await,
        profile_snapshot(&db, "second").await,
    ];
    configure(&db, admin, "global", &["exchange_rates"])
        .await
        .unwrap();
    assert_eq!(
        configuration(&db, admin, "global").await.selected_modules,
        ["exchange_rates"]
    );
    for (index, profile) in ["first", "second"].into_iter().enumerate() {
        assert_eq!(
            configuration(&db, admin, profile).await.effective_modules,
            ["documents_text"]
        );
        assert_eq!(profile_snapshot(&db, profile).await, before[index]);
    }
    assert!(
        !registered_ids(&db, "first")
            .await
            .iter()
            .any(|(_, table)| table == "conversions")
    );
    assert!(
        sqlx::query_scalar::<_, bool>(
            "SELECT to_regclass('public.conversions') IS NOT NULL"
        )
        .fetch_one(&pool)
        .await
        .unwrap()
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn registration_rejects_disabled_owners_and_mismatched_profiles_without_side_effects(
    pool: PgPool,
) {
    let (db, admin) = setup(&pool).await;
    configure(&db, admin, "first", &[]).await.unwrap();
    sqlx::query("CREATE TABLE public.registration_probe (id BIGSERIAL PRIMARY KEY, profile_id BIGINT NOT NULL, value TEXT)")
        .execute(&pool).await.unwrap();
    let exposure = ExposedTable::shared("registration_probe")
        .scope_by_profile("profile_id")
        .catalog_managed();
    let first: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = 'first'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let second: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = 'second'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let before = [
        profile_snapshot(&db, "first").await,
        profile_snapshot(&db, "second").await,
    ];
    for (owner, id, profile, code) in [
        ("documents_text", first, "first", Code::FailedPrecondition),
        ("unknown_module", second, "second", Code::InvalidArgument),
        ("documents_text", first, "second", Code::InvalidArgument),
    ] {
        let mut tx = db.begin().await.unwrap();
        let error = registration::register_exposed(&mut tx, owner, id, profile, &exposure)
            .await
            .unwrap_err();
        assert_eq!(error.code(), code, "{error}");
        tx.rollback().await.unwrap();
        assert_eq!(profile_snapshot(&db, "first").await, before[0]);
        assert_eq!(profile_snapshot(&db, "second").await, before[1]);
    }
    let columns: Vec<String> = sqlx::query_scalar(
        "SELECT column_name FROM information_schema.columns WHERE table_schema = 'public' AND table_name = 'registration_probe' ORDER BY ordinal_position",
    ).fetch_all(&pool).await.unwrap();
    assert_eq!(columns, ["id", "profile_id", "value"]);
    let registered = attach_exposed(&db, "second", &exposure).await;
    assert!(
        registered_ids(&db, "second")
            .await
            .iter()
            .any(|(id, _)| *id == registered)
    );
    assert_eq!(profile_snapshot(&db, "first").await, before[0]);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn accounting_cannot_be_enabled_for_global(pool: PgPool) {
    let (db, actor) = super::setup(&pool).await;
    let error = super::set_modules(&db, actor, "global", &["accounting"])
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument);
    assert_eq!(error.message(), "Accounting belongs to an individual profile");
}
