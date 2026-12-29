use super::runtime::configuration::*;
use super::runtime::selection::*;
use crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::db::DatabaseContext;
use common::proto::kompress::table_definition::{
    ColumnDefinition, ExportProfileBlueprintRequest, GetModuleConfigurationRequest, ImportProfileBlueprintRequest,
    ModuleScope as ProtoScope, PlanProfileBlueprintImportRequest, PostTableDefinitionRequest,
    SetModuleConfigurationRequest, module_scope,
};
use std::time::Duration;

fn scope(name: &str) -> Option<ProtoScope> {
    Some(if name == GLOBAL_SCHEMA_NAME {
        ModuleScope::Defaults.to_proto()
    } else {
        ModuleScope::Profile(name.into()).to_proto()
    })
}

fn request(name: &str, modules: &[&str]) -> SetModuleConfigurationRequest {
    SetModuleConfigurationRequest {
        data_access_updates: Vec::new(),
        accounting_currency: String::new(),
        scope: scope(name),
        enabled_modules: modules.iter().map(|id| (*id).into()).collect(),
    }
}

/// Starts like the server: the tables of every module exist, and no year uses a module yet.
async fn setup(pool: &sqlx::PgPool) {
    crate::app::install_exchange_rate_sources().unwrap();
    crate::db::migrate(pool).await.unwrap();
    sqlx::query("INSERT INTO schemas (name) VALUES ('first'), ('second')")
        .execute(pool)
        .await
        .unwrap();
}

/// The module tables a year has. The tables themselves always exist, a year gets them with the module.
async fn module_tables(pool: &sqlx::PgPool, profile: &str) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT definition.table_name FROM active_table_definitions definition
         JOIN schemas profile ON profile.id = definition.schema_id
         JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         WHERE profile.name = $1 ORDER BY definition.table_name",
    ).bind(profile).fetch_all(pool).await.unwrap()
}

#[sqlx::test(migrations = false)]
async fn module_data_grants_are_explicit_scoped_and_revocable(pool: sqlx::PgPool) {
    use super::runtime::{Module, data_access};
    use crate::modules::accounting::data_exports::PERIOD_BALANCES;
    use common::proto::kompress::table_definition::{
        ModuleDataAccessDecision, ModuleDataAccessUpdate,
    };
    setup(&pool).await;
    let db = DatabaseContext::uncached(pool.clone());
    let modules = ["accounting", "financial_reports_basic"];
    let mut selection = request("first", &modules);
    selection.accounting_currency = "EUR".into();
    let pending = set_configuration(&db, selection.clone()).await.unwrap();
    assert_eq!(pending.data_access_requests.len(), 6);
    assert!(
        pending
            .data_access_requests
            .iter()
            .all(|request| !request.granted)
    );
    assert!(!pending.data_access_requests[0].granted);
    async fn read(pool: &sqlx::PgPool, profile: &str) -> Result<(), tonic::Status> {
        let mut tx = pool.begin().await.unwrap();
        let result = data_access::require_on(
            &mut tx,
            Module::FinancialReports(crate::modules::financial_reports_basic::ReportsCapability),
            profile,
            PERIOD_BALANCES.id(),
        )
        .await;
        tx.rollback().await.unwrap();
        result
    }
    assert_eq!(
        read(&pool, "first").await.unwrap_err().code(),
        tonic::Code::PermissionDenied
    );
    sqlx::query(
        "INSERT INTO module_data_grants (schema_id, requesting_module, providing_module, export_name, export_version)
         SELECT id, 'financial_reports_basic', provider, 'period_balances', version
         FROM schemas CROSS JOIN (VALUES ('accounting', 2::BIGINT), ('exchange_rates', 1::BIGINT)) AS unrelated(provider, version)
         WHERE name = 'first'",
    ).execute(&pool).await.unwrap();
    assert_eq!(
        read(&pool, "first").await.unwrap_err().code(),
        tonic::Code::PermissionDenied
    );
    let update = |decision: ModuleDataAccessDecision| ModuleDataAccessUpdate {
        requesting_module: "financial_reports_basic".into(),
        export_id: Some(
            crate::modules::accounting::data_exports::PERIOD_BALANCES
                .id()
                .to_proto(),
        ),
        decision: decision.into(),
    };
    selection.data_access_updates = vec![update(ModuleDataAccessDecision::Allow)];
    assert!(
        set_configuration(&db, selection.clone())
            .await
            .unwrap()
            .data_access_requests[0]
            .granted
    );
    let grants: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM module_data_grants")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        grants, 1,
        "Saving removes grants for undeclared exports and old versions"
    );
    read(&pool, "first").await.unwrap();
    read(&pool, "first").await.unwrap();
    selection.data_access_updates.clear();
    assert!(
        set_configuration(&db, selection.clone())
            .await
            .unwrap()
            .data_access_requests[0]
            .granted
    );

    set_configuration(&db, request("second", &["accounting"]))
        .await
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    copy_selection(&mut tx, "first", "second").await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        read(&pool, "second").await.unwrap_err().code(),
        tonic::Code::PermissionDenied
    );
    selection.data_access_updates = vec![update(ModuleDataAccessDecision::Revoke)];
    assert!(
        !set_configuration(&db, selection.clone())
            .await
            .unwrap()
            .data_access_requests[0]
            .granted
    );
    assert_eq!(
        read(&pool, "first").await.unwrap_err().code(),
        tonic::Code::PermissionDenied
    );

    selection.data_access_updates = vec![update(ModuleDataAccessDecision::Allow)];
    set_configuration(&db, selection.clone()).await.unwrap();
    set_configuration(&db, request("first", &["accounting"]))
        .await
        .unwrap();
    selection.data_access_updates.clear();
    assert!(
        !set_configuration(&db, selection)
            .await
            .unwrap()
            .data_access_requests[0]
            .granted
    );
    assert_eq!(
        read(&pool, "first").await.unwrap_err().code(),
        tonic::Code::PermissionDenied
    );
    let mut defaults = request("global", &modules);
    defaults.data_access_updates = vec![update(ModuleDataAccessDecision::Allow)];
    assert_eq!(
        set_configuration(&db, defaults).await.unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    let mut missing = request("future", &modules);
    missing.data_access_updates = vec![update(ModuleDataAccessDecision::Allow)];
    assert_eq!(
        set_configuration(&db, missing).await.unwrap_err().code(),
        tonic::Code::NotFound
    );
}

#[test]
fn module_data_permissions_reject_invalid_or_undeclared_decisions() {
    use common::proto::kompress::table_definition::{
        ModuleDataAccessDecision, ModuleDataAccessUpdate,
    };
    let selected = super::registry()
        .selected(&["accounting".into(), "financial_reports_basic".into()])
        .unwrap();
    let valid = ModuleDataAccessUpdate {
        requesting_module: "financial_reports_basic".into(),
        export_id: Some(
            crate::modules::accounting::data_exports::PERIOD_BALANCES
                .id()
                .to_proto(),
        ),
        decision: ModuleDataAccessDecision::Allow.into(),
    };
    assert!(super::runtime::data_access::parse_updates(vec![valid.clone()], &selected).is_ok());
    for invalid in [
        ModuleDataAccessUpdate {
            requesting_module: "accounting".into(),
            ..valid.clone()
        },
        ModuleDataAccessUpdate {
            requesting_module: "unknown".into(),
            ..valid.clone()
        },
        ModuleDataAccessUpdate {
            export_id: None,
            ..valid.clone()
        },
        ModuleDataAccessUpdate {
            export_id: Some(
                common::proto::kompress::table_definition::ModuleDataExportId {
                    version: 0,
                    ..valid.export_id.clone().unwrap()
                },
            ),
            ..valid.clone()
        },
        ModuleDataAccessUpdate {
            export_id: Some(
                common::proto::kompress::table_definition::ModuleDataExportId {
                    version: 2,
                    ..valid.export_id.clone().unwrap()
                },
            ),
            ..valid.clone()
        },
        ModuleDataAccessUpdate {
            export_id: Some(
                common::proto::kompress::table_definition::ModuleDataExportId {
                    providing_module: "exchange_rates".into(),
                    ..valid.export_id.clone().unwrap()
                },
            ),
            ..valid.clone()
        },
        ModuleDataAccessUpdate {
            export_id: Some(
                common::proto::kompress::table_definition::ModuleDataExportId {
                    name: "unregistered".into(),
                    ..valid.export_id.clone().unwrap()
                },
            ),
            ..valid.clone()
        },
        ModuleDataAccessUpdate {
            decision: 0,
            ..valid.clone()
        },
        ModuleDataAccessUpdate {
            decision: 999,
            ..valid.clone()
        },
    ] {
        assert!(super::runtime::data_access::parse_updates(vec![invalid], &selected).is_err());
    }
    assert!(
        super::runtime::data_access::parse_updates(vec![valid.clone(), valid.clone()], &selected)
            .is_err()
    );
    let without_reports = super::registry().selected(&["accounting".into()]).unwrap();
    assert!(super::runtime::data_access::parse_updates(vec![valid], &without_reports).is_err());
    let without_provider = super::registry()
        .selected(&["financial_reports_basic".into()])
        .unwrap();
    assert!(without_provider.validate_dependencies().is_err());
}

#[test]
fn scope_requires_an_explicit_valid_target() {
    assert!(ModuleScope::from_proto(None).is_err());
    assert_eq!(
        ModuleScope::from_proto(scope("global")).unwrap(),
        ModuleScope::Defaults
    );
    assert_eq!(
        ModuleScope::from_proto(scope("first")).unwrap(),
        ModuleScope::Profile("first".into())
    );
    let global = Some(ProtoScope {
        target: Some(module_scope::Target::ProfileName("global".into())),
    });
    assert_eq!(
        ModuleScope::from_proto(global).unwrap(),
        ModuleScope::Profile("global".into())
    );
}

#[sqlx::test(migrations = false)]
async fn document_modules_are_opt_in_profile_alternatives_and_share_migrations(pool: sqlx::PgPool) {
    setup(&pool).await;
    let db = DatabaseContext::uncached(pool.clone());
    assert!(module_tables(&pool, "first").await.is_empty());
    assert!(
        crate::documents::list_enabled_document_templates(&pool, "first")
            .await
            .is_err()
    );
    set_configuration(&db, request("global", &["documents_typst"]))
        .await
        .unwrap();
    assert!(for_profile(&pool, "first").await.unwrap().ids().is_empty());
    assert!(
        set_configuration(
            &db,
            request("first", &["documents_typst", "documents_text"])
        )
        .await
        .is_err()
    );
    set_configuration(&db, request("first", &["documents_typst"]))
        .await
        .unwrap();
    assert!(module_tables(&pool, "first").await.contains(&"doc_runs".into()));
    assert!(module_tables(&pool, "second").await.is_empty());
    set_configuration(&db, request("second", &["documents_text"]))
        .await
        .unwrap();
    crate::db::migrate(&pool).await.unwrap();
    let shared: bool = sqlx::query_scalar(
        "SELECT to_regclass('public._sqlx_migrations_documents') IS NOT NULL
            AND to_regclass('public._sqlx_migrations_documents_typst') IS NULL
            AND to_regclass('public._sqlx_migrations_documents_text') IS NULL
            AND to_regclass('doc_runs') IS NOT NULL
            AND to_regclass('first.doc_runs') IS NULL
            AND to_regclass('second.doc_runs') IS NULL",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(shared);
    set_configuration(&db, request("first", &[])).await.unwrap();
    assert!(
        crate::documents::list_enabled_document_templates(&pool, "first")
            .await
            .is_err()
    );
    set_configuration(&db, request("first", &["documents_text"]))
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO doc_runs (schema_id) SELECT id FROM schemas WHERE name = 'first'",
    )
    .execute(&pool)
    .await
    .unwrap();
    let error = set_configuration(&db, request("first", &[]))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(
        set_configuration(&db, request("first", &["documents_typst"]))
            .await
            .is_err()
    );
    assert_eq!(
        for_profile(&pool, "first").await.unwrap().ids(),
        ["documents_text"]
    );
}

#[sqlx::test(migrations = false)]
async fn defaults_do_not_enable_existing_profiles_or_override_local_selection(pool: sqlx::PgPool) {
    setup(&pool).await;
    let db = DatabaseContext::new(pool.clone());
    set_configuration(&db, request("global", &["exchange_rates"]))
        .await
        .unwrap();
    assert!(for_profile(&pool, "first").await.unwrap().ids().is_empty());
    assert!(for_schema(&pool, 3).await.unwrap().ids().is_empty());
    assert!(
        for_profile(&pool, "future_profile")
            .await
            .unwrap()
            .ids()
            .is_empty()
    );
    let preview = get_configuration(
        &db,
        common::proto::kompress::table_definition::GetModuleConfigurationRequest {
            scope: scope("future_profile"),
        },
    )
    .await
    .unwrap();
    assert_eq!(preview.selected_modules, ["exchange_rates"]);
    assert_eq!(
        set_configuration(&db, request("future_profile", &[]))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::NotFound
    );
    set_configuration(&db, request("first", &["exchange_rates"]))
        .await
        .unwrap();
    let config = set_configuration(&db, request("first", &[])).await.unwrap();
    assert!(config.selected_modules.is_empty());
    assert!(config.effective_modules.is_empty());
    set_configuration(&db, request("second", &["exchange_rates"]))
        .await
        .unwrap();
    set_configuration(&db, request("global", &[]))
        .await
        .unwrap();
    assert!(for_profile(&pool, "first").await.unwrap().ids().is_empty());
    assert_eq!(
        for_profile(&pool, "second").await.unwrap().ids(),
        ["exchange_rates"]
    );
}

#[sqlx::test(migrations = false)]
async fn invalid_or_in_use_selection_changes_leave_configuration_unchanged(pool: sqlx::PgPool) {
    setup(&pool).await;
    sqlx::query("UPDATE schemas SET accounting_currency = 'EUR' WHERE name = 'first'")
        .execute(&pool)
        .await
        .unwrap();
    let db = DatabaseContext::new(pool.clone());
    set_configuration(&db, request("first", &["accounting"]))
        .await
        .unwrap();
    assert!(
        set_configuration(&db, request("first", &["unknown"]))
            .await
            .is_err()
    );
    assert!(
        set_configuration(&db, request("first", &["accounting", "accounting"]))
            .await
            .is_err()
    );
    crate::table_definition::post_table_definition(
        &db,
        common::proto::kompress::table_definition::PostTableDefinitionRequest {
            profile_name: "first".into(),
            table_name: "accounts".into(),
            columns: vec![common::proto::kompress::table_definition::ColumnDefinition {
                name: "account".into(),
                field_type: "ACCOUNT".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let table_id: i64 = sqlx::query_scalar(
        "SELECT definition.id FROM active_table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = 'first' AND definition.table_name = 'ledger_accounts'",
    ).fetch_one(&pool).await.unwrap();
    assert_eq!(
        for_table(&pool, table_id).await.unwrap().ids(),
        ["accounting"]
    );
    let error = set_configuration(&db, request("first", &[]))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        for_profile(&pool, "first").await.unwrap().ids(),
        ["accounting"]
    );
}

#[sqlx::test(migrations = false)]
async fn transaction_selection_blocks_configuration_changes_until_completion(pool: sqlx::PgPool) {
    setup(&pool).await;
    let mut reader = pool.begin().await.unwrap();
    for_profile_on(&mut reader, "first").await.unwrap();
    let mut writer = pool.begin().await.unwrap();
    let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
        .bind(SELECTION_LOCK)
        .fetch_one(&mut *writer)
        .await
        .unwrap();
    assert!(!locked);
    reader.rollback().await.unwrap();
    let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
        .bind(SELECTION_LOCK)
        .fetch_one(&mut *writer)
        .await
        .unwrap();
    assert!(locked);
    writer.rollback().await.unwrap();
}

/// One setup of tables keeps the lock for up to a minute. Every page reads the modules.
#[sqlx::test(migrations = false)]
async fn reading_goes_on_during_a_setup_and_only_a_save_waits_for_it(pool: sqlx::PgPool) {
    setup(&pool).await;
    let db = DatabaseContext::new(pool.clone());
    let mut running = pool.begin().await.unwrap();
    lock_configuration(&mut running).await.unwrap();
    let reads = async {
        for_profile(&pool, "first").await.unwrap();
        for_profiles(&pool, &["first", "second"]).await.unwrap();
        get_configuration(&db, GetModuleConfigurationRequest { scope: scope("first") }).await.unwrap();
        let mut connection = pool.acquire().await.unwrap();
        for_profile_on(&mut connection, "first").await.unwrap();
    };
    tokio::time::timeout(Duration::from_secs(5), reads).await.expect("a read waited for the setup");

    let mut save = crate::tables_data::write_transaction::begin(&pool).await.unwrap();
    let mut waiting = Box::pin(for_profile_on(&mut save, "first"));
    assert!(tokio::time::timeout(Duration::from_millis(300), &mut waiting).await.is_err());
    running.rollback().await.unwrap();
    waiting.await.unwrap();
}

/// The table "notes" of "first" as a blueprint, ready to be set up in "second".
async fn notes_blueprint(db: &DatabaseContext, links: &[&str]) -> ImportProfileBlueprintRequest {
    notes_table(db, "notes", links).await;
    let blueprint_json = crate::table_definition::export_profile_blueprint(
        db,
        ExportProfileBlueprintRequest { profile_name: "first".into(), table_names: vec!["notes".into()] },
    )
    .await
    .unwrap()
    .blueprint_json;
    let plan = crate::table_definition::plan_profile_blueprint_import(
        db,
        PlanProfileBlueprintImportRequest {
            keep_existing_tables: vec![],
            target_profile_name: "second".into(),
            blueprint_json: blueprint_json.clone(),
        },
    )
    .await
    .unwrap();
    ImportProfileBlueprintRequest {
        keep_existing_tables: vec![],
        target_profile_name: "second".into(),
        blueprint_json,
        expected_plan_sha256: plan.plan_sha256,
    }
}

async fn notes_table(db: &DatabaseContext, name: &str, links: &[&str]) {
    let column = |name: &str, field_type: String| ColumnDefinition { name: name.into(), field_type, ..Default::default() };
    let mut columns = vec![column("Note", "text".into())];
    columns.extend(links.iter().map(|&target| column(target, format!("link({target})"))));
    let request = PostTableDefinitionRequest {
        profile_name: "first".into(),
        table_name: name.into(),
        columns,
        ..Default::default()
    };
    crate::table_definition::post_table_definition(db, request).await.unwrap();
}

/// Returns as soon as a setup has the lock of the module selection.
async fn setup_works(pool: &sqlx::PgPool) {
    while sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
        .bind(SELECTION_LOCK)
        .fetch_one(pool)
        .await
        .unwrap()
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[sqlx::test(migrations = false)]
async fn rows_stay_readable_until_a_blueprint_is_committed(pool: sqlx::PgPool) {
    setup(&pool).await;
    let db = DatabaseContext::new(pool.clone());
    let request = notes_blueprint(&db, &[]).await;
    let reading = crate::catalog::shared::read_plan_cache::read(&db).await;
    let importing = tokio::spawn({
        let db = db.clone();
        async move { crate::table_definition::import_profile_blueprint(&db, request, uuid::Uuid::nil()).await }
    });
    tokio::time::timeout(Duration::from_secs(20), setup_works(&pool)).await.expect("the setup waits for whoever reads rows");
    assert!(!importing.is_finished());
    drop(reading);
    assert!(importing.await.unwrap().unwrap().success);
}

/// Neither has a limit for locks here, so a circle would never end.
#[sqlx::test(migrations = false)]
async fn a_module_switch_and_a_new_table_during_a_setup_succeed_after_it(pool: sqlx::PgPool) {
    setup(&pool).await;
    let db = DatabaseContext::new(pool.clone());
    let request_blueprint = notes_blueprint(&db, &[]).await;
    // The lock of its destination keeps the setup in the middle of its work.
    let mut busy = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(20260903, hashtext('second'))").execute(&mut *busy).await.unwrap();
    let importing = Box::pin(crate::table_definition::import_profile_blueprint(&db, request_blueprint, uuid::Uuid::nil()));
    let others = Box::pin(async {
        setup_works(&pool).await;
        let switch = Box::pin(set_configuration(&db, request("first", &["exchange_rates"])));
        let table = Box::pin(notes_table(&db, "more_notes", &[]));
        let reader = async {
            // By now both of them wait.
            tokio::time::sleep(Duration::from_millis(500)).await;
            tokio::time::timeout(Duration::from_secs(5), crate::catalog::shared::read_plan_cache::read(&db))
                .await
                .expect("waiting for a setup stops the readers");
            busy.rollback().await.unwrap();
        };
        let (switched, (), ()) = tokio::join!(switch, table, reader);
        assert_eq!(switched.unwrap().selected_modules, ["exchange_rates"]);
    });
    let all = async { tokio::join!(importing, others) };
    let (imported, ()) = tokio::time::timeout(Duration::from_secs(60), all).await.expect("they wait for each other");
    assert!(imported.unwrap().success);
}

/// Every connection gives up after 300 ms here. A setup that already makes tables does not.
#[sqlx::test(migrations = false)]
async fn a_setup_keeps_its_work_while_somebody_saves_in_a_shared_table(
    options: sqlx::postgres::PgPoolOptions, connection: sqlx::postgres::PgConnectOptions,
) {
    let pool = options.connect_with(connection.options([("lock_timeout", "300ms")])).await.unwrap();
    setup(&pool).await;
    let db = DatabaseContext::new(pool.clone());
    let shared = PostTableDefinitionRequest {
        global: true,
        table_name: "codes".into(),
        columns: vec![ColumnDefinition { name: "Code".into(), field_type: "text".into(), ..Default::default() }],
        ..Default::default()
    };
    crate::table_definition::post_table_definition(&db, shared).await.unwrap();
    let blueprint = notes_blueprint(&db, &["codes"]).await;
    let mut save = pool.begin().await.unwrap();
    sqlx::query(r#"LOCK TABLE "global"."codes" IN ROW EXCLUSIVE MODE"#).execute(&mut *save).await.unwrap();
    let importing = Box::pin(crate::table_definition::import_profile_blueprint(&db, blueprint, uuid::Uuid::nil()));
    let saving = async {
        while !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))",
        ).fetch_one(&mut *save).await.unwrap() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
        save.rollback().await.unwrap();
    };
    let all = async { tokio::join!(importing, saving) };
    let (imported, ()) = tokio::time::timeout(Duration::from_secs(60), all).await.expect("the setup gave up before the save ended");
    assert!(imported.unwrap().success);
}

/// PostgreSQL does not notice that the person closed the application.
#[sqlx::test(migrations = false)]
async fn a_cancelled_setup_does_not_keep_others_from_saving(pool: sqlx::PgPool) {
    setup(&pool).await;
    let db = DatabaseContext::new(pool.clone());
    let blueprint = notes_blueprint(&db, &[]).await;
    let mut busy = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(20260903, hashtext('second'))").execute(&mut *busy).await.unwrap();
    let importing = tokio::spawn({
        let db = db.clone();
        async move { crate::table_definition::import_profile_blueprint(&db, blueprint, uuid::Uuid::nil()).await }
    });
    tokio::time::timeout(Duration::from_secs(20), setup_works(&pool)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    importing.abort();
    let free = async {
        while !sqlx::query_scalar::<_, bool>("SELECT pg_try_advisory_xact_lock_shared($1)")
            .bind(SELECTION_LOCK).fetch_one(&pool).await.unwrap()
        {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), free).await.expect("the cancelled setup still waits");
    busy.rollback().await.unwrap();
}

#[sqlx::test(migrations = false)]
async fn conversion_module_cannot_be_disabled_while_currency_sources_remain(pool: sqlx::PgPool) {
    setup(&pool).await;
    let db = DatabaseContext::new(pool.clone());
    assert!(module_tables(&pool, "first").await.is_empty());
    set_configuration(&db, request("first", &["exchange_rates"]))
        .await
        .unwrap();
    let tables = module_tables(&pool, "first").await;
    assert!(tables.contains(&"conversions".into()) && tables.contains(&"rate_evidence".into()), "{tables:?}");
    assert!(module_tables(&pool, "second").await.is_empty());
    let installed: bool = sqlx::query_scalar(
        r#"SELECT to_regclass('rate_imports') IS NOT NULL
            AND to_regclass('public._sqlx_migrations_exchange_rates') IS NOT NULL
            AND to_regclass('public.conversions') IS NOT NULL
            AND to_regclass('first.conversions') IS NULL
            AND to_regclass('public.rate_evidence') IS NOT NULL
            AND to_regclass('first.rate_evidence') IS NULL"#,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(installed);
    sqlx::query(
        "INSERT INTO rate_sources (schema_id, foreign_currency, source_id, is_default)
        VALUES (2, 'USD', 'ecb', TRUE)",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        set_configuration(&db, request("first", &[]))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM rate_sources WHERE schema_id = 2")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(count, 1);
    sqlx::query("DELETE FROM rate_sources WHERE schema_id = 2")
        .execute(&pool)
        .await
        .unwrap();
    set_configuration(&db, request("first", &[])).await.unwrap();
    let selected = for_profile(&pool, "first").await.unwrap();
    assert_eq!(
        selected.currency_conversion().err().unwrap().code(),
        tonic::Code::FailedPrecondition
    );
    let migrations: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM public._sqlx_migrations_exchange_rates")
            .fetch_one(&pool)
            .await
            .unwrap();
    set_configuration(&db, request("first", &["exchange_rates"]))
        .await
        .unwrap();
    let retained_migrations: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM public._sqlx_migrations_exchange_rates")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(retained_migrations, migrations);
}

#[sqlx::test(migrations = false)]
async fn migration_failure_leaves_module_selection_unchanged(pool: sqlx::PgPool) {
    setup(&pool).await;
    crate::db::migrate_modules(&pool, &["exchange_rates".into()])
        .await
        .unwrap();
    sqlx::query(
        "UPDATE public._sqlx_migrations_exchange_rates
        SET checksum = $1",
    )
    .bind(vec![0_u8])
    .execute(&pool)
    .await
    .unwrap();
    let db = DatabaseContext::new(pool.clone());
    let error = set_configuration(&db, request("first", &["exchange_rates"]))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Internal);
    assert!(for_profile(&pool, "first").await.unwrap().ids().is_empty());
    assert!(module_tables(&pool, "first").await.is_empty());
}

#[sqlx::test(migrations = false)]
async fn activation_failure_leaves_nothing_of_the_module_in_the_year(pool: sqlx::PgPool) {
    setup(&pool).await;
    // An older table of the year holds a name that the module needs.
    sqlx::query(
        "INSERT INTO table_definitions
            (schema_id, table_name, table_kind, columns, indexes, deleted)
        VALUES (2, 'conversions', 'system_locked', '[]', '[]', TRUE)",
    )
    .execute(&pool)
    .await
    .unwrap();
    let db = DatabaseContext::new(pool.clone());
    let error = set_configuration(&db, request("first", &["exchange_rates"]))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::AlreadyExists);
    assert!(for_profile(&pool, "first").await.unwrap().ids().is_empty());
    let left: Vec<String> = sqlx::query_scalar("SELECT table_name FROM table_definitions WHERE schema_id = 2")
        .fetch_all(&pool).await.unwrap();
    assert_eq!(left, ["conversions"]);
    // Without the older table the same switch works.
    sqlx::query("DELETE FROM table_definitions WHERE schema_id = 2").execute(&pool).await.unwrap();
    set_configuration(&db, request("first", &["exchange_rates"])).await.unwrap();
    assert_eq!(for_profile(&pool, "first").await.unwrap().ids(), ["exchange_rates"]);
    assert!(module_tables(&pool, "first").await.contains(&"conversions".into()));
}

#[sqlx::test(migrations = false)]
async fn accounting_activation_registers_empty_profile_scoped_catalogs(pool: sqlx::PgPool) {
    setup(&pool).await;
    sqlx::query("UPDATE schemas SET accounting_currency = 'EUR' WHERE name = 'first'")
        .execute(&pool)
        .await
        .unwrap();
    let db = DatabaseContext::new(pool.clone());
    for profile in ["first", "second"] {
        set_configuration(&db, request(profile, &["accounting"]))
            .await
            .unwrap();
    }
    crate::db::migrate(&pool).await.unwrap();
    for profile in ["first", "second"] {
        let tables: Vec<String> = sqlx::query_scalar(
            "SELECT definition.table_name FROM active_table_definitions definition
             JOIN schemas profile ON profile.id = definition.schema_id
             JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
             WHERE profile.name = $1 AND binding.owner_module = 'accounting'
             ORDER BY definition.table_name",
        ).bind(profile).fetch_all(&pool).await.unwrap();
        assert_eq!(
            tables,
            [
                "book_approvals",
                "closing_accounts",
                "denomination_balances",
                "fx_rules",
                "fx_runs",
                "journal_books",
                "journal_line_corrections",
                "journal_lines",
                "ledger_accounts",
                "period_balances",
                "periods",
                "pl_rules",
                "pl_transfers",
                "rounding_accounts",
                "rounding_rules",
                "transfer_policy_history",
                "transfer_settings",
            ]
        );
        set_configuration(&db, request(profile, &[])).await.unwrap();
        assert!(for_profile(&pool, profile).await.unwrap().ids().is_empty());
    }
}

#[sqlx::test(migrations = false)]
async fn default_accounting_requires_currency_only_when_a_definition_provisions_storage(
    pool: sqlx::PgPool,
) {
    setup(&pool).await;
    let db = DatabaseContext::new(pool.clone());
    set_configuration(&db, request("global", &["accounting"]))
        .await
        .unwrap();
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM table_definitions WHERE is_global = FALSE")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(count, 0);
    let mut table = common::proto::kompress::table_definition::PostTableDefinitionRequest {
        profile_name: "future".into(),
        table_name: "notes".into(),
        columns: vec![common::proto::kompress::table_definition::ColumnDefinition {
            name: "text".into(),
            field_type: "TEXT".into(),
            ..Default::default()
        }],
        row_display_columns: vec!["text".into()],
        ..Default::default()
    };
    crate::table_definition::post_table_definition(&db, table.clone())
        .await
        .unwrap();
    let unprovisioned: bool = sqlx::query_scalar(
        "SELECT accounting_currency IS NULL AND to_regclass('future.journal_books') IS NULL
         FROM schemas WHERE name = 'future'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(unprovisioned);
    table.table_name = "accounts".into();
    table.columns[0].field_type = "ACCOUNT".into();
    let error = crate::table_definition::post_table_definition(&db, table.clone())
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(error.message().contains("currency"));
    let rolled_back: bool = sqlx::query_scalar(
        "SELECT accounting_currency IS NULL
            AND to_regclass('future.journal_books') IS NULL
            AND to_regclass('future.accounts') IS NULL
         FROM schemas WHERE name = 'future'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(rolled_back);
    let mut settings = request("future", &["accounting"]);
    settings.accounting_currency = "EUR".into();
    set_configuration(&db, settings).await.unwrap();
    crate::table_definition::post_table_definition(&db, table)
        .await
        .unwrap();
    let installed: bool = sqlx::query_scalar(
        "SELECT accounting_currency = 'EUR'
            AND to_regclass('public.journal_books') IS NOT NULL
            AND to_regclass('future.journal_books') IS NULL
            AND to_regclass('public.ledger_accounts') IS NOT NULL
            AND to_regclass('future.ledger_accounts') IS NULL
            AND to_regclass('first.journal_books') IS NULL
            AND to_regclass('second.journal_books') IS NULL
            AND to_regclass('global.journal_books') IS NULL
         FROM schemas WHERE name = 'future'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(installed);
    let tables: Vec<(i64, String)> = sqlx::query_as(
        "SELECT id, table_name FROM table_definitions WHERE is_global = FALSE ORDER BY id",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    crate::db::migrate(&pool).await.unwrap();
    let retained: Vec<(i64, String)> = sqlx::query_as(
        "SELECT id, table_name FROM table_definitions WHERE is_global = FALSE ORDER BY id",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(retained, tables);
}

#[sqlx::test(migrations = false)]
async fn accounting_definition_conflict_rolls_back_provisioning(pool: sqlx::PgPool) {
    setup(&pool).await;
    sqlx::query("CREATE SCHEMA first")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO table_definitions (schema_id, table_name, table_kind, columns, indexes, deleted) VALUES (2, 'ledger_accounts', 'system_locked', '[]', '[]', TRUE)")
        .execute(&pool).await.unwrap();
    let db = DatabaseContext::new(pool.clone());
    let error = set_configuration(&db, request("first", &["accounting"]))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::AlreadyExists);
    assert!(for_profile(&pool, "first").await.unwrap().ids().is_empty());
    let state: bool = sqlx::query_scalar(
        "SELECT accounting_currency IS NULL
            AND to_regclass('first.journal_books') IS NULL
            AND to_regclass('first.accounts') IS NULL
         FROM schemas WHERE name = 'first'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(state);
    assert!(module_tables(&pool, "first").await.is_empty());
}

#[sqlx::test(migrations = false)]
async fn account_currency_is_provisioned_only_when_both_modules_are_enabled(pool: sqlx::PgPool) {
    use common::proto::kompress::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
    use common::proto::kompress::tables_data::PostTableDataRequest;
    use std::collections::HashMap;

    async fn currency_column(pool: &sqlx::PgPool, profile: &str) -> Option<(i64, String)> {
        sqlx::query_as(
            "SELECT column_definition.id, column_definition.physical_name
             FROM table_definition_columns column_definition
             JOIN profile_account_definitions catalogue ON catalogue.table_definition_id = column_definition.table_definition_id
             JOIN schemas profile ON profile.id = catalogue.schema_id
             WHERE profile.name = $1 AND column_definition.field_type = 'account_currency'",
        ).bind(profile).fetch_optional(pool).await.unwrap()
    }

    setup(&pool).await;
    let db = DatabaseContext::new(pool.clone());
    set_configuration(&db, request("second", &["exchange_rates"]))
        .await
        .unwrap();
    assert!(!module_tables(&pool, "second").await.contains(&"ledger_accounts".into()));
    assert!(currency_column(&pool, "second").await.is_none());

    for profile in ["first", "second"] {
        let modules = if profile == "first" {
            vec!["accounting"]
        } else {
            vec!["accounting", "exchange_rates"]
        };
        let mut configuration = request(profile, &modules);
        configuration.accounting_currency = "EUR".into();
        set_configuration(&db, configuration).await.unwrap();
        crate::table_definition::post_table_definition(
            &db,
            PostTableDefinitionRequest {
                profile_name: profile.into(),
                table_name: "accounts".into(),
                columns: vec![ColumnDefinition {
                    name: "code".into(),
                    field_type: "account".into(),
                    ..Default::default()
                }],
                row_display_columns: vec!["code".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(
            currency_column(&pool, profile).await.is_some(),
            profile == "second"
        );
    }

    let (indexer, _receiver) = tokio::sync::mpsc::channel(32);
    let inserted = crate::tables_data::post_table_data(
        &db,
        PostTableDataRequest {
            profile_name: "first".into(),
            table_name: "accounts".into(),
            data: common::cell_input::value_writes([(
                "code".into(),
                common::proto::kompress::common::CellValue {
                    kind: Some(common::proto::kompress::common::cell_value::Kind::Text("311".into())),
                },
            )]),
        },
        &indexer,
    )
    .await
    .unwrap();
    assert!(currency_column(&pool, "first").await.is_none());
    let schema_id: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = 'first'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut original_column = None;
    for enabled in [true, false, true] {
        let modules = if enabled {
            vec!["accounting", "exchange_rates"]
        } else {
            vec!["accounting"]
        };
        set_configuration(&db, request("first", &modules))
            .await
            .unwrap();
        let column = currency_column(&pool, "first").await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        crate::modules::accounting::periods::revaluation_setup::provision_currency(
            &mut tx, schema_id, "first",
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        assert_eq!(
            currency_column(&pool, "first").await.as_ref(),
            Some(&column)
        );
        if let Some(original) = &original_column {
            assert_eq!(&column, original);
        }
        let stored: serde_json::Value = sqlx::query_scalar(
            "SELECT to_jsonb(account) FROM first.accounts account WHERE id = $1",
        )
        .bind(inserted.inserted_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(stored[&column.1], "EUR");
        original_column = Some(column);
    }
}

#[sqlx::test(migrations = false)]
async fn conversion_columns_follow_module_selection_without_changing_stored_rows(
    pool: sqlx::PgPool,
) {
    use common::proto::kompress::table_definition::{
        ColumnDefinition, GeneratedColumnAlias, PostTableDefinitionRequest,
    };
    use common::proto::kompress::table_structure::{
        GetTableImportDescriptorRequest, GetTableStructureRequest,
    };
    use common::proto::kompress::tables_data::{
        SaveRowVersionRequest, GetTableDataRequest, GetTableDataVersionRequest,
        PostTableDataRequest, PutTableDataRequest,
    };
    use std::collections::HashMap;
    let text = |value: &str| common::proto::kompress::common::CellValue {
        kind: Some(common::proto::kompress::common::cell_value::Kind::Text(value.into())),
    };
    setup(&pool).await;
    sqlx::query("INSERT INTO schemas (name, accounting_currency) VALUES ('books', 'EUR')")
        .execute(&pool)
        .await
        .unwrap();
    let db = DatabaseContext::new(pool.clone());
    set_configuration(&db, request("books", &["accounting", "exchange_rates"]))
        .await
        .unwrap();
    crate::table_definition::post_table_definition(
        &db,
        PostTableDefinitionRequest {
            profile_name: "books".into(),
            table_name: "accounts".into(),
            accounting_currency: "EUR".into(),
            columns: vec![
                ColumnDefinition {
                    name: "code".into(),
                    field_type: "ACCOUNT".into(),
                    ..Default::default()
                },
                ColumnDefinition {
                    name: "note".into(),
                    field_type: "TEXT".into(),
                    ..Default::default()
                },
                ColumnDefinition {
                    name: "original_amount".into(),
                    field_type: "TEXT".into(),
                    ..Default::default()
                },
            ],
            generated_aliases: vec![GeneratedColumnAlias {
                generated_name: "Account currency".into(),
                alias: "Denomination".into(),
            }],
            row_display_columns: vec!["code".into(), "Denomination".into(), "note".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    crate::table_definition::post_table_definition(
        &db,
        PostTableDefinitionRequest {
            profile_name: "books".into(),
            table_name: "links".into(),
            columns: vec![ColumnDefinition {
                name: "entry".into(),
                field_type: "LINK(accounts)".into(),
                link_mode: common::proto::kompress::table_definition::LinkMode::Copied as i32,
                ..Default::default()
            }],
            row_display_columns: vec!["entry".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let (indexer, _receiver) = tokio::sync::mpsc::channel(32);
    let inserted = crate::tables_data::post_table_data(
        &db,
        PostTableDataRequest {
            profile_name: "books".into(),
            table_name: "accounts".into(),
            data: common::cell_input::value_writes([
                ("code".into(), text("311")),
                ("note".into(), text("before")),
                ("original_amount".into(), text("ordinary text")),
            ]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let linked = crate::tables_data::post_table_data(
        &db,
        PostTableDataRequest {
            profile_name: "books".into(),
            table_name: "links".into(),
            data: common::cell_input::value_writes([("entry".into(), crate::catalog::shared::cell::Cell::Link { id: inserted.inserted_id, version: None }.to_proto())]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let saved_version = crate::tables_data::save_row_version(
        &db,
        SaveRowVersionRequest {
            profile_name: "books".into(),
            table_name: "accounts".into(),
            id: inserted.inserted_id,
            expected_revision: inserted.row_revision,
        },
        actor,
    )
    .await
    .unwrap();
    crate::tables_data::put_table_data(
        &db,
        PutTableDataRequest {
            profile_name: "books".into(),
            table_name: "accounts".into(),
            id: inserted.inserted_id,
            data: common::cell_input::value_writes([("note".into(), text("after"))]),
            expected_revision: saved_version.row_revision,
        },
        &indexer,
    )
    .await
    .unwrap();
    let stored: serde_json::Value = sqlx::query_scalar(
        "SELECT to_jsonb(stored_row) FROM books.accounts stored_row WHERE id = $1",
    )
    .bind(inserted.inserted_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    let columns: Vec<(i64, String)> = sqlx::query_as(
        "SELECT column_definition.id, column_definition.physical_name
         FROM table_definition_columns column_definition
         JOIN table_definitions definition ON definition.id = column_definition.table_definition_id
         JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = 'books' ORDER BY column_definition.id",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    for enabled in [false, true, false, true] {
        let modules = if enabled {
            vec!["accounting", "exchange_rates"]
        } else {
            vec!["accounting"]
        };
        set_configuration(&db, request("books", &modules))
            .await
            .unwrap();
        let structure = crate::table_structure::get_table_structure(
            &pool,
            GetTableStructureRequest {
                profile_name: "books".into(),
                table_names: vec![
                    "accounts".into(),
                    "journal_lines".into(),
                    "journal_books".into(),
                ],
            },
        )
        .await
        .unwrap();
        assert_eq!(
            structure.table_structures["accounts"]
                .columns
                .iter()
                .any(|column| column.name == "Denomination"),
            enabled
        );
        assert!(
            structure.table_structures["accounts"]
                .columns
                .iter()
                .any(|column| column.name == "original_amount")
        );
        assert_eq!(
            structure.table_structures["journal_lines"]
                .columns
                .iter()
                .any(|column| column.name == "original_amount"),
            enabled
        );
        assert!(
            structure.table_structures["journal_lines"]
                .columns
                .iter()
                .any(|column| column.name == "amount")
        );
        assert!(
            structure.table_structures["journal_books"]
                .columns
                .iter()
                .any(|column| column.name == "currency")
        );
        let descriptor = crate::table_structure::get_table_import_descriptor(
            &pool,
            GetTableImportDescriptorRequest {
                profile_name: "books".into(),
                table_name: "accounts".into(),
            },
        )
        .await
        .unwrap();
        assert_eq!(
            descriptor
                .fields
                .iter()
                .any(|column| column.name == "Denomination"),
            enabled
        );
        let links_descriptor = crate::table_structure::get_table_import_descriptor(
            &pool,
            GetTableImportDescriptorRequest {
                profile_name: "books".into(),
                table_name: "links".into(),
            },
        )
        .await
        .unwrap();
        let entry = links_descriptor
            .fields
            .iter()
            .find(|column| column.name == "entry")
            .unwrap();
        assert_eq!(
            entry
                .link
                .as_ref()
                .unwrap()
                .target_row_display_columns
                .contains(&"Denomination".into()),
            enabled
        );
        let current = crate::tables_data::get_table_data(
            &db,
            GetTableDataRequest {
                profile_name: "books".into(),
                table_name: "accounts".into(),
                id: inserted.inserted_id,
            },
        )
        .await
        .unwrap();
        let saved =
            crate::tables_data::operations::get_table_data::get_table_data_version_for_timezone(
                &db,
                GetTableDataVersionRequest {
                    profile_name: "books".into(),
                    table_name: "accounts".into(),
                    id: inserted.inserted_id,
                    version: saved_version.saved_version,
                },
                "UTC",
            )
            .await
            .unwrap();
        for row in [&current, &saved] {
            assert_eq!(row.data.contains_key("Denomination"), enabled);
            assert_eq!(
                row.row_display_columns.contains(&"Denomination".into()),
                enabled
            );
            assert_eq!(row.row_display_columns.len(), row.row_display_values.len());
            assert_eq!(row.data["original_amount"], "ordinary text");
            if enabled {
                assert_eq!(row.data["Denomination"], "EUR");
            }
        }
        assert_eq!(current.data["note"], "after");
        assert_eq!(saved.data["note"], "before");
        let row = crate::tables_data::get_table_data(
            &db,
            GetTableDataRequest {
                profile_name: "books".into(),
                table_name: "links".into(),
                id: linked.inserted_id,
            },
        )
        .await
        .unwrap();
        let link = &row.resolved_links["entry"];
        assert_eq!(
            link.saved
                .as_ref()
                .unwrap()
                .data
                .contains_key("Denomination"),
            enabled
        );
        assert_eq!(
            link.newer
                .as_ref()
                .unwrap()
                .data
                .contains_key("Denomination"),
            enabled
        );
    }
    let retained: serde_json::Value = sqlx::query_scalar(
        "SELECT to_jsonb(stored_row) FROM books.accounts stored_row WHERE id = $1",
    )
    .bind(inserted.inserted_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(retained, stored);
    let column_ids: Vec<i64> = columns.iter().map(|(id, _)| *id).collect();
    let retained_columns: Vec<(i64, String)> = sqlx::query_as(
        "SELECT id, physical_name FROM table_definition_columns WHERE id = ANY($1) ORDER BY id",
    )
    .bind(&column_ids)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(retained_columns, columns);
}

#[sqlx::test(migrations = false)]
async fn existing_profile_currency_is_initialized_through_module_settings(pool: sqlx::PgPool) {
    setup(&pool).await;
    let db = DatabaseContext::uncached(pool.clone());
    let mut settings = request("first", &["accounting"]);
    settings.accounting_currency = "EUR".into();
    let configured = set_configuration(&db, settings.clone()).await.unwrap();
    assert_eq!(configured.accounting_currency, "EUR");
    assert!(
        configured
            .effective_modules
            .iter()
            .any(|module| module == "accounting")
    );
    assert_eq!(
        set_configuration(&db, settings.clone())
            .await
            .unwrap()
            .accounting_currency,
        "EUR"
    );
    settings.accounting_currency = "USD".into();
    assert_eq!(
        set_configuration(&db, settings).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        set_configuration(&db, request("first", &["accounting"]))
            .await
            .unwrap()
            .accounting_currency,
        "EUR"
    );
    let second: Option<String> =
        sqlx::query_scalar("SELECT accounting_currency FROM schemas WHERE name = 'second'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(second, None);

    for (profile, currency, code) in [
        ("global", "EUR", tonic::Code::InvalidArgument),
        ("second", "AAA", tonic::Code::InvalidArgument),
        ("missing", "EUR", tonic::Code::NotFound),
    ] {
        let mut settings = request(profile, &[]);
        settings.accounting_currency = currency.into();
        assert_eq!(
            set_configuration(&db, settings).await.unwrap_err().code(),
            code
        );
    }
}

#[sqlx::test(migrations = false)]
async fn single_entry_accounting_requires_the_profile_currency(pool: sqlx::PgPool) {
    setup(&pool).await;
    let db = DatabaseContext::uncached(pool.clone());
    let error = set_configuration(&db, request("first", &["single_entry_accounting"]))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(for_profile(&pool, "first").await.unwrap().ids().is_empty());
    let registered: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM table_storage_bindings binding
         JOIN table_definitions definition ON definition.id = binding.table_definition_id
         JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = 'first' AND binding.owner_module = 'single_entry_accounting'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(registered, 0);
}

#[sqlx::test(migrations = false)]
async fn copied_and_imported_profiles_keep_explicit_selections_instead_of_defaults(
    pool: sqlx::PgPool,
) {
    use common::proto::kompress::table_definition::{
        ColumnDefinition, CopyProfileRequest, ExportProfileBlueprintRequest,
        ImportProfileBlueprintRequest, PlanProfileBlueprintImportRequest,
        PostTableDefinitionRequest,
    };
    setup(&pool).await;
    crate::db::migrate(&pool).await.unwrap();
    let db = DatabaseContext::uncached(pool.clone());
    crate::table_definition::post_table_definition(
        &db,
        PostTableDefinitionRequest {
            profile_name: "first".into(),
            table_name: "notes".into(),
            columns: vec![ColumnDefinition {
                name: "note".into(),
                field_type: "text".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let blueprint = crate::table_definition::export_profile_blueprint(
        &db,
        ExportProfileBlueprintRequest {
            profile_name: "first".into(),
            table_names: vec!["notes".into()],
        },
    )
    .await
    .unwrap();
    set_configuration(&db, request("global", &["documents_typst"]))
        .await
        .unwrap();
    crate::table_definition::copy_profile(
        &db,
        CopyProfileRequest {
            source_profile_name: "first".into(),
            target_profile_name: "copied".into(),
            table_names: vec!["notes".into()],
        },
    )
    .await
    .unwrap();
    let plan = crate::table_definition::plan_profile_blueprint_import(
        &db,
        PlanProfileBlueprintImportRequest {
            keep_existing_tables: vec![],
            target_profile_name: "imported".into(),
            blueprint_json: blueprint.blueprint_json.clone(),
        },
    )
    .await
    .unwrap();
    assert!(plan.can_import);
    crate::table_definition::import_profile_blueprint(
        &db,
        ImportProfileBlueprintRequest {
            keep_existing_tables: vec![],
            target_profile_name: "imported".into(),
            blueprint_json: blueprint.blueprint_json,
            expected_plan_sha256: plan.plan_sha256,
        },
        uuid::Uuid::nil(),
    )
    .await
    .unwrap();
    for profile in ["first", "copied", "imported"] {
        assert!(for_profile(&pool, profile).await.unwrap().ids().is_empty());
    }
}

#[sqlx::test(migrations = false)]
async fn failed_profile_creation_does_not_leave_default_selections(pool: sqlx::PgPool) {
    use common::proto::kompress::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
    setup(&pool).await;
    crate::db::migrate(&pool).await.unwrap();
    let db = DatabaseContext::uncached(pool.clone());
    set_configuration(&db, request("global", &["accounting"]))
        .await
        .unwrap();
    let error = crate::table_definition::post_table_definition(
        &db,
        PostTableDefinitionRequest {
            profile_name: "failed_creation".into(),
            table_name: "accounts".into(),
            columns: vec![ColumnDefinition {
                name: "account".into(),
                field_type: "account".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(error.message().contains("currency"));
    let absent: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS (SELECT 1 FROM schemas WHERE name = 'failed_creation')
            AND NOT EXISTS (SELECT 1 FROM profile_modules WHERE scope_name = 'failed_creation')",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(absent);
}

#[sqlx::test(migrations = false)]
async fn global_profile_selection_is_independent_of_local_profiles_and_defaults(
    pool: sqlx::PgPool,
) {
    setup(&pool).await;
    let db = DatabaseContext::uncached(pool.clone());
    set_configuration(&db, request("global", &["documents_typst"]))
        .await
        .unwrap();
    let mut global = request("global", &["exchange_rates"]);
    global.scope = Some(ProtoScope {
        target: Some(module_scope::Target::ProfileName("global".into())),
    });
    let configured = set_configuration(&db, global.clone()).await.unwrap();
    assert_eq!(configured.selected_modules, ["exchange_rates"]);
    let schema_id: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = 'global'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        for_schema(&pool, schema_id).await.unwrap().ids(),
        ["exchange_rates"]
    );
    crate::table_definition::post_table_definition(
        &db,
        common::proto::kompress::table_definition::PostTableDefinitionRequest {
            global: true,
            table_name: "global_notes".into(),
            columns: vec![common::proto::kompress::table_definition::ColumnDefinition {
                name: "note".into(),
                field_type: "text".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let table_id: i64 = sqlx::query_scalar(
        "SELECT id FROM active_table_definitions WHERE schema_id = $1 AND table_name = 'global_notes'",
    )
    .bind(schema_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        for_table(&pool, table_id).await.unwrap().ids(),
        ["exchange_rates"]
    );
    assert!(for_profile(&pool, "first").await.unwrap().ids().is_empty());
    assert!(for_profile(&pool, "future").await.unwrap().ids().is_empty());
    let defaults = get_configuration(
        &db,
        common::proto::kompress::table_definition::GetModuleConfigurationRequest {
            scope: scope("global"),
        },
    )
    .await
    .unwrap();
    assert_eq!(defaults.selected_modules, ["documents_typst"]);
    global.enabled_modules.clear();
    assert!(
        set_configuration(&db, global)
            .await
            .unwrap()
            .selected_modules
            .is_empty()
    );
    assert!(for_profile(&pool, "global").await.unwrap().ids().is_empty());
}

#[sqlx::test(migrations = false)]
async fn blueprint_module_operations_restore_rates_and_reject_stale_plans(pool: sqlx::PgPool) {
    use common::proto::kompress::table_definition::{
        ColumnDefinition, ExportProfileBlueprintRequest, ImportProfileBlueprintRequest,
        PlanProfileBlueprintImportRequest, PostTableDefinitionRequest,
    };
    crate::app::install_exchange_rate_sources().unwrap();
    crate::db::migrate(&pool).await.unwrap();
    let db = DatabaseContext::uncached(pool.clone());
    for profile in ["first", "second"] {
        crate::table_definition::create_profile(&db, profile, None)
            .await
            .unwrap();
    }
    let mut configuration = request("first", &["accounting", "exchange_rates"]);
    configuration.accounting_currency = "EUR".into();
    set_configuration(&db, configuration).await.unwrap();
    sqlx::query(
        "INSERT INTO rate_sources (schema_id, foreign_currency, source_id, is_default)
        SELECT id, 'USD', 'ecb', TRUE FROM schemas WHERE name = 'first'",
    )
    .execute(&pool)
    .await
    .unwrap();
    crate::table_definition::post_table_definition(
        &db,
        PostTableDefinitionRequest {
            profile_name: "first".into(),
            table_name: "notes".into(),
            columns: vec![ColumnDefinition {
                name: "Note".into(),
                field_type: "text".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let blueprint = crate::table_definition::export_profile_blueprint(
        &db,
        ExportProfileBlueprintRequest {
            profile_name: "first".into(),
            table_names: vec!["notes".into()],
        },
    )
    .await
    .unwrap();
    let existing_plan = crate::table_definition::plan_profile_blueprint_import(
        &db,
        PlanProfileBlueprintImportRequest {
            keep_existing_tables: vec![],
            target_profile_name: "second".into(),
            blueprint_json: blueprint.blueprint_json.clone(),
        },
    )
    .await
    .unwrap();
    assert!(existing_plan.can_import);
    crate::table_definition::import_profile_blueprint(
        &db,
        ImportProfileBlueprintRequest {
            keep_existing_tables: vec![],
            target_profile_name: "second".into(),
            blueprint_json: blueprint.blueprint_json.clone(),
            expected_plan_sha256: existing_plan.plan_sha256,
        },
        uuid::Uuid::nil(),
    )
    .await
    .unwrap();
    let existing: serde_json::Value = serde_json::from_str(
        &crate::table_definition::export_profile_blueprint(
            &db,
            ExportProfileBlueprintRequest {
                profile_name: "second".into(),
                table_names: vec!["notes".into()],
            },
        )
        .await
        .unwrap()
        .blueprint_json,
    )
    .unwrap();
    let exported: serde_json::Value = serde_json::from_str(&blueprint.blueprint_json).unwrap();
    assert_eq!(existing["modules"], exported["modules"]);
    assert_eq!(
        existing["profile"]["accounting_currency"],
        exported["profile"]["accounting_currency"]
    );
    assert_eq!(
        existing["profile"]["foreign_currency_sources"],
        exported["profile"]["foreign_currency_sources"]
    );
    assert_eq!(
        existing["profile"]["foreign_currency_defaults"],
        exported["profile"]["foreign_currency_defaults"]
    );
    let plan_request = PlanProfileBlueprintImportRequest {
        keep_existing_tables: vec![],
        target_profile_name: "imported".into(),
        blueprint_json: blueprint.blueprint_json.clone(),
    };
    let plan = crate::table_definition::plan_profile_blueprint_import(&db, plan_request.clone())
        .await
        .unwrap();
    assert!(plan.can_import);
    assert!(plan.actions.iter().any(
        |action| action.resource == "profile-currency-source/USD/ecb" && action.action == "add"
    ));
    let mut import = ImportProfileBlueprintRequest {
        keep_existing_tables: vec![],
        target_profile_name: "imported".into(),
        blueprint_json: blueprint.blueprint_json,
        expected_plan_sha256: plan.plan_sha256,
    };
    crate::table_definition::import_profile_blueprint(&db, import.clone(), uuid::Uuid::nil())
        .await
        .unwrap();
    assert_eq!(
        crate::table_definition::import_profile_blueprint(&db, import.clone(), uuid::Uuid::nil())
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    let plan = crate::table_definition::plan_profile_blueprint_import(&db, plan_request)
        .await
        .unwrap();
    assert!(plan.can_import);
    assert!(plan.actions.iter().any(
        |action| action.resource == "profile-currency-source/USD/ecb" && action.action == "reuse"
    ));
    sqlx::query("DELETE FROM exchange_rate_coverage WHERE source_id = 'ecb' AND accounting_currency = 'EUR' AND foreign_currency = 'USD'")
        .execute(&pool).await.unwrap();
    import.expected_plan_sha256 = plan.plan_sha256;
    crate::table_definition::import_profile_blueprint(&db, import, uuid::Uuid::nil())
        .await
        .unwrap();
    let coverage: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM exchange_rate_coverage WHERE source_id = 'ecb' AND accounting_currency = 'EUR' AND foreign_currency = 'USD')")
        .fetch_one(&pool).await.unwrap();
    assert!(coverage);
    let defaults: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM rate_sources defaults JOIN schemas profile ON profile.id = defaults.schema_id WHERE profile.name = 'imported' AND defaults.foreign_currency = 'USD' AND defaults.source_id = 'ecb' AND defaults.is_default AND defaults.deleted = FALSE",
    ).fetch_one(&pool).await.unwrap();
    assert_eq!(defaults, 1);
    let source: serde_json::Value = serde_json::from_str(
        &crate::table_definition::export_profile_blueprint(
            &db,
            ExportProfileBlueprintRequest {
                profile_name: "first".into(),
                table_names: vec!["notes".into()],
            },
        )
        .await
        .unwrap()
        .blueprint_json,
    )
    .unwrap();
    let restored: serde_json::Value = serde_json::from_str(
        &crate::table_definition::export_profile_blueprint(
            &db,
            ExportProfileBlueprintRequest {
                profile_name: "imported".into(),
                table_names: vec!["notes".into()],
            },
        )
        .await
        .unwrap()
        .blueprint_json,
    )
    .unwrap();
    assert_eq!(source["profile"], restored["profile"]);
    assert_eq!(source["module_tables"], restored["module_tables"]);
}

#[test]
fn profile_deletion_setup_declarations_are_exact() {
    use crate::catalog::module_tables::exposure::ProfileRows;

    // Each table in this list needs its own profile deletion test.
    let mut setup = super::registry().entries.iter().flat_map(|entry| {
        entry.tables().into_iter().filter_map(|table| {
            (table.profile_rows() == ProfileRows::Setup)
                .then(|| (entry.id().to_string(), table.name().to_string()))
        }).collect::<Vec<_>>()
    }).collect::<Vec<_>>();
    setup.sort();
    assert_eq!(setup, vec![
        ("exchange_rates".into(), "rate_sources".into()),
        ("pricing".into(), "price_links".into()),
        ("pricing".into(), "price_rules".into()),
        ("pricing".into(), "sources".into()),
    ]);
}

async fn profile_deletion_fixture(pool: &sqlx::PgPool, module: &str) -> (DatabaseContext, i64) {
    setup(pool).await;
    let db = DatabaseContext::uncached(pool.clone());
    set_configuration(&db, request("first", &[module])).await.unwrap();
    let schema_id = sqlx::query_scalar("SELECT id FROM schemas WHERE name = 'first'")
        .fetch_one(pool).await.unwrap();
    (db, schema_id)
}

async fn profile_deletion_pricing_source(pool: &sqlx::PgPool, schema_id: i64) -> i64 {
    sqlx::query_scalar(
        "INSERT INTO sources (schema_id, name, entry_table_id, list_column_id, item_column_id, quantity_column_id, price_column_id)
         SELECT $1, 'source', definition.id, column_def.id, column_def.id, column_def.id, column_def.id
         FROM active_table_definitions definition JOIN table_definition_columns column_def ON column_def.table_definition_id = definition.id
         WHERE definition.schema_id = $1 AND definition.table_name = 'price_rules' ORDER BY column_def.id LIMIT 1 RETURNING id",
    ).bind(schema_id).fetch_one(pool).await.unwrap()
}

async fn profile_deletion_assert_setup_removed(db: &DatabaseContext, pool: &sqlx::PgPool, schema_id: i64, table: &str) {
    let count_sql = format!("SELECT COUNT(*) FROM {table} WHERE schema_id = $1");
    assert_eq!(sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(count_sql.as_str()))
        .bind(schema_id).fetch_one(pool).await.unwrap(), 1);
    crate::table_definition::delete_profile(db, common::proto::kompress::table_definition::DeleteProfileRequest {
        profile_name: "first".into(),
    }).await.unwrap();
    assert_eq!(sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(count_sql.as_str()))
        .bind(schema_id).fetch_one(pool).await.unwrap(), 0);
}

#[sqlx::test(migrations = false)]
async fn profile_deletion_removes_price_rules_setup(pool: sqlx::PgPool) {
    let (db, schema_id) = profile_deletion_fixture(&pool, "pricing").await;
    sqlx::query("INSERT INTO price_rules (schema_id, name) VALUES ($1, 'policy')")
        .bind(schema_id).execute(&pool).await.unwrap();
    profile_deletion_assert_setup_removed(&db, &pool, schema_id, "price_rules").await;
}

#[sqlx::test(migrations = false)]
async fn profile_deletion_removes_sources_setup(pool: sqlx::PgPool) {
    let (db, schema_id) = profile_deletion_fixture(&pool, "pricing").await;
    profile_deletion_pricing_source(&pool, schema_id).await;
    profile_deletion_assert_setup_removed(&db, &pool, schema_id, "sources").await;
}

#[sqlx::test(migrations = false)]
async fn profile_deletion_removes_price_links_setup(pool: sqlx::PgPool) {
    let (db, schema_id) = profile_deletion_fixture(&pool, "pricing").await;
    let source_id = profile_deletion_pricing_source(&pool, schema_id).await;
    let policy_id: i64 = sqlx::query_scalar("INSERT INTO price_rules (schema_id, name) VALUES ($1, 'policy') RETURNING id")
        .bind(schema_id).fetch_one(&pool).await.unwrap();
    sqlx::query(
        "INSERT INTO price_links (schema_id, name, source_id, policy_id, sale_table_id, item_column_id, quantity_column_id, date_column_id, price_column_id)
         SELECT $1, 'binding', $2, $3, definition.id, column_def.id, column_def.id, column_def.id, column_def.id
         FROM active_table_definitions definition JOIN table_definition_columns column_def ON column_def.table_definition_id = definition.id
         WHERE definition.schema_id = $1 AND definition.table_name = 'price_rules' ORDER BY column_def.id LIMIT 1",
    ).bind(schema_id).bind(source_id).bind(policy_id).execute(&pool).await.unwrap();
    profile_deletion_assert_setup_removed(&db, &pool, schema_id, "price_links").await;
}

#[sqlx::test(migrations = false)]
async fn profile_deletion_removes_rate_sources_setup(pool: sqlx::PgPool) {
    let (db, schema_id) = profile_deletion_fixture(&pool, "exchange_rates").await;
    sqlx::query("INSERT INTO rate_sources (schema_id, foreign_currency, source_id, is_default) VALUES ($1, 'USD', 'ecb', TRUE)")
        .bind(schema_id).execute(&pool).await.unwrap();
    profile_deletion_assert_setup_removed(&db, &pool, schema_id, "rate_sources").await;
}

#[sqlx::test(migrations = false)]
async fn profile_deletion_rejects_price_lists_records(pool: sqlx::PgPool) {
    let (db, schema_id) = profile_deletion_fixture(&pool, "pricing").await;
    let source_id = profile_deletion_pricing_source(&pool, schema_id).await;
    sqlx::query("INSERT INTO price_lists (schema_id, name, source_id) VALUES ($1, 'list', $2)")
        .bind(schema_id).bind(source_id).execute(&pool).await.unwrap();
    let error = crate::table_definition::delete_profile(&db, common::proto::kompress::table_definition::DeleteProfileRequest {
        profile_name: "first".into(),
    }).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().contains("price_lists"));
}

#[sqlx::test(migrations = false)]
async fn profile_deletion_rejects_user_table_records(pool: sqlx::PgPool) {
    setup(&pool).await;
    let db = DatabaseContext::uncached(pool.clone());
    crate::table_definition::post_table_definition(&db, common::proto::kompress::table_definition::PostTableDefinitionRequest {
        profile_name: "first".into(),
        table_name: "notes".into(),
        columns: vec![common::proto::kompress::table_definition::ColumnDefinition {
            name: "text".into(), field_type: "TEXT".into(), ..Default::default()
        }],
        ..Default::default()
    }).await.unwrap();
    sqlx::query("INSERT INTO first.notes DEFAULT VALUES").execute(&pool).await.unwrap();
    let error = crate::table_definition::delete_profile(&db, common::proto::kompress::table_definition::DeleteProfileRequest {
        profile_name: "first".into(),
    }).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().contains("notes"));
}
