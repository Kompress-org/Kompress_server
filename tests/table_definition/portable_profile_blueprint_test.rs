use crate::common::{setup_isolated_db, superadmin_request, unique_profile_name};
use common::carry::{CarryDestination, CarryRule, CarryRules, CarryTransfer};
use common::proto::kompress::carry_rules::SetCarryRulesRequest;
use common::proto::kompress::table_definition::{
    BlueprintCopySuggestion, BlueprintImportActionKind, BlueprintTableRef, ColumnDefinition, ExportProfileBlueprintRequest, GetProfileDetailsRequest,
    ImportProfileBlueprintRequest, PlanProfileBlueprintImportRequest, PostTableDefinitionRequest,
};
use server::auth::{error::AuthError, rbac};
use server::db::DatabaseContext;
use server::table_definition::{
    export_profile_blueprint, get_profile_details, import_profile_blueprint,
    plan_profile_blueprint_import, post_table_definition, set_carry_rules,
};

const GLOBAL_TABLE: &str = "portable_tax_codes";
const LOCAL_TABLE: &str = "portable_orders";
const ACCOUNT_TABLE: &str = "portable_accounting";

async fn ensure_rbac(pool: &DatabaseContext) {
    match rbac::init_rbac(pool).await {
        Ok(()) => {}
        Err(AuthError::ConfigError(message)) if message == "RBAC already initialized" => {}
        Err(error) => panic!("initialize blueprint test RBAC: {error}"),
    }
}

/// These files are older than the one register list of the program, and an import
/// refuses a list of their own. Take it out the way the refusal says.
fn without_register_choices(blueprint: &str) -> String {
    const COLUMN: &str = "Firma source";
    let mut blueprint: serde_json::Value = serde_json::from_str(blueprint).unwrap();
    for table in blueprint["tables"].as_array_mut().unwrap() {
        if let Some(aliases) = table.get_mut("option_aliases").and_then(|aliases| aliases.as_object_mut()) {
            aliases.remove(COLUMN);
        }
        for rule in table.get_mut("validations").and_then(|rules| rules.as_array_mut()).into_iter().flatten() {
            if rule["column"] == COLUMN {
                rule["changes"].as_object_mut().unwrap().remove("allowed_values");
            }
        }
    }
    blueprint.to_string()
}

async fn import_prepared_blueprint(
    pool: &DatabaseContext,
    target: &str,
    source: &str,
    blueprint_json: String,
    actor: uuid::Uuid,
) -> Vec<BlueprintCopySuggestion> {
    let plan = plan_profile_blueprint_import(pool, PlanProfileBlueprintImportRequest {
        target_profile_name: target.into(),
        blueprint_json: blueprint_json.clone(),
        keep_existing_tables: Vec::new(),
    }).await.expect("production profile preflight");
    let conflicts: Vec<_> = plan.actions.iter().filter(|action| action.action() == BlueprintImportActionKind::Conflict).collect();
    assert!(plan.can_import, "{source} conflicts: {conflicts:?}");
    import_profile_blueprint(pool, ImportProfileBlueprintRequest {
        target_profile_name: target.into(),
        blueprint_json,
        expected_plan_sha256: plan.plan_sha256,
        keep_existing_tables: Vec::new(),
    }, actor).await.expect("import production profile including script validation");
    plan.copy_suggestions
}

pub(crate) async fn import_rok2017_profile(
    pool: &DatabaseContext,
    file: &str,
) -> (String, Vec<BlueprintCopySuggestion>) {
    use common::proto::kompress::table_definition::{
        ModuleScope, SetModuleConfigurationRequest, module_scope, table_definition_server::TableDefinition,
    };

    let blueprint_json = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../profile_export1/rok_2017_prod").join(file),
    ).expect("the production blueprint in the matching Kompress workspace");
    let blueprint_json = without_register_choices(&blueprint_json);
    // A production year uses more modules than the isolated database has. The server prepares all of them at start.
    server::db::migrate(pool).await.expect("the tables of every module");
    ensure_rbac(pool).await;
    server::table_definition::grpc::TableDefinitionService::new(pool.clone())
        .set_module_configuration(superadmin_request(SetModuleConfigurationRequest {
            scope: Some(ModuleScope { target: Some(module_scope::Target::ProfileName("global".into())) }),
            enabled_modules: vec![common::company_registry::DIRECTORY_MODULE.into()],
            ..Default::default()
        })).await.expect("enable the global directory used by adresar");
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(pool).await.unwrap();
    // Goods received from an eFaktúra need its tables first, as the notes of the blueprint say.
    if blueprint_json.contains("link(received_lines)") {
        let invoices = include_str!("../../src/modules/einvoicing/presets/sk_efaktura_peppol_bis3.json");
        import_prepared_blueprint(pool, "global", "eFaktúra", invoices.into(), actor).await;
    }
    let target = unique_profile_name();
    let suggestions = import_prepared_blueprint(pool, &target, file, blueprint_json, actor).await;
    (target, suggestions)
}

#[tokio::test]
#[parallel(db)]
async fn prod9_import_keeps_the_receipt_owner_live_and_the_batch_overridable() {
    use common::proto::kompress::table_definition::LinkMode;
    let pool = setup_isolated_db().await;
    let (target, suggestions) = import_rok2017_profile(&pool, "rok_2017_prod9.kompress-profile.json").await;
    let copy = |column: &str, source: &str| BlueprintCopySuggestion {
        table: Some(BlueprintTableRef { name: "Vydaj".into(), global: false }),
        column: column.into(),
        link_column: "Karta".into(),
        source_table: Some(BlueprintTableRef { name: "Skladova_karta".into(), global: false }),
        source_column: source.into(),
        overridable: true,
    };
    assert_eq!(suggestions, vec![copy("Cena", "PC"), copy("Sarza", "Sarza")]);
    let tables = get_profile_details(
        &pool, superadmin_request(GetProfileDetailsRequest { profile_name: target }),
    ).await.unwrap().into_inner().tables;
    let receipt = tables.iter().find(|table| table.name == "Prijem").unwrap();
    let owner = receipt.columns.iter().find(|column| column.name == "Karta").unwrap();
    assert_eq!(owner.link_mode, LinkMode::Lookup as i32);
    let batch = receipt.columns.iter().find(|column| column.name == "Sarza").unwrap()
        .linked_value.as_ref().unwrap();
    assert_eq!(batch.link_column, "Karta");
    assert_eq!(batch.source_column, "Sarza");
    assert_eq!(batch.mode, LinkMode::Copied as i32);
    assert!(batch.overridable);
}

#[tokio::test]
#[parallel(db)]
async fn portable_import_preserves_lookup_name_when_child_reference_has_same_name() {
    let pool = setup_isolated_db().await;
    ensure_rbac(&pool).await;
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let target_profile = unique_profile_name();
    let blueprint_json = serde_json::json!({
        "format": common::blueprint::FORMAT,
        "version": common::blueprint::VERSION,
        "source_profile": "inventory",
        "profile": { "is_active": true },
        "tables": [
            {
                "name": "Sk_Osnova",
                "columns": [{ "name": "Tovar", "field_type": "text" }]
            },
            {
                "name": "Skladova_karta",
                "columns": [
                    { "name": "C.Karty", "field_type": "text" },
                    { "name": "C.Tovaru", "field_type": "link(Sk_Osnova)" },
                    { "name": "Tovar", "linked_value": {
                        "link_column": "C.Tovaru", "source_column": "Tovar"
                    } }
                ]
            },
            {
                "name": "Tovar",
                "columns": [
                    { "name": "PocetMJ", "field_type": "numeric" },
                    { "name": "C.Karty", "field_type": "link(Skladova_karta)" },
                    { "name": "Tovar", "linked_value": {
                        "link_column": "C.Karty", "source_column": "Tovar"
                    } }
                ]
            }
        ],
        "reports": [],
        "modules": [],
        "module_tables": []
    })
    .to_string();
    let plan = plan_profile_blueprint_import(
        &pool,
        PlanProfileBlueprintImportRequest {
            target_profile_name: target_profile.clone(),
            blueprint_json: blueprint_json.clone(),
            keep_existing_tables: Vec::new(),
        },
    )
    .await
    .expect("import preflight");
    assert!(plan.can_import, "preflight conflicts: {:?}", plan.actions);

    import_profile_blueprint(
        &pool,
        ImportProfileBlueprintRequest {
            target_profile_name: target_profile.clone(),
            blueprint_json,
            expected_plan_sha256: plan.plan_sha256,
            keep_existing_tables: Vec::new(),
        },
        actor,
    )
    .await
    .expect("blueprint import");

    let tables = get_profile_details(
        &pool,
        superadmin_request(GetProfileDetailsRequest { profile_name: target_profile }),
    )
    .await
    .expect("imported profile details")
    .into_inner()
    .tables;
    for (table_name, link_column) in [("Skladova_karta", "C.Tovaru"), ("Tovar", "C.Karty")] {
        let table = tables.iter().find(|table| table.name == table_name).unwrap();
        let lookup = table.columns.iter().find(|column| column.name == "Tovar").unwrap();
        let linked = lookup.linked_value.as_ref().expect("declared lookup");
        assert_eq!(linked.link_column, link_column);
        assert_eq!(linked.source_column, "Tovar");
    }
    let stock_card = tables.iter().find(|table| table.name == "Skladova_karta").unwrap();
    let child = stock_card.columns.iter()
        .find(|column| column.name == "Tovar (C.Karty)")
        .and_then(|column| column.child_reference.as_ref())
        .expect("generated child reference");
    assert_eq!(child.table_name, "Tovar");
    assert_eq!(child.link_column, "C.Karty");
}

#[tokio::test]
#[parallel(db)]
async fn portable_import_names_child_references_in_restored_column_order() {
    let pool = setup_isolated_db().await;
    ensure_rbac(&pool).await;
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let target_profile = unique_profile_name();
    let blueprint_json = serde_json::json!({
        "format": common::blueprint::FORMAT,
        "version": common::blueprint::VERSION,
        "source_profile": "inventory",
        "profile": { "is_active": true },
        "tables": [
            {
                "name": "Sk_Osnova",
                "columns": [{ "name": "Kod", "field_type": "text" }]
            },
            {
                "name": "Karta_A",
                "columns": [
                    { "name": "C.Tovaru", "field_type": "link(Sk_Osnova)" }
                ]
            },
            {
                "name": "Tovar",
                "columns": [
                    { "name": "Karta_B", "field_type": "link(Karta_B)" },
                    { "name": "Karta_A", "field_type": "link(Karta_A)" },
                    { "name": "Osnova_prva", "linked_value": {
                        "link_column": "Karta_B", "source_column": "C.Tovaru"
                    } },
                    { "name": "Osnova_druha", "linked_value": {
                        "link_column": "Karta_A", "source_column": "C.Tovaru"
                    } }
                ]
            },
            {
                "name": "Karta_B",
                "columns": [
                    { "name": "Karta_A", "field_type": "link(Karta_A)" },
                    { "name": "C.Tovaru", "linked_value": {
                        "link_column": "Karta_A", "source_column": "C.Tovaru"
                    } }
                ]
            }
        ],
        "reports": [],
        "modules": [],
        "module_tables": []
    })
    .to_string();
    let plan = plan_profile_blueprint_import(
        &pool,
        PlanProfileBlueprintImportRequest {
            target_profile_name: target_profile.clone(),
            blueprint_json: blueprint_json.clone(),
            keep_existing_tables: Vec::new(),
        },
    )
    .await
    .expect("import preflight");
    assert!(plan.can_import, "preflight conflicts: {:?}", plan.actions);

    import_profile_blueprint(
        &pool,
        ImportProfileBlueprintRequest {
            target_profile_name: target_profile.clone(),
            blueprint_json,
            expected_plan_sha256: plan.plan_sha256,
            keep_existing_tables: Vec::new(),
        },
        actor,
    )
    .await
    .expect("blueprint import");

    let tables = get_profile_details(
        &pool,
        superadmin_request(GetProfileDetailsRequest { profile_name: target_profile }),
    )
    .await
    .expect("imported profile details")
    .into_inner()
    .tables;
    let base = tables.iter().find(|table| table.name == "Sk_Osnova").unwrap();
    let first = base.columns.iter()
        .find(|column| column.name == "Tovar")
        .and_then(|column| column.child_reference.as_ref())
        .expect("first declared link gets the plain child reference name");
    assert_eq!(first.table_name, "Tovar");
    assert_eq!(first.link_column, "Osnova_prva");
    let second = base.columns.iter()
        .find(|column| column.name == "Tovar (Osnova_druha)")
        .and_then(|column| column.child_reference.as_ref())
        .expect("later declared link gets the disambiguated name");
    assert_eq!(second.table_name, "Tovar");
    assert_eq!(second.link_column, "Osnova_druha");
}

#[tokio::test]
#[parallel(db)]
async fn portable_ledger_dependency_requires_account_catalog_in_export_and_import() {
    async fn destination_snapshot(pool: &DatabaseContext, profile_name: &str) -> serde_json::Value {
        sqlx::query_scalar(
            r#"SELECT jsonb_build_object(
                   'profile', to_jsonb(profile),
                   'modules', (SELECT jsonb_agg(to_jsonb(selected) ORDER BY selected.module_id)
                       FROM profile_modules selected WHERE selected.scope_name = profile.name),
                   'tables', (SELECT jsonb_agg(to_jsonb(definition) ORDER BY definition.id)
                       FROM table_definitions definition WHERE definition.schema_id = profile.id),
                   'columns', (SELECT jsonb_agg(to_jsonb(column_definition) ORDER BY column_definition.id)
                       FROM table_definition_columns column_definition
                       JOIN table_definitions definition ON definition.id = column_definition.table_definition_id
                       WHERE definition.schema_id = profile.id),
                   'storage_bindings', (SELECT jsonb_agg(to_jsonb(binding) ORDER BY binding.table_definition_id)
                       FROM table_storage_bindings binding
                       JOIN table_definitions definition ON definition.id = binding.table_definition_id
                       WHERE definition.schema_id = profile.id),
                   'account_catalog', (SELECT to_jsonb(catalogue) FROM profile_account_definitions catalogue
                       WHERE catalogue.schema_id = profile.id),
                   'physical_tables', (SELECT COALESCE(jsonb_agg(tablename ORDER BY tablename), '[]'::jsonb)
                       FROM pg_catalog.pg_tables WHERE schemaname = profile.name)
               ) FROM schemas profile WHERE profile.name = $1"#,
        )
        .bind(profile_name)
        .fetch_one(pool)
        .await
        .expect("destination profile and table state must be readable")
    }

    let source_pool = setup_isolated_db().await;
    let target_pool = setup_isolated_db().await;
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&target_pool)
        .await
        .unwrap();
    let source_profile = unique_profile_name();
    let target_profile = unique_profile_name();
    crate::common::enable_profile_modules(&source_pool, &source_profile, &["accounting"]).await;
    crate::common::enable_profile_modules(&target_pool, &target_profile, &["accounting"]).await;
    post_table_definition(
        &source_pool,
        PostTableDefinitionRequest {
            profile_name: source_profile.clone(),
            table_name: ACCOUNT_TABLE.into(),
            columns: vec![column("account", "account")],
            accounting_currency: "EUR".into(),
            rate_source_id: String::new(),
            ..Default::default()
        },
    )
    .await
    .expect("source account catalogue");
    post_table_definition(
        &source_pool,
        PostTableDefinitionRequest {
            profile_name: source_profile.clone(),
            table_name: LOCAL_TABLE.into(),
            columns: vec![ColumnDefinition {
                name: "accounting".into(),
                field_type: "accounting".into(),
                currency: "EUR".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .expect("accounting table requiring an account catalogue");
    let exported = export_profile_blueprint(
        &source_pool,
        ExportProfileBlueprintRequest {
            profile_name: source_profile,
            table_names: vec![LOCAL_TABLE.into()],
        },
    )
    .await
    .expect("export ledger consumer");
    let mut blueprint: serde_json::Value = serde_json::from_str(&exported.blueprint_json).unwrap();
    let tables = blueprint["tables"].as_array_mut().unwrap();
    let catalogue = tables
        .iter()
        .find(|table| table["name"] == ACCOUNT_TABLE)
        .expect("implicit ACCOUNT catalogue must be exported as a dependency");
    assert_eq!(catalogue["create"], false);
    tables.retain(|table| table["name"] != ACCOUNT_TABLE);
    let edited = serde_json::to_string(&blueprint).unwrap();
    let before = destination_snapshot(&target_pool, &target_profile).await;
    let plan = plan_profile_blueprint_import(
        &target_pool,
        PlanProfileBlueprintImportRequest { keep_existing_tables: Vec::new(),
            target_profile_name: target_profile.clone(),
            blueprint_json: edited.clone(),
        },
    )
    .await
    .expect("edited blueprint preflight");
    assert!(!plan.can_import);
    assert!(plan.actions.iter().any(|action| action.action() == BlueprintImportActionKind::Conflict
        && action.detail.contains("ACCOUNT")
        && action.detail.contains(LOCAL_TABLE)));
    let error = import_profile_blueprint(
        &target_pool,
        ImportProfileBlueprintRequest { keep_existing_tables: Vec::new(),
            target_profile_name: target_profile.clone(),
            blueprint_json: edited.clone(),
            expected_plan_sha256: plan.plan_sha256,
        },
        actor,
    )
    .await
    .expect_err("import without the required account catalogue must fail");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(
        error.message().contains("destination conflicts"),
        "unexpected import failure: {error:?}"
    );
    let after = destination_snapshot(&target_pool, &target_profile).await;
    assert_eq!(
        after, before,
        "rejected import must preserve the existing destination"
    );
    let physical_tables = after["physical_tables"]
        .as_array()
        .expect("destination physical tables must be listed");
    for table in [ACCOUNT_TABLE, LOCAL_TABLE] {
        assert!(
            !physical_tables
                .iter()
                .any(|existing| existing.as_str() == Some(table)),
            "rejected import must not create table '{table}'"
        );
    }
    post_table_definition(
        &target_pool,
        PostTableDefinitionRequest {
            profile_name: target_profile.clone(),
            table_name: ACCOUNT_TABLE.into(),
            columns: vec![column("account", "account")],
            accounting_currency: "EUR".into(),
            rate_source_id: String::new(),
            ..Default::default()
        },
    )
    .await
    .expect("destination account catalogue");
    let plan = plan_profile_blueprint_import(
        &target_pool,
        PlanProfileBlueprintImportRequest { keep_existing_tables: Vec::new(),
            target_profile_name: target_profile,
            blueprint_json: edited,
        },
    )
    .await
    .expect("preflight with existing catalogue");
    assert!(
        plan.can_import,
        "existing catalogue satisfies dependency: {:?}",
        plan.actions
    );
}

fn column(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.into(),
        field_type: field_type.into(),
        ..Default::default()
    }
}

async fn create_source_contract(pool: &DatabaseContext, profile: &str) {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            global: true,
            table_name: GLOBAL_TABLE.into(),
            columns: vec![column("code", "text")],
            ..Default::default()
        },
    )
    .await
    .expect("source global table");
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            profile_name: profile.into(),
            table_name: LOCAL_TABLE.into(),
            columns: vec![
                column("tax code", &format!("link({GLOBAL_TABLE})")),
                column("note", "text"),
            ],
            accounting_currency: String::new(),
            rate_source_id: String::new(),
            ..Default::default()
        },
    )
    .await
    .expect("source local table");
}

async fn export(pool: &DatabaseContext, profile: &str) -> String {
    export_profile_blueprint(
        pool,
        ExportProfileBlueprintRequest {
            profile_name: profile.into(),
            table_names: Vec::new(),
        },
    )
    .await
    .expect("blueprint export")
    .blueprint_json
}

#[cfg(feature = "tantivy")]
#[tokio::test]
#[parallel(db)]
async fn imported_profile_finds_global_rows_saved_before_it_existed() {
    use common::proto::kompress::search::{SearchRequest, searcher_server::Searcher};
    use common::proto::kompress::tables_data::PostTableDataRequest;
    use server::search::{AuthorizedSearchService, synchronize_search_index};

    let pool = setup_isolated_db().await;
    ensure_rbac(&pool).await;
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&pool).await.unwrap();
    let source = unique_profile_name();
    let target = unique_profile_name();
    create_source_contract(&pool, &source).await;
    let (sender, _receiver) = tokio::sync::mpsc::channel(1);
    let row = server::tables_data::post_table_data(&pool, PostTableDataRequest {
        profile_name: source.clone(),
        table_name: GLOBAL_TABLE.into(),
        data: common::cell_input::value_writes([("code".into(), common::proto::kompress::common::CellValue {
            kind: Some(common::proto::kompress::common::cell_value::Kind::Text("AlreadyShared".into())),
        })]),
    }, &sender).await.unwrap();
    synchronize_search_index(&pool).await.unwrap();

    let blueprint_json = export(&pool, &source).await;
    let plan = plan_profile_blueprint_import(&pool, PlanProfileBlueprintImportRequest {
        target_profile_name: target.clone(), blueprint_json: blueprint_json.clone(),
        ..Default::default()
    }).await.unwrap();
    let imported = import_profile_blueprint(&pool, ImportProfileBlueprintRequest {
        target_profile_name: target.clone(), blueprint_json, expected_plan_sha256: plan.plan_sha256,
        ..Default::default()
    }, actor).await.unwrap();
    assert!(imported.globals_reused > 0);
    let queued: Vec<String> = sqlx::query_scalar(
        "SELECT profile_name FROM search_index_outbox WHERE table_name = $1 AND row_id = $2",
    ).bind(GLOBAL_TABLE).bind(row.inserted_id).fetch_all(&pool).await.unwrap();
    assert_eq!(queued, [target.clone()]);
    synchronize_search_index(&pool).await.unwrap();
    let hits = AuthorizedSearchService::new(pool.pool().clone()).search(superadmin_request(SearchRequest {
        profile_name: target, table_name: Some(GLOBAL_TABLE.into()), free_query: "AlreadyShared".into(),
        ..Default::default()
    })).await.unwrap().into_inner().hits;
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].id, row.inserted_id);
}

#[tokio::test]
#[parallel(db)]
async fn portable_import_creates_missing_global_and_never_copies_rows() {
    let source_pool = setup_isolated_db().await;
    let target_pool = setup_isolated_db().await;
    match rbac::init_rbac(&target_pool).await {
        Ok(()) => {}
        Err(AuthError::ConfigError(message)) if message == "RBAC already initialized" => {}
        Err(error) => panic!("initialize blueprint test RBAC: {error}"),
    }
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&target_pool)
        .await
        .unwrap();
    let source_profile = unique_profile_name();
    let target_profile = unique_profile_name();
    let global_profile_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM schemas WHERE name = 'global'")
            .fetch_one(&target_pool)
            .await
            .expect("built-in global profile");
    assert_eq!(global_profile_count, 1);
    let global_schema_exists: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'global')")
            .fetch_one(&target_pool)
            .await
            .expect("built-in global schema");
    assert!(global_schema_exists);
    create_source_contract(&source_pool, &source_profile).await;
    let child_table = "portable_orders_lines";
    post_table_definition(
        &source_pool,
        PostTableDefinitionRequest {
            profile_name: source_profile.clone(),
            table_name: child_table.into(),
            columns: vec![column("order", &format!("link({LOCAL_TABLE})")), column("note", "text")],
            ..Default::default()
        },
    )
    .await
    .expect("source child table");
    let carry = [
        CarryTransfer {
            destination: CarryDestination::Child {
                table: child_table.into(),
                link_column: "order".into(),
            },
            fields: [("note".into(), CarryRule::Copy { source: "note".into() })].into(),
        },
        CarryTransfer {
            destination: CarryDestination::Parent { link_column: "tax code".into() },
            fields: [("code".into(), CarryRule::Sticky)].into(),
        },
    ];
    set_carry_rules(
        &source_pool,
        superadmin_request(SetCarryRulesRequest {
            profile_name: source_profile.clone(),
            table_name: LOCAL_TABLE.into(),
            expected_table_revision: 1,
            transfers: carry.iter().map(Into::into).collect(),
        }),
    )
    .await
    .expect("save carry rules for blueprint export");

    let global_id: i64 = sqlx::query_scalar(
        r#"INSERT INTO "global"."portable_tax_codes" ("1") VALUES ('VAT') RETURNING id"#,
    )
    .fetch_one(&source_pool)
    .await
    .expect("source global row");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO \"{}\".\"{}\" (\"1\", \"2\") VALUES ($1, 'source-only')",
        source_profile, LOCAL_TABLE,
    )))
    .bind(global_id)
    .execute(&source_pool)
    .await
    .expect("source local row");

    let blueprint_json = export(&source_pool, &source_profile).await;
    let blueprint: common::blueprint::Blueprint = serde_json::from_str(&blueprint_json).unwrap();
    let declaration = blueprint.tables.iter().find(|table| table.name == LOCAL_TABLE).unwrap();
    assert_eq!(declaration.carry.as_slice(), carry.as_slice());
    let plan = plan_profile_blueprint_import(
        &target_pool,
        PlanProfileBlueprintImportRequest { keep_existing_tables: Vec::new(),
            target_profile_name: target_profile.clone(),
            blueprint_json: blueprint_json.clone(),
        },
    )
    .await
    .expect("import preflight");
    assert!(plan.can_import, "preflight conflicts: {:?}", plan.actions);

    import_profile_blueprint(
        &target_pool,
        ImportProfileBlueprintRequest { keep_existing_tables: Vec::new(),
            target_profile_name: target_profile.clone(),
            blueprint_json,
            expected_plan_sha256: plan.plan_sha256,
        },
        actor,
    )
    .await
    .expect("blueprint import");
    let imported = get_profile_details(
        &target_pool,
        superadmin_request(GetProfileDetailsRequest { profile_name: target_profile.clone() }),
    )
    .await
    .expect("imported profile details")
    .into_inner()
    .tables
    .into_iter()
    .find(|table| table.name == LOCAL_TABLE)
    .expect("imported table");
    let imported_carry = CarryRules::try_from(imported.carry_rules.expect("imported carry rules"))
        .expect("decode imported carry rules");
    assert_eq!(imported_carry.defaults.as_slice(), carry.as_slice());
    assert!(imported_carry.mine.is_none());

    let local_rows: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM \"{}\".\"{}\"",
        target_profile, LOCAL_TABLE,
    )))
    .fetch_one(&target_pool)
    .await
    .expect("target local rows");
    let global_rows: i64 =
        sqlx::query_scalar(r#"SELECT COUNT(*) FROM "global"."portable_tax_codes""#)
            .fetch_one(&target_pool)
            .await
            .expect("target global rows");
    assert_eq!(local_rows, 0);
    assert_eq!(global_rows, 0);
}

#[tokio::test]
#[parallel(db)]
async fn portable_import_completes_manually_created_tables_and_preserves_rows() {
    let source_pool = setup_isolated_db().await;
    let target_pool = setup_isolated_db().await;
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&target_pool)
        .await
        .unwrap();
    let source_profile = unique_profile_name();
    let target_profile = unique_profile_name();
    create_source_contract(&source_pool, &source_profile).await;
    create_source_contract(&target_pool, &target_profile).await;
    let source_table_id: i64 = sqlx::query_scalar(
        "SELECT definition.id
         FROM table_definitions definition
         JOIN schemas profile
             ON profile.id = definition.schema_id
         WHERE profile.name = $1
             AND definition.table_name = $2
             AND definition.deleted = FALSE",
    )
    .bind(&source_profile)
    .bind(LOCAL_TABLE)
    .fetch_one(&source_pool)
    .await
    .expect("source table");
    server::table_script::post_table_script(
        &source_pool,
        common::proto::kompress::table_script::PostTableScriptRequest {
            table_definition_id: source_table_id,
            target_column: "note".into(),
            script: "(begin \"imported\")".into(),
            description: String::new(),
            enforcement: Default::default(),
            display_equation: String::new(),
        },
    )
    .await
    .expect("source script");
    post_table_definition(
        &source_pool,
        PostTableDefinitionRequest {
            profile_name: source_profile.clone(),
            table_name: "remaining".into(),
            columns: vec![column("note", "text")],
            ..Default::default()
        },
    )
    .await
    .expect("remaining source table");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO \"{}\".\"{}\" (\"2\")\n         VALUES ('keep me')",
        target_profile, LOCAL_TABLE,
    )))
    .execute(&target_pool)
    .await
    .expect("existing destination row");
    let blueprint_json = export(&source_pool, &source_profile).await;
    let request = PlanProfileBlueprintImportRequest {
        keep_existing_tables: Vec::new(),
        target_profile_name: target_profile.clone(),
        blueprint_json: blueprint_json.clone(),
    };
    // A formula would overwrite the value the user entered, so the plan says so.
    let blocked = plan_profile_blueprint_import(&target_pool, request)
        .await
        .expect("preflight of a filled column");
    assert!(!blocked.can_import);
    let conflict = blocked
        .actions
        .iter()
        .find(|action| action.resource.ends_with(LOCAL_TABLE))
        .expect("table action");
    assert!(conflict.detail.contains("column note already has values"), "{}", conflict.detail);
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE \"{}\".\"{}\" SET \"2\" = NULL",
        target_profile, LOCAL_TABLE,
    )))
    .execute(&target_pool)
    .await
    .expect("emptied destination column");
    for expected_created in [1, 0] {
        let plan = plan_profile_blueprint_import(
            &target_pool,
            PlanProfileBlueprintImportRequest { keep_existing_tables: Vec::new(),
                target_profile_name: target_profile.clone(),
                blueprint_json: blueprint_json.clone(),
            },
        )
        .await
        .expect("resumed preflight");
        assert!(plan.can_import, "preflight conflicts: {:?}", plan.actions);
        let result = import_profile_blueprint(
            &target_pool,
            ImportProfileBlueprintRequest { keep_existing_tables: Vec::new(),
                target_profile_name: target_profile.clone(),
                blueprint_json: blueprint_json.clone(),
                expected_plan_sha256: plan.plan_sha256,
            },
            actor,
        )
        .await
        .expect("resumed import");
        assert_eq!(result.tables_created, expected_created);
    }
    let note: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT \"2\"\n         FROM \"{}\".\"{}\"",
        target_profile, LOCAL_TABLE,
    )))
    .fetch_one(&target_pool)
    .await
    .expect("preserved destination row");
    assert_eq!(note, "imported");
    let restored: serde_json::Value =
        serde_json::from_str(&export(&target_pool, &target_profile).await).unwrap();
    let table = restored["tables"]
        .as_array()
        .unwrap()
        .iter()
        .find(|table| table["name"] == LOCAL_TABLE)
        .unwrap();
    assert_eq!(table["scripts"].as_array().unwrap().len(), 1);
    assert_eq!(table["scripts"][0]["script"], "(begin \"imported\")");
}

#[tokio::test]
#[parallel(db)]
async fn differing_global_contract_blocks_the_entire_import() {
    let source_pool = setup_isolated_db().await;
    let target_pool = setup_isolated_db().await;
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&target_pool)
        .await
        .unwrap();
    let source_profile = unique_profile_name();
    let target_profile = unique_profile_name();
    create_source_contract(&source_pool, &source_profile).await;
    post_table_definition(
        &target_pool,
        PostTableDefinitionRequest {
            global: true,
            table_name: GLOBAL_TABLE.into(),
            columns: vec![column("different", "bigint")],
            ..Default::default()
        },
    )
    .await
    .expect("conflicting target global");

    let blueprint_json = export(&source_pool, &source_profile).await;
    let plan = plan_profile_blueprint_import(
        &target_pool,
        PlanProfileBlueprintImportRequest { keep_existing_tables: Vec::new(),
            target_profile_name: target_profile.clone(),
            blueprint_json: blueprint_json.clone(),
        },
    )
    .await
    .expect("conflict preflight");
    assert!(!plan.can_import);
    assert!(
        plan.actions
            .iter()
            .any(|action| action.action() == BlueprintImportActionKind::Conflict && action.resource.contains(GLOBAL_TABLE))
    );

    let error = import_profile_blueprint(
        &target_pool,
        ImportProfileBlueprintRequest { keep_existing_tables: Vec::new(),
            target_profile_name: target_profile.clone(),
            blueprint_json,
            expected_plan_sha256: plan.plan_sha256,
        },
        actor,
    )
    .await
    .expect_err("conflicting import must fail");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    let target_exists: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM schemas WHERE name = $1)")
            .bind(target_profile)
            .fetch_one(&target_pool)
            .await
            .expect("target profile lookup");
    assert!(!target_exists, "failed import must leave no profile behind");
}

#[tokio::test]
#[parallel(db)]
async fn concurrent_global_creation_cannot_duplicate_or_overwrite_the_global() {
    let source_pool = setup_isolated_db().await;
    let target_pool = setup_isolated_db().await;
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&target_pool)
        .await
        .unwrap();
    let source_profile = unique_profile_name();
    let target_profile = unique_profile_name();
    create_source_contract(&source_pool, &source_profile).await;
    let blueprint_json = export(&source_pool, &source_profile).await;
    let plan = plan_profile_blueprint_import(
        &target_pool,
        PlanProfileBlueprintImportRequest { keep_existing_tables: Vec::new(),
            target_profile_name: target_profile.clone(),
            blueprint_json: blueprint_json.clone(),
        },
    )
    .await
    .expect("initial preflight");
    assert!(plan.can_import);

    let import = import_profile_blueprint(
        &target_pool,
        ImportProfileBlueprintRequest { keep_existing_tables: Vec::new(),
            target_profile_name: target_profile,
            blueprint_json,
            expected_plan_sha256: plan.plan_sha256,
        },
        actor,
    );
    let create = post_table_definition(
        &target_pool,
        PostTableDefinitionRequest {
            global: true,
            table_name: GLOBAL_TABLE.into(),
            columns: vec![column("code", "text")],
            ..Default::default()
        },
    );
    let (import_result, create_result) = tokio::join!(import, create);
    assert!(import_result.is_ok() || create_result.is_ok());
    assert!(!(import_result.is_ok() && create_result.is_ok()));

    let global_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM table_definitions WHERE is_global = TRUE AND canonical_table_name = $1 AND deleted = FALSE",
    ).bind(GLOBAL_TABLE).fetch_one(&target_pool).await.expect("global definition count");
    assert_eq!(global_count, 1);
}

#[tokio::test]
#[parallel(db)]
async fn portable_import_registers_account_catalog_and_ledger_foreign_key() {
    let source_pool = setup_isolated_db().await;
    let target_pool = setup_isolated_db().await;
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&target_pool)
        .await
        .unwrap();
    let source_profile = unique_profile_name();
    let target_profile = unique_profile_name();
    crate::common::enable_profile_modules(&source_pool, &source_profile, &["accounting"]).await;
    crate::common::enable_profile_modules(&target_pool, &target_profile, &["accounting"]).await;
    post_table_definition(
        &source_pool,
        PostTableDefinitionRequest {
            profile_name: source_profile.clone(),
            table_name: ACCOUNT_TABLE.into(),
            columns: vec![column("account", "account"), column("note", "text")],
            accounting_currency: "EUR".into(),
            rate_source_id: String::new(),
            ..Default::default()
        },
    )
    .await
    .expect("source accounting table");

    let blueprint_json = export(&source_pool, &source_profile).await;
    let plan = plan_profile_blueprint_import(
        &target_pool,
        PlanProfileBlueprintImportRequest { keep_existing_tables: Vec::new(),
            target_profile_name: target_profile.clone(),
            blueprint_json: blueprint_json.clone(),
        },
    )
    .await
    .expect("import preflight");
    assert!(plan.can_import, "preflight conflicts: {:?}", plan.actions);

    import_profile_blueprint(
        &target_pool,
        ImportProfileBlueprintRequest { keep_existing_tables: Vec::new(),
            target_profile_name: target_profile.clone(),
            blueprint_json,
            expected_plan_sha256: plan.plan_sha256,
        },
        actor,
    )
    .await
    .expect("blueprint import");

    let linked_table: (String, String) = sqlx::query_as(
        r#"SELECT target.table_name, target.table_kind
           FROM profile_account_definitions account_definition
           JOIN table_definitions source ON source.id = account_definition.table_definition_id
           JOIN schemas profile ON profile.id = account_definition.schema_id
             AND profile.id = source.schema_id
           JOIN table_definition_columns account_column ON account_column.id = account_definition.account_column_id
             AND account_column.table_definition_id = source.id
           JOIN pg_catalog.pg_constraint account_fk
             ON account_fk.conrelid = to_regclass(format('%I.%I', profile.name, source.table_name))
             AND account_fk.contype = 'f'
           JOIN pg_catalog.pg_attribute attribute ON attribute.attrelid = account_fk.conrelid
             AND attribute.attname = account_column.physical_name
             AND account_fk.conkey = ARRAY[attribute.attnum]
           JOIN table_definitions target ON target.schema_id = profile.id
           JOIN table_storage_bindings target_storage ON target_storage.table_definition_id = target.id
             AND account_fk.confrelid = to_regclass(format('%I.%I',
                 target_storage.storage->>'schema', target_storage.storage->>'relation'))
           WHERE profile.name = $1 AND source.table_name = $2
             AND LOWER(account_column.field_type) = 'account'"#,
    ).bind(&target_profile).bind(ACCOUNT_TABLE).fetch_one(&target_pool).await
        .expect("imported account registration and ledger foreign key");
    assert_eq!(linked_table, ("ledger_accounts".into(), "system_locked".into()));
}

#[tokio::test]
#[parallel(db)]
async fn portable_blueprint_round_trips_lifecycle_policies_and_accepts_legacy_blueprints() {
    use server::table_definition::lifecycle_policy::{
        ProfileApprovalPolicy, TableLifecyclePolicy,
        load_table_lifecycle_policy, set_table_lifecycle_policy,
    };

    let source_pool = setup_isolated_db().await;
    let target_pool = setup_isolated_db().await;
    ensure_rbac(&source_pool).await;
    ensure_rbac(&target_pool).await;
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&target_pool)
        .await
        .unwrap();

    let source_profile = unique_profile_name();
    let target_profile = unique_profile_name();
    let legacy_profile = unique_profile_name();

    for (name, columns) in [
        (
            "orders",
            vec![ColumnDefinition {
                name: "Code".into(),
                field_type: "text".into(),
                ..Default::default()
            }],
        ),
        (
            "order_lines",
            vec![
                ColumnDefinition {
                    name: "Parent Order".into(),
                    field_type: "link(orders)".into(),
                    ..Default::default()
                },
                ColumnDefinition {
                    name: "Note".into(),
                    field_type: "text".into(),
                    ..Default::default()
                },
            ],
        ),
        (
            "audit_trail",
            vec![ColumnDefinition {
                name: "Message".into(),
                field_type: "text".into(),
                ..Default::default()
            }],
        ),
    ] {
        post_table_definition(
            &source_pool,
            PostTableDefinitionRequest {
                profile_name: source_profile.clone(),
                table_name: name.into(),
                columns,
                ..Default::default()
            },
        )
        .await
        .expect("create source table");
    }

    let order_policy = TableLifecyclePolicy {
        on_profile_approval: ProfileApprovalPolicy::KeepOpen,
        ..TableLifecyclePolicy::default()
    };
    set_table_lifecycle_policy(&source_pool, &source_profile, "orders", order_policy.clone(), 1)
        .await
        .expect("set orders policy");
    let lines = server::catalog::shared::table_resolution::resolve_visible_table(
        &*source_pool, &source_profile, "order_lines",
    ).await.unwrap();
    let line_policy = TableLifecyclePolicy {
        owner_link_column: Some("Parent Order".into()),
        ..TableLifecyclePolicy::default()
    };
    set_table_lifecycle_policy(&source_pool, &source_profile, "order_lines", line_policy, 1)
        .await
        .expect("set order_lines policy");
    let blueprint_json = export_profile_blueprint(
        &source_pool,
        ExportProfileBlueprintRequest {
            profile_name: source_profile.clone(),
            table_names: Vec::new(),
        },
    )
    .await
    .expect("export blueprint")
    .blueprint_json;

    // The blueprint stores the owner link by its public display alias.
    let parsed = common::blueprint::parse(&blueprint_json).expect("parse exported blueprint");
    let exported_lines = parsed
        .tables
        .iter()
        .find(|table| table.name == "order_lines")
        .unwrap();
    assert_eq!(exported_lines.lifecycle_policy.owner_link_column.as_deref(), Some("Parent Order"));

    let copy = unique_profile_name();
    server::table_definition::copy_profile(&source_pool, common::proto::kompress::table_definition::CopyProfileRequest {
        source_profile_name: source_profile.clone(), target_profile_name: copy.clone(),
        table_names: vec!["orders".into(), "order_lines".into()],
    }).await.unwrap();
    let copied = server::catalog::shared::table_resolution::resolve_visible_table(
        &*source_pool, &copy, "order_lines",
    ).await.unwrap();
    assert_eq!(
        load_table_lifecycle_policy(&source_pool, copied.table_definition_id).await.unwrap(),
        load_table_lifecycle_policy(&source_pool, lines.table_definition_id).await.unwrap(),
    );

    let plan = plan_profile_blueprint_import(
        &target_pool,
        PlanProfileBlueprintImportRequest {
            target_profile_name: target_profile.clone(),
            blueprint_json: blueprint_json.clone(),
            keep_existing_tables: Vec::new(),
        },
    )
    .await
    .expect("plan import");
    assert!(plan.can_import, "preflight conflicts: {:?}", plan.actions);

    import_profile_blueprint(
        &target_pool,
        ImportProfileBlueprintRequest {
            target_profile_name: target_profile.clone(),
            blueprint_json,
            expected_plan_sha256: plan.plan_sha256,
            keep_existing_tables: Vec::new(),
        },
        actor,
    )
    .await
    .expect("import blueprint");

    let table_id = |pool: DatabaseContext, profile: String, table: &'static str| async move {
        sqlx::query_scalar::<_, i64>(
            "SELECT d.id FROM table_definitions d
             JOIN schemas s ON s.id = d.schema_id
             WHERE s.name = $1 AND d.table_name = $2 AND d.deleted = FALSE",
        )
        .bind(&profile)
        .bind(table)
        .fetch_one(&pool)
        .await
        .unwrap()
    };

    let orders_id = table_id(target_pool.clone(), target_profile.clone(), "orders").await;
    let lines_id = table_id(target_pool.clone(), target_profile.clone(), "order_lines").await;
    let audit_id = table_id(target_pool.clone(), target_profile.clone(), "audit_trail").await;

    assert_eq!(
        load_table_lifecycle_policy(&target_pool, orders_id)
            .await
            .unwrap(),
        order_policy
    );
    assert_eq!(
        load_table_lifecycle_policy(&target_pool, audit_id)
            .await
            .unwrap(),
        TableLifecyclePolicy::default()
    );
    let imported_line_policy = load_table_lifecycle_policy(&target_pool, lines_id)
        .await
        .unwrap();
    let parent_physical: String = sqlx::query_scalar(
        "SELECT physical_name FROM table_definition_columns
         WHERE table_definition_id = $1 AND display_name = 'Parent Order'",
    )
    .bind(lines_id)
    .fetch_one(&target_pool)
    .await
    .unwrap();
    assert_eq!(imported_line_policy.owner_link_column.as_deref(), Some(parent_physical.as_str()));

    // Legacy v5 blueprints without ownership use the default policy.
    let legacy_json = serde_json::json!({
        "format": common::blueprint::FORMAT,
        "version": common::blueprint::VERSION,
        "source_profile": "legacy_src",
        "profile": { "is_active": true },
        "tables": [{
            "name": "legacy_notes",
            "columns": [{ "name": "Body", "field_type": "text" }]
        }],
        "reports": [],
        "modules": [],
        "module_tables": []
    })
    .to_string();
    let legacy_plan = plan_profile_blueprint_import(
        &target_pool,
        PlanProfileBlueprintImportRequest {
            target_profile_name: legacy_profile.clone(),
            blueprint_json: legacy_json.clone(),
            keep_existing_tables: Vec::new(),
        },
    )
    .await
    .expect("plan legacy import");
    assert!(legacy_plan.can_import);
    import_profile_blueprint(
        &target_pool,
        ImportProfileBlueprintRequest {
            target_profile_name: legacy_profile.clone(),
            blueprint_json: legacy_json,
            expected_plan_sha256: legacy_plan.plan_sha256,
            keep_existing_tables: Vec::new(),
        },
        actor,
    )
    .await
    .expect("import legacy blueprint");
    let legacy_id = table_id(target_pool.clone(), legacy_profile, "legacy_notes").await;
    assert_eq!(
        load_table_lifecycle_policy(&target_pool, legacy_id)
            .await
            .unwrap(),
        TableLifecyclePolicy::default()
    );
}

async fn round_trip_columns(pool: &DatabaseContext, profile: &str, columns: Vec<ColumnDefinition>) {
    post_table_definition(pool, PostTableDefinitionRequest {
        profile_name: profile.into(), table_name: "invoices".into(), columns, ..Default::default()
    }).await.unwrap();
    let blueprint_json = export(pool, profile).await;
    let target = unique_profile_name();
    let plan = plan_profile_blueprint_import(pool, PlanProfileBlueprintImportRequest {
        target_profile_name: target.clone(), blueprint_json: blueprint_json.clone(), ..Default::default()
    }).await.unwrap();
    assert!(plan.can_import, "{:?}", plan.actions);
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(pool).await.unwrap();
    let tables = |json: &str| serde_json::from_str::<serde_json::Value>(json).unwrap()["tables"].clone();
    let expected = tables(&blueprint_json);
    import_profile_blueprint(pool, ImportProfileBlueprintRequest {
        target_profile_name: target.clone(), blueprint_json, expected_plan_sha256: plan.plan_sha256,
        ..Default::default()
    }, actor).await.unwrap();
    assert_eq!(tables(&export(pool, &target).await), expected);
}

#[tokio::test]
#[parallel(db)]
async fn portable_copied_accounting_amount_round_trips() {
    use common::proto::kompress::table_definition::{AccountingDefinition, LinkMode, LinkedValueDefinition};

    let pool = setup_isolated_db().await;
    let profile = crate::common::test_profile_name(&pool).await;
    crate::common::provision_accounting(&pool, &profile).await;
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "invoice_headers".into(),
        columns: vec![
            ColumnDefinition { currency: "EUR".into(), ..column("total", "money") },
            column("issued", "date"), column("number", "text"),
        ],
        ..Default::default()
    }).await.unwrap();
    let linked = |name: &str, mode: LinkMode| ColumnDefinition {
        linked_value: Some(LinkedValueDefinition {
            link_column: "header".into(), source_column: name.into(),
            mode: mode.into(), ..Default::default()
        }),
        ..column(name, "")
    };
    round_trip_columns(&pool, &profile, vec![
        column("header", "link(invoice_headers)"),
        ColumnDefinition {
            accounting: Some(AccountingDefinition {
                name_column: "number".into(), tax_point_date_column: "issued".into(),
                accounting_amount_column: "total".into(),
            }),
            ..column("accounting", "accounting")
        },
        linked("total", LinkMode::Copied),
        linked("issued", LinkMode::Lookup),
        linked("number", LinkMode::Lookup),
    ]).await;
}

#[tokio::test]
#[parallel(db)]
async fn portable_accounting_amount_with_a_ledger_posting_round_trips() {
    use common::proto::kompress::table_definition::{AccountingDefinition, LedgerPostingDefinition, LedgerPostingDirection};

    let pool = setup_isolated_db().await;
    let profile = crate::common::test_profile_name(&pool).await;
    crate::common::provision_accounting(&pool, &profile).await;
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "balances".into(),
        columns: vec![ColumnDefinition { currency: "EUR".into(), quantity_ledger: true, ..column("balance", "money") }],
        ..Default::default()
    }).await.unwrap();
    round_trip_columns(&pool, &profile, vec![
        column("target", "link(balances)"),
        ColumnDefinition {
            currency: "EUR".into(),
            ledger_postings: vec![LedgerPostingDefinition {
                link_column: "target".into(), target_column: "balance".into(),
                direction: LedgerPostingDirection::Add.into(), ..Default::default()
            }],
            ..column("amount", "money")
        },
        ColumnDefinition {
            accounting: Some(AccountingDefinition { accounting_amount_column: "amount".into(), ..Default::default() }),
            ..column("accounting", "accounting")
        },
    ]).await;
}

/// Nothing links to the payments, they link to the ledger they post into.
#[tokio::test]
#[parallel(db)]
async fn export_takes_general_tables_that_post_into_an_exported_ledger() {
    use common::proto::kompress::table_definition::{LedgerPostingDefinition, LedgerPostingDirection};

    let source = setup_isolated_db().await;
    let profile = unique_profile_name();
    let ledger = || ColumnDefinition { currency: "EUR".into(), quantity_ledger: true, ..column("paid", "money") };
    let posting = || ColumnDefinition {
        currency: "EUR".into(),
        ledger_postings: vec![LedgerPostingDefinition {
            link_column: "target".into(), target_column: "paid".into(),
            direction: LedgerPostingDirection::Add.into(), ..Default::default()
        }],
        ..column("amount", "money")
    };
    for (global, name, columns) in [
        (true, "invoices", vec![column("number", "text"), ledger()]),
        (true, "payments", vec![column("target", "link(invoices)"), posting()]),
        (false, "orders", vec![column("invoice", "link(invoices)")]),
        (false, "cards", vec![column("number", "text"), ledger()]),
        (false, "receipts", vec![column("target", "link(cards)"), posting()]),
    ] {
        post_table_definition(&source, PostTableDefinitionRequest {
            profile_name: if global { String::new() } else { profile.clone() },
            global, table_name: name.into(), columns, ..Default::default()
        }).await.unwrap_or_else(|error| panic!("create {name}: {error:?}"));
    }

    let blueprint_json = export(&source, &profile).await;
    let blueprint: common::blueprint::Blueprint = serde_json::from_str(&blueprint_json).unwrap();
    let payments = blueprint.tables.iter().find(|table| table.name == "payments").expect("payments are exported");
    assert!(payments.global);
    let amount = payments.columns.iter().find(|column| column.name == "amount").unwrap();
    assert_eq!(amount.ledger_postings.len(), 1);

    // Yearly tables keep their choice, the receipts were not asked for.
    let cards = export_profile_blueprint(&source, ExportProfileBlueprintRequest {
        profile_name: profile, table_names: vec!["cards".into()],
    }).await.unwrap().blueprint_json;
    let cards: common::blueprint::Blueprint = serde_json::from_str(&cards).unwrap();
    assert_eq!(cards.tables.iter().map(|table| table.name.as_str()).collect::<Vec<_>>(), ["cards"]);

    let target = setup_isolated_db().await;
    ensure_rbac(&target).await;
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'").fetch_one(&target).await.unwrap();
    import_prepared_blueprint(&target, &unique_profile_name(), "general ledger", blueprint_json, actor).await;
    let imported: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM active_table_definitions WHERE table_name = 'payments' AND is_global)",
    ).fetch_one(&target).await.unwrap();
    assert!(imported);
}
