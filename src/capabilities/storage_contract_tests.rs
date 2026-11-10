use std::collections::BTreeSet;

use common::proto::komp_ac::table_definition::{
    ModuleScope, SetModuleConfigurationRequest, module_scope,
};
use sqlx::PgPool;

use super::registry;
use super::runtime::configuration;
use crate::db::DatabaseContext;

async fn check_catalog(pool: &PgPool, module_id: &str, profile: &str) -> Vec<(i64, String)> {
    let selected = registry().selected(&[module_id.to_string()]).unwrap();
    let declared: BTreeSet<_> = selected.entries[0]
        .tables()
        .iter()
        .filter(|table| table.required_modules().all(|id| selected.contains(id)))
        .map(|table| table.name().to_string())
        .collect();
    let registered: BTreeSet<String> = sqlx::query_scalar::<_, String>(
        "SELECT definition.table_name
         FROM table_definitions definition
         JOIN schemas profile ON profile.id = definition.schema_id
         JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         WHERE profile.name = $1 AND binding.owner_module = $2 AND definition.deleted = FALSE",
    )
    .bind(profile)
    .bind(module_id)
    .fetch_all(pool)
    .await
    .unwrap()
    .into_iter()
    .collect();
    assert_eq!(
        registered, declared,
        "{module_id} must register every declaration for {profile}"
    );

    let tables: Vec<(i64, String)> = sqlx::query_as(
        "SELECT definition.id, definition.table_name
         FROM table_definitions definition
         JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = $1 AND definition.deleted = FALSE
         ORDER BY definition.table_name",
    )
    .bind(profile)
    .fetch_all(pool)
    .await
    .unwrap();
    for (id, name) in &tables {
        let source = crate::catalog::shared::table_source::load(pool, *id)
            .await
            .unwrap_or_else(|error| panic!("{module_id}: cannot load {profile}/{name}: {error:?}"));
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT * FROM {} AS module_storage LIMIT 0",
            source.read_sql(),
        )))
        .fetch_all(pool)
        .await
        .unwrap_or_else(|error| {
            panic!("{module_id}: catalog read for {profile}/{name} failed: {error}")
        });
    }
    tables
}

/// Modules that refuse to activate until the profile has an accounting
/// currency; every other module must activate without one.
const NEEDS_ACCOUNTING_CURRENCY: [&str; 1] = ["single_entry_accounting"];

async fn check_module(pool: PgPool, module_id: &str) {
    crate::db::migrate(&pool)
        .await
        .expect("Core migrations must succeed on an empty database");
    sqlx::query("INSERT INTO schemas (name) VALUES ('contract_first'), ('contract_unused')")
        .execute(&pool)
        .await
        .unwrap();
    let db = DatabaseContext::uncached(pool.clone());
    let selected = registry().selected(&[module_id.to_string()]).unwrap();
    let enabled_modules = std::iter::once(module_id.to_string())
        .chain((module_id == "einvoicing").then(|| "xml".to_string()))
        .chain(
            selected.entries[0]
                .requested_data()
                .iter()
                .map(|export| export.provider().to_string()),
        )
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let mut catalogs = Vec::new();
    for profile in ["contract_first", "contract_second"] {
        if profile == "contract_second" {
            sqlx::query("INSERT INTO schemas (name) VALUES ($1)")
                .bind(profile)
                .execute(&pool)
                .await
                .unwrap();
        }
        configuration::set_configuration(
            &db,
            SetModuleConfigurationRequest {
                data_access_updates: Vec::new(),
                accounting_currency: if NEEDS_ACCOUNTING_CURRENCY.contains(&module_id) {
                    "EUR".into()
                } else {
                    String::new()
                },
                scope: Some(ModuleScope {
                    target: Some(module_scope::Target::ProfileName(profile.to_string())),
                }),
                enabled_modules: enabled_modules.clone(),
            },
        )
        .await
        .unwrap_or_else(|error| {
            panic!("{module_id}: migration or activation for {profile} failed: {error:?}")
        });
        catalogs.push((profile, check_catalog(&pool, module_id, profile).await));
    }

    crate::db::migrate(&pool)
        .await
        .unwrap_or_else(|error| panic!("{module_id}: startup after activation failed: {error}"));
    for (profile, before) in catalogs {
        assert_eq!(
            check_catalog(&pool, module_id, profile).await,
            before,
            "{module_id}: startup must preserve catalog IDs for {profile}",
        );
    }
    let unused_tables: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM table_definitions definition
         JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = 'contract_unused'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        unused_tables, 0,
        "{module_id} must not provision an unselected profile"
    );
}

macro_rules! module_storage_contract_tests {
    ($($module:ident),+ $(,)?) => {
        #[test]
        fn every_installed_module_has_a_storage_contract_test() {
            let installed: BTreeSet<_> = registry().ids().into_iter().collect();
            let covered = BTreeSet::from([$(stringify!($module)),+]);
            assert_eq!(installed, covered, "Add new modules to module_storage_contract_tests!");
        }

        $(
            #[sqlx::test(migrations = false)]
            async fn $module(pool: PgPool) {
                check_module(pool, stringify!($module)).await;
            }
        )+
    };
}

#[cfg(not(feature = "custom_eshop"))]
module_storage_contract_tests!(
    accounting,
    single_entry_accounting,
    exchange_rates,
    documents_typst,
    documents_text,
    financial_reports_basic,
    companies,
    companies_cz,
    companies_sk,
    company_directory,
    pricing,
    bank_reconciliation,
    inventory_valuation,
    sales,
    posting_templates,
    carry_manual,
    carry_basic,
    carry_exact,
    xml,
    einvoicing,
    legal_archive
);
#[cfg(feature = "custom_eshop")]
module_storage_contract_tests!(
    eshop,
    accounting,
    single_entry_accounting,
    exchange_rates,
    documents_typst,
    documents_text,
    financial_reports_basic,
    companies,
    companies_cz,
    companies_sk,
    company_directory,
    pricing,
    bank_reconciliation,
    inventory_valuation,
    sales,
    posting_templates,
    carry_manual,
    carry_basic,
    carry_exact,
    xml,
    einvoicing,
    legal_archive
);

#[sqlx::test(migrations = false)]
async fn inventory_integration_tables_follow_both_module_selections(pool: PgPool) {
    sqlx::migrate!().run(&pool).await.unwrap();
    let inventory_storage_exists: bool =
        sqlx::query_scalar("SELECT to_regclass('public.stock_rules') IS NOT NULL")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(!inventory_storage_exists);
    let schema_id: i64 = sqlx::query_scalar(
        "INSERT INTO schemas (name) VALUES ('integration_contract') RETURNING id",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let db = DatabaseContext::uncached(pool.clone());
    let mut first_id = None;
    for (enabled, visible) in [
        (vec!["accounting"], false),
        (vec!["accounting", "inventory_valuation"], true),
        (vec!["accounting"], false),
        (vec!["accounting", "inventory_valuation"], true),
    ] {
        configuration::set_configuration(
            &db,
            SetModuleConfigurationRequest {
                scope: Some(ModuleScope {
                    target: Some(module_scope::Target::ProfileName(
                        "integration_contract".into(),
                    )),
                }),
                enabled_modules: enabled.into_iter().map(str::to_string).collect(),
                accounting_currency: String::new(),
                data_access_updates: Vec::new(),
            },
        )
        .await
        .unwrap();
        let mut tx = pool.begin().await.unwrap();
        crate::modules::accounting::provision_accounts_system_table(
            &mut tx,
            schema_id,
            "integration_contract",
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        let row: Option<(i64, String)> = sqlx::query_as(
            "SELECT definition.id, binding.owner_module FROM table_definitions definition
             JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
             JOIN schemas profile ON profile.id = definition.schema_id
             WHERE profile.name = 'integration_contract' AND definition.canonical_table_name = 'stock_rules'
               AND definition.deleted = FALSE",
        ).fetch_optional(&pool).await.unwrap();
        assert_eq!(row.is_some(), visible);
        if let Some((id, owner)) = row {
            assert_eq!(owner, "accounting");
            if let Some(previous) = first_id {
                assert_eq!(previous, id);
            }
            first_id = Some(id);
        }
    }
}

#[sqlx::test(migrations = false)]
async fn accounting_currency_is_set_once_and_never_replaced(pool: PgPool) {
    crate::db::migrate(&pool).await.unwrap();
    let schema_id: i64 =
        sqlx::query_scalar("INSERT INTO schemas (name) VALUES ('currency_contract') RETURNING id")
            .fetch_one(&pool)
            .await
            .unwrap();
    let db = DatabaseContext::uncached(pool.clone());
    let settings = |currency: &str| SetModuleConfigurationRequest {
        scope: Some(ModuleScope {
            target: Some(module_scope::Target::ProfileName("currency_contract".into())),
        }),
        enabled_modules: vec!["accounting".into()],
        accounting_currency: currency.into(),
        data_access_updates: Vec::new(),
    };
    // Settings, then the same currency again, as a re-saved form sends it.
    for currency in ["EUR", "EUR"] {
        configuration::set_configuration(&db, settings(currency))
            .await
            .unwrap();
    }
    let replaced = configuration::set_configuration(&db, settings("USD"))
        .await
        .unwrap_err();
    assert_eq!(replaced.code(), tonic::Code::FailedPrecondition);
    // Profile copies and blueprint imports write through the same helper.
    let mut tx = pool.begin().await.unwrap();
    configuration::set_accounting_currency(&mut tx, schema_id, "EUR")
        .await
        .unwrap();
    let replaced = configuration::set_accounting_currency(&mut tx, schema_id, "USD")
        .await
        .unwrap_err();
    assert_eq!(replaced.code(), tonic::Code::FailedPrecondition);
    drop(tx);
    let stored: Option<String> =
        sqlx::query_scalar("SELECT accounting_currency FROM schemas WHERE id = $1")
            .bind(schema_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(stored.as_deref(), Some("EUR"));
}

#[sqlx::test(migrations = false)]
async fn company_directory_export_matches_demo3_blueprint(pool: PgPool) {
    check_module(pool.clone(), "company_directory").await;
    let schema_id: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = 'contract_first'")
        .fetch_one(&pool).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    let configurations = crate::catalog::module_tables::processing::export_configurations(&mut tx, schema_id)
        .await.unwrap();
    let exported = configurations.iter().find(|table| table.table == "company_directory").unwrap();
    let blueprint_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../profile_export1/company_lookup_demo/company_lookup_demo3.komp-ac-profile.json");
    let blueprint: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(blueprint_path).unwrap(),
    ).unwrap();
    let expected = blueprint["module_tables"].as_array().unwrap().iter()
        .find(|table| table["table"] == "company_directory").unwrap();
    assert_eq!(&serde_json::to_value(exported).unwrap(), expected);
    let columns: Vec<(String, bool)> = sqlx::query_as(
        "SELECT column_name, is_nullable = 'NO' FROM information_schema.columns
         WHERE table_schema = 'public' AND table_name = 'company_directory'
         AND column_name IN ('name', 'country_code', 'source', 'source_id', 'status', 'street', 'vat_id')",
    ).fetch_all(&pool).await.unwrap();
    assert_eq!(columns.len(), 7);
    for (name, required) in columns {
        assert_eq!(required, matches!(name.as_str(), "name" | "country_code"), "{name}");
    }
}
