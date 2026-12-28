//! Bug hunt: profile copy, blueprint import and formula paths.
//!
//! Every test states the correct behaviour, so it fails while its bug exists.

#[path = "common/mod.rs"]
#[allow(dead_code)]
mod common;

use ::common::blueprint::{FORMAT, VERSION};
use ::common::cell_input::value_writes;
use ::common::proto::kompress::common::{CellValue, CurrencyFill, cell_value::Kind};
use ::common::proto::kompress::table_definition::{
    AddTableColumnsRequest, ColumnDefinition, CopyProfileRequest, ExportProfileBlueprintRequest,
    GetProfileDetailsRequest, ImportProfileBlueprintRequest, ModuleScope,
    PlanProfileBlueprintImportRequest, PlanProfileBlueprintImportResponse,
    PostTableDefinitionRequest, RowCurrencyDefinition, SetModuleConfigurationRequest, TableDetail,
    module_scope, table_definition_server::TableDefinition,
};
use ::common::proto::kompress::table_script::PostTableScriptRequest;
use ::common::proto::kompress::tables_data::{GetTableDataRequest, PostTableDataRequest};
use ::common::relationship::{RelationshipLink, resolve_anchored_relationship_path};
use server::auth::{error::AuthError, rbac};
use server::db::DatabaseContext;
use server::search::IndexCommand;
use server::table_definition::{
    add_table_columns, copy_profile, export_profile_blueprint, get_profile_details,
    import_profile_blueprint, plan_profile_blueprint_import, post_table_definition,
};
use server::table_script::post_table_script;
use server::tables_data::{get_table_data, post_table_data};
use tokio::sync::mpsc;

use crate::common::{
    integer_cell, link_cell, money_cell, setup_isolated_db, superadmin_request, unique_profile_name,
};

const DIRECTORY: &str = ::common::company_registry::DIRECTORY_MODULE;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn column(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.to_string(),
        field_type: field_type.to_string(),
        ..Default::default()
    }
}

fn text_cell(value: &str) -> CellValue {
    CellValue {
        kind: Some(Kind::Text(value.to_string())),
    }
}

fn indexer_channel() -> mpsc::Sender<IndexCommand> {
    let (sender, mut receiver) = mpsc::channel(100);
    tokio::spawn(async move { while receiver.recv().await.is_some() {} });
    sender
}

async fn ensure_rbac(pool: &DatabaseContext) {
    match rbac::init_rbac(pool).await {
        Ok(()) => {}
        Err(AuthError::ConfigError(message)) if message == "RBAC already initialized" => {}
        Err(error) => panic!("setup: initialize RBAC: {error}"),
    }
}

async fn define(
    pool: &DatabaseContext,
    profile: &str,
    table: &str,
    columns: Vec<ColumnDefinition>,
) {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            profile_name: profile.to_string(),
            table_name: table.to_string(),
            columns,
            ..Default::default()
        },
    )
    .await
    .unwrap_or_else(|error| panic!("setup: create table {profile}.{table}: {error}"));
}

async fn table_id(pool: &DatabaseContext, profile: &str, table: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT td.id FROM table_definitions td JOIN schemas s ON s.id = td.schema_id
         WHERE s.name = $1 AND td.table_name = $2",
    )
    .bind(profile)
    .bind(table)
    .fetch_one(pool)
    .await
    .unwrap_or_else(|error| panic!("setup: find table {profile}.{table}: {error}"))
}

fn formula(table_definition_id: i64, column: &str, script: &str) -> PostTableScriptRequest {
    PostTableScriptRequest {
        table_definition_id,
        target_column: column.to_string(),
        script: script.to_string(),
        description: String::new(),
        enforcement: Default::default(),
        display_equation: String::new(),
    }
}

async fn table_details(pool: &DatabaseContext, profile: &str, table: &str) -> TableDetail {
    ensure_rbac(pool).await;
    get_profile_details(
        pool,
        superadmin_request(GetProfileDetailsRequest {
            profile_name: profile.to_string(),
        }),
    )
    .await
    .unwrap_or_else(|error| panic!("setup: read profile {profile}: {error}"))
    .into_inner()
    .tables
    .into_iter()
    .find(|detail| detail.name == table)
    .unwrap_or_else(|| panic!("setup: profile {profile} should list table {table}"))
}

async fn copy_one_table(pool: &DatabaseContext, source: &str, target: &str, table: &str) {
    copy_profile(
        pool,
        CopyProfileRequest {
            source_profile_name: source.to_string(),
            target_profile_name: target.to_string(),
            table_names: vec![table.to_string()],
        },
    )
    .await
    .unwrap_or_else(|error| {
        panic!("setup: copy {table} into a profile that has its linked table: {error}")
    });
}

async fn insert(
    pool: &DatabaseContext,
    profile: &str,
    table: &str,
    values: Vec<(&str, CellValue)>,
) -> Result<i64, tonic::Status> {
    post_table_data(
        pool,
        PostTableDataRequest {
            profile_name: profile.to_string(),
            table_name: table.to_string(),
            data: value_writes(
                values
                    .into_iter()
                    .map(|(name, value)| (name.to_string(), value)),
            ),
        },
        &indexer_channel(),
    )
    .await
    .map(|response| response.inserted_id)
}

/// Checks and then imports a blueprint, as the import screen does.
async fn check_and_import(
    pool: &DatabaseContext,
    target: &str,
    blueprint_json: &str,
) -> (
    PlanProfileBlueprintImportResponse,
    Result<(), tonic::Status>,
) {
    let actor: uuid::Uuid =
        sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
            .fetch_one(pool)
            .await
            .expect("setup: the superadmin should exist");
    let plan = plan_profile_blueprint_import(
        pool,
        PlanProfileBlueprintImportRequest {
            target_profile_name: target.to_string(),
            blueprint_json: blueprint_json.to_string(),
            keep_existing_tables: Vec::new(),
        },
    )
    .await
    .expect("setup: the blueprint should be readable");
    let imported = import_profile_blueprint(
        pool,
        ImportProfileBlueprintRequest {
            target_profile_name: target.to_string(),
            blueprint_json: blueprint_json.to_string(),
            expected_plan_sha256: plan.plan_sha256.clone(),
            keep_existing_tables: Vec::new(),
        },
        actor,
    )
    .await
    .map(|_| ());
    (plan, imported)
}

async fn enable_global_directory(pool: &DatabaseContext) {
    ensure_rbac(pool).await;
    server::table_definition::grpc::TableDefinitionService::new(pool.clone())
        .set_module_configuration(superadmin_request(SetModuleConfigurationRequest {
            scope: Some(ModuleScope {
                target: Some(module_scope::Target::ProfileName("global".to_string())),
            }),
            enabled_modules: vec![DIRECTORY.to_string()],
            ..Default::default()
        }))
        .await
        .expect("setup: switch the company directory on for shared tables");
}

/// A made up year file: a shared `suppliers` table that links to the company
/// directory, and the year's own `orders`.
fn year_file(modules: &[&str]) -> String {
    serde_json::json!({
        "format": FORMAT,
        "version": VERSION,
        "source_profile": "made_up_year",
        "profile": { "is_active": true },
        "tables": [
            {
                "name": "suppliers",
                "global": true,
                "columns": [
                    { "name": "nickname", "field_type": "text" },
                    { "name": "company", "field_type": "link(company_directory)" }
                ]
            },
            {
                "name": "orders",
                "columns": [
                    { "name": "supplier", "field_type": "link(suppliers)" },
                    { "name": "note", "field_type": "text" }
                ]
            }
        ],
        "reports": [],
        "modules": modules,
        "module_tables": []
    })
    .to_string()
}

/// The table the shared `suppliers` table links to, if any.
async fn suppliers_link_target(pool: &DatabaseContext) -> Option<String> {
    sqlx::query_scalar(
        "SELECT target.table_name FROM table_definition_links link
         JOIN table_definitions owner ON owner.id = link.source_table_id
         JOIN table_definitions target ON target.id = link.linked_table_id
         WHERE owner.table_name = 'suppliers' AND owner.is_global",
    )
    .fetch_optional(pool)
    .await
    .expect("setup: read the link of the shared table")
}

// ---------------------------------------------------------------------------
// profile_copy_rebinds_script_columns
// ---------------------------------------------------------------------------

/// Two profiles whose `products` tables have the same two columns, created in
/// a different order. Only `orders`, with its formula, is copied across.
async fn copied_orders_formula() -> (DatabaseContext, String) {
    let pool = setup_isolated_db().await;
    let source = unique_profile_name();
    let target = unique_profile_name();
    define(
        &pool,
        &source,
        "products",
        vec![column("price", "int"), column("tax", "int")],
    )
    .await;
    define(
        &pool,
        &target,
        "products",
        vec![column("tax", "int"), column("price", "int")],
    )
    .await;
    define(
        &pool,
        &source,
        "orders",
        vec![
            column("product", "link(products)"),
            column("quantity", "int"),
            column("total", "int"),
        ],
    )
    .await;
    post_table_script(
        &pool,
        formula(
            table_id(&pool, &source, "orders").await,
            "total",
            r#"(decimal-mul (steel_get_column "product" "price") (steel_get_column "quantity"))"#,
        ),
    )
    .await
    .expect("setup: save the formula in the source profile");
    copy_one_table(&pool, &source, &target, "orders").await;
    (pool, target)
}

#[tokio::test]
async fn copied_formula_still_names_the_column_its_author_wrote() {
    let (pool, target) = copied_orders_formula().await;

    let scripts = table_details(&pool, &target, "orders").await.scripts;
    let formulas = scripts
        .iter()
        .map(|script| (script.target_column.as_str(), script.script.as_str()))
        .collect::<Vec<_>>();

    assert_eq!(
        formulas,
        vec![(
            "total",
            r#"(decimal-mul (steel_get_column "product" "price") (steel_get_column "quantity"))"#
        )],
        "the copied formula must read the product's price, as in the source profile",
    );
}

#[tokio::test]
async fn copied_formula_calculates_from_the_same_column() {
    let (pool, target) = copied_orders_formula().await;
    let product = insert(
        &pool,
        &target,
        "products",
        vec![("price", integer_cell(10)), ("tax", integer_cell(2))],
    )
    .await
    .expect("setup: save a product in the destination");
    let order = insert(
        &pool,
        &target,
        "orders",
        vec![
            ("product", link_cell(product)),
            ("quantity", integer_cell(3)),
        ],
    )
    .await
    .expect("setup: save an order in the destination and let the server calculate its total");

    let saved = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: target,
            table_name: "orders".to_string(),
            id: order,
        },
    )
    .await
    .expect("setup: read the order back")
    .data;

    assert_eq!(
        saved.get("total").map(String::as_str),
        Some("30"),
        "price 10 times quantity 3 must be 30; 6 means the tax column (2) was read instead",
    );
}

/// Saves a partner billed in EUR and paying in CZK, then an invoice of 12.50 EUR.
async fn invoice_in_the_billing_currency(
    pool: &DatabaseContext,
    profile: &str,
) -> Result<i64, tonic::Status> {
    let partner = insert(
        pool,
        profile,
        "partners",
        vec![
            ("billed_in", text_cell("EUR")),
            ("paid_in", text_cell("CZK")),
        ],
    )
    .await
    .expect("setup: save a partner billed in EUR and paying in CZK");
    insert(
        pool,
        profile,
        "invoices",
        vec![
            ("partner", link_cell(partner)),
            ("price", money_cell("12.50", "EUR")),
        ],
    )
    .await
}

#[tokio::test]
async fn copied_amount_takes_its_currency_from_the_same_column() {
    let pool = setup_isolated_db().await;
    let source = unique_profile_name();
    let target = unique_profile_name();
    define(
        &pool,
        &source,
        "partners",
        vec![
            column("paid_in", "currency"),
            column("billed_in", "currency"),
        ],
    )
    .await;
    define(
        &pool,
        &target,
        "partners",
        vec![
            column("billed_in", "currency"),
            column("paid_in", "currency"),
        ],
    )
    .await;
    let mut price = column("price", "money");
    price.row_currency = Some(RowCurrencyDefinition {
        column: "price_currency".to_string(),
        fill: CurrencyFill::LockedToSource as i32,
        source_link_column: "partner".to_string(),
        source_column: "billed_in".to_string(),
    });
    define(
        &pool,
        &source,
        "invoices",
        vec![column("partner", "link(partners)"), price],
    )
    .await;
    copy_one_table(&pool, &source, &target, "invoices").await;
    invoice_in_the_billing_currency(&pool, &source)
        .await
        .expect("setup: the original table should accept 12.50 EUR for such a partner");

    let saved = invoice_in_the_billing_currency(&pool, &target).await;

    assert!(
        saved.is_ok(),
        "the copied price is billed in the partner's billing currency EUR, but saving 12.50 EUR was refused: {:?}",
        saved.err(),
    );
}

#[tokio::test]
async fn copied_data_menu_shows_the_same_linked_column() {
    let pool = setup_isolated_db().await;
    let source = unique_profile_name();
    let target = unique_profile_name();
    let blueprint_json = serde_json::json!({
        "format": FORMAT,
        "version": VERSION,
        "source_profile": "made_up_contacts",
        "profile": { "is_active": true },
        "tables": [
            {
                "name": "contacts",
                "columns": [
                    { "name": "phone", "field_type": "text" },
                    { "name": "vat_number", "field_type": "text" }
                ]
            },
            {
                "name": "visits",
                "columns": [
                    { "name": "contact", "field_type": "link(contacts)" },
                    { "name": "note", "field_type": "text" }
                ],
                "ui_helper": {
                    "data_menu": [
                        { "kind": "linked_column", "link_column": "contact", "source_column": "phone" }
                    ]
                }
            }
        ],
        "reports": [],
        "modules": [],
        "module_tables": []
    })
    .to_string();
    let (plan, imported) = check_and_import(&pool, &source, &blueprint_json).await;
    assert!(
        plan.can_import,
        "setup: the source profile should be importable: {:?}",
        plan.actions
    );
    imported.expect("setup: create the source profile with its data menu");
    define(
        &pool,
        &target,
        "contacts",
        vec![column("vat_number", "text"), column("phone", "text")],
    )
    .await;
    copy_one_table(&pool, &source, &target, "visits").await;

    let menu = table_details(&pool, &target, "visits")
        .await
        .ui_helper
        .map(|helper| helper.data_menu)
        .unwrap_or_default()
        .into_iter()
        .map(|item| (item.link_column, item.source_column))
        .collect::<Vec<_>>();

    assert_eq!(
        menu,
        vec![("contact".to_string(), "phone".to_string())],
        "the copied data menu must show the contact's phone, as in the source profile",
    );
}

// ---------------------------------------------------------------------------
// blueprint_cannot_enable_global_modules
// ---------------------------------------------------------------------------

#[tokio::test]
async fn blueprint_brings_the_directory_its_shared_table_links_to() {
    let pool = setup_isolated_db().await;

    let (plan, imported) = check_and_import(&pool, &unique_profile_name(), &year_file(&[])).await;

    assert!(
        imported.is_ok(),
        "a year file with a shared table linking to the company directory must import into an empty database; the check said can_import = {}, the import answered {:?}",
        plan.can_import,
        imported.err(),
    );
    assert_eq!(
        suppliers_link_target(&pool).await.as_deref(),
        Some("company_directory"),
        "the imported shared table must link to the shared company directory",
    );
}

#[tokio::test]
async fn import_check_and_import_agree_when_the_shared_directory_is_off() {
    let pool = setup_isolated_db().await;

    let (plan, imported) =
        check_and_import(&pool, &unique_profile_name(), &year_file(&[DIRECTORY])).await;

    assert_eq!(
        plan.can_import,
        imported.is_ok(),
        "the file lists the company directory and the database shares none; the check said can_import = {}, but the import answered {:?}",
        plan.can_import,
        imported.err(),
    );
}

#[tokio::test]
async fn import_check_and_import_agree_when_the_shared_directory_is_already_on() {
    let pool = setup_isolated_db().await;
    enable_global_directory(&pool).await;

    let (plan, imported) =
        check_and_import(&pool, &unique_profile_name(), &year_file(&[DIRECTORY])).await;

    assert_eq!(
        plan.can_import,
        imported.is_ok(),
        "the file lists the company directory and the database already shares one; the check said can_import = {}, but the import answered {:?}",
        plan.can_import,
        imported.err(),
    );
}

#[tokio::test]
async fn exported_profile_with_a_shared_directory_table_restores_in_an_empty_database() {
    let source_pool = setup_isolated_db().await;
    let source = unique_profile_name();
    enable_global_directory(&source_pool).await;
    post_table_definition(
        &source_pool,
        PostTableDefinitionRequest {
            profile_name: "global".to_string(),
            global: true,
            table_name: "suppliers".to_string(),
            columns: vec![
                column("nickname", "text"),
                column("company", "link(company_directory)"),
            ],
            ..Default::default()
        },
    )
    .await
    .expect("setup: create the shared suppliers table");
    define(
        &source_pool,
        &source,
        "orders",
        vec![
            column("supplier", "link(suppliers)"),
            column("note", "text"),
        ],
    )
    .await;
    let exported = export_profile_blueprint(
        &source_pool,
        ExportProfileBlueprintRequest {
            profile_name: source,
            table_names: Vec::new(),
        },
    )
    .await
    .expect("setup: export the profile")
    .blueprint_json;
    let empty_pool = setup_isolated_db().await;

    let (plan, imported) = check_and_import(&empty_pool, &unique_profile_name(), &exported).await;

    assert!(
        imported.is_ok(),
        "an unedited export must import into an empty database; the check said can_import = {}, the import answered {:?}",
        plan.can_import,
        imported.err(),
    );
    assert_eq!(
        suppliers_link_target(&empty_pool).await.as_deref(),
        Some("company_directory"),
        "the restored shared table must link to the shared company directory",
    );
}

// ---------------------------------------------------------------------------
// anchored_path_search_has_invalid_decomposition
// ---------------------------------------------------------------------------

fn relationship(source: &str, target: &str) -> RelationshipLink {
    RelationshipLink {
        source_table: source.to_string(),
        target_table: target.to_string(),
        fk_column: format!("{target}_link"),
    }
}

/// The only route from `job` to `cost` through `site`:
/// job, crew, region, site, plan, cost.
fn job_costs_through_site() -> Vec<RelationshipLink> {
    vec![
        relationship("job", "crew"),
        relationship("crew", "region"),
        relationship("site", "region"),
        relationship("plan", "site"),
        relationship("cost", "plan"),
    ]
}

fn route(links: &[RelationshipLink]) -> Result<Vec<String>, String> {
    resolve_anchored_relationship_path("job", "cost", "site", links)
        .map(|path| path.into_iter().map(|hop| hop.to_table).collect())
}

/// Passes today. Shows that the route itself is one the search supports.
#[test]
fn anchored_route_is_found_without_a_shortcut() {
    assert_eq!(
        route(&job_costs_through_site()),
        Ok(["crew", "region", "site", "plan", "cost"]
            .map(String::from)
            .to_vec()),
    );
}

#[test]
fn anchored_route_survives_a_shortcut_that_cannot_be_part_of_it() {
    let mut links = job_costs_through_site();
    // Through this link the site is reached over `plan`, which the way on to
    // `cost` needs again. The route above is still the only one that visits
    // every table once.
    links.push(relationship("job", "plan"));

    assert_eq!(
        route(&links),
        Ok(["crew", "region", "site", "plan", "cost"]
            .map(String::from)
            .to_vec()),
        "one valid route through the site exists and must be found",
    );
}

/// The same fault with a more ordinary layout. A payment also links to its
/// invoice, so the account is equally near over the payment. That way can never
/// be used, because the payment is where the route has to end.
#[test]
fn anchored_route_survives_an_equally_short_detour_that_cannot_be_part_of_it() {
    let links = [
        relationship("invoice", "customer"),
        relationship("customer", "account"),
        relationship("payment", "account"),
        relationship("payment", "invoice"),
    ];
    let route =
        resolve_anchored_relationship_path("invoice", "payment", "account", &links).map(|path| {
            path.into_iter()
                .map(|hop| hop.to_table)
                .collect::<Vec<String>>()
        });

    assert_eq!(
        route,
        Ok(["customer", "account", "payment"]
            .map(String::from)
            .to_vec()),
        "one valid route through the account exists and must be found",
    );
}

const COSTS_THROUGH_SITE: &str = r#"(steel_related_aggregate "sum" "costs" "amount" "sites")"#;

/// The same tables in a profile, with a saved formula that sums the costs
/// through the site, and an ordinary direct link added afterwards.
async fn job_formula_then_shortcut() -> (DatabaseContext, String) {
    let pool = setup_isolated_db().await;
    let profile = unique_profile_name();
    define(&pool, &profile, "regions", vec![column("name", "text")]).await;
    define(
        &pool,
        &profile,
        "crews",
        vec![column("region", "link(regions)")],
    )
    .await;
    define(
        &pool,
        &profile,
        "jobs",
        vec![column("crew", "link(crews)"), column("total", "text")],
    )
    .await;
    define(
        &pool,
        &profile,
        "sites",
        vec![column("region", "link(regions)")],
    )
    .await;
    define(
        &pool,
        &profile,
        "plans",
        vec![column("site", "link(sites)")],
    )
    .await;
    define(
        &pool,
        &profile,
        "costs",
        vec![column("plan", "link(plans)"), column("amount", "int")],
    )
    .await;
    post_table_script(
        &pool,
        formula(
            table_id(&pool, &profile, "jobs").await,
            "total",
            COSTS_THROUGH_SITE,
        ),
    )
    .await
    .expect("setup: save the formula before the direct link exists");
    export_whole_profile(&pool, &profile)
        .await
        .expect("setup: the profile should export before the direct link exists");
    add_table_columns(
        &pool,
        AddTableColumnsRequest {
            profile_name: profile.clone(),
            table_name: "jobs".to_string(),
            columns: vec![column("plan", "link(plans)")],
            ..Default::default()
        },
    )
    .await
    .expect("setup: add an ordinary direct link from jobs to plans");
    (pool, profile)
}

async fn export_whole_profile(pool: &DatabaseContext, profile: &str) -> Result<(), tonic::Status> {
    export_profile_blueprint(
        pool,
        ExportProfileBlueprintRequest {
            profile_name: profile.to_string(),
            table_names: Vec::new(),
        },
    )
    .await
    .map(|_| ())
}

#[tokio::test]
async fn profile_still_exports_after_an_unrelated_direct_link_is_added() {
    let (pool, profile) = job_formula_then_shortcut().await;

    let exported = export_whole_profile(&pool, &profile).await;

    assert!(
        exported.is_ok(),
        "adding a direct link must not block the export of the whole profile: {:?}",
        exported.err(),
    );
}

#[tokio::test]
async fn formula_can_be_saved_again_after_an_unrelated_direct_link_is_added() {
    let (pool, profile) = job_formula_then_shortcut().await;

    let saved = post_table_script(
        &pool,
        formula(
            table_id(&pool, &profile, "jobs").await,
            "total",
            COSTS_THROUGH_SITE,
        ),
    )
    .await;

    assert!(
        saved.is_ok(),
        "the unchanged formula must still be accepted, its route through the site exists: {:?}",
        saved.err(),
    );
}
