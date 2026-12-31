//! What clients are told about money whose currency differs from row to row:
//! the definition each amount was declared with, and the linked currencies
//! the scripts of a table calculate in.

use crate::common::{
    link_cell, money_cell, setup_isolated_db, superadmin_request, unique_profile_name,
};
use common::proto::kompress::common::cell_value::Kind;
use common::proto::kompress::common::{CellValue, CurrencyFill, Empty};
use common::proto::kompress::table_definition::{
    ColumnDefinition, ColumnPresentation, GetProfileDetailsRequest, PostTableDefinitionRequest,
    RowCurrencyDefinition, SetColumnPresentationRequest, TableDetail,
};
use common::proto::kompress::table_script::{
    HydrateScriptDependenciesRequest, HydratedColumnValue, PostTableScriptRequest,
};
use common::proto::kompress::tables_data::PostTableDataRequest;
use server::db::DatabaseContext;
use server::table_definition::{
    get_profile_details, post_table_definition, set_column_presentation,
};
use server::table_script::{hydrate_script_dependencies, post_table_script};
use server::tables_data::post_table_data;
use std::collections::HashMap;
use tokio::sync::mpsc;

const GLOBAL: &str = "global";

fn column(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.into(),
        field_type: field_type.into(),
        ..Default::default()
    }
}

fn row_money(name: &str, currency: &RowCurrencyDefinition) -> ColumnDefinition {
    ColumnDefinition {
        row_currency: Some(currency.clone()),
        ..column(name, "money")
    }
}

fn row_currency(
    column: &str,
    fill: CurrencyFill,
    link: &str,
    source: &str,
) -> RowCurrencyDefinition {
    RowCurrencyDefinition {
        column: column.into(),
        fill: fill as i32,
        source_link_column: link.into(),
        source_column: source.into(),
    }
}

fn text(value: &str) -> CellValue {
    CellValue {
        kind: Some(Kind::Text(value.into())),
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
            profile_name: profile.into(),
            table_name: table.into(),
            global: profile == GLOBAL,
            columns,
            ..Default::default()
        },
    )
    .await
    .unwrap_or_else(|error| panic!("{table} must be created: {error}"));
}

/// Orders in the currency of a supplier from the shared address book, with
/// VAT rows and lines always in the currency of their order.
async fn orders(pool: &DatabaseContext) -> String {
    let profile = unique_profile_name();
    define(
        pool,
        GLOBAL,
        "partneri",
        vec![column("Meno", "text"), column("Currency code", "currency")],
    )
    .await;
    let order = row_currency(
        "Mena",
        CurrencyFill::DefaultFromSource,
        "Dodavatel",
        "Currency code",
    );
    define(
        pool,
        &profile,
        "Zakazka",
        vec![
            column("Dodavatel", "link(partneri)"),
            row_money("Spolu bez DPH", &order),
            row_money("Na uhradu", &order),
            ColumnDefinition {
                currency: "EUR".into(),
                ..column("Poplatok", "money")
            },
        ],
    )
    .await;
    let vat = row_currency("Mena", CurrencyFill::LockedToSource, "Zakazka", "Mena");
    define(
        pool,
        &profile,
        "DPH_zakazky",
        vec![
            column("Zakazka", "link(Zakazka)"),
            row_money("Zaklad", &vat),
            row_money("DPH", &vat),
        ],
    )
    .await;
    let line = row_currency("Mena", CurrencyFill::LockedToSource, "C.Zakazky", "Mena");
    define(
        pool,
        &profile,
        "Tovar",
        vec![
            column("C.Zakazky", "link(Zakazka)"),
            column("ks", "int"),
            row_money("JPC", &line),
            row_money("PC", &line),
        ],
    )
    .await;
    define(
        pool,
        &profile,
        "Pokladna",
        vec![row_money(
            "Suma",
            &row_currency("Mena", CurrencyFill::Manual, "", ""),
        )],
    )
    .await;
    profile
}

async fn details(pool: &DatabaseContext, profile: &str) -> Vec<TableDetail> {
    get_profile_details(
        pool,
        superadmin_request(GetProfileDetailsRequest {
            profile_name: profile.into(),
        }),
    )
    .await
    .expect("profile details must load")
    .into_inner()
    .tables
}

fn returned<'a>(tables: &'a [TableDetail], table: &str, column: &str) -> &'a ColumnDefinition {
    tables
        .iter()
        .find(|detail| detail.name == table)
        .and_then(|detail| {
            detail
                .columns
                .iter()
                .find(|definition| definition.name == column)
        })
        .unwrap_or_else(|| panic!("{table}.{column} must be returned"))
}

async fn table(pool: &DatabaseContext, profile: &str, table: &str) -> (i64, i64) {
    sqlx::query_as(
        "SELECT definition.id, definition.row_revision
         FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = $1 AND definition.table_name = $2",
    )
    .bind(profile)
    .bind(table)
    .fetch_one(pool)
    .await
    .expect("table must exist")
}

async fn rename(pool: &DatabaseContext, profile: &str, table_name: &str, renames: &[(&str, &str)]) {
    let (table_id, expected_row_version) = table(pool, profile, table_name).await;
    // A profile does not see the child references other profiles keep here.
    let columns: Vec<(i64, String)> = sqlx::query_as(
        "SELECT id, display_name FROM table_definition_columns
         WHERE table_definition_id = $1 AND scope_schema_id IS NULL ORDER BY ordinal",
    )
    .bind(table_id)
    .fetch_all(pool)
    .await
    .expect("columns must load");
    let columns = columns
        .into_iter()
        .map(|(column_id, name)| ColumnPresentation {
            column_id,
            alias: renames
                .iter()
                .find(|(old, _)| *old == name)
                .map_or(name, |(_, new)| new.to_string()),
        })
        .collect();
    set_column_presentation(
        pool,
        SetColumnPresentationRequest {
            profile_name: profile.into(),
            table_name: table_name.into(),
            columns,
            expected_row_version,
        },
    )
    .await
    .expect("columns must be renamed");
}

async fn insert(
    pool: &DatabaseContext,
    profile: &str,
    table: &str,
    data: &[(&str, CellValue)],
) -> i64 {
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    post_table_data(
        pool,
        PostTableDataRequest {
            profile_name: profile.into(),
            table_name: table.into(),
            data: data
                .iter()
                .map(|(name, value)| (name.to_string(), value.clone().into()))
                .collect(),
        },
        &indexer_tx,
    )
    .await
    .expect("row must be saved")
    .inserted_id
}

async fn script(
    pool: &DatabaseContext,
    profile: &str,
    table_name: &str,
    target: &str,
    script: &str,
) {
    post_table_script(
        pool,
        PostTableScriptRequest {
            table_definition_id: table(pool, profile, table_name).await.0,
            target_column: target.into(),
            script: script.into(),
            ..Default::default()
        },
    )
    .await
    .expect("script must be saved");
}

/// The linked values given for a new row holding only `link`.
async fn hydrate(
    pool: &DatabaseContext,
    profile: &str,
    table: &str,
    link: Option<(&str, i64)>,
) -> Vec<HydratedColumnValue> {
    hydrate_script_dependencies(
        pool,
        HydrateScriptDependenciesRequest {
            profile_name: profile.into(),
            table_name: table.into(),
            row_id: 0,
            row_data: link
                .map(|(name, id)| (name.to_string(), link_cell(id)))
                .into_iter()
                .collect::<HashMap<_, _>>(),
        },
    )
    .await
    .expect("script inputs must load")
    .columns
}

fn linked_currency(
    table: &str,
    row_id: i64,
    column: &str,
    value: CellValue,
) -> HydratedColumnValue {
    HydratedColumnValue {
        target_table: table.into(),
        row_id,
        column: column.into(),
        value: Some(value),
        field_type: "currency".into(),
    }
}

#[tokio::test]
#[parallel(db)]
async fn profile_details_return_the_row_currency_of_every_fill() {
    let pool = setup_isolated_db().await;
    let profile = orders(&pool).await;
    let tables = details(&pool, &profile).await;

    let manual = row_currency("Mena", CurrencyFill::Manual, "", "");
    let order = row_currency(
        "Mena",
        CurrencyFill::DefaultFromSource,
        "Dodavatel",
        "Currency code",
    );
    let vat = row_currency("Mena", CurrencyFill::LockedToSource, "Zakazka", "Mena");
    let line = row_currency("Mena", CurrencyFill::LockedToSource, "C.Zakazky", "Mena");
    for (table, amount, expected) in [
        ("Pokladna", "Suma", &manual),
        ("Zakazka", "Spolu bez DPH", &order),
        ("Zakazka", "Na uhradu", &order),
        ("DPH_zakazky", "Zaklad", &vat),
        ("DPH_zakazky", "DPH", &vat),
        ("Tovar", "JPC", &line),
        ("Tovar", "PC", &line),
    ] {
        let amount = returned(&tables, table, amount);
        assert_eq!(
            amount.row_currency.as_ref(),
            Some(expected),
            "{table}.{}",
            amount.name
        );
        assert_eq!(amount.currency, "", "{table}.{}", amount.name);
    }
}

#[tokio::test]
#[parallel(db)]
async fn profile_details_keep_a_fixed_currency_fixed() {
    let pool = setup_isolated_db().await;
    let profile = orders(&pool).await;
    let tables = details(&pool, &profile).await;

    let fee = returned(&tables, "Zakazka", "Poplatok");
    assert_eq!(fee.currency, "EUR");
    assert_eq!(fee.row_currency, None);
    // A currency column is no amount, whether amounts use it or not.
    assert_eq!(returned(&tables, "Zakazka", "Mena").row_currency, None);
    assert_eq!(
        returned(&tables, "partneri", "Currency code").row_currency,
        None
    );
}

#[tokio::test]
#[parallel(db)]
async fn profile_details_name_the_columns_of_a_row_currency_as_they_are_now() {
    let pool = setup_isolated_db().await;
    let profile = orders(&pool).await;
    rename(
        &pool,
        GLOBAL,
        "partneri",
        &[("Currency code", "Mena partnera")],
    )
    .await;
    rename(
        &pool,
        &profile,
        "Zakazka",
        &[
            ("Dodavatel", "Predajca"),
            ("Mena", "Mena zakazky"),
            ("Spolu bez DPH", "Suma bez DPH"),
        ],
    )
    .await;
    rename(&pool, &profile, "DPH_zakazky", &[("Zakazka", "Objednavka")]).await;
    let tables = details(&pool, &profile).await;

    let order = row_currency(
        "Mena zakazky",
        CurrencyFill::DefaultFromSource,
        "Predajca",
        "Mena partnera",
    );
    assert_eq!(
        returned(&tables, "Zakazka", "Suma bez DPH")
            .row_currency
            .as_ref(),
        Some(&order)
    );
    // The name a locked currency is read under is no column, so it stays.
    let vat = row_currency(
        "Mena",
        CurrencyFill::LockedToSource,
        "Objednavka",
        "Mena zakazky",
    );
    assert_eq!(
        returned(&tables, "DPH_zakazky", "Zaklad")
            .row_currency
            .as_ref(),
        Some(&vat)
    );
    let line = row_currency(
        "Mena",
        CurrencyFill::LockedToSource,
        "C.Zakazky",
        "Mena zakazky",
    );
    assert_eq!(
        returned(&tables, "Tovar", "PC").row_currency.as_ref(),
        Some(&line)
    );
}

#[tokio::test]
#[parallel(db)]
async fn hydration_gives_the_order_currency_its_lines_are_calculated_in() {
    let pool = setup_isolated_db().await;
    let profile = orders(&pool).await;
    script(
        &pool,
        &profile,
        "Tovar",
        "PC",
        r#"(money-mul (steel_get_column "JPC") (steel_get_column "ks"))"#,
    )
    .await;
    let dollars = insert(&pool, &profile, "Zakazka", &[("Mena", text("USD"))]).await;
    let crowns = insert(&pool, &profile, "Zakazka", &[("Mena", text("CZK"))]).await;
    let unset = insert(
        &pool,
        &profile,
        "Zakazka",
        &[("Poplatok", money_cell("5.00", "EUR"))],
    )
    .await;

    // The script reads one amount and calculates another, both in one currency.
    for (order, currency) in [
        (dollars, text("USD")),
        (crowns, text("CZK")),
        (
            unset,
            CellValue {
                kind: Some(Kind::Empty(Empty {})),
            },
        ),
    ] {
        assert_eq!(
            hydrate(&pool, &profile, "Tovar", Some(("C.Zakazky", order))).await,
            vec![linked_currency("Zakazka", order, "Mena", currency)],
        );
    }
    assert!(hydrate(&pool, &profile, "Tovar", None).await.is_empty());

    rename(&pool, &profile, "Zakazka", &[("Mena", "Mena zakazky")]).await;
    assert_eq!(
        hydrate(&pool, &profile, "Tovar", Some(("C.Zakazky", dollars))).await,
        vec![linked_currency(
            "Zakazka",
            dollars,
            "Mena zakazky",
            text("USD")
        )],
    );
}

#[tokio::test]
#[parallel(db)]
async fn hydration_gives_the_currency_of_a_supplier_in_a_global_table() {
    let pool = setup_isolated_db().await;
    let profile = orders(&pool).await;
    script(
        &pool,
        &profile,
        "Zakazka",
        "Na uhradu",
        r#"(steel_get_column "Spolu bez DPH")"#,
    )
    .await;
    let supplier = insert(&pool, GLOBAL, "partneri", &[("Currency code", text("CZK"))]).await;

    assert_eq!(
        hydrate(&pool, &profile, "Zakazka", Some(("Dodavatel", supplier))).await,
        vec![linked_currency(
            "partneri",
            supplier,
            "Currency code",
            text("CZK")
        )],
    );
}

#[tokio::test]
#[parallel(db)]
async fn hydration_gives_no_currency_no_script_calculates_in() {
    let pool = setup_isolated_db().await;
    let profile = orders(&pool).await;
    script(&pool, &profile, "Tovar", "ks", "(decimal-add 1 2)").await;
    let order = insert(&pool, &profile, "Zakazka", &[("Mena", text("USD"))]).await;

    assert!(
        hydrate(&pool, &profile, "Tovar", Some(("C.Zakazky", order)))
            .await
            .is_empty()
    );
    assert!(
        hydrate(&pool, &profile, "DPH_zakazky", Some(("Zakazka", order)))
            .await
            .is_empty()
    );
}
