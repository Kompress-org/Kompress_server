use super::*;
use crate::modules::{accounting::configure_accounting_period, connect_tables::setup};
use common::proto::kompress::{
    accounting::{AccountingPeriodType, ConfigureAccountingPeriodRequest},
    table_definition::{self as td, ColumnDefinition as Column},
    tables_data::GetTableDataRequest,
};

fn field(name: &str, ty: &str) -> Column {
    Column {
        name: name.into(),
        field_type: ty.into(),
        ..Default::default()
    }
}

async fn configure(
    f: &Fixture,
    profile: &str,
    start: &str,
    previous_period_id: Option<i64>,
) -> api::OpeningRequest {
    let db = &f.api.db;
    crate::capabilities::runtime::configuration::set_configuration(
        db,
        td::SetModuleConfigurationRequest {
            scope: Some(td::ModuleScope {
                target: Some(td::module_scope::Target::ProfileName(profile.into())),
            }),
            enabled_modules: vec!["connect_tables".into(), "accounting".into()],
            accounting_currency: "EUR".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let period = configure_accounting_period(
        db.pool(),
        ConfigureAccountingPeriodRequest {
            profile_name: profile.into(),
            period_start: start.into(),
            period_type: AccountingPeriodType::Year.into(),
            previous_period_id,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let cost = Column {
        currency: "EUR".into(),
        rounding: td::MoneyRounding::HalfUp.into(),
        ..field("Cost", "money")
    };
    let posting = |column: Column| Column {
        ledger_postings: vec![td::LedgerPostingDefinition {
            link_column: "Card".into(),
            target_column: column.name.clone(),
            ..Default::default()
        }],
        ..column
    };
    let cards = vec![
        Column {
            unique: true,
            ..field("Number", "text")
        },
        field("Date", "date"),
        field("Batch", "text"),
        field("Product", "link(review_documents)"),
        field("Local", "link(review_items)"),
        Column {
            name: "Goods".into(),
            linked_value: Some(td::LinkedValueDefinition {
                link_column: "Product".into(),
                source_column: "Type".into(),
                ..Default::default()
            }),
            ..Default::default()
        },
        Column {
            quantity_ledger: true,
            ..field("Units", "numeric")
        },
        Column {
            quantity_ledger: true,
            ..field("Held", "numeric")
        },
        Column {
            quantity_ledger: true,
            ..cost.clone()
        },
    ];
    let entries = vec![
        field("Card", "link(bins)"),
        field("Date", "date"),
        field("Label", "text"),
        posting(field("Units", "numeric")),
        posting(cost),
    ];
    let moves = vec![
        field("Card", "link(bins)"),
        posting(field("Units", "numeric")),
        posting(field("Held", "numeric")),
    ];
    for (name, columns) in [("bins", cards), ("entries", entries), ("moves", moves)] {
        crate::table_definition::post_table_definition(
            db,
            td::PostTableDefinitionRequest {
                profile_name: profile.into(),
                table_name: name.into(),
                columns,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }
    let mut def: api::Connection = serde_json::from_str(
        r#"{
        "name":"open","source":{"name":"bins"},
        "opening":{
          "number":{"name":"Number"},"goods":{"name":"Goods"},"batch":{"name":"Batch"},
          "quantity":{"name":"Units"},"reserved":{"name":"Held"},"cost":{"name":"Cost"},
          "copy":[{"name":"Product"}],"card_start_date":{"name":"Date"},
          "receipt":{"name":"entries"},"receipt_card":{"name":"Card"},
          "receipt_quantity":{"name":"Units"},"receipt_cost":{"name":"Cost"},
          "receipt_start_date":{"name":"Date"},"year_label":{"name":"Label"},"year_prefix":"PS "
        }
    }"#,
    )
    .unwrap();
    def.profile = profile.into();
    let mut tx = db.begin().await.unwrap();
    setup::put(&mut tx, def.clone(), "").await.unwrap();
    def.name = "local".into();
    def.opening.as_mut().unwrap().copy.push(api::Column {
        name: "Local".into(),
        ..Default::default()
    });
    setup::put(&mut tx, def, "").await.unwrap();
    tx.commit().await.unwrap();
    api::OpeningRequest {
        profile: profile.into(),
        connection: "open".into(),
        period: period.id,
    }
}

async fn preview(f: &Fixture, input: &api::OpeningRequest) -> Result<api::OpeningReview> {
    Ok(f.api
        .preview_opening(request(f.actor, input.clone()))
        .await?
        .into_inner())
}

async fn save(
    f: &Fixture,
    input: &api::OpeningRequest,
    shown: &api::OpeningReview,
    selected: &[&str],
) -> Result<api::Allowed> {
    Ok(f.api
        .save_opening(request(
            f.actor,
            api::SaveOpeningRequest {
                opening: Some(input.clone()),
                digest: shown.digest.clone(),
                selected: selected.iter().map(|n| n.to_string()).collect(),
            },
        ))
        .await?
        .into_inner())
}

async fn movement(f: &Fixture, profile: &str, card: i64, units: i64, held: i64) {
    f.insert(
        profile,
        "moves",
        &[
            ("Card", link(card)),
            ("Units", Cell::Decimal(units.into())),
            ("Held", Cell::Decimal(held.into())),
        ],
    )
    .await;
}

async fn read(f: &Fixture, profile: &str, table: &str, id: i64, column: &str) -> String {
    tables_data::get_table_data(
        &f.api.db,
        GetTableDataRequest {
            profile_name: profile.into(),
            table_name: table.into(),
            id,
        },
    )
    .await
    .unwrap()
    .data[column]
        .clone()
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn requires_linked_year_and_shared_catalogue(pool: PgPool) {
    let f = Fixture::new(pool).await;
    let first = configure(&f, YEAR, "2017-01-01", None).await;
    assert_eq!(
        preview(&f, &first).await.unwrap_err().message(),
        crate::i18n::text("server-connect-opening-previous")
    );
    let mut next = configure(&f, OTHER, "2018-01-01", Some(first.period)).await;
    next.connection = "local".into();
    assert!(
        preview(&f, &next)
            .await
            .unwrap_err()
            .message()
            .contains("review_items")
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn concurrent_opening_and_selected_corrections_use_the_same_receipts(pool: PgPool) {
    let f = Fixture::new(pool).await;
    let first = configure(&f, YEAR, "2017-01-01", None).await;
    let next = configure(&f, OTHER, "2018-01-01", Some(first.period)).await;
    let mut old = Vec::new();
    let mut products = std::collections::HashMap::new();
    for (number, name, batch, units, cost) in [
        ("101", "Chair", "", 6, dec!(50)),
        ("102", "Cup", "A", 8, dec!(2.5)),
        ("103", "Cup", "B", 3, dec!(3)),
        ("104", "Shelf", "", 0, dec!(20)),
        ("105", "Lamp", "", 1, dec!(12)),
    ] {
        let product = match products.get(name) {
            Some(id) => *id,
            None => {
                let id = f
                    .insert("global", "review_documents", &[("Type", text(name))])
                    .await;
                products.insert(name, id);
                id
            }
        };
        let card = f
            .insert(
                YEAR,
                "bins",
                &[
                    ("Number", text(number)),
                    ("Product", link(product)),
                    ("Batch", text(batch)),
                ],
            )
            .await;
        old.push(card);
        f.insert(
            YEAR,
            "entries",
            &[
                ("Card", link(card)),
                ("Units", Cell::Decimal(units.into())),
                (
                    "Cost",
                    Cell::Money(common::iso_money::money_from_decimal(cost, "EUR").unwrap()),
                ),
            ],
        )
        .await;
    }
    movement(&f, YEAR, old[0], 0, 2).await;
    let first = preview(&f, &next).await.unwrap();
    assert!(!first.corrections);
    assert_eq!(first.total.as_ref().unwrap().amount, "341.00");
    assert_eq!(
        first
            .lines
            .iter()
            .map(|l| (l.number.as_str(), l.quantity.as_str(), l.batch.as_str()))
            .collect::<Vec<_>>(),
        [
            ("101", "6", ""),
            ("102", "8", "A"),
            ("103", "3", "B"),
            ("105", "1", "")
        ]
    );
    let (a, b) = tokio::join!(save(&f, &next, &first, &[]), save(&f, &next, &first, &[]));
    assert_ne!(a.is_ok(), b.is_ok(), "{a:?} {b:?}");
    let rows = a.or(b).unwrap().rows;
    assert_eq!(rows.len(), 8);
    for (pair, line) in rows.chunks_exact(2).zip(&first.lines) {
        assert_eq!(
            read(&f, OTHER, "bins", pair[0].row, "Number").await,
            line.number
        );
        assert_eq!(
            read(&f, OTHER, "bins", pair[0].row, "Date").await,
            "2018-01-01"
        );
        assert_eq!(
            read(&f, OTHER, "entries", pair[1].row, "Date").await,
            "2018-01-01"
        );
        assert_eq!(
            read(&f, OTHER, "entries", pair[1].row, "Label").await,
            "PS 2018"
        );
    }
    assert_eq!(read(&f, YEAR, "bins", old[0], "Units").await, "6");
    assert_eq!(read(&f, OTHER, "bins", rows[0].row, "Held").await, "0");
    assert_eq!(read(&f, OTHER, "bins", rows[2].row, "Goods").await, "Cup");
    assert!(preview(&f, &next).await.unwrap().lines.is_empty());
    movement(&f, OTHER, rows[2].row, -2, 0).await;
    movement(&f, YEAR, old[1], -1, 0).await;
    movement(&f, YEAR, old[4], -1, 0).await;
    let changes = preview(&f, &next).await.unwrap();
    assert!(changes.corrections);
    assert_eq!(
        changes
            .lines
            .iter()
            .map(|l| (
                l.number.as_str(),
                l.previous_quantity.as_str(),
                l.quantity.as_str()
            ))
            .collect::<Vec<_>>(),
        [("102", "8", "7"), ("105", "1", "0")]
    );
    assert!(save(&f, &next, &changes, &[]).await.is_err());
    let saved = save(&f, &next, &changes, &["102"]).await.unwrap();
    assert_eq!(saved.rows.len(), 1);
    assert_eq!(saved.rows[0].row, rows[3].row);
    assert_eq!(read(&f, OTHER, "bins", rows[2].row, "Units").await, "5");
    assert!(save(&f, &next, &changes, &["105"]).await.is_err());
    let remaining = preview(&f, &next).await.unwrap();
    assert_eq!(remaining.lines.len(), 1);
    let lamp = save(&f, &next, &remaining, &["105"]).await.unwrap();
    assert_eq!(lamp.rows[0].row, rows[7].row);
    assert_eq!(read(&f, OTHER, "bins", rows[6].row, "Units").await, "0");

    movement(&f, OTHER, rows[0].row, 0, 2).await;
    movement(&f, YEAR, old[0], -5, 0).await;
    movement(&f, YEAR, old[1], -7, 0).await;
    movement(&f, YEAR, old[3], 1, 0).await;
    let review = preview(&f, &next).await.unwrap();
    use api::OpeningState::*;
    assert_eq!(
        review.lines.iter().map(|l| l.state()).collect::<Vec<_>>(),
        [OpeningReserved, OpeningNegative, OpeningAdd]
    );
    assert!(save(&f, &next, &review, &["101"]).await.is_err());
    assert!(save(&f, &next, &review, &["102"]).await.is_err());
    assert!(save(&f, &next, &review, &["104", "unknown"]).await.is_err());
    assert_eq!(preview(&f, &next).await.unwrap(), review);
    assert_eq!(
        save(&f, &next, &review, &["104"]).await.unwrap().rows.len(),
        2
    );
}
