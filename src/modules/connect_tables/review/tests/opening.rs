use super::*;
use crate::modules::{accounting::configure_accounting_period, connect_tables::setup};
use common::proto::kompress::{
    accounting::{AccountingPeriodType, ConfigureAccountingPeriodRequest},
    table_definition::{self as td, ColumnDefinition as Column},
    tables_data::{DeleteTableDataRequest, GetTableDataRequest, PutTableDataRequest},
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
    let mut tx = db.begin().await.unwrap();
    setup::put(&mut tx, mapping(profile), "").await.unwrap();
    tx.commit().await.unwrap();
    api::OpeningRequest {
        profile: profile.into(),
        connection: "open".into(),
        period: period.id,
    }
}

fn mapping(profile: &str) -> api::Connection {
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
    def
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
    selected: &[i64],
) -> Result<api::Allowed> {
    Ok(f.api
        .save_opening(request(
            f.actor,
            api::SaveOpeningRequest {
                opening: Some(input.clone()),
                digest: shown.digest.clone(),
                selected: selected.to_vec(),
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
    let mut tx = f.api.db.begin().await.unwrap();
    let mut def = mapping(YEAR);
    def.name = "local".into();
    def.opening.as_mut().unwrap().copy.push(api::Column {
        name: "Local".into(),
        ..Default::default()
    });
    let error = setup::put(&mut tx, def, "").await.unwrap_err();
    assert!(error.message().contains("review_items"));
    let mut def = mapping(YEAR);
    def.name = "wrong posting".into();
    let o = def.opening.as_mut().unwrap();
    std::mem::swap(&mut o.quantity, &mut o.reserved);
    let error = setup::put(&mut tx, def, "").await.unwrap_err();
    assert_eq!(error.message(), crate::i18n::text_args("server-connect-opening-post", &[("name", "Units".into())]));
}

async fn stock(f: &Fixture) -> Vec<i64> {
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
    movement(f, YEAR, old[0], 0, 2).await;
    old
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn concurrent_opening_and_selected_corrections_use_the_same_receipts(pool: PgPool) {
    let f = Fixture::new(pool).await;
    let first = configure(&f, YEAR, "2017-01-01", None).await;
    let next = configure(&f, OTHER, "2018-01-01", Some(first.period)).await;
    let old = stock(&f).await;
    let first = preview(&f, &next).await.unwrap();
    assert!(!first.corrections);
    assert_eq!(first.left_out, 1);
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
    let loser = a.as_ref().err().or_else(|| b.as_ref().err()).unwrap();
    assert_eq!(loser.message(), crate::i18n::text("server-connect-review-stale"));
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
    let saved = save(&f, &next, &changes, &[old[1]]).await.unwrap();
    assert_eq!(saved.rows.len(), 1);
    assert_eq!(saved.rows[0].row, rows[3].row);
    assert_eq!(read(&f, OTHER, "bins", rows[2].row, "Units").await, "5");
    assert!(save(&f, &next, &changes, &[old[4]]).await.is_err());
    let remaining = preview(&f, &next).await.unwrap();
    assert_eq!(remaining.lines.len(), 1);
    let lamp = save(&f, &next, &remaining, &[old[4]]).await.unwrap();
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
    assert!(save(&f, &next, &review, &[old[0]]).await.is_err());
    assert!(save(&f, &next, &review, &[old[1]]).await.is_err());
    assert!(save(&f, &next, &review, &[old[3], i64::MAX]).await.is_err());
    assert_eq!(preview(&f, &next).await.unwrap(), review);
    assert_eq!(
        save(&f, &next, &review, &[old[3]]).await.unwrap().rows.len(),
        2
    );
}

async fn edit(f: &Fixture, profile: &str, table: &str, id: i64, column: &str, value: Cell) {
    tables_data::operations::put_table_data_for_actor_timezone(
        &f.api.db,
        PutTableDataRequest {
            profile_name: profile.into(),
            table_name: table.into(),
            id,
            expected_revision: read(f, profile, table, id, "row_revision").await.parse().unwrap(),
            data: common::cell_input::value_writes([(column.into(), value.to_proto())]),
        },
        f.actor,
        &f.api.indexer,
        "UTC",
        None,
    ).await.unwrap();
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn corrections_preserve_purchases_sales_and_the_new_average(pool: PgPool) {
    use api::OpeningState::*;
    let f = Fixture::new(pool).await;
    let first = configure(&f, YEAR, "2017-01-01", None).await;
    let next = configure(&f, OTHER, "2018-01-01", Some(first.period)).await;
    let old = stock(&f).await;
    let shown = preview(&f, &next).await.unwrap();
    let rows = save(&f, &next, &shown, &[]).await.unwrap().rows;
    let (card, receipt) = (rows[2].row, rows[3].row);
    let price = |value| Cell::Money(common::iso_money::money_from_decimal(value, "EUR").unwrap());
    edit(&f, OTHER, "entries", receipt, "Units", Cell::Decimal(dec!(18))).await;
    edit(&f, OTHER, "entries", receipt, "Cost", price(dec!(2.80))).await;
    movement(&f, OTHER, card, -3, 0).await;
    assert!(preview(&f, &next).await.unwrap().lines.is_empty());
    movement(&f, YEAR, old[1], -1, 0).await;
    let changes = preview(&f, &next).await.unwrap();
    assert_eq!(changes.lines.len(), 1);
    let line = &changes.lines[0];
    assert_eq!((line.previous_quantity.as_str(), line.quantity.as_str()), ("8", "7"));
    assert_eq!(line.previous_cost.as_ref().unwrap().amount, "2.50");
    let saved = save(&f, &next, &changes, &[old[1]]).await.unwrap();
    assert_eq!(saved.rows[0].row, receipt);
    assert_eq!(read(&f, OTHER, "entries", receipt, "Units").await, "17");
    assert_eq!(read(&f, OTHER, "bins", card, "Units").await, "14");
    assert_eq!(read(&f, OTHER, "entries", receipt, "Cost").await, "2.80");
    assert!(preview(&f, &next).await.unwrap().lines.is_empty());

    for id in &old[..2] {
        f.insert(YEAR, "entries", &[("Card", link(*id)), ("Cost", price(dec!(0.10)))]).await;
    }
    let changes = preview(&f, &next).await.unwrap();
    assert_eq!(changes.lines.iter().map(|l| l.state()).collect::<Vec<_>>(), [OpeningCorrect, OpeningAverageRequired]);
    assert!(save(&f, &next, &changes, &[old[1]]).await.is_err());
    save(&f, &next, &changes, &[old[0]]).await.unwrap();
    assert_eq!(read(&f, OTHER, "entries", rows[1].row, "Cost").await, "50.10");
    assert_eq!(preview(&f, &next).await.unwrap().lines, changes.lines[1..]);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn counts_empty_cards_and_rounds_each_value_including_retired_cards(pool: PgPool) {
    let f = Fixture::new(pool).await;
    let first = configure(&f, YEAR, "2017-01-01", None).await;
    let next = configure(&f, OTHER, "2018-01-01", Some(first.period)).await;
    let db = &f.api.db;
    let schema = crate::catalog::shared::table_resolution::require_data_scope(db.pool(), OTHER).await.unwrap();
    let mut conn = db.pool().acquire().await.unwrap();
    let def = setup::load(&mut conn, schema, "open").await.unwrap();
    drop(conn);
    let batch = def.opening.unwrap().batch.unwrap();
    setup::tests::renamed(db, OTHER, &batch).await;
    let table = batch.table.unwrap();
    let revision = crate::catalog::repo::tables::row_revision_by_id(db.pool(), table.id).await.unwrap().unwrap();
    crate::table_definition::put_table_definition(db, td::PutTableDefinitionRequest {
        profile_name: OTHER.into(),
        table_name: table.name,
        new_table_name: "new_bins".into(),
        expected_row_version: revision,
        ..Default::default()
    }).await.unwrap();

    let unfinished = f.insert(YEAR, "bins", &[("Batch", text("A"))]).await;
    for number in ["201", "202"] {
        let id = f.insert(YEAR, "bins", &[("Number", text(number)), ("Batch", text("B"))]).await;
        f.insert(YEAR, "entries", &[
            ("Card", link(id)),
            ("Units", Cell::Decimal(dec!(0.5))),
            ("Cost", Cell::Money(common::iso_money::money_from_decimal(dec!(1.11), "EUR").unwrap())),
        ]).await;
        let revision = read(&f, YEAR, "bins", id, "row_revision").await.parse().unwrap();
        tables_data::operations::retire_row(
            &f.api.db, YEAR, "bins", id, revision, Some(f.actor), "Retire", &f.api.indexer,
        ).await.unwrap();
    }
    movement(&f, YEAR, unfinished, 1, 0).await;
    assert_eq!(preview(&f, &next).await.unwrap_err().message(), crate::i18n::text("server-connect-opening-key"));
    movement(&f, YEAR, unfinished, -1, 0).await;
    let shown = preview(&f, &next).await.unwrap();
    assert_eq!(shown.lines.len(), 2);
    assert_eq!(shown.lines[0].batch, "B");
    assert_eq!(shown.left_out, 1);
    assert_eq!(shown.total.as_ref().unwrap().amount, "1.12");
    let saved = save(&f, &next, &shown, &[]).await.unwrap();
    assert_eq!(read(&f, OTHER, "new_bins", saved.rows[0].row, "Renamed input").await, "B");
    movement(&f, YEAR, unfinished, 1, 0).await;
    let review = preview(&f, &next).await.unwrap();
    assert_eq!(review.left_out, 0);
    assert_eq!(review.lines.len(), 1);
    assert_eq!(review.lines[0].state(), api::OpeningState::OpeningMissingNumber);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn blocked_cards_leave_other_corrections_selectable(pool: PgPool) {
    use api::OpeningState::*;
    let f = Fixture::new(pool).await;
    let first = configure(&f, YEAR, "2017-01-01", None).await;
    let next = configure(&f, OTHER, "2018-01-01", Some(first.period)).await;
    let old = stock(&f).await;
    movement(&f, YEAR, old[2], -4, 0).await;
    assert!(preview(&f, &next).await.unwrap_err().message().contains("103"));
    movement(&f, YEAR, old[2], 4, 0).await;
    let shown = preview(&f, &next).await.unwrap();
    let rows = save(&f, &next, &shown, &[]).await.unwrap().rows;

    for (profile, id, number) in [(YEAR, old[0], "101B"), (OTHER, rows[0].row, "101A")] {
        edit(&f, profile, "bins", id, "Number", text(number)).await;
    }
    let id = rows[7].row;
    tables_data::operations::delete_table_data::delete_table_data(
        &f.api.db,
        DeleteTableDataRequest {
            profile_name: OTHER.into(),
            table_name: "entries".into(),
            record_id: id,
            expected_revision: read(&f, OTHER, "entries", id, "row_revision").await.parse().unwrap(),
        },
        &f.api.indexer,
        Some(f.actor),
    ).await.unwrap();
    assert!(preview(&f, &next).await.unwrap().lines.is_empty());

    f.insert(OTHER, "bins", &[("Number", text("104"))]).await;
    let bad_price = f.insert(YEAR, "bins", &[("Number", text("106"))]).await;
    let cost = common::iso_money::money_from_decimal(dec!(-1), "EUR").unwrap();
    f.insert(YEAR, "entries", &[
        ("Card", link(bad_price)),
        ("Units", Cell::Decimal(dec!(1))),
        ("Cost", Cell::Money(cost)),
    ]).await;
    for (card, delta) in [(old[0], -1), (old[1], -1), (old[2], -4), (old[3], 1), (old[4], 1)] {
        movement(&f, YEAR, card, delta, 0).await;
    }
    let review = preview(&f, &next).await.unwrap();
    assert!(review.total.is_none());
    assert_eq!(
        review.lines.iter().map(|l| (l.number.as_str(), l.state())).collect::<Vec<_>>(),
        [
            ("101B", OpeningCorrect),
            ("102", OpeningCorrect),
            ("103", OpeningSourceNegative),
            ("104", OpeningOccupied),
            ("105", OpeningBroken),
            ("106", OpeningInvalidCost),
        ]
    );
    assert!(review.lines.last().unwrap().cost.is_none());
    for line in &review.lines[2..] {
        assert!(save(&f, &next, &review, &[line.source_row]).await.is_err());
    }
    let saved = save(&f, &next, &review, &old[..2]).await.unwrap();
    assert_eq!(saved.rows.iter().map(|r| r.row).collect::<Vec<_>>(), [rows[1].row, rows[3].row]);
    assert_eq!(read(&f, OTHER, "entries", rows[1].row, "Units").await, "5");
    assert_eq!(read(&f, OTHER, "entries", rows[3].row, "Units").await, "7");
    assert_eq!(preview(&f, &next).await.unwrap().lines, review.lines[2..]);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn requires_read_access_in_both_years(pool: PgPool) {
    use crate::auth::rbac;
    let f = Fixture::new(pool).await;
    let first = configure(&f, YEAR, "2017-01-01", None).await;
    let next = configure(&f, OTHER, "2018-01-01", Some(first.period)).await;
    let shown = preview(&f, &next).await.unwrap();
    let db = &f.api.db;
    sqlx::query("DELETE FROM role_permissions WHERE role = 'accountant' AND object = 'data:*' AND action = 'read'")
        .execute(db).await.unwrap();
    sqlx::query("INSERT INTO role_permissions (role, object, action)
                 VALUES ('accountant', $1, 'read'), ('accountant', $2, 'read') ON CONFLICT DO NOTHING")
        .bind(rbac::profile_object("global")).bind(rbac::profile_object(OTHER))
        .execute(db).await.unwrap();
    rbac::reload(db).await.unwrap();
    assert_eq!(preview(&f, &first).await.unwrap_err().code(), Code::PermissionDenied);
    assert_eq!(preview(&f, &next).await.unwrap_err().code(), Code::PermissionDenied);
    assert_eq!(save(&f, &next, &shown, &[]).await.unwrap_err().code(), Code::PermissionDenied);
}
