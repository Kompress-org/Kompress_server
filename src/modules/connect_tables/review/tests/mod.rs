mod blank_inputs;
mod certain;
mod chain;
mod fixture;
mod mirror;
mod nested;
mod outgoing;
mod preset;
mod received;
mod remaining;
mod register;
mod shared;
mod split;
mod year;

use super::api::connect_tables_review_server::ConnectTablesReview;
use super::evaluate::{Matches, Operation, calculate};
use super::grpc::ReviewService;
use super::*;
use crate::capabilities::contracts::SealedBy;
use crate::tables_data;
use fixture::{Fixture, OTHER, YEAR, request};
use rust_decimal_macros::dec;
use sqlx::PgPool;

#[test]
fn agreement_requires_one_row_without_conflicting_identifiers() {
    let mut found = Matches::default();
    let row = data::Record {
        table: 5,
        id: 8,
        cells: [(1, text("123")), (2, Cell::Empty), (3, text("old phone"))].into(),
    };
    found.rows.insert(row.id, row.clone());
    assert_eq!(found.agreed().unwrap().id, 8);
    found.rows.get_mut(&8).unwrap().cells.insert(2, text("789"));
    assert_eq!(found.agreed().unwrap().id, 8);
    found.rows.insert(9, data::Record { id: 9, ..row });
    assert!(found.agreed().is_none());
}

#[test]
fn connections_compare_registers_by_value_and_review_them_by_name() {
    let source = crate::catalog::shared::column_mapping::TableColumnMapping {
        id: 8, ordinal: 1, display_name: "Register".into(), physical_name: "2".into(),
        field_type: common::field_type::FieldType::CompanySource,
        currency: None, rounding: common::money::MoneyRounding::None, row_currency: Default::default(),
        generated_from_physical_column: Some("1".into()), generated_role: Some("source".into()),
    };
    let value = evaluate::fit(text("Czechia (ARES)"), &source).unwrap();
    assert_eq!(value, text("cz"));
    assert_eq!(evaluate::fit(value.clone(), &source).unwrap(), value);
    assert_eq!(source.preview_value(&value), text("Czechia (ARES)").to_proto());
}

#[test]
fn columns_and_prices_use_their_own_rules() {
    use api::CellState::*;
    let before = Cell::Decimal(dec!(48));
    let after = Cell::Decimal(dec!(50));
    assert_eq!(
        plan::change(Some(&after), &after, false, false),
        (Same, false)
    );
    assert_eq!(
        plan::change(Some(&Cell::Empty), &after, false, false),
        (Filled, true)
    );
    assert_eq!(
        plan::change(Some(&before), &after, false, false),
        (Different, false)
    );
    assert_eq!(
        plan::change(Some(&before), &after, true, false),
        (Different, true)
    );
    assert_eq!(
        plan::change(Some(&before), &after, true, true),
        (Shared, false)
    );
    assert_eq!(
        plan::change(Some(&before), &Cell::Empty, true, false),
        (Same, false)
    );
    let price = calculate(
        Operation::Divide,
        Cell::Money(common::iso_money::money_from_strings("EUR", "1.00").unwrap()),
        Cell::Integer(3),
    )
    .unwrap();
    let Cell::Money(amount) = &price else {
        panic!()
    };
    assert_eq!(amount.currency().iso_alpha_code, "EUR");
    assert_eq!(*amount.amount(), dec!(0.3333333333333333333333333333));
    let mut column = crate::catalog::shared::column_mapping::TableColumnMapping {
        id: 8,
        ordinal: 1,
        display_name: "Price".into(),
        physical_name: "c1".into(),
        field_type: common::field_type::FieldType::Money,
        currency: Some("EUR".into()),
        rounding: common::money::MoneyRounding::HalfUp,
        row_currency: Default::default(),
        generated_from_physical_column: None,
        generated_role: None,
    };
    let rounded = evaluate::fit(price.clone(), &column).unwrap();
    assert_eq!(
        rounded,
        Cell::Money(common::iso_money::money_from_strings("EUR", "0.33").unwrap())
    );
    let box_price = calculate(
        Operation::Divide,
        Cell::Money(common::iso_money::money_from_strings("EUR", "10.00").unwrap()),
        Cell::Integer(96),
    ).unwrap();
    let expected = |amount| Cell::Money(common::iso_money::money_from_strings("EUR", amount).unwrap());
    assert_eq!(box_price, expected("0.1041666666666666666666666667"));
    let total = calculate(Operation::Multiply, box_price, Cell::Integer(96)).unwrap();
    assert_eq!(evaluate::fit(total, &column).unwrap(), expected("10.00"));
    column.currency = Some("USD".into());
    assert!(evaluate::fit(price, &column).is_err());
}

fn text(value: &str) -> Cell {
    Cell::Text(value.into())
}

fn target<'a>(preview: &'a api::Review, key: &str) -> &'a api::ReviewTarget {
    preview
        .rows
        .iter()
        .flat_map(|r| &r.targets)
        .find(|t| t.key == key)
        .unwrap()
}

fn quantity(receipt: &api::ReviewTarget) -> &api::Cell {
    receipt
        .cells
        .iter()
        .find(|c| c.column.as_ref().unwrap().name == "Quantity")
        .unwrap()
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn receiving_review_from_first_invoice_to_reopening_a_line(pool: PgPool) {
    tokio::time::timeout(std::time::Duration::from_secs(58), receive(pool))
        .await
        .unwrap();
}

async fn receive(pool: PgPool) {
    let f = Fixture::new(pool).await;
    let item = f
        .insert(YEAR, "review_items", &[("Label", text("Widget"))])
        .await;
    let mut first = f.invoice("380", "A").await;
    let incomplete = f.preview(&first).await.unwrap();
    assert!(!incomplete.complete);
    assert!(f.allow(&first, &incomplete).await.is_err());
    first.answers[0].rows.insert("item".into(), item);
    first.answers[0]
        .inputs
        .insert("pieces".into(), Cell::Decimal(dec!(10)).to_proto());
    let shown = f.preview(&first).await.unwrap();
    assert!(shown.complete);
    assert_eq!(f.preview(&first).await.unwrap(), shown);
    let money = |amount| Some(Cell::Money(common::iso_money::money_from_strings("EUR", amount).unwrap()).to_proto());
    let rate = &target(&shown, "receipt").cells[2];
    assert_eq!(rate.unrounded, money("1.125"));
    assert_eq!(rate.after, money("1.13"));
    let mut typed = first.clone();
    typed.answers[0].typed.push(api::Typed {
        target: "receipt".into(),
        column: rate.column.as_ref().unwrap().id,
        value: money("1.237"),
    });
    let preview = f.preview(&typed).await.unwrap();
    let rate = &target(&preview, "receipt").cells[2];
    assert_eq!(rate.unrounded, money("1.237"));
    assert_eq!(rate.after, money("1.24"));
    let allowed = f.allow(&first, &shown).await.unwrap();
    assert_eq!(allowed.rows.len(), 4);
    assert!(allowed.rows.iter().all(|w| w.created));
    let id = |name| {
        allowed
            .rows
            .iter()
            .find(|w| w.table.as_ref().unwrap().name == name)
            .unwrap()
            .row
    };
    let firm = id("review_firms");
    let receipt = id("review_receipts");
    assert_eq!(
        f.receipt(receipt).await.data["Line"],
        first.answers[0].source_row.to_string()
    );
    assert!(f.allow(&first, &shown).await.is_err());
    let other = api::ReviewRequest {
        profile_name: OTHER.into(),
        ..first.clone()
    };
    assert!(
        f.preview(&other)
            .await
            .unwrap_err()
            .message()
            .contains(YEAR)
    );

    let mut second = f.invoice("380", "A").await;
    let initial = f.preview(&second).await.unwrap();
    assert!(initial.complete);
    assert_eq!(target(&initial, "item").row, item);
    assert_eq!(target(&initial, "firm").row, firm);
    assert_eq!(
        quantity(target(&initial, "receipt")).after,
        Some(Cell::Decimal(dec!(50)).to_proto())
    );

    let existing = f.delivery(item, firm, "009", 48).await;
    assert!(f.allow(&second, &initial).await.is_err());
    let fresh = f.preview(&second).await.unwrap();
    // Goods entered by hand may be the same delivery, so nothing is preselected.
    let open = target(&fresh, "receipt");
    assert_eq!(open.candidates[0].row, existing);
    assert!(open.needs_choice && open.cells.is_empty() && !fresh.complete);
    assert_eq!(fresh.rows[1].choice(), api::Choice::Unspecified);
    let mut create = second.clone();
    create.answers[0].choice = api::Choice::Create.into();
    let create = f.preview(&create).await.unwrap();
    assert!(create.complete);
    assert!(
        create.rows[1]
            .questions
            .iter()
            .any(|q| q.key == "number" && q.value == Some(text("010").to_proto()))
    );
    second.answers[0].choice = api::Choice::Link.into();
    second.answers[0].main_rows = vec![existing];
    second.answers[0].inputs.insert("rate".into(), money("1.13").unwrap());
    let linked = f.preview(&second).await.unwrap();
    let mut new_item = second.clone();
    new_item.answers[0].create.push("item".into());
    let alternative = f.preview(&new_item).await.unwrap();
    assert!(alternative.complete);
    assert_eq!(target(&alternative, "item").row, 0);
    let changed = &target(&alternative, "card").cells[0];
    assert_eq!(changed.state(), api::CellState::Different);
    assert!(!changed.accepted);
    let difference = quantity(target(&linked, "receipt"));
    let mut typed = second.clone();
    typed.answers[0].typed.push(api::Typed {
        target: "receipt".into(),
        column: difference.column.as_ref().unwrap().id,
        value: Some(Cell::Decimal(dec!(51)).to_proto()),
    });
    assert_eq!(f.preview(&typed).await.unwrap_err().code(), Code::InvalidArgument);
    assert_eq!(difference.state(), api::CellState::Different);
    assert!(!difference.accepted);
    assert_eq!(difference.before, Some(Cell::Decimal(dec!(48)).to_proto()));
    assert_eq!(difference.after, Some(Cell::Decimal(dec!(50)).to_proto()));
    second.answers[0].accepted.push(api::Accepted {
        target: "receipt".into(),
        row: existing,
        column: difference.column.as_ref().unwrap().id,
        after: difference.after.clone(),
    });
    let ticked = f.preview(&second).await.unwrap();
    assert!(quantity(target(&ticked, "receipt")).accepted);
    second.answers[0].inputs.insert("pieces".into(), Cell::Decimal(dec!(12)).to_proto());
    let corrected = f.preview(&second).await.unwrap();
    assert!(!quantity(target(&corrected, "receipt")).accepted);
    assert!(
        !f.allow(&second, &corrected)
            .await
            .unwrap()
            .rows
            .iter()
            .any(|r| r.created)
    );
    assert_eq!(f.receipt(existing).await.data["Quantity"], "48");

    let mut third = f.invoice("380", "A").await;
    let a = f.delivery(item, firm, "011", 20).await;
    let b = f.delivery(item, firm, "012", 30).await;
    third.answers[0].choice = api::Choice::Link.into();
    third.answers[0].main_rows = vec![a, b];
    third.answers[0].inputs.insert("rate".into(), money("1.13").unwrap());
    third.answers[0].create.push("item".into());
    let proposed = f.preview(&third).await.unwrap();
    for card in proposed.rows[1].targets.iter().filter(|t| t.key == "card") {
        third.answers[0].accepted.push(api::Accepted {
            target: card.key.clone(),
            row: card.row,
            column: card.cells[0].column.as_ref().unwrap().id,
            after: card.cells[0].after.clone(),
        });
    }
    let shared = f.preview(&third).await.unwrap();
    let deliveries = shared.rows[1]
        .targets
        .iter()
        .filter(|t| t.key == "receipt")
        .collect::<Vec<_>>();
    assert_eq!(deliveries.len(), 2);
    for delivery in deliveries {
        let cell = quantity(delivery);
        assert_eq!(cell.state(), api::CellState::Shared);
        third.answers[0].accepted.push(api::Accepted {
            target: "receipt".into(),
            row: delivery.row,
            column: cell.column.as_ref().unwrap().id,
            after: cell.after.clone(),
        });
    }
    let written = f.allow(&third, &shared).await.unwrap();
    let mut cards = Vec::new();
    for row in &written.rows {
        if row.table.as_ref().unwrap().name == "review_cards" {
            cards.push(preset::stored_row(&f, row).await["Item"].clone());
        }
    }
    let created = written.rows.iter().filter(|r| r.created).collect::<Vec<_>>();
    assert_eq!(created.len(), 1);
    assert_eq!(cards, vec![created[0].row.to_string(); 2]);
    for (row, quantity) in [(a, "20"), (b, "30")] {
        let data = f.receipt(row).await.data;
        assert_eq!(data["Quantity"], quantity);
        assert_eq!(data["Line"], third.answers[0].source_row.to_string());
    }

    let mut transport = f.invoice("380", "transport").await;
    transport.answers[0].choice = api::Choice::LeaveOut.into();
    f.allow(&transport, &f.preview(&transport).await.unwrap())
        .await
        .unwrap();
    assert_eq!(
        f.preview(&transport).await.unwrap().rows[1].state(),
        api::RowState::LeftOut
    );
    f.api
        .reopen_row(request(
            f.actor,
            api::ReopenRowRequest {
                profile_name: YEAR.into(),
                connection: "receive".into(),
                group: "goods".into(),
                source_row: transport.answers[0].source_row,
            },
        ))
        .await
        .unwrap();
    transport.answers.clear();
    let reopened = f.preview(&transport).await.unwrap();
    assert_eq!(reopened.rows[1].state(), api::RowState::Waiting);
    assert_eq!(reopened.rows[1].choice(), api::Choice::LeaveOut);

    let credit = f.invoice("381", "A").await;
    assert!(f.preview(&credit).await.is_err());
    let version = sqlx::query_scalar("SELECT row_revision FROM review_year.review_receipts WHERE id = $1")
        .bind(receipt)
        .fetch_one(&f.api.db)
        .await
        .unwrap();
    tables_data::retire_row(
        &f.api.db,
        YEAR,
        "review_receipts",
        receipt,
        version,
        Some(f.actor),
        "Retire",
        &f.api.indexer,
    )
    .await
    .unwrap();
    assert_eq!(f.preview(&first).await.unwrap().rows[1].state(), api::RowState::Linked);
    assert!(f.preview(&other).await.unwrap_err().message().contains(YEAR));
    let mut waiting = f.invoice("380", "waiting").await;
    waiting.answers[0].choice = api::Choice::Link.into();
    let received = f.insert(YEAR, "review_receipts", &[
        ("Card", link(id("review_cards"))),
        ("Quantity", Cell::Decimal(dec!(96))),
        ("Rate", Cell::Money(common::iso_money::money_from_strings("EUR", "1.25").unwrap())),
    ]).await;
    waiting.answers[0].main_rows = vec![received];
    let guess = f.preview(&waiting).await.unwrap();
    assert!(!guess.complete && guess.rows[1].questions.iter().any(|q| q.key == "pieces" && q.missing));
    assert!(!guess.rows[1].questions.iter().any(|q| q.key == "rate"));
    assert_eq!(target(&guess, "receipt").cells[2].after, money("1.25"));
    let page = api::SourcesRequest {
        profile_name: YEAR.into(),
        connection: "receive".into(),
        waiting_only: true,
        limit: 1,
        ..Default::default()
    };
    let one = f
        .api
        .list_sources(request(f.actor, page.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(one.sources[0].id, waiting.source);
    assert_eq!(one.next_before, waiting.source);
    let two = f
        .api
        .list_sources(request(
            f.actor,
            api::SourcesRequest {
                before: one.next_before,
                ..page
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(two.sources[0].id, transport.source);
    assert_eq!(two.next_before, 0);

    let version = sqlx::query_scalar("SELECT row_revision FROM review_year.review_items WHERE id = $1")
        .bind(created[0].row).fetch_one(&f.api.db).await.unwrap();
    tables_data::retire_row(&f.api.db, YEAR, "review_items", created[0].row, version,
        Some(f.actor), "Retire", &f.api.indexer).await.unwrap();
    let mut again = f.invoice("380", "A").await;
    assert!(target(&f.preview(&again).await.unwrap(), "item").needs_choice);

    let memory = id("review_memory");
    let version = sqlx::query_scalar("SELECT row_revision FROM review_year.review_memory WHERE id = $1")
        .bind(memory).fetch_one(&f.api.db).await.unwrap();
    tables_data::retire_row(&f.api.db, YEAR, "review_memory", memory, version,
        Some(f.actor), "Retire", &f.api.indexer).await.unwrap();
    let no_memory = f.preview(&again).await.unwrap();
    assert!(target(&no_memory, "item").needs_choice);
    assert_eq!(quantity(target(&no_memory, "receipt")).after, Some(Cell::Decimal(dec!(5)).to_proto()));
    again.answers[0].rows.insert("item".into(), item);
    again.answers[0].choice = api::Choice::Create.into();
    let allowed = f.allow(&again, &f.preview(&again).await.unwrap()).await.unwrap();
    assert!(allowed.rows.iter().all(|r| r.table.as_ref().unwrap().name != "review_memory"));

    let other_item = f
        .insert(OTHER, "review_items", &[("Label", text("Widget"))])
        .await;
    let mut left = f.invoice("380", "B").await;
    left.answers[0].rows.insert("item".into(), item);
    left.answers[0].choice = api::Choice::Create.into();
    let mut right = api::ReviewRequest {
        profile_name: OTHER.into(),
        ..left.clone()
    };
    right.answers[0].rows.insert("item".into(), other_item);
    let left_view = f.preview(&left).await.unwrap();
    let right_view = f.preview(&right).await.unwrap();
    assert!(left_view.complete && right_view.complete);
    let (a, b) = tokio::join!(f.allow(&left, &left_view), f.allow(&right, &right_view));
    assert_ne!(a.is_ok(), b.is_ok());
    let (loser, owner) = if a.is_ok() {
        (&right, YEAR)
    } else {
        (&left, OTHER)
    };
    assert!(
        f.preview(loser)
            .await
            .unwrap_err()
            .message()
            .contains(owner)
    );
}

async fn version_edges(
    f: &Fixture,
    profile: &str,
    name: &str,
    row: i64,
    include_main: bool,
) -> Vec<crate::modules::connect_tables::VersionLink> {
    use crate::catalog::shared::table_resolution::{require_data_scope, resolve_visible_table};
    let mut conn = f.api.db.acquire().await.unwrap();
    let scope = require_data_scope(&mut *conn, profile).await.unwrap();
    let table = resolve_visible_table(&mut *conn, profile, name).await.unwrap().table_definition_id;
    crate::modules::connect_tables::version_links(&mut conn, scope, table, row, include_main).await.unwrap()
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn one_shot_versions_follow_deliveries_but_never_other_invoices_of_a_supplier(pool: PgPool) {
    let f = Fixture::new(pool).await;
    let item = f.insert(YEAR, "review_items", &[("Label", text("Widget"))]).await;
    let mut first = f.invoice("380", "A").await;
    first.answers[0].rows.insert("item".into(), item);
    first.answers[0].inputs.insert("pieces".into(), Cell::Decimal(dec!(10)).to_proto());
    let shown = f.preview(&first).await.unwrap();
    assert!(version_edges(&f, YEAR, "review_documents", first.source, true).await.is_empty());
    let applied = f.allow(&first, &shown).await.unwrap();
    let output = |name| {
        let written = applied.rows.iter().find(|r| r.table.as_ref().unwrap().name == name).unwrap();
        (written.table.as_ref().unwrap().id, written.row)
    };
    let firm = output("review_firms");
    let card = output("review_cards");
    let delivery = output("review_receipts");
    let rows = version_edges(&f, YEAR, "review_documents", first.source, true).await;
    assert!(rows.iter().any(|e| (e.table, e.row) == delivery && e.main && !e.incoming));
    for reference in [firm, card] {
        assert!(rows.iter().any(|e| (e.table, e.row) == reference && !e.main && !e.incoming));
    }
    assert!(version_edges(&f, OTHER, "review_documents", first.source, true).await.is_empty());
    assert!(version_edges(&f, YEAR, "review_documents", first.source, false).await.iter().all(|e| !e.main));
    assert!(version_edges(&f, YEAR, "review_receipts", delivery.1, false).await.is_empty());
    let sources = version_edges(&f, YEAR, "review_receipts", delivery.1, true).await;
    assert_eq!(sources.len(), 2);
    assert!(sources.iter().all(|e| e.incoming && e.main && e.label == "receive"));

    let second = f.invoice("380", "A").await;
    let shown = f.preview(&second).await.unwrap();
    assert_eq!(target(&shown, "firm").row, firm.1);
    f.allow(&second, &shown).await.unwrap();
    let rows = version_edges(&f, YEAR, "review_documents", second.source, true).await;
    assert!(rows.iter().any(|e| (e.table, e.row) == firm && !e.main));
    assert!(!rows.iter().any(|e| (e.table, e.row) == delivery));
    for (table, id) in [("review_firms", firm.1), ("review_cards", card.1), ("review_items", item)] {
        assert!(version_edges(&f, YEAR, table, id, true).await.is_empty());
    }
    outgoing::delete(&f, "review_receipts", delivery.1).await.unwrap();
    let rows = version_edges(&f, YEAR, "review_documents", first.source, true).await;
    assert!(!rows.iter().any(|e| (e.table, e.row) == delivery));
}
