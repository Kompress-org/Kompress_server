use super::*;
use super::{
    nested::save,
    outgoing::{blockers, delete, edit, money},
};
use common::proto::kompress::tables_data::{self as rows, RowRestoreAction, RowRestoreIssue};
use rust_decimal::Decimal;
use serde_json::json;
use sqlx::types::Json;
use std::collections::{BTreeMap, BTreeSet, HashMap};

async fn setup(pool: PgPool) -> (Fixture, i64) {
    let f = Fixture::new(pool).await;
    let key = json!({
        "column": {"name": "Tax"},
        "value": {"kind": {"Source": {"table": {"name": "review_items"}, "name": "Label"}}}
    });
    let def = serde_json::from_value(json!({
        "name": "shared", "profile": YEAR, "source": {"name": "review_items"}, "follow": true,
        "conditions": [{"column": {"name": "Label"}, "values": ["red", "blue"]}],
        "groups": [{"key": "entries", "main": "card", "targets": [
            {"key": "firm", "table": {"name": "review_firms"}, "can_create": true,
             "find": [{"pairs": [key]}], "pairs": [key]},
            {"key": "card", "table": {"name": "review_cards"}, "can_create": true, "pairs": [
                {"column": {"name": "Item"}, "value": {"kind": {"ThisRecord": {}}}},
                {"column": {"name": "Firm"}, "value": {"kind": {"Row": "firm"}}}
            ]}
        ]}]
    }))
    .unwrap();
    let saved = save(&f, def).await.unwrap();
    (f, saved.groups[0].targets[0].table.as_ref().unwrap().id)
}

async fn item(f: &Fixture) -> i64 {
    f.insert(YEAR, "review_items", &[("Label", text("red"))])
        .await
}

async fn review(f: &Fixture, source: i64) -> taken::Taken {
    sqlx::query_scalar::<_, Json<taken::Taken>>(
        "SELECT taken FROM table_connection_reviews WHERE source_id = $1",
    )
    .bind(source)
    .fetch_one(&f.api.db)
    .await
    .unwrap()
    .0
}

async fn exists(f: &Fixture, table: i64, id: i64) -> bool {
    write::revision(&mut f.api.db.acquire().await.unwrap(), table, id)
        .await
        .unwrap()
        .is_some()
}

async fn lock_sources(f: &Fixture, table: i64, row: i64) -> Vec<i64> {
    sqlx::query_scalar(
        "SELECT COALESCE(r.source_id, -1) FROM table_row_locks l
         LEFT JOIN table_connection_reviews r ON l.owner_ref = concat(r.connection_id, ':', r.source_id)
         WHERE l.table_definition_id = $1 AND l.row_id = $2 AND l.lock_level = 'columns'",
    )
    .bind(table)
    .bind(row)
    .fetch_all(&f.api.db)
    .await
    .unwrap()
}

// Orders own their goods and one row for each rate, which a connection makes from the goods.
async fn orders_with_rates(pool: PgPool) -> Fixture {
    imported(pool, include_str!("shared_rates.json").into()).await
}

async fn imported(pool: PgPool, profile: String) -> Fixture {
    use crate::modules::{connect_tables::setup, xml};
    let (db, writer) = xml::tests::database::setup(&pool, &[]).await;
    setup::tests::import(&db, YEAR, profile, writer.actor).await;
    let actor = fixture::reviewer(&db).await;
    let (indexer, _) = tokio::sync::mpsc::channel(128);
    Fixture { api: ReviewService { db, indexer }, actor }
}

async fn table(f: &Fixture, name: &str) -> (i64, HashMap<String, i64>) {
    use crate::catalog::shared::{column_mapping::load_table_column_mappings, table_resolution::resolve_visible_table};
    let id = resolve_visible_table(&f.api.db, YEAR, name).await.unwrap().table_definition_id;
    let columns = load_table_column_mappings(&f.api.db, id, &[]).await.unwrap();
    (id, columns.into_iter().map(|column| (column.display_name, column.id)).collect())
}

async fn good(f: &Fixture, order: i64, rate: Decimal, amount: &str) -> i64 {
    f.insert(YEAR, "goods", &[
        ("Order", link(order)), ("Rate", Cell::Decimal(rate)), ("Amount", money(amount)),
    ]).await
}

// Every rate of the order exactly once, with its base and tax.
async fn totals(f: &Fixture, order: i64, expected: &[(Decimal, &str, &str)]) {
    let (rates, rate) = table(f, "rates").await;
    let rows = f.records(rates, 20).await;
    let rows = rows.iter().filter(|row| row.cells[&rate["Order"]].link_id() == Some(order))
        .map(|row| &row.cells).collect::<Vec<_>>();
    assert_eq!(rows.len(), expected.len(), "{rows:?}");
    for &(key, base, tax) in expected {
        assert!(rows.iter().any(|row| {
            row[&rate["Rate"]] == Cell::Decimal(key) && row[&rate["Base"]] == money(base) && row[&rate["Tax"]] == money(tax)
        }), "{rows:?}");
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn duplicating_an_order_rebuilds_each_shared_rate_once(pool: PgPool) {
    use common::proto::kompress::tables_data::RecordDuplicateRequest;

    let f = orders_with_rates(pool).await;
    let actor = f.actor;
    let original = f.insert(YEAR, "orders", &[("Note", text("Original"))]).await;
    for (rate, amount) in [(dec!(23), "10"), (dec!(23), "20"), (dec!(5), "40")] {
        good(&f, original, rate, amount).await;
    }
    // A rate entered by hand is still copied, and the copied goods find it instead of making another one.
    let manual = f.insert(YEAR, "rates", &[("Order", link(original)), ("Rate", Cell::Decimal(dec!(19)))]).await;
    good(&f, original, dec!(19), "50").await;
    let (orders, _) = table(&f, "orders").await;
    let (goods, line) = table(&f, "goods").await;
    let preferences = tables_data::grpc::load_user_table_preferences(f.api.db.pool(), actor).await.unwrap();
    let duplicate = async |request, operation| {
        tables_data::operations::record_duplicate::duplicate(
            &f.api.db, request, actor, "accountant", &preferences, &f.api.indexer, operation,
        ).await.unwrap()
    };
    let mut request = RecordDuplicateRequest {
        profile_name: YEAR.into(), table_name: "orders".into(), id: original,
        expected_revision: write::revision(&mut f.api.db.acquire().await.unwrap(), orders, original)
            .await.unwrap().unwrap(),
        ..Default::default()
    };
    let preview = duplicate(request.clone(), None).await;
    let copied_rates = preview.rows.iter().filter(|row| row.table_name == "rates")
        .map(|row| row.id).collect::<Vec<_>>();
    assert_eq!(copied_rates, [manual]);
    request.preview_token = preview.preview_token;
    let copy = duplicate(request, Some(uuid::Uuid::new_v4())).await.new_id;
    let entered = (dec!(19), "50", "9.50");
    let initial = [(dec!(23), "30", "6.90"), (dec!(5), "40", "2"), entered];
    totals(&f, copy, &initial).await;
    let lines = f.records(goods, 20).await;
    let copied = |amount: &str| lines.iter().find(|row| {
        row.cells[&line["Order"]].link_id() == Some(copy) && row.cells[&line["Amount"]] == money(amount)
    }).unwrap().id;
    let first = copied("10");
    edit(&f, "goods", first, &[("Amount", money("12").to_proto().into())]).await.unwrap();
    totals(&f, copy, &[(dec!(23), "32", "7.36"), initial[1], entered]).await;
    edit(&f, "goods", first, &[("Rate", Cell::Decimal(dec!(5)).to_proto().into())]).await.unwrap();
    totals(&f, copy, &[(dec!(23), "20", "4.60"), (dec!(5), "52", "2.60"), entered]).await;
    delete(&f, "goods", copied("20")).await.unwrap();
    totals(&f, copy, &[(dec!(5), "52", "2.60"), entered]).await;
    totals(&f, original, &initial).await;
}

// Restore the order with its lines. Everything missing comes back and everything added goes.
// Returns the rows somebody had to decide about.
async fn restore(f: &Fixture, order: i64, version: i64) -> BTreeSet<(String, i64, RowRestoreIssue)> {
    let (orders, _) = table(f, "orders").await;
    let run = async |request, apply| {
        tables_data::operations::row_restore::run(
            &f.api.db, request, orders, f.actor, "accountant", "SK", &f.api.indexer, apply,
        ).await.unwrap()
    };
    let mut request = rows::RowRestoreRequest {
        profile_name: YEAR.into(), table_name: "orders".into(), id: order,
        version, include_owned: true, ..Default::default()
    };
    let mut decided = BTreeSet::new();
    for item in run(request.clone(), false).await.items {
        let issue = item.issue();
        let action = match issue {
            RowRestoreIssue::Unspecified => continue,
            RowRestoreIssue::Missing => RowRestoreAction::Recreate,
            RowRestoreIssue::Extra => RowRestoreAction::DeleteExtra,
            other => panic!("{other:?}: {item:?}"),
        };
        request.item_decisions.push(rows::RowRestoreDecision { key: item.decision_key, action: action.into() });
        decided.insert((item.table_name, item.id, issue));
    }
    request.preview_token = run(request.clone(), false).await.preview_token;
    run(request, true).await;
    decided
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn restoring_an_order_asks_only_about_its_goods_and_keeps_each_rate_once(pool: PgPool) {
    use RowRestoreIssue::{Extra, Missing};
    let f = orders_with_rates(pool).await;
    let (orders, _) = table(&f, "orders").await;
    let order = f.insert(YEAR, "orders", &[("Note", text("Original"))]).await;
    let first = good(&f, order, dec!(23), "10").await;
    let second = good(&f, order, dec!(23), "20").await;
    let only = good(&f, order, dec!(5), "40").await;
    let manual = f.insert(YEAR, "rates", &[("Order", link(order)), ("Rate", Cell::Decimal(dec!(19)))]).await;
    let entered = good(&f, order, dec!(19), "50").await;
    let initial = [(dec!(23), "30", "6.90"), (dec!(5), "40", "2"), (dec!(19), "50", "9.50")];
    let save = async || {
        let expected_revision = write::revision(&mut f.api.db.acquire().await.unwrap(), orders, order)
            .await.unwrap().unwrap();
        tables_data::operations::save_row_version(&f.api.db, rows::SaveRowVersionRequest {
            profile_name: YEAR.into(), table_name: "orders".into(), id: order, expected_revision,
        }, f.actor).await.unwrap().saved_version
    };
    let decided = |rows: &[(&str, i64, RowRestoreIssue)]| {
        rows.iter().map(|&(table, id, issue)| (table.to_owned(), id, issue)).collect::<BTreeSet<_>>()
    };

    // A line with a new rate was added since. Its rate goes with it.
    let version = save().await;
    let added = good(&f, order, dec!(10), "100").await;
    assert_eq!(restore(&f, order, version).await, decided(&[("goods", added, Extra)]));
    totals(&f, order, &initial).await;

    // The only line of one rate and one of two lines of another were deleted since.
    let version = save().await;
    for line in [first, only] {
        delete(&f, "goods", line).await.unwrap();
    }
    totals(&f, order, &[(dec!(23), "20", "4.60"), initial[2]]).await;
    assert_eq!(restore(&f, order, version).await, decided(&[("goods", first, Missing), ("goods", only, Missing)]));
    totals(&f, order, &initial).await;

    // The rate of a line was changed since, once to a new rate and once to one that is there.
    for rate in [dec!(10), dec!(5)] {
        let version = save().await;
        edit(&f, "goods", second, &[("Rate", Cell::Decimal(rate).to_proto().into())]).await.unwrap();
        assert_eq!(restore(&f, order, version).await, decided(&[]));
        totals(&f, order, &initial).await;
    }

    // Nothing makes a rate entered by hand, so the person decides about it. Its line finds it again.
    let version = save().await;
    delete(&f, "goods", entered).await.unwrap();
    delete(&f, "rates", manual).await.unwrap();
    totals(&f, order, &initial[..2]).await;
    assert_eq!(restore(&f, order, version).await, decided(&[("goods", entered, Missing), ("rates", manual, Missing)]));
    totals(&f, order, &initial).await;
}

async fn rate_row(f: &Fixture, order: i64, rate: Decimal) -> i64 {
    let (rates, columns) = table(f, "rates").await;
    f.records(rates, 20).await.iter().find(|row| {
        row.cells[&columns["Order"]].link_id() == Some(order) && row.cells[&columns["Rate"]] == Cell::Decimal(rate)
    }).unwrap().id
}

// As if nobody had changed the order since yesterday.
async fn untouched(f: &Fixture, order: i64) {
    let aged = sqlx::query(
        "UPDATE table_row_data_changes SET changed_at = CURRENT_TIMESTAMP - INTERVAL '24 hours'
         WHERE table_definition_id = $1 AND row_id = $2",
    ).bind(table(f, "orders").await.0).bind(order).execute(&f.api.db).await.unwrap();
    assert_eq!(aged.rows_affected(), 1);
}

// The versions of an order with the rows it owned.
async fn saved(f: &Fixture, order: i64) -> Vec<(i64, serde_json::Value)> {
    sqlx::query_as(
        "SELECT version_number, snapshot -> '$owned_children' FROM table_row_versions
         WHERE table_definition_id = $1 AND source_row_id = $2 ORDER BY version_number",
    ).bind(table(f, "orders").await.0).bind(order).fetch_all(&f.api.db).await.unwrap()
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn deleting_a_line_of_an_untouched_order_first_saves_the_order_as_it_was(pool: PgPool) {
    use RowRestoreIssue::Missing;
    let f = orders_with_rates(pool).await;
    let order = f.insert(YEAR, "orders", &[("Note", text("Original"))]).await;
    good(&f, order, dec!(23), "10").await;
    let only = good(&f, order, dec!(5), "40").await;
    let rate = rate_row(&f, order, dec!(5)).await;
    let initial = [(dec!(23), "10", "2.30"), (dec!(5), "40", "2")];
    fixture::table(&f.api.db, YEAR, "notes", &[("Text", "text"), ("Good", "link(goods)")]).await;
    let note = f.insert(YEAR, "notes", &[("Good", link(only))]).await;
    untouched(&f, order).await;

    // The refused delete leaves nothing behind, also no version.
    assert!(delete(&f, "goods", only).await.is_err());
    assert!(saved(&f, order).await.is_empty());
    totals(&f, order, &initial).await;
    delete(&f, "notes", note).await.unwrap();

    // The program saves the order once, with the rate as the connection had made it.
    delete(&f, "goods", only).await.unwrap();
    totals(&f, order, &initial[..1]).await;
    let versions = saved(&f, order).await;
    assert_eq!(versions.len(), 1, "{versions:?}");
    let before = tables_data::get_table_data_version_for_timezone(&f.api.db, rows::GetTableDataVersionRequest {
        profile_name: YEAR.into(), table_name: "rates".into(), id: rate, version: 1,
    }, "UTC").await.unwrap().data;
    assert_eq!((before["Base"].as_str(), before["Tax"].as_str()), ("40.00", "2.00"));

    // So only the line is asked about, and the rate comes back and goes with it.
    assert_eq!(restore(&f, order, versions[0].0).await, BTreeSet::from([("goods".to_owned(), only, Missing)]));
    totals(&f, order, &initial).await;
    let (goods, line) = table(&f, "goods").await;
    let back = f.records(goods, 20).await.iter()
        .find(|row| row.cells[&line["Rate"]] == Cell::Decimal(dec!(5))).unwrap().id;
    delete(&f, "goods", back).await.unwrap();
    totals(&f, order, &initial[..1]).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_connection_saves_the_owner_of_a_shared_row_only_when_the_row_goes(pool: PgPool) {
    // Here the goods belong to nobody, so taking away a rate is the first change of its order.
    let mut profile: serde_json::Value = serde_json::from_str(include_str!("shared_rates.json")).unwrap();
    assert_eq!(profile["tables"][1]["name"], "goods");
    profile["tables"][1].as_object_mut().unwrap().remove("lifecycle_policy").unwrap();
    let f = imported(pool, profile.to_string()).await;
    let order = f.insert(YEAR, "orders", &[("Note", text("Original"))]).await;
    let (kept, gone) = (good(&f, order, dec!(23), "10").await, good(&f, order, dec!(5), "40").await);
    let (used, unused) = (rate_row(&f, order, dec!(23)).await, rate_row(&f, order, dec!(5)).await);
    fixture::table(&f.api.db, YEAR, "notes", &[("Text", "text"), ("Rate", "link(rates)")]).await;
    f.insert(YEAR, "notes", &[("Rate", link(used))]).await;
    untouched(&f, order).await;
    let (rates, _) = table(&f, "rates").await;

    // The note still uses this rate, so it stays and its order gets no version.
    delete(&f, "goods", kept).await.unwrap();
    assert!(exists(&f, rates, used).await);
    assert!(saved(&f, order).await.is_empty());

    // The version knows that the connection had made the other rate.
    delete(&f, "goods", gone).await.unwrap();
    assert!(!exists(&f, rates, unused).await);
    let versions = saved(&f, order).await;
    assert_eq!(versions.len(), 1, "{versions:?}");
    let made = versions[0].1[0]["made"].as_object().unwrap();
    assert_eq!(made.keys().collect::<Vec<_>>(), [&unused.to_string()]);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_saved_version_of_a_made_row_keeps_neither_the_old_rate_nor_the_line(pool: PgPool) {
    let f = orders_with_rates(pool).await;
    let order = f.insert(YEAR, "orders", &[("Note", text("Original"))]).await;
    let line = good(&f, order, dec!(5), "40").await;
    let old = rate_row(&f, order, dec!(5)).await;
    let (breakdown, _) = table(&f, "breakdown").await;
    let made = f.records(breakdown, 20).await[0].id;
    // The line was changed today, but the row made from it is from yesterday.
    sqlx::query(
        "INSERT INTO table_row_data_changes (table_definition_id, row_id, changed_at)
         VALUES ($1, $2, CURRENT_TIMESTAMP - INTERVAL '25 hours')
         ON CONFLICT (table_definition_id, row_id) DO UPDATE SET changed_at = EXCLUDED.changed_at",
    ).bind(breakdown).bind(made).execute(&f.api.db).await.unwrap();

    // Its change saves it first, together with links to the line and the old rate.
    edit(&f, "goods", line, &[("Rate", Cell::Decimal(dec!(23)).to_proto().into())]).await.unwrap();
    let links: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT target_table_id, target_row_id FROM table_row_version_links ORDER BY target_table_id, target_row_id",
    ).fetch_all(&f.api.db).await.unwrap();
    for target in [(table(&f, "goods").await.0, line), (table(&f, "rates").await.0, old)] {
        assert!(links.contains(&target), "{links:?}");
    }
    // The unused rate is gone all the same.
    totals(&f, order, &[(dec!(23), "40", "9.20")]).await;
    // Whenever the order was saved during the change, it knew that the connection made each rate.
    let versions = saved(&f, order).await;
    let rates = table(&f, "rates").await.0;
    for group in versions.iter().flat_map(|(_, groups)| groups.as_array().unwrap()).filter(|group| group["table_id"] == rates) {
        for row in group["rows"].as_array().unwrap() {
            let id = row["id"].to_string();
            assert!(group["made"].get(id.trim_matches('"')).is_some(), "{versions:?}");
        }
    }
    // The line can go too. Restoring the newest version asks only about it and brings its rate back.
    delete(&f, "goods", line).await.unwrap();
    totals(&f, order, &[]).await;
    let newest = saved(&f, order).await.last().unwrap().0;
    assert_eq!(restore(&f, order, newest).await, BTreeSet::from([("goods".to_owned(), line, RowRestoreIssue::Missing)]));
    totals(&f, order, &[(dec!(23), "40", "9.20")]).await;
    let back = f.records(table(&f, "goods").await.0, 20).await[0].id;
    delete(&f, "goods", back).await.unwrap();
    totals(&f, order, &[]).await;

    // The saved version still shows both as they were.
    let before = tables_data::get_table_data_version_for_timezone(&f.api.db, rows::GetTableDataVersionRequest {
        profile_name: YEAR.into(), table_name: "breakdown".into(), id: made, version: 1,
    }, "UTC").await.unwrap();
    assert_eq!(before.data["Amount"], "40.00");
    let rate = tables_data::get_table_data_version_for_timezone(&f.api.db, rows::GetTableDataVersionRequest {
        profile_name: YEAR.into(), table_name: "rates".into(), id: old, version: 1,
    }, "UTC").await.unwrap().data;
    assert_eq!(rate["Rate"], "5");
    delete(&f, "orders", order).await.unwrap();
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_row_only_a_saved_version_shows_is_saved_before_it_goes(pool: PgPool) {
    let f = orders_with_rates(pool).await;
    fixture::table(&f.api.db, YEAR, "firms", &[("Name", "text")]).await;
    fixture::table(&f.api.db, YEAR, "notes", &[("Text", "text"), ("Firm", "link(firms)")]).await;
    let (old, new) = (f.insert(YEAR, "firms", &[("Name", text("Old"))]).await, f.insert(YEAR, "firms", &[("Name", text("New"))]).await);
    let note = f.insert(YEAR, "notes", &[("Firm", link(old))]).await;
    let expected_revision = write::revision(&mut f.api.db.acquire().await.unwrap(), table(&f, "notes").await.0, note)
        .await.unwrap().unwrap();
    tables_data::operations::save_row_version(&f.api.db, rows::SaveRowVersionRequest {
        profile_name: YEAR.into(), table_name: "notes".into(), id: note, expected_revision,
    }, f.actor).await.unwrap();
    // The note still uses it.
    assert!(delete(&f, "firms", old).await.is_err());
    edit(&f, "notes", note, &[("Firm", link(new).to_proto().into())]).await.unwrap();
    delete(&f, "firms", old).await.unwrap();
    let kept = tables_data::get_table_data_version_for_timezone(&f.api.db, rows::GetTableDataVersionRequest {
        profile_name: YEAR.into(), table_name: "firms".into(), id: old, version: 1,
    }, "UTC").await.unwrap().data;
    assert_eq!(kept["Name"], "Old");
    let versions: i64 = sqlx::query_scalar("SELECT count(*) FROM table_row_versions WHERE table_definition_id = $1 AND source_row_id = $2")
        .bind(table(&f, "firms").await.0).bind(old).fetch_one(&f.api.db).await.unwrap();
    assert_eq!(versions, 1);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn deleting_an_order_lists_its_goods_and_entered_rates_but_no_made_rate(pool: PgPool) {
    let f = orders_with_rates(pool).await;
    let order = f.insert(YEAR, "orders", &[("Note", text("Original"))]).await;
    let line = good(&f, order, dec!(23), "10").await;
    let manual = f.insert(YEAR, "rates", &[("Order", link(order)), ("Rate", Cell::Decimal(dec!(19)))]).await;
    let (goods, rates) = (("goods".to_owned(), vec![line]), ("rates".to_owned(), vec![manual]));
    assert_eq!(blockers(&f, "orders", order).await, BTreeMap::from([goods.clone(), rates]));
    delete(&f, "rates", manual).await.unwrap();
    totals(&f, order, &[(dec!(23), "10", "2.30")]).await;
    assert_eq!(blockers(&f, "orders", order).await, BTreeMap::from([goods]));
    assert!(delete(&f, "orders", order).await.is_err());
    // The rate disappears with its line, and nothing is left to delete first.
    delete(&f, "goods", line).await.unwrap();
    assert!(blockers(&f, "orders", order).await.is_empty());
    delete(&f, "orders", order).await.unwrap();
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_rate_goes_with_its_last_line_whatever_was_entered_in_it(pool: PgPool) {
    let mut profile: serde_json::Value = serde_json::from_str(include_str!("shared_rates.json")).unwrap();
    assert_eq!(profile["tables"][2]["name"], "rates");
    profile["tables"][2]["columns"].as_array_mut().unwrap().push(json!({"name": "Reason", "field_type": "text"}));
    let f = imported(pool, profile.to_string()).await;
    let order = f.insert(YEAR, "orders", &[("Note", text("Original"))]).await;
    good(&f, order, dec!(23), "10").await;
    let only = good(&f, order, dec!(0), "40").await;
    let rate = rate_row(&f, order, dec!(0)).await;
    edit(&f, "rates", rate, &[("Reason", text("Export").to_proto().into())]).await.unwrap();
    // It belongs to the order. A rate without goods would stay in its totals.
    delete(&f, "goods", only).await.unwrap();
    totals(&f, order, &[(dec!(23), "10", "2.30")]).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_hidden_connection_names_only_the_readable_table_it_starts_from(pool: PgPool) {
    use crate::{auth::rbac, modules::connect_tables::SetupService};
    use api::connect_tables_setup_server::ConnectTablesSetup;
    let f = orders_with_rates(pool).await;
    let clerk = sqlx::query_scalar("INSERT INTO users (username, role, phone_country) VALUES ('clerk', 'guest', 'SK') RETURNING id")
        .fetch_one(&f.api.db).await.unwrap();
    let service = SetupService { db: f.api.db.clone() };
    let list = async |actor| {
        let list = service.list_connections(request(actor, api::ConnectionsRequest { profile: YEAR.into() }))
            .await.unwrap().into_inner();
        let names = list.connections.into_iter().map(|connection| connection.name).collect::<Vec<_>>();
        let starts = list.hidden_starts.into_iter().map(|table| table.name).collect::<Vec<_>>();
        (names, starts)
    };
    assert_eq!(list(f.actor).await, (vec!["Totals by rate".into()], vec![]));
    assert_eq!(list(clerk).await, (vec![], vec![]));
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('guest', $1, 'read')")
        .bind(rbac::table_object(YEAR, "orders")).execute(&f.api.db).await.unwrap();
    rbac::reload(&f.api.db).await.unwrap();
    assert_eq!(list(clerk).await, (vec![], vec!["goods".into()]));
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn last_source_removes_the_shared_row(pool: PgPool) {
    let (f, table) = setup(pool).await;
    let a = item(&f).await;
    let b = item(&f).await;
    let row = review(&f, a).await.rows[0].targets["firm"];
    assert_eq!(review(&f, b).await.rows[0].targets["firm"], row);
    assert_eq!(lock_sources(&f, table, row).await, [a]);
    delete(&f, "review_items", a).await.unwrap();
    assert!(exists(&f, table, row).await);
    assert!(review(&f, b).await.created.contains(&("firm".into(), row)));
    assert_eq!(lock_sources(&f, table, row).await, [b]);
    delete(&f, "review_items", b).await.unwrap();
    assert!(!exists(&f, table, row).await);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn changing_a_key_transfers_the_old_row(pool: PgPool) {
    let (f, table) = setup(pool).await;
    let a = item(&f).await;
    let b = item(&f).await;
    let old = review(&f, a).await.rows[0].targets["firm"];
    edit(
        &f,
        "review_items",
        a,
        &[("Label", text("blue").to_proto().into())],
    )
    .await
    .unwrap();
    let changed = review(&f, a).await;
    let new = changed.rows[0].targets["firm"];
    assert_ne!(old, new);
    assert!(!changed.created.contains(&("firm".into(), old)));
    assert_eq!(lock_sources(&f, table, old).await, [b]);
    assert_eq!(lock_sources(&f, table, new).await, [a]);
    edit(
        &f,
        "review_items",
        b,
        &[("Label", text("outside").to_proto().into())],
    )
    .await
    .unwrap();
    assert!(!exists(&f, table, old).await);
    assert!(exists(&f, table, new).await);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn only_what_a_person_entered_keeps_an_unused_row(pool: PgPool) {
    let f = Fixture::new(pool).await;
    for (name, fields) in [
        ("jobs", &[("Tax", "text"), ("Phone", "text")][..]),
        ("partners", &[("Tax", "text"), ("Phone", "text"), ("Note", "text")][..]),
        ("tasks", &[("Job", "link(jobs)"), ("Partner", "link(partners)")][..]),
    ] {
        fixture::table(&f.api.db, YEAR, name, fields).await;
    }
    let read = |name: &str| json!({
        "column": {"name": name}, "value": {"kind": {"Source": {"table": {"name": "jobs"}, "name": name}}}
    });
    save(&f, serde_json::from_value(json!({
        "name": "partners", "profile": YEAR, "source": {"name": "jobs"}, "follow": true,
        "groups": [{"key": "work", "main": "task", "targets": [
            {"key": "partner", "table": {"name": "partners"}, "can_create": true,
             "find": [{"pairs": [read("Tax")]}], "pairs": [read("Tax"), read("Phone")]},
            {"key": "task", "table": {"name": "tasks"}, "can_create": true, "pairs": [
                {"column": {"name": "Job"}, "value": {"kind": {"ThisRecord": {}}}},
                {"column": {"name": "Partner"}, "value": {"kind": {"Row": "partner"}}}
            ]}
        ]}]
    })).unwrap()).await.unwrap();
    let partners = table(&f, "partners").await.0;
    let job = f.insert(YEAR, "jobs", &[("Tax", text("1")), ("Phone", text("5"))]).await;
    let change = async |name: &str, value: &str| {
        edit(&f, "jobs", job, &[(name, text(value).to_proto().into())]).await.unwrap();
        review(&f, job).await.rows[0].targets["partner"]
    };
    // The connection itself wrote the other number, so the row still holds nothing of a person.
    let first = change("Phone", "6").await;
    let second = change("Tax", "2").await;
    assert_ne!(first, second);
    assert!(!exists(&f, partners, first).await);

    edit(&f, "partners", second, &[("Note", text("Calls back").to_proto().into())]).await.unwrap();
    assert_ne!(change("Tax", "3").await, second);
    assert!(exists(&f, partners, second).await);
    assert!(lock_sources(&f, partners, second).await.is_empty());
    assert!(!review(&f, job).await.created.contains(&("partner".into(), second)));
    assert_eq!(change("Tax", "2").await, second);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn outside_link_keeps_an_unowned_reusable_row(pool: PgPool) {
    let (f, table) = setup(pool).await;
    let a = item(&f).await;
    let row = review(&f, a).await.rows[0].targets["firm"];
    f.insert(
        YEAR,
        "review_cards",
        &[("Number", text("manual")), ("Firm", link(row))],
    )
    .await;
    delete(&f, "review_items", a).await.unwrap();
    assert!(exists(&f, table, row).await);
    assert!(lock_sources(&f, table, row).await.is_empty());
    let b = item(&f).await;
    let reused = review(&f, b).await;
    assert_eq!(reused.rows[0].targets["firm"], row);
    assert!(!reused.created.contains(&("firm".into(), row)));
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn outside_link_still_protects_the_main_row(pool: PgPool) {
    let (f, table) = setup(pool).await;
    let a = item(&f).await;
    let saved = review(&f, a).await;
    let card = saved.rows[0].targets["card"];
    f.insert(
        YEAR,
        "review_receipts",
        &[("Card", link(card)), ("Quantity", Cell::Decimal(dec!(1)))],
    )
    .await;
    let error = delete(&f, "review_items", a).await.unwrap_err();
    assert!(error.message().contains("review_receipts"), "{error}");
    assert_eq!(review(&f, a).await.created, saved.created);
    assert_eq!(
        lock_sources(&f, table, saved.rows[0].targets["firm"]).await,
        [a]
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn frozen_shared_row_refuses_a_transfer(pool: PgPool) {
    use tables_data::row_locks::{RowLockLevel, RowLockSpec, acquire_row_lock};
    let (f, table) = setup(pool).await;
    let a = item(&f).await;
    let b = item(&f).await;
    let row = review(&f, a).await.rows[0].targets["firm"];
    let mut tx = f.api.db.begin().await.unwrap();
    let source = crate::catalog::shared::table_source::load(&mut *tx, table)
        .await
        .unwrap();
    acquire_row_lock(
        &mut tx,
        &source,
        source.schema_id,
        table,
        row,
        RowLockSpec {
            owner_module: "fixture".into(),
            owner_ref: "hold".into(),
            lock_level: RowLockLevel::Frozen,
            locked_columns: vec![],
            locked_by: Some(f.actor),
            reason: String::new(),
        },
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let error = delete(&f, "review_items", a).await.unwrap_err();
    assert_eq!(
        error.metadata().get("kompress-message-key").unwrap(),
        "server-row-lock-frozen"
    );
    assert_eq!(lock_sources(&f, table, row).await, [a]);
    assert!(!review(&f, b).await.created.contains(&("firm".into(), row)));
}
