use super::*;
use super::{
    nested::save,
    outgoing::{delete, edit, money},
};
use serde_json::json;
use sqlx::types::Json;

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

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn duplicating_an_order_rebuilds_each_shared_rate_once(pool: PgPool) {
    use crate::catalog::shared::{column_mapping::load_table_column_mappings, table_resolution::resolve_visible_table};
    use crate::modules::{connect_tables::setup, xml};
    use common::proto::kompress::tables_data::RecordDuplicateRequest;

    let (db, writer) = xml::tests::database::setup(&pool, &[]).await;
    setup::tests::import(&db, YEAR, include_str!("shared_rates.json").into(), writer.actor).await;
    let actor = fixture::reviewer(&db).await;
    let (indexer, _rx) = tokio::sync::mpsc::channel(128);
    let f = Fixture { api: ReviewService { db, indexer }, actor };
    let original = f.insert(YEAR, "orders", &[("Note", text("Original"))]).await;
    let high = Cell::Decimal(dec!(23));
    let low = Cell::Decimal(dec!(5));
    for (rate, amount) in [(&high, "10"), (&high, "20"), (&low, "40")] {
        f.insert(YEAR, "goods", &[
            ("Order", link(original)), ("Rate", rate.clone()), ("Amount", money(amount)),
        ]).await;
    }
    // A rate entered by hand is still copied, and the copied goods find it instead of making another one.
    let entered = Cell::Decimal(dec!(19));
    let manual = f.insert(YEAR, "rates", &[("Order", link(original)), ("Rate", entered.clone())]).await;
    f.insert(YEAR, "goods", &[
        ("Order", link(original)), ("Rate", entered.clone()), ("Amount", money("50")),
    ]).await;
    let table = async |name: &str| {
        let id = resolve_visible_table(&f.api.db, YEAR, name).await.unwrap().table_definition_id;
        let columns = load_table_column_mappings(&f.api.db, id, &[]).await.unwrap()
            .into_iter().map(|column| (column.display_name, column.id))
            .collect::<std::collections::HashMap<_, _>>();
        (id, columns)
    };
    let (orders, _) = table("orders").await;
    let (goods, line) = table("goods").await;
    let (rates, rate) = table("rates").await;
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
    let totals = async |order: i64, expected: &[(Cell, Cell, Cell)]| {
        let rows = f.records(rates, 20).await;
        let rows = rows.iter().filter(|row| row.cells[&rate["Order"]].link_id() == Some(order))
            .map(|row| &row.cells).collect::<Vec<_>>();
        assert_eq!(rows.len(), expected.len(), "{rows:?}");
        for (key, base, tax) in expected {
            assert!(rows.iter().any(|row| {
                row[&rate["Rate"]] == *key && row[&rate["Base"]] == *base && row[&rate["Tax"]] == *tax
            }), "{rows:?}");
        }
    };
    let entered = (entered, money("50"), money("9.50"));
    let initial = [(high.clone(), money("30"), money("6.90")), (low.clone(), money("40"), money("2")), entered.clone()];
    totals(copy, &initial).await;
    let lines = f.records(goods, 20).await;
    let copied = |amount: &str| lines.iter().find(|row| {
        row.cells[&line["Order"]].link_id() == Some(copy) && row.cells[&line["Amount"]] == money(amount)
    }).unwrap().id;
    let first = copied("10");
    edit(&f, "goods", first, &[("Amount", money("12").to_proto().into())]).await.unwrap();
    totals(copy, &[(high.clone(), money("32"), money("7.36")), initial[1].clone(), entered.clone()]).await;
    edit(&f, "goods", first, &[("Rate", low.to_proto().into())]).await.unwrap();
    totals(copy, &[(high, money("20"), money("4.60")), (low.clone(), money("52"), money("2.60")), entered.clone()]).await;
    delete(&f, "goods", copied("20")).await.unwrap();
    totals(copy, &[(low, money("52"), money("2.60")), entered]).await;
    totals(original, &initial).await;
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
