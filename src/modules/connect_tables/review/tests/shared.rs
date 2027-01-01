use super::*;
use super::{
    nested::save,
    outgoing::{blockers, delete, edit, money},
};
use rust_decimal::Decimal;
use serde_json::json;
use sqlx::types::Json;
use std::collections::{BTreeMap, HashMap};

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

pub(super) async fn imported(pool: PgPool, profile: String) -> Fixture {
    use crate::modules::{connect_tables::setup, xml};
    let (db, writer) = xml::tests::database::setup(&pool, &[]).await;
    setup::tests::import(&db, YEAR, profile, writer.actor).await;
    let actor = fixture::reviewer(&db).await;
    let (indexer, _) = tokio::sync::mpsc::channel(128);
    Fixture { api: ReviewService { db, indexer }, actor }
}

pub(super) async fn table(f: &Fixture, name: &str) -> (i64, HashMap<String, i64>) {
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
async fn generated_lines_join_contributing_orders_only_on_a_generated_invoice(pool: PgPool) {
    use crate::tables_data::operations::record_versions;
    use common::proto::kompress::tables_data as rows;
    use std::collections::BTreeSet;

    let number = json!({
        "column": {"name": "Number"},
        "value": {"kind": {"Source": {"table": {"name": "orders"}, "name": "Batch"}}}
    });
    let profile = json!({
        "format": "kompress-profile-blueprint", "version": 5, "source_profile": "sales",
        "modules": ["connect_tables"], "module_tables": [], "reports": [],
        "profile": {"is_active": true, "table_connections": [
            {
                "name": "Open", "source": {"name": "orders"}, "follow": true,
                "conditions": [{"column": {"name": "Action"}, "values": ["open"]}],
                "groups": [{"key": "document", "main": "header", "targets": [
                    {"key": "header", "table": {"name": "invoices"}, "can_create": true, "pairs": [number]}
                ]}]
            },
            {
                "name": "Append", "source": {"name": "orders"}, "follow": true,
                "conditions": [{"column": {"name": "Action"}, "values": ["append"]}],
                "groups": [{"key": "lines", "main": "line", "targets": [
                    {"key": "existing", "table": {"name": "invoices"}, "find": [{"pairs": [number]}]},
                    {"key": "line", "table": {"name": "invoice_lines"}, "can_create": true, "pairs": [
                        {"column": {"name": "Invoice"}, "value": {"kind": {"Row": "existing"}}},
                        {"column": {"name": "Order"}, "value": {"kind": {"ThisRecord": {}}}}
                    ]}
                ]}]
            }
        ]},
        "tables": [
            {"name": "orders", "columns": [{"name": "Batch", "field_type": "text"}, {"name": "Action", "field_type": "text"}]},
            {"name": "invoices", "columns": [{"name": "Number", "field_type": "text", "unique": true}]},
            {"name": "invoice_lines", "root_table": "invoices", "lifecycle_policy": {"owner_link_column": "Invoice"},
             "columns": [{"name": "Invoice", "field_type": "link(invoices)", "required": true},
                         {"name": "Order", "field_type": "link(orders)"}]}
        ]
    });
    let f = imported(pool, profile.to_string()).await;
    let order = async |batch: &str, action: &str| {
        f.insert(YEAR, "orders", &[("Batch", text(batch)), ("Action", text(action))]).await
    };
    let first = order("A", "open").await;
    let second = order("A", "append").await;
    let third = order("A", "append").await;
    let header = f.records(table(&f, "invoices").await.0, 10).await[0].id;
    let other = f.insert(YEAR, "invoices", &[("Number", text("B"))]).await;
    let separate = order("B", "append").await;
    order("B", "append").await;
    let db = f.api.db.pool();
    for name in ["orders", "invoices"] {
        record_versions::set_policy(db, rows::SetRecordVersionPolicyRequest {
            profile_name: YEAR.into(), table_name: name.into(), manual: true, ..Default::default()
        }).await.unwrap();
    }
    for (name, id) in [("orders", first), ("orders", second), ("invoices", header), ("orders", separate)] {
        let table_id = table(&f, name).await.0;
        let expected_revision = write::revision(&mut db.acquire().await.unwrap(), table_id, id).await.unwrap().unwrap();
        let saved = record_versions::manual(db, f.actor, "accountant", rows::CreateRecordVersionRequest {
            profile_name: YEAR.into(), table_name: name.into(), id, name: "Batch".into(),
            expected_revision,
            version_review_token: record_versions::capture::review_token(db, YEAR, table_id, id, None).await.unwrap().token,
            operation_id: uuid::Uuid::new_v4().to_string(),
        }).await.unwrap();
        let graph = record_versions::open(db, "accountant", table_id, rows::GetRecordVersionRequest {
            profile_name: YEAR.into(), table_name: name.into(), id, version_id: saved.version_id,
        }).await.unwrap();
        let members = |table: &str| graph.members.iter().filter(|m| m.table_name == table)
            .map(|m| m.row_id).collect::<BTreeSet<_>>();
        if name == "orders" && id == separate {
            assert_eq!(members("orders"), BTreeSet::from([separate]));
            assert_eq!(members("invoices"), BTreeSet::from([other]));
            assert_eq!(members("invoice_lines").len(), 1);
        } else {
            assert_eq!(members("orders"), BTreeSet::from([first, second, third]));
            assert_eq!(members("invoices"), BTreeSet::from([header]));
            assert_eq!(members("invoice_lines").len(), 2);
        }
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

async fn rate_row(f: &Fixture, order: i64, rate: Decimal) -> i64 {
    let (rates, columns) = table(f, "rates").await;
    f.records(rates, 20).await.iter().find(|row| {
        row.cells[&columns["Order"]].link_id() == Some(order) && row.cells[&columns["Rate"]] == Cell::Decimal(rate)
    }).unwrap().id
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn removing_a_shared_row_does_not_create_owner_history(pool: PgPool) {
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
    let (rates, _) = table(&f, "rates").await;

    // The note still uses this rate, so it stays and its order gets no version.
    delete(&f, "goods", kept).await.unwrap();
    assert!(exists(&f, rates, used).await);
    delete(&f, "goods", gone).await.unwrap();
    assert!(!exists(&f, rates, unused).await);
    let orders = table(&f, "orders").await.0;
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM record_versions WHERE table_id = $1 AND row_id = $2")
        .bind(orders).bind(order).fetch_one(f.api.db.pool()).await.unwrap();
    assert_eq!(count, 0);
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
    for (source, firm) in [(a, new), (b, old)] {
        let references = version_edges(&f, YEAR, "review_items", source, false).await;
        assert_eq!(references.len(), 1);
        assert_eq!((references[0].table, references[0].row), (table, firm));
        assert!(version_edges(&f, YEAR, "review_firms", firm, true).await.is_empty());
    }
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
async fn locked_shared_row_refuses_a_transfer(pool: PgPool) {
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
            lock_level: RowLockLevel::Locked,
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
        "server-row-lock-record"
    );
    assert_eq!(lock_sources(&f, table, row).await, [a]);
    assert!(!review(&f, b).await.created.contains(&("firm".into(), row)));
}
