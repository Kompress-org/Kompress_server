use super::*;
use super::{
    nested::save,
    outgoing::{delete, edit},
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
    assert_eq!(
        error.message(),
        crate::i18n::text("server-row-has-lookup-references")
    );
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
