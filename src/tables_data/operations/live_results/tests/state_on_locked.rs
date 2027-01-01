use super::*;
use common::proto::kompress::table_definition::BooleanLedgerOperator;
use row_locks::LockState;

fn posts(name: &str, kind: &str, target: &str, date: &str) -> ColumnDefinition {
    ColumnDefinition {
        ledger_postings: vec![LedgerPostingDefinition {
            link_column: "line".into(),
            target_column: target.into(),
            date_column: date.into(),
            direction: LedgerPostingDirection::Add.into(),
        }],
        ..column(name, kind)
    }
}

async fn tables(f: &Fixture) {
    f.define("goods", vec![column("name", "text"), money("price")])
        .await;
    f.define(
        "orders",
        vec![column("number", "text"), column("customer", "text")],
    )
    .await;
    f.define(
        "lines",
        vec![
            column("order", "link(orders)"),
            column("goods", "link(goods)"),
            linked_value("price", "goods", "price"),
            column("quantity", "int"),
            money("amount"),
            column("state", "enum_ledger(e, os, k, fs!)"),
            column("label", "text"),
            ColumnDefinition {
                quantity_ledger: true,
                ..column("shipped", "int")
            },
            ColumnDefinition {
                boolean_ledger: BooleanLedgerOperator::Any.into(),
                ..column("paid", "boolean")
            },
        ],
    )
    .await;
    f.own("lines", "order").await;
    f.formula(
        "lines",
        "amount",
        r#"(money-mul (steel_get_column "price") (steel_get_column "quantity"))"#,
    )
    .await;
    f.define(
        "invoicing",
        vec![
            column("line", "link(lines)"),
            ColumnDefinition {
                required: true,
                ..column("issued", "date")
            },
            posts("letter", "text", "state", "issued"),
            posts("shipped", "int", "shipped", ""),
            posts("paid", "boolean", "paid", ""),
        ],
    )
    .await;
}

async fn order(f: &Fixture) -> [i64; 3] {
    let goods = f
        .insert("goods", vec![("name", text("Chair")), ("price", eur("10"))])
        .await;
    let order = f
        .insert(
            "orders",
            vec![("number", text("A")), ("customer", text("Anna"))],
        )
        .await;
    let line = f
        .insert(
            "lines",
            vec![
                ("order", link(order)),
                ("goods", link(goods)),
                ("quantity", int(2)),
            ],
        )
        .await;
    [goods, order, line]
}

async fn invoice(f: &Fixture, line: i64) -> i64 {
    f.insert(
        "invoicing",
        vec![
            ("line", link(line)),
            ("issued", posting::date()),
            ("letter", text("k")),
        ],
    )
    .await
}

async fn order_lock_and_held_lookups(
    f: &Fixture,
    order: i64,
    line: i64,
) -> (serde_json::Value, serde_json::Value) {
    let (schema, orders) = f.ids("orders").await;
    let source = table_source::load(f.pool.pool(), orders).await.unwrap();
    let query = format!(
        "SELECT o.freeze_state, to_jsonb(l), h.lookup_values FROM {} o
         JOIN table_row_locks l ON l.schema_id = $1 AND l.table_definition_id = $2 AND l.row_id = o.id
         JOIN table_row_lookup_suspensions h ON h.schema_id = $1 AND h.table_definition_id = $4 AND h.row_id = $5
         WHERE o.id = $3",
        source.physical_relation(),
    );
    let (state, lock, held): (String, _, _) = sqlx::query_as(sqlx::AssertSqlSafe(query))
        .bind(schema)
        .bind(orders)
        .bind(order)
        .bind(f.ids("lines").await.1)
        .bind(line)
        .fetch_one(f.pool.pool())
        .await
        .unwrap();
    assert_eq!(LockState::parse(&state).unwrap(), LockState::Locked);
    (lock, held)
}

fn refused(error: Status, key: &str) {
    assert_eq!(error.code(), Code::FailedPrecondition, "{error}");
    assert_eq!(
        error.metadata().get("kompress-message-key").unwrap(),
        key,
        "{error}"
    );
}

#[sqlx::test(migrations = false)]
async fn sending_an_invoice_keeps_the_locked_order_price(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    tables(&f).await;
    let [goods, order, line] = order(&f).await;
    let invoice = invoice(&f, line).await;
    assert_eq!(f.read("lines", line, "state").await, "k");
    let actor = history::editor(&f).await;
    let locked = row_lifecycle::lock_record_manually(
        &f.pool,
        PROFILE,
        "orders",
        order,
        f.revision("orders", order).await,
        Some(actor),
        "",
    )
    .await
    .unwrap();
    let held = order_lock_and_held_lookups(&f, order, line).await;
    let owner = f.history("orders", order).await;
    let child = f.history("lines", line).await;

    f.update("goods", goods, vec![("price", eur("12"))]).await;
    f.update("invoicing", invoice, vec![("letter", text("fs"))])
        .await;
    assert_eq!(f.read("lines", line, "state").await, "fs");
    assert_eq!(f.read("lines", line, "price").await, "10.00");
    assert_eq!(f.read("lines", line, "amount").await, "20.00");
    assert_eq!(order_lock_and_held_lookups(&f, order, line).await, held);
    assert_eq!(f.history("orders", order).await, owner);
    assert_eq!(f.history("lines", line).await, child);

    let error = f
        .try_update("invoicing", invoice, vec![("letter", text("k"))])
        .await
        .unwrap_err();
    refused(error, "server-enum-ledger-final");
    assert_eq!(f.read("invoicing", invoice, "letter").await, "fs");
    assert_eq!(f.read("lines", line, "state").await, "fs");

    let unlock = |apply, token| {
        row_lifecycle::unlock(
            &f.pool,
            PROFILE,
            "orders",
            order,
            locked.row_revision,
            Some(actor),
            "",
            None,
            token,
            apply,
        )
    };
    assert_review(&unlock(true, "").await.unwrap_err());
    let (_, preview) = unlock(false, "").await.unwrap();
    assert_eq!(preview.records.len(), 1);
    let row = &preview.records[0];
    assert_eq!((row.table_name.as_str(), row.id), ("lines", line));
    assert_eq!(row.changes.len(), 2);
    for (column, before, after) in [("price", "10.00", "12.00"), ("amount", "20.00", "24.00")] {
        let change = row.changes.iter().find(|c| c.column == column).unwrap();
        for (value, amount) in [(&change.before, before), (&change.after, after)] {
            assert_eq!(
                value.as_ref().unwrap().kind,
                Some(Kind::Money(Money {
                    amount: amount.into(),
                    currency: "EUR".into(),
                }))
            );
        }
    }
    let (opened, _) = unlock(true, &preview.preview_token).await.unwrap();
    assert_eq!(opened.lock_state, LockState::Unlocked);
    assert_eq!(f.read("lines", line, "price").await, "12.00");
    assert_eq!(f.read("lines", line, "amount").await, "24.00");
    assert_eq!(f.read("lines", line, "state").await, "fs");
}

#[sqlx::test(migrations = false)]
async fn a_locked_line_follows_its_first_invoice_and_its_removal(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    tables(&f).await;
    let [_, _, line] = order(&f).await;
    f.lock("lines", line, RowLockLevel::Locked, vec![]).await;
    assert_eq!(f.read("lines", line, "state").await, "e");
    let first = invoice(&f, line).await;
    assert_eq!(f.read("lines", line, "state").await, "k");
    f.delete("invoicing", first).await;
    assert_eq!(f.read("lines", line, "state").await, "e");
    f.unlock("lines", line).await;

    let second = invoice(&f, line).await;
    f.lock("lines", line, RowLockLevel::Sealed, vec![]).await;
    let revision = f.revision("invoicing", second).await;
    let error = f
        .try_update("invoicing", second, vec![("letter", text("fs"))])
        .await
        .unwrap_err();
    refused(error, "server-record-closed");
    assert_eq!(f.revision("invoicing", second).await, revision);
    assert_eq!(f.read("invoicing", second, "letter").await, "k");
    assert_eq!(f.read("lines", line, "state").await, "k");
}

#[sqlx::test(migrations = false)]
async fn only_the_letter_can_change_and_stricter_locks_refuse_it(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    tables(&f).await;
    let [_, order, line] = order(&f).await;
    let invoice = invoice(&f, line).await;
    let data = async |table: &str, id| {
        get_table_data(
            &f.pool,
            GetTableDataRequest {
                profile_name: PROFILE.into(),
                table_name: table.into(),
                id,
            },
        )
        .await
        .unwrap()
        .data
    };
    let original = data("invoicing", invoice).await;
    assert_eq!(original["letter"], "k");
    let unchanged = async |error: Status, key: &str| {
        refused(error, key);
        assert_eq!(data("invoicing", invoice).await, original);
        let row = data("lines", line).await;
        assert_eq!(row["state"], "k");
        assert_eq!(row["quantity"], "2");
        assert_eq!(row["amount"], "20.00");
        assert_eq!(row["shipped"], "0");
        assert_eq!(row["paid"], "false");
    };

    for (table, id, key) in [
        ("lines", line, "server-row-lock-record"),
        ("orders", order, "server-owner-locked"),
    ] {
        f.lock(table, id, RowLockLevel::Locked, vec![]).await;
        let edit = f
            .try_update("lines", line, vec![("quantity", int(3))])
            .await;
        unchanged(edit.unwrap_err(), key).await;
        let delete = delete_table_data(
            &f.pool,
            DeleteTableDataRequest {
                profile_name: PROFILE.into(),
                table_name: "lines".into(),
                record_id: line,
                expected_revision: f.revision("lines", line).await,
            },
            &f.indexer,
            None,
        )
        .await;
        unchanged(delete.unwrap_err(), key).await;
        for change in [("shipped", int(1)), ("paid", cell(Kind::Boolean(true)))] {
            let post = f.try_update("invoicing", invoice, vec![change]).await;
            unchanged(post.unwrap_err(), key).await;
        }
        f.unlock(table, id).await;
    }

    let send = || f.try_update("invoicing", invoice, vec![("letter", text("fs"))]);
    let state = f.physical("lines", "state").await;
    f.lock("lines", line, RowLockLevel::Columns, vec![state])
        .await;
    unchanged(send().await.unwrap_err(), "server-row-lock-column").await;
    f.unlock("lines", line).await;

    for (table, id, key) in [
        ("lines", line, "server-lifecycle-already-retired"),
        ("orders", order, "server-owner-retired"),
    ] {
        let retired = row_lifecycle::retire_record(
            &f.pool,
            PROFILE,
            table,
            id,
            f.revision(table, id).await,
            None,
            "",
            &f.indexer,
        )
        .await
        .unwrap();
        assert!(retired.retired_at.is_some());
        assert_eq!(retired.lock_state, LockState::Locked);
        unchanged(send().await.unwrap_err(), key).await;
        row_lifecycle::restore_record(
            &f.pool,
            PROFILE,
            table,
            id,
            retired.row_revision,
            None,
            "",
            &f.indexer,
        )
        .await
        .unwrap();
    }

    f.lock("orders", order, RowLockLevel::Sealed, vec![]).await;
    unchanged(send().await.unwrap_err(), "server-owner-sealed").await;
}

#[sqlx::test(migrations = false)]
async fn only_the_locked_reader_waits_for_unlock(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    tables(&f).await;
    f.formula("lines", "label", r#"(steel_get_column "state")"#)
        .await;
    f.define(
        "report",
        vec![column("line", "link(lines)"), column("label", "text")],
    )
    .await;
    f.formula("report", "label", r#"(steel_get_column "line" "state")"#)
        .await;
    let [_, _, line] = order(&f).await;
    let invoice = invoice(&f, line).await;
    let report = f.insert("report", vec![("line", link(line))]).await;
    assert_eq!(f.read("lines", line, "label").await, "k");
    assert_eq!(f.read("report", report, "label").await, "k");

    f.lock("lines", line, RowLockLevel::Locked, vec![]).await;
    f.update("invoicing", invoice, vec![("letter", text("fs"))])
        .await;
    assert_eq!(f.read("lines", line, "state").await, "fs");
    assert_eq!(f.read("lines", line, "label").await, "k");
    assert_eq!(f.read("report", report, "label").await, "fs");

    f.unlock("lines", line).await;
    assert_eq!(f.read("lines", line, "label").await, "fs");
    assert_eq!(f.read("report", report, "label").await, "fs");
}
