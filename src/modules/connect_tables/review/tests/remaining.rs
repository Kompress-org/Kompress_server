use super::{
    nested::save,
    outgoing::{delete, edit},
    shared::{imported, table},
    *,
};
use common::proto::kompress::tables_data::TableDataImportRow;
use rust_decimal::Decimal;

const PROFILE: &str = include_str!("remaining.json");

fn quantity(n: i64) -> Cell {
    Cell::Decimal(Decimal::from(n))
}

async fn card(f: &Fixture, stock: i64) -> i64 {
    let id = f.insert(YEAR, "cards", &[("Name", text("Item"))]).await;
    f.insert(
        YEAR,
        "receipts",
        &[("Card", link(id)), ("Received", quantity(stock))],
    )
    .await;
    id
}

async fn order(f: &Fixture) -> i64 {
    f.insert(YEAR, "orders", &[("State", text("open"))]).await
}

async fn reserve(f: &Fixture, owner: i64, item: i64, n: i64) -> i64 {
    f.insert(
        YEAR,
        "goods",
        &[
            ("Order", link(owner)),
            ("Card", link(item)),
            ("Ordered", quantity(n)),
        ],
    )
    .await
}

async fn issue(f: &Fixture, owner: i64, item: i64, n: i64) -> Result<i64> {
    f.try_insert(
        YEAR,
        "issues",
        &[
            ("Customer order", link(owner)),
            ("From card", link(item)),
            ("Issued", quantity(n)),
        ],
    )
    .await
}

async fn balances(f: &Fixture, card: i64, expected: [i64; 3]) {
    assert_eq!(stock(f, card).await, expected.map(quantity));
}

async fn stock(f: &Fixture, card: i64) -> [Cell; 3] {
    let (id, fields) = table(f, "cards").await;
    let rows = f.records(id, 20).await;
    let row = rows.iter().find(|row| row.id == card).unwrap();
    ["Stock", "Held", "Free"].map(|field| row.cells[&fields[field]].clone())
}

async fn holds(f: &Fixture, expected: &[(i64, i64)]) {
    let (id, fields) = table(f, "holds").await;
    let rows = f.records(id, 20).await;
    assert_eq!(rows.len(), expected.len());
    for &(source, n) in expected {
        assert!(
            rows.iter().any(|row| {
                row.cells[&fields["Line"]].link_id() == Some(source)
                    && row.cells[&fields["Quantity"]] == quantity(n)
            }),
            "{rows:?}"
        );
    }
}

fn no_match(error: Status) {
    assert_eq!(
        error.metadata().get("kompress-message-key").unwrap(),
        "server-connect-remaining-match"
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn linked_issue_requires_the_same_order_and_card_even_with_free_stock(pool: PgPool) {
    let f = imported(pool, PROFILE.into()).await;
    let a = order(&f).await;
    let b = order(&f).await;
    let last = card(&f, 1).await;
    let other = card(&f, 7).await;
    let line = reserve(&f, a, last, 1).await;
    let second = reserve(&f, b, other, 2).await;
    balances(&f, last, [1, 1, 0]).await;
    no_match(issue(&f, b, last, 1).await.unwrap_err());
    no_match(issue(&f, a, other, 1).await.unwrap_err());
    assert!(issue(&f, a, last, 0).await.is_err());
    assert!(issue(&f, a, last, -1).await.is_err());
    assert!(
        f.try_insert(
            YEAR,
            "issues",
            &[("From card", link(last)), ("Issued", quantity(1))]
        )
        .await
        .is_err()
    );
    let free = f
        .insert(
            YEAR,
            "issues",
            &[("From card", link(other)), ("Issued", quantity(1))],
        )
        .await;
    no_match(
        edit(
            &f,
            "issues",
            free,
            &[("Customer order", link(a).to_proto().into())],
        )
        .await
        .unwrap_err(),
    );
    balances(&f, other, [6, 2, 4]).await;
    let issued = issue(&f, a, last, 1).await.unwrap();
    balances(&f, last, [0, 0, 0]).await;
    holds(&f, &[(line, 0), (second, 2)]).await;
    no_match(
        edit(
            &f,
            "issues",
            issued,
            &[("Customer order", link(b).to_proto().into())],
        )
        .await
        .unwrap_err(),
    );
    assert!(
        edit(
            &f,
            "goods",
            line,
            &[("Card", link(other).to_proto().into())]
        )
        .await
        .is_err()
    );
    assert!(delete(&f, "goods", line).await.is_err());
    edit(
        &f,
        "issues",
        issued,
        &[
            ("Customer order", link(b).to_proto().into()),
            ("From card", link(other).to_proto().into()),
        ],
    )
    .await
    .unwrap();
    balances(&f, last, [1, 1, 0]).await;
    balances(&f, other, [5, 1, 4]).await;
    holds(&f, &[(line, 1), (second, 1)]).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn partial_issues_reconcile_siblings_edits_deletes_and_cancellation(pool: PgPool) {
    let f = imported(pool, PROFILE.into()).await;
    let a = order(&f).await;
    let b = order(&f).await;
    let item = card(&f, 10).await;
    let first = reserve(&f, a, item, 2).await;
    let other = reserve(&f, b, item, 2).await;
    let second = reserve(&f, a, item, 4).await;
    let issued = issue(&f, a, item, 4).await.unwrap();
    edit(
        &f,
        "orders",
        a,
        &[("State", text("delivering").to_proto().into())],
    )
    .await
    .unwrap();
    holds(&f, &[(first, 0), (second, 2), (other, 2)]).await;
    balances(&f, item, [6, 4, 2]).await;
    // Exceeding A's remainder may use free units, but never B's reservation.
    assert!(issue(&f, a, item, 5).await.is_err());
    balances(&f, item, [6, 4, 2]).await;
    let extra = issue(&f, a, item, 3).await.unwrap();
    balances(&f, item, [3, 2, 1]).await;
    no_match(issue(&f, a, item, 1).await.unwrap_err());
    no_match(
        edit(
            &f,
            "issues",
            extra,
            &[("Issued", quantity(4).to_proto().into())],
        )
        .await
        .unwrap_err(),
    );
    delete(&f, "issues", extra).await.unwrap();
    balances(&f, item, [6, 4, 2]).await;
    edit(
        &f,
        "issues",
        issued,
        &[("Issued", quantity(1).to_proto().into())],
    )
    .await
    .unwrap();
    holds(&f, &[(first, 1), (second, 4), (other, 2)]).await;
    edit(
        &f,
        "goods",
        first,
        &[("Ordered", quantity(3).to_proto().into())],
    )
    .await
    .unwrap();
    balances(&f, item, [9, 8, 1]).await;
    edit(
        &f,
        "orders",
        a,
        &[("State", text("cancelled").to_proto().into())],
    )
    .await
    .unwrap();
    holds(&f, &[(other, 2)]).await;
    balances(&f, item, [9, 2, 7]).await;
    no_match(issue(&f, a, item, 1).await.unwrap_err());
    delete(&f, "issues", issued).await.unwrap();
    balances(&f, item, [10, 2, 8]).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn invoice_sealing_keeps_only_positive_unissued_goods_reserved(pool: PgPool) {
    use crate::capabilities::contracts::RecordEvent;
    use tables_data::operations::row_batch::TransactionScope;

    // Use the invoice fixture's state ledger and delivery posting with our goods lines.
    let mut profile: serde_json::Value = serde_json::from_str(PROFILE).unwrap();
    let invoice: serde_json::Value = serde_json::from_str(include_str!("issue.json")).unwrap();
    let tables = profile["tables"].as_array_mut().unwrap();
    tables.retain(|t| t["name"] != "orders");
    tables.extend(
        invoice["tables"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|t| t["name"] != "goods")
            .cloned(),
    );
    let rules = profile["profile"]["table_connections"]
        .as_array_mut()
        .unwrap();
    rules[0]["conditions"][0]["values"] = serde_json::json!(["k", "fs"]);
    rules.push(invoice["profile"]["table_connections"][0].clone());
    let f = imported(pool, profile.to_string()).await;
    let a = f.insert(YEAR, "orders", &[("Number", text("A"))]).await;
    let item = card(&f, 5).await;
    let credit = reserve(&f, a, item, -1).await;
    let first = reserve(&f, a, item, 2).await;
    let zero = reserve(&f, a, item, 0).await;
    let blank = f
        .insert(YEAR, "goods", &[("Order", link(a)), ("Card", link(item))])
        .await;
    let second = reserve(&f, a, item, 3).await;
    f.insert(
        YEAR,
        "decisions",
        &[
            ("Order", link(a)),
            ("Value", text("k")),
            ("Day", Cell::Temporal("2026-01-03".into())),
        ],
    )
    .await;
    balances(&f, item, [5, 5, 0]).await;
    issue(&f, a, item, 4).await.unwrap();
    holds(
        &f,
        &[(credit, 0), (first, 0), (zero, 0), (blank, 0), (second, 1)],
    )
    .await;

    let (outbox, _) = table(&f, "outbox").await;
    let draft = f.records(outbox, 1).await.pop().unwrap();
    let mut tx = f.api.db.begin().await.unwrap();
    record_event(
        &mut TransactionScope::Borrowed(&mut tx),
        outbox,
        draft.id,
        &mut RecordEvent::Sealed {
            pool: f.api.db.pool(),
            at: jiff::Timestamp::now(),
            by: SealedBy::Delivery,
            actor: None,
            workspace: &mut None,
        },
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let (orders, fields) = table(&f, "orders").await;
    assert_eq!(f.records(orders, 1).await[0].cells[&fields["State"]], text("fs"));
    balances(&f, item, [1, 1, 0]).await;
    issue(&f, a, item, 1).await.unwrap();
    balances(&f, item, [0, 0, 0]).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn fractional_issues_after_sealing_preserve_the_order_and_exact_remainder(pool: PgPool) {
    let f = imported(pool, PROFILE.into()).await;
    let a = order(&f).await;
    let item = card(&f, 2).await;
    for q in [dec!(0.125), dec!(1.30)] {
        f.insert(
            YEAR,
            "goods",
            &[
                ("Order", link(a)),
                ("Card", link(item)),
                ("Ordered", Cell::Decimal(q)),
            ],
        )
        .await;
    }
    let (orders, _) = table(&f, "orders").await;
    let mut tx = f.api.db.begin().await.unwrap();
    tables_data::operations::row_lifecycle::seal_after_posting(
        &mut tx,
        orders,
        a,
        "connect_tables",
        "sealed:order".into(),
        f.actor,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let revision = async || {
        write::revision(&mut f.api.db.acquire().await.unwrap(), orders, a)
            .await
            .unwrap()
    };
    let before = revision().await;
    for q in [dec!(0.10), dec!(0.025), dec!(0.0333)] {
        f.insert(
            YEAR,
            "issues",
            &[
                ("Customer order", link(a)),
                ("From card", link(item)),
                ("Issued", Cell::Decimal(q)),
            ],
        )
        .await;
    }
    assert_eq!(
        stock(&f, item).await,
        [dec!(1.8417), dec!(1.2667), dec!(0.575)].map(Cell::Decimal)
    );
    assert_eq!(revision().await, before);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn concurrent_issues_cannot_claim_the_same_remaining_quantity(pool: PgPool) {
    let f = imported(pool, PROFILE.into()).await;
    let a = order(&f).await;
    let item = card(&f, 10).await;
    reserve(&f, a, item, 1).await;
    let (first, second) = tokio::join!(issue(&f, a, item, 1), issue(&f, a, item, 1));
    assert_ne!(first.is_ok(), second.is_ok());
    no_match(first.err().or(second.err()).unwrap());
    balances(&f, item, [9, 0, 9]).await;
}

async fn stage(f: &Fixture, name: &str, values: Vec<Vec<(&str, Cell)>>) -> Result<()> {
    use crate::tables_data::import;
    let pool = f.api.db.pool();
    let (id, _) = table(f, name).await;
    let revision =
        sqlx::query_scalar("SELECT import_revision FROM table_definitions WHERE id = $1")
            .bind(id)
            .fetch_one(pool)
            .await
            .unwrap();
    let import = import::begin(pool, f.actor, YEAR).await?;
    let rows = values
        .into_iter()
        .map(|cells| TableDataImportRow {
            data: common::cell_input::value_writes(
                cells
                    .into_iter()
                    .map(|(key, value)| (key.into(), value.to_proto())),
            ),
            ..Default::default()
        })
        .collect();
    import::stage(pool, import, f.actor, name, revision, rows).await?;
    import::commit(
        pool,
        import,
        f.actor,
        &[name.into()],
        &Default::default(),
        &f.api.indexer,
        "UTC",
        None,
    )
    .await?;
    Ok(())
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn staged_import_settles_reservations_and_rolls_back_invalid_issues(pool: PgPool) {
    let f = imported(pool, PROFILE.into()).await;
    let a = order(&f).await;
    let b = order(&f).await;
    let item = card(&f, 5).await;
    stage(
        &f,
        "goods",
        vec![vec![
            ("Order", link(a)),
            ("Card", link(item)),
            ("Ordered", quantity(3)),
        ]],
    )
    .await
    .unwrap();
    balances(&f, item, [5, 3, 2]).await;
    let row = |owner, n| {
        vec![
            ("Customer order", link(owner)),
            ("From card", link(item)),
            ("Issued", quantity(n)),
        ]
    };
    no_match(
        stage(&f, "issues", vec![row(a, 1), row(b, 1)])
            .await
            .unwrap_err(),
    );
    no_match(
        stage(&f, "issues", vec![row(a, 3), row(a, 1)])
            .await
            .unwrap_err(),
    );
    balances(&f, item, [5, 3, 2]).await;
    stage(&f, "issues", vec![row(a, 1), row(a, 2)])
        .await
        .unwrap();
    balances(&f, item, [2, 0, 2]).await;
}

async fn before_setup(pool: PgPool) -> (Fixture, api::Connection) {
    let mut profile: serde_json::Value = serde_json::from_str(PROFILE).unwrap();
    let mut def: api::Connection =
        serde_json::from_value(profile["profile"]["table_connections"][0].take()).unwrap();
    profile["profile"]["table_connections"] = serde_json::json!([]);
    def.profile = YEAR.into();
    (imported(pool, profile.to_string()).await, def)
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn remaining_requires_a_real_hold_and_compatible_links(pool: PgPool) {
    let (f, def) = before_setup(pool).await;
    let a = order(&f).await;
    let item = card(&f, 5).await;
    let line = reserve(&f, a, item, 3).await;
    let mut invalid = def.clone();
    let value = invalid.groups[0].targets[0].pairs[2]
        .value
        .as_mut()
        .unwrap();
    let Some(api::value::Kind::Remaining(rule)) = &mut value.kind else {
        panic!()
    };
    std::mem::swap(&mut rule.owner, &mut rule.item);
    assert!(save(&f, invalid).await.is_err());
    save(&f, def).await.unwrap();
    no_match(issue(&f, a, item, 1).await.unwrap_err());
    let forged = vec![
        ("Line", link(line)),
        ("Card", link(item)),
        ("Quantity", quantity(2)),
    ];
    assert!(f.try_insert(YEAR, "holds", &forged).await.is_err());
    assert!(stage(&f, "holds", vec![forged]).await.is_err());
    balances(&f, item, [5, 0, 5]).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn incomplete_issues_can_be_repaired_unlinked_or_deleted(pool: PgPool) {
    let (f, def) = before_setup(pool).await;
    let a = order(&f).await;
    let item = card(&f, 2).await;
    let missing_card = [("Customer order", link(a)), ("Issued", quantity(1))];
    let repair = f.insert(YEAR, "issues", &missing_card).await;
    let unlink = f.insert(YEAR, "issues", &missing_card).await;
    let remove = f.insert(YEAR, "issues", &missing_card).await;
    save(&f, def).await.unwrap();
    let line = reserve(&f, a, item, 2).await;

    no_match(f.try_insert(YEAR, "issues", &missing_card).await.unwrap_err());
    edit(&f, "issues", repair, &[("From card", link(item).to_proto().into())])
        .await
        .unwrap();
    no_match(
        edit(&f, "issues", repair, &[("From card", Cell::Empty.to_proto().into())])
            .await
            .unwrap_err(),
    );
    edit(&f, "issues", unlink, &[("Customer order", Cell::Empty.to_proto().into())])
        .await
        .unwrap();
    delete(&f, "issues", remove).await.unwrap();
    holds(&f, &[(line, 1)]).await;
    balances(&f, item, [1, 1, 0]).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn changing_a_follow_in_place_keeps_holds_and_counts_earlier_deliveries_once(pool: PgPool) {
    let (f, mut def) = before_setup(pool).await;
    let mut old = def.clone();
    old.conditions[0].values = vec!["open".into()];
    old.groups[0].targets[0].pairs[2].value.as_mut().unwrap().kind =
        Some(api::value::Kind::Source(api::Column {
            table: old.source.clone(),
            name: "Ordered".into(),
            ..Default::default()
        }));
    def.revision = save(&f, old).await.unwrap().revision;
    let item = card(&f, 4).await;
    let a = order(&f).await;
    let b = f.insert(YEAR, "orders", &[("State", text("delivering"))]).await;
    let waiting = reserve(&f, a, item, 2).await;
    let shipped = reserve(&f, b, item, 2).await;
    let movement = f
        .insert(
            YEAR,
            "issues",
            &[("From card", link(item)), ("Issued", quantity(2))],
        )
        .await;
    holds(&f, &[(waiting, 2)]).await;
    balances(&f, item, [2, 2, 0]).await;

    // Link the earlier shipment while the old rule is still in effect.
    edit(&f, "issues", movement, &[("Customer order", link(b).to_proto().into())])
        .await
        .unwrap();
    save(&f, def).await.unwrap();
    edit(&f, "goods", shipped, &[("Ordered", quantity(2).to_proto().into())])
        .await
        .unwrap();
    holds(&f, &[(waiting, 2), (shipped, 0)]).await;
    no_match(issue(&f, b, item, 1).await.unwrap_err());
    issue(&f, a, item, 2).await.unwrap();
    balances(&f, item, [0, 0, 0]).await;
}
