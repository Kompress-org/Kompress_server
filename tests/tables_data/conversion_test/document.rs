//! A record and the rows it owns are one document. They are calculated
//! together, stored together, and a lock on either side stops the whole save.

use super::inherited::owned_columns;
use super::scripts::{formula, read, total};
use super::*;
use common::proto::kompress::tables_data::{GetTableDataResponse, LookupRestoreRequest};
use common::proto::kompress::table_definition::{
    LedgerPostingDefinition, LedgerPostingDirection, LinkMode, LinkedValueDefinition,
};

fn money(name: &str) -> ColumnDefinition {
    ColumnDefinition { name: name.into(), ..total() }
}

fn eur(amount: &str) -> CellValue {
    money_cell(amount, "EUR")
}

async fn own(f: &Fixture, table: &str, link: Option<&str>) -> Result<(), tonic::Status> {
    use server::table_definition::lifecycle_policy::{TableLifecyclePolicy, set_table_lifecycle_policy};

    let expected = sqlx::query_scalar(
        "SELECT t.row_revision FROM table_definitions t JOIN schemas s ON s.id = t.schema_id
         WHERE s.name = $1 AND t.table_name = $2",
    )
    .bind(&f.profile)
    .bind(table)
    .fetch_one(&f.pool)
    .await
    .unwrap();
    let policy = TableLifecyclePolicy { owner_link_column: link.map(Into::into), ..Default::default() };
    set_table_lifecycle_policy(&f.pool, &f.profile, table, policy, expected).await.map(drop)
}

/// The stored cell, not what a live read would calculate for it.
async fn stored(f: &Fixture, table: &str, id: i64, name: &str) -> Option<String> {
    let names = load_display_to_physical_map(&f.pool, &f.profile, table).await;
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"SELECT trim_scale("{}")::TEXT FROM "{}"."{table}" WHERE id = $1"#,
        names[name], f.profile,
    )))
    .bind(id)
    .fetch_one(&f.pool)
    .await
    .unwrap()
}

#[tokio::test]
#[serial_test::serial(db)]
async fn a_header_field_updates_its_lines_the_total_and_the_ledger_once() {
    let f = Fixture::new().await;
    f.create(
        "accounts",
        vec![column("Label", "text"), ColumnDefinition { quantity_ledger: true, ..money("Balance") }],
    )
    .await
    .unwrap();
    let mut posted = money("Total");
    posted.ledger_postings.push(LedgerPostingDefinition {
        link_column: "Account".into(),
        target_column: "Balance".into(),
        date_column: String::new(),
        direction: LedgerPostingDirection::Add.into(),
    });
    f.create(
        "invoices",
        vec![column("Account", "link(accounts)"), money("Freight"), money("Fee"), column("Note", "text"), posted],
    )
    .await
    .unwrap();
    let shown = |name: &str, source: &str| ColumnDefinition {
        name: name.into(),
        linked_value: Some(LinkedValueDefinition {
            link_column: "Invoice".into(),
            source_column: source.into(),
            mode: LinkMode::Lookup.into(),
            overridable: false,
        }),
        ..Default::default()
    };
    let fields = vec![money("Net"), shown("Shown fee", "Fee"), shown("Shown note", "Note"), money("Total")];
    owned_columns(&f, "items", "invoices", fields).await.unwrap();
    formula(
        &f,
        "items",
        "Total",
        r#"(money-add (steel_get_column "Net")
            (money-add (steel_get_column "Invoice" "Freight") (steel_get_column "Shown fee")))"#,
    )
    .await;
    formula(&f, "invoices", "Total", r#"(steel_related_aggregate "sum" "items" "Total" "items")"#).await;

    let (account, _) = f.post("accounts", vec![("Label", text("Income"))]).await.unwrap();
    let (invoice, _) = f
        .post("invoices", vec![("Account", link(account)), ("Freight", eur("5.00")), ("Fee", eur("1.00"))])
        .await
        .unwrap();
    let mut items = Vec::new();
    for net in ["10.00", "20.00"] {
        items.push(f.post("items", vec![("Invoice", link(invoice)), ("Net", eur(net))]).await.unwrap().0);
    }
    assert_eq!(stored(&f, "invoices", invoice, "Total").await.as_deref(), Some("42"));
    assert_eq!(read(&f, "accounts", account).await.data["Balance"], "42.00");

    let revision = |row: &GetTableDataResponse| row.data["row_revision"].parse::<i64>().unwrap();
    let before = read(&f, "items", items[0]).await;
    let header = revision(&read(&f, "invoices", invoice).await);
    let saved = f
        .service
        .put_table_data(authorized(
            f.actor,
            PutTableDataRequest {
                profile_name: f.profile.clone(),
                table_name: "invoices".into(),
                id: invoice,
                expected_revision: header,
                data: f.row("invoices", vec![("Freight", eur("7.00")), ("Fee", eur("2.00"))]).data,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    for (item, expected) in items.iter().zip(["19", "29"]) {
        assert_eq!(stored(&f, "items", *item, "Total").await.as_deref(), Some(expected));
        let affected = saved.affected_records.iter().filter(|row| row.table_name == "items" && row.id == *item);
        assert_eq!(affected.count(), 1);
    }
    assert_eq!(stored(&f, "invoices", invoice, "Total").await.as_deref(), Some("48"));
    assert_eq!(read(&f, "accounts", account).await.data["Balance"], "48.00");
    assert_eq!(revision(&read(&f, "items", items[0]).await), revision(&before) + 1);

    // A field the lines only show does not write them.
    let header = revision(&read(&f, "invoices", invoice).await);
    let header = f.put("invoices", invoice, header, vec![("Note", text("Paid by card"))]).await.unwrap();
    let line = read(&f, "items", items[0]).await;
    assert_eq!(revision(&line), revision(&before) + 1);

    // One locked line keeps every amount of the document as it was.
    server::tables_data::freeze_row(
        &f.pool,
        &f.profile,
        "items",
        items[1],
        revision(&read(&f, "items", items[1]).await),
        Some(f.actor),
        "Checked",
    )
    .await
    .unwrap();
    for name in ["Freight", "Fee"] {
        let refused = f.put("invoices", invoice, header, vec![(name, eur("9.00"))]).await.unwrap_err();
        assert_eq!(message_key(&refused), "server-calculation-owned-held", "{refused:?}");
        assert!(refused.message().contains(&format!("#{}", items[1])), "{refused:?}");
    }
    let header = f.put("invoices", invoice, header, vec![("Note", text("Paid twice"))]).await.unwrap();
    assert_eq!(stored(&f, "invoices", invoice, "Freight").await.as_deref(), Some("7"));
    assert_eq!(stored(&f, "items", items[0], "Total").await.as_deref(), Some("19"));
    assert_eq!(read(&f, "accounts", account).await.data["Balance"], "48.00");

    // An unlocked line follows again once its linked values are restored.
    let line = revision(&read(&f, "items", items[1]).await);
    server::tables_data::unfreeze_row(&f.pool, &f.profile, "items", items[1], line, Some(f.actor), "Reopen")
        .await
        .unwrap();
    let freight = || vec![("Freight", eur("9.00"))];
    let refused = f.put("invoices", invoice, header, freight()).await.unwrap_err();
    assert_eq!(message_key(&refused), "server-calculation-owned-held", "{refused:?}");
    let mut restore = LookupRestoreRequest {
        profile_name: f.profile.clone(),
        table_name: "items".into(),
        ids: vec![items[1]],
        preview_token: String::new(),
    };
    let preview = f.service.preview_lookup_restore(authorized(f.actor, restore.clone())).await.unwrap();
    restore.preview_token = preview.into_inner().preview_token;
    f.service.restore_lookups(authorized(f.actor, restore)).await.unwrap();
    f.put("invoices", invoice, header, freight()).await.unwrap();
    assert_eq!(stored(&f, "items", items[1], "Total").await.as_deref(), Some("31"));
    assert_eq!(read(&f, "accounts", account).await.data["Balance"], "52.00");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn a_formula_reads_its_owner_but_never_a_value_that_could_go_stale() {
    let f = Fixture::new().await;
    f.create("invoices", vec![money("Freight"), money("Paid")]).await.unwrap();
    f.create("payments", vec![column("Invoice", "link(invoices)"), money("Amount")]).await.unwrap();
    formula(&f, "invoices", "Paid", r#"(steel_related_aggregate "sum" "payments" "Amount" "payments")"#).await;
    f.create("items", vec![column("Invoice", "link(invoices)"), money("Total")]).await.unwrap();

    let table = sqlx::query_scalar::<_, i64>(
        "SELECT t.id FROM active_table_definitions t JOIN schemas s ON s.id = t.schema_id
         WHERE s.name = $1 AND t.table_name = 'items'",
    )
    .bind(&f.profile)
    .fetch_one(&f.pool)
    .await
    .unwrap();
    let total_from = async |field: &str| {
        let request = common::proto::kompress::table_script::PostTableScriptRequest {
            table_definition_id: table,
            target_column: "Total".into(),
            script: format!(r#"(steel_get_column "Invoice" "{field}")"#),
            ..Default::default()
        };
        server::table_script::post_table_script(&f.pool, request).await
    };
    let refused = total_from("Freight").await.unwrap_err();
    assert_eq!(message_key(&refused), "server-input-requires-copied", "{refused:?}");

    own(&f, "items", Some("Invoice")).await.unwrap();
    total_from("Freight").await.unwrap();
    let refused = own(&f, "items", None).await.unwrap_err();
    assert_eq!(message_key(&refused), "server-calculation-live-input", "{refused:?}");
    let refused = total_from("Paid").await.unwrap_err();
    assert_eq!(message_key(&refused), "server-calculation-live-input", "{refused:?}");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn ownership_cannot_replace_live_totals_on_existing_records() {
    use common::proto::kompress::table_script::{HydrateScriptDependenciesRequest, PostTableScriptRequest};

    let f = Fixture::new().await;
    f.create("invoices", vec![column("Label", "text"), money("Total")]).await.unwrap();
    f.create("items", vec![column("Invoice", "link(invoices)"), money("Net")]).await.unwrap();
    let (old, revision) = f.post("invoices", vec![("Label", text("Old"))]).await.unwrap();
    let line = |invoice| vec![("Invoice", link(invoice)), ("Net", eur("10.00"))];
    f.post("items", line(old)).await.unwrap();
    formula(&f, "invoices", "Total", r#"(steel_related_aggregate "sum" "items" "Net" "items")"#).await;
    f.put("invoices", old, revision, vec![("Label", text("Updated"))]).await.unwrap();
    let old_row = read(&f, "invoices", old).await;
    assert_eq!(old_row.data["Total"], "");
    let inputs = server::table_script::hydrate_script_dependencies(&f.pool, HydrateScriptDependenciesRequest {
        profile_name: f.profile.clone(), table_name: "invoices".into(), row_id: old, ..Default::default()
    }).await.unwrap();
    assert!(inputs.aggregates.is_empty());

    let (current, _) = f.post("invoices", vec![("Label", text("Current"))]).await.unwrap();
    f.post("items", line(current)).await.unwrap();
    assert_eq!(read(&f, "invoices", current).await.data["Total"], "10.00");
    let refused = own(&f, "items", Some("Invoice")).await.unwrap_err();
    assert_eq!(message_key(&refused), "server-calculation-in-use", "{refused:?}");
    assert_eq!(stored(&f, "invoices", current, "Total").await, None);

    // A live total has no stored value, but changing its script would rewrite history.
    let table_definition_id = sqlx::query_scalar(
        "SELECT t.id FROM active_table_definitions t JOIN schemas s ON s.id = t.schema_id
         WHERE s.name = $1 AND t.table_name = 'invoices'",
    ).bind(&f.profile).fetch_one(&f.pool).await.unwrap();
    let error = server::table_script::post_table_script(&f.pool, PostTableScriptRequest {
        table_definition_id, target_column: "Total".into(),
        script: r#"(steel_related_aggregate "min" "items" "Net" "items")"#.into(),
        ..Default::default()
    }).await.unwrap_err();
    assert_eq!(message_key(&error), "server-calculation-in-use");
    f.post("items", line(current)).await.unwrap();
    assert_eq!(read(&f, "invoices", current).await.data["Total"], "20.00");
    assert_eq!(read(&f, "invoices", old).await.data, old_row.data);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn new_formulas_skip_older_owned_totals_and_postings_even_after_more_edits() {
    let f = Fixture::new().await;
    f.create("accounts", vec![column("Label", "text"), ColumnDefinition {
        quantity_ledger: true, ..money("Balance")
    }]).await.unwrap();
    let (account, _) = f.post("accounts", vec![("Label", text("Income"))]).await.unwrap();
    let mut total = money("Total");
    total.ledger_postings.push(LedgerPostingDefinition {
        link_column: "Account".into(), target_column: "Balance".into(),
        date_column: String::new(), direction: LedgerPostingDirection::Add.into(),
    });
    f.create("invoices", vec![column("Account", "link(accounts)"), total]).await.unwrap();
    owned_columns(&f, "items", "invoices", vec![money("Net")]).await.unwrap();
    let (old, _) = f.post("invoices", vec![("Account", link(account))]).await.unwrap();
    let line = |invoice, amount| vec![("Invoice", link(invoice)), ("Net", eur(amount))];
    f.post("items", line(old, "60.00")).await.unwrap();
    let before = read(&f, "invoices", old).await;
    formula(&f, "invoices", "Total", r#"(steel_related_aggregate "sum" "items" "Net" "items")"#).await;
    f.post("items", line(old, "40.00")).await.unwrap();
    assert_eq!(read(&f, "invoices", old).await.data, before.data);
    assert_eq!(stored(&f, "invoices", old, "Total").await, None);

    let (new, _) = f.post("invoices", vec![("Account", link(account))]).await.unwrap();
    f.post("items", line(new, "25.00")).await.unwrap();
    assert_eq!(read(&f, "invoices", new).await.data["Total"], "25.00");
    assert_eq!(read(&f, "accounts", account).await.data["Balance"], "25.00");
    let refused = own(&f, "items", None).await.unwrap_err();
    assert_eq!(message_key(&refused), "server-calculation-live-posting", "{refused:?}");
    assert_eq!(read(&f, "accounts", account).await.data["Balance"], "25.00");
}
