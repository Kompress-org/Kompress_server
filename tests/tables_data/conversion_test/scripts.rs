use super::*;
use common::proto::kompress::tables_data::{
    GetTableDataResponse, GetTableDataVersionRequest, ValueState,
};

pub(super) async fn read(f: &Fixture, table: &str, id: i64) -> GetTableDataResponse {
    server::tables_data::get_table_data(&f.pool, GetTableDataRequest {
        profile_name: f.profile.clone(), table_name: table.into(), id,
    }).await.unwrap()
}
use common::proto::kompress::table_script::{
    AggregateOperation, HydrateScriptDependenciesRequest, HydratedAggregateValue, PostTableScriptRequest,
};

pub(super) fn total() -> ColumnDefinition {
    ColumnDefinition {
        currency: "EUR".into(),
        ..column("Total", "money")
    }
}

pub(super) async fn script(f: &Fixture, table: &str, expression: &str) {
    formula(f, table, "Total", expression).await;
}

pub(super) async fn formula(f: &Fixture, table: &str, output: &str, expression: &str) {
    let table_definition_id = sqlx::query_scalar(
        "SELECT t.id FROM active_table_definitions t JOIN schemas s ON s.id = t.schema_id
         WHERE s.name = $1 AND t.table_name = $2",
    )
    .bind(&f.profile)
    .bind(table)
    .fetch_one(&f.pool)
    .await
    .unwrap();
    server::table_script::post_table_script(
        &f.pool,
        PostTableScriptRequest {
            table_definition_id,
            target_column: output.into(),
            script: expression.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
}

async fn hydrated(f: &Fixture, id: i64, operation: AggregateOperation, column: &str) -> HydratedAggregateValue {
    let result = server::table_script::hydrate_script_dependencies(
        &f.pool,
        HydrateScriptDependenciesRequest {
            profile_name: f.profile.clone(),
            table_name: "invoices".into(),
            row_id: id,
            ..Default::default()
        },
    )
    .await.unwrap();
    result.aggregates.into_iter().find(|value| value.operation() == operation && value.column == column).unwrap()
}

async fn aggregate(f: &Fixture, id: i64, column: &str) -> Option<CellValue> {
    let result = hydrated(f, id, AggregateOperation::Sum, column).await;
    assert!(result.field_state.is_none());
    result.value
}

async fn assert_waiting(f: &Fixture, id: i64) {
    let result = hydrated(f, id, AggregateOperation::Sum, "Cost").await;
    assert!(result.value.is_none());
    assert_eq!(result.field_state.unwrap().state, ValueState::Waiting as i32);
    let invoice = read(f, "invoices", id).await;
    assert_eq!(invoice.data["Total"], "");
    assert_eq!(invoice.field_states["Total"].state, ValueState::Waiting as i32);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn related_money_aggregates_require_only_reachable_foreign_amounts_to_be_converted() {
    let f = Fixture::new().await;
    let amount = |name: &str| ColumnDefinition { name: name.into(), ..total() };
    f.create("invoices", vec![column("Label", "text"), total(), amount("Lowest"), amount("Highest")])
        .await
        .unwrap();
    let mut price = converted_price("", "Sale");
    price.row_currency = Some(RowCurrencyDefinition {
        fill: CurrencyFill::Manual as i32,
        ..Default::default()
    });
    f.create(
        "items",
        vec![column("Invoice", "link(invoices)"), quote_date(), rate("Sale", "", "EUR"), price],
    )
    .await
    .unwrap();
    let aggregates = [
        ("Lowest", "min", AggregateOperation::Min, "25.00"),
        ("Highest", "max", AggregateOperation::Max, "200.00"),
        ("Total", "sum", AggregateOperation::Sum, "225.00"),
    ];
    for (name, operation, _, _) in aggregates {
        formula(&f, "invoices", name, &format!(r#"(steel_related_aggregate "{operation}" "items" "Price in EUR" "items")"#)).await;
    }
    let (first, _) = f
        .post("invoices", vec![("Label", text("waiting"))])
        .await
        .unwrap();
    let (second, _) = f
        .post("invoices", vec![("Label", text("ready"))])
        .await
        .unwrap();
    let (third, _) = f
        .post("invoices", vec![("Label", text("empty"))])
        .await
        .unwrap();
    let line = |invoice, currency, amount| {
        vec![
            ("Invoice", link(invoice)),
            ("Quote date", temporal_cell("2026-11-02")),
            ("currency", text(currency)),
            ("Price", money_cell(amount, currency)),
        ]
    };
    let (waiting, item_revision) = f.post("items", line(first, "USD", "55.00")).await.unwrap();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    f.post("items", line(first, "USD", "110.00")).await.unwrap();
    f.post("items", line(second, "USD", "220.00"))
        .await
        .unwrap();
    f.post("items", line(second, "EUR", "25.00")).await.unwrap();
    f.post(
        "items",
        vec![
            ("Invoice", link(second)),
            ("Quote date", temporal_cell("2026-11-02")),
            ("currency", text("USD")),
        ],
    )
    .await
    .unwrap();

    let draft = read(&f, "invoices", first).await;
    for (name, _, operation, expected) in aggregates {
        let unresolved = hydrated(&f, first, operation, "Price in EUR").await;
        assert!(unresolved.value.is_none());
        assert_eq!(unresolved.field_state.unwrap().state, ValueState::Waiting as i32);
        assert_eq!(draft.data[name], "");
        assert_eq!(draft.field_states[name].state, ValueState::Waiting as i32);
        let ready = hydrated(&f, second, operation, "Price in EUR").await;
        assert!(ready.field_state.is_none());
        assert_eq!(ready.value.unwrap(), money_cell(expected, "EUR"));
    }
    assert_eq!(aggregate(&f, third, "Price in EUR").await.unwrap(), money_cell("0.00", "EUR"));
    let settled = f.put("items", waiting, item_revision, vec![]).await.unwrap();
    assert_eq!(aggregate(&f, first, "Price in EUR").await.unwrap(), money_cell("150.00", "EUR"));
    assert_eq!(read(&f, "invoices", first).await.data["Total"], "150.00");
    f.grant_rates().await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2.20").await;
    let mut refresh = f.review(waiting, settled, vec![], &["Sale"]);
    refresh.update.as_mut().unwrap().table_name = "items".into();
    let preview = f.preview(&refresh).await.unwrap();
    assert_eq!(read(&f, "invoices", first).await.data["Total"], "150.00");
    f.apply(refresh, preview).await.unwrap();
    assert_eq!(read(&f, "invoices", first).await.data["Total"], "125.00");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn current_row_aggregate_copies_same_currency_drafts_exactly() {
    let f = Fixture::new().await;
    f.create("invoices", vec![quote_date(), rate("Sale", "EUR", "EUR"), converted_price("EUR", "Sale"), total()])
        .await.unwrap();
    script(&f, "invoices", r#"(steel_related_aggregate "sum" "invoices" "Price in EUR" "invoices")"#).await;
    let (id, _) = f.post("invoices", vec![
        ("Quote date", temporal_cell("2026-11-02")), ("Price", money_cell("25.00", "EUR")),
    ]).await.unwrap();
    assert_eq!(aggregate(&f, id, "Price in EUR").await.unwrap(), money_cell("25.00", "EUR"));

    let request = |row_id, price| HydrateScriptDependenciesRequest {
        profile_name: f.profile.clone(),
        table_name: "invoices".into(),
        row_id,
        row_data: HashMap::from([("Price".into(), money_cell(price, "EUR"))]),
    };
    let partial = server::table_script::hydrate_script_dependencies(&f.pool, request(id, "25.00")).await.unwrap();
    assert_eq!(partial.aggregates[0].value, Some(money_cell("25.00", "EUR")));
    let mut cleared = request(id, "30.00");
    cleared.row_data.insert("Price in EUR".into(), CellValue { kind: Some(Kind::Empty(Default::default())) });
    for draft in [request(0, "30.00"), cleared] {
        let preview = server::table_script::hydrate_script_dependencies(&f.pool, draft).await.unwrap();
        assert_eq!(preview.aggregates[0].value, Some(money_cell("30.00", "EUR")));
        assert!(preview.aggregates[0].field_state.is_none());
    }
}

#[tokio::test]
#[serial_test::serial(db)]
async fn projected_target_aggregates_require_values_for_present_links_only() {
    use common::proto::kompress::table_definition::{LinkMode, LinkedValueDefinition};
    use common::proto::kompress::tables_data::DeleteTableDataRequest;

    let f = Fixture::new().await;
    f.quotes().await;
    let projected = |name: &str, link: &str, source: &str| ColumnDefinition {
        name: name.into(),
        linked_value: Some(LinkedValueDefinition {
            link_column: link.into(), source_column: source.into(),
            mode: LinkMode::Lookup.into(), overridable: false,
        }),
        ..Default::default()
    };
    f.create("products", vec![
        column("Quote", "link(quotes)"), projected("Price", "Quote", "Price in EUR"),
        ColumnDefinition { currency: "EUR".into(), ..column("Fee", "money") },
    ]).await.unwrap();
    f.create("invoices", vec![
        column("Label", "text"), total(), ColumnDefinition { name: "Extras".into(), ..total() },
    ]).await.unwrap();
    f.create("items", vec![
        column("Invoice", "link(invoices)"), column("Product", "link(products)"),
        projected("Cost", "Product", "Price"), projected("Extra", "Product", "Fee"),
    ]).await.unwrap();

    formula(&f, "invoices", "Extras", r#"(steel_related_aggregate "sum" "items" "Extra" "items")"#).await;
    script(&f, "invoices", r#"(steel_related_aggregate "sum" "items" "Cost" "items")"#).await;
    let (waiting, revision) = f.post("quotes", quote_row("55.00")).await.unwrap();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let (ready, _) = f.post("quotes", quote_row("110.00")).await.unwrap();
    let (invoice, _) = f.post("invoices", vec![("Label", text("Order"))]).await.unwrap();
    f.post("items", vec![("Invoice", link(invoice))]).await.unwrap();
    let mut products = Vec::new();
    for quote in [waiting, ready] {
        let (product, _) = f.post("products", vec![("Quote", link(quote))]).await.unwrap();
        products.push(product);
        f.post("items", vec![("Invoice", link(invoice)), ("Product", link(product))]).await.unwrap();
    }
    let (saved, _) = f.post("invoices", vec![("Label", text("Saved"))]).await.unwrap();
    let row = |product| vec![("Invoice", link(saved)), ("Product", link(product))];
    let (item, item_revision) = f.post("items", row(products[1])).await.unwrap();

    // An ordinary optional money column can be empty, even on a linked product.
    assert_eq!(aggregate(&f, invoice, "Extra").await.unwrap(), money_cell("0.00", "EUR"));
    assert_waiting(&f, invoice).await;
    assert_eq!(read(&f, "invoices", saved).await.data["Total"], "100.00");

    // A genuinely empty original amount on a reachable product is not pending.
    let (empty_quote, _) = f.post("quotes", vec![("Quote date", temporal_cell("2026-11-02"))]).await.unwrap();
    let (empty_product, _) = f.post("products", vec![("Quote", link(empty_quote))]).await.unwrap();
    f.post("items", row(empty_product)).await.unwrap();
    assert_eq!(read(&f, "invoices", saved).await.data["Total"], "100.00");
    f.post("items", row(products[0])).await.unwrap();
    assert_waiting(&f, saved).await;
    f.put("quotes", waiting, revision, vec![]).await.unwrap();
    assert_eq!(aggregate(&f, invoice, "Cost").await.unwrap(), money_cell("150.00", "EUR"));
    assert_eq!(read(&f, "invoices", saved).await.data["Total"], "150.00");
    server::tables_data::delete_table_data(
        &f.pool, DeleteTableDataRequest {
            profile_name: f.profile.clone(), table_name: "items".into(), record_id: item,
            expected_revision: item_revision,
        },
        &f.service.indexer_tx, Some(f.actor),
    ).await.unwrap();
    assert_eq!(read(&f, "invoices", saved).await.data["Total"], "50.00");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn missing_rate_waits_and_settles_formula_and_ledger_exactly_once() {
    use common::proto::kompress::table_definition::{LedgerPostingDefinition, LedgerPostingDirection};
    let f = Fixture::new().await;
    f.create("accounts", vec![
        column("Name", "text"),
        ColumnDefinition { name: "Balance".into(), quantity_ledger: true, ..total() },
    ]).await.unwrap();
    let (account, _) = f.post("accounts", vec![("Name", text("Income"))]).await.unwrap();
    let mut price = converted_price("USD", "Sale");
    price.conversion.as_mut().unwrap().ledger_postings.push(LedgerPostingDefinition {
        link_column: "Account".into(), target_column: "Balance".into(),
        date_column: String::new(), direction: LedgerPostingDirection::Add.into(),
    });
    f.create("quotes", vec![
        quote_date(), rate("Sale", "USD", "EUR"), price,
        column("Account", "link(accounts)"), total(), column("Note", "text"),
    ]).await.unwrap();
    script(&f, "quotes", r#"(steel_get_column "Price in EUR")"#).await;
    let mut row = quote_row("110.00");
    row.push(("Account", link(account)));
    let (id, revision) = f.post("quotes", row).await.unwrap();
    let pending = read(&f, "quotes", id).await;
    for name in ["Price in EUR", "Total"] {
        assert_eq!(pending.data[name], "");
        assert_eq!(pending.field_states[name].state, ValueState::Waiting as i32);
    }
    let balance = read(&f, "accounts", account).await;
    assert_eq!(balance.data["Balance"], "");
    assert_eq!(balance.field_states["Balance"].state, ValueState::Waiting as i32);
    assert!(server::tables_data::seal_row(
        &f.pool, &f.profile, "quotes", id, revision, Some(f.actor), "Issue",
    ).await.is_err());

    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let settled = f.put("quotes", id, revision, vec![]).await.unwrap();
    let posted = read(&f, "quotes", id).await;
    assert_eq!(posted.data["Total"], "100.00");
    assert!(posted.field_states.is_empty());
    assert_eq!(read(&f, "accounts", account).await.data["Balance"], "100.00");
    f.put("quotes", id, settled, vec![("Note", text("No second posting"))]).await.unwrap();
    assert_eq!(read(&f, "accounts", account).await.data["Balance"], "100.00");
    assert_eq!(f.conversion_count().await, 1);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn a_current_row_aggregate_cannot_keep_the_pre_refresh_total() {
    let f = Fixture::new().await;
    f.grant_rates().await;
    f.create("quotes", vec![quote_date(), rate("Sale", "USD", "EUR"), converted_price("USD", "Sale"), total()])
        .await
        .unwrap();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    script(
        &f,
        "quotes",
        r#"(steel_related_aggregate "sum" "quotes" "Price in EUR" "quotes")"#,
    )
    .await;
    let (id, revision) = f.post("quotes", quote_row("110.00")).await.unwrap();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2.20").await;
    let request = f.review(id, revision, vec![], &["Sale"]);
    let preview = f.preview(&request).await.unwrap();
    assert_eq!(f.stored("quotes", id).await.0.as_deref(), Some("100"));
    assert_eq!(f.conversion_count().await, 1);
    f.apply(request, preview).await.unwrap();
    assert_eq!(read(&f, "quotes", id).await.data["Total"], "50.00");
    assert_eq!(f.conversion_count().await, 2);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn only_live_references_follow_a_refresh() {
    use common::proto::kompress::table_definition::LinkMode;
    let f = Fixture::new().await;
    f.grant_rates().await;
    f.quotes().await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let (active, revision) = f.post("quotes", quote_row("110.00")).await.unwrap();
    let (pinned, pinned_revision) = f.post("quotes", quote_row("110.00")).await.unwrap();
    let mut rows = Vec::new();
    for (table, mode, id) in [("live", LinkMode::Lookup, active), ("copies", LinkMode::Copied, pinned)] {
        let reference = ColumnDefinition {
            link_mode: mode.into(),
            ..column("Ticket", "link(quotes)")
        };
        f.create(table, vec![reference, total()]).await.unwrap();
        // A direct COPIED read keeps the accepted generation.
        let formula = if mode == LinkMode::Copied {
            r#"(steel_get_column "Ticket" "Price in EUR")"#
        } else {
            r#"(steel_related_aggregate "sum" "quotes" "Price in EUR" "quotes")"#
        };
        script(&f, table, formula).await;
        rows.push(f.post(table, vec![("Ticket", link(id))]).await.unwrap().0);
    }

    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2.20").await;
    for (id, revision) in [(active, revision), (pinned, pinned_revision)] {
        let refresh = f.review(id, revision, vec![], &["Sale"]);
        let preview = f.preview(&refresh).await.unwrap();
        f.apply(refresh, preview).await.unwrap();
        assert_eq!(f.stored("quotes", id).await.0.as_deref(), Some("50"));
    }
    assert_eq!(read(&f, "live", rows[0]).await.data["Total"], "50.00");
    assert_eq!(read(&f, "copies", rows[1]).await.data["Total"], "100.00");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn payments_change_live_paid_and_due_without_rewriting_a_sealed_invoice() {
    let f = Fixture::new().await;
    let money = |name: &str| ColumnDefinition { name: name.into(), ..total() };
    f.create("invoices", vec![money("Gross"), money("Paid"), money("Due")]).await.unwrap();
    for table in ["bank", "cash"] {
        f.create(table, vec![column("Invoice", "link(invoices)"), money("Amount")]).await.unwrap();
    }
    // Register the downstream formula first, so adding Paid must reclassify Due.
    formula(&f, "invoices", "Due", r#"(money-sub (steel_get_column "Gross") (steel_get_column "Paid"))"#).await;
    formula(&f, "invoices", "Paid", r#"(money-add (steel_related_aggregate "sum" "bank" "Amount" "bank")
        (steel_related_aggregate "sum" "cash" "Amount" "cash"))"#).await;
    let (invoice, revision) = f.post("invoices", vec![("Gross", money_cell("100.00", "EUR"))]).await.unwrap();
    let payment = |amount: &str| vec![("Invoice", link(invoice)), ("Amount", money_cell(amount, "EUR"))];
    f.post("bank", payment("20.00")).await.unwrap();
    use common::proto::kompress::table_definition::{LinkMode, LinkedValueDefinition};
    f.create("receipts", vec![
        ColumnDefinition { link_mode: LinkMode::Copied.into(), ..column("Ticket", "link(invoices)") },
        ColumnDefinition {
            name: "Paid at acceptance".into(),
            linked_value: Some(LinkedValueDefinition {
                link_column: "Ticket".into(), source_column: "Paid".into(),
                mode: LinkMode::Copied.into(), overridable: false,
            }),
            ..Default::default()
        },
        column("Note", "text"),
    ]).await.unwrap();
    let (receipt, receipt_revision) = f.post("receipts", vec![("Ticket", link(invoice))]).await.unwrap();
    server::tables_data::seal_row(
        &f.pool, &f.profile, "invoices", invoice, revision, Some(f.actor), "Issue",
    ).await.unwrap();
    let issued = read(&f, "invoices", invoice).await;
    assert_eq!(issued.data["Paid"], "20.00");
    assert_eq!(issued.data["Due"], "80.00");

    f.post("cash", payment("30.00")).await.unwrap();
    let current = read(&f, "invoices", invoice).await;
    assert_eq!(current.data["Paid"], "50.00");
    assert_eq!(current.data["Due"], "50.00");
    assert_eq!(current.data["row_revision"], issued.data["row_revision"]);
    assert_eq!(current.row_version, issued.row_version);
    f.put("receipts", receipt, receipt_revision, vec![("Note", text("Still pinned"))]).await.unwrap();
    assert_eq!(read(&f, "receipts", receipt).await.data["Paid at acceptance"], "20.00");
    let saved = server::tables_data::get_table_data_version_for_timezone(
        &f.pool, GetTableDataVersionRequest {
            profile_name: f.profile.clone(), table_name: "invoices".into(),
            id: invoice, version: issued.row_version,
        }, "UTC",
    ).await.unwrap();
    assert_eq!(saved.data["Paid"], "20.00");
    assert_eq!(saved.data["Due"], "80.00");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn dependency_cycles_and_postings_of_live_formulas_fail_at_configuration_time() {
    use common::proto::kompress::table_definition::{
        LedgerPostingDefinition, LedgerPostingDirection, SetColumnLedgerPostingsRequest,
    };
    let f = Fixture::new().await;
    f.create("accounts", vec![
        column("Name", "text"),
        ColumnDefinition { name: "Balance".into(), quantity_ledger: true, ..total() },
    ]).await.unwrap();
    let money = |name: &str| ColumnDefinition { name: name.into(), ..total() };
    f.create("invoices", vec![
        column("Account", "link(accounts)"), money("Gross"), money("Paid"), money("Due"),
    ]).await.unwrap();
    f.create("payments", vec![column("Invoice", "link(invoices)"), money("Amount")]).await.unwrap();
    formula(&f, "invoices", "Due", r#"(money-sub (steel_get_column "Gross") (steel_get_column "Paid"))"#).await;
    let (table_definition_id, column_id, expected_row_version): (i64, i64, i64) = sqlx::query_as(
        "SELECT t.id, c.id, t.row_revision FROM table_definitions t
         JOIN schemas s ON s.id = t.schema_id
         JOIN table_definition_columns c ON c.table_definition_id = t.id
         WHERE s.name = $1 AND t.table_name = 'invoices' AND c.display_name = 'Due'",
    ).bind(&f.profile).fetch_one(&f.pool).await.unwrap();
    let cycle = server::table_script::post_table_script(&f.pool, PostTableScriptRequest {
        table_definition_id, target_column: "Paid".into(), script: r#"(steel_get_column "Due")"#.into(),
        ..Default::default()
    }).await.unwrap_err();
    assert_eq!(message_key(&cycle), "server-calculation-cycle");

    let posting = LedgerPostingDefinition {
        link_column: "Account".into(), target_column: "Balance".into(),
        date_column: String::new(), direction: LedgerPostingDirection::Add.into(),
    };
    let live = r#"(steel_related_aggregate "sum" "payments" "Amount" "payments")"#;
    let configure = |ledger_postings, expected_row_version| server::table_definition::set_column_ledger_postings(
        &f.pool, SetColumnLedgerPostingsRequest {
            profile_name: f.profile.clone(), table_name: "invoices".into(), column_id,
            ledger_postings, expected_row_version,
        },
    );
    let posted = configure(vec![posting.clone()], expected_row_version).await.unwrap();
    let error = server::table_script::post_table_script(&f.pool, PostTableScriptRequest {
        table_definition_id, target_column: "Paid".into(), script: live.into(), ..Default::default()
    }).await.unwrap_err();
    assert_eq!(message_key(&error), "server-calculation-live-posting");

    configure(vec![], posted.row_version).await.unwrap();
    formula(&f, "invoices", "Paid", live).await;
    let revision = sqlx::query_scalar("SELECT row_revision FROM table_definitions WHERE id = $1")
        .bind(table_definition_id).fetch_one(&f.pool).await.unwrap();
    let error = configure(vec![posting], revision).await.unwrap_err();
    assert_eq!(message_key(&error), "server-calculation-live-posting");
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM table_definition_ledger_postings WHERE source_column_id = $1",
    ).bind(column_id).fetch_one(&f.pool).await.unwrap();
    assert_eq!(count, 0);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn overriding_a_waiting_formula_unblocks_only_its_dependents_until_reset() {
    use crate::common::{automatic_cell, manual_cell};
    use common::blueprint::ScriptEnforcement;

    let f = Fixture::new().await;
    f.create("quotes", vec![
        quote_date(), rate("Sale", "USD", "EUR"), converted_price("USD", "Sale"), total(),
        ColumnDefinition { name: "Due".into(), ..total() },
    ]).await.unwrap();
    let table_definition_id = sqlx::query_scalar(
        "SELECT t.id FROM active_table_definitions t JOIN schemas s ON s.id = t.schema_id
         WHERE s.name = $1 AND t.table_name = 'quotes'",
    ).bind(&f.profile).fetch_one(&f.pool).await.unwrap();
    server::table_script::post_table_script(&f.pool, PostTableScriptRequest {
        table_definition_id, target_column: "Total".into(),
        script: r#"(steel_get_column "Price in EUR")"#.into(),
        enforcement: ScriptEnforcement::Overridable.to_proto(),
        ..Default::default()
    }).await.unwrap();
    formula(&f, "quotes", "Due", r#"(steel_get_column "Total")"#).await;

    let mut row = f.row("quotes", quote_row("110.00"));
    row.data.insert("Total".into(), manual_cell(money_cell("90.00", "EUR")));
    let (id, revision) = f.post_row(row).await.unwrap();
    let manual = read(&f, "quotes", id).await;
    assert_eq!(manual.field_states["Price in EUR"].state, ValueState::Waiting as i32);
    for column in ["Total", "Due"] {
        assert_eq!(manual.data[column], "90.00");
        assert!(!manual.field_states.contains_key(column));
    }

    let mut reset = f.review(id, revision, vec![], &[]).update.unwrap();
    reset.data.insert("Total".into(), automatic_cell());
    f.service.put_table_data(authorized(f.actor, reset)).await.unwrap();
    let automatic = read(&f, "quotes", id).await;
    for column in ["Price in EUR", "Total", "Due"] {
        assert_eq!(automatic.data[column], "");
        assert_eq!(automatic.field_states[column].state, ValueState::Waiting as i32);
    }
}
