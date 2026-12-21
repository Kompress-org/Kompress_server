use super::*;
use common::proto::kompress::table_script::{
    HydrateScriptDependenciesRequest, PostTableScriptRequest,
};

pub(super) fn total() -> ColumnDefinition {
    ColumnDefinition {
        currency: "EUR".into(),
        ..column("Total", "money")
    }
}

pub(super) async fn script(f: &Fixture, table: &str, expression: &str) {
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
            target_column: "Total".into(),
            script: expression.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
}

async fn aggregate(f: &Fixture, id: i64) -> Result<CellValue, tonic::Status> {
    let result = server::table_script::hydrate_script_dependencies(
        &f.pool,
        HydrateScriptDependenciesRequest {
            profile_name: f.profile.clone(),
            table_name: "invoices".into(),
            row_id: id,
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(result.aggregates.len(), 1);
    Ok(result.aggregates[0].value.clone().unwrap())
}

#[tokio::test]
#[serial_test::serial(db)]
async fn related_money_aggregates_require_only_reachable_foreign_amounts_to_be_converted() {
    let f = Fixture::new().await;
    f.create("invoices", vec![column("Label", "text"), total()])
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
    let (first, revision) = f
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

    for (operation, expected) in [("min", "25.00"), ("max", "200.00"), ("sum", "225.00")] {
        script(
            &f,
            "invoices",
            &format!(r#"(steel_related_aggregate "{operation}" "items" "Price in EUR" "items")"#),
        )
        .await;
        let error = aggregate(&f, first).await.unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition);
        assert_eq!(message_key(&error), "server-conversion-aggregate-waiting");
        assert_eq!(
            aggregate(&f, second).await.unwrap(),
            money_cell(expected, "EUR")
        );
    }
    assert_eq!(
        aggregate(&f, third).await.unwrap(),
        money_cell("0.00", "EUR")
    );
    let partial = f
        .put(
            "invoices",
            first,
            revision,
            vec![("Total", money_cell("100.00", "EUR"))],
        )
        .await
        .unwrap_err();
    assert_eq!(message_key(&partial), "server-conversion-aggregate-waiting");
    let settled_revision = f.put("items", waiting, item_revision, vec![])
        .await
        .unwrap();
    assert_eq!(
        aggregate(&f, first).await.unwrap(),
        money_cell("150.00", "EUR")
    );
    f.put(
        "invoices",
        first,
        revision,
        vec![("Total", money_cell("150.00", "EUR"))],
    )
    .await
    .unwrap();

    // Settling was safe while Total was empty. Now this exact invoice has a
    // saved result. A new quote must not leave the old 150.00 EUR behind.
    f.grant_rates().await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2.20").await;
    let mut refresh = f.review(waiting, settled_revision, vec![], &["Sale"]);
    refresh.update.as_mut().unwrap().table_name = "items".into();
    let error = f.preview(&refresh).await.unwrap_err();
    assert_eq!(message_key(&error), "server-conversion-dependent");
    let blocker = common::grpc_error::rate_dependency_blocker(&error).unwrap();
    assert_eq!(blocker.table_name, "invoices");
    assert_eq!(blocker.input_column, "Price in EUR");
    assert_eq!(blocker.calculation_column, "Total");
    assert_eq!(aggregate(&f, first).await.unwrap(), money_cell("150.00", "EUR"));
}

#[tokio::test]
#[serial_test::serial(db)]
async fn current_row_aggregate_requires_a_target_value_even_in_the_original_currency() {
    let f = Fixture::new().await;
    f.create("invoices", vec![quote_date(), rate("Sale", "EUR", "EUR"), converted_price("EUR", "Sale"), total()])
        .await.unwrap();
    let (id, _) = f.post("invoices", vec![
        ("Quote date", temporal_cell("2026-11-02")), ("Price", money_cell("25.00", "EUR")),
    ]).await.unwrap();
    script(&f, "invoices", r#"(steel_related_aggregate "sum" "invoices" "Price in EUR" "invoices")"#).await;
    assert_eq!(aggregate(&f, id).await.unwrap(), money_cell("25.00", "EUR"));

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
        let error = server::table_script::hydrate_script_dependencies(&f.pool, draft).await.unwrap_err();
        assert_eq!(message_key(&error), "server-conversion-aggregate-waiting");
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
    f.create("invoices", vec![column("Label", "text"), total()]).await.unwrap();
    f.create("items", vec![
        column("Invoice", "link(invoices)"), column("Product", "link(products)"),
        projected("Cost", "Product", "Price"), projected("Extra", "Product", "Fee"),
    ]).await.unwrap();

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
    let (saved, saved_revision) = f.post("invoices", vec![("Label", text("Saved"))]).await.unwrap();
    let row = |product| vec![("Invoice", link(saved)), ("Product", link(product))];
    let (item, item_revision) = f.post("items", row(products[1])).await.unwrap();

    // An ordinary optional money column can be empty, even on a linked product.
    script(&f, "invoices", r#"(steel_related_aggregate "sum" "items" "Extra" "items")"#).await;
    assert_eq!(aggregate(&f, invoice).await.unwrap(), money_cell("0.00", "EUR"));
    script(&f, "invoices", r#"(steel_related_aggregate "sum" "items" "Cost" "items")"#).await;
    let error = aggregate(&f, invoice).await.unwrap_err();
    assert_eq!(message_key(&error), "server-conversion-aggregate-linked");

    // The line has no conversion of its own. Its linked cost still matters
    // when it is added to a saved total, moved, relinked or removed.
    f.put("invoices", saved, saved_revision, vec![("Total", money_cell("100.00", "EUR"))]).await.unwrap();
    f.post("items", vec![("Invoice", link(saved))]).await.unwrap();
    for product in products.iter().copied() {
        let error = f.post("items", row(product)).await.unwrap_err();
        let blocker = common::grpc_error::rate_dependency_blocker(&error).unwrap();
        assert_eq!(blocker.input_column, "Cost");
        assert_eq!(blocker.calculation_column, "Total");
    }
    let error = f.put("items", item, item_revision, vec![("Invoice", link(invoice))]).await.unwrap_err();
    assert_eq!(message_key(&error), "server-conversion-dependent");
    let mut request = f.review(item, item_revision, vec![("Product", link(products[0]))], &[]);
    request.update.as_mut().unwrap().table_name = "items".into();
    let error = f.preview(&request).await.unwrap_err();
    assert_eq!(message_key(&error), "server-conversion-dependent");
    let error = server::tables_data::delete_table_data(
        &f.pool, DeleteTableDataRequest {
            profile_name: f.profile.clone(), table_name: "items".into(), record_id: item,
            expected_revision: item_revision,
        },
        &f.service.indexer_tx, Some(f.actor),
    ).await.unwrap_err();
    assert_eq!(message_key(&error), "server-conversion-dependent");
    assert_eq!(aggregate(&f, saved).await.unwrap(), money_cell("100.00", "EUR"));
    f.put("quotes", waiting, revision, vec![]).await.unwrap();
    assert_eq!(aggregate(&f, invoice).await.unwrap(), money_cell("150.00", "EUR"));
}

#[tokio::test]
#[serial_test::serial(db)]
async fn settling_a_script_input_rolls_back_but_independent_conversions_still_work() {
    let f = Fixture::new().await;
    let extra = ColumnDefinition {
        name: "Fee".into(),
        ..converted_price("USD", "Fee rate")
    };
    f.create(
        "quotes",
        vec![
            quote_date(),
            rate("Sale", "USD", "EUR"),
            converted_price("USD", "Sale"),
            rate("Fee rate", "USD", "EUR"),
            extra,
            column("Note", "text"),
            total(),
        ],
    )
    .await
    .unwrap();
    script(&f, "quotes", r#"(steel_get_column "Price in EUR")"#).await;
    let empty = CellValue {
        kind: Some(Kind::Empty(Default::default())),
    };
    let mut row = quote_row("110.00");
    row.push(("Total", empty.clone()));
    let (id, revision) = f.post("quotes", row.clone()).await.unwrap();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;

    let error = f.post("quotes", row).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert_eq!(message_key(&error), "server-conversion-calculation");
    let blocker = common::grpc_error::rate_dependency_blocker(&error).unwrap();
    assert_eq!(blocker.table_name, "quotes");
    assert_eq!(blocker.input_column, "Price in EUR");
    assert_eq!(blocker.calculation_column, "Total");
    for data in [vec![], vec![("Note", text("must roll back"))]] {
        let error = f.put("quotes", id, revision, data).await.unwrap_err();
        assert_eq!(message_key(&error), "server-conversion-calculation");
        assert_eq!(f.stored("quotes", id).await, (None, None));
        assert_eq!(f.conversion_count().await, 0);
    }

    let (independent, _) = f
        .post(
            "quotes",
            vec![
                ("Quote date", temporal_cell("2026-11-02")),
                ("Fee", money_cell("55.00", "USD")),
                ("Total", empty),
            ],
        )
        .await
        .unwrap();
    assert_eq!(
        f.stored_as("quotes", independent, "Fee in EUR").await.0.as_deref(),
        Some("50")
    );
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
    let (id, revision) = f.post("quotes", quote_row("110.00")).await.unwrap();
    script(
        &f,
        "quotes",
        r#"(steel_related_aggregate "sum" "quotes" "Price in EUR" "quotes")"#,
    )
    .await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2.20").await;
    let request = f.review(id, revision, vec![("Total", money_cell("100.00", "EUR"))], &["Sale"]);
    let error = f.preview(&request).await.unwrap_err();
    assert_eq!(message_key(&error), "server-conversion-calculation");
    assert_eq!(common::grpc_error::rate_dependency_blocker(&error).unwrap().calculation_column, "Total");
    assert_eq!(f.stored("quotes", id).await.0.as_deref(), Some("100"));
    assert_eq!(f.conversion_count().await, 1);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn only_a_live_reference_to_the_changed_record_blocks_a_saved_formula() {
    use common::proto::kompress::table_definition::LinkMode;
    let f = Fixture::new().await;
    f.grant_rates().await;
    f.quotes().await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let (active, revision) = f.post("quotes", quote_row("110.00")).await.unwrap();
    let (pinned, pinned_revision) = f.post("quotes", quote_row("110.00")).await.unwrap();
    for (table, mode, id) in [("live", LinkMode::Lookup, active), ("copies", LinkMode::Copied, pinned)] {
        let reference = ColumnDefinition {
            link_mode: mode.into(),
            ..column("Ticket", "link(quotes)")
        };
        f.create(table, vec![reference, total()]).await.unwrap();
        // A direct script read requires COPIED. Aggregates evaluate the live
        // relationship path, so only this one needs guarding on refresh.
        let formula = if mode == LinkMode::Copied {
            r#"(steel_get_column "Ticket" "Price in EUR")"#
        } else {
            r#"(steel_related_aggregate "sum" "quotes" "Price in EUR" "quotes")"#
        };
        script(&f, table, formula).await;
        f.post(table, vec![("Ticket", link(id)), ("Total", money_cell("100.00", "EUR"))]).await.unwrap();
    }

    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2.20").await;
    let refresh = f.review(active, revision, vec![], &["Sale"]);
    let error = f.preview(&refresh).await.unwrap_err();
    let blocker = common::grpc_error::rate_dependency_blocker(&error).unwrap();
    assert_eq!(blocker.table_name, "live");
    assert_eq!(blocker.input_column, "Price in EUR");
    assert_eq!(blocker.calculation_column, "Total");
    assert_eq!(f.stored("quotes", active).await.0.as_deref(), Some("100"));

    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('quote_writer', $1, 'deny_read')")
        .bind(server::auth::rbac::table_object(&f.profile, "live"))
        .execute(&f.pool).await.unwrap();
    server::auth::rbac::reload(&f.pool).await.unwrap();
    let restricted = f.preview(&refresh).await.unwrap_err();
    let blocker = common::grpc_error::rate_dependency_blocker(&restricted).unwrap();
    assert_eq!(blocker.table_name, "quotes");
    assert_eq!(blocker.input_column, "Price in EUR");
    assert!(blocker.calculation_column.is_empty());

    let refresh = f.review(pinned, pinned_revision, vec![], &["Sale"]);
    let preview = f.preview(&refresh).await.unwrap();
    f.apply(refresh, preview).await.unwrap();
    assert_eq!(f.stored("quotes", pinned).await.0.as_deref(), Some("50"));
}
