use super::*;
use super::scripts::{read, script, total};
use common::proto::kompress::tables_data::ValueState;
use common::proto::kompress::table_definition::{
    CreateOwnedTableRequest, table_definition_server::TableDefinition,
};
use server::table_definition::grpc::TableDefinitionService;

pub(super) fn from_owner(name: &str, currency: &str, owner: &str) -> ColumnDefinition {
    let mut column = rate(name, currency, "EUR");
    let definition = column.exchange_rate.as_mut().unwrap();
    definition.date_column.clear();
    definition.owner_rate_column = owner.into();
    column
}

pub(super) async fn owned(f: &Fixture, table: &str, selection: ColumnDefinition) -> Result<(), tonic::Status> {
    let price = converted_price(&selection.exchange_rate.as_ref().unwrap().source_currency, &selection.name);
    owned_columns(f, table, "quotes", vec![quote_date(), selection, price]).await
}

pub(super) async fn owned_columns(
    f: &Fixture,
    table: &str,
    parent: &str,
    fields: Vec<ColumnDefinition>,
) -> Result<(), tonic::Status> {
    let mut columns = vec![column("Invoice", &format!("link({parent})"))];
    columns.extend(fields);
    let request = CreateOwnedTableRequest {
        definition: Some(PostTableDefinitionRequest {
            profile_name: f.profile.clone(),
            table_name: table.into(),
            columns,
            ..Default::default()
        }),
        owner_link_column: "Invoice".into(),
        nonnegative_ledger_columns: vec![],
    };
    TableDefinitionService::new(f.pool.clone())
        .create_owned_table(superadmin_request(request))
        .await
        .map(|_| ())
}

#[tokio::test]
#[serial_test::serial(db)]
async fn inheritance_requires_a_declared_owner_with_the_requested_rate_and_pair() {
    let f = Fixture::new().await;
    f.create("quotes", vec![quote_date(), rate("Sale", "USD", "EUR"), converted_price("USD", "Sale")])
        .await
        .unwrap();
    let err = f
        .create(
            "items",
            vec![
                column("Invoice", "link(quotes)"),
                from_owner("Sale", "USD", "Sale"),
                converted_price("USD", "Sale"),
            ],
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    for selection in [from_owner("Sale", "USD", "Other"), from_owner("Sale", "CZK", "Sale")] {
        let err = owned(&f, "items", selection).await.unwrap_err();
        assert_eq!(message_key(&err), "server-conversion-inherited");
    }
    owned(&f, "items", from_owner("Sale", "USD", "Sale"))
        .await
        .unwrap();
}

#[tokio::test]
#[serial_test::serial(db)]
async fn a_child_uses_the_accepted_owner_quote_and_basis_only_by_explicit_opt_in() {
    let f = Fixture::new().await;
    f.create("quotes", vec![quote_date(), rate("Sale", "USD", "EUR"), converted_price("USD", "Sale")])
        .await
        .unwrap();
    owned(&f, "items", from_owner("Sale", "USD", "Sale"))
        .await
        .unwrap();
    owned(&f, "fees", rate("Sale", "USD", "EUR"))
        .await
        .unwrap();
    let details = server::table_definition::get_profile_details(
        &f.pool,
        superadmin_request(common::proto::kompress::table_definition::GetProfileDetailsRequest {
            profile_name: f.profile.clone(),
        }),
    )
    .await
    .unwrap()
    .into_inner();
    for (name, inherited) in [("items", true), ("fees", false)] {
        let table = details.tables.iter().find(|table| table.name == name).unwrap();
        let descriptor = server::table_structure::get_table_import_descriptor(
            &f.pool,
            common::proto::kompress::table_structure::GetTableImportDescriptorRequest {
                profile_name: f.profile.clone(), table_name: name.into(),
            },
        ).await.unwrap();
        let input = |alias: &str| descriptor.fields.iter().find(|field| field.name == alias).unwrap();
        assert!(table.column_behaviors["Sale"].read_only);
        assert!(!input("Sale").writable);
        assert!(input("Sale").accepted_kinds.is_empty());
        for selector in ["Sale rate mode", "Sale rate date", "Sale rate"] {
            if inherited {
                assert!(!table.column_behaviors.contains_key(selector));
                assert!(!descriptor.fields.iter().any(|field| field.name == selector));
            } else {
                assert_eq!(table.column_behaviors[selector].read_only, selector == "Sale rate");
                assert_eq!(input(selector).writable, selector != "Sale rate");
                assert_eq!(input(selector).generated_from, "Sale");
            }
        }
    }
    let items = details.tables.iter().find(|table| table.name == "items").unwrap();
    let err = server::table_script::post_table_script(
        &f.pool,
        common::proto::kompress::table_script::PostTableScriptRequest {
            table_definition_id: items.id,
            target_column: "Sale rate mode".into(),
            script: r#"(if #true "ecb_for_date" "automatic")"#.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let (parent, _) = f.post("quotes", quote_row("110.00")).await.unwrap();
    publish_ecb_rate(&f.pool, "2026-11-02", "USD", "2.20").await;
    let line = || {
        vec![
            ("Invoice", link(parent)),
            ("Quote date", temporal_cell("2026-11-03")),
            ("Price", money_cell("55.00", "USD")),
        ]
    };
    let (item, _) = f.post("items", line()).await.unwrap();
    let (fee, _) = f.post("fees", line()).await.unwrap();
    let (converted, proof) = f.stored("items", item).await;
    assert_eq!(converted.as_deref(), Some("50"));
    assert_eq!(f.stored("fees", fee).await.0.as_deref(), Some("25"));
    assert_ne!(proof, f.stored("quotes", parent).await.1);
    let basis: jiff_sqlx::Date = sqlx::query_scalar(
        "SELECT evidence.basis_date FROM conversions proof
         JOIN rate_evidence evidence ON evidence.id = proof.metadata_id WHERE proof.id = $1",
    )
    .bind(proof.unwrap())
    .fetch_one(&f.pool)
    .await
    .unwrap();
    assert_eq!(basis.to_jiff(), jiff::civil::Date::constant(2026, 11, 2));
    let read = f
        .service
        .get_table_data(authorized(
            f.actor,
            GetTableDataRequest {
                profile_name: f.profile.clone(),
                table_name: "items".into(),
                id: item,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(read.data["Quote date"], "2026-11-03");
    assert!(!read.data.contains_key("Sale rate date"));
    let accepted = read.data["Sale"].parse::<i64>().unwrap();
    assert_eq!(Some(accepted), f.acceptance("quotes", parent, "Sale").await);
    assert_eq!(f.acceptance_of_proof(proof.unwrap()).await, accepted);
    assert!(!read.resolved_links.contains_key("Sale"));
    let mut overridden = line();
    overridden.extend([
        ("Sale rate mode", text("ecb_for_date")),
        ("Sale rate date", temporal_cell("2026-11-02")),
    ]);
    let err = f.post("items", overridden).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn domestic_lines_ignore_the_waiting_foreign_quote_and_its_later_settlement() {
    let f = Fixture::new().await;
    f.create("quotes", vec![quote_date(), rate("Sale", "USD", "EUR")]).await.unwrap();
    let mut price = converted_price("", "Sale");
    price.row_currency = Some(RowCurrencyDefinition {
        fill: CurrencyFill::Manual.into(),
        ..Default::default()
    });
    owned_columns(&f, "items", "quotes", vec![from_owner("Sale", "", "Sale"), price]).await.unwrap();
    let (parent, _) = f.post("quotes", vec![
        ("Quote date", temporal_cell("2026-11-02")),
    ]).await.unwrap();
    let line = |currency| vec![
        ("Invoice", link(parent)), ("currency", text(currency)), ("Price", money_cell("25.00", currency)),
    ];
    let (domestic, original) = f.post("items", line("EUR")).await.unwrap();
    assert_eq!(f.stored("items", domestic).await, (Some("25".into()), None));
    assert!(read(&f, "items", domestic).await.field_states.is_empty());
    assert!(f.post("items", line("CZK")).await.is_err());
    let (foreign, _) = f.post("items", line("USD")).await.unwrap();
    assert_eq!(read(&f, "items", foreign).await.field_states["Price in EUR"].state, ValueState::Waiting as i32);

    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.25").await;
    let revision = read(&f, "quotes", parent).await.data["row_revision"].parse().unwrap();
    f.put("quotes", parent, revision, vec![]).await.unwrap();
    assert_eq!(f.stored("items", foreign).await.0.as_deref(), Some("20"));
    let ready = read(&f, "items", domestic).await;
    assert_eq!(ready.data["row_revision"], original.to_string());
    assert_eq!(ready.data["Price in EUR"], "25.00");
    assert!(f.acceptance("items", domestic, "Sale").await.is_none());
    assert_eq!(f.stored("items", domestic).await.1, None);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn a_waiting_owner_never_allows_the_child_to_pick_a_newer_publication() {
    use common::proto::kompress::exchange_rates::{
        WaitingConversionsRequest, WaitingReason, exchange_rate_service_server::ExchangeRateService,
    };
    use server::modules::exchange_rates::application::grpc::ExchangeRateServiceImpl;
    let f = Fixture::new().await;
    f.create("quotes", vec![quote_date(), rate("Sale", "USD", "EUR"), converted_price("USD", "Sale")])
        .await
        .unwrap();
    owned(&f, "items", from_owner("Sale", "USD", "Sale"))
        .await
        .unwrap();
    let (parent, _) = f.post("quotes", quote_row("110.00")).await.unwrap();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let mut line = quote_row("55.00");
    line.push(("Invoice", link(parent)));
    let (item, _) = f.post("items", line).await.unwrap();
    assert_eq!(f.stored("items", item).await, (None, None));
    f.grant_rates().await;
    let service = ExchangeRateServiceImpl { db_pool: f.pool.pool().clone() };
    let request = WaitingConversionsRequest { profile_name: f.profile.clone() };
    let listed = service.list_waiting_conversions(authorized(f.actor, request)).await.unwrap().into_inner();
    let reason = |table: &str| listed.rows.iter().find(|row| row.table_name == table).unwrap().reason();
    assert_eq!(reason("quotes"), WaitingReason::Ready);
    assert_eq!(reason("items"), WaitingReason::Owner);
    assert_eq!(f.conversion_count().await, 0);
}

pub(super) fn line(owner: i64, amount: &str) -> Vec<(&'static str, CellValue)> {
    let mut row = quote_row(amount);
    row.push(("Invoice", link(owner)));
    row
}

#[tokio::test]
#[serial_test::serial(db)]
async fn sealing_a_header_without_totals_requires_its_owned_lines_to_be_ready() {
    let f = Fixture::new().await;
    f.create("quotes", vec![column("Label", "text")]).await.unwrap();
    owned(&f, "items", rate("Sale", "USD", "EUR")).await.unwrap();
    let (parent, _) = f.post("quotes", vec![("Label", text("Invoice"))]).await.unwrap();
    let (item, revision) = f.post("items", line(parent, "55.00")).await.unwrap();
    let header = read(&f, "quotes", parent).await;
    assert!(header.field_states.is_empty());
    let seal = |expected| server::tables_data::seal_row(
        &f.pool, &f.profile, "quotes", parent, expected, Some(f.actor), "Issue",
    );
    let error = seal(header.data["row_revision"].parse().unwrap()).await.unwrap_err();
    assert_eq!(message_key(&error), "server-calculation-blocked");

    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    f.put("items", item, revision, vec![]).await.unwrap();
    let ready = read(&f, "quotes", parent).await;
    seal(ready.data["row_revision"].parse().unwrap()).await.unwrap();
    let current = read(&f, "items", item).await;
    assert_eq!(current.data["Price in EUR"], "50.00");
    let proof = current.data["Price in EUR conversion"].clone();
    let selection = current.data["Sale"].clone();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2.20").await;
    f.grant_rates().await;
    let mut refresh = f.review(item, current.data["row_revision"].parse().unwrap(), vec![], &["Sale"]);
    refresh.update.as_mut().unwrap().table_name = "items".into();
    assert_eq!(f.preview(&refresh).await.unwrap_err().code(), Code::FailedPrecondition);
    let sealed = read(&f, "items", item).await;
    assert_eq!(sealed.data["Price in EUR"], "50.00");
    assert_eq!(sealed.data["Price in EUR conversion"], proof);
    assert_eq!(sealed.data["Sale"], selection);
    assert_eq!(f.conversion_count().await, 1);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn adding_or_filling_a_waiting_line_replaces_the_saved_total_until_every_rate_is_ready() {
    let f = Fixture::new().await;
    f.create("quotes", vec![column("Label", "text"), total()]).await.unwrap();
    owned(&f, "items", rate("Sale", "USD", "EUR")).await.unwrap();
    script(&f, "quotes", r#"(steel_related_aggregate "sum" "items" "Price in EUR" "items")"#).await;
    let (invoice, _) = f.post("quotes", vec![("Label", text("calculated"))]).await.unwrap();
    let (other, _) = f.post("quotes", vec![("Label", text("empty"))]).await.unwrap();
    f.custom("2026-11-02", "USD", "1.10").await;
    let mut first = line(invoice, "110.00");
    first.extend([("Sale rate mode", text("manual")), ("Sale rate date", temporal_cell("2026-11-02"))]);
    f.post("items", first).await.unwrap();
    let saved = read(&f, "quotes", invoice).await;
    assert_eq!(saved.data["Total"], "100.00");

    // Authorization to write a line permits its automatic total, even if a
    // direct edit of the invoice would be refused.
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('quote_writer', $1, 'deny_update')")
        .bind(format!("data:{}/quotes", f.profile)).execute(&f.pool).await.unwrap();
    server::auth::rbac::reload(&f.pool).await.unwrap();
    let revision = saved.data["row_revision"].parse::<i64>().unwrap();
    let denied = f.put("quotes", invoice, revision, vec![("Label", text("forged"))]).await.unwrap_err();
    assert_eq!(denied.code(), Code::PermissionDenied);
    let response = f.service.post_table_data(new_operation(f.actor, f.row("items", line(invoice, "55.00"))))
        .await.unwrap().into_inner();
    let owner = response.affected_records.iter().find(|row| row.table_name == "quotes").unwrap();
    assert_eq!(owner.id, invoice);
    assert!(owner.row_revision > revision);
    let issue = &owner.field_states["Total"];
    assert_eq!(issue.state, ValueState::Waiting as i32);
    assert_eq!(issue.source_table, "items");
    assert_eq!(issue.source_id, response.inserted_id);
    assert_eq!(issue.source_column, "Sale");
    assert!(!issue.reason.is_empty());
    let saved = read(&f, "quotes", invoice).await;
    assert_eq!(saved.data["Total"], "");
    assert_eq!(saved.field_states["Total"], *issue);
    assert_eq!(saved.data["row_revision"], owner.row_revision.to_string());

    let (empty, revision) = f.post("items", vec![
        ("Invoice", link(invoice)), ("Quote date", temporal_cell("2026-11-02")),
    ]).await.unwrap();
    let revision = f.put("items", empty, revision, vec![("Price", money_cell("55.00", "USD"))]).await.unwrap();
    assert_eq!(read(&f, "items", empty).await.data["Price"], "55.00");
    let (pending, _) = f.post("items", line(other, "50.00")).await.unwrap();
    assert_eq!(f.stored("items", pending).await, (None, None));

    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    f.put("items", response.inserted_id, response.row_revision, vec![]).await.unwrap();
    let partial = read(&f, "quotes", invoice).await;
    assert_eq!(partial.data["Total"], "");
    assert_eq!(partial.field_states["Total"].source_id, empty);
    f.put("items", empty, revision, vec![]).await.unwrap();
    let settled = read(&f, "quotes", invoice).await;
    assert_eq!(settled.data["Total"], "200.00");
    assert!(!settled.field_states.contains_key("Total"));
    assert_eq!(read(&f, "quotes", other).await.field_states["Total"].source_id, pending);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn moving_a_line_reviews_both_totals_and_only_writes_owned_invoices() {
    use common::proto::kompress::tables_data::OwnerDestination;

    for owned in [false, true] {
        let f = Fixture::new().await;
        f.grant_rates().await;
        f.create("quotes", vec![column("Label", "text"), total()]).await.unwrap();
        f.create("itemtags", vec![column("Label", "text")]).await.unwrap();
        let mut fields = vec![
            quote_date(), rate("Sale", "USD", "EUR"), converted_price("USD", "Sale"),
            column("Tag", "link(itemtags)"),
        ];
        if owned {
            owned_columns(&f, "items", "quotes", fields).await.unwrap();
        } else {
            fields.push(column("Invoice", "link(quotes)"));
            f.create("items", fields).await.unwrap();
        }
        script(&f, "quotes", r#"(steel_related_aggregate "sum" "items" "Price in EUR" "items")"#).await;
        let (tag, _) = f.post("itemtags", vec![("Label", text("reviewed"))]).await.unwrap();
        let (invoice, _) = f.post("quotes", vec![("Label", text("calculated"))]).await.unwrap();
        let (other, _) = f.post("quotes", vec![("Label", text("waiting"))]).await.unwrap();
        f.custom("2026-11-02", "USD", "1.10").await;
        let mut first = line(invoice, "110.00");
        first.extend([("Sale rate mode", text("manual")), ("Sale rate date", temporal_cell("2026-11-02"))]);
        let (settled, settled_revision) = f.post("items", first).await.unwrap();
        let (pending, pending_revision) = f.post("items", line(other, "50.00")).await.unwrap();
        assert_eq!(read(&f, "quotes", invoice).await.data["Total"], "100.00");
        assert_eq!(read(&f, "quotes", other).await.field_states["Total"].source_id, pending);

        let mut request = f.review(settled, settled_revision, vec![("Tag", link(tag))], &[]);
        request.update.as_mut().unwrap().table_name = "items".into();
        let preview = f.preview(&request).await.unwrap();
        let settled_revision = f.apply(request, preview).await.unwrap();
        assert_eq!(read(&f, "quotes", invoice).await.data["Total"], "100.00");

        for (id, revision, source, destination, amount) in [
            (settled, settled_revision, invoice, other, "0.00"),
            (pending, pending_revision, other, invoice, "100.00"),
        ] {
            let from = read(&f, "quotes", source).await;
            let to = read(&f, "quotes", destination).await;
            let mut request = f.review(id, revision, vec![("Invoice", link(destination))], &[]);
            request.update.as_mut().unwrap().table_name = "items".into();
            if owned {
                let error = f.service.put_table_data(authorized(f.actor, request.update.clone().unwrap())).await.unwrap_err();
                assert_eq!(error.metadata().get(common::grpc_error::ERROR_REASON_METADATA_KEY).unwrap(),
                    common::grpc_error::RATE_REVIEW_REQUIRED_REASON);
                request.change_review.as_mut().unwrap().owner = Some(OwnerDestination {
                    id: destination, revision: to.data["row_revision"].parse().unwrap(),
                });
            }
            let preview = f.preview(&request).await.unwrap();
            let header = |id| preview.affected_records.iter()
                .find(|row| row.table_name == "quotes" && row.id == id).unwrap();
            assert!(header(source).changes.iter().any(|change| change.column == "Total"
                && change.after == Some(money_cell(amount, "EUR"))));
            assert_eq!(header(destination).field_states["Total"].source_id, pending);
            assert_eq!(read(&f, "quotes", source).await.data, from.data);
            assert_eq!(read(&f, "quotes", destination).await.data, to.data);
            f.apply(request, preview).await.unwrap();
            let updated = read(&f, "quotes", source).await;
            assert_eq!(updated.data["Total"], amount);
            assert_eq!(updated.data["row_revision"] != from.data["row_revision"], owned);
            let received = read(&f, "quotes", destination).await;
            assert_eq!(received.data["Total"], "");
            assert_eq!(received.field_states["Total"].source_id, pending);
            if !owned {
                assert_eq!(received.data["row_revision"], to.data["row_revision"]);
            }
        }
        assert_eq!(f.stored("items", settled).await.0.as_deref(), Some("100"));
    }
}

#[tokio::test]
#[serial_test::serial(db)]
async fn deleting_a_line_updates_its_owner_and_preserves_unrelated_totals() {
    use common::proto::kompress::tables_data::DeleteTableDataRequest;

    let f = Fixture::new().await;
    f.create("quotes", vec![column("Label", "text"), total()]).await.unwrap();
    owned(&f, "items", rate("Sale", "EUR", "EUR")).await.unwrap();
    script(&f, "quotes", r#"(steel_related_aggregate "sum" "items" "Price in EUR" "items")"#).await;
    let (invoice, _) = f.post("quotes", vec![("Label", text("calculated"))]).await.unwrap();
    let (other, _) = f.post("quotes", vec![("Label", text("empty"))]).await.unwrap();
    let item = |owner| vec![
        ("Invoice", link(owner)), ("Quote date", temporal_cell("2026-11-02")), ("Price", money_cell("25.00", "EUR")),
    ];
    let priced = f.post("items", item(invoice)).await.unwrap();
    let unrelated = f.post("items", item(other)).await.unwrap();
    let empty = f.post("items", vec![
        ("Invoice", link(invoice)), ("Quote date", temporal_cell("2026-11-02")),
    ]).await.unwrap();
    let remove = |(record_id, expected_revision)| server::tables_data::delete_table_data(
        &f.pool, DeleteTableDataRequest {
            profile_name: f.profile.clone(), table_name: "items".into(), record_id, expected_revision,
        },
        &f.service.indexer_tx, Some(f.actor),
    );
    assert!(remove(empty).await.unwrap().success);
    assert_eq!(read(&f, "quotes", invoice).await.data["Total"], "25.00");
    let result = remove(priced).await.unwrap();
    assert!(result.success);
    let owner = result.affected_records.iter().find(|row| row.table_name == "quotes").unwrap();
    assert_eq!(owner.id, invoice);
    assert!(owner.changes.iter().any(|change| change.column == "Total"
        && change.before == Some(money_cell("25.00", "EUR"))
        && change.after == Some(money_cell("0.00", "EUR"))));
    assert_eq!(read(&f, "quotes", invoice).await.data["Total"], "0.00");
    let untouched = read(&f, "quotes", other).await;
    assert_eq!(untouched.data["Total"], "25.00");
    server::tables_data::freeze_row(
        &f.pool, &f.profile, "quotes", other, untouched.data["row_revision"].parse().unwrap(),
        Some(f.actor), "Approved",
    ).await.unwrap();
    assert_eq!(remove(unrelated).await.unwrap_err().code(), Code::FailedPrecondition);
    assert_eq!(read(&f, "quotes", other).await.data["Total"], "25.00");
    assert_eq!(read(&f, "items", unrelated.0).await.data["Price"], "25.00");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn a_first_settlement_reaches_only_the_explicit_owner_tree_and_inherited_rate() {
    let f = Fixture::new().await;
    f.create("quotes", vec![quote_date(), rate("Sale", "USD", "EUR"), converted_price("USD", "Sale"), column("Note", "text")])
        .await.unwrap();
    let mut tax = converted_price("USD", "Sale");
    tax.name = "Tax".into();
    let mut local = converted_price("USD", "Local");
    local.name = "Fee".into();
    owned_columns(&f, "items", "quotes", vec![
        quote_date(), from_owner("Sale", "USD", "Sale"), converted_price("USD", "Sale"), tax,
        rate("Local", "USD", "EUR"), local, column("Reference", "link(quotes)"),
    ]).await.unwrap();
    owned_columns(&f, "parts", "items", vec![
        quote_date(), from_owner("Sale", "USD", "Sale"), converted_price("USD", "Sale"),
    ]).await.unwrap();
    let (parent, revision) = f.post("quotes", quote_row("110.00")).await.unwrap();
    let (other, _) = f.post("quotes", quote_row("220.00")).await.unwrap();
    let mut row = line(parent, "55.00");
    row.extend([("Tax", money_cell("11.00", "USD")), ("Fee", money_cell("22.00", "USD"))]);
    let (item, _) = f.post("items", row).await.unwrap();
    let (part, _) = f.post("parts", line(item, "33.00")).await.unwrap();
    let mut unrelated = line(other, "44.00");
    unrelated.push(("Reference", link(parent)));
    let (other_item, _) = f.post("items", unrelated).await.unwrap();
    assert_eq!(f.conversion_count().await, 0);
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let revision = f.put("quotes", parent, revision, vec![]).await.unwrap();
    assert_eq!(f.stored("quotes", parent).await.0.as_deref(), Some("100"));
    assert_eq!(f.stored("items", item).await.0.as_deref(), Some("50"));
    assert_eq!(f.stored_as("items", item, "Tax in EUR").await.0.as_deref(), Some("10"));
    assert_eq!(f.stored("parts", part).await.0.as_deref(), Some("30"));
    assert_eq!(f.stored_as("items", item, "Fee in EUR").await, (None, None));
    assert_eq!(f.stored("items", other_item).await, (None, None));
    assert_eq!(f.conversion_count().await, 4);

    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2.20").await;
    f.put("quotes", parent, revision, vec![("Note", text("No refresh"))]).await.unwrap();
    assert_eq!(f.conversion_count().await, 4);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn refresh_reviews_each_child_proof_and_rejects_a_stale_descendant() {
    use common::proto::kompress::tables_data::GetTableDataVersionRequest;
    let f = Fixture::new().await;
    f.grant_rates().await;
    f.create("quotes", vec![quote_date(), rate("Sale", "USD", "EUR"), converted_price("USD", "Sale")]).await.unwrap();
    owned_columns(&f, "items", "quotes", vec![
        quote_date(), from_owner("Sale", "USD", "Sale"), converted_price("USD", "Sale"), column("Note", "text"),
    ]).await.unwrap();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let (parent, revision) = f.post("quotes", quote_row("110.00")).await.unwrap();
    let (item, item_revision) = f.post("items", line(parent, "55.00")).await.unwrap();
    let old_parent = f.stored("quotes", parent).await;
    let old_child = f.stored("items", item).await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2.20").await;

    let request = f.review(parent, revision, vec![], &["Sale"]);
    let stale = f.preview(&request).await.unwrap();
    assert_eq!(stale.conversions.len(), 2);
    assert_eq!(f.conversion_count().await, 2);
    assert_eq!(f.stored("items", item).await, old_child);
    f.put("items", item, item_revision, vec![("Note", text("Changed during review"))]).await.unwrap();
    assert_eq!(f.apply(request.clone(), stale).await.unwrap_err().code(), Code::Aborted);
    assert_eq!(f.stored("quotes", parent).await, old_parent);
    assert_eq!(f.stored("items", item).await, old_child);

    let preview = f.preview(&request).await.unwrap();
    let change = preview.conversions.iter().find(|row| row.table_name == "items").unwrap();
    assert_eq!(change.id, item);
    assert_eq!(change.before.as_ref().unwrap().evidence_id, old_child.1.unwrap());
    let after = change.after.as_ref().unwrap();
    assert_eq!(after.evidence_id, 0);
    assert_eq!(after.converted.as_ref().unwrap().amount, "25.00");
    let child_revision = after.row_revision;
    f.apply(request, preview).await.unwrap();
    let changed = f.stored("items", item).await;
    assert_eq!(changed.0.as_deref(), Some("25"));
    assert_ne!(changed.1, old_child.1);
    assert_eq!(f.conversion_count().await, 4);
    let current = f.service.get_table_data(authorized(f.actor, GetTableDataRequest {
        profile_name: f.profile.clone(), table_name: "items".into(), id: item,
    })).await.unwrap().into_inner();
    assert_eq!(current.data["row_revision"], child_revision.to_string());

    let saved = |table: &str, id, version| server::tables_data::get_table_data_version_for_timezone(
        &f.pool, GetTableDataVersionRequest {
            profile_name: f.profile.clone(), table_name: table.into(), id, version,
        }, "UTC",
    );
    let parent_version = saved("quotes", parent, 1).await.unwrap();
    assert_eq!(parent_version.data["Price in EUR conversion"], old_parent.1.unwrap().to_string());
    let membership = parent_version.owned_children.unwrap();
    let original = &membership.groups[0].rows[0];
    assert_eq!(original.id, item);
    let child_version = saved("items", item, original.version).await.unwrap();
    assert_eq!(child_version.data["Price in EUR conversion"], old_child.1.unwrap().to_string());
    assert_eq!(child_version.data["Note"], "Changed during review");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn a_locked_child_or_missing_update_grant_prevents_partial_owner_settlement() {
    let f = Fixture::new().await;
    f.grant_rates().await;
    f.create("quotes", vec![quote_date(), rate("Sale", "USD", "EUR"), converted_price("USD", "Sale")]).await.unwrap();
    owned(&f, "items", from_owner("Sale", "USD", "Sale")).await.unwrap();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let (parent, revision) = f.post("quotes", quote_row("110.00")).await.unwrap();
    let (first, _) = f.post("items", line(parent, "55.00")).await.unwrap();
    let (second, child_revision) = f.post("items", line(parent, "22.00")).await.unwrap();
    let before = f.stored("quotes", parent).await;
    let child = f.stored("items", first).await;
    publish_ecb_rate(&f.pool, "2026-11-02", "USD", "2.20").await;
    let request = f.review(parent, revision, vec![("Quote date", temporal_cell("2026-11-03"))], &[]);
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('quote_writer', $1, 'deny_update')")
        .bind(format!("data:{}/items", f.profile)).execute(&f.pool).await.unwrap();
    server::auth::rbac::reload(&f.pool).await.unwrap();
    assert_eq!(f.preview(&request).await.unwrap_err().code(), Code::PermissionDenied);
    sqlx::query("DELETE FROM role_permissions WHERE role = 'quote_writer' AND action = 'deny_update'")
        .execute(&f.pool).await.unwrap();
    server::auth::rbac::reload(&f.pool).await.unwrap();
    let preview = f.preview(&request).await.unwrap();
    assert_eq!(preview.conversions.len(), 3);
    server::tables_data::freeze_row(
        &f.pool, &f.profile, "items", second, child_revision, Some(f.actor), "Approved",
    ).await.unwrap();
    assert_eq!(f.apply(request, preview).await.unwrap_err().code(), Code::FailedPrecondition);
    assert_eq!(f.stored("quotes", parent).await, before);
    assert_eq!(f.stored("items", first).await, child);
    assert_eq!(f.conversion_count().await, 3);

    // Replacing an amount at an unchanged quote does not edit its locked children.
    let amount = f.review(parent, revision, vec![("Price", money_cell("220.00", "USD"))], &[]);
    let preview = f.preview(&amount).await.unwrap();
    assert_eq!(preview.conversions.len(), 1);
    f.apply(amount, preview).await.unwrap();
    assert_eq!(f.stored("items", first).await, child);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn explicitly_dated_owner_rates_survive_document_date_edits_on_all_lines() {
    let f = Fixture::new().await;
    f.quotes().await;
    owned(&f, "items", from_owner("Sale", "USD", "Sale")).await.unwrap();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    f.custom("2026-11-01", "USD", "2.20").await;
    for mode in ["ecb_for_date", "manual"] {
        let mut row = quote_row("110");
        row.extend([("Sale rate mode", text(mode)), ("Sale rate date", temporal_cell("2026-11-01"))]);
        let (parent, revision) = f.post("quotes", row).await.unwrap();
        let (child, _) = f.post("items", line(parent, "55")).await.unwrap();
        let original = f.stored("items", child).await;
        assert!(original.1.is_some());
        f.put("quotes", parent, revision, vec![("Quote date", temporal_cell("2026-11-03"))]).await.unwrap();
        assert_eq!(f.stored("items", child).await, original);
    }
}

#[tokio::test]
#[serial_test::serial(db)]
async fn a_new_owner_basis_replaces_proofs_even_with_the_same_observation_and_empty_discount() {
    let f = Fixture::new().await;
    f.grant_rates().await;
    let discount = ColumnDefinition {
        name: "Discount".into(),
        ..converted_price("USD", "Sale")
    };
    f.create("quotes", vec![
        quote_date(), rate("Sale", "USD", "EUR"), discount.clone(), converted_price("USD", "Sale"),
    ]).await.unwrap();
    owned_columns(&f, "items", "quotes", vec![
        quote_date(), from_owner("Sale", "USD", "Sale"), discount, converted_price("USD", "Sale"),
    ]).await.unwrap();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let (parent, revision) = f.post("quotes", quote_row("110.00")).await.unwrap();
    let (item, _) = f.post("items", line(parent, "55.00")).await.unwrap();
    let request = f.review(parent, revision, vec![("Quote date", temporal_cell("2026-11-01"))], &[]);
    let preview = f.preview(&request).await.unwrap();
    let child = preview.conversions.iter().find(|row| row.table_name == "items").unwrap();
    let old = child.before.as_ref().unwrap();
    let new = child.after.as_ref().unwrap();
    assert_eq!(old.official_observation_id, new.official_observation_id);
    assert_eq!(old.converted, new.converted);
    assert_eq!(old.conversion_basis_date, "2026-11-02");
    assert_eq!(new.conversion_basis_date, "2026-11-01");
    f.apply(request, preview).await.unwrap();
    assert_eq!(f.conversion_count().await, 4);
    assert_eq!(f.stored_as("items", item, "Discount in EUR").await, (None, None));
}

#[tokio::test]
#[serial_test::serial(db)]
async fn inherited_refresh_reviews_formula_total_and_ledger_and_rejects_a_stale_line_atomically() {
    use common::proto::kompress::table_definition::{LedgerPostingDefinition, LedgerPostingDirection};
    let f = Fixture::new().await;
    f.grant_rates().await;
    f.create("accounts", vec![
        column("Name", "text"),
        ColumnDefinition { name: "Balance".into(), quantity_ledger: true, ..total() },
    ]).await.unwrap();
    let (account, _) = f.post("accounts", vec![("Name", text("Income"))]).await.unwrap();
    f.create("quotes", vec![quote_date(), rate("Sale", "USD", "EUR"), total()]).await.unwrap();
    let mut price = converted_price("USD", "Sale");
    price.conversion.as_mut().unwrap().ledger_postings.push(LedgerPostingDefinition {
        link_column: "Account".into(), target_column: "Balance".into(),
        date_column: String::new(), direction: LedgerPostingDirection::Add.into(),
    });
    owned_columns(&f, "items", "quotes", vec![
        from_owner("Sale", "USD", "Sale"), price, total(),
        column("Account", "link(accounts)"), column("Note", "text"),
    ]).await.unwrap();
    script(&f, "items", r#"(steel_get_column "Price in EUR")"#).await;
    script(&f, "quotes", r#"(steel_related_aggregate "sum" "items" "Total" "items")"#).await;

    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let (parent, _) = f.post("quotes", vec![("Quote date", temporal_cell("2026-11-02"))]).await.unwrap();
    let (item, item_revision) = f.post("items", vec![
        ("Invoice", link(parent)), ("Price", money_cell("55.00", "USD")), ("Account", link(account)),
    ]).await.unwrap();
    let header = read(&f, "quotes", parent).await;
    assert_eq!(header.data["Total"], "50.00");
    assert_eq!(read(&f, "items", item).await.data["Total"], "50.00");
    assert_eq!(read(&f, "accounts", account).await.data["Balance"], "50.00");
    let original = f.stored("items", item).await;
    let revision = header.data["row_revision"].parse().unwrap();
    let request = f.review(parent, revision, vec![], &["Sale"]);
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2.20").await;

    let stale = f.preview(&request).await.unwrap();
    f.put("items", item, item_revision, vec![("Note", text("Changed during review"))]).await.unwrap();
    assert_eq!(f.apply(request.clone(), stale).await.unwrap_err().code(), Code::Aborted);
    let preview = f.preview(&request).await.unwrap();
    for (table, id) in [("quotes", parent), ("items", item)] {
        let affected = preview.affected_records.iter().find(|row| row.table_name == table && row.id == id).unwrap();
        assert!(affected.changes.iter().any(|change| change.column == "Total"
            && change.before == Some(money_cell("50.00", "EUR"))
            && change.after == Some(money_cell("25.00", "EUR"))));
        assert_eq!(read(&f, table, id).await.data["Total"], "50.00");
    }
    let balance = preview.ledgers.iter().find(|row| row.table_name == "accounts" && row.id == account).unwrap();
    assert!(balance.changes.iter().any(|change| change.column == "Balance"
        && change.before == Some(money_cell("50.00", "EUR"))
        && change.after == Some(money_cell("25.00", "EUR"))));
    assert_eq!(read(&f, "accounts", account).await.data["Balance"], "50.00");
    assert_eq!(f.stored("items", item).await, original);
    assert_eq!(f.conversion_count().await, 1);

    f.apply(request, preview).await.unwrap();
    assert_eq!(read(&f, "quotes", parent).await.data["Total"], "25.00");
    assert_eq!(read(&f, "items", item).await.data["Total"], "25.00");
    assert_eq!(read(&f, "accounts", account).await.data["Balance"], "25.00");
    assert_eq!(f.stored("items", item).await.0.as_deref(), Some("25"));
    assert_ne!(f.stored("items", item).await.1, original.1);
    assert_eq!(f.conversion_count().await, 2);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn an_amount_free_header_settles_lines_without_local_dates_using_one_accepted_quote() {
    use common::proto::kompress::exchange_rates::{
        WaitingConversionsRequest, WaitingReason, exchange_rate_service_server::ExchangeRateService,
    };
    use server::modules::exchange_rates::application::grpc::ExchangeRateServiceImpl;

    let f = Fixture::new().await;
    f.grant_rates().await;
    f.create("quotes", vec![quote_date(), rate("Sale", "USD", "EUR")]).await.unwrap();
    owned_columns(&f, "items", "quotes", vec![
        from_owner("Billing", "USD", "Sale"), converted_price("USD", "Billing"),
    ]).await.unwrap();
    let (parent, revision) = f.post("quotes", vec![("Quote date", temporal_cell("2026-11-02"))]).await.unwrap();
    let line = |amount| vec![("Invoice", link(parent)), ("Price", money_cell(amount, "USD"))];
    let (first, _) = f.post("items", line("55.00")).await.unwrap();
    assert_eq!(f.acceptance("quotes", parent, "Sale").await, None);
    assert_eq!(f.stored("items", first).await, (None, None));

    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let service = ExchangeRateServiceImpl { db_pool: f.pool.pool().clone() };
    let waiting = || authorized(f.actor, WaitingConversionsRequest { profile_name: f.profile.clone() });
    let pending = service.list_waiting_conversions(waiting()).await.unwrap().into_inner();
    assert_eq!(pending.rows.len(), 2);
    let header = pending.rows.iter().find(|row| row.table_name == "quotes").unwrap();
    assert_eq!(header.reason(), WaitingReason::Ready);
    assert_eq!(header.rate_column, "Sale");
    assert_eq!(header.source_currency, "USD");
    assert!(header.amount_column_name.is_empty() && header.amount.is_none());
    let item = pending.rows.iter().find(|row| row.table_name == "items").unwrap();
    assert_eq!(item.reason(), WaitingReason::Owner);
    assert_eq!(item.rate_column, "Billing");
    assert_eq!(item.date, "2026-11-02");
    assert_eq!(item.amount.as_ref().unwrap(), &common::proto::kompress::common::Money {
        amount: "55.00".into(), currency: "USD".into(),
    });

    let request = f.review(parent, revision, vec![], &["Sale"]);
    let preview = f.preview(&request).await.unwrap();
    assert_eq!(preview.conversions.len(), 2);
    let header = preview.conversions.iter().find(|row| row.table_name == "quotes").unwrap();
    assert!(header.before_waiting && !header.waiting && header.amount_column.is_empty());
    assert!(header.before.is_none() && header.after.is_none() && header.before_rate.is_none());
    let accepted = header.after_rate.as_ref().unwrap();
    assert_eq!(accepted.conversion_basis_date, "2026-11-02");
    assert_eq!(accepted.rate_date, "2026-10-30");
    let item = preview.conversions.iter().find(|row| row.table_name == "items").unwrap();
    assert_eq!(item.rate_column, "Billing");
    assert_eq!(item.after.as_ref().unwrap().official_observation_id, accepted.official_observation_id);
    assert_eq!(f.conversion_count().await, 0);
    let revision = f.apply(request, preview).await.unwrap();
    let accepted_id = f.acceptance("quotes", parent, "Sale").await.unwrap();
    let actor: Uuid = sqlx::query_scalar(
        "SELECT (usage ->> 'selected_by_user_id')::UUID FROM rate_evidence
         WHERE id = $1 AND schema_id = (SELECT id FROM schemas WHERE name = $2)
           AND usage ->> 'kind' = 'accepted_rate' AND usage -> 'record_id' = to_jsonb($3::BIGINT)",
    ).bind(accepted_id).bind(&f.profile).bind(parent).fetch_one(&f.pool).await.unwrap();
    assert_eq!(actor, f.actor);
    assert!(service.list_waiting_conversions(waiting()).await.unwrap().into_inner().rows.is_empty());
    assert_eq!(f.conversion_count().await, 1);

    // A later line must inherit the accepted observation, even after a provider correction.
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2.20").await;
    let (second, _) = f.post("items", line("22.00")).await.unwrap();
    for (id, expected) in [(first, "50"), (second, "20")] {
        assert_eq!(f.acceptance("items", id, "Billing").await, Some(accepted_id));
        let (amount, proof) = f.stored("items", id).await;
        assert_eq!(amount.as_deref(), Some(expected));
        assert_eq!(f.acceptance_of_proof(proof.unwrap()).await, accepted_id);
    }
    let forged = f.review(parent, revision, vec![("Sale", link(accepted_id))], &[]);
    assert_eq!(message_key(&f.preview(&forged).await.unwrap_err()), "server-conversion-generated");
    let mut injected = line("11.00");
    injected.push(("Billing", link(accepted_id)));
    assert_eq!(message_key(&f.post("items", injected).await.unwrap_err()), "server-conversion-generated");
    assert_eq!(f.conversion_count().await, 2);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn a_parent_edit_cannot_silently_replace_a_lines_own_calculated_rate() {
    use common::grpc_error::{ERROR_REASON_METADATA_KEY, RATE_REVIEW_REQUIRED_REASON};

    let f = Fixture::new().await;
    f.grant_rates().await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let replacement = f.custom("2026-10-30", "USD", "2.20").await;
    f.create("quotes", vec![column("Choice", "text")]).await.unwrap();
    owned(&f, "items", rate("Sale", "USD", "EUR")).await.unwrap();
    super::scripts::formula(&f, "items", "Sale rate mode", r#"(steel_get_column "Invoice" "Choice")"#).await;
    let (parent, revision) = f.post("quotes", vec![("Choice", text("ecb_for_date"))]).await.unwrap();
    let mut row = quote_row("110.00");
    row.extend([("Invoice", link(parent)), ("Sale rate date", temporal_cell("2026-10-30"))]);
    let (item, _) = f.post("items", row).await.unwrap();
    let previous = f.stored("items", item).await;
    assert_eq!(previous.0.as_deref(), Some("100"));

    let request = f.review(parent, revision, vec![("Choice", text("manual"))], &[]);
    let denied = f.service.put_table_data(authorized(f.actor, request.update.clone().unwrap())).await.unwrap_err();
    assert_eq!(denied.metadata().get(ERROR_REASON_METADATA_KEY).unwrap(), RATE_REVIEW_REQUIRED_REASON);
    assert_eq!(f.stored("items", item).await, previous);

    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('quote_writer', $1, 'deny_update')")
        .bind(format!("data:{}/items", f.profile)).execute(&f.pool).await.unwrap();
    server::auth::rbac::reload(&f.pool).await.unwrap();
    assert_eq!(f.preview(&request).await.unwrap_err().code(), Code::PermissionDenied);
    sqlx::query("DELETE FROM role_permissions WHERE role = 'quote_writer' AND action = 'deny_update'")
        .execute(&f.pool).await.unwrap();
    server::auth::rbac::reload(&f.pool).await.unwrap();

    let preview = f.preview(&request).await.unwrap();
    let change = preview.conversions.iter().find(|row| row.table_name == "items" && row.id == item).unwrap();
    assert!(change.before.as_ref().unwrap().official_observation_id.is_some());
    assert_eq!(change.after.as_ref().unwrap().custom_rate_record_id, Some(replacement));
    assert_eq!(f.stored("items", item).await, previous);
    f.apply(request, preview).await.unwrap();
    assert_eq!(f.stored("items", item).await.0.as_deref(), Some("50"));
}

#[tokio::test]
#[serial_test::serial(db)]
async fn review_explains_each_changed_line_and_the_live_amount_due() {
    use super::scripts::formula;
    let f = Fixture::new().await;
    f.grant_rates().await;
    let money = |name: &str| ColumnDefinition { name: name.into(), ..total() };
    f.create("quotes", vec![quote_date(), rate("Sale", "USD", "EUR"), total(), money("Paid"), money("Due")])
        .await.unwrap();
    owned(&f, "items", from_owner("Billing", "USD", "Sale")).await.unwrap();
    f.create("bank", vec![column("Invoice", "link(quotes)"), money("Amount")]).await.unwrap();
    script(&f, "quotes", r#"(steel_related_aggregate "sum" "items" "Price in EUR" "items")"#).await;
    formula(&f, "quotes", "Paid", r#"(steel_related_aggregate "sum" "bank" "Amount" "bank")"#).await;
    formula(&f, "quotes", "Due", r#"(money-sub (steel_get_column "Total") (steel_get_column "Paid"))"#).await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    publish_ecb_rate(&f.pool, "2026-11-02", "USD", "2.20").await;
    let (parent, _) = f.post("quotes", vec![("Quote date", temporal_cell("2026-11-02"))]).await.unwrap();
    let (one, _) = f.post("items", line(parent, "55.00")).await.unwrap();
    let (two, _) = f.post("items", line(parent, "55.00")).await.unwrap();
    f.post("bank", vec![("Invoice", link(parent)), ("Amount", money_cell("40.00", "EUR"))]).await.unwrap();
    let before = read(&f, "quotes", parent).await;
    assert_eq!(before.data["Due"], "60.00");
    let revision = before.data["row_revision"].parse().unwrap();
    let request = f.review(parent, revision, vec![("Quote date", temporal_cell("2026-11-03"))], &[]);
    let preview = f.preview(&request).await.unwrap();
    let edge = |from: &str, source: i64, to: &str, target: i64| preview.dependencies.iter().any(|d| {
        d.input_column == from && d.input_id == source && d.column == to && d.id == target
    });
    assert!(edge("Quote date", parent, "Sale", parent));
    assert!(!edge("Sale rate date", parent, "Sale", parent));
    for id in [one, two] {
        assert!(edge("Sale", parent, "Billing", id));
        assert!(edge("Billing", id, "Price in EUR", id));
        assert!(edge("Price in EUR", id, "Total", parent));
    }
    assert!(!edge("Billing", one, "Price in EUR", two));
    assert!(edge("Total", parent, "Due", parent));
    assert!(!edge("Paid", parent, "Due", parent));
    f.apply(request, preview).await.unwrap();
    assert_eq!(read(&f, "quotes", parent).await.data["Due"], "10.00");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn copied_choice_refresh_reviews_the_lines_quote_and_rejects_a_stale_approval() {
    use crate::common::decimal_cell;
    use common::proto::kompress::table_definition::{LinkMode, LinkedValueDefinition};
    use common::proto::kompress::tables_data::{CopiedFieldAction, CopiedFieldSelection, CopiedFieldsRequest};

    let f = Fixture::new().await;
    f.grant_rates().await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let replacement = f.custom("2026-10-30", "USD", "2.20").await;
    f.create("offers", vec![column("Choice", "text")]).await.unwrap();
    let offer = ColumnDefinition {
        link_mode: LinkMode::Copied.into(), ..column("Offer", "link(offers)")
    };
    let choice = ColumnDefinition {
        name: "Choice".into(),
        linked_value: Some(LinkedValueDefinition {
            link_column: "Offer".into(), source_column: "Choice".into(),
            mode: LinkMode::Copied.into(), overridable: false,
        }),
        ..Default::default()
    };
    f.create("quotes", vec![offer, choice]).await.unwrap();
    owned(&f, "items", rate("Sale", "USD", "EUR")).await.unwrap();
    super::scripts::formula(&f, "items", "Sale rate mode", r#"(steel_get_column "Invoice" "Choice")"#).await;
    let (source, revision) = f.post("offers", vec![("Choice", text("ecb_for_date"))]).await.unwrap();
    let (parent, _) = f.post("quotes", vec![("Offer", link(source))]).await.unwrap();
    let mut row = line(parent, "110.00");
    row.push(("Sale rate date", temporal_cell("2026-10-30")));
    let (item, _) = f.post("items", row).await.unwrap();
    let previous = f.stored("items", item).await;
    assert_eq!(previous.0.as_deref(), Some("100"));
    f.put("offers", source, revision, vec![("Choice", text("manual"))]).await.unwrap();
    let mut request = CopiedFieldsRequest {
        profile_name: f.profile.clone(), table_name: "quotes".into(), id: parent,
        expected_revision: read(&f, "quotes", parent).await.data["row_revision"].parse().unwrap(),
        selections: vec![CopiedFieldSelection { column: "Choice".into(), action: CopiedFieldAction::Refresh.into() }],
        preview_token: String::new(),
    };
    let preview = f.service.preview_copied_fields(authorized(f.actor, request.clone())).await.unwrap().into_inner();
    let review = preview.review.unwrap();
    let conversion = review.conversions.iter().find(|row| row.table_name == "items" && row.id == item).unwrap();
    assert_eq!(conversion.after.as_ref().unwrap().custom_rate_record_id, Some(replacement));
    assert!(review.affected_records.iter().any(|row| row.table_name == "items" && row.id == item));
    assert_eq!(f.stored("items", item).await, previous);
    f.put("custom_rates", replacement, 1, vec![("foreign_units", decimal_cell("4.40"))]).await.unwrap();
    request.preview_token = preview.preview_token;
    let stale = f.service.apply_copied_fields(authorized(f.actor, request.clone())).await.unwrap_err();
    assert_eq!(stale.code(), Code::Aborted);
    assert_eq!(f.stored("items", item).await, previous);
    request.preview_token.clear();
    let fresh = f.service.preview_copied_fields(authorized(f.actor, request.clone())).await.unwrap().into_inner();
    request.preview_token = fresh.preview_token;
    f.service.apply_copied_fields(authorized(f.actor, request)).await.unwrap();
    assert_eq!(f.stored("items", item).await.0.as_deref(), Some("25"));
}
