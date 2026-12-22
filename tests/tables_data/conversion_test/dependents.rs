use super::*;
use super::scripts::{script, total};
use common::proto::kompress::table_definition::{LedgerPostingDefinition, LedgerPostingDirection};
use common::proto::kompress::table_structure::GetTableImportDescriptorRequest;

async fn read(f: &Fixture, table: &str, id: i64) -> HashMap<String, String> {
    server::tables_data::get_table_data(&f.pool, GetTableDataRequest {
        profile_name: f.profile.clone(), table_name: table.into(), id,
    }).await.unwrap().data
}

#[tokio::test]
#[serial_test::serial(db)]
async fn only_frozen_lines_using_the_formula_block_an_owner_edit() {
    use common::proto::kompress::table_definition::{LinkMode, LinkedValueDefinition};

    let f = Fixture::new().await;
    let fee = ColumnDefinition { name: "Fee".into(), ..total() };
    let freight = ColumnDefinition { name: "Freight".into(), ..total() };
    f.create("quotes", vec![fee, freight]).await.unwrap();
    let shown = ColumnDefinition {
        name: "Shown fee".into(),
        linked_value: Some(LinkedValueDefinition {
            link_column: "Invoice".into(), source_column: "Fee".into(),
            mode: LinkMode::Lookup.into(), overridable: false,
        }),
        ..Default::default()
    };
    inherited::owned_columns(&f, "items", "quotes", vec![shown, total()]).await.unwrap();
    let eur = |amount: &str| money_cell(amount, "EUR");
    let (owner, _) = f.post("quotes", vec![("Fee", eur("1.00")), ("Freight", eur("2.00"))]).await.unwrap();
    let (old, revision) = f.post("items", vec![("Invoice", link(owner))]).await.unwrap();
    script(&f, "items", r#"(money-add (steel_get_column "Invoice" "Freight") (steel_get_column "Shown fee"))"#).await;
    let (new, _) = f.post("items", vec![("Invoice", link(owner))]).await.unwrap();
    server::tables_data::freeze_row(&f.pool, &f.profile, "items", old, revision, Some(f.actor), "Checked").await.unwrap();

    let before = read(&f, "items", old).await;
    let revision = read(&f, "quotes", owner).await["row_revision"].parse().unwrap();
    let revision = f.put("quotes", owner, revision, vec![("Freight", eur("4.00"))]).await.unwrap();
    f.put("quotes", owner, revision, vec![("Fee", eur("3.00"))]).await.unwrap();
    assert_eq!(read(&f, "items", old).await, before);
    let line = read(&f, "items", new).await;
    assert_eq!(line["Total"], "7.00");
    server::tables_data::freeze_row(
        &f.pool, &f.profile, "items", new, line["row_revision"].parse().unwrap(), Some(f.actor), "Checked",
    ).await.unwrap();
    let revision = read(&f, "quotes", owner).await["row_revision"].parse().unwrap();
    for name in ["Freight", "Fee"] {
        let error = f.put("quotes", owner, revision, vec![(name, eur("5.00"))]).await.unwrap_err();
        assert_eq!(message_key(&error), "server-calculation-owned-held", "{error:?}");
        assert!(error.message().contains(&format!("#{new}")), "{error:?}");
    }
}

#[tokio::test]
#[serial_test::serial(db)]
async fn import_settles_one_invoice_once_then_posts_the_final_balance_script() {
    let f = Fixture::new().await;
    f.grant_rates().await;
    let balance = || ColumnDefinition { name: "Balance".into(), quantity_ledger: true, ..total() };
    f.create("books", vec![column("Label", "text"), balance()]).await.unwrap();
    let (book, _) = f.post("books", vec![("Label", text("Income"))]).await.unwrap();

    f.create("accounts", vec![column("Book", "link(books)"), balance(), total()]).await.unwrap();
    script(&f, "accounts", r#"(quantity-add "Book" "Balance" (steel_get_column "Balance"))"#).await;
    let (account, _) = f.post("accounts", vec![("Book", link(book))]).await.unwrap();

    let mut invoice_total = total();
    invoice_total.ledger_postings.push(LedgerPostingDefinition {
        link_column: "Account".into(), target_column: "Balance".into(),
        date_column: String::new(), direction: LedgerPostingDirection::Add.into(),
    });
    f.create("quotes", vec![column("Account", "link(accounts)"), invoice_total]).await.unwrap();
    inherited::owned(&f, "items", rate("Sale", "USD", "EUR")).await.unwrap();
    script(&f, "quotes", r#"(steel_related_aggregate "sum" "items" "Price in EUR" "items")"#).await;
    let (invoice, revision) = f.post("quotes", vec![("Account", link(account))]).await.unwrap();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let descriptor = server::table_structure::get_table_import_descriptor(
        &f.pool, GetTableImportDescriptorRequest { profile_name: f.profile.clone(), table_name: "items".into() },
    ).await.unwrap();
    let import_id = f.service.begin_table_data_import(authorized(f.actor, BeginTableDataImportRequest {
        profile_name: f.profile.clone(),
    })).await.unwrap().into_inner().import_id;
    let rows = ["11.00", "22.00", "33.00"].into_iter().map(|price| {
        let mut data = quote_row(price);
        data.push(("Invoice", link(invoice)));
        TableDataImportRow { data: f.row("items", data).data, ..Default::default() }
    }).collect();
    f.service.stage_table_data_import(authorized(f.actor, StageTableDataImportRequest {
        import_id: import_id.clone(), table_name: "items".into(), rows,
        expected_table_revision: descriptor.table_revision,
    })).await.unwrap();
    let committed = f.service.commit_table_data_import(authorized(f.actor, CommitTableDataImportRequest {
        import_id,
    })).await.unwrap().into_inner();

    assert_eq!(committed.inserted_rows, 3);
    let invoices = committed.affected_records.iter().filter(|row| row.table_name == "quotes").collect::<Vec<_>>();
    assert_eq!(invoices.len(), 1);
    assert_eq!(invoices[0].id, invoice);
    assert_eq!(invoices[0].row_revision, revision + 1);
    assert_eq!(read(&f, "quotes", invoice).await["Total"], "60.00");
    let account_row = read(&f, "accounts", account).await;
    assert_eq!(account_row["Balance"], "60.00");
    assert_eq!(account_row["Total"], "60.00");
    assert_eq!(read(&f, "books", book).await["Balance"], "60.00");
    for (name, id) in [("accounts", account), ("books", book)] {
        let row = committed.affected_records.iter().find(|row| row.table_name == name && row.id == id).unwrap();
        assert_eq!(row.row_revision.to_string(), read(&f, name, id).await["row_revision"]);
    }
}

#[tokio::test]
#[serial_test::serial(db)]
async fn live_reader_refresh_has_the_unchanged_revision_and_both_totals_in_review() {
    use common::proto::kompress::tables_data::RecordChangeReview;

    let f = Fixture::new().await;
    f.create("invoices", vec![column("Label", "text"), total()]).await.unwrap();
    f.create("payments", vec![
        column("Invoice", "link(invoices)"),
        ColumnDefinition { name: "Amount".into(), ..total() },
    ]).await.unwrap();
    script(&f, "invoices", r#"(steel_related_aggregate "sum" "payments" "Amount" "payments")"#).await;
    let (invoice, revision) = f.post("invoices", vec![("Label", text("A"))]).await.unwrap();
    let payment = f.row("payments", vec![("Invoice", link(invoice)), ("Amount", money_cell("11.00", "EUR"))]);
    let posted = f.service.post_table_data(new_operation(f.actor, payment)).await.unwrap().into_inner();
    // An ordinary save leaves its readers to the change notice.
    assert!(posted.affected_records.iter().all(|row| row.table_name != "invoices"));
    let change = PutTableDataConfirmedRequest {
        update: Some(PutTableDataRequest {
            profile_name: f.profile.clone(), table_name: "payments".into(), id: posted.inserted_id,
            expected_revision: posted.row_revision,
            data: f.row("payments", vec![("Amount", money_cell("22.00", "EUR"))]).data,
        }),
        change_review: Some(RecordChangeReview::default()),
        ..Default::default()
    };
    let preview = f.service.preview_record_change(authorized(f.actor, change.clone())).await.unwrap().into_inner();
    let reader = preview.affected_records.iter().find(|row| row.table_name == "invoices").unwrap();
    assert_eq!((reader.id, reader.row_revision), (invoice, revision));
    let total = reader.changes.iter().find(|change| change.column == "Total").unwrap();
    assert_eq!(total.before, Some(money_cell("11.00", "EUR")));
    assert_eq!(total.after, Some(money_cell("22.00", "EUR")));
    assert_eq!(read(&f, "invoices", invoice).await["Total"], "11.00");
    let confirmed = PutTableDataConfirmedRequest {
        change_review: Some(RecordChangeReview { preview_token: preview.preview_token, ..Default::default() }),
        ..change
    };
    f.service.put_table_data_confirmed(authorized(f.actor, confirmed)).await.unwrap();
    let updated = read(&f, "invoices", invoice).await;
    assert_eq!(updated["Total"], "22.00");
    assert_eq!(updated["row_revision"], revision.to_string());
}

#[tokio::test]
#[serial_test::serial(db)]
async fn a_payment_tells_an_open_invoice_to_read_its_total_again() {
    use common::proto::kompress::tables_data::{RecordChangeKind, WatchRecordChangesRequest};
    use std::time::Duration;
    use tokio_stream::StreamExt;

    let f = Fixture::new().await;
    f.create("invoices", vec![column("Label", "text"), total()]).await.unwrap();
    f.create("payments", vec![
        column("Invoice", "link(invoices)"),
        ColumnDefinition { name: "Amount".into(), ..total() },
    ]).await.unwrap();
    script(&f, "invoices", r#"(steel_related_aggregate "sum" "payments" "Amount" "payments")"#).await;
    let (invoice, _) = f.post("invoices", vec![("Label", text("A"))]).await.unwrap();

    if std::env::var("JWT_SECRET").is_err() {
        // Every test that signs a session in this binary writes the same value.
        unsafe { std::env::set_var("JWT_SECRET", "integration-test-secret") };
    }
    let _ = server::auth::jwt::init_jwt();
    let session = server::connection_management::sessions::issue(&f.pool, f.actor, 0, None).await.unwrap();
    let mut request = authorized(f.actor, WatchRecordChangesRequest { profile_name: f.profile.clone() });
    request.metadata_mut().insert("authorization", format!("Bearer {}", session.access_token).parse().unwrap());
    let mut notices = f.service.watch_record_changes(request).await.unwrap().into_inner();
    let mut next = async || {
        tokio::time::timeout(Duration::from_secs(10), notices.next()).await.unwrap().unwrap().unwrap()
    };
    assert_eq!(next().await.kind, RecordChangeKind::Resync as i32);

    f.post("payments", vec![("Invoice", link(invoice)), ("Amount", money_cell("11.00", "EUR"))]).await.unwrap();
    let mut changed = Vec::new();
    while changed.len() < 2 {
        let notice = next().await;
        changed.push((notice.table_name, notice.kind));
    }
    assert!(changed.contains(&("invoices".into(), RecordChangeKind::Table as i32)), "{changed:?}");
    assert!(changed.iter().any(|(table, _)| table == "payments"), "{changed:?}");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn a_widely_used_product_saves_without_reading_its_users_and_its_review_is_limited() {
    use common::proto::kompress::table_definition::{LinkMode, LinkedValueDefinition};

    let f = Fixture::new().await;
    let money = |name: &str| ColumnDefinition { name: name.into(), ..total() };
    f.create("products", vec![column("Label", "text"), money("Gross"), money("Due")]).await.unwrap();
    f.create("payments", vec![column("Product", "link(products)"), money("Paid")]).await.unwrap();
    scripts::formula(&f, "products", "Due", r#"(money-sub (steel_get_column "Gross")
        (steel_related_aggregate "sum" "payments" "Paid" "payments"))"#).await;
    let shown = ColumnDefinition {
        name: "Product label".into(),
        linked_value: Some(LinkedValueDefinition {
            link_column: "Product".into(), source_column: "Label".into(),
            mode: LinkMode::Lookup.into(), overridable: false,
        }),
        ..Default::default()
    };
    f.create("items", vec![column("Product", "link(products)"), shown]).await.unwrap();
    let (product, revision) = f.post("products", vec![("Label", text("Old")), ("Gross", money_cell("20.00", "EUR"))]).await.unwrap();
    f.post("payments", vec![("Product", link(product)), ("Paid", money_cell("5.00", "EUR"))]).await.unwrap();
    for _ in 0..53 {
        f.post("items", vec![("Product", link(product))]).await.unwrap();
    }
    let change = |expected_revision, label: &str| PutTableDataRequest {
        profile_name: f.profile.clone(), table_name: "products".into(), id: product, expected_revision,
        data: f.row("products", vec![("Label", text(label))]).data,
    };
    let saved = f.service.put_table_data(authorized(f.actor, change(revision, "New"))).await.unwrap().into_inner();
    assert!(saved.affected_records.iter().all(|row| row.table_name != "items"));

    let mut update = change(saved.row_revision, "Newest");
    update.data.insert("Gross".into(), money_cell("25.00", "EUR").into());
    let review = PutTableDataConfirmedRequest {
        update: Some(update),
        change_review: Some(RecordChangeReview::default()),
        ..Default::default()
    };
    let preview = f.preview(&review).await.unwrap();
    let listed = preview.affected_records.iter().filter(|row| row.table_name == "items").collect::<Vec<_>>();
    assert_eq!((listed.len(), preview.unlisted_records), (50, 3));
    assert_eq!(listed[0].changes[0].after, Some(text("Newest")));
    let edited = preview.affected_records.iter().find(|row| row.table_name == "products" && row.id == product).unwrap();
    let due = edited.changes.iter().find(|change| change.column == "Due").unwrap();
    assert_eq!(due.before, Some(money_cell("15.00", "EUR")));
    assert_eq!(due.after, Some(money_cell("20.00", "EUR")));
    f.apply(review, preview).await.unwrap();
}

#[tokio::test]
#[serial_test::serial(db)]
async fn an_owned_insert_import_or_delete_cannot_replace_the_headers_scripted_rate() {
    use common::grpc_error::{ERROR_REASON_METADATA_KEY, RATE_REVIEW_REQUIRED_REASON};
    use common::proto::kompress::tables_data::DeleteTableDataRequest;
    use crate::common::integer_cell;

    let f = Fixture::new().await;
    f.grant_rates().await;
    f.quotes().await;
    inherited::owned_columns(&f, "items", "quotes", vec![column("Units", "int")]).await.unwrap();
    scripts::formula(&f, "quotes", "Sale rate mode",
        r#"(if (and (steel_related_exists "items" "items") (decimal-gt (steel_related_aggregate "sum" "items" "Units" "items") 0)) "manual" "ecb_for_date")"#).await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    f.custom("2026-10-30", "USD", "2.20").await;
    let mut row = quote_row("110");
    row.push(("Sale rate date", temporal_cell("2026-10-30")));
    let (invoice, _) = f.post("quotes", row).await.unwrap();
    let before = f.stored("quotes", invoice).await;
    assert_eq!(before.0.as_deref(), Some("100"));
    let item = |units| vec![("Invoice", link(invoice)), ("Units", integer_cell(units))];
    let refused = |error: tonic::Status| {
        assert_eq!(error.metadata().get(ERROR_REASON_METADATA_KEY).unwrap(), RATE_REVIEW_REQUIRED_REASON);
    };
    refused(f.post("items", item(1)).await.unwrap_err());
    let descriptor = server::table_structure::get_table_import_descriptor(
        &f.pool, GetTableImportDescriptorRequest { profile_name: f.profile.clone(), table_name: "items".into() },
    ).await.unwrap();
    let import_id = f.service.begin_table_data_import(authorized(f.actor, BeginTableDataImportRequest {
        profile_name: f.profile.clone(),
    })).await.unwrap().into_inner().import_id;
    f.service.stage_table_data_import(authorized(f.actor, StageTableDataImportRequest {
        import_id: import_id.clone(), table_name: "items".into(), expected_table_revision: descriptor.table_revision,
        rows: vec![TableDataImportRow { data: f.row("items", item(1)).data, ..Default::default() }],
    })).await.unwrap();
    refused(f.service.commit_table_data_import(authorized(f.actor, CommitTableDataImportRequest { import_id })).await.unwrap_err());
    assert_eq!(f.stored("quotes", invoice).await, before);

    let (line, revision) = f.post("items", item(0)).await.unwrap();
    let mut request = f.review(line, revision, vec![("Units", integer_cell(1))], &[]);
    request.update.as_mut().unwrap().table_name = "items".into();
    refused(f.service.put_table_data(authorized(f.actor, request.update.clone().unwrap())).await.unwrap_err());
    let preview = f.preview(&request).await.unwrap();
    let revision = f.apply(request, preview).await.unwrap();
    let after = f.stored("quotes", invoice).await;
    assert_eq!(after.0.as_deref(), Some("50"));
    refused(server::tables_data::delete_table_data(&f.pool, DeleteTableDataRequest {
        profile_name: f.profile.clone(), table_name: "items".into(), record_id: line, expected_revision: revision,
    }, &f.service.indexer_tx, Some(f.actor)).await.unwrap_err());
    assert_eq!(read(&f, "items", line).await["Units"], "1");
    assert_eq!(f.stored("quotes", invoice).await, after);
}
