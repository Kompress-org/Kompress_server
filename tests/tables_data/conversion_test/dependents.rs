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
    let reader = posted.affected_records.iter().find(|row| row.table_name == "invoices").unwrap();
    assert_eq!((reader.id, reader.row_revision), (invoice, revision));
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
