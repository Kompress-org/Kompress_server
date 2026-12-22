//! Stored totals after every kind of write that can change what they are calculated from.
use super::*;
use common::proto::kompress::{
    table_definition::{LinkMode, LinkedValueDefinition},
};
use rust_decimal::Decimal as Number;
use rust_decimal_macros::dec;
use server::table_definition::{TableLifecyclePolicy, set_table_lifecycle_policy};
use tables_data_server::TablesData;
use tonic::Code;

pub(super) fn column(name: &str, ty: &str) -> ColumnDefinition {
    ColumnDefinition { name: name.into(), field_type: ty.into(), ..Default::default() }
}
fn linked(name: &str, link: &str, source: &str, mode: LinkMode) -> ColumnDefinition {
    ColumnDefinition {
        name: name.into(),
        linked_value: Some(LinkedValueDefinition {
            link_column: link.into(),
            source_column: source.into(),
            mode: mode as i32,
            overridable: mode == LinkMode::Copied,
        }),
        ..Default::default()
    }
}
/// Quotes in EUR with lines in the usual columns, and whatever else a test binds.
pub(super) fn quotes(more: &[(vat::Role, &str)]) -> vat::Document {
    let usual = [(Date, "Date"), (Amount, "Net"), (Rate, "Rate"), (Category, "Category")];
    let more = more.iter().copied();
    vat::Document {
        header: "quotes".into(),
        lines: "quotes_lines".into(),
        fixed_currency: "EUR".into(),
        columns: usual.into_iter()
            .filter(|(role, _)| !more.clone().any(|(other, _)| other == *role))
            .chain(more.clone())
            .map(|(role, name)| vat::Binding { role: role as i32, name: name.into() })
            .collect(),
        ..Default::default()
    }
}
pub(super) fn key(error: &Status) -> &str {
    error.metadata().get("kompress-message-key").and_then(|key| key.to_str().ok()).unwrap_or_default()
}
fn number(row: &GetTableDataResponse, column: &str) -> Option<Number> {
    row.data.get(column).filter(|text| !text.is_empty()).map(|text| text.parse().unwrap())
}
fn day(date: &str) -> Kind {
    Temporal(date.into())
}
fn decimal(value: &str) -> Kind {
    Decimal(value.into())
}
fn text(value: &str) -> Kind {
    Text(value.into())
}
impl Fixture {
    pub(super) async fn define(&self, name: &str, columns: Vec<ColumnDefinition>) {
        let request = PostTableDefinitionRequest {
            profile_name: self.profile.clone(),
            table_name: name.into(),
            columns,
            ..Default::default()
        };
        post_table_definition(&self.db, request).await.unwrap();
    }
    async fn delete(&self, table: &str, id: i64) -> Result<(), Status> {
        let (sender, _) = tokio::sync::mpsc::channel(10);
        let request = DeleteTableDataRequest {
            profile_name: self.profile.clone(),
            table_name: table.into(),
            record_id: id,
            expected_revision: self.revision(table, id).await,
        };
        server::tables_data::delete_table_data(&self.db, request, &sender, None).await.map(|_| ())
    }
    async fn revision(&self, table: &str, id: i64) -> i64 {
        self.get(table, id).await.data["row_revision"].parse().unwrap()
    }
    pub(super) async fn quote(&self, date: &str) -> i64 {
        self.post("quotes", vec![("Date", day(date))]).await.unwrap()
    }
    pub(super) async fn gross(&self, quote: i64) -> Option<Number> {
        number(&self.get("quotes", quote).await, "Gross")
    }
    async fn save_version(&self, table: &str, id: i64, actor: uuid::Uuid) -> i64 {
        let request = SaveRowVersionRequest {
            profile_name: self.profile.clone(),
            table_name: table.into(),
            id,
            expected_revision: self.revision(table, id).await,
        };
        server::tables_data::save_row_version(&self.db, request, actor).await.unwrap().saved_version
    }
    async fn copied(&self, line: i64, action: CopiedFieldAction, actor: uuid::Uuid) -> Result<(), Status> {
        let mut input = CopiedFieldsRequest {
            profile_name: self.profile.clone(),
            table_name: "quotes_lines".into(),
            id: line,
            expected_revision: self.revision("quotes_lines", line).await,
            selections: vec![CopiedFieldSelection { column: "Net".into(), action: action as i32 }],
            preview_token: String::new(),
        };
        input.preview_token =
            self.rows().preview_copied_fields(request(actor, input.clone())).await?.into_inner().preview_token;
        self.rows().apply_copied_fields(request(actor, input)).await.map(|_| ())
    }
    pub(super) async fn breakdown(&self, record_id: i64) -> vat::Breakdown {
        self.service.get_vat_breakdown(superadmin_request(vat::BreakdownRequest {
            profile_name: self.profile.clone(), header: "quotes".into(), record_id,
        })).await.unwrap().into_inner()
    }
    async fn own_lines(&self) {
        self.own("quotes_lines", "Owner").await;
    }
    async fn own(&self, table: &str, link: &str) {
        let revision = sqlx::query_scalar("SELECT row_revision FROM table_definitions WHERE id = $1")
            .bind(self.table_info(table).await.0)
            .fetch_one(&self.db)
            .await
            .unwrap();
        let policy = TableLifecyclePolicy { owner_link_column: Some(link.into()), ..Default::default() };
        set_table_lifecycle_policy(&self.db, &self.profile, table, policy, revision).await.unwrap();
    }

    async fn freeze(&self, quote: i64, frozen: bool, actor: uuid::Uuid) {
        let (db, profile, revision) = (&self.db, &self.profile, self.revision("quotes", quote).await);
        let result = if frozen {
            server::tables_data::freeze_row(db, profile, "quotes", quote, revision, Some(actor), "review").await.unwrap()
        } else {
            server::tables_data::unfreeze_row(db, profile, "quotes", quote, revision, Some(actor), "review").await.unwrap()
        };
        assert_eq!(result.row_revision, self.revision("quotes", quote).await);
    }
    async fn owner_move(&self, table: &str, id: i64, data: Vec<(&str, Kind)>, owner: OwnerDestination) -> PutTableDataConfirmedRequest {
        PutTableDataConfirmedRequest {
            update: Some(PutTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: table.into(),
                id,
                expected_revision: self.revision(table, id).await,
                data: common::cell_input::value_writes(data.into_iter().map(|(k, v)| (k.to_owned(), CellValue { kind: Some(v) }))),
            }),
            owner_move: Some(OwnerMoveReview { owner: Some(owner), ..Default::default() }),
            ..Default::default()
        }
    }

}

/// Lines copy their price from a product and read its rate and category as they are now.
async fn priced() -> Fixture {
    let f = Fixture::new().await;
    let goods = vec![column("Name", "text"), column("Price", "numeric"), column("Rate", "numeric"), column("Category", "text")];
    f.define("goods", goods).await;
    f.table("quotes", &[("Date", "date"), ("Note", "text")]).await;
    let lines = vec![
        column("Owner", "link(quotes)"),
        column("Product", "link(goods)"),
        linked("Net", "Product", "Price", LinkMode::Copied),
        linked("Rate", "Product", "Rate", LinkMode::Lookup),
        linked("Category", "Product", "Category", LinkMode::Lookup),
    ];
    f.define("quotes_lines", lines).await;
    f.enable(quotes(&[])).await;
    f
}
impl Fixture {
    async fn product(&self, price: &str, rate: &str) -> i64 {
        let row = vec![("Name", text("Item")), ("Price", decimal(price)), ("Rate", decimal(rate)), ("Category", text("S"))];
        self.post("goods", row).await.unwrap()
    }
    async fn sold(&self, quote: i64, product: i64) -> Result<i64, Status> {
        self.post("quotes_lines", vec![("Owner", link(quote)), ("Product", link(product))]).await
    }
}

#[tokio::test]
#[serial_test::serial]
async fn refreshing_or_resetting_a_copied_amount_updates_the_totals() {
    let f = priced().await;
    let actor = support::data_writer(&f.db, &f.profile).await;
    let (quote, product) = (f.quote("2025-01-01").await, f.product("10", "23").await);
    let line = f.sold(quote, product).await.unwrap();
    assert_eq!(f.gross(quote).await, Some(dec!(12.30)));
    f.edit("goods", product, "Price", decimal("20")).await.unwrap();
    assert_eq!(f.gross(quote).await, Some(dec!(12.30)));
    f.copied(line, CopiedFieldAction::Refresh, actor).await.unwrap();
    assert_eq!(f.gross(quote).await, Some(dec!(24.60)));
    f.rows().put_table_data(request(actor, PutTableDataRequest {
        profile_name: f.profile.clone(), table_name: "quotes_lines".into(), id: line,
        expected_revision: f.revision("quotes_lines", line).await,
        data: [("Net".into(), support::manual_cell(support::decimal_cell("5")))].into_iter().collect(),
    })).await.unwrap();
    assert_eq!(f.gross(quote).await, Some(dec!(6.15)));
    f.copied(line, CopiedFieldAction::ResetOverride, actor).await.unwrap();
    assert_eq!(f.gross(quote).await, Some(dec!(24.60)));
}

#[tokio::test]
#[serial_test::serial]
async fn a_converted_amount_waits_for_its_rate_and_then_counts() {
    use common::proto::kompress::table_definition::ConversionDefinition;
    let f = Fixture::new().await;
    support::configure_rate_sources_fixture(&f.db, &f.profile).await;
    f.table("quotes", &[("Date", "date")]).await;
    let price = ColumnDefinition {
        currency: "USD".into(),
        conversion: Some(ConversionDefinition {
            target_currency: "EUR".into(),
            date_column: "Day".into(),
            ..Default::default()
        }),
        ..column("Price", "money")
    };
    let day_column = ColumnDefinition { required: true, ..column("Day", "date") };
    let columns = vec![column("Owner", "link(quotes)"), day_column, price, column("Rate", "numeric"), column("Category", "text")];
    f.define("quotes_lines", columns).await;
    f.enable(quotes(&[(Amount, "Price in EUR")])).await;
    let quote = f.quote("2026-11-02").await;
    let usd = common::iso_money::money_from_strings("USD", "110").unwrap();
    let row = vec![
        ("Owner", link(quote)),
        ("Day", day("2026-11-02")),
        ("Price", Money(common::iso_money::money_to_proto(&usd))),
        ("Rate", decimal("23")),
        ("Category", text("S")),
    ];
    let line = f.post("quotes_lines", row).await.unwrap();
    assert_eq!(f.gross(quote).await, None);
    support::published_rate_fixture(&f.db, "2026-10-30", "USD", "1.10").await;
    let actor = support::data_writer(&f.db, &f.profile).await;
    f.rows().put_table_data(request(actor, PutTableDataRequest {
        profile_name: f.profile.clone(), table_name: "quotes_lines".into(), id: line,
        expected_revision: f.revision("quotes_lines", line).await, data: Default::default(),
    })).await.unwrap();
    assert_eq!(f.gross(quote).await, Some(dec!(123)));
}


mod issue {
    use super::*;
    use server::documents::{DocumentDataSnapshotRow, DocumentFormat, FinalizeDocumentInput, finalize_document, list_documents};

    struct Issued {
        f: Fixture,
        template: String,
        admin: uuid::Uuid,
    }
    impl Issued {
        async fn new() -> Self {
            let f = Fixture::new().await;
            enable_profile_modules(&f.db, &f.profile, &[DocumentFormat::PlainText.module_id()]).await;
            let template = format!("quote_{}", uuid::Uuid::new_v4().simple());
            let source = "{{gross}} {{#taxes}}{{category}} {{vat}} {{/taxes}}";
            install_template(&f, &template, DocumentFormat::PlainText, source, common::text_template::VERSION).await;
            f.enable(preset_binding("quotes", "items", "taxes")).await;
            let admin = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'").fetch_one(&f.db).await.unwrap();
            Self { f, template, admin }
        }
        async fn quote(&self) -> i64 {
            self.f.post("quotes", vec![("Issue date", day("2025-01-01")), ("Currency code", text("EUR"))]).await.unwrap()
        }
        async fn item(&self, quote: i64, amount: &str) -> i64 {
            let row = vec![
                ("Invoice", link(quote)),
                ("Line amount", decimal(amount)),
                ("VAT category", text("S")),
                ("VAT rate", decimal("23")),
            ];
            self.f.post("items", row).await.unwrap()
        }
        async fn draft(&self, quote: i64) -> DocumentDataSnapshotRow {
            list_documents(&self.f.db, &self.f.profile, Some(&self.template), None, None, Some(quote), 1).await.unwrap().remove(0)
        }
        async fn finalize(&self, draft: &DocumentDataSnapshotRow) -> Result<(), Status> {
            let input = FinalizeDocumentInput {
                profile_name: self.f.profile.clone(),
                document_run_id: draft.document_run_id,
                expected_version_number: draft.version_number,
            };
            let done = finalize_document(&self.f.db, input, self.admin, None).await;
            done.map(|_| ()).map_err(|error| error.downcast::<Status>().unwrap())
        }
    }

    #[tokio::test]
    async fn only_a_document_with_lines_and_correct_totals_is_issued() {
        let t = Issued::new().await;
        let quote = t.quote().await;
        assert_eq!(number(&t.f.get("quotes", quote).await, "Payable amount"), None);
        let error = t.finalize(&t.draft(quote).await).await.unwrap_err();
        assert_eq!(key(&error), "server-vat-no-lines");

        t.item(quote, "1").await;
        t.finalize(&t.draft(quote).await).await.unwrap();
    }

    #[tokio::test]
    async fn opening_and_issuing_recheck_the_rates_and_replace_stale_review_data() {
        let t = Issued::new().await;
        let quote = t.quote().await;
        t.item(quote, "10").await;
        let reviewed = t.draft(quote).await;
        t.f.edit("sadzby_dph", 1, "Rate", decimal("24")).await.unwrap();
        assert_eq!(t.f.breakdown(quote).await.problem.unwrap().message_key, "server-vat-invalid-rate");
        // Reading the explanation does not write anything.
        assert_eq!(number(&t.f.get("quotes", quote).await, "Payable amount"), Some(dec!(12.30)));
        let opened = server::documents::refresh_document_draft(&t.f.db, FinalizeDocumentInput {
            profile_name: t.f.profile.clone(),
            document_run_id: reviewed.document_run_id,
            expected_version_number: reviewed.version_number,
        }, None, Some(t.admin)).await.unwrap();
        assert_ne!(opened.data, reviewed.data);
        assert_eq!(number(&t.f.get("quotes", quote).await, "Payable amount"), None);
        assert_eq!(key(&t.finalize(&opened).await.unwrap_err()), "server-vat-invalid-rate");

        t.f.edit("sadzby_dph", 1, "Rate", decimal("23")).await.unwrap();
        assert_eq!(key(&t.finalize(&opened).await.unwrap_err()), "server-document-review-again");
        let replacement = t.draft(quote).await;
        assert_eq!(replacement.data, reviewed.data);
        assert!(replacement.version_number > opened.version_number);
        t.finalize(&replacement).await.unwrap();
    }

    #[tokio::test]
    async fn issuing_and_editing_the_same_document_do_not_wait_for_each_other() {
        let t = Issued::new().await;
        let mut successes = 0;
        for round in 0..15 {
            let quote = t.quote().await;
            let line = t.item(quote, "10").await;
            let draft = t.draft(quote).await;
            // The edit comes a little later each time, so both of them win some rounds.
            let edit = async {
                tokio::time::sleep(std::time::Duration::from_millis(20 * round)).await;
                t.f.edit("items", line, "Line amount", decimal("20")).await
            };
            let both = async { tokio::join!(t.finalize(&draft), edit) };
            let (issued, edited) =
                tokio::time::timeout(std::time::Duration::from_secs(30), both).await.expect("issuing and editing deadlocked");
            if let Err(stale) = edited {
                // Issuing can advance the line version between the read and the edit.
                assert_eq!(key(&stale), "server-detail-f1dcff514235");
                assert!(issued.is_ok());
                t.f.edit("items", line, "Line amount", decimal("20")).await.unwrap();
            }
            if issued.is_ok() {
                successes += 1;
                let run = draft.document_run_id;
                let frozen = server::documents::get_latest_snapshot_for_run(&t.f.db, &t.f.profile, run).await.unwrap().unwrap();
                assert_eq!(frozen.data["gross"], draft.data["gross"], "round {round}");
            }
            assert_eq!(number(&t.f.get("quotes", quote).await, "Payable amount"), Some(dec!(24.60)), "round {round}");
        }
        assert!(successes > 0, "no document was issued");
    }

    #[tokio::test]
    async fn a_document_that_failed_is_not_issued_and_the_refusal_says_why() {
        let t = Issued::new().await;
        let quote = t.quote().await;
        let line = t.item(quote, "10").await;
        t.f.edit("items", line, "VAT rate", decimal("20")).await.unwrap();
        assert_eq!(number(&t.f.get("quotes", quote).await, "Payable amount"), None);

        t.f.edit("quotes", quote, "Note", text("Reviewed")).await.unwrap();
        let error = t.finalize(&t.draft(quote).await).await.unwrap_err();
        assert_eq!((error.code(), key(&error)), (Code::FailedPrecondition, "server-vat-invalid-rate"));
        t.f.edit("items", line, "VAT rate", decimal("23")).await.unwrap();
        t.finalize(&t.draft(quote).await).await.unwrap();
    }
}

#[tokio::test]
#[serial_test::serial]
async fn restoring_or_duplicating_a_document_with_its_lines_calculates_it_again() {
    let f = Fixture::new().await;
    let document = f.family("quotes").await;
    f.own_lines().await;
    f.enable(document).await;
    let actor = support::data_writer(&f.db, &f.profile).await;
    let quote = f.quote("2025-01-01").await;
    let (kept, removed) = (f.line(quote, "10", "23").await.unwrap(), f.line(quote, "20", "5").await.unwrap());
    let version = f.save_version("quotes", quote, actor).await;
    f.edit("quotes_lines", kept, "Net", decimal("11")).await.unwrap();
    f.delete("quotes_lines", removed).await.unwrap();
    assert_eq!(f.gross(quote).await, Some(dec!(13.53)));

    let mut input = RowRestoreRequest {
        profile_name: f.profile.clone(),
        table_name: "quotes".into(),
        id: quote,
        version,
        include_owned: true,
        ..Default::default()
    };
    let preview = f.rows().preview_row_restore(request(actor, input.clone())).await.unwrap().into_inner();
    assert!(preview.items.iter().all(|item| item.table_name == "quotes_lines"), "{:?}", preview.items);
    input.item_decisions = preview.items.iter()
        .filter(|item| item.choices.contains(&(RowRestoreAction::Recreate as i32)))
        .map(|item| RowRestoreDecision { key: item.decision_key.clone(), action: RowRestoreAction::Recreate as i32 })
        .collect();
    assert_eq!(input.item_decisions.len(), 1);
    input.preview_token =
        f.rows().preview_row_restore(request(actor, input.clone())).await.unwrap().into_inner().preview_token;
    f.rows().restore_row_version(request(actor, input)).await.unwrap();
    assert_eq!(f.gross(quote).await, Some(dec!(33.30)));

    let mut input = RecordDuplicateRequest {
        profile_name: f.profile.clone(),
        table_name: "quotes".into(),
        id: quote,
        expected_revision: f.revision("quotes", quote).await,
        ..Default::default()
    };
    input.preview_token =
        f.rows().preview_record_duplicate(request(actor, input.clone())).await.unwrap().into_inner().preview_token;
    let mut confirmed = request(actor, input);
    let now = jiff::Timestamp::now().to_string();
    confirmed.metadata_mut().insert("idempotency-key", uuid::Uuid::new_v4().to_string().parse().unwrap());
    confirmed.metadata_mut().insert("operation-created-at", now.parse().unwrap());
    let copy = f.rows().duplicate_record(confirmed).await.unwrap().into_inner().new_id;
    assert_eq!(f.gross(copy).await, Some(dec!(33.30)));
    let returned: i64 = sqlx::query_scalar(
        "SELECT row_revision FROM table_data_post_idempotency WHERE profile_name = $1 AND table_name = 'quotes' AND inserted_id = $2",
    )
    .bind(&f.profile)
    .bind(copy)
    .fetch_one(&f.db)
    .await
    .unwrap();
    assert_eq!(returned, f.revision("quotes", copy).await);
}

#[tokio::test]
#[serial_test::serial]
async fn moving_a_document_returns_its_revision_after_the_calculation() {
    let f = Fixture::new().await;
    f.table("folders", &[("Name", "text")]).await;
    f.table("quotes", &[("Date", "date"), ("Folder", "link(folders)")]).await;
    f.table("quotes_lines", &[("Owner", "link(quotes)"), ("Net", "numeric"), ("Rate", "numeric"), ("Category", "text")]).await;
    f.own("quotes", "Folder").await;
    f.enable(quotes(&[])).await;
    let actor = support::data_writer(&f.db, &f.profile).await;
    let from = f.post("folders", vec![("Name", text("Drafts"))]).await.unwrap();
    let to = f.post("folders", vec![("Name", text("Sent"))]).await.unwrap();
    let quote = f.post("quotes", vec![("Folder", link(from))]).await.unwrap();
    f.line(quote, "10", "23").await.unwrap();
    assert_eq!(f.gross(quote).await, None);

    let owner = OwnerDestination { id: to, revision: f.revision("folders", to).await };
    let mut input = f.owner_move("quotes", quote, vec![("Folder", link(to)), ("Date", day("2025-01-01"))], owner).await;
    let preview = f.rows().preview_owner_move(request(actor, input.clone())).await.unwrap().into_inner();
    let gross = preview.changes.iter().find(|change| change.column == "Gross").expect("the preview shows the new total");
    assert_eq!(gross.after, euros("12.30"));
    input.owner_move.as_mut().unwrap().preview_token = preview.preview_token;
    let moved = f.rows().put_table_data_confirmed(request(actor, input)).await.unwrap().into_inner();
    assert_eq!(moved.row_revision, f.revision("quotes", quote).await);
    assert_eq!(f.gross(quote).await, Some(dec!(12.30)));
}

fn euros(amount: &str) -> Option<CellValue> {
    let money = common::iso_money::money_from_strings("EUR", amount).unwrap();
    Some(CellValue { kind: Some(Money(common::iso_money::money_to_proto(&money))) })
}

#[tokio::test]
#[serial_test::serial]
async fn a_saved_version_holds_the_totals_and_the_summary_of_the_same_moment() {
    let f = Fixture::new().await;
    f.enable(f.family("quotes").await).await;
    let actor = support::data_writer(&f.db, &f.profile).await;
    let quote = f.quote("2025-01-01").await;
    let line = f.line(quote, "10", "23").await.unwrap();
    let version = f.save_version("quotes", quote, actor).await;
    f.edit("quotes_lines", line, "Net", decimal("20")).await.unwrap();
    f.edit("quotes_lines", line, "Rate", decimal("5")).await.unwrap();

    let saved = async |table: &str, id: i64, version: i64| {
        let input = GetTableDataVersionRequest { profile_name: f.profile.clone(), table_name: table.into(), id, version };
        f.rows().get_table_data_version(request(actor, input)).await.unwrap().into_inner()
    };
    let document = saved("quotes", quote, version).await;
    assert_eq!(number(&document, "Gross"), Some(dec!(12.30)));
    let groups = document.owned_children.unwrap().groups;
    let summary = &groups.iter().find(|group| group.table_name == "quotes_vat").unwrap().rows;
    assert_eq!(summary.len(), 1);
    let row = saved("quotes_vat", summary[0].id, summary[0].version).await;
    assert_eq!((number(&row, "Base"), number(&row, "VAT")), (Some(dec!(10)), Some(dec!(2.30))));
}


#[tokio::test]
async fn reference_invoice_rounds_once_per_rate_and_reviews_exact_tax() {
    let f = Fixture::new().await;
    let document = f.family("quotes").await;
    f.own_lines().await;
    f.enable(document).await;
    let id = f.quote("2025-01-01").await;
    f.line(id, "39", "23").await.unwrap();
    f.line(id, "0.10", "5").await.unwrap();
    f.line(id, "13.15", "5.00").await.unwrap();
    f.post("quotes_lines", vec![
        ("Owner", link(id)), ("Net", decimal("20")), ("Rate", decimal("0")), ("Category", text("Z")),
    ]).await.unwrap();
    let revision = f.revision("quotes", id).await;
    let result = f.breakdown(id).await;
    assert_eq!(result.rates.len(), 3);
    let low = result.rates.iter().find(|row| row.rate == "5").unwrap();
    assert_eq!(low.base.as_ref().unwrap().amount, "13.25");
    assert_eq!(low.exact_tax, "0.6625");
    assert_eq!(result.rates.iter().find(|row| row.rate == "0").unwrap().exact_tax, "0.00");
    assert_eq!(low.tax.as_ref().unwrap().amount, "0.66");
    let header = f.get("quotes", id).await;
    for (field, amount, expected) in [("Net", result.net, "72.25"), ("VAT", result.tax, "9.63"), ("Gross", result.gross, "81.88")] {
        let amount = amount.unwrap();
        assert_eq!(amount.currency, "EUR");
        assert_eq!(amount.amount, expected);
        assert_eq!(header.data[field], expected);
    }
    assert_eq!(f.revision("quotes", id).await, revision);
}

#[tokio::test]
#[serial_test::serial]
async fn shared_order_moves_and_concurrent_line_edits_leave_locked_invoice_unchanged() {
    let f = Fixture::new().await;
    f.table("orders", &[("Name", "text")]).await;
    f.table("quotes", &[("Date", "date"), ("Order", "link(orders)")]).await;
    f.table("quotes_lines", &[("Job", "link(orders)"), ("Net", "numeric"), ("Rate", "numeric"), ("Category", "text")]).await;
    f.enable(quotes(&[])).await;
    let actor = support::data_writer(&f.db, &f.profile).await;
    let first = f.post("orders", vec![("Name", text("A"))]).await.unwrap();
    let second = f.post("orders", vec![("Name", text("B"))]).await.unwrap();
    let invoice = |job| f.post("quotes", vec![("Date", day("2025-01-01")), ("Order", link(job))]);
    let item = |job, amount: &'static str| f.post("quotes_lines", vec![
        ("Job", link(job)), ("Net", decimal(amount)), ("Rate", decimal("5")),
    ]);
    let a = item(first, "13.25").await.unwrap();
    let locked = invoice(first).await.unwrap();
    let draft = invoice(first).await.unwrap();
    let other = invoice(second).await.unwrap();
    let reviewed = f.breakdown(locked).await;
    assert_eq!(reviewed.rates[0].exact_tax, "0.6625");
    f.freeze(locked, true, actor).await;
    let revision = f.revision("quotes", locked).await;
    let b = item(first, "1").await.unwrap();
    assert_eq!(f.gross(draft).await, Some(dec!(14.96)));
    let (left, right) = tokio::join!(
        f.edit("quotes_lines", a, "Net", decimal("20")),
        f.edit("quotes_lines", b, "Net", decimal("30")),
    );
    left.unwrap();
    right.unwrap();
    assert_eq!(f.gross(draft).await, Some(dec!(52.50)));
    f.edit("quotes_lines", a, "Job", link(second)).await.unwrap();
    assert_eq!(f.gross(draft).await, Some(dec!(31.50)));
    assert_eq!(f.gross(other).await, Some(dec!(21)));
    f.delete("quotes_lines", b).await.unwrap();
    assert_eq!(f.gross(draft).await, None);
    f.edit("quotes", draft, "Order", link(second)).await.unwrap();
    assert_eq!(f.gross(draft).await, Some(dec!(21)));
    f.edit("sadzby_dph", 3, "Rate", decimal("6")).await.unwrap();
    assert_eq!(f.breakdown(locked).await, reviewed);
    assert_eq!(f.gross(locked).await, Some(dec!(13.91)));
    assert_eq!(f.revision("quotes", locked).await, revision);
    f.freeze(locked, false, actor).await;
    assert_eq!(f.gross(locked).await, None);
}

#[tokio::test]
async fn concurrent_owned_edits_keep_both_lines() {
    let f = Fixture::new().await;
    let document = f.family("quotes").await;
    f.own_lines().await;
    f.enable(document).await;
    let quote = f.quote("2025-01-01").await;
    let a = f.line(quote, "1", "23").await.unwrap();
    let b = f.line(quote, "2", "23").await.unwrap();
    let (left, right) = tokio::join!(
        f.edit("quotes_lines", a, "Net", decimal("10")),
        f.edit("quotes_lines", b, "Net", decimal("20")),
    );
    left.unwrap();
    right.unwrap();
    assert_eq!(f.gross(quote).await, Some(dec!(36.90)));
}

#[tokio::test]
async fn unfinished_lines_save_and_clear_all_stored_values_until_corrected() {
    let f = Fixture::new().await;
    f.enable(f.family("quotes").await).await;
    let id = f.quote("2025-01-01").await;
    f.line(id, "10", "23").await.unwrap();
    for (field, key, values) in [
        ("Rate", "server-vat-incomplete", vec![("Net", decimal("1")), ("Category", text("S"))]),
        ("Category", "server-vat-incomplete", vec![("Net", decimal("1")), ("Rate", decimal("0"))]),
        ("Net", "server-vat-incomplete", vec![("Rate", decimal("23")), ("Category", text("S"))]),
        ("Net", "server-vat-rounding", vec![("Net", decimal("1.234")), ("Rate", decimal("23"))]),
    ] {
        let line = f.post("quotes_lines", [vec![("Owner", link(id))], values].concat()).await.unwrap();
        let response = f.breakdown(id).await;
        assert!(response.rates.is_empty() && response.net.is_none() && response.tax.is_none() && response.gross.is_none());
        let problem = response.problem.unwrap();
        assert_eq!(problem.message_key, key);
        assert_eq!(problem.message_args["field"], format!("quotes_lines.{field}"));
        let header = f.get("quotes", id).await;
        for total in ["Net", "VAT", "Gross"] {
            assert_eq!(number(&header, total), None);
        }
        let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            r#"SELECT COUNT(*) FROM "{}".quotes_vat WHERE NOT deleted"#, f.profile
        ))).fetch_one(&f.db).await.unwrap();
        assert_eq!(count, 0);
        f.delete("quotes_lines", line).await.unwrap();
        assert_eq!(f.gross(id).await, Some(dec!(12.30)));
    }
}

#[tokio::test]
async fn mixed_currency_is_saved_without_relabelling_the_amount() {
    use common::proto::kompress::{common::CurrencyFill, table_definition::RowCurrencyDefinition};
    let f = Fixture::new().await;
    f.table("quotes", &[("Date", "date")]).await;
    let money = ColumnDefinition {
        row_currency: Some(RowCurrencyDefinition {
            column: "Currency".into(), fill: CurrencyFill::Manual as i32, ..Default::default()
        }),
        ..column("Net", "money")
    };
    f.define("quotes_lines", vec![column("Owner", "link(quotes)"), money, column("Rate", "numeric"), column("Category", "text")]).await;
    f.enable(quotes(&[])).await;
    let id = f.quote("2025-01-01").await;
    for currency in ["EUR", "USD"] {
        f.post("quotes_lines", vec![
            ("Owner", link(id)), ("Net", support::money_cell("10", currency).kind.unwrap()),
            ("Currency", text(currency)), ("Rate", decimal("23")), ("Category", text("S")),
        ]).await.unwrap();
        if currency == "EUR" { assert_eq!(f.gross(id).await, Some(dec!(12.30))); }
    }
    assert_eq!(f.gross(id).await, None);
    assert_eq!(f.breakdown(id).await.problem.unwrap().message_key, "server-vat-mixed");
}

#[tokio::test]
async fn zero_categories_keep_their_own_reasons_and_outside_scope_has_no_percent() {
    let f = Fixture::new().await;
    f.enable(f.family("quotes").await).await;
    let id = f.quote("2025-01-01").await;
    for code in ["AE", "E", "Z", "O", "K", "G"] {
        let mut row = vec![("Owner", link(id)), ("Net", decimal("1")), ("Category", text(code))];
        if code != "O" { row.push(("Rate", decimal("0"))); }
        f.post("quotes_lines", row).await.unwrap();
    }
    let result = f.breakdown(id).await;
    assert_eq!(result.rates.len(), 6);
    for row in result.rates {
        assert_eq!(row.rate, if row.category == "O" { "" } else { "0" });
        assert_eq!(row.tax.unwrap().amount, "0.00");
        assert_eq!(row.reason, match row.category.as_str() {
            "AE" => "prenesenie daňovej povinnosti",
            "O" => "dodávateľ nie je platiteľom DPH alebo dodanie nie je predmetom DPH",
            "Z" => "",
            "E" | "K" | "G" => "dodanie je oslobodené od dane",
            _ => panic!("unexpected category"),
        });
    }
    f.edit("sadzby_dph", 10, "Exemption reason", text(" ")).await.unwrap();
    let result = f.breakdown(id).await;
    assert_eq!(result.rates.iter().find(|row| row.category == "O").unwrap().reason, "VATEX-EU-O");
}

#[tokio::test]
async fn credit_note_has_its_own_lines_and_signed_group_totals() {
    let f = Fixture::new().await;
    f.enable(f.family("quotes").await).await;
    f.enable(f.family("credit_notes").await).await;
    let invoice = f.quote("2025-01-01").await;
    f.line(invoice, "13.25", "5").await.unwrap();
    let credit = f.post("credit_notes", vec![("Date", day("2025-01-02"))]).await.unwrap();
    for value in ["-0.10", "-13.15"] {
        f.post("credit_notes_lines", vec![
            ("Owner", link(credit)), ("Net", decimal(value)), ("Rate", decimal("5")), ("Category", text("S")),
        ]).await.unwrap();
    }
    assert_eq!(f.get("credit_notes", credit).await.data["Gross"], "-13.91");
    assert_eq!(f.gross(invoice).await, Some(dec!(13.91)));
}

#[tokio::test]
#[serial_test::serial]
async fn breakdown_requires_read_access_to_the_document() {
    let f = Fixture::new().await;
    f.enable(f.family("quotes").await).await;
    let quote = f.quote("2025-01-01").await;
    f.line(quote, "10", "23").await.unwrap();
    let actor = support::data_writer(&f.db, &support::unique_profile_name()).await;
    let input = vat::BreakdownRequest { profile_name: f.profile.clone(), header: "quotes".into(), record_id: quote };
    let error = f.service.get_vat_breakdown(request(actor, input.clone())).await.unwrap_err();
    assert_eq!(error.code(), Code::PermissionDenied);
    use server::auth::rbac;
    for table in ["quotes", "quotes_lines", "quotes_vat"] {
        sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('row_writer', $1, 'read')")
            .bind(rbac::table_object(&f.profile, table)).execute(&f.db).await.unwrap();
        rbac::reload(&f.db).await.unwrap();
        let response = f.service.get_vat_breakdown(request(actor, input.clone())).await;
        if table == "quotes_vat" {
            response.unwrap();
        } else {
            assert_eq!(response.unwrap_err().code(), Code::PermissionDenied);
        }
    }
}

#[tokio::test]
async fn changing_currency_recalculates_money_outputs_but_protects_manual_amounts() {
    use common::proto::kompress::{common::CurrencyFill, table_definition::RowCurrencyDefinition};
    let f = Fixture::new().await;
    let money = |name, fill, link: &str, source: &str| ColumnDefinition {
        row_currency: Some(RowCurrencyDefinition {
            column: "Currency".into(), fill: fill as i32, source_link_column: link.into(), source_column: source.into(),
        }),
        ..column(name, "money")
    };
    f.define("quotes", vec![
        column("Date", "date"), money("Gross", CurrencyFill::Manual, "", ""), money("Deposit", CurrencyFill::Manual, "", ""),
    ]).await;
    f.table("quotes_lines", &[("Owner", "link(quotes)"), ("Net", "numeric"), ("Rate", "numeric"), ("Category", "text")]).await;
    f.define("taxes", vec![
        column("Quote", "link(quotes)"), money("Due", CurrencyFill::LockedToSource, "Quote", "Currency"),
        column("Base", "numeric"), column("Category", "text"), column("Rate", "numeric"),
    ]).await;
    let mut document = quotes(&[
        (Currency, "Currency"), (Gross, "Gross"), (SummaryOwner, "Quote"), (Vat, "Due"),
        (Base, "Base"), (SummaryCategory, "Category"), (SummaryRate, "Rate"),
    ]);
    document.fixed_currency.clear();
    document.summary = "taxes".into();
    f.enable(document).await;
    let id = f.post("quotes", vec![("Date", day("2025-01-01")), ("Currency", text("EUR"))]).await.unwrap();
    f.line(id, "10", "23").await.unwrap();
    assert_eq!(f.gross(id).await, Some(dec!(12.30)));
    f.edit("quotes", id, "Currency", text("JPY")).await.unwrap();
    assert_eq!(f.gross(id).await, Some(dec!(12)));
    assert_eq!(number(&f.get("taxes", 1).await, "Due"), Some(dec!(2)));
    f.edit("quotes", id, "Deposit", support::money_cell("1", "JPY").kind.unwrap()).await.unwrap();
    let error = f.edit("quotes", id, "Currency", text("EUR")).await.unwrap_err();
    assert_eq!(key(&error), "server-row-currency-amount-stale");
}

#[tokio::test]
async fn shared_order_line_updates_vat_without_writing_a_draft() {
    use common::proto::kompress::table_definition::{ApplyInvoiceTemplateTableRequest, InvoiceTemplateFieldBinding, InvoiceTemplateTableDefinition};
    use server::documents::{self, DocumentFormat, DocumentTemplateVersionInput};
    let f = Fixture::new().await;
    enable_profile_modules(&f.db, &f.profile, &[DocumentFormat::PlainText.module_id()]).await;
    f.table("orders", &[("Name", "text")]).await;
    let template = documents::register_document_template_version(&f.db, DocumentTemplateVersionInput {
        template_name: "quote".into(), input_table_name: "quotes".into(), format: DocumentFormat::PlainText,
        source_code: "{{gross}}".into(), renderer_version: common::text_template::VERSION.into(), pdf_layout: None, created_by: None,
    }).await.unwrap();
    server::table_definition::apply_invoice_template_table(&f.db, ApplyInvoiceTemplateTableRequest {
        profile_name: f.profile.clone(), template_name: template.template_name.clone(), template_version_id: template.id,
        tables: vec![InvoiceTemplateTableDefinition {
            collection_path: String::new(),
            definition: Some(PostTableDefinitionRequest {
                profile_name: f.profile.clone(), table_name: "quotes".into(),
                columns: vec![column("Date", "date"), column("Order", "link(orders)"), column("Gross", "numeric")],
                row_display_columns: vec!["Date".into()], ..Default::default()
            }),
        }],
        field_bindings: vec![InvoiceTemplateFieldBinding {
            field_path: "gross".into(), column_name: "Gross".into(), ..Default::default()
        }],
    }).await.unwrap();
    f.table("quotes_lines", &[("Job", "link(orders)"), ("Net", "numeric"), ("Rate", "numeric"), ("Category", "text")]).await;
    f.enable(quotes(&[(Gross, "Gross")])).await;
    let job = f.post("orders", vec![("Name", text("A"))]).await.unwrap();
    let id = f.post("quotes", vec![("Date", day("2025-01-01")), ("Order", link(job))]).await.unwrap();
    let draft = async || documents::list_documents(&f.db, &f.profile, Some("quote"), None, None, Some(id), 1).await.unwrap().remove(0);
    let before = draft().await;
    f.post("quotes_lines", vec![("Job", link(job)), ("Net", decimal("10")), ("Rate", decimal("23"))]).await.unwrap();
    assert_eq!(f.gross(id).await, Some(dec!(12.30)));
    assert_eq!(draft().await.version_number, before.version_number);
    let opened = documents::refresh_document_draft(&f.db, documents::FinalizeDocumentInput {
        profile_name: f.profile.clone(), document_run_id: before.document_run_id, expected_version_number: before.version_number,
    }, None, None).await.unwrap();
    assert_ne!(opened.data, before.data);
}

#[tokio::test]
async fn outside_scope_rate_problem_and_exact_tax_display() {
    let f = Fixture::new().await;
    f.enable(f.family("quotes").await).await;
    let quote = f.quote("2025-01-01").await;
    f.line(quote, "30", "5").await.unwrap();
    let exact = f.breakdown(quote).await.rates.remove(0).exact_tax;
    f.delete("sadzby_dph", 10).await.unwrap();
    f.post("quotes_lines", vec![("Owner", link(quote)), ("Net", decimal("1")), ("Category", text("O"))]).await.unwrap();
    let problem = f.breakdown(quote).await.problem.unwrap();
    let args = problem.message_args.iter().map(|(key, value)| (key.as_str(), value.clone())).collect::<Vec<_>>();
    let message = server::i18n::text_args(&problem.message_key, &args);
    assert!(!message.contains("  "), "{message}");
    assert_eq!(exact, "1.50");
}
