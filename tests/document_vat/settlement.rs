//! Stored totals after every kind of write that can change what they are calculated from.
use super::*;
use common::proto::kompress::{
    common::Empty as Nothing,
    table_definition::{LedgerPostingDefinition, LinkMode, LinkedValueDefinition},
    table_script::PostTableScriptRequest,
};
use rust_decimal::{Decimal as Number, RoundingStrategy::MidpointAwayFromZero};
use rust_decimal_macros::dec;
use server::table_definition::{TableLifecyclePolicy, set_table_lifecycle_policy};
use std::collections::{BTreeMap, HashMap};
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
    let usual = [(Date, "Date"), (Owner, "Owner"), (Amount, "Net"), (Rate, "Rate"), (Category, "Category")];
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
/// The prefilled rates that the tests use.
fn valid(day: jiff::civil::Date, category: &str, rate: Option<Number>) -> bool {
    match (category, rate) {
        ("S", Some(rate)) if rate == dec!(20) => day.year() < 2025,
        ("S", Some(rate)) if rate == dec!(5) => day.year() >= 2023,
        ("S", Some(rate)) => day.year() >= 2025 && [dec!(23), dec!(19)].contains(&rate),
        _ => true,
    }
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
    async fn script(&self, table: &str, target: &str, body: &str) -> Result<(), Status> {
        let request = PostTableScriptRequest {
            table_definition_id: self.table_info(table).await.0,
            target_column: target.into(),
            script: body.into(),
            enforcement: common::blueprint::ScriptEnforcement::Overridable.to_proto(),
            ..Default::default()
        };
        server::table_script::post_table_script(&self.db, request).await.map(|_| ())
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
    pub(super) async fn physical(&self, table: &str) -> HashMap<String, String> {
        support::load_display_to_physical_map(&self.db, &self.profile, table).await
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
    /// Returns whether there was anything to restore.
    async fn restore(&self, table: &str, id: i64, version: i64, actor: uuid::Uuid) -> Result<bool, Status> {
        let mut input = RowRestoreRequest {
            profile_name: self.profile.clone(),
            table_name: table.into(),
            id,
            version,
            ..Default::default()
        };
        let preview = self.rows().preview_row_restore(request(actor, input.clone())).await?.into_inner();
        if preview.preview_token.is_empty() {
            return Ok(false);
        }
        input.preview_token = preview.preview_token;
        self.rows().restore_row_version(request(actor, input)).await?;
        Ok(true)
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
    /// Whether a change made elsewhere left the quote with values that cannot be calculated.
    async fn failed(&self, quote: i64) -> bool {
        sqlx::query_scalar("SELECT failed FROM vat_records WHERE header = $1 AND record = $2")
            .bind(self.table_info("quotes").await.0)
            .bind(quote)
            .fetch_one(&self.db)
            .await
            .unwrap()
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

    /// Calculates a quote from its lines on its own and compares every stored value.
    async fn assert_fresh(&self, quote: i64, after: &str) {
        let (lines, summary) = (self.physical("quotes_lines").await, self.physical("quotes_vat").await);
        let profile = &self.profile;
        let ids: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            r#"SELECT id FROM "{profile}".quotes_lines WHERE "{}" = $1 AND NOT deleted"#,
            lines["Owner"]
        )))
        .bind(quote)
        .fetch_all(&self.db)
        .await
        .unwrap();
        let header = self.get("quotes", quote).await;
        let date = header.data.get("Date").filter(|date| !date.is_empty()).map(|date| date.parse::<jiff::civil::Date>().unwrap());
        let (mut complete, mut invalid) = (ids.is_empty() || date.is_some(), false);
        let mut bases = BTreeMap::<(String, Option<Number>), Number>::new();
        for id in ids {
            let line = self.get("quotes_lines", id).await;
            let category = line.data.get("Category").cloned().unwrap_or_default();
            let (net, rate) = (number(&line, "Net"), number(&line, "Rate").map(|rate| rate.normalize()));
            complete &= !category.is_empty() && net.is_some() && (rate.is_some() || category == "O");
            invalid |= date.is_some_and(|date| !valid(date, &category, rate));
            *bases.entry((category, rate)).or_default() += net.unwrap_or_default();
        }
        assert_eq!(self.failed(quote).await, invalid, "state of quote {quote} after {after}");
        complete &= !invalid;
        if !complete {
            bases.clear();
        }
        let expected = bases.into_iter()
            .map(|(group, base)| {
                let vat = (base * group.1.unwrap_or_default() / dec!(100)).round_dp_with_strategy(2, MidpointAwayFromZero);
                (group, (base, vat))
            })
            .collect::<BTreeMap<_, _>>();
        let stored: Vec<(String, Option<Number>, Number, Number)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            r#"SELECT "{}", "{}", "{}", "{}" FROM "{profile}".quotes_vat WHERE "{}" = $1 AND NOT deleted"#,
            summary["Category"], summary["Rate"], summary["Base"], summary["VAT"], summary["Document"]
        )))
        .bind(quote)
        .fetch_all(&self.db)
        .await
        .unwrap();
        assert_eq!(stored.len(), expected.len(), "summary rows of quote {quote} after {after}");
        let stored = stored.into_iter()
            .map(|(category, rate, base, vat)| ((category, rate.map(|rate| rate.normalize())), (base, vat)))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(stored, expected, "summary of quote {quote} after {after}");
        let sum = |amount: fn(&(Number, Number)) -> Number| complete.then(|| expected.values().map(amount).sum::<Number>());
        for (name, total) in [("Net", sum(|v| v.0)), ("VAT", sum(|v| v.1)), ("Gross", sum(|v| v.0 + v.1))] {
            assert_eq!(number(&header, name), total, "{name} of quote {quote} after {after}");
        }
    }
}

/// Lines copy their price from a product and read its rate and category as they are now.
async fn priced() -> Fixture {
    priced_with(vec![], vec![]).await
}
async fn priced_with(of_goods: Vec<ColumnDefinition>, of_lines: Vec<ColumnDefinition>) -> Fixture {
    let f = Fixture::new().await;
    let mut goods = vec![column("Name", "text"), column("Price", "numeric"), column("Rate", "numeric"), column("Category", "text")];
    goods.extend(of_goods);
    f.define("goods", goods).await;
    f.table("quotes", &[("Date", "date"), ("Note", "text")]).await;
    let mut lines = vec![
        column("Owner", "link(quotes)"),
        column("Product", "link(goods)"),
        linked("Net", "Product", "Price", LinkMode::Copied),
        linked("Rate", "Product", "Rate", LinkMode::Lookup),
        linked("Category", "Product", "Category", LinkMode::Lookup),
    ];
    lines.extend(of_lines);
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
    f.edit("quotes_lines", line, "Net", decimal("5")).await.unwrap();
    assert_eq!(f.gross(quote).await, Some(dec!(6.15)));
    f.copied(line, CopiedFieldAction::ResetOverride, actor).await.unwrap();
    assert_eq!(f.gross(quote).await, Some(dec!(24.60)));
    f.assert_fresh(quote, "a reset").await;
}

#[tokio::test]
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
    f.change("quotes_lines", line, vec![]).await.unwrap();
    assert_eq!(f.gross(quote).await, Some(dec!(123)));
}

#[tokio::test]
async fn a_rate_shown_from_the_document_is_followed_over_two_links() {
    let f = Fixture::new().await;
    f.table("customers", &[("Name", "text"), ("Rate", "numeric")]).await;
    f.define("quotes", vec![
        column("Date", "date"),
        column("Customer", "link(customers)"),
        linked("Rate", "Customer", "Rate", LinkMode::Lookup),
    ]).await;
    f.define(
        "quotes_lines",
        vec![
            column("Owner", "link(quotes)"),
            column("Net", "numeric"),
            linked("Rate", "Owner", "Rate", LinkMode::Lookup),
            column("Category", "text"),
        ],
    )
    .await;
    f.enable(quotes(&[])).await;
    let customer = f.post("customers", vec![("Name", text("Buyer")), ("Rate", decimal("23"))]).await.unwrap();
    let quote = f.post("quotes", vec![("Date", day("2025-01-01")), ("Customer", link(customer))]).await.unwrap();
    f.post("quotes_lines", vec![("Owner", link(quote)), ("Net", decimal("100")), ("Category", text("S"))]).await.unwrap();
    assert_eq!(f.gross(quote).await, Some(dec!(123)));
    f.edit("customers", customer, "Rate", decimal("19")).await.unwrap();
    assert_eq!(f.gross(quote).await, Some(dec!(119)));
    let other = f.post("customers", vec![("Name", text("Other")), ("Rate", decimal("5"))]).await.unwrap();
    support::reviewed_update(&f.db, PutTableDataRequest {
        profile_name: f.profile.clone(),
        table_name: "quotes".into(),
        id: quote,
        expected_revision: f.revision("quotes", quote).await,
        data: common::cell_input::value_writes([("Customer".into(), support::link_cell(other))]),
    }).await.unwrap();
    assert_eq!(f.gross(quote).await, Some(dec!(105)));
    f.assert_fresh(quote, "another customer").await;
}

#[tokio::test]
async fn an_edit_outside_vat_neither_fails_nor_changes_an_old_document() {
    let f = Fixture::new().await;
    f.table("customers", &[("Name", "text"), ("Phone", "text")]).await;
    f.table("quotes", &[("Date", "date"), ("Note", "text"), ("Customer", "link(customers)")]).await;
    let lines = [("Owner", "link(quotes)"), ("Net", "numeric"), ("Rate", "numeric"), ("Category", "text"), ("Memo", "text")];
    f.table("quotes_lines", &lines).await;
    f.enable(quotes(&[])).await;
    let customer = f.post("customers", vec![("Name", text("Buyer"))]).await.unwrap();
    let quote = f.post("quotes", vec![("Date", day("2025-01-01")), ("Customer", link(customer))]).await.unwrap();
    let line = f.line(quote, "100", "23").await.unwrap();

    let rates = f.physical("sadzby_dph").await;
    let expired: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"SELECT id FROM "{}".sadzby_dph WHERE "{}" = 23"#, f.profile, rates["Rate"]
    )))
    .fetch_one(&f.db)
    .await
    .unwrap();
    f.edit("sadzby_dph", expired, "Valid from", day("2026-01-01")).await.unwrap();
    let revision = f.revision("quotes", quote).await;
    f.edit("customers", customer, "Phone", text("0900 000 000")).await.unwrap();
    f.edit("quotes_lines", line, "Memo", text("Checked")).await.unwrap();
    assert_eq!(f.revision("quotes", quote).await, revision);
    f.edit("quotes", quote, "Note", text("Paid")).await.unwrap();
    assert_eq!(f.gross(quote).await, Some(dec!(123)));

    let error = f.edit("quotes_lines", line, "Net", decimal("101")).await.unwrap_err();
    assert_eq!(key(&error), "server-vat-invalid-rate");
    f.assert_fresh(quote, "a refused edit").await;
}

/// A product without VAT, sold in a quote of 2024 and in one of 2025.
async fn sold_in_two_years() -> (Fixture, i64, i64, i64) {
    let f = priced().await;
    let row = vec![("Name", text("Item")), ("Price", decimal("10")), ("Rate", decimal("0")), ("Category", text("Z"))];
    let product = f.post("goods", row).await.unwrap();
    let (old, new) = (f.quote("2024-06-01").await, f.quote("2025-06-01").await);
    for quote in [old, new] {
        f.sold(quote, product).await.unwrap();
        assert_eq!(f.gross(quote).await, Some(dec!(10)));
    }
    (f, product, old, new)
}
fn taxed(rate: &str) -> Vec<(&str, Kind)> {
    vec![("Rate", decimal(rate)), ("Category", text("S"))]
}

#[tokio::test]
async fn an_old_document_does_not_refuse_a_change_of_its_product() {
    let (f, product, old, new) = sold_in_two_years().await;
    f.change("goods", product, taxed("23")).await.unwrap();
    assert_eq!((f.gross(old).await, f.failed(old).await), (None, true));
    assert_eq!((f.gross(new).await, f.failed(new).await), (Some(dec!(12.30)), false));
    f.assert_fresh(old, "a change of its product").await;

    let error = f.edit("quotes", new, "Date", day("2024-06-01")).await.unwrap_err();
    assert_eq!(key(&error), "server-vat-invalid-rate");
    f.edit("quotes", old, "Note", text("Archived")).await.unwrap();
    f.edit("quotes", old, "Date", day("2025-01-01")).await.unwrap();
    assert_eq!((f.gross(old).await, f.failed(old).await), (Some(dec!(12.30)), false));
}

#[tokio::test]
async fn adding_the_missing_rate_repairs_only_the_documents_that_failed() {
    let (f, product, old, new) = sold_in_two_years().await;
    f.change("goods", product, taxed("19")).await.unwrap();
    assert!(f.failed(old).await);
    let revision = f.revision("quotes", new).await;
    let mut rate = taxed("19");
    rate.extend([("Name", text("19 % before")), ("Valid from", day("2024-01-01")), ("Valid to", day("2024-12-31"))]);
    f.post("sadzby_dph", rate).await.unwrap();
    assert_eq!((f.gross(old).await, f.failed(old).await), (Some(dec!(11.90)), false));
    assert_eq!(f.revision("quotes", new).await, revision);
}

#[tokio::test]
async fn unlocking_a_document_brings_what_it_missed() {
    let f = Fixture::new().await;
    let document = f.family("quotes").await;
    let actor = support::data_writer(&f.db, &f.profile).await;
    let quote = f.quote("2025-01-01").await;
    let line = f.line(quote, "100", "23").await.unwrap();
    f.freeze(quote, true, actor).await;
    assert_eq!(f.try_enable(document, false).await.unwrap().locked, 1);
    assert_eq!(f.gross(quote).await, None);
    f.freeze(quote, false, actor).await;
    assert_eq!(f.gross(quote).await, Some(dec!(123)));

    f.freeze(quote, true, actor).await;
    let error = f.edit("quotes_lines", line, "Net", decimal("50")).await.unwrap_err();
    assert_eq!(key(&error), "server-owner-locked");
    f.freeze(quote, false, actor).await;
    f.edit("quotes_lines", line, "Net", decimal("50")).await.unwrap();
    f.assert_fresh(quote, "an edit after unlocking").await;
}

#[tokio::test]
async fn a_locked_document_follows_its_product_once_it_is_unlocked() {
    let f = priced().await;
    let actor = support::data_writer(&f.db, &f.profile).await;
    let (quote, product) = (f.quote("2025-01-01").await, f.product("10", "23").await);
    f.sold(quote, product).await.unwrap();
    f.freeze(quote, true, actor).await;
    f.edit("goods", product, "Rate", decimal("19")).await.unwrap();
    assert_eq!(f.gross(quote).await, Some(dec!(12.30)));
    f.freeze(quote, false, actor).await;
    assert_eq!(f.gross(quote).await, Some(dec!(11.90)));
}

#[tokio::test]
async fn owned_lines_keep_their_rates_until_restore_lookups() {
    let f = priced().await;
    f.own_lines().await;
    let actor = support::data_writer(&f.db, &f.profile).await;
    let (quote, product) = (f.quote("2025-01-01").await, f.product("10", "23").await);
    f.sold(quote, product).await.unwrap();
    f.freeze(quote, true, actor).await;
    f.edit("goods", product, "Rate", decimal("20")).await.unwrap();
    f.freeze(quote, false, actor).await;
    assert_eq!(f.gross(quote).await, Some(dec!(12.30)));
    let mut restore = LookupRestoreRequest {
        profile_name: f.profile.clone(), table_name: "quotes".into(), ids: vec![quote], preview_token: String::new(),
    };
    let error = server::tables_data::preview_lookup_restore(&f.db, restore.clone(), actor, None).await.unwrap_err();
    assert_eq!(key(&error), "server-vat-invalid-rate");
    f.edit("goods", product, "Rate", decimal("19")).await.unwrap();
    restore.preview_token = server::tables_data::preview_lookup_restore(&f.db, restore.clone(), actor, None)
        .await.unwrap().preview_token;
    assert_eq!(f.gross(quote).await, Some(dec!(12.30)));
    let (indexer, _) = tokio::sync::mpsc::channel(8);
    server::tables_data::restore_lookups(&f.db, restore, actor, None, &indexer).await.unwrap();
    assert_eq!(f.gross(quote).await, Some(dec!(11.90)));
}

#[tokio::test]
async fn concurrent_writes_lose_no_line_and_no_rate() {
    let f = priced().await;
    let (quote, product) = (f.quote("2025-01-01").await, f.product("10", "23").await);
    let mut lines = Vec::new();
    for _ in 0..4 {
        lines.push(f.sold(quote, product).await.unwrap());
    }
    for round in 1..=8 {
        let price = (round * 7).to_string();
        let (f, price) = (&f, price.as_str());
        let edit = |line: i64| f.edit("quotes_lines", line, "Net", decimal(price));
        let results = tokio::join!(edit(lines[0]), edit(lines[1]), edit(lines[2]), edit(lines[3]));
        for result in [results.0, results.1, results.2, results.3] {
            result.unwrap();
        }
        f.assert_fresh(quote, "concurrent edits").await;

        // The new line must not keep the rate that is replaced at the same time.
        let rate = if round % 2 == 0 { "23" } else { "19" };
        let (inserted, changed) = tokio::join!(f.sold(quote, product), f.edit("goods", product, "Rate", decimal(rate)));
        inserted.unwrap();
        changed.unwrap();
        f.assert_fresh(quote, "an insert during a change of its rate").await;
    }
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
        assert_eq!(number(&t.f.get("quotes", quote).await, "Payable amount"), Some(dec!(0)));
        let error = t.finalize(&t.draft(quote).await).await.unwrap_err();
        assert_eq!(key(&error), "server-vat-no-lines");

        t.item(quote, "10").await;
        let gross = &t.f.physical("quotes").await["Tax inclusive total"];
        let tamper = format!(r#"UPDATE "{}".quotes SET "{gross}" = 99 WHERE id = $1"#, t.f.profile);
        sqlx::query(sqlx::AssertSqlSafe(tamper)).bind(quote).execute(&t.f.db).await.unwrap();
        // A write outside VAT brings the wrong total into the draft, and nothing else notices it.
        t.f.edit("quotes", quote, "Note", text("Reviewed")).await.unwrap();
        let error = t.finalize(&t.draft(quote).await).await.unwrap_err();
        assert_eq!(key(&error), "server-vat-difference");

        t.item(quote, "1").await;
        t.finalize(&t.draft(quote).await).await.unwrap();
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
            edited.unwrap();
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
        let off = vat::DisableRequest { profile_name: t.f.profile.clone(), header: "quotes".into() };
        t.f.service.disable_vat(superadmin_request(off)).await.unwrap();
        t.f.edit("items", line, "VAT rate", decimal("20")).await.unwrap();
        assert!(t.f.try_enable(preset_binding("quotes", "items", "taxes"), true).await.unwrap().applied);
        assert!(t.f.failed(quote).await);
        assert_eq!(number(&t.f.get("quotes", quote).await, "Payable amount"), None);

        t.f.edit("quotes", quote, "Note", text("Reviewed")).await.unwrap();
        let error = t.finalize(&t.draft(quote).await).await.unwrap_err();
        assert_eq!((error.code(), key(&error)), (Code::FailedPrecondition, "server-vat-invalid-rate"));
        t.f.edit("items", line, "VAT rate", decimal("23")).await.unwrap();
        t.finalize(&t.draft(quote).await).await.unwrap();
    }
}

#[tokio::test]
async fn an_input_that_depends_on_a_total_is_refused_by_name() {
    let f = Fixture::new().await;
    f.table("quotes", &[("Date", "date"), ("Total", "numeric"), ("Discount", "numeric")]).await;
    f.define("quotes_lines", vec![
        column("Owner", "link(quotes)"),
        linked("Net", "Owner", "Discount", LinkMode::Lookup),
        column("Rate", "numeric"),
        column("Category", "text"),
    ]).await;
    f.script("quotes", "Discount", r#"(steel_get_column "Total")"#).await.unwrap();
    let error = f.try_enable(quotes(&[(Gross, "Total")]), false).await.unwrap_err();
    assert_eq!(key(&error), "server-vat-cycle");
    assert!(error.message().contains("Net") && error.message().contains("Total"), "{error}");

    f.script("quotes", "Discount", "(decimal-add 1 2)").await.unwrap();
    f.enable(quotes(&[(Gross, "Total")])).await;
    let error = f.script("quotes", "Discount", r#"(steel_get_column "Total")"#).await.unwrap_err();
    assert_eq!(key(&error), "server-vat-cycle");
    let quote = f.quote("2025-01-01").await;
    f.post("quotes_lines", vec![("Owner", link(quote)), ("Rate", decimal("23")), ("Category", text("S"))]).await.unwrap();
    assert_eq!(number(&f.get("quotes", quote).await, "Total"), Some(dec!(3.69)));
}

#[tokio::test]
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
    f.assert_fresh(quote, "a restore").await;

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
    f.assert_fresh(copy, "a duplicate").await;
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
async fn previews_show_the_totals_and_the_refusal_of_the_write_itself() {
    let sold = ColumnDefinition { quantity_ledger: true, ..column("Sold", "numeric") };
    let f = priced_with(vec![sold], vec![posted("Count", "Product", "Sold")]).await;
    f.own_lines().await;
    let actor = support::data_writer(&f.db, &f.profile).await;
    let (quote, old) = (f.quote("2025-01-01").await, f.quote("2024-06-01").await);
    let (product, expired) = (f.product("10", "23").await, f.product("10", "20").await);
    let line = f.sold(quote, product).await.unwrap();

    let owner = OwnerDestination { id: old, revision: f.revision("quotes", old).await };
    let input = f.owner_move("quotes_lines", line, vec![("Owner", link(old))], owner).await;
    let error = f.rows().preview_owner_move(request(actor, input)).await.unwrap_err();
    assert_eq!(key(&error), "server-vat-invalid-rate", "{error}");

    f.edit("goods", product, "Price", decimal("20")).await.unwrap();
    let mut copy = RecordDuplicateRequest {
        profile_name: f.profile.clone(),
        table_name: "quotes".into(),
        id: quote,
        expected_revision: f.revision("quotes", quote).await,
        refresh_copied: true,
        ..Default::default()
    };
    let preview = f.rows().preview_record_duplicate(request(actor, copy.clone())).await.unwrap().into_inner();
    let header = preview.rows.iter().find(|row| row.table_name == "quotes").unwrap();
    let gross = header.changes.iter().find(|change| change.column == "Gross").expect("the preview shows the new total");
    assert_eq!((gross.before.clone(), gross.after.clone()), (euros("12.30"), euros("24.60")));
    copy.data = common::cell_input::value_writes([("Date".into(), CellValue { kind: Some(day("2024-06-01")) })]);
    let error = f.rows().preview_record_duplicate(request(actor, copy)).await.unwrap_err();
    assert_eq!(key(&error), "server-vat-invalid-rate", "{error}");

    // A line amount must fit the precision of the currency.
    f.edit("goods", product, "Price", decimal("0.005")).await.unwrap();
    let input = CopiedFieldsRequest {
        profile_name: f.profile.clone(),
        table_name: "quotes_lines".into(),
        id: line,
        expected_revision: f.revision("quotes_lines", line).await,
        selections: vec![CopiedFieldSelection { column: "Net".into(), action: CopiedFieldAction::Refresh as i32 }],
        preview_token: String::new(),
    };
    let error = f.rows().preview_copied_fields(request(actor, input)).await.unwrap_err();
    assert_eq!(key(&error), "server-vat-amount", "{error}");

    f.edit("quotes_lines", line, "Count", decimal("1")).await.unwrap();
    let input = LedgerCorrectionRequest {
        profile_name: f.profile.clone(),
        table_name: "goods".into(),
        id: product,
        destination_id: expired,
        selections: vec![LedgerMove {
            table_name: "quotes_lines".into(),
            id: line,
            link_column: "Product".into(),
            expected_revision: f.revision("quotes_lines", line).await,
        }],
        preview_token: String::new(),
    };
    let error = f.rows().preview_ledger_correction(request(actor, input)).await.unwrap_err();
    assert_eq!(key(&error), "server-vat-invalid-rate", "{error}");
    f.assert_fresh(quote, "previews").await;
}

fn posted(name: &str, link: &str, target: &str) -> ColumnDefinition {
    ColumnDefinition {
        ledger_postings: vec![LedgerPostingDefinition {
            link_column: link.into(),
            target_column: target.into(),
            ..Default::default()
        }],
        ..column(name, "numeric")
    }
}

#[tokio::test]
async fn a_ledger_follows_the_total_and_postings_that_cannot_are_refused() {
    let f = Fixture::new().await;
    let ledger = |name: &str| ColumnDefinition { quantity_ledger: true, ..column(name, "numeric") };
    f.define("projects", vec![column("Name", "text"), ledger("Spent"), ledger("Other")]).await;
    let header = vec![
        column("Date", "date"),
        column("Project", "link(projects)"),
        posted("Total", "Project", "Spent"),
        column("Processed", "numeric"),
    ];
    f.define("quotes", header).await;
    f.table("quotes_lines", &[("Owner", "link(quotes)"), ("Net", "numeric"), ("Rate", "numeric"), ("Category", "text")]).await;
    f.enable(quotes(&[(Gross, "Total")])).await;
    let project = f.post("projects", vec![("Name", text("House"))]).await.unwrap();
    let quote = f.post("quotes", vec![("Date", day("2025-01-01")), ("Project", link(project))]).await.unwrap();
    let line = f.line(quote, "10", "23").await.unwrap();
    let spent = async || number(&f.get("projects", project).await, "Spent");
    assert_eq!(spent().await, Some(dec!(12.30)));
    f.edit("quotes_lines", line, "Net", decimal("20")).await.unwrap();
    assert_eq!(spent().await, Some(dec!(24.60)));
    f.delete("quotes_lines", line).await.unwrap();
    assert_eq!(spent().await, Some(dec!(0)));

    let effect = r#"(quantity-add "Project" "Other" (steel_get_column "Total"))"#;
    let error = f.script("quotes", "Processed", effect).await.unwrap_err();
    assert_eq!(key(&error), "server-vat-posting");
}

#[tokio::test]
async fn recalculated_lines_update_ledgers_and_search_when_open_or_unlocked() {
    let f = Fixture::new().await;
    let ledger = |name: &str| ColumnDefinition { quantity_ledger: true, ..column(name, "numeric") };
    f.define("projects", vec![column("Name", "text"), ledger("Spent"), ledger("Planned")]).await;
    f.table("goods", &[("Name", "text"), ("Price", "numeric"), ("Rate", "numeric")]).await;
    f.table("quotes", &[("Date", "date")]).await;
    let lines = vec![
        column("Owner", "link(quotes)"),
        column("Project", "link(projects)"),
        column("Product", "link(goods)"),
        linked("Price", "Product", "Price", LinkMode::Copied),
        posted("Net", "Project", "Spent"),
        column("Plan", "numeric"),
        linked("Rate", "Product", "Rate", LinkMode::Lookup),
        column("Category", "text"),
    ];
    f.define("quotes_lines", lines).await;
    f.enable(quotes(&[])).await;
    let project = f.post("projects", vec![("Name", text("House"))]).await.unwrap();
    let product = f.post("goods", vec![("Name", text("Item")), ("Price", decimal("10")), ("Rate", decimal("23"))]).await.unwrap();
    let (open, locked) = (f.quote("2025-01-01").await, f.quote("2025-01-01").await);
    let row = |quote| vec![
        ("Owner", link(quote)),
        ("Project", link(project)),
        ("Product", link(product)),
        ("Category", text("S")),
    ];
    let line = f.post("quotes_lines", row(open)).await.unwrap();
    f.post("quotes_lines", row(locked)).await.unwrap();
    let actor = support::data_writer(&f.db, &f.profile).await;
    f.freeze(locked, true, actor).await;

    // Both lines predate the scripts. A live VAT rate change reruns them on the open
    // document only. The price they read stays COPIED even when the product changes.
    f.script("quotes_lines", "Net", r#"(steel_get_column "Price")"#).await.unwrap();
    let effect = r#"(quantity-add "Project" "Planned" (steel_get_column "Price"))"#;
    f.script("quotes_lines", "Plan", effect).await.unwrap();
    let ledgers = async || {
        let project = f.get("projects", project).await;
        (number(&project, "Spent"), number(&project, "Planned"))
    };
    sqlx::query("DELETE FROM search_index_outbox").execute(&f.db).await.unwrap();
    f.change("goods", product, vec![("Price", decimal("20")), ("Rate", decimal("19"))]).await.unwrap();
    assert_eq!(f.gross(open).await, Some(dec!(11.90)));
    assert_eq!(f.gross(locked).await, None);
    assert_eq!(ledgers().await, (Some(dec!(10)), Some(dec!(10))));
    let indexed: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM search_index_outbox WHERE profile_name = $1 AND table_name = 'quotes_lines'
                        AND row_id = $2 AND operation = 'upsert')",
    ).bind(&f.profile).bind(line).fetch_one(&f.db).await.unwrap();
    assert!(indexed);

    f.freeze(locked, false, actor).await;
    assert_eq!(f.gross(locked).await, Some(dec!(11.90)));
    assert_eq!(ledgers().await, (Some(dec!(20)), Some(dec!(20))));
}

#[tokio::test]
async fn accounting_cannot_post_a_total() {
    let f = Fixture::new().await;
    f.table("quotes", &[("Date", "date"), ("Number", "text"), ("Account", "text"), ("Net", "numeric"), ("VAT", "numeric"), ("Total", "numeric"), ("Credit", "numeric")]).await;
    f.table("quotes_lines", &[("Owner", "link(quotes)"), ("Net", "numeric"), ("Rate", "numeric"), ("Category", "text")]).await;
    // Only where accounting reads its amounts from matters here, not a whole set of accounts.
    let names = f.physical("quotes").await;
    sqlx::query(
        "INSERT INTO table_accounting_definitions (schema_id, table_definition_id, name_physical_column, account_physical_column,
             tax_point_date_physical_column, debit_physical_column, credit_physical_column)
         SELECT schema_id, id, $2, $3, $4, $5, $6 FROM table_definitions WHERE id = $1",
    )
    .bind(f.table_info("quotes").await.0)
    .bind(&names["Number"])
    .bind(&names["Account"])
    .bind(&names["Date"])
    .bind(&names["Total"])
    .bind(&names["Credit"])
    .execute(&f.db)
    .await
    .unwrap();
    let error = f.try_enable(quotes(&[(Net, "Net"), (Tax, "VAT"), (Gross, "Total")]), false).await.unwrap_err();
    assert_eq!(key(&error), "server-vat-posting");
}

#[tokio::test]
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
    f.assert_fresh(quote, "edits after a saved version").await;
}

#[tokio::test]
async fn an_import_calculates_its_document_once() {
    let f = Fixture::new().await;
    f.enable(f.family("quotes").await).await;
    let quote = f.quote("2025-01-01").await;
    let revision = f.revision("quotes", quote).await;
    let row = |n: i64| TableDataImportRow {
        data: common::cell_input::value_writes([
            ("Owner".into(), support::link_cell(quote)),
            ("Net".into(), support::decimal_cell(n)),
            ("Rate".into(), support::decimal_cell(if n % 2 == 0 { 23 } else { 5 })),
            ("Category".into(), CellValue { kind: Some(text("S")) }),
        ]),
        ..Default::default()
    };
    f.import("quotes_lines", (1..=60).map(row).collect()).await.unwrap();
    assert_eq!(f.revision("quotes", quote).await, revision + 1);
    f.assert_fresh(quote, "an import").await;
}

#[tokio::test]
async fn recalculated_totals_are_indexed_and_removed_summary_rows_are_recorded() {
    let f = Fixture::new().await;
    f.table("goods", &[("Name", "text"), ("Rate", "numeric")]).await;
    f.table("quotes", &[("Date", "date")]).await;
    f.define("quotes_lines", vec![
        column("Owner", "link(quotes)"),
        column("Product", "link(goods)"),
        column("Net", "numeric"),
        linked("Rate", "Product", "Rate", LinkMode::Lookup),
        column("Category", "text"),
    ]).await;
    f.enable(quotes(&[])).await;
    let quote = f.quote("2025-01-01").await;
    let product = f.post("goods", vec![("Name", text("Item")), ("Rate", decimal("23"))]).await.unwrap();
    let row = vec![("Owner", link(quote)), ("Product", link(product)), ("Net", decimal("10")), ("Category", text("S"))];
    f.post("quotes_lines", row).await.unwrap();
    sqlx::query("DELETE FROM search_index_outbox").execute(&f.db).await.unwrap();
    f.edit("goods", product, "Rate", decimal("5")).await.unwrap();
    f.assert_fresh(quote, "a changed product").await;

    let jobs: Vec<(String, i64, String)> =
        sqlx::query_as("SELECT table_name, row_id, operation FROM search_index_outbox WHERE profile_name = $1")
            .bind(&f.profile)
            .fetch_all(&f.db)
            .await
            .unwrap();
    for (table, id, operation) in [("quotes", quote, "upsert"), ("quotes_vat", 1, "delete")] {
        assert!(jobs.contains(&(table.into(), id, operation.into())), "{table} {id} in {jobs:?}");
    }
    let summary = f.table_info("quotes_vat").await.0;
    let (removals, positions): (i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM row_audit_events WHERE table_definition_id = $1 AND row_id = 1 AND event_kind = 'row_soft_deleted'),
                (SELECT COUNT(*) FROM table_row_link_positions WHERE table_definition_id = $1 AND row_id = 1)",
    )
    .bind(summary)
    .fetch_one(&f.db)
    .await
    .unwrap();
    assert_eq!((removals, positions), (1, 0));
}

/// The same numbers on every run, so a failure can be repeated.
struct Dice(u64);
impl Dice {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (self.0 >> 33) as usize % n
    }
    fn pick<T: Copy>(&mut self, items: &[T]) -> T {
        items[self.below(items.len())]
    }
}

#[tokio::test]
async fn any_mix_of_writes_leaves_totals_equal_to_a_fresh_calculation() {
    let f = priced().await;
    let actor = support::data_writer(&f.db, &f.profile).await;
    let mut dice = Dice(20250101);
    let mut documents = Vec::new();
    for _ in 0..3 {
        documents.push(f.quote("2025-01-01").await);
    }
    let mut goods = Vec::new();
    for (price, rate) in [("9.99", "23"), ("0.05", "19"), ("120", "5")] {
        goods.push(f.product(price, rate).await);
    }
    let mut lines = Vec::new();
    let mut versions = Vec::<(i64, i64)>::new();
    let mut succeeded = BTreeMap::<&str, usize>::new();
    for step in 0..400 {
        let (document, product) = (dice.pick(&documents), dice.pick(&goods));
        let amount = format!("{}.{:02}", dice.below(500), dice.below(100));
        let choice = if lines.is_empty() { 0 } else { dice.below(13) };
        let line = if lines.is_empty() { 0 } else { dice.pick(&lines) };
        let (name, result) = match choice {
            0 | 1 => ("insert", f.sold(document, product).await.map(|id| lines.push(id))),
            2 => ("own amount", f.edit("quotes_lines", line, "Net", decimal(&amount)).await),
            3 => ("move", f.edit("quotes_lines", line, "Owner", link(document)).await),
            4 => ("other product", f.edit("quotes_lines", line, "Product", link(product)).await),
            5 => {
                let deleted = f.delete("quotes_lines", line).await;
                if deleted.is_ok() {
                    lines.retain(|id| *id != line);
                    versions.retain(|(id, _)| *id != line);
                }
                ("delete", deleted)
            }
            6 => ("price", f.edit("goods", product, "Price", decimal(&amount)).await),
            7 => {
                let (category, rate) = dice.pick(&[("S", "23"), ("S", "19"), ("S", "5"), ("Z", "0"), ("E", "0"), ("S", "20")]);
                let row = vec![("Rate", decimal(rate)), ("Category", text(category))];
                ("rate", f.change("goods", product, row).await)
            }
            8 => ("refresh", f.copied(line, CopiedFieldAction::Refresh, actor).await),
            9 => ("reset", f.copied(line, CopiedFieldAction::ResetOverride, actor).await),
            10 => {
                let date = dice.pick(&["2025-01-01", "2026-03-01", "2024-06-01", ""]);
                let date = if date.is_empty() { Empty(Nothing {}) } else { day(date) };
                ("date", f.edit("quotes", document, "Date", date).await)
            }
            11 => {
                versions.push((line, f.save_version("quotes_lines", line, actor).await));
                ("version", Ok(()))
            }
            _ if versions.is_empty() => ("restore", Err(Status::failed_precondition("nothing saved yet"))),
            _ => {
                let (id, version) = dice.pick(&versions);
                let restored = f.restore("quotes_lines", id, version, actor).await;
                ("restore", restored.and_then(|done| done.then_some(()).ok_or(Status::failed_precondition("no change"))))
            }
        };
        match result {
            Ok(()) => *succeeded.entry(name).or_default() += 1,
            // A refused write changes nothing, which is checked below like any other.
            Err(error) => assert!(
                matches!(error.code(), Code::InvalidArgument | Code::FailedPrecondition),
                "{name} in step {step}: {error}"
            ),
        }
        for document in &documents {
            f.assert_fresh(*document, &format!("{name} in step {step}")).await;
        }
    }
    assert_eq!(succeeded.len(), 12, "every kind of write must have worked at least once: {succeeded:?}");
}
