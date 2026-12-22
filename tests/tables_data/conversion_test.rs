// tests/tables_data/conversion_test.rs
//! A converted money column: its value and proof follow the row, in one save.

use std::collections::HashMap;

use common::proto::kompress::common::{
    CellValue, CurrencyFill, cell_value::Kind,
};
use common::proto::kompress::table_definition::{
    ColumnDefinition, ConversionDefinition, ExchangeRateDefinition, PostTableDefinitionRequest, PutTableDefinitionRequest,
    RowCurrencyDefinition,
};
use common::proto::kompress::tables_data::tables_data_server::TablesData;
use common::proto::kompress::tables_data::{
    BeginTableDataImportRequest, CommitTableDataImportRequest, GetTableDataRequest,
    ImportReferenceMatch, RecordChangePreview, RecordChangeReview, StageTableDataImportRequest, TableDataImportRow,
    PostTableDataRequest,
    PutTableDataConfirmedRequest, PutTableDataRequest,
};
use server::db::DatabaseContext;
use server::table_definition::{post_table_definition, put_table_definition};
use server::tables_data::grpc::TablesDataService;
use jiff_sqlx::ToSqlx;
use sqlx::Row;
use tonic::{Code, Request};
use uuid::Uuid;

use crate::common::{
    configure_rate_sources_fixture, enable_profile_modules, load_display_to_physical_map,
    superadmin_request, money_cell, setup_isolated_db,
    temporal_cell, test_profile_name,
};

mod changed;
mod dependents;
mod document;
mod inherited;
mod history;
mod order;
mod scripts;

fn column(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.into(),
        field_type: field_type.into(),
        ..Default::default()
    }
}

fn quote_date() -> ColumnDefinition {
    ColumnDefinition {
        required: true,
        ..column("Quote date", "date")
    }
}

fn rate(name: &str, source: &str, target: &str) -> ColumnDefinition {
    ColumnDefinition {
        exchange_rate: Some(ExchangeRateDefinition {
            source_currency: source.into(),
            source_currency_column: if source.is_empty() { "currency".into() } else { String::new() },
            target_currency: target.into(),
            date_column: "Quote date".into(),
            owner_rate_column: String::new(),
        }),
        ..column(name, "exchange_rate")
    }
}

fn converted_price(currency: &str, rate_column: &str) -> ColumnDefinition {
    ColumnDefinition {
        currency: currency.into(),
        conversion: Some(ConversionDefinition {
            column: String::new(),
            rate_column: rate_column.into(),
            ledger_postings: vec![],
        }),
        ..column("Price", "money")
    }
}

fn authorized<T>(actor: Uuid, message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.extensions_mut().insert(server::auth::jwt::Claims {
        sub: actor,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    request
        .extensions_mut()
        .insert(server::auth::middleware::AuthenticatedUser {
            id: actor,
            role: "quote_writer".to_string(),
        });
    request
}

fn new_operation<T>(actor: Uuid, message: T) -> Request<T> {
    let mut request = authorized(actor, message);
    let metadata = request.metadata_mut();
    metadata.insert("idempotency-key", Uuid::new_v4().to_string().parse().unwrap());
    metadata.insert(
        "operation-created-at",
        jiff::Timestamp::now().to_string().parse().unwrap(),
    );
    request
}

fn text(value: &str) -> CellValue {
    CellValue {
        kind: Some(Kind::Text(value.into())),
    }
}

struct Fixture {
    pool: DatabaseContext,
    profile: String,
    actor: Uuid,
    service: TablesDataService,
}

impl Fixture {
    async fn new() -> Self {
        let pool = setup_isolated_db().await;
        let profile = test_profile_name(&pool).await;
        configure_rate_sources_fixture(&pool, &profile).await;
        let _ = server::auth::rbac::init_rbac(&pool).await;
        sqlx::query("INSERT INTO roles (name, kind, built_in) VALUES ('quote_writer', 'data', FALSE)")
            .execute(&pool)
            .await
            .unwrap();
        let actor = sqlx::query_scalar(
            "INSERT INTO users (username, role, phone_country)
             VALUES ('quote_writer', 'quote_writer', 'SK') RETURNING id",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO role_permissions (role, object, action)
             SELECT 'quote_writer', $1, action FROM unnest(ARRAY['read', 'insert', 'update', 'import']) action",
        )
        .bind(format!("data:{profile}/*"))
        .execute(&pool)
        .await
        .unwrap();
        server::auth::rbac::reload(&pool).await.unwrap();
        let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel(64);
        let service = TablesDataService {
            db_pool: pool.clone(),
            indexer_tx,
        };
        Self { pool, profile, actor, service }
    }

    async fn create(&self, table: &str, columns: Vec<ColumnDefinition>) -> Result<(), tonic::Status> {
        post_table_definition(
            &self.pool,
            PostTableDefinitionRequest {
                profile_name: self.profile.clone(),
                table_name: table.into(),
                columns,
                ..Default::default()
            },
        )
        .await
        .map(|_| ())
    }

    fn row(&self, table: &str, data: Vec<(&str, CellValue)>) -> PostTableDataRequest {
        PostTableDataRequest {
            profile_name: self.profile.clone(),
            table_name: table.into(),
            data: data.into_iter().map(|(name, cell)| (name.to_string(), cell.into())).collect(),
        }
    }

    async fn post(
        &self,
        table: &str,
        data: Vec<(&str, CellValue)>,
    ) -> Result<(i64, i64), tonic::Status> {
        self.post_row(self.row(table, data)).await
    }

    async fn post_row(&self, row: PostTableDataRequest) -> Result<(i64, i64), tonic::Status> {
        let response = self.service.post_table_data(new_operation(self.actor, row)).await?.into_inner();
        Ok((response.inserted_id, response.row_revision))
    }

    async fn put(
        &self,
        table: &str,
        id: i64,
        revision: i64,
        data: Vec<(&str, CellValue)>,
    ) -> Result<i64, tonic::Status> {
        let update = PutTableDataRequest {
            profile_name: self.profile.clone(),
            table_name: table.into(),
            id,
            expected_revision: revision,
            data: data.into_iter().map(|(name, cell)| (name.to_string(), cell.into())).collect::<HashMap<_, _>>(),
        };
        let response = self.service.put_table_data(authorized(self.actor, update)).await?.into_inner();
        Ok(response.row_revision)
    }

    async fn grant_rates(&self) {
        sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('quote_writer', $1, 'read')")
            .bind(format!("exchange-rates:{}", self.profile)).execute(&self.pool).await.unwrap();
        server::auth::rbac::reload(&self.pool).await.unwrap();
    }

    fn review(
        &self, id: i64, revision: i64, data: Vec<(&str, CellValue)>, refresh: &[&str],
    ) -> PutTableDataConfirmedRequest {
        PutTableDataConfirmedRequest {
            update: Some(PutTableDataRequest {
                profile_name: self.profile.clone(), table_name: "quotes".into(), id,
                expected_revision: revision, data: self.row("quotes", data).data,
            }),
            change_review: Some(RecordChangeReview {
                refresh_rate_columns: refresh.iter().map(|name| name.to_string()).collect(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    async fn preview(&self, request: &PutTableDataConfirmedRequest) -> Result<RecordChangePreview, tonic::Status> {
        self.service.preview_record_change(authorized(self.actor, request.clone())).await.map(tonic::Response::into_inner)
    }

    async fn apply(&self, mut request: PutTableDataConfirmedRequest, preview: RecordChangePreview) -> Result<i64, tonic::Status> {
        request.change_review.as_mut().unwrap().preview_token = preview.preview_token;
        Ok(self.service.put_table_data_confirmed(authorized(self.actor, request)).await?.into_inner().row_revision)
    }

    /// The converted amount and the proof link stored on a row.
    async fn stored(&self, table: &str, id: i64) -> (Option<String>, Option<i64>) {
        self.stored_as(table, id, "Price in EUR").await
    }

    async fn stored_as(&self, table: &str, id: i64, converted: &str) -> (Option<String>, Option<i64>) {
        let names = load_display_to_physical_map(&self.pool, &self.profile, table).await;
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"SELECT trim_scale("{}")::TEXT AS converted, "{}" AS link FROM "{}"."{}" WHERE id = $1"#,
            names[converted], names[&format!("{converted} conversion")], self.profile, table,
        )))
        .bind(id)
        .fetch_one(&self.pool)
        .await
        .unwrap();
        (row.get("converted"), row.get("link"))
    }

    async fn acceptance(&self, table: &str, id: i64, rate: &str) -> Option<i64> {
        let names = load_display_to_physical_map(&self.pool, &self.profile, table).await;
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            r#"SELECT "{}" FROM "{}"."{}" WHERE id = $1"#, names[rate], self.profile, table,
        )))
        .bind(id)
        .fetch_one(&self.pool)
        .await
        .unwrap()
    }

    async fn acceptance_of_proof(&self, proof: i64) -> i64 {
        sqlx::query_scalar(
            "SELECT (metadata.usage ->> 'accepted_rate_id')::BIGINT
             FROM conversions proof
             JOIN rate_evidence metadata ON metadata.id = proof.metadata_id AND metadata.schema_id = proof.schema_id
             JOIN schemas profile ON profile.id = proof.schema_id
             WHERE profile.name = $1 AND proof.id = $2 AND metadata.usage ->> 'kind' = 'record'",
        )
        .bind(&self.profile)
        .bind(proof)
        .fetch_one(&self.pool)
        .await
        .unwrap()
    }

    async fn conversion_count(&self) -> i64 {
        sqlx::query_scalar(
            "SELECT count(*) FROM conversions conversion
             JOIN schemas owner ON owner.id = conversion.schema_id WHERE owner.name = $1",
        )
        .bind(&self.profile)
        .fetch_one(&self.pool)
        .await
        .unwrap()
    }
}

fn message_key(status: &tonic::Status) -> &str {
    status
        .metadata()
        .get("kompress-message-key")
        .and_then(|key| key.to_str().ok())
        .unwrap_or_default()
}

fn quote_row(price: &str) -> Vec<(&'static str, CellValue)> {
    vec![
        ("Quote date", temporal_cell("2026-11-02")),
        ("Price", money_cell(price, "USD")),
    ]
}

async fn publish_ecb_rate(pool: &DatabaseContext, date: &str, currency: &str, units_per_eur: &str) {
    let payload_hash = "a".repeat(64);
    let date = date.parse::<jiff::civil::Date>().unwrap().to_sqlx();
    let batch: i64 = sqlx::query_scalar(
        "INSERT INTO rate_imports (source_id, requested_from, requested_through, endpoint)
         VALUES ('ecb', $1, $1, 'test') RETURNING id",
    )
    .bind(date)
    .fetch_one(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO official_rates (
             source_id, rate_date, accounting_currency, accounting_units,
             foreign_currency, foreign_units, source_record_key,
             source_payload_hash, observation_hash, import_batch_id
         )
         VALUES ('ecb', $1, 'EUR', 1, $2, $3::NUMERIC, $1::TEXT || ':' || $2, $4, $5, $6)",
    )
    .bind(date)
    .bind(currency)
    .bind(units_per_eur)
    .bind(&payload_hash)
    .bind(format!("{batch:064x}"))
    .bind(batch)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE rate_imports
         SET status = 'succeeded', completed_at = CURRENT_TIMESTAMP,
             verified_through_date = requested_through, source_payload_hash = $2,
             observation_count = 1, inserted_observation_count = 1
         WHERE id = $1",
    )
    .bind(batch)
    .bind(payload_hash)
    .execute(pool)
    .await
    .unwrap();
}

fn link(id: i64) -> CellValue {
    crate::common::link_cell(id)
}

impl Fixture {
    async fn quotes(&self) {
        self.create("quotes", vec![
            quote_date(), rate("Sale", "USD", "EUR"), column("Note", "text"), converted_price("USD", "Sale"),
        ]).await.unwrap();
    }

    async fn custom(&self, date: &str, currency: &str, units: &str) -> i64 {
        self.post("custom_rates", vec![
            ("rate_date", temporal_cell(date)), ("accounting_currency", text("EUR")),
            ("accounting_units", CellValue { kind: Some(Kind::Decimal("1".into())) }),
            ("foreign_currency", text(currency)),
            ("foreign_units", CellValue { kind: Some(Kind::Decimal(units.into())) }),
        ]).await.unwrap().0
    }

    async fn used_date(&self, id: i64) -> String {
        self.service.get_table_data(authorized(self.actor, GetTableDataRequest {
            profile_name: self.profile.clone(), table_name: "quotes".into(), id,
        })).await.unwrap().into_inner().data["Sale rate date"].clone()
    }
}

#[tokio::test]
#[serial(db)]
async fn every_mode_converts_and_keeps_the_actual_rate_date() {
    let f = Fixture::new().await;
    f.quotes().await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    publish_ecb_rate(&f.pool, "2026-11-02", "USD", "2.20").await;
    f.custom("2026-11-07", "USD", "1.10").await;
    publish_ecb_rate(&f.pool, "2026-11-06", "USD", "1.10").await;
    f.custom("2026-12-25", "USD", "1.10").await;
    for (mode, date, expected, stored_date) in [
        ("automatic", None, "100", "2026-10-30"),
        ("ecb_for_date", Some("2026-11-01"), "100", "2026-11-01"),
        ("manual", Some("2026-11-07"), "100", "2026-11-07"),
        ("ecb_for_date", Some("2026-11-08"), "100", "2026-11-08"),
        ("manual", Some("2026-12-25"), "100", "2026-12-25"),
    ] {
        let mut row = quote_row("110.00");
        row.push(("Sale rate mode", text(mode)));
        if let Some(date) = date { row.push(("Sale rate date", temporal_cell(date))); }
        let (id, revision) = f.post("quotes", row).await.unwrap();
        let stored = f.stored("quotes", id).await;
        assert_eq!(stored.0.as_deref(), Some(expected), "{mode}");
        assert!(stored.1.is_some());
        assert_eq!(f.used_date(id).await, stored_date);
        let used: jiff_sqlx::Date = sqlx::query_scalar(
            "SELECT metadata.rate_date FROM conversions proof
             JOIN rate_evidence metadata ON metadata.id = proof.metadata_id AND metadata.schema_id = proof.schema_id
             JOIN schemas profile ON profile.id = proof.schema_id WHERE profile.name = $1 AND proof.id = $2",
        ).bind(&f.profile).bind(stored.1.unwrap()).fetch_one(&f.pool).await.unwrap();
        assert_eq!(used.to_jiff().to_string(), match (mode, date) {
            ("manual", _) => stored_date,
            ("ecb_for_date", Some("2026-11-08")) => "2026-11-06",
            _ => "2026-10-30",
        });
        let change = vec![("Quote date", temporal_cell("2026-11-03"))];
        if mode == "automatic" {
            assert_eq!(message_key(&f.put("quotes", id, revision, change.clone()).await.unwrap_err()), "server-conversion-final");
            f.grant_rates().await;
            let request = f.review(id, revision, change, &[]);
            let preview = f.preview(&request).await.unwrap();
            f.apply(request, preview).await.unwrap();
            assert_eq!(f.stored("quotes", id).await.0.as_deref(), Some("50"));
            continue;
        }
        let revision = f.put("quotes", id, revision, change).await.unwrap();
        assert_eq!(f.used_date(id).await, stored_date);
        f.put("quotes", id, revision, Vec::new()).await.unwrap();
        assert_eq!(f.stored("quotes", id).await, stored, "plain save keeps the proof");
    }
}

#[tokio::test]
#[serial(db)]
async fn filling_an_empty_amount_keeps_the_accepted_official_observation() {
    let f = Fixture::new().await;
    let price = converted_price("USD", "Invoice");
    let tax = ColumnDefinition { name: "Tax".into(), ..price.clone() };
    f.create("quotes", vec![quote_date(), rate("Invoice", "USD", "EUR"), tax, price]).await.unwrap();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let (id, revision) = f.post("quotes", quote_row("110.00")).await.unwrap();
    let original = f.stored("quotes", id).await;
    assert_eq!(original.0.as_deref(), Some("100"));
    assert_eq!(f.stored_as("quotes", id, "Tax in EUR").await, (None, None));
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2.20").await;
    let revision = f.put("quotes", id, revision, vec![("Tax", money_cell("11.00", "USD"))]).await.unwrap();
    assert_eq!(f.stored("quotes", id).await, original);
    assert_eq!(f.stored_as("quotes", id, "Tax in EUR").await.0.as_deref(), Some("10"));
    assert_eq!(f.conversion_count().await, 2);
    assert_eq!(f.put("quotes", id, revision, Vec::new()).await.unwrap(), revision);
}

#[tokio::test]
#[serial(db)]
async fn missing_publications_wait_and_retry_on_each_save() {
    let f = Fixture::new().await;
    f.quotes().await;
    // The automatic case leaves an older Friday import for the Monday case.
    for mode in ["automatic", "ecb_for_date"] {
        let mut row = quote_row("110");
        row.push(("Sale rate mode", text(mode)));
        if mode == "ecb_for_date" { row.push(("Sale rate date", temporal_cell("2026-11-02"))); }
        let (id, revision) = f.post("quotes", row).await.unwrap();
        assert_eq!(f.stored("quotes", id).await, (None, None));
        let revision = f.put("quotes", id, revision, vec![("Note", text("still waiting"))]).await.unwrap();
        assert_eq!(f.stored("quotes", id).await, (None, None));
        publish_ecb_rate(&f.pool, if mode == "ecb_for_date" { "2026-11-02" } else { "2026-10-30" }, "USD", "1.10").await;
        f.put("quotes", id, revision, Vec::new()).await.unwrap();
        assert_eq!(f.stored("quotes", id).await.0.as_deref(), Some("100"));
    }
    let mut row = quote_row("110");
    row.extend([("Sale rate mode", text("ecb_for_date")), ("Sale rate date", temporal_cell("2099-01-05"))]);
    let (id, _) = f.post("quotes", row).await.unwrap();
    assert_eq!(f.stored("quotes", id).await, (None, None));
    assert_eq!(f.used_date(id).await, "2099-01-05");
}

#[tokio::test]
#[serial(db)]
async fn company_acceptance_reviews_a_waiting_conversion_and_keeps_a_manual_copy() {
    use common::proto::kompress::companies::{
        ApplyCompanyUpdatesRequest, CompanyApplyOutcome, CompanyLinkTarget, CompanyUpdateApproval,
        ListCompanyUpdatesRequest, PreviewCompanyUpdateRequest, companies_server::Companies,
    };
    use common::proto::kompress::table_definition::{LinkMode, LinkedValueDefinition};
    use server::modules::companies::grpc::CompaniesService;

    let f = Fixture::new().await;
    enable_profile_modules(&f.pool, &f.profile, &["company_directory"]).await;
    f.grant_rates().await;
    f.create("quotes", vec![
        quote_date(), rate("Sale", "USD", "EUR"), converted_price("USD", "Sale"), column("Supplier", "link(company_directory)"),
        ColumnDefinition {
            name: "Supplier name".into(),
            linked_value: Some(LinkedValueDefinition {
                link_column: "Supplier".into(), source_column: "name".into(),
                mode: LinkMode::Copied.into(), overridable: true,
            }),
            ..Default::default()
        },
    ]).await.unwrap();
    let (company, revision) = f.post("company_directory", vec![
        ("name", text("Original")), ("country_code", text("SK")),
    ]).await.unwrap();
    let mut row = quote_row("110");
    row.push(("Supplier", link(company)));
    let mut request = f.row("quotes", row);
    request.data.insert("Supplier name".into(), crate::common::manual_cell(text("Original")));
    let (id, _) = f.post_row(request).await.unwrap();
    f.put("company_directory", company, revision, vec![("name", text("Current"))]).await.unwrap();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;

    let service = CompaniesService::new(f.pool.clone(), f.pool.pool().clone(), f.service.indexer_tx.clone()).unwrap();
    let target = Some(CompanyLinkTarget {
        profile_name: f.profile.clone(), table_name: "quotes".into(), link_column: "Supplier".into(),
    });
    let updates = service.list_company_updates(authorized(f.actor, ListCompanyUpdatesRequest {
        target: target.clone(), ..Default::default()
    })).await.unwrap().into_inner().updates;
    assert_eq!(updates.len(), 1);
    assert!(updates[0].requires_impact_review);
    let proposal = updates[0].proposal;
    let approval = |preview_token| authorized(f.actor, ApplyCompanyUpdatesRequest {
        target: target.clone(),
        approvals: vec![CompanyUpdateApproval { proposal, preview_token, ..Default::default() }],
    });
    let result = service.apply_company_updates(approval(String::new())).await.unwrap().into_inner();
    assert_eq!(result.results[0].outcome(), CompanyApplyOutcome::Rejected);
    let preview = service.preview_company_update(authorized(f.actor, PreviewCompanyUpdateRequest {
        target: target.clone(), proposal, ..Default::default()
    })).await.unwrap().into_inner();
    assert_eq!(preview.conversions.len(), 1);
    assert!(preview.conversions[0].before.is_none());
    assert_eq!(preview.conversions[0].after.as_ref().unwrap().converted.as_ref().unwrap().amount, "100.00");
    assert_eq!(preview.underlying_copies.len(), 1);
    assert_eq!(preview.underlying_copies[0].after, Some(text("Current")));
    assert_eq!(preview.underlying_copies[0].retained_manual, Some(text("Original")));
    assert_eq!(f.stored("quotes", id).await, (None, None));
    let result = service.apply_company_updates(approval(preview.preview_token)).await.unwrap().into_inner();
    assert_eq!(result.results[0].outcome(), CompanyApplyOutcome::Applied);
    assert_eq!(f.stored("quotes", id).await.0.as_deref(), Some("100"));
    let saved = f.service.get_table_data(authorized(f.actor, GetTableDataRequest {
        profile_name: f.profile.clone(), table_name: "quotes".into(), id,
    })).await.unwrap().into_inner();
    assert_eq!(saved.data["Supplier name"], "Original");
    assert_eq!(saved.value_overrides[0].expected_value, "Current");
}

#[tokio::test]
#[serial(db)]
async fn switching_a_waiting_rate_to_automatic_clears_the_disabled_date() {
    let f = Fixture::new().await;
    let price = converted_price("USD", "Sale");
    let tax = ColumnDefinition { name: "Tax".into(), ..price.clone() };
    f.create("quotes", vec![quote_date(), rate("Sale", "USD", "EUR"), tax, price]).await.unwrap();
    let mut row = quote_row("110.00");
    row.extend([("Sale rate mode", text("ecb_for_date")), ("Sale rate date", temporal_cell("2026-11-02"))]);
    let (id, revision) = f.post("quotes", row).await.unwrap();
    let revision = f.put("quotes", id, revision, vec![("Sale rate mode", text("automatic"))]).await.unwrap();
    let read = f.service.get_table_data(authorized(f.actor, GetTableDataRequest {
        profile_name: f.profile.clone(), table_name: "quotes".into(), id,
    })).await.unwrap().into_inner();
    assert_eq!(read.data["Sale rate date"], "");
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    f.put("quotes", id, revision, vec![]).await.unwrap();
    assert_eq!(f.stored("quotes", id).await.0.as_deref(), Some("100"));
}

#[tokio::test]
#[serial(db)]
async fn automatic_date_preview_does_not_need_an_import_or_an_amount() {
    let f = Fixture::new().await;
    let preview = server::modules::exchange_rates::preview_direct_conversion(
        &f.pool, common::proto::kompress::exchange_rates::PreviewDirectConversionRequest {
            profile_name: f.profile.clone(), conversion_basis_date: "2026-11-02".into(),
            ..Default::default()
        },
    ).await.unwrap();
    assert_eq!(preview.rate_date.as_deref(), Some("2026-10-30"));
    assert!(preview.converted.is_none());
}

#[tokio::test]
#[serial(db)]
async fn manual_waits_for_the_exact_weekend_date_and_currency_pair() {
    let f = Fixture::new().await;
    f.quotes().await;
    f.custom("2026-10-30", "USD", "2.20").await;
    f.custom("2026-10-31", "CZK", "25").await;
    let mut row = quote_row("110");
    row.extend([("Sale rate mode", text("manual")), ("Sale rate date", temporal_cell("2026-10-31"))]);
    let (id, revision) = f.post("quotes", row).await.unwrap();
    assert_eq!(f.stored("quotes", id).await, (None, None));
    let rate = f.custom("2026-10-31", "USD", "1.10").await;
    f.put("quotes", id, revision, Vec::new()).await.unwrap();
    assert_eq!(f.stored("quotes", id).await.0.as_deref(), Some("100"));
    assert_eq!(f.used_date(id).await, "2026-10-31");
    assert_eq!(f.acceptance("quotes", id, "Sale rate").await, Some(rate));
}

#[tokio::test]
#[serial(db)]
async fn mode_inputs_and_saved_rate_pair_and_dates_are_checked() {
    let f = Fixture::new().await;
    f.quotes().await;
    let rate = f.custom("2026-11-02", "USD", "1.10").await;
    for (mode, date, rate_id, key) in [
        ("automatic", Some("2026-11-02"), None, "server-conversion-choice-empty"),
        ("ecb_for_date", None, None, "server-conversion-choice-required"),
        ("manual", None, None, "server-conversion-choice-required"),
        ("manual", Some("2026-11-02"), Some(rate), "server-conversion-generated"),
    ] {
        let mut row = quote_row("110");
        row.push(("Sale rate mode", text(mode)));
        if let Some(date) = date { row.push(("Sale rate date", temporal_cell(date))); }
        if let Some(rate) = rate_id { row.push(("Sale rate", link(rate))); }
        let error = f.post("quotes", row).await.unwrap_err();
        assert_eq!(message_key(&error), key, "{mode}: {error}");
    }
}

#[tokio::test]
#[serial(db)]
async fn reading_a_saved_custom_quote_or_its_evidence_requires_the_custom_table() {
    use common::proto::kompress::exchange_rates::{
        ExchangeRateDateRule, ExchangeRateSelection, ExchangeRateSource, ListConversionEvidenceRequest,
        PreviewDirectConversionRequest, exchange_rate_service_server::ExchangeRateService,
    };
    use server::modules::exchange_rates::application::grpc::ExchangeRateServiceImpl;

    let f = Fixture::new().await;
    f.quotes().await;
    f.grant_rates().await;
    let rate = f.custom("2026-11-02", "USD", "1.10").await;
    sqlx::query("DELETE FROM rate_sources WHERE schema_id = (SELECT id FROM schemas WHERE name = $1)")
        .bind(&f.profile).execute(&f.pool).await.unwrap();
    let mut row = quote_row("110.00");
    row.extend([("Sale rate mode", text("manual")), ("Sale rate date", temporal_cell("2026-11-02"))]);
    let (id, _) = f.post("quotes", row).await.unwrap();
    let service = ExchangeRateServiceImpl { db_pool: f.pool.pool().clone() };
    let lookup = ListConversionEvidenceRequest {
        profile_name: f.profile.clone(), table_name: "quotes".into(), record_id: id,
        column_name: "Price in EUR".into(), evidence_id: f.stored("quotes", id).await.1,
        ..Default::default()
    };
    let evidence = service.list_conversion_evidence(authorized(f.actor, lookup.clone())).await.unwrap().into_inner();
    assert_eq!(evidence.evidence[0].custom_rate_record_id, Some(rate));
    let sources: (String, String) = sqlx::query_as(
        "SELECT c.rate_source, accepted.usage->>'source_id' FROM conversions c
         JOIN rate_evidence e ON e.id = c.metadata_id
         JOIN rate_evidence accepted ON accepted.id = (e.usage->>'accepted_rate_id')::BIGINT WHERE c.id = $1",
    ).bind(lookup.evidence_id).fetch_one(&f.pool).await.unwrap();
    assert_eq!(sources, (String::new(), String::new()));
    for target_currency in [None, Some("EUR".into())] {
        let preview = server::modules::exchange_rates::preview_direct_conversion(&f.pool, PreviewDirectConversionRequest {
            profile_name: f.profile.clone(), conversion_basis_date: "2026-11-02".into(),
            target_currency, original: evidence.evidence[0].original.clone(),
            exchange_rate_selection: Some(ExchangeRateSelection {
                source: ExchangeRateSource::SavedCustom.into(),
                date_rule: ExchangeRateDateRule::SpecificPublicationDate.into(),
                specific_rate_date: Some("2026-11-02".into()), ..Default::default()
            }),
        }).await.unwrap();
        assert_eq!(preview.source_id, "");
        assert_eq!(preview.custom_rate_record_id, Some(rate));
    }
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('quote_writer', $1, 'deny_read')")
        .bind(format!("data:{}/custom_rates", f.profile)).execute(&f.pool).await.unwrap();
    server::auth::rbac::reload(&f.pool).await.unwrap();
    let error = service.list_conversion_evidence(authorized(f.actor, lookup)).await.unwrap_err();
    assert_eq!(error.code(), Code::PermissionDenied);
    let preview = PreviewDirectConversionRequest {
        profile_name: f.profile.clone(), conversion_basis_date: "2026-11-02".into(),
        target_currency: Some("EUR".into()), original: evidence.evidence[0].original.clone(),
        exchange_rate_selection: Some(ExchangeRateSelection {
            source: ExchangeRateSource::SavedCustom.into(),
            date_rule: ExchangeRateDateRule::PreviousPublication.into(),
            custom_rate_record_id: Some(rate), ..Default::default()
        }),
    };
    let error = service.preview_direct_conversion(authorized(f.actor, preview)).await.unwrap_err();
    assert_eq!(error.code(), Code::PermissionDenied);
}

#[tokio::test]
#[serial(db)]
async fn only_replacing_the_accepted_rate_needs_review_and_the_proposed_choice_must_be_valid() {
    let f = Fixture::new().await;
    f.quotes().await;
    f.custom("2026-11-02", "USD", "1.10").await;
    let other = f.custom("2026-10-30", "USD", "1.10").await;
    let mut row = quote_row("110");
    row.extend([("Sale rate mode", text("manual")),
        ("Sale rate date", temporal_cell("2026-11-02"))]);
    let (id, revision) = f.post("quotes", row).await.unwrap();
    let stored = f.stored("quotes", id).await;
    let accepted = f.acceptance("quotes", id, "Sale").await;
    let mut revision = revision;
    for (price, expected) in [("220", "200"), ("110", "100")] {
        revision = f.put("quotes", id, revision, vec![("Price", money_cell(price, "USD"))]).await.unwrap();
        assert_eq!(f.acceptance("quotes", id, "Sale").await, accepted);
        let updated = f.stored("quotes", id).await;
        assert_eq!(updated.0.as_deref(), Some(expected));
        assert_ne!(updated.1, stored.1);
    }
    let stored = f.stored("quotes", id).await;
    publish_ecb_rate(&f.pool, "2026-11-02", "USD", "1.10").await;
    for change in [
        ("Sale rate mode", text("ecb_for_date")),
        ("Sale rate date", temporal_cell("2026-10-30")),
    ] {
        let error = f.put("quotes", id, revision, vec![change]).await.unwrap_err();
        assert_eq!(message_key(&error), "server-conversion-final");
        assert_eq!(f.stored("quotes", id).await, stored);
    }
    let error = f.put("quotes", id, revision, vec![("Sale rate", link(other))]).await.unwrap_err();
    assert_eq!(message_key(&error), "server-conversion-generated");
    f.grant_rates().await;
    assert_eq!(f.stored("quotes", id).await, stored);
    let request = f.review(id, revision, vec![("Note", text("unchanged conversion"))], &[]);
    let preview = f.preview(&request).await.unwrap();
    assert!(preview.conversions.is_empty());
    let revision = f.apply(request, preview).await.unwrap();
    assert_eq!(f.stored("quotes", id).await, stored);
    let request = f.review(id, revision, vec![
        ("Sale rate date", temporal_cell("2026-10-30")),
    ], &[]);
    let preview = f.preview(&request).await.unwrap();
    assert_eq!(preview.conversions[0].after.as_ref().unwrap().custom_rate_record_id, Some(other));
    let revision = f.apply(request, preview).await.unwrap();
    assert_eq!(f.used_date(id).await, "2026-10-30");
    assert_ne!(f.stored("quotes", id).await.1, stored.1);

    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2.20").await;
    let request = f.review(id, revision, vec![("Sale rate mode", text("automatic"))], &[]);
    let preview = f.preview(&request).await.unwrap();
    let after = preview.conversions[0].after.as_ref().unwrap();
    assert_eq!(after.custom_rate_record_id, None);
    assert_eq!(after.converted.as_ref().unwrap().amount, "50.00");
    f.apply(request, preview).await.unwrap();
    assert_eq!(f.stored("quotes", id).await.0.as_deref(), Some("50"));
}

#[tokio::test]
#[serial(db)]
async fn reviewed_amount_edits_keep_the_original_quote_and_preserve_even_a_recent_version() {
    let f = Fixture::new().await;
    f.quotes().await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let (id, revision) = f.post("quotes", quote_row("110.00")).await.unwrap();
    let original = f.stored("quotes", id).await.1.unwrap();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2.20").await;
    let unchanged = f.review(id, revision, vec![], &[]);
    let preview = f.preview(&unchanged).await.unwrap();
    assert!(preview.conversions.is_empty());
    assert_eq!(f.apply(unchanged, preview).await.unwrap(), revision);

    let request = f.review(id, revision, vec![("Price", money_cell("220.00", "USD"))], &[]);
    assert_eq!(f.preview(&request).await.unwrap_err().code(), Code::PermissionDenied);
    f.grant_rates().await;
    let preview = f.preview(&request).await.unwrap();
    assert_eq!(preview.conversions.len(), 1);
    let change = &preview.conversions[0];
    assert_eq!((&change.table_name[..], change.id, &change.amount_column[..]), ("quotes", id, "Price"));
    let before = change.before.as_ref().unwrap();
    let after = change.after.as_ref().unwrap();
    assert_eq!(before.evidence_id, original);
    assert!(!before.evidence_created_at.is_empty());
    assert_eq!(after.evidence_id, 0);
    assert!(after.evidence_created_at.is_empty());
    assert_eq!(after.official_observation_id, before.official_observation_id);
    assert_eq!(after.converted.as_ref().unwrap().amount, "200.00");
    assert!(!preview.changes.iter().any(|change| change.column == "Price in EUR conversion"));
    assert_eq!(f.conversion_count().await, 1);
    let changed = f.review(id, revision, vec![("Price", money_cell("330.00", "USD"))], &[]);
    assert_eq!(f.apply(changed, preview.clone()).await.unwrap_err().code(), Code::Aborted);
    assert_eq!(f.apply(request, preview.clone()).await.unwrap(), after.row_revision);
    let (converted, replacement) = f.stored("quotes", id).await;
    assert_eq!(converted.as_deref(), Some("200"));
    assert_ne!(replacement.unwrap(), original);
    assert_eq!(f.conversion_count().await, 2);
    let saved = server::tables_data::get_table_data_version_for_timezone(
        &f.pool, common::proto::kompress::tables_data::GetTableDataVersionRequest {
            profile_name: f.profile.clone(), table_name: "quotes".into(), id, version: 1,
        }, "UTC",
    ).await.unwrap();
    assert_eq!(saved.data["Price"], "110.00");
    assert_eq!(saved.data["Price in EUR conversion"], original.to_string());
}

#[tokio::test]
#[serial(db)]
async fn refresh_resolves_only_the_public_rate_alias_and_binds_all_its_amounts() {
    let f = Fixture::new().await;
    f.grant_rates().await;
    let member = |name: &str| ColumnDefinition {
        name: name.into(),
        ..converted_price("USD", "Invoice")
    };
    f.create("quotes", vec![
        quote_date(), rate("Invoice", "USD", "EUR"), member("Net"), member("Tax"),
        rate("Payment", "USD", "EUR"), converted_price("USD", "Payment"),
    ]).await.unwrap();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let mut row = quote_row("110.00");
    row.extend([("Net", money_cell("110.00", "USD")), ("Tax", money_cell("22.00", "USD"))]);
    let (id, revision) = f.post("quotes", row).await.unwrap();
    let independent = f.stored("quotes", id).await;
    let payment = f.acceptance("quotes", id, "Payment").await.unwrap();
    let invoice = f.acceptance("quotes", id, "Invoice").await.unwrap();
    assert_ne!(invoice, payment);
    assert_eq!(f.acceptance_of_proof(independent.1.unwrap()).await, payment);
    for column in ["Net in EUR", "Tax in EUR"] {
        let proof = f.stored_as("quotes", id, column).await.1.unwrap();
        assert_eq!(f.acceptance_of_proof(proof).await, invoice);
    }
    let names = load_display_to_physical_map(&f.pool, &f.profile, "quotes").await;
    let renamed = &names["Quote date"];
    crate::common::set_single_column_alias(&f.pool, crate::common::SingleColumnAliasChange {
        profile_name: f.profile.clone(), table_name: "quotes".into(),
        old_column_name: "Invoice".into(), new_column_name: renamed.clone(),
    }).await.unwrap();
    for aliases in [
        &["unknown"][..], &["Invoice"], &[names["Invoice"].as_str()], &["Net"], &["Tax"],
        &["Quote date"], &["Tax in EUR"], &["Invoice rate"], &["Payment", "PAYMENT"],
    ] {
        let invalid = f.review(id, revision, vec![], aliases);
        assert_eq!(f.preview(&invalid).await.unwrap_err().code(), Code::InvalidArgument);
    }
    let request = f.review(id, revision, vec![], &[renamed]);
    let no_change = f.preview(&request).await.unwrap();
    assert_eq!(no_change.conversions.len(), 2);
    assert!(no_change.conversions.iter().all(|change| change.before == change.after));
    let other = f.review(id, revision, vec![], &["Payment"]);
    assert_eq!(f.apply(other, no_change).await.unwrap_err().code(), Code::Aborted);
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2.20").await;
    let stale = f.preview(&request).await.unwrap();
    assert_eq!(stale.conversions.len(), 2);
    assert!(stale.conversions.iter().all(|change| change.rate_column == renamed.as_str()));
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "4.40").await;
    assert_eq!(f.apply(request.clone(), stale).await.unwrap_err().code(), Code::Aborted);
    assert_eq!(f.conversion_count().await, 3);
    let preview = f.preview(&request).await.unwrap();
    f.apply(request, preview).await.unwrap();
    assert_eq!(f.stored_as("quotes", id, "Net in EUR").await.0.as_deref(), Some("25"));
    assert_eq!(f.stored_as("quotes", id, "Tax in EUR").await.0.as_deref(), Some("5"));
    assert_eq!(f.stored("quotes", id).await, independent);
    assert_eq!(f.acceptance("quotes", id, "Payment").await, Some(payment));
    let refreshed = f.acceptance("quotes", id, renamed).await.unwrap();
    assert_ne!(refreshed, invoice);
    for column in ["Net in EUR", "Tax in EUR"] {
        let proof = f.stored_as("quotes", id, column).await.1.unwrap();
        assert_eq!(f.acceptance_of_proof(proof).await, refreshed);
    }
    assert_eq!(f.conversion_count().await, 5);
}

#[tokio::test]
#[serial(db)]
async fn clearing_the_last_amount_still_binds_the_replacement_rate_to_the_review() {
    let f = Fixture::new().await;
    f.grant_rates().await;
    f.quotes().await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let (id, revision) = f.post("quotes", quote_row("110.00")).await.unwrap();
    let old = f.acceptance("quotes", id, "Sale").await.unwrap();
    let proof = f.stored("quotes", id).await.1.unwrap();

    let clear = CellValue { kind: Some(Kind::Empty(Default::default())) };
    let request = f.review(id, revision, vec![("Price", clear)], &["Sale"]);
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2.20").await;
    let preview = f.preview(&request).await.unwrap();
    assert_eq!(preview.conversions.len(), 2);
    let price = preview.conversions.iter().find(|row| row.amount_column == "Price").unwrap();
    assert_eq!(price.before.as_ref().unwrap().evidence_id, proof);
    assert!(price.after.is_none() && !price.waiting);
    let quote = preview.conversions.iter().find(|row| row.amount_column.is_empty()).unwrap();
    assert_eq!(quote.rate_column, "Sale");
    assert_ne!(quote.before_rate.as_ref().unwrap().official_observation_id,
               quote.after_rate.as_ref().unwrap().official_observation_id);
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "4.40").await;
    assert_eq!(f.apply(request.clone(), preview).await.unwrap_err().code(), Code::Aborted);
    assert_eq!(f.acceptance("quotes", id, "Sale").await, Some(old));
    assert_eq!(f.stored("quotes", id).await.1, Some(proof));

    let preview = f.preview(&request).await.unwrap();
    let revision = f.apply(request, preview).await.unwrap();
    let new = f.acceptance("quotes", id, "Sale").await.unwrap();
    assert_ne!(new, old);
    assert_eq!(f.stored("quotes", id).await, (None, None));
    assert_eq!(f.acceptance_of_proof(proof).await, old);
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "5.50").await;
    f.put("quotes", id, revision, vec![("Price", money_cell("110.00", "USD"))]).await.unwrap();
    let (amount, proof) = f.stored("quotes", id).await;
    assert_eq!(amount.as_deref(), Some("25"));
    assert_eq!(f.acceptance_of_proof(proof.unwrap()).await, new);
}

#[tokio::test]
#[serial(db)]
async fn refreshing_a_manual_rate_accepts_its_current_version_and_requires_a_date() {
    let f = Fixture::new().await;
    f.quotes().await;
    f.grant_rates().await;
    let rate = f.custom("2026-11-02", "USD", "1.10").await;
    let mut row = quote_row("110.00");
    row.extend([("Sale rate mode", text("manual")), ("Sale rate date", temporal_cell("2026-11-02"))]);
    let (id, revision) = f.post("quotes", row).await.unwrap();
    let tampered = f.review(id, revision, vec![
        ("Sale rate date", temporal_cell("2026-10-30")), ("Note", text("wrong date")),
    ], &[]);
    assert_eq!(message_key(&f.preview(&tampered).await.unwrap_err()), "server-conversion-replacement-unavailable");
    let cleared = f.review(id, revision, vec![
        ("Sale rate date", CellValue { kind: Some(Kind::Empty(Default::default())) }),
    ], &[]);
    assert_eq!(message_key(&f.preview(&cleared).await.unwrap_err()), "server-conversion-choice-required");
    assert_eq!(f.used_date(id).await, "2026-11-02");
    f.put("custom_rates", rate, 1, vec![("foreign_units", CellValue {
        kind: Some(Kind::Decimal("2.20".into())),
    })]).await.unwrap();
    let request = f.review(id, revision, vec![], &["Sale"]);
    let preview = f.preview(&request).await.unwrap();
    let change = &preview.conversions[0];
    assert_eq!(change.before.as_ref().unwrap().custom_rate_version, Some(1));
    assert_eq!(change.after.as_ref().unwrap().custom_rate_version, Some(2));
    let revision = f.apply(request, preview).await.unwrap();
    assert_eq!(f.stored("quotes", id).await.0.as_deref(), Some("50"));
    let request = f.review(id, revision, vec![("Price", money_cell("220.00", "USD"))], &[]);
    assert_eq!(f.preview(&request).await.unwrap().conversions[0].after.as_ref().unwrap().custom_rate_version, Some(2));
}

#[tokio::test]
#[serial(db)]
async fn an_empty_review_can_accept_a_missing_publication_only_after_it_is_previewed() {
    let f = Fixture::new().await;
    f.quotes().await;
    f.grant_rates().await;
    let (id, revision) = f.post("quotes", quote_row("110.00")).await.unwrap();
    let refresh = f.review(id, revision, vec![], &["Sale"]);
    let preview = f.preview(&refresh).await.unwrap();
    assert!(preview.conversions[0].waiting);
    assert!(preview.conversions[0].after.is_none());
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    assert_eq!(f.apply(refresh, preview).await.unwrap_err().code(), Code::Aborted);
    assert_eq!(f.conversion_count().await, 0);
    let request = f.review(id, revision, vec![], &[]);
    let preview = f.preview(&request).await.unwrap();
    assert!(!preview.conversions[0].waiting);
    assert!(preview.conversions[0].before.is_none());
    assert!(preview.conversions[0].after.is_some());
    f.apply(request, preview).await.unwrap();
    assert_eq!(f.stored("quotes", id).await.0.as_deref(), Some("100"));
}

#[tokio::test]
#[serial(db)]
async fn a_table_can_only_declare_a_conversion_it_can_carry() {
    let fixture = Fixture::new().await;
    let refused = |result: Result<(), tonic::Status>, key: &str| {
        let status = result.unwrap_err();
        assert_eq!(message_key(&status), key, "{status:?}");
    };
    // A money declaration can never imply a rate, even when only one exists.
    for missing in ["", "Other"] {
        let rejected = fixture.create("unbound", vec![
            quote_date(), rate("Sale", "USD", "EUR"), converted_price("USD", missing),
        ]).await.unwrap_err();
        assert_eq!(rejected.code(), Code::InvalidArgument);
    }
    // No such date column.
    refused(
        fixture.create("a", vec![rate("Sale", "USD", "EUR"), converted_price("USD", "Sale")]).await,
        "server-conversion-date",
    );
    // The date is optional, so a row could have no rate date.
    refused(
        fixture
            .create("b", vec![column("Quote date", "date"), rate("Sale", "USD", "EUR"), converted_price("USD", "Sale")])
            .await,
        "server-conversion-date",
    );
    // Not a date.
    refused(
        fixture
            .create(
                "c",
                vec![
                    ColumnDefinition { required: true, ..column("Quote date", "text") },
                    rate("Sale", "USD", "EUR"), converted_price("USD", "Sale"),
                ],
            )
            .await,
        "server-conversion-date",
    );
    // One side must be the accounting currency.
    refused(
        fixture
            .create("d", vec![quote_date(), rate("Sale", "USD", "CZK"), converted_price("USD", "Sale")])
            .await,
        "server-conversion-target",
    );
    // Only money converts.
    refused(
        fixture
            .create(
                "e",
                vec![
                    quote_date(),
                    rate("Sale", "USD", "EUR"),
                    ColumnDefinition { field_type: "text".into(), ..converted_price("", "Sale") },
                ],
            )
            .await,
        "server-conversion-not-money",
    );
}

#[tokio::test]
#[serial(db)]
async fn the_columns_of_a_conversion_cannot_be_removed_from_under_it() {
    let fixture = Fixture::new().await;
    fixture
        .create("quotes", vec![
            column("Note", "text"), quote_date(), rate("Sale", "USD", "EUR"), converted_price("USD", "Sale"),
        ])
        .await
        .unwrap();
    let ids: HashMap<String, i64> = sqlx::query_as::<_, (String, i64)>(
        "SELECT tdc.display_name, tdc.id FROM table_definition_columns tdc
         JOIN table_definitions td ON td.id = tdc.table_definition_id
         JOIN schemas s ON s.id = td.schema_id
         WHERE s.name = $1 AND td.table_name = 'quotes'",
    )
    .bind(&fixture.profile)
    .fetch_all(&fixture.pool)
    .await
    .unwrap()
    .into_iter()
    .collect();
    let remove = |columns: Vec<i64>, version: i64| {
        put_table_definition(
            &fixture.pool,
            PutTableDefinitionRequest {
                profile_name: fixture.profile.clone(),
                table_name: "quotes".into(),
                new_table_name: "quotes".into(),
                expected_row_version: version,
                remove_column_ids: columns,
                ..Default::default()
            },
        )
    };
    // The date is what the rate is looked up by.
    let refused = remove(vec![ids["Quote date"]], 1).await.unwrap_err();
    assert_eq!(message_key(&refused), "server-conversion-removal", "{refused:?}");
    // The generated columns only go together with their amount.
    for name in ["Price", "Price in EUR", "Price in EUR conversion"] {
        let refused = remove(vec![ids[name]], 1).await.unwrap_err();
        assert_eq!(message_key(&refused), "server-template-bd9e8dec00e8", "{name}: {refused:?}");
    }
    let selection = vec![ids["Sale"], ids["Sale rate mode"], ids["Sale rate date"], ids["Sale rate"]];
    let refused = remove(selection.clone(), 1).await.unwrap_err();
    assert_eq!(message_key(&refused), "server-conversion-removal");
    remove(vec![ids["Price"], ids["Price in EUR"], ids["Price in EUR conversion"]], 1).await.unwrap();
    let refused = remove(vec![ids["Quote date"]], 2).await.unwrap_err();
    assert_eq!(message_key(&refused), "server-conversion-removal");
    remove(selection, 2).await.unwrap();
    remove(vec![ids["Quote date"]], 3).await.unwrap();
}

#[tokio::test]
#[serial(db)]
async fn a_conversion_needs_the_exchange_rates_module_and_keeps_it_on() {
    use common::proto::kompress::table_definition::{
        GetModuleConfigurationRequest, ModuleScope, SetModuleConfigurationRequest, module_scope,
        table_definition_server::TableDefinition,
    };
    use server::table_definition::grpc::TableDefinitionService;

    let fixture = Fixture::new().await;
    let profile = crate::common::unique_profile_name();
    enable_profile_modules(&fixture.pool, &profile, &[]).await;
    let definition = PostTableDefinitionRequest {
        profile_name: profile.clone(),
        table_name: "quotes".into(),
        columns: vec![quote_date(), rate("Sale", "USD", "EUR"), converted_price("USD", "Sale")],
        ..Default::default()
    };
    let refused = post_table_definition(&fixture.pool, definition.clone()).await.unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition, "{refused:?}");
    assert!(refused.message().contains("exchange_rates"), "{refused:?}");

    enable_profile_modules(&fixture.pool, &profile, &["exchange_rates"]).await;
    post_table_definition(&fixture.pool, definition).await.unwrap();

    let service = TableDefinitionService::new(fixture.pool.clone());
    let scope = Some(ModuleScope {
        target: Some(module_scope::Target::ProfileName(profile)),
    });
    let enabled = service
        .get_module_configuration(superadmin_request(GetModuleConfigurationRequest {
            scope: scope.clone(),
        }))
        .await
        .unwrap()
        .into_inner()
        .selected_modules;
    let refused = service
        .set_module_configuration(superadmin_request(SetModuleConfigurationRequest {
            data_access_updates: Vec::new(),
            accounting_currency: String::new(),
            scope,
            enabled_modules: enabled.into_iter().filter(|module| module != "exchange_rates").collect(),
        }))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition, "{refused:?}");
}

/// One verified ECB publication, so a save with no rate choice has something to find.

#[tokio::test]
#[serial(db)]
async fn an_imported_row_converts_like_a_saved_one() {
    let fixture = Fixture::new().await;
    fixture
        .create("quotes", vec![quote_date(), rate("Sale", "USD", "EUR"), converted_price("USD", "Sale")])
        .await
        .unwrap();
    publish_ecb_rate(&fixture.pool, "2026-10-30", "USD", "1.10").await;
    let row = |extra: Option<(&str, CellValue)>| {
        let mut data = HashMap::from([
            ("Quote date".to_string(), temporal_cell("2026-11-02")),
            ("Price".to_string(), money_cell("110.00", "USD")),
        ]);
        if let Some((name, cell)) = extra {
            data.insert(name.to_string(), cell);
        }
        TableDataImportRow {
            data: common::cell_input::value_writes(data),
            link_matches: Vec::new(),
            reference_match: ImportReferenceMatch::Key as i32,
        }
    };
    let import = |rows: Vec<TableDataImportRow>| async {
        let revision: i64 = sqlx::query_scalar(
            "SELECT definition.import_revision FROM table_definitions definition
             JOIN schemas profile ON profile.id = definition.schema_id
             WHERE profile.name = $1 AND definition.table_name = 'quotes'",
        )
        .bind(&fixture.profile)
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
        let import_id = fixture
            .service
            .begin_table_data_import(authorized(
                fixture.actor,
                BeginTableDataImportRequest { profile_name: fixture.profile.clone() },
            ))
            .await?
            .into_inner()
            .import_id;
        fixture
            .service
            .stage_table_data_import(authorized(
                fixture.actor,
                StageTableDataImportRequest {
                    import_id: import_id.clone(),
                    table_name: "quotes".into(),
                    rows,
                    expected_table_revision: revision,
                },
            ))
            .await?;
        fixture
            .service
            .commit_table_data_import(authorized(
                fixture.actor,
                CommitTableDataImportRequest { import_id },
            ))
            .await
    };

    // A file cannot bring its own converted value.
    let refused = import(vec![row(Some(("Price in EUR", money_cell("1.00", "EUR"))))])
        .await
        .unwrap_err();
    assert_eq!(message_key(&refused), "server-conversion-generated", "{refused:?}");
    assert_eq!(fixture.conversion_count().await, 0);

    assert_eq!(import(vec![row(None)]).await.unwrap().into_inner().inserted_rows, 1);
    let id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"SELECT id FROM "{}"."quotes""#,
        fixture.profile
    )))
    .fetch_one(&fixture.pool)
    .await
    .unwrap();
    let (converted, link) = fixture.stored("quotes", id).await;
    assert_eq!(converted.as_deref(), Some("100"));
    assert!(link.is_some());
    assert_eq!(fixture.conversion_count().await, 1);
    let custom = fixture.custom("2026-10-31", "USD", "1.10").await;
    let refused = import(vec![row(Some(("Sale rate", crate::common::link_cell(custom))))]).await.unwrap_err();
    assert_eq!(message_key(&refused), "server-conversion-generated");
    let mut rows = Vec::new();
    for (mode, date) in [("manual", "2026-10-31"), ("manual", "2026-11-01"),
        ("ecb_for_date", "2026-11-01"), ("ecb_for_date", "2026-11-02")] {
        let mut item = row(Some(("Sale rate mode", text(mode))));
        item.data.insert("Sale rate date".into(), temporal_cell(date).into());
        rows.push(item);
    }
    assert_eq!(import(rows).await.unwrap().into_inner().inserted_rows, 4);
    assert_eq!(fixture.conversion_count().await, 3);
}

#[tokio::test]
#[serial(db)]
async fn healthcheck_lists_waiting_rows_until_a_resave_converts_them() {
    use common::proto::kompress::exchange_rates::{
        exchange_rate_service_server::ExchangeRateService, WaitingConversionsRequest, WaitingReason,
    };
    use server::modules::exchange_rates::application::grpc::ExchangeRateServiceImpl;

    let fixture = Fixture::new().await;
    fixture.create("quotes", vec![quote_date(), rate("Sale", "USD", "EUR"), converted_price("USD", "Sale")]).await.unwrap();
    let (waiting_id, revision) = fixture.post("quotes", quote_row("110.00")).await.unwrap();
    assert_eq!(fixture.stored("quotes", waiting_id).await, (None, None));
    fixture.custom("2026-11-02", "USD", "1.10").await;
    let mut filled = quote_row("220.00");
    filled.extend([("Sale rate mode", text("manual")), ("Sale rate date", temporal_cell("2026-11-02"))]);
    let (filled_id, _) = fixture.post("quotes", filled).await.unwrap();
    let service = ExchangeRateServiceImpl { db_pool: fixture.pool.pool().clone() };
    let request = || authorized(fixture.actor, WaitingConversionsRequest { profile_name: fixture.profile.clone() });
    fixture.grant_rates().await;

    let listed = service.list_waiting_conversions(request()).await.unwrap().into_inner();
    assert!(!listed.has_more);
    assert_eq!(listed.rows.len(), 1);
    let row = &listed.rows[0];
    assert_eq!(row.table_name, "quotes");
    assert_eq!(row.record_id, waiting_id);
    assert_ne!(row.record_id, filled_id);
    assert_eq!(row.rate_column, "Sale");
    assert_eq!(row.amount_column_name, "Price");
    assert_eq!(row.amount.as_ref().unwrap().amount, "110.00");
    assert_eq!(row.amount.as_ref().unwrap().currency, "USD");
    assert_eq!(row.target_currency, "EUR");
    assert_eq!(row.date, "2026-11-02");
    assert!(matches!(row.reason(), WaitingReason::Coverage | WaitingReason::Publication));

    sqlx::query("DELETE FROM role_permissions WHERE role = 'quote_writer' AND action = 'update'")
        .execute(&fixture.pool).await.unwrap();
    server::auth::rbac::reload(&fixture.pool).await.unwrap();
    assert!(service.list_waiting_conversions(request()).await.unwrap().into_inner().rows.is_empty());
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('quote_writer', $1, 'update')")
        .bind(format!("data:{}/*", fixture.profile)).execute(&fixture.pool).await.unwrap();
    server::auth::rbac::reload(&fixture.pool).await.unwrap();
    publish_ecb_rate(&fixture.pool, "2026-10-30", "USD", "1.10").await;
    let ready = service.list_waiting_conversions(request()).await.unwrap().into_inner();
    assert_eq!(ready.rows[0].reason(), WaitingReason::Ready);
    let resaved_revision = fixture.put("quotes", waiting_id, revision, quote_row("110.00")).await.unwrap();
    let stored = fixture.stored("quotes", waiting_id).await;
    assert_eq!(stored.0.as_deref(), Some("100"));
    let proof_id = stored.1.unwrap();
    let proof = sqlx::query(
        "SELECT conversion.selected_by_user_id, evidence.usage ->> 'row_revision' AS revision
         FROM conversions conversion JOIN rate_evidence evidence ON evidence.id = conversion.metadata_id
         WHERE conversion.id = $1",
    ).bind(proof_id).fetch_one(&fixture.pool).await.unwrap();
    assert_eq!(proof.get::<Uuid, _>("selected_by_user_id"), fixture.actor);
    let read = fixture.service.get_table_data(authorized(fixture.actor, GetTableDataRequest {
        profile_name: fixture.profile.clone(), table_name: "quotes".into(), id: waiting_id,
    })).await.unwrap().into_inner();
    assert!(resaved_revision > revision);
    assert_eq!(read.data["row_revision"], resaved_revision.to_string());
    assert_eq!(proof.get::<String, _>("revision"), read.data["row_revision"]);
    assert_eq!(read.resolved_links["Price in EUR conversion"].id, proof_id);
    assert!(service.list_waiting_conversions(request()).await.unwrap().into_inner().rows.is_empty());
}

#[tokio::test]
#[serial(db)]
async fn changing_written_row_currency_requires_a_review_and_a_matching_pair() {
    let f = Fixture::new().await;
    let mut price = converted_price("", "Sale");
    price.row_currency = Some(RowCurrencyDefinition { fill: CurrencyFill::Manual as i32, ..Default::default() });
    f.create("quotes", vec![quote_date(), rate("Sale", "", "EUR"), price]).await.unwrap();
    f.custom("2026-11-02", "USD", "1.10").await;
    let (id, revision) = f.post("quotes", vec![
        ("Quote date", temporal_cell("2026-11-02")), ("Price", money_cell("110", "USD")), ("currency", text("USD")),
        ("Sale rate mode", text("manual")), ("Sale rate date", temporal_cell("2026-11-02")),
    ]).await.unwrap();
    let before = f.stored("quotes", id).await;
    let error = f.put("quotes", id, revision, vec![("Price", money_cell("110", "CZK")), ("currency", text("CZK"))]).await.unwrap_err();
    assert_eq!(message_key(&error), "server-conversion-replacement-unavailable");
    assert_eq!(f.stored("quotes", id).await, before);
    f.grant_rates().await;
    let request = f.review(id, revision, vec![
        ("Price", money_cell("110", "CZK")), ("currency", text("CZK")),
    ], &[]);
    assert_eq!(message_key(&f.preview(&request).await.unwrap_err()), "server-conversion-replacement-unavailable");
    f.custom("2026-11-02", "CZK", "25").await;
    let preview = f.preview(&request).await.unwrap();
    let change = &preview.conversions[0];
    assert_eq!(change.before.as_ref().unwrap().original.as_ref().unwrap().currency, "USD");
    assert_eq!(change.after.as_ref().unwrap().original.as_ref().unwrap().currency, "CZK");
    f.apply(request, preview).await.unwrap();
    assert_eq!(f.stored("quotes", id).await.0.as_deref(), Some("4.4"));
}

#[tokio::test]
#[serial(db)]
async fn rate_companions_keep_their_roles_under_public_aliases() {
    use common::proto::kompress::table_definition::GeneratedColumnAlias;
    use common::proto::kompress::table_structure::{CompanionRole, GetTableStructureRequest};
    let f = Fixture::new().await;
    post_table_definition(&f.pool, PostTableDefinitionRequest {
        profile_name: f.profile.clone(), table_name: "quotes".into(),
        columns: vec![quote_date(), rate("Sale", "USD", "EUR"), converted_price("USD", "Sale")],
        generated_aliases: vec![
            GeneratedColumnAlias { generated_name: "Sale rate mode".into(), alias: "11".into() },
            GeneratedColumnAlias { generated_name: "Sale rate date".into(), alias: "Publication".into() },
            GeneratedColumnAlias { generated_name: "Sale rate".into(), alias: "Saved quote".into() },
        ],
        ..Default::default()
    }).await.unwrap();
    let structure = server::table_structure::get_table_structure(&f.pool, GetTableStructureRequest {
        profile_name: f.profile.clone(), table_names: vec!["quotes".into()],
    }).await.unwrap();
    let columns = &structure.table_structures["quotes"].columns;
    for (alias, role) in [("11", CompanionRole::RateMode), ("Publication", CompanionRole::RateDate), ("Saved quote", CompanionRole::Rate)] {
        let column = columns.iter().find(|column| column.name == alias).unwrap();
        assert_eq!(column.generated_role, role as i32);
        assert!(column.generated);
        assert_eq!(column.read_only, role == CompanionRole::Rate);
        assert_eq!(column.generated_from, "Sale");
    }
    let mut row = quote_row("110");
    row.extend([("11", text("ecb_for_date"))]);
    let error = f.post("quotes", row).await.unwrap_err();
    assert_eq!(message_key(&error), "server-conversion-choice-required");
    assert!(error.message().contains("Publication"));
}

#[tokio::test]
#[serial(db)]
async fn saved_rates_convert_in_the_reverse_direction_too() {
    let f = Fixture::new().await;
    f.create("quotes", vec![quote_date(), rate("Sale", "EUR", "USD"), converted_price("EUR", "Sale")]).await.unwrap();
    f.custom("2026-11-02", "USD", "1.10").await;
    let (id, _) = f.post("quotes", vec![
        ("Quote date", temporal_cell("2026-11-02")), ("Price", money_cell("100", "EUR")),
        ("Sale rate mode", text("manual")), ("Sale rate date", temporal_cell("2026-11-02")),
    ]).await.unwrap();
    let stored = f.stored_as("quotes", id, "Price in USD").await;
    assert_eq!(stored.0.as_deref(), Some("110"));
    assert!(stored.1.is_some());
}

#[tokio::test]
#[serial(db)]
async fn an_amount_already_in_the_target_keeps_its_value_without_a_rate_or_proof() {
    let f = Fixture::new().await;
    let mut price = converted_price("", "Sale");
    price.row_currency = Some(RowCurrencyDefinition { fill: CurrencyFill::Manual as i32, ..Default::default() });
    f.create("quotes", vec![quote_date(), rate("Sale", "", "EUR"), price]).await.unwrap();
    let (id, revision) = f.post("quotes", vec![
        ("Quote date", temporal_cell("2026-11-02")), ("Price", money_cell("950.125", "EUR")), ("currency", text("EUR")),
    ]).await.unwrap();
    assert_eq!(f.stored("quotes", id).await, (Some("950.125".into()), None));
    assert_eq!(f.acceptance("quotes", id, "Sale").await, None);
    assert_eq!(f.put("quotes", id, revision, vec![]).await.unwrap(), revision);
    let revision = f.put("quotes", id, revision, vec![("Price", money_cell("0.00", "EUR"))]).await.unwrap();
    assert_eq!(f.stored("quotes", id).await, (Some("0".into()), None));
    let empty = CellValue { kind: Some(Kind::Empty(Default::default())) };
    f.put("quotes", id, revision, vec![("Price", empty)]).await.unwrap();
    assert_eq!(f.stored("quotes", id).await, (None, None));
    assert_eq!(f.conversion_count().await, 0);
}

#[tokio::test]
#[serial(db)]
async fn changing_currency_replaces_the_target_value_and_only_foreign_amounts_have_proofs() {
    let f = Fixture::new().await;
    f.grant_rates().await;
    let mut price = converted_price("", "Sale");
    price.row_currency = Some(RowCurrencyDefinition { fill: CurrencyFill::Manual as i32, ..Default::default() });
    f.create("quotes", vec![quote_date(), rate("Sale", "", "EUR"), price]).await.unwrap();
    let (id, revision) = f.post("quotes", vec![
        ("Quote date", temporal_cell("2026-11-02")), ("Price", money_cell("25.00", "EUR")), ("currency", text("EUR")),
    ]).await.unwrap();
    let revision = f.put("quotes", id, revision, vec![
        ("Price", money_cell("110.00", "USD")), ("currency", text("USD")),
    ]).await.unwrap();
    assert_eq!(f.stored("quotes", id).await, (None, None));
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let revision = f.put("quotes", id, revision, vec![]).await.unwrap();
    let (value, proof) = f.stored("quotes", id).await;
    assert_eq!(value.as_deref(), Some("100"));
    assert!(proof.is_some());

    let request = f.review(id, revision, vec![
        ("Price", money_cell("100.00", "EUR")), ("currency", text("EUR")),
    ], &[]);
    let preview = f.preview(&request).await.unwrap();
    let change = &preview.conversions[0];
    assert_eq!(change.before.as_ref().unwrap().evidence_id, proof.unwrap());
    assert!(change.after.is_none() && !change.waiting);
    f.apply(request, preview).await.unwrap();
    assert_eq!(f.stored("quotes", id).await, (Some("100".into()), None));
    assert_eq!(f.acceptance("quotes", id, "Sale").await, None);
    assert_eq!(f.conversion_count().await, 1);
}

#[tokio::test]
#[serial(db)]
async fn nobody_writes_the_generated_value_or_proof() {
    let f = Fixture::new().await;
    f.quotes().await;
    for change in [("Price in EUR", money_cell("1", "EUR")), ("Price in EUR conversion", link(1)), ("Sale", link(1))] {
        let mut row = quote_row("110");
        row.push(change);
        let error = f.post("quotes", row).await.unwrap_err();
        assert_eq!(message_key(&error), "server-conversion-generated");
    }
}

#[tokio::test]
#[serial(db)]
async fn empty_save_settlement_preserves_a_copied_conversion_automatically() {
    use common::proto::kompress::table_definition::LinkMode;

    let f = Fixture::new().await;
    post_table_definition(
        &f.pool,
        PostTableDefinitionRequest {
            profile_name: f.profile.clone(),
            table_name: "quotes".into(),
            columns: vec![quote_date(), rate("Sale", "USD", "EUR"), converted_price("USD", "Sale")],
            row_display_columns: vec!["Price in EUR".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    f.create(
        "orders",
        vec![ColumnDefinition {
            link_mode: LinkMode::Copied.into(),
            ..column("Quote", "LINK(quotes)")
        }],
    )
    .await
    .unwrap();

    let (quote_id, revision) = f.post("quotes", quote_row("110.00")).await.unwrap();
    assert_eq!(f.stored("quotes", quote_id).await, (None, None));
    f.post("orders", vec![("Quote", link(quote_id))]).await.unwrap();

    // While the rate is still missing, an empty save writes nothing and needs no confirmation.
    let unchanged_revision = f.put("quotes", quote_id, revision, Vec::new()).await.unwrap();
    assert_eq!(unchanged_revision, revision);
    assert_eq!(f.stored("quotes", quote_id).await, (None, None));
    assert_eq!(f.conversion_count().await, 0);

    // Once the rate arrives, settling via an empty save would change the copied link's label.
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let saved = f.put("quotes", quote_id, revision, Vec::new()).await.unwrap();
    assert!(saved > revision);
    let old = server::tables_data::get_table_data_version_for_timezone(
        &f.pool,
        common::proto::kompress::tables_data::GetTableDataVersionRequest {
            profile_name: f.profile.clone(), table_name: "quotes".into(), id: quote_id, version: 1,
        },
        "UTC",
    ).await.unwrap();
    assert_eq!(old.data["Price in EUR"], "");
    assert_eq!(f.stored("quotes", quote_id).await.0.as_deref(), Some("100"));
    assert_eq!(f.conversion_count().await, 1);
}
