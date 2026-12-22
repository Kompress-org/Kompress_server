//! A corrected rate never changes a saved record by itself. The record is told
//! what it used and what the same choice gives now.

use super::*;
use common::proto::kompress::exchange_rates::{
    ListChangedRatesRequest, ListChangedRatesResponse, exchange_rate_service_server::ExchangeRateService,
};
use server::modules::exchange_rates::application::grpc::ExchangeRateServiceImpl;

async fn changed(f: &Fixture, id: i64) -> ListChangedRatesResponse {
    let service = ExchangeRateServiceImpl { db_pool: f.pool.pool().clone() };
    let request = ListChangedRatesRequest {
        profile_name: f.profile.clone(),
        table_name: "quotes".into(),
        record_id: id,
    };
    service.list_changed_rates(authorized(f.actor, request)).await.unwrap().into_inner()
}

#[tokio::test]
#[serial_test::serial(db)]
async fn a_corrected_own_rate_is_offered_until_accepted_and_never_to_a_locked_record() {
    let f = Fixture::new().await;
    f.grant_rates().await;
    f.quotes().await;
    let rate = f.custom("2026-11-02", "USD", "1.10").await;
    let mut row = quote_row("110.00");
    row.extend([("Sale rate mode", text("manual")), ("Sale rate date", temporal_cell("2026-11-02"))]);
    let (id, revision) = f.post("quotes", row.clone()).await.unwrap();
    let (locked, locked_revision) = f.post("quotes", row).await.unwrap();
    server::tables_data::freeze_row(
        &f.pool, &f.profile, "quotes", locked, locked_revision, Some(f.actor), "Issued",
    )
    .await
    .unwrap();
    assert!(changed(&f, id).await.rates.is_empty());

    let units = CellValue { kind: Some(Kind::Decimal("2.20".into())) };
    f.put("custom_rates", rate, 1, vec![("foreign_units", units)]).await.unwrap();
    let notice = changed(&f, id).await;
    let [sale] = notice.rates.as_slice() else { panic!("{notice:?}") };
    assert_eq!((sale.rate_column.as_str(), sale.refreshable), ("Sale", true));
    let (used, current) = (sale.used.as_ref().unwrap(), sale.current.as_ref().unwrap());
    assert_eq!((used.source_units.as_str(), current.source_units.as_str()), ("1.10", "2.20"));
    assert_eq!(used.rate_date, "2026-11-02");
    assert_eq!(f.stored("quotes", id).await.0.as_deref(), Some("100"));
    let issued = changed(&f, locked).await;
    assert!(!issued.rates[0].refreshable);

    let review = f.review(id, revision, vec![], &["Sale"]);
    let preview = f.preview(&review).await.unwrap();
    f.apply(review, preview).await.unwrap();
    assert_eq!(f.stored("quotes", id).await.0.as_deref(), Some("50"));
    assert!(changed(&f, id).await.rates.is_empty());
    assert_eq!(f.stored("quotes", locked).await.0.as_deref(), Some("100"));
}

#[tokio::test]
#[serial_test::serial(db)]
async fn a_save_counts_the_amounts_waiting_for_a_rate() {
    let f = Fixture::new().await;
    f.quotes().await;
    let request = f.row("quotes", quote_row("110.00"));
    let saved = f.service.post_table_data(new_operation(f.actor, request)).await.unwrap().into_inner();
    let waiting = |rows: &[common::proto::kompress::tables_data::AffectedRecord]| {
        rows.iter().map(|row| row.waiting_amounts).sum::<u32>()
    };
    assert_eq!(waiting(&saved.affected_records), 1);

    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let update = PutTableDataRequest {
        profile_name: f.profile.clone(),
        table_name: "quotes".into(),
        id: saved.inserted_id,
        expected_revision: saved.row_revision,
        data: f.row("quotes", vec![("Note", text("Rate arrived"))]).data,
    };
    let saved = f.service.put_table_data(authorized(f.actor, update)).await.unwrap().into_inner();
    assert_eq!(waiting(&saved.affected_records), 0);
    assert_eq!(f.stored("quotes", saved.updated_id).await.0.as_deref(), Some("100"));
}

#[tokio::test]
#[serial_test::serial(db)]
async fn a_copied_missing_rate_keeps_november_open_after_its_source_moves_to_december() {
    use common::proto::kompress::accounting::{
        AccountingPeriodType, CloseAccountingPeriodRequest, ConfigureAccountingPeriodRequest,
        ListPeriodBalancesRequest,
    };
    use common::proto::kompress::table_definition::LinkMode;
    use server::modules::accounting::{close_accounting_period, configure_accounting_period, list_period_balances};

    let f = Fixture::new().await;
    crate::common::provision_accounting(&f.pool, &f.profile).await;
    f.grant_rates().await;
    let period = configure_accounting_period(&f.pool, ConfigureAccountingPeriodRequest {
        profile_name: f.profile.clone(), period_start: "2026-11-01".into(),
        period_type: AccountingPeriodType::Month.into(), ..Default::default()
    }).await.unwrap();
    f.quotes().await;
    let quote = ColumnDefinition { link_mode: LinkMode::Copied.into(), ..column("Ticket", "link(quotes)") };
    f.create("copies", vec![quote, scripts::total()]).await.unwrap();
    scripts::script(&f, "copies", r#"(steel_get_column "Ticket" "Price in EUR")"#).await;
    let (source, revision) = f.post("quotes", quote_row("110.00")).await.unwrap();
    let (copy, _) = f.post("copies", vec![("Ticket", link(source))]).await.unwrap();
    publish_ecb_rate(&f.pool, "2026-11-30", "USD", "1.10").await;
    let edit = f.review(source, revision, vec![("Quote date", temporal_cell("2026-12-01"))], &[]);
    let preview = f.preview(&edit).await.unwrap();
    f.apply(edit, preview).await.unwrap();
    assert_eq!(f.stored("quotes", source).await.0.as_deref(), Some("100"));
    let copied = scripts::read(&f, "copies", copy).await;
    assert_eq!(copied.field_states["Total"].basis_date.as_deref(), Some("2026-11-02"));

    let balances = list_period_balances(&f.pool, ListPeriodBalancesRequest {
        period_id: period.id, preview_revaluation: true,
    }).await.unwrap();
    assert_eq!(balances.waiting_records.len(), 1);
    let issue = &balances.waiting_records[0];
    assert_eq!(issue.table_name, "copies");
    assert_eq!(issue.column_name, "Total");
    assert_eq!(issue.record_id, copy);
    assert_eq!(issue.basis_date, "2026-11-02");
    let refused = close_accounting_period(&f.pool, CloseAccountingPeriodRequest {
        period_id: period.id, revaluation_preview: balances.revaluation_preview,
    }, f.actor).await.unwrap_err();
    assert_eq!(message_key(&refused), "server-calculation-rate-waiting");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn refreshing_one_copied_price_moves_its_blocker_to_the_selected_period() {
    use common::proto::kompress::accounting::{
        AccountingPeriodType, ConfigureAccountingPeriodRequest, ListPeriodBalancesRequest,
    };
    use common::proto::kompress::table_definition::{LinkMode, LinkedValueDefinition};
    use common::proto::kompress::tables_data::{CopiedFieldAction, CopiedFieldSelection, CopiedFieldsRequest};
    use server::modules::accounting::{configure_accounting_period, list_period_balances};

    let f = Fixture::new().await;
    crate::common::provision_accounting(&f.pool, &f.profile).await;
    f.grant_rates().await;
    let period = configure_accounting_period(&f.pool, ConfigureAccountingPeriodRequest {
        profile_name: f.profile.clone(), period_start: "2026-11-01".into(),
        period_type: AccountingPeriodType::Month.into(), ..Default::default()
    }).await.unwrap();
    f.quotes().await;
    f.create("copies", vec![
        ColumnDefinition { link_mode: LinkMode::Copied.into(), ..column("Ticket", "link(quotes)") },
        ColumnDefinition {
            name: "Cost".into(),
            linked_value: Some(LinkedValueDefinition {
                link_column: "Ticket".into(), source_column: "Price in EUR".into(),
                mode: LinkMode::Copied.into(), overridable: false,
            }),
            ..Default::default()
        },
        scripts::total(),
    ]).await.unwrap();
    scripts::script(&f, "copies", r#"(steel_get_column "Cost")"#).await;
    let (source, revision) = f.post("quotes", vec![
        ("Quote date", temporal_cell("2026-12-01")), ("Price", money_cell("110.00", "USD")),
    ]).await.unwrap();
    let (copy, copy_revision) = f.post("copies", vec![("Ticket", link(source))]).await.unwrap();
    let refresh = async |expected_revision| {
        let mut request = CopiedFieldsRequest {
            profile_name: f.profile.clone(), table_name: "copies".into(), id: copy, expected_revision,
            selections: vec![CopiedFieldSelection { column: "Cost".into(), action: CopiedFieldAction::Refresh.into() }],
            preview_token: String::new(),
        };
        let preview = f.service.preview_copied_fields(authorized(f.actor, request.clone())).await.unwrap().into_inner();
        request.preview_token = preview.preview_token;
        f.service.apply_copied_fields(authorized(f.actor, request)).await.unwrap();
    };
    let revision = f.put("quotes", source, revision, vec![("Quote date", temporal_cell("2026-11-02"))]).await.unwrap();
    refresh(copy_revision).await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    f.put("quotes", source, revision, vec![("Note", text("Settled"))]).await.unwrap();
    let row = scripts::read(&f, "copies", copy).await;
    for column in ["Cost", "Total"] {
        assert_eq!(row.field_states[column].basis_date.as_deref(), Some("2026-11-02"));
    }
    let request = ListPeriodBalancesRequest { period_id: period.id, preview_revaluation: false };
    let balances = list_period_balances(&f.pool, request.clone()).await.unwrap();
    assert_eq!(balances.waiting_records.len(), 1);
    assert_eq!(balances.waiting_records[0].table_name, "copies");

    refresh(row.data["row_revision"].parse().unwrap()).await;
    let row = scripts::read(&f, "copies", copy).await;
    assert_eq!(row.data["Total"], "100.00");
    assert!(row.field_states.is_empty());
    assert!(list_period_balances(&f.pool, request).await.unwrap().waiting_records.is_empty());
}
