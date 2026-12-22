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
    row.extend([("Sale rate mode", text("rate")), ("Sale rate", link(rate))]);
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
