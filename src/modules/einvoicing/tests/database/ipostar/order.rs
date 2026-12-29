//! From an order to the finished sending, the way the screen goes.

use super::super::{try_type_over, values};
use super::*;
use common::proto::kompress::tables_data::RowFreezeState;
use reqwest::StatusCode;

const SALES: &str = "sales";
const SENDER: &str = "0245:1234567890";

fn refused(path: &str, _: Option<&str>) -> (StatusCode, String) {
    panic!("Nothing unchecked may go out: {path}")
}

fn accepted(path: &str, _: Option<&str>) -> (StatusCode, String) {
    match path {
        "/api/v1/account" => (StatusCode::OK, r#"{"dic":"1234567890","sandbox":true}"#.into()),
        "/api/v1/validate" => (StatusCode::OK, r#"{"valid":true,"errors":0,"issues":[]}"#.into()),
        "/api/v1/invoices" => (StatusCode::ACCEPTED,
            r#"{"id":27,"invoiceRef":"ORDER-1","status":"QUEUED","sandbox":true}"#.into()),
        _ => panic!("Unexpected request {path}"),
    }
}

#[sqlx::test(migrations = false)]
async fn an_invoice_made_from_an_order_is_checked_and_sent(pool: sqlx::PgPool) {
    let (db, actor) = profile(&pool).await;
    if crate::auth::rbac::init_rbac(&pool).await.is_err() {
        crate::auth::rbac::reload(&pool).await.unwrap();
    }
    import_blueprint(&db, SALES, include_str!("fixtures/orders.json"), actor).await;
    configure(&db, SENDER, "fixture").await;
    let date = today();
    let day = date.to_string();
    let address = async |name: &str| {
        synthetic_party(&db, tax_id(SENDER), name, "Testovacia 1", "Bratislava", "81101").await.to_string()
    };
    let (seller, wrong, customer) = (address("Seller").await, address("Wrong").await, address("Customer").await);

    // The order alone makes the draft, and the draft stands in the list.
    let order = insert(&db, SALES, "orders", &[
        ("Number", "ORDER-1"), ("Date", &day), ("Seller", &seller), ("Customer", &wrong),
    ]).await;
    let line = insert(&db, SALES, "order_lines", &[
        ("Order", &order.to_string()), ("Position", "1"), ("Item", CHAIRS), ("Quantity", "2"), ("Price", "10.00"),
    ]).await;
    let listed = async || {
        crate::modules::einvoicing::prepared::page(&db, crate::auth::rbac::SUPERADMIN, &api::ListPreparedInvoicesRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), before_id: 0,
        }).await.unwrap().invoices
    };
    let draft = listed().await.pop().unwrap();
    let total = draft.total.unwrap();
    assert_eq!((draft.number.as_str(), draft.customer.as_str()), ("ORDER-1", "Wrong"));
    assert_eq!((total.amount.as_str(), total.currency.as_str()), ("24.60", "EUR"));

    let request = api::CheckDocumentRequest {
        profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: draft.record_id,
    };
    let check = async || super::super::local_gate::fixture_check(&db, &request, Some(actor), date).await.unwrap();
    let send = async |xml_sha256: &str, respond: fn(&str, Option<&str>) -> (StatusCode, String)| {
        digital_postman::IPOSTAR_TRANSPORT.scope(respond, service::send_document(&db, &api::SendDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: draft.record_id,
            xml_sha256: xml_sha256.into(),
            ..Default::default()
        }, Some(actor), date)).await
    };
    // The invoice stays open while it follows the order, and can be sent all the same.
    let first = check().await;
    assert!(first.can_send && first.freeze_state() == RowFreezeState::Open);

    // The order changes between Check and Send. Nothing goes out.
    try_type_over(&db, SALES, "orders", order, &[("Customer", &customer)]).await.unwrap();
    try_type_over(&db, SALES, "order_lines", line, &[("Quantity", "3")]).await.unwrap();
    assert_eq!(values(&db, SALES, "order_lines", line, &["Amount"]).await, ["30.00"]);
    assert_eq!(values(&db, SALES, "orders", order, &["Net", "VAT", "Gross"]).await, ["30.00", "6.90", "36.90"]);
    let changed = send(&first.xml_sha256, refused).await.unwrap_err();
    assert_eq!(changed.code(), tonic::Code::Aborted);
    assert_eq!(changed.metadata().get("kompress-message-key").unwrap(), "server-invoice-provider-changed");

    let second = check().await;
    assert!(second.can_send && second.xml_sha256 != first.xml_sha256);
    let sent = send(&second.xml_sha256, accepted).await.unwrap().delivery.unwrap();
    assert_eq!(sent.status(), api::DeliveryStatus::Submitted);
    assert_eq!((&sent.number, &sent.document_sha256), (&draft.number, &second.xml_sha256));
    let xml: String = sqlx::query_scalar("SELECT xml FROM einvoicing_deliveries").fetch_one(&pool).await.unwrap();
    assert_eq!(xml, second.xml);
    assert!(xml.contains(">Customer<"));
    assert_eq!(xml.matches(r#"<cbc:LineExtensionAmount currencyID="EUR">30.00</cbc:LineExtensionAmount>"#).count(), 2);
    assert_eq!(xml.matches(r#"<cbc:TaxAmount currencyID="EUR">6.90</cbc:TaxAmount>"#).count(), 2);
    assert!(xml.contains(r#"<cbc:TaxableAmount currencyID="EUR">30.00</cbc:TaxableAmount>"#));
    for tag in ["AllowanceTotalAmount", "ChargeTotalAmount", "PrepaidAmount", "PayableRoundingAmount"] {
        assert!(xml.contains(&format!(r#"<cbc:{tag} currencyID="EUR">0.00</cbc:{tag}>"#)));
    }
    assert!(xml.contains(r#"<cbc:PayableAmount currencyID="EUR">36.90</cbc:PayableAmount>"#));
    assert!(xml.contains(r#"<cbc:BaseQuantity unitCode="H87">1</cbc:BaseQuantity>"#));
    assert!(listed().await.is_empty());

    // The handed over invoice no longer changes with its order.
    let late = try_type_over(&db, SALES, "order_lines", line, &[("Quantity", "4")]).await.unwrap_err();
    assert_eq!(late.metadata().get("kompress-message-key").unwrap(), "server-connect-sending");
    assert_eq!(values(&db, PROFILE, "einvoices", draft.record_id, &["Tax inclusive total"]).await, ["36.90"]);

    // Only the sandbox has it, so the order can still change its customer.
    let (schema, channel) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
    let settled = postman::apply_test_transfer(&db, PROFILE, schema, &channel, sent.id,
        digital_postman::TransferStatus::Sent, true, None, false).await.unwrap();
    storage::settle_submission(&db, PROFILE, None, sent.id, settled).await;
    try_type_over(&db, SALES, "orders", order, &[("Customer", &wrong)]).await.unwrap();
    assert_eq!(values(&db, PROFILE, "einvoices", draft.record_id, &["Buyer name"]).await, ["Wrong"]);
}
