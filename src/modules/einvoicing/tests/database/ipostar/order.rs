//! From an order to the preview of its invoice and to a delivery of an earlier server.

use super::super::{try_type_over, values};
use super::*;
use common::proto::kompress::tables_data::{RecordDelivery, RecordLockState};

const SALES: &str = "sales";
const SENDER: &str = "0245:1234567890";

#[sqlx::test(migrations = false)]
async fn an_invoice_follows_its_order_until_it_was_handed_over(pool: sqlx::PgPool) {
    let (db, actor) = profile(&pool).await;
    if crate::auth::rbac::init_rbac(&pool).await.is_err() {
        crate::auth::rbac::reload(&pool).await.unwrap();
    }
    import_blueprint(&db, SALES, include_str!("fixtures/orders.json"), actor).await;
    configure(&db, SENDER, "fixture").await;
    let day = today().to_string();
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
            profile_name: PROFILE.into(), before_id: 0,
        }).await.unwrap().invoices
    };
    let draft = listed().await.pop().unwrap();
    let total = draft.total.unwrap();
    assert_eq!((draft.number.as_str(), draft.customer.as_str()), ("ORDER-1", "Wrong"));
    assert_eq!((total.amount.as_str(), total.currency.as_str()), ("24.60", "EUR"));

    // The invoice stays open while it follows the order, and can be issued all the same.
    let first = preview(&db, PROFILE, draft.record_id).await.unwrap();
    assert!(first.can_issue && !first.requires_validation_override, "{}", report::problems(&first));
    assert_eq!(record_state(&db, PROFILE, draft.record_id).await, (RecordLockState::Unlocked, RecordDelivery::None));

    // The order changes after the preview. Nothing is issued.
    try_type_over(&db, SALES, "orders", order, &[("Customer", &customer)]).await.unwrap();
    try_type_over(&db, SALES, "order_lines", line, &[("Quantity", "3")]).await.unwrap();
    assert_eq!(values(&db, SALES, "order_lines", line, &["Amount"]).await, ["30.00"]);
    assert_eq!(values(&db, SALES, "orders", order, &["Net", "VAT", "Gross"]).await, ["30.00", "6.90", "36.90"]);
    let changed = crate::modules::einvoicing::outgoing::issue(&db, crate::auth::rbac::SUPERADMIN, actor, &api::IssueOutgoingInvoiceRequest {
        document: Some(api::InvoiceDocumentRequest { profile_name: PROFILE.into(), record_id: draft.record_id, ..Default::default() }),
        review_sha256: first.review_sha256.clone(), ..Default::default()
    }).await.unwrap_err();
    assert_eq!(changed.code(), tonic::Code::Aborted);
    assert_eq!(message_key(&changed), "server-document-review-again");

    let second = preview(&db, PROFILE, draft.record_id).await.unwrap();
    assert!(second.can_issue && second.review_sha256 != first.review_sha256);
    let sent = deliveries::seed(&db, PROFILE, CHANNEL, draft.record_id, true).await;
    deliveries::answer(&db, sent.id, storage::DeliveryStatus::Submitted, 202, "27", "QUEUED").await;
    let saved = service::list_deliveries(&db, PROFILE, CHANNEL, draft.record_id).await.unwrap().remove(0);
    assert_eq!((&saved.number, &saved.document_sha256), (&draft.number, &sha256_hex(second.xml.as_bytes())));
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

/// The invoice never keeps an issue date of its own while the order supplies it.
#[sqlx::test(migrations = false)]
async fn the_issue_date_always_matches_the_order(pool: sqlx::PgPool) {
    let (db, actor) = profile(&pool).await;
    if crate::auth::rbac::init_rbac(&pool).await.is_err() {
        crate::auth::rbac::reload(&pool).await.unwrap();
    }
    // The delivery date has a column of its own here, so each date shows where it comes from.
    let mut sales: serde_json::Value = serde_json::from_str(include_str!("fixtures/orders.json")).unwrap();
    let issue = &mut sales["profile"]["table_connections"][0]["groups"][0]["targets"][0]["pairs"][2];
    assert_eq!(issue["column"]["name"], "Issue date");
    issue["value"]["kind"]["Source"]["name"] = "Datum_vystavenia".into();
    sales["tables"][0]["columns"].as_array_mut().unwrap()
        .push(serde_json::json!({"name": "Datum_vystavenia", "field_type": "date"}));
    import_blueprint(&db, SALES, &sales.to_string(), actor).await;
    let address = async |name: &str| {
        synthetic_party(&db, tax_id(SENDER), name, "Testovacia 1", "Bratislava", "81101").await.to_string()
    };
    let (seller, customer) = (address("Seller").await, address("Customer").await);

    // The draft exists before the order has an issue date.
    let delivered = "2027-01-03";
    let order = insert(&db, SALES, "orders", &[
        ("Number", "ORDER-1"), ("Date", delivered), ("Seller", &seller), ("Customer", &customer),
    ]).await;
    let invoice: i64 = sqlx::query_scalar("SELECT target_id FROM table_connection_reviews WHERE source_id = $1")
        .bind(order).fetch_one(&pool).await.unwrap();
    let dates = async || values(&db, PROFILE, "einvoices", invoice, &["Issue date", "Delivery date"]).await;
    assert_eq!(dates().await, ["", delivered]);

    // Filled in for the first time, then moved to a later day.
    for day in ["2027-01-05", "2027-01-08"] {
        try_type_over(&db, SALES, "orders", order, &[("Datum_vystavenia", day)]).await.unwrap();
        assert_eq!(dates().await, [day, delivered]);
        for column in ["Issue date", "Delivery date"] {
            let refused = try_type_over(&db, PROFILE, "einvoices", invoice, &[(column, "2027-02-01")]).await.unwrap_err();
            assert_eq!(message_key(&refused), "server-row-lock-source");
        }
        assert_eq!(dates().await, [day, delivered]);
    }

    // Another change of the order leaves it alone, and clearing it clears the invoice too.
    try_type_over(&db, SALES, "orders", order, &[("Number", "ORDER-2")]).await.unwrap();
    assert_eq!(dates().await, ["2027-01-08", delivered]);
    try_type_over(&db, SALES, "orders", order, &[("Datum_vystavenia", "")]).await.unwrap();
    assert_eq!(dates().await, ["", delivered]);
}
