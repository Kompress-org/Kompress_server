//! An invoice an earlier server handed over for a registered customer, up to the
//! last answer of iPoštár. The replies carry the fields the sandbox returned on 28 December
//! 2026, only marked as real sending, which nobody could try yet.

use super::super::values;
use super::*;
use common::proto::kompress::tables_data::{RecordDelivery, RecordLockState};
use reqwest::StatusCode;
use serde_json::{Value, json};
use std::cell::RefCell;

const SALES: &str = "sales";
const SENDER: &str = "0245:1234567890";
const CUSTOMER: &str = "0245:9999999999";

/// What iPoštár has and says about the one invoice at the moment.
struct Said {
    xml: String,
    detail: Value,
    evidence: Value,
}

tokio::task_local! {
    static IPOSTAR: RefCell<Said>;
}

const RECEIPT: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<S12:Envelope xmlns:S12="http://www.w3.org/2003/05/soap-envelope">
  <S12:Header>
    <wsse:Security xmlns:wsse="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-secext-1.0.xsd" S12:mustUnderstand="true">
      <ds:Signature xmlns:ds="http://www.w3.org/2000/09/xmldsig#"><ds:SignatureValue>c2lnbmVk</ds:SignatureValue></ds:Signature>
    </wsse:Security>
    <eb:Messaging xmlns:eb="http://docs.oasis-open.org/ebxml-msg/ebms/v3.0/ns/core/200704/" S12:mustUnderstand="true">
      <eb:SignalMessage>
        <eb:MessageInfo>
          <eb:Timestamp>2027-01-05T10:00:06.120Z</eb:Timestamp>
          <eb:MessageId>receipt-1@ap.example.sk</eb:MessageId>
          <eb:RefToMessageId>message-1@ipostar.app</eb:RefToMessageId>
        </eb:MessageInfo>
        <eb:Receipt>
          <ebbp:NonRepudiationInformation xmlns:ebbp="http://docs.oasis-open.org/ebxml-bp/ebbp-signals-2.0">
            <ebbp:MessagePartNRInformation/>
          </ebbp:NonRepudiationInformation>
        </eb:Receipt>
      </eb:SignalMessage>
    </eb:Messaging>
  </S12:Header>
  <S12:Body/>
</S12:Envelope>"#;

fn reply(path: &str, body: Option<&str>) -> (StatusCode, String) {
    IPOSTAR.with(|said| {
        let said = said.borrow();
        let answer = match (path.strip_prefix("/api/v1/").unwrap(), body) {
            ("account", None) => json!({
                "dic": "1234567890", "peppol_id": null, "sandbox": false, "sandbox_account": false,
                "account_state": "active", "balance_cents": 9700, "low_credit_notify_pct": 80
            }),
            ("invoices", None) => json!({"items": [said.detail], "nextCursor": "first", "hasMore": false}),
            ("invoices/812", None) => said.detail.clone(),
            ("invoices/812/xml", None) => return (StatusCode::OK, said.xml.clone()),
            ("invoices/812/evidence", None) => said.evidence.clone(),
            ("invoices/812/evidence/receipt", None) => return (StatusCode::OK, RECEIPT.into()),
            _ => panic!("Unexpected request {path}"),
        };
        (StatusCode::OK, answer.to_string())
    })
}

/// The invoice as iPoštár lists it, last changed on this day of January.
fn detail(status: &str, day: u8, changes: Value) -> Value {
    let mut detail = json!({
        "id": 812, "receiver_id": CUSTOMER, "invoice_ref": "ORDER-1", "doc_type": "INVOICE", "status": status,
        "sandbox": false, "error": null, "mls_status": null, "mls_reason": null, "mls_at": null,
        "created_at": "2027-01-05T10:00:00Z", "sent_at": null, "updated_at": format!("2027-01-{day:02}T10:00:07Z"),
        "gross_cents": 2460, "currency": "EUR", "payment_status": "unpaid", "paid_at": null, "paid_amount_cents": 0,
        "payments": []
    });
    for (name, value) in changes.as_object().unwrap() {
        detail[name.as_str()] = value.clone();
    }
    detail
}

fn evidence(status: &str, received: bool, failure: Value) -> Value {
    let known = |text: &str| received.then(|| text.to_owned());
    json!({
        "id": 812, "direction": "outbound", "invoice_ref": "ORDER-1", "doc_type": "INVOICE", "status": status,
        "sender_id": SENDER, "receiver_id": CUSTOMER, "sandbox": false, "simulated": false,
        "transmission": {
            "sbdh_instance_id": "instance-1", "as4_message_id": known("message-1@ipostar.app"),
            "receiver_endpoint": known("https://ap.example.sk/as4"), "receiver_ap": known("PSK000123"),
            "created_at": "2027-01-05T10:00:00Z", "sent_at": known("2027-01-05T10:00:05Z"), "attempts": 1
        },
        "receipt": {
            "received": received, "received_at": known("2027-01-05T10:00:06Z"), "message_id": known("receipt-1@ap.example.sk"),
            "ref_to_message_id": known("message-1@ipostar.app"), "timestamp": known("2027-01-05T10:00:06.120Z"),
            "xml_available": received, "sandbox": false
        },
        "mls": null, "failure": failure
    })
}

fn say(detail: Value, evidence: Value) {
    IPOSTAR.with(|said| {
        let mut said = said.borrow_mut();
        said.detail = detail;
        said.evidence = evidence;
    });
}

async fn at_ipostar(work: impl Future<Output = ()>) {
    let said = Said {
        xml: String::new(),
        detail: Value::Null,
        evidence: Value::Null,
    };
    IPOSTAR
        .scope(
            RefCell::new(said),
            digital_postman::IPOSTAR_TRANSPORT.scope(reply, Box::pin(work)),
        )
        .await;
}

/// The order closes with its sealed invoice, like the shipped sale does.
fn orders() -> String {
    let mut profile: Value = serde_json::from_str(include_str!("fixtures/orders.json")).unwrap();
    let connection = &mut profile["profile"]["table_connections"][0];
    connection["seal_source"] = true.into();
    connection["conditions"] = json!([{"column": {"name": "State"}, "values": ["k"]}]);
    connection["groups"][0]["targets"].as_array_mut().unwrap().push(json!({
        "key": "decision", "table": {"name": "decisions"},
        "find": [{"pairs": [{"column": {"name": "Order"}, "value": {"kind": {"ThisRecord": {}}}}]}],
        "on_seal": [{"column": {"name": "Value"}, "value": {"kind": {"Fixed": {"kind": {"Text": "fs"}}}}}],
        "seal_date": {"name": "Day"}
    }));
    profile["tables"][0]["columns"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name": "State", "field_type": "enum_ledger(e, k, f, s, fs!)"}));
    profile["tables"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name": "decisions", "columns": [
            {"name": "Order", "field_type": "link(orders)", "required": true, "unique": true},
            {"name": "Day", "field_type": "date", "required": true},
            {"name": "Value", "field_type": "text", "ledger_postings": [
                {"link_column": "Order", "target_column": "State", "date_column": "Day"}
            ]}
        ]}));
    profile.to_string()
}

struct Sale {
    db: DatabaseContext,
    order: i64,
    invoice: i64,
    delivery: api::Delivery,
}

impl Sale {
    /// Only the company register knows the customer's tax number. The ID made
    /// from it stands on the previewed invoice and on the one handed over.
    async fn sent(pool: &sqlx::PgPool, missing: bool) -> Self {
        let (db, actor) = profile(pool).await;
        if crate::auth::rbac::init_rbac(pool).await.is_err() {
            crate::auth::rbac::reload(pool).await.unwrap();
        }
        import_blueprint(&db, SALES, &orders(), actor).await;
        configure(&db, SENDER, "fixture").await;
        sqlx::query("UPDATE einvoicing_channels SET sandbox = FALSE").execute(pool).await.unwrap();
        let day = today().to_string();
        let seller = synthetic_party(
            &db,
            tax_id(SENDER),
            "Seller",
            "Testovacia 1",
            "Bratislava",
            "81101",
        )
        .await;
        let company = insert(
            &db,
            PROFILE,
            "company_directory",
            &[
                ("name", "Registered customer"),
                ("country_code", "SK"),
                ("registration_number", "12345679"),
                ("tax_id", tax_id(CUSTOMER)),
                ("vat_id", "SK9999999999"),
                ("street", "Testovacia 2"),
                ("city", "Žilina"),
                ("postal_code", "01001"),
            ],
        )
        .await;
        let customer = insert(
            &db,
            PROFILE,
            "einvoice_adresar",
            &[("Firma", &company.to_string()), ("Currency code", "EUR")],
        )
        .await;
        let order = insert(
            &db,
            SALES,
            "orders",
            &[
                ("Number", "ORDER-1"),
                ("Date", &day),
                ("Seller", &seller.to_string()),
                ("Customer", &customer.to_string()),
            ],
        )
        .await;
        insert(
            &db,
            SALES,
            "order_lines",
            &[
                ("Order", &order.to_string()),
                ("Position", "1"),
                ("Item", CHAIRS),
                ("Quantity", "2"),
                ("Price", "10.00"),
            ],
        )
        .await;
        insert(
            &db,
            SALES,
            "decisions",
            &[("Order", &order.to_string()), ("Day", &day), ("Value", "k")],
        )
        .await;

        let draft = crate::modules::einvoicing::prepared::page(
            &db,
            crate::auth::rbac::SUPERADMIN,
            &api::ListPreparedInvoicesRequest {
                profile_name: PROFILE.into(),
                before_id: 0,
            },
        )
        .await
        .unwrap()
        .invoices
        .pop()
        .unwrap();
        assert_eq!(
            (
                draft.number.as_str(),
                draft.recipient_participant_id.as_str()
            ),
            ("ORDER-1", CUSTOMER)
        );
        let seen = preview(&db, PROFILE, draft.record_id).await.unwrap();
        assert!(seen.can_issue && !seen.requires_validation_override, "{}", report::problems(&seen));
        let document = crate::modules::xml::parse(&seen.xml).unwrap();
        assert_eq!(
            postman::routing::participant(&document, "AccountingCustomerParty").unwrap(),
            CUSTOMER
        );
        let id = deliveries::seed(&db, PROFILE, CHANNEL, draft.record_id, false).await.id;
        if missing {
            sqlx::query("UPDATE einvoicing_deliveries SET route = route || $2 WHERE id = $1")
                .bind(id)
                .bind(json!({"submission": {"issue": null, "wait_until": null, "receiver_not_in_peppol": true}}))
                .execute(pool)
                .await
                .unwrap();
        }
        deliveries::answer(&db, id, storage::DeliveryStatus::Submitted, 202, "812", "QUEUED").await;
        let (schema, channel) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
        let queued = digital_postman::TransferStatus::Queued;
        postman::apply_test_transfer(&db, PROFILE, schema, &channel, id, queued, false, None, false).await;
        let xml: String = sqlx::query_scalar("SELECT xml FROM einvoicing_deliveries WHERE id = $1")
            .bind(id)
            .fetch_one(pool)
            .await
            .unwrap();
        assert_eq!(xml, seen.xml);
        IPOSTAR.with(|said| said.borrow_mut().xml = xml);
        let delivery = service::list_deliveries(&db, PROFILE, CHANNEL, draft.record_id).await.unwrap().remove(0);
        assert_eq!(
            (delivery.status(), delivery.archive_id),
            (api::DeliveryStatus::Submitted, None)
        );
        assert_eq!(
            delivery.tracking.as_ref().unwrap().transfer(),
            api::TransferStatus::Queued
        );
        Self {
            db,
            order,
            invoice: draft.record_id,
            delivery,
        }
    }

    /// What a person sees on the invoice and on its order.
    async fn seen(&self) -> (RecordDelivery, RecordLockState, String) {
        let (lock, delivery) = record_state(&self.db, PROFILE, self.invoice).await;
        let state = values(&self.db, SALES, "orders", self.order, &["State"])
            .await
            .remove(0);
        (delivery, lock, state)
    }

    async fn followed(&self) -> api::Delivery {
        postman::sync(&self.db, PROFILE, self.delivery.id)
            .await
            .unwrap()
    }

    /// Neither the invoice nor the order is closed before iPoštár has a result.
    async fn waits(&self) {
        assert_eq!(
            self.seen().await,
            (RecordDelivery::Waiting, RecordLockState::Locked, "k".into())
        );
        for (status, transfer) in [
            ("QUEUED", api::TransferStatus::Queued),
            ("SENDING", api::TransferStatus::Sending),
        ] {
            say(
                detail(status, 5, json!({})),
                evidence(status, false, Value::Null),
            );
            let delivery = self.followed().await;
            let tracking = delivery.tracking.as_ref().unwrap();
            assert_eq!(
                (delivery.status(), delivery.archive_id),
                (api::DeliveryStatus::Submitted, None)
            );
            assert_eq!(
                (tracking.transfer(), tracking.receipt_received),
                (transfer, Some(false))
            );
            assert_eq!(
                self.seen().await,
                (RecordDelivery::Waiting, RecordLockState::Locked, "k".into())
            );
        }
    }

    /// The receipt of the other access point is all it takes. MLS may never come.
    async fn arrives(&self) -> i64 {
        say(
            detail("SENT", 5, json!({"sent_at": "2027-01-05T10:00:05Z"})),
            evidence("SENT", true, Value::Null),
        );
        let mut archived: Option<i64> = None;
        // The same answer for days changes nothing.
        for _ in 0..2 {
            let delivery = self.followed().await;
            let tracking = delivery.tracking.as_ref().unwrap();
            assert_eq!(delivery.status(), api::DeliveryStatus::Accepted);
            assert_eq!(
                (tracking.transfer(), tracking.mls()),
                (api::TransferStatus::Sent, api::MlsStatus::Unspecified)
            );
            assert_eq!(tracking.environment(), api::ProviderEnvironment::Production);
            assert!(
                tracking.has_evidence
                    && tracking.has_receipt
                    && tracking.receipt_received == Some(true)
            );
            assert_eq!(
                self.seen().await,
                (
                    RecordDelivery::Delivered,
                    RecordLockState::Sealed,
                    "fs".into()
                )
            );
            assert!(delivery.archive_id.is_some());
            assert!(archived.is_none() || archived == delivery.archive_id);
            archived = delivery.archive_id;
        }
        let saved = postman::evidence(
            &self.db,
            &api::GetDeliveryEvidenceRequest {
                profile_name: PROFILE.into(),
                delivery_id: self.delivery.id,
            },
        )
        .await
        .unwrap();
        assert_eq!(saved.receipt_xml, RECEIPT.as_bytes());
        archived.unwrap()
    }
}

#[sqlx::test(migrations = false)]
async fn a_registered_customer_gets_the_invoice_and_accepts_it_days_later(pool: sqlx::PgPool) {
    at_ipostar(async {
        let sale = Sale::sent(&pool, false).await;
        assert!(!sale.delivery.receiver_not_in_peppol);
        sale.waits().await;
        let archived = sale.arrives().await;
        say(detail("SENT", 8, json!({
            "sent_at": "2027-01-05T10:00:05Z", "mls_status": "ACCEPTED", "mls_at": "2027-01-08T10:00:06Z"
        })), evidence("SENT", true, Value::Null));
        let delivery = sale.followed().await;
        assert_eq!(delivery.tracking.as_ref().unwrap().mls(), api::MlsStatus::Accepted);
        assert_eq!(delivery.archive_id, Some(archived));
        assert_eq!(sale.seen().await, (RecordDelivery::Delivered, RecordLockState::Sealed, "fs".into()));
    }).await;
}

#[sqlx::test(migrations = false)]
async fn a_refusal_after_weeks_keeps_the_invoice_issued_and_the_order_closed(pool: sqlx::PgPool) {
    at_ipostar(async {
        let sale = Sale::sent(&pool, false).await;
        let archived = sale.arrives().await;
        // Nobody asks about this invoice any more. The list of changes brings it.
        sqlx::query("UPDATE einvoicing_deliveries SET created_at = CURRENT_TIMESTAMP - INTERVAL '30 days' WHERE id = $1")
            .bind(sale.delivery.id).execute(&pool).await.unwrap();
        say(detail("SENT", 30, json!({
            "sent_at": "2027-01-05T10:00:05Z", "mls_status": "REJECTED", "mls_reason": "Unknown buyer",
            "mls_at": "2027-01-30T10:00:06Z"
        })), evidence("SENT", true, Value::Null));
        postman::poll(&sale.db, &mut Default::default(), true).await.unwrap();
        assert_eq!(sale.seen().await, (RecordDelivery::ReceiverRefused, RecordLockState::Sealed, "fs".into()));
        let delivery = service::list_deliveries(&sale.db, PROFILE, CHANNEL, sale.invoice).await.unwrap().remove(0);
        let tracking = delivery.tracking.as_ref().unwrap();
        assert_eq!((delivery.status(), delivery.archive_id), (api::DeliveryStatus::Accepted, Some(archived)));
        assert_eq!((tracking.transfer(), tracking.mls()), (api::TransferStatus::Sent, api::MlsStatus::Rejected));
        assert!(tracking.mls_reason == "Unknown buyer" && tracking.has_receipt);
    }).await;
}

/// The invoice was handed over, so it is issued. It never counts as delivered.
async fn fails(pool: sqlx::PgPool, missing: bool) {
    at_ipostar(async {
        let sale = Sale::sent(&pool, missing).await;
        assert_eq!(sale.delivery.receiver_not_in_peppol, missing);
        sale.waits().await;
        let reason = "The access point of the recipient did not answer";
        say(
            detail("FAILED", 6, json!({"error": reason})),
            evidence("FAILED", false, reason.into()),
        );
        let delivery = sale.followed().await;
        let tracking = delivery.tracking.as_ref().unwrap();
        assert_eq!(
            (delivery.status(), delivery.receiver_not_in_peppol),
            (api::DeliveryStatus::Accepted, missing)
        );
        assert_eq!(
            (tracking.transfer(), tracking.mls()),
            (api::TransferStatus::Failed, api::MlsStatus::Unspecified)
        );
        assert_eq!(
            (tracking.failure.as_str(), tracking.receipt_received),
            (reason, Some(false))
        );
        assert!(!tracking.has_receipt && delivery.archive_id.is_some());
        assert_eq!(
            sale.seen().await,
            (
                RecordDelivery::Undelivered,
                RecordLockState::Sealed,
                "fs".into()
            )
        );
    })
    .await;
}

#[sqlx::test(migrations = false)]
async fn a_transfer_to_a_registered_customer_can_fail_and_the_invoice_stays_issued(
    pool: sqlx::PgPool,
) {
    fails(pool, false).await;
}

#[sqlx::test(migrations = false)]
async fn a_customer_missing_in_peppol_stays_named_on_the_failed_delivery(pool: sqlx::PgPool) {
    fails(pool, true).await;
}
