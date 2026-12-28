//! A customer who is registered for eFaktúra, from the order to the last answer
//! of iPoštár. The replies carry the fields the sandbox returned on 28 December
//! 2026, only marked as real sending, which nobody could try yet.

use super::super::values;
use super::*;
use common::proto::kompress::tables_data::{RecordDelivery, RowFreezeState};
use reqwest::StatusCode;
use serde_json::{Value, json};
use std::cell::RefCell;

const SALES: &str = "sales";
const SENDER: &str = "0245:1234567890";
const CUSTOMER: &str = "0245:9999999999";

/// What iPoštár has and says about the one invoice at the moment.
struct Said {
    xml: String,
    submission: Value,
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
        let mut said = said.borrow_mut();
        let answer = match (path.strip_prefix("/api/v1/").unwrap(), body) {
            ("account", None) => json!({
                "dic": "1234567890", "peppol_id": null, "sandbox": false, "sandbox_account": false,
                "account_state": "active", "balance_cents": 9700, "low_credit_notify_pct": 80
            }),
            // Some registered companies have no name in the directory.
            ("participants/0245:9999999999", None) => json!({
                "peppolId": CUSTOMER, "registered": true, "receivesInvoices": true,
                "accessPoint": {"name": "Example postman", "peppolCertificate": "PSK000123", "host": "ap.example.sk"},
                "name": null, "country": null, "registeredOn": "2026-10-14", "checkedAt": "2027-01-05T09:59:00Z"
            }),
            ("validate", Some(_)) => json!({"valid": true, "errors": 0, "issues": [], "warnings": []}),
            ("invoices", Some(xml)) => {
                said.xml = xml.into();
                return (StatusCode::ACCEPTED, said.submission.to_string());
            }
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

async fn at_ipostar(warnings: Value, work: impl Future<Output = ()>) {
    let mut submission = json!({
        "id": 812, "status": "QUEUED", "invoiceRef": "ORDER-1", "sandbox": false, "billing": "bundle", "balanceCents": 9700
    });
    if !warnings.is_null() {
        submission["warnings"] = warnings;
    }
    let said = Said {
        xml: String::new(),
        submission,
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
    actor: Uuid,
    order: i64,
    invoice: i64,
    delivery: api::Delivery,
}

impl Sale {
    /// Only the company register knows the customer's tax number. The ID made
    /// from it is looked up, stands on the checked invoice and is handed over.
    async fn sent(pool: &sqlx::PgPool) -> Self {
        let (db, actor) = profile(pool).await;
        if crate::auth::rbac::init_rbac(pool).await.is_err() {
            crate::auth::rbac::reload(pool).await.unwrap();
        }
        import_blueprint(&db, SALES, &orders(), actor).await;
        configure(&db, SENDER, "fixture").await;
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
                channel: CHANNEL.into(),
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
        let (_, channel) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
        let found = postman::current::lookup(
            &db,
            &api::LookupParticipantRequest {
                account: Some(api::PostmanAccount {
                    profile_name: PROFILE.into(),
                    channel: CHANNEL.into(),
                    channel_id: channel.id,
                }),
                participant_id: draft.recipient_participant_id,
            },
        )
        .await
        .unwrap();
        assert_eq!(
            (found.registered, found.receives_invoices),
            (Some(true), Some(true))
        );
        assert_eq!(
            (found.access_point.as_deref(), found.name),
            (Some("Example postman"), None)
        );

        let check = Self::check(&db, actor, draft.record_id).await;
        assert!(check.can_send, "{}", report::issues(&check));
        let document = crate::modules::xml::parse(&check.xml).unwrap();
        assert_eq!(
            postman::routing::participant(&document, "AccountingCustomerParty").unwrap(),
            CUSTOMER
        );
        let delivery = service::send_document(
            &db,
            &api::SendDocumentRequest {
                profile_name: PROFILE.into(),
                channel: CHANNEL.into(),
                record_id: draft.record_id,
                xml_sha256: check.xml_sha256,
                ..Default::default()
            },
            Some(actor),
            today(),
        )
        .await
        .unwrap()
        .delivery
        .unwrap();
        assert!(IPOSTAR.with(|said| said.borrow().xml == check.xml));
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
            actor,
            order,
            invoice: draft.record_id,
            delivery,
        }
    }

    async fn check(
        db: &DatabaseContext,
        actor: Uuid,
        record_id: i64,
    ) -> api::CheckDocumentResponse {
        super::super::local_gate::fixture_check(
            db,
            &api::CheckDocumentRequest {
                profile_name: PROFILE.into(),
                channel: CHANNEL.into(),
                record_id,
            },
            Some(actor),
            today(),
        )
        .await
        .unwrap()
    }

    /// What a person sees on the invoice and on its order.
    async fn seen(&self) -> (RecordDelivery, RowFreezeState, String) {
        let check = Self::check(&self.db, self.actor, self.invoice).await;
        assert!(!check.can_send);
        let state = values(&self.db, SALES, "orders", self.order, &["State"])
            .await
            .remove(0);
        (check.delivery_state(), check.freeze_state(), state)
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
            (RecordDelivery::Waiting, RowFreezeState::Frozen, "k".into())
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
                (RecordDelivery::Waiting, RowFreezeState::Frozen, "k".into())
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
                    RowFreezeState::Sealed,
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
    at_ipostar(Value::Null, async {
        let sale = Sale::sent(&pool).await;
        assert!(!sale.delivery.receiver_not_in_peppol);
        sale.waits().await;
        let archived = sale.arrives().await;
        say(detail("SENT", 8, json!({
            "sent_at": "2027-01-05T10:00:05Z", "mls_status": "ACCEPTED", "mls_at": "2027-01-08T10:00:06Z"
        })), evidence("SENT", true, Value::Null));
        let delivery = sale.followed().await;
        assert_eq!(delivery.tracking.as_ref().unwrap().mls(), api::MlsStatus::Accepted);
        assert_eq!(delivery.archive_id, Some(archived));
        assert_eq!(sale.seen().await, (RecordDelivery::Delivered, RowFreezeState::Sealed, "fs".into()));
    }).await;
}

#[sqlx::test(migrations = false)]
async fn a_refusal_after_weeks_keeps_the_invoice_issued_and_the_order_closed(pool: sqlx::PgPool) {
    at_ipostar(Value::Null, async {
        let sale = Sale::sent(&pool).await;
        let archived = sale.arrives().await;
        // Nobody asks about this invoice any more. The list of changes brings it.
        sqlx::query("UPDATE einvoicing_deliveries SET created_at = CURRENT_TIMESTAMP - INTERVAL '30 days' WHERE id = $1")
            .bind(sale.delivery.id).execute(&pool).await.unwrap();
        say(detail("SENT", 30, json!({
            "sent_at": "2027-01-05T10:00:05Z", "mls_status": "REJECTED", "mls_reason": "Unknown buyer",
            "mls_at": "2027-01-30T10:00:06Z"
        })), evidence("SENT", true, Value::Null));
        postman::poll(&sale.db, &mut Default::default(), true).await.unwrap();
        assert_eq!(sale.seen().await, (RecordDelivery::ReceiverRefused, RowFreezeState::Sealed, "fs".into()));
        let delivery = service::list_deliveries(&sale.db, PROFILE, CHANNEL, sale.invoice).await.unwrap().remove(0);
        let tracking = delivery.tracking.as_ref().unwrap();
        assert_eq!((delivery.status(), delivery.archive_id), (api::DeliveryStatus::Accepted, Some(archived)));
        assert_eq!((tracking.transfer(), tracking.mls()), (api::TransferStatus::Sent, api::MlsStatus::Rejected));
        assert!(tracking.mls_reason == "Unknown buyer" && tracking.has_receipt);
    }).await;
}

/// The invoice was handed over, so it is issued. It never counts as delivered.
async fn fails(pool: sqlx::PgPool, warnings: Value) {
    let missing = !warnings.is_null();
    at_ipostar(warnings, async {
        let sale = Sale::sent(&pool).await;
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
                RowFreezeState::Sealed,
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
    fails(pool, Value::Null).await;
}

#[sqlx::test(migrations = false)]
async fn a_customer_gone_since_the_lookup_is_named_right_after_sending(pool: sqlx::PgPool) {
    fails(
        pool,
        json!([{
            "ruleId": "RECEIVER_NOT_IN_PEPPOL", "flag": "warning", "location": null,
            "message": "The recipient is not registered in the Peppol network"
        }]),
    )
    .await;
}

#[sqlx::test(migrations = false)]
async fn only_for_a_slovak_customer_a_no_means_not_registered(pool: sqlx::PgPool) {
    // iPoštár knows the name and the day of registration and still says no.
    fn directory(path: &str, _: Option<&str>) -> (StatusCode, String) {
        let answer = match path.strip_prefix("/api/v1/").unwrap() {
            "account" => json!({"dic": "1234567890", "peppol_id": null, "sandbox": true}),
            "participants/9925:be0123456789" => json!({
                "peppolId": "9925:be0123456789", "registered": false, "receivesInvoices": false,
                "name": "Foreign customer", "country": "BE", "registeredOn": "2026-04-14", "checkedAt": "2026-12-28T15:42:25Z"
            }),
            "participants/0208:0123456789" => json!({
                "peppolId": "0208:0123456789", "registered": true, "receivesInvoices": true,
                "name": "Foreign customer", "country": "BE", "registeredOn": "2026-04-14", "checkedAt": "2026-12-28T15:42:25Z"
            }),
            "participants/0245:9999999999" => json!({
                "peppolId": CUSTOMER, "registered": false, "receivesInvoices": false,
                "name": "Slovak customer", "country": "SK", "registeredOn": "2026-05-25", "checkedAt": "2026-12-28T15:42:22Z"
            }),
            _ => panic!("Unexpected request {path}"),
        };
        (StatusCode::OK, answer.to_string())
    }
    let (db, _) = profile(&pool).await;
    configure(&db, SENDER, "fixture").await;
    let (_, channel) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
    for (id, found) in [
        ("9925:be0123456789", None),
        ("0208:0123456789", Some(true)),
        (CUSTOMER, Some(false)),
    ] {
        let request = api::LookupParticipantRequest {
            account: Some(api::PostmanAccount {
                profile_name: PROFILE.into(),
                channel: CHANNEL.into(),
                channel_id: channel.id,
            }),
            participant_id: id.into(),
        };
        let answer = digital_postman::IPOSTAR_TRANSPORT
            .scope(directory, postman::current::lookup(&db, &request))
            .await
            .unwrap();
        assert_eq!(
            (answer.registered, answer.receives_invoices),
            (found, found),
            "{id}"
        );
        assert!(answer.peppol_id == id && answer.name.is_some() && answer.problem.is_none());
    }
}
