//! Use a fresh SQLx database and the shipped Slovak profile, including its
//! table links, UBL mapping, local checks and delivery reservations.

use super::{CHANNEL, FORMAT, MAPPING, import_blueprint, insert, receive_documents, setup};
use crate::db::DatabaseContext;
use crate::digest::sha256_hex;
use crate::modules::einvoicing::{incoming_invoice, postman, presets, protocol::Protocol, received, service, storage};
use common::proto::kompress::einvoicing as api;
use digital_postman::IPOSTAR_ENDPOINT;
use futures::FutureExt;
use jiff::{Timestamp, civil::Date};
use serde::Deserialize;
use std::io::Write;
use std::panic::{AssertUnwindSafe, resume_unwind};
use std::time::Duration;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

const PROFILE: &str = "ipostar_sandbox";
const CHAIRS: &str = "Stolička";

// Neither errors from a remote endpoint nor stored document contents belong
// in the test log.
fn checked<T, E>(step: &str, result: Result<T, E>) -> T {
    result.unwrap_or_else(|_| panic!("{step} failed"))
}

fn today() -> Date {
    Timestamp::now().in_tz("Europe/Bratislava").unwrap().date()
}

async fn profile(pool: &sqlx::PgPool) -> (DatabaseContext, Uuid) {
    let (db, writer) = setup(pool, &[]).await;
    import_blueprint(&db, PROFILE, presets::SK_EFAKTURA, writer.actor).await;
    (db, writer.actor)
}

async fn configure(db: &DatabaseContext, participant: &str, key: &str) {
    let channel = api::Channel {
        profile_name: PROFILE.into(),
        name: CHANNEL.into(),
        format: FORMAT.into(),
        mapping: MAPPING.into(),
        protocol: api::Protocol::Ipostar.into(),
        participant_id: participant.into(),
        credentials: [("api_key".into(), key.into())].into(),
        ..Default::default()
    };
    let saved = checked(
        "channel configuration",
        service::put_channel(db, channel).await,
    );
    assert!(saved.credentials.values().all(String::is_empty));
    assert_eq!(saved.credentials.contains_key("api_key"), !key.is_empty());
    assert!(saved.endpoint == IPOSTAR_ENDPOINT && !saved.disabled);
}

fn tax_id(participant: &str) -> &str {
    participant
        .strip_prefix("0245:")
        .filter(|dic| dic.len() == 10 && dic.bytes().all(|b| b.is_ascii_digit()))
        .expect("Expected a Slovak sandbox Peppol ID")
}

async fn synthetic_party(
    db: &DatabaseContext,
    dic: &str,
    name: &str,
    street: &str,
    city: &str,
    postal_code: &str,
) -> i64 {
    insert(
        db,
        PROFILE,
        "einvoice_parties",
        &[
            ("Name", name),
            ("Registration ID", "12345679"),
            ("Tax ID", dic),
            ("VAT ID", &format!("SK{dic}")),
            ("Street", street),
            ("City", city),
            ("Postal code", postal_code),
            ("Country", "SK"),
            ("Electronic address", dic),
            ("Electronic address scheme", "0245"),
        ],
    )
    .await
}

async fn mapped_invoice(
    db: &DatabaseContext,
    participant: &str,
    reference: &str,
    date: Date,
) -> (i64, api::CheckDocumentResponse) {
    let dic = tax_id(participant);
    let seller = synthetic_party(
        db,
        dic,
        "Kompress Sandbox A",
        "Testovacia 1",
        "Bratislava",
        "81101",
    )
    .await;
    let buyer = synthetic_party(
        db,
        dic,
        "Kompress Sandbox B",
        "Testovacia 2",
        "Žilina",
        "01001",
    )
    .await;
    let day = date.to_string();
    let record_id = insert(
        db,
        PROFILE,
        "einvoices",
        &[
            ("Number", reference),
            ("Type code", "380"),
            ("Issue date", &day),
            ("Due date", &day),
            ("Delivery date", &day),
            ("Currency code", "EUR"),
            ("Buyer reference", "SANDBOX"),
            ("Seller", &seller.to_string()),
            ("Buyer", &buyer.to_string()),
            ("Payment means", "10"),
            ("Line total", "20.00"),
            ("Tax exclusive total", "20.00"),
            ("Tax total", "4.60"),
            ("Tax inclusive total", "24.60"),
            ("Payable amount", "24.60"),
        ],
    )
    .await;
    let link = record_id.to_string();
    insert(
        db,
        PROFILE,
        "einvoice_lines",
        &[
            ("Invoice", &link),
            ("Line ID", "1"),
            ("Item", CHAIRS),
            ("Quantity", "2"),
            ("Unit", "H87"),
            ("Unit price", "10.00"),
            ("Line amount", "20.00"),
            ("VAT category", "S"),
            ("VAT rate", "23"),
        ],
    )
    .await;
    insert(
        db,
        PROFILE,
        "einvoice_vat",
        &[
            ("Invoice", &link),
            ("Taxable amount", "20.00"),
            ("Tax amount", "4.60"),
            ("VAT category", "S"),
            ("VAT rate", "23"),
        ],
    )
    .await;
    let check = checked(
        "blueprint XML check",
        service::check_document(
            db,
            &api::CheckDocumentRequest {
                profile_name: PROFILE.into(),
                channel: CHANNEL.into(),
                record_id,
                ..Default::default()
            },
            date,
        )
        .await,
    );
    assert!(check.requires_provider_validation && !check.already_sent);
    assert!(
        check
            .official_validation
            .iter()
            .flat_map(|report| &report.issues)
            .all(|issue| issue.severity() != api::Severity::Error)
    );
    let doc = crate::modules::xml::parse(&check.xml).unwrap();
    assert!(incoming_invoice::validate_outgoing(&doc, Protocol::Ipostar).unwrap().is_empty());
    for role in ["AccountingSupplierParty", "AccountingCustomerParty"] {
        assert!(postman::routing::participant(&doc, role).unwrap() == participant);
    }
    for text in [CHAIRS, &day, "Kompress Sandbox A", "Kompress Sandbox B", reference,
        ">380<", ">EUR<", ">SANDBOX<", "<cbc:PaymentMeansCode>10<", "unitCode=\"H87\">2<",
        ">23</cbc:Percent>", ">S</cbc:ID>", ">10.00</cbc:PriceAmount>", ">20.00</cbc:LineExtensionAmount>",
        ">20.00</cbc:TaxableAmount>", ">4.60</cbc:TaxAmount>", ">20.00</cbc:TaxExclusiveAmount>",
        ">24.60</cbc:TaxInclusiveAmount>", ">24.60</cbc:PayableAmount>",
    ] {
        assert!(check.xml.contains(text), "Unexpected synthetic invoice");
    }
    for tag in ["<cac:PaymentMeans>", "<cac:InvoiceLine>", "<cac:TaxSubtotal>"] {
        assert_eq!(check.xml.matches(tag).count(), 1);
    }
    assert!(
        check
            .xml
            .matches("<cbc:CompanyID>12345679</cbc:CompanyID>")
            .count()
            == 2
    );
    assert!(
        check
            .xml
            .matches(&format!("<cbc:CompanyID>SK{dic}</cbc:CompanyID>"))
            .count()
            == 2
    );
    (record_id, check)
}

#[sqlx::test(migrations = false)]
async fn blueprint_chairs_xml(pool: sqlx::PgPool) {
    let (db, actor) = profile(&pool).await;
    let synthetic = "0245:1234567890";
    configure(&db, synthetic, "").await;
    let date = today();
    let (record, check) = mapped_invoice(&db, synthetic, "KOMPRESS-CHAIRS", date).await;
    assert!(!check.can_send);
    assert!(check.issues.iter().any(|issue| issue.path == CHANNEL
        && issue.severity() == api::Severity::Error && issue.message.contains("api_key")));
    let blocked = service::send_document(&db, &api::SendDocumentRequest {
        profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: record,
        resend: true, ..Default::default()
    }, None, date).await.unwrap();
    assert!(blocked.delivery.is_none());
    assert_eq!(blocked.check.unwrap().issues, check.issues);
    let xml = check.xml;
    save_xml(&xml);
    assert!(
        service::list_deliveries(&db, PROFILE, CHANNEL, record)
            .await
            .unwrap()
            .is_empty()
    );

    let mut tx = db.begin().await.unwrap();
    let schema_id = service::require_enabled(&mut tx, PROFILE).await.unwrap();
    let channel_id = storage::load_channel(&mut tx, schema_id, CHANNEL).await.unwrap().id;
    let metadata = serde_json::json!({
        "senderParticipantId": synthetic,
        "receiverParticipantId": synthetic,
        "evidence": {"id": 73, "direction": "inbound", "simulated": true, "receipt": {"sent": true}}
    });
    let receipt = || storage::NewReceived {
        schema_id, channel_id, actor, receiver: synthetic, provider_document_id: "73",
        metadata: &metadata, xml: &xml, archive: false,
    };
    storage::keep_received(&mut tx, receipt()).await.unwrap();
    tx.commit().await.unwrap();

    let mut tx = db.begin().await.unwrap();
    let storage::Progress::Kept(id) = storage::received_progress(&mut tx, channel_id, "73").await.unwrap() else {
        panic!("Expected an unsettled inbox entry");
    };
    let claimed = storage::claim_received(&mut tx, schema_id, channel_id, id, false)
        .await.unwrap().expect("Missing inbox entry");
    let (indexer, _rx) = tokio::sync::mpsc::channel(64);
    let writer = crate::modules::xml::Writer { actor, timezone: "Europe/Bratislava".into() };
    let template = crate::modules::xml::service::template_for(
        &mut tx, schema_id, received::INVOICE_MAPPING, &claimed.xml,
    ).await.unwrap();
    let imported = crate::modules::xml::service::import_kept_on(
        &db, &mut tx, &indexer, &writer, PROFILE, &template, &claimed.xml,
    ).await.unwrap();
    storage::settle_received(&mut tx, storage::Settled {
        schema_id, channel_id, id, import_id: Some(imported.import_id), import_error: &imported.error, archive_id: None,
    }).await.unwrap();
    tx.commit().await.unwrap();

    storage::keep_received(&mut db.acquire().await.unwrap(), receipt()).await.unwrap();
    let inbox = service::list_received(&db, &api::ListReceivedDocumentsRequest {
        profile_name: PROFILE.into(), channel: CHANNEL.into(), ..Default::default()
    }).await.unwrap();
    assert!(inbox.documents.len() == 1 && inbox.documents[0].id == id);
    verify_receipt(&db, id, synthetic, "KOMPRESS-CHAIRS", Some(&xml)).await;
}

async fn require_sandbox(db: &DatabaseContext, participant: &str, key: &str) {
    let account = checked(
        "sandbox account",
        service::test_channel(db, PROFILE, CHANNEL).await,
    );
    assert!(account.participant_id == participant && account.inbox_readable);
    assert_eq!(account.environment(), api::ProviderEnvironment::Sandbox);

    // Verify independently even when /account already reports its environment.
    #[derive(Deserialize, PartialEq, Eq)]
    #[serde(rename_all = "lowercase")]
    enum Environment {
        Sandbox,
        Production,
    }
    #[derive(Deserialize)]
    struct Validator {
        environment: Environment,
    }
    assert_eq!(IPOSTAR_ENDPOINT, "https://ipostar.app/api/v1");
    let client = checked(
        "validator client",
        reqwest::Client::builder()
            .https_only(true)
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(20))
            .build(),
    );
    let mut secret = checked("sandbox key", reqwest::header::HeaderValue::from_str(key));
    secret.set_sensitive(true);
    // This independent request runs outside the connector's rate limiter.
    sleep(Duration::from_millis(334)).await;
    let response = checked(
        "validator request",
        client
            .get(format!("{IPOSTAR_ENDPOINT}/validator"))
            .header("X-API-Key", secret)
            .send()
            .await,
    );
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let bytes = checked("validator response", response.bytes().await);
    let validator: Validator = checked("validator environment", serde_json::from_slice(&bytes));
    assert!(
        validator.environment == Environment::Sandbox,
        "Sandbox validator required"
    );
    sleep(Duration::from_millis(334)).await;
}

async fn receive(db: &DatabaseContext, actor: Uuid) -> Vec<api::ReceivedDocument> {
    let mut received = Vec::new();
    for _ in 0..3 {
        let page = checked(
            "receive",
            receive_documents(
                db,
                actor,
                false,
                &api::ReceiveDocumentsRequest {
                    profile_name: PROFILE.into(),
                    channel: CHANNEL.into(),
                    archive: false,
                },
            )
            .await,
        );
        assert!(page.failures.is_empty(), "A sandbox inbox item failed");
        received.extend(page.documents);
        if !page.has_more {
            return received;
        }
    }
    panic!("Sandbox inbox exceeds the bounded test scan")
}

async fn verify_receipt(
    db: &DatabaseContext,
    id: i64,
    participant: &str,
    reference: &str,
    expected: Option<&str>,
) {
    let detail = checked(
        "received document detail",
        service::get_received(
            db,
            &api::GetReceivedDocumentRequest {
                profile_name: PROFILE.into(),
                channel: CHANNEL.into(),
                id,
            },
        )
        .await,
    );
    let document = detail.document.expect("Missing inbox entry");
    assert!(document.settled && document.archive_id.is_none());
    assert!(document.import_error.is_empty() && document.record_id.is_some());
    assert!(document.xml_sha256 == sha256_hex(detail.xml.as_bytes()));
    assert!(
        expected.is_none_or(|xml| xml == detail.xml),
        "The returned XML changed"
    );
    assert!(
        document.sender_participant_id == participant
            && document.receiver_participant_id == participant
    );
    let evidence: serde_json::Value = checked(
        "inbox evidence",
        serde_json::from_str(&detail.evidence_json),
    );
    assert!(evidence["receipt"]["sent"] == true);
    assert!(detail.xml.contains(&format!("<cbc:ID>{reference}</cbc:ID>")));
}

async fn track(db: &DatabaseContext, delivery_id: i64) {
    let input = api::SyncDeliveryRequest {
        profile_name: PROFILE.into(),
        delivery_id,
    };
    timeout(Duration::from_secs(60), async {
        loop {
            let delivery = checked("sandbox tracking", postman::sync(db, &input).await);
            assert_eq!(delivery.status(), api::DeliveryStatus::Accepted);
            let tracking = delivery.tracking.expect("Missing delivery tracking");
            assert_eq!(tracking.environment(), api::ProviderEnvironment::Sandbox);
            match tracking.transfer() {
                api::TransferStatus::Sent if tracking.mls() == api::MlsStatus::Simulated => {
                    assert!(tracking.has_evidence && tracking.receipt_received == Some(true));
                    break;
                }
                api::TransferStatus::Queued
                | api::TransferStatus::Sending
                | api::TransferStatus::Sent => {}
                _ => panic!("Unexpected sandbox transfer state"),
            }
            sleep(Duration::from_secs(3)).await;
        }
    })
    .await
    .expect("Timed out waiting for sandbox transfer");
    let report = checked(
        "saved evidence",
        postman::evidence(
            db,
            &api::GetDeliveryEvidenceRequest {
                profile_name: PROFILE.into(),
                delivery_id,
            },
        )
        .await,
    );
    let evidence: serde_json::Value = checked(
        "transfer evidence",
        serde_json::from_str(&report.evidence_json),
    );
    assert!(evidence["simulated"] == true && evidence["receipt"]["received"] == true);
    assert!(
        report
            .history
            .first()
            .is_some_and(|latest| latest.transfer() == api::TransferStatus::Sent)
    );
    if evidence["receipt"]["xml_available"] == true {
        let sample = checked("receipt UTF-8", std::str::from_utf8(&report.receipt_xml));
        assert!(sample.contains("Receipt") && !sample.contains("SignatureValue"));
    }
}

fn save_xml(xml: &str) {
    let Some(path) = std::env::var_os("IPOSTAR_SANDBOX_XML_PATH") else {
        return;
    };
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = checked("create new synthetic invoice file", options.open(path));
    checked("save synthetic invoice", file.write_all(xml.as_bytes()));
    checked("sync synthetic invoice", file.sync_all());
}

async fn round_trip(
    db: &DatabaseContext,
    actor: Uuid,
    participant: &str,
    key: &str,
    reference: &str,
    previous: Option<&str>,
) {
    configure(db, participant, key).await;
    require_sandbox(db, participant, key).await;
    let before = receive(db, actor).await;
    assert!(
        !before.iter().any(|doc| doc.document_id == reference),
        "Reference already received"
    );
    if let Some(previous) = previous {
        let entry = before
            .iter()
            .find(|doc| doc.document_id == previous)
            .expect("Previous invoice missing");
        verify_receipt(db, entry.id, participant, previous, None).await;
    } else {
        assert!(
            before.is_empty(),
            "Supply the expected previous sandbox reference"
        );
    }
    println!("Verified the original sandbox inbox before submission");

    let date = today();
    let (record_id, check) = mapped_invoice(db, participant, reference, date).await;
    assert!(check.can_send);
    let xml = check.xml;
    save_xml(&xml);
    require_sandbox(db, participant, key).await;
    let result = checked(
        "validated submission",
        service::send_document(
            db,
            &api::SendDocumentRequest {
                profile_name: PROFILE.into(),
                channel: CHANNEL.into(),
                record_id,
                resend: false,
                archive: false,
                ..Default::default()
            },
            Some(actor),
            date,
        )
        .await,
    );
    let validation = result.check.expect("Missing provider check");
    assert!(
        validation.can_send && validation.requires_provider_validation && validation.xml == xml
    );
    let delivery = result
        .delivery
        .expect("Provider validation blocked submission");
    assert_eq!(delivery.status(), api::DeliveryStatus::Accepted);
    assert!(
        !delivery.provider_document_id.is_empty()
            && delivery.document_sha256 == sha256_hex(xml.as_bytes())
    );
    assert!(delivery.archive_id.is_none() && result.archive_id.is_none());
    let attempts = checked(
        "submission history",
        service::list_deliveries(db, PROFILE, CHANNEL, record_id).await,
    );
    assert!(attempts.len() == 1 && attempts[0].id == delivery.id && !attempts[0].retried);
    println!("The sandbox accepted the mapped invoice once");
    track(db, delivery.id).await;
    println!("Verified simulated transfer, MLS and stored evidence");

    let id = timeout(Duration::from_secs(60), async {
        loop {
            if let Some(doc) = receive(db, actor)
                .await
                .into_iter()
                .find(|doc| doc.document_id == reference)
            {
                break doc.id;
            }
            sleep(Duration::from_secs(3)).await;
        }
    })
    .await
    .expect("Timed out waiting for sandbox inbox");
    verify_receipt(db, id, participant, reference, Some(&xml)).await;
    assert!(
        !receive(db, actor)
            .await
            .iter()
            .any(|doc| doc.document_id == reference)
    );
    let listed = checked(
        "stored inbox",
        service::list_received(
            db,
            &api::ListReceivedDocumentsRequest {
                profile_name: PROFILE.into(),
                channel: CHANNEL.into(),
                page_size: 200,
                ..Default::default()
            },
        )
        .await,
    );
    assert!(
        listed
            .documents
            .iter()
            .filter(|doc| doc.document_id == reference)
            .count()
            == 1
    );
    verify_receipt(db, id, participant, reference, Some(&xml)).await;
    println!("Verified exact XML, EUR 24.60 and one pending unposted receipt");
}

#[sqlx::test(migrations = false)]
#[ignore = "sends one synthetic invoice to the verified iPoštár sandbox account itself"]
async fn sandbox_blueprint_round_trip(pool: sqlx::PgPool) {
    let required = |name| {
        std::env::var(name)
            .ok()
            .filter(|v| !v.is_empty())
            .expect("Missing sandbox setting")
    };
    let key = required("IPOSTAR_SANDBOX_API_KEY");
    let participant = required("IPOSTAR_SANDBOX_PARTICIPANT");
    let reference = required("IPOSTAR_SANDBOX_REFERENCE");
    let previous = std::env::var("IPOSTAR_SANDBOX_PREVIOUS_REFERENCE").ok();
    tax_id(&participant);
    assert!(
        key.trim() == key
            && reference.len() <= 40
            && reference
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    );
    assert!(previous.as_deref() != Some(reference.as_str()));
    let (db, actor) = profile(&pool).await;
    let run = round_trip(
        &db,
        actor,
        &participant,
        &key,
        &reference,
        previous.as_deref(),
    );
    let result = AssertUnwindSafe(timeout(Duration::from_secs(240), run))
        .catch_unwind()
        .await;
    // SQLx retains a failed test database. Remove the key before propagating
    // an assertion failure or timeout, even if the first connection failed.
    checked(
        "remove sandbox credentials",
        sqlx::query(
            "UPDATE einvoicing_channels SET credentials = '{}', disabled = TRUE
             WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND name = $2",
        )
        .bind(PROFILE)
        .bind(CHANNEL)
        .execute(&pool)
        .await,
    );
    match result {
        Ok(completed) => completed.expect("Sandbox test timed out"),
        Err(panic) => resume_unwind(panic),
    }
}
