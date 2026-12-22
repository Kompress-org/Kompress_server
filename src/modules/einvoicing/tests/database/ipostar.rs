//! Use a fresh SQLx database and the shipped Slovak profile, including its
//! table links, UBL mapping, local checks and delivery reservations.

use super::{CHANNEL, FORMAT, MAPPING, import_blueprint, insert, setup};
use crate::auth::{jwt::Claims, rbac};
use crate::documents::{self, DocumentFormat};
use crate::column_types::money::{money_text, read_money_proto_in};
use crate::db::DatabaseContext;
use crate::digest::sha256_hex;
use crate::modules::einvoicing::{incoming, incoming_invoice, postman, presets, service, storage};
use common::proto::kompress::document_data::{
    DocumentRevisionRequest, FinalizeDocumentRequest, InvoiceXmlReview,
    document_data_service_server::DocumentDataService,
};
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
    profile_from(pool, presets::recipe(DocumentFormat::PlainText)).await
}

async fn profile_from(pool: &sqlx::PgPool, setup_json: serde_json::Value) -> (DatabaseContext, Uuid) {
    let (db, writer) = setup(pool, &[]).await;
    import_blueprint(&db, PROFILE, &setup_json.to_string(), writer.actor).await;
    sqlx::query("UPDATE users SET role = 'accountant' WHERE id = $1")
        .bind(writer.actor).execute(pool).await.unwrap();
    // The invoice grant includes its lines and VAT summary.
    for table in ["einvoices", "einvoice_sellers"] {
        let object = rbac::resolve_table_object(pool, PROFILE, table).await.unwrap().unwrap();
        for action in [rbac::action::READ, rbac::action::UPDATE] {
            sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, $2)")
                .bind(&object).bind(action).execute(pool).await.unwrap();
        }
    }
    let _ = rbac::init_rbac(pool).await;
    rbac::reload(pool).await.unwrap();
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
        ..service::list_channels(db, PROFILE).await.unwrap().remove(0)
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

async fn mapped_invoice(
    db: &DatabaseContext,
    actor: Uuid,
    participant: &str,
    reference: &str,
    date: Date,
) -> (i64, DocumentRevisionRequest, api::CheckDocumentResponse) {
    let dic = tax_id(participant);
    let seller = insert(
        db,
        PROFILE,
        "einvoice_sellers",
        &[
            ("Name", "Kompress Sandbox A"),
            ("Registration ID", "12345679"),
            ("Tax ID", dic),
            ("VAT ID", &format!("SK{dic}")),
            ("VAT category", "S"),
            ("Street", "Testovacia 1"),
            ("City", "Bratislava"),
            ("Postal code", "81101"),
            ("Country", "SK"),
        ],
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
            ("Buyer reference", "SANDBOX"),
            ("Seller", &seller.to_string()),
            ("Buyer name", "Kompress Sandbox B"),
            ("Buyer registration ID", "12345679"),
            ("Buyer tax ID", dic),
            ("Buyer VAT ID", &format!("SK{dic}")),
            ("Buyer street", "Testovacia 2"),
            ("Buyer city", "Žilina"),
            ("Buyer postal code", "01001"),
            ("Buyer country", "SK"),
            ("Payment means", "10"),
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
            ("VAT rate", "23"),
        ],
    )
    .await;
    let draft = documents::list_documents(
        db, PROFILE, None, None, Some("einvoices"), Some(record_id), 1,
    ).await.unwrap().pop().unwrap();
    let revision = DocumentRevisionRequest {
        profile_name: PROFILE.into(),
        document_id: draft.document_run_id,
        expected_version_number: draft.version_number,
    };
    let request = api::CheckDocumentRequest {
        profile_name: PROFILE.into(),
        channel: CHANNEL.into(),
        document_revision: Some(revision.clone()),
    };
    let review = checked("blueprint XML review", service::check_document(db, &request, date).await);
    assert!(!review.review_sha256.is_empty());
    let mut issue = tonic::Request::new(FinalizeDocumentRequest {
        revision: Some(revision.clone()),
        pdf: None,
        invoice_xml: Some(InvoiceXmlReview {
            channel: CHANNEL.into(),
            review_sha256: review.review_sha256,
        }),
    });
    issue.extensions_mut().insert(Claims { sub: actor, exp: i64::MAX, iat: 0, epoch: 0 });
    let documents = documents::grpc::DocumentDataServiceImpl { db_pool: (**db).clone() };
    checked("issue reviewed text and XML", documents.finalize_document(issue).await);
    let output = documents::get_document_output(db, PROFILE, revision.document_id, revision.expected_version_number)
        .await.unwrap();
    let text = checked("text invoice", String::from_utf8(output.content));
    assert!(text.contains(CHAIRS) && text.contains("24.60 EUR") && text.contains(reference));
    let check = checked("issued XML", service::check_document(db, &request, date).await);
    assert!(check.xml == review.xml);
    assert!(check.requires_provider_validation && !check.already_sent);
    assert!(
        check
            .official_validation
            .iter()
            .flat_map(|report| &report.issues)
            .all(|issue| issue.severity() != api::Severity::Error)
    );
    let invoice = checked("local UBL parse", incoming_invoice::parse(&check.xml)).to_proto();
    verify_invoice(&invoice, participant, reference);
    assert!(invoice.lines[0].description == CHAIRS && invoice.issue_date == day);
    assert!(invoice.supplier == "Kompress Sandbox A" && invoice.customer == "Kompress Sandbox B");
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
    (record_id, revision, check)
}

fn verify_invoice(invoice: &api::ReceivedInvoice, participant: &str, reference: &str) {
    assert!(invoice.kind() == api::ReceivedKind::Invoice && invoice.number == reference);
    assert!(invoice.supplier_id == participant && invoice.customer_id == participant);
    assert!(invoice.currency == "EUR" && invoice.buyer_reference == "SANDBOX");
    assert!(invoice.payments.len() == 1 && invoice.payments[0].code == "10");
    assert!(invoice.lines.len() == 1 && invoice.vat_breakdown.len() == 1);
    let line = &invoice.lines[0];
    assert!(line.quantity == "2" && line.unit == "H87" && line.vat_rate == "23");
    let vat = &invoice.vat_breakdown[0];
    assert!(vat.category == "S" && vat.rate == "23");
    for (field, expected) in [
        (&line.unit_price, "10.00"),
        (&line.net, "20.00"),
        (&vat.taxable, "20.00"),
        (&vat.tax, "4.60"),
        (&invoice.net, "20.00"),
        (&invoice.tax, "4.60"),
        (&invoice.gross, "24.60"),
        (&invoice.payable, "24.60"),
    ] {
        let value = checked("EUR amount", read_money_proto_in(field.as_ref(), "EUR"));
        assert!(
            money_text(&value) == expected,
            "Unexpected synthetic invoice amount"
        );
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn credit_account_preset_recalculates_owned_lines_after_transfer(pool: sqlx::PgPool) {
    credit_owned_lines(pool, presets::recipe(DocumentFormat::PlainText)).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn credit_owned_lines_with_copied_owner(pool: sqlx::PgPool) {
    let mut setup = presets::recipe(DocumentFormat::PlainText);
    let lines = setup["tables"].as_array_mut().unwrap().iter_mut()
        .find(|table| table["name"] == "einvoice_lines").unwrap();
    let owner = lines["columns"].as_array_mut().unwrap().iter_mut()
        .find(|column| column["name"] == "Invoice").unwrap();
    owner["link_mode"] = "Copied".into();
    credit_owned_lines(pool, setup).await;
}

async fn credit_owned_lines(pool: sqlx::PgPool, setup: serde_json::Value) {
    use crate::modules::einvoicing::credit;
    use crate::modules::xml::Writer;
    use crate::tables_data::operations::link_positions::Positions;
    let (db, actor) = profile_from(&pool, setup).await;
    let participant = "0245:1234567890";
    configure(&db, participant, "").await;
    let (record, revision, check) = mapped_invoice(&db, actor, participant, "FA-42", today()).await;
    let mut connection = db.acquire().await.unwrap();
    let schema = service::require_enabled(&mut connection, PROFILE).await.unwrap();
    let channel = storage::load_channel(&mut connection, schema, CHANNEL).await.unwrap();
    let object = rbac::resolve_table_object(&pool, PROFILE, "einvoices").await.unwrap().unwrap();
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, $2)")
        .bind(object).bind(rbac::action::INSERT).execute(&pool).await.unwrap();
    rbac::reload(&pool).await.unwrap();
    let digest = sha256_hex(check.xml.as_bytes());
    let id = storage::begin_delivery(&mut connection, storage::BeginDelivery {
        sent_by: Some(actor),
        channel: &channel, schema_id: schema, table_id: channel.table_id, record_id: record,
        source_table_ids: &[channel.table_id], revision: &revision, xml: &check.xml,
        document_sha256: &digest, request_sha256: &digest, evidence: Default::default(),
    }).await.unwrap().unwrap().id;
    storage::finish_delivery(&mut connection, storage::FinishDelivery {
        id, status: storage::DeliveryStatus::Accepted, http_status: 200, response: "", provider_document_id: "73",
    }).await.unwrap();
    drop(connection);
    let (indexer, _rx) = tokio::sync::mpsc::channel(16);
    let create = async || credit::create(
        &db, &indexer, Writer { actor, timezone: "UTC".into() }, "accountant", &revision,
    ).await;
    let can_credit = async || service::list_sendings(&db, "accountant", PROFILE, std::slice::from_ref(&revision))
        .await.unwrap()[0].can_credit;
    assert!(!can_credit().await);
    assert_eq!(create().await.unwrap_err().code(), tonic::Code::FailedPrecondition);
    sqlx::query("UPDATE einvoicing_deliveries SET progress = 'sent' WHERE id = $1")
        .bind(id).execute(&pool).await.unwrap();
    assert!(!can_credit().await);
    let mut tx = db.begin().await.unwrap();
    crate::modules::einvoicing::sending::locks::resolve(&mut tx, id).await.unwrap();
    tx.commit().await.unwrap();
    sqlx::query("UPDATE einvoicing_deliveries SET progress = 'undelivered' WHERE id = $1")
        .bind(id).execute(&pool).await.unwrap();
    assert!(can_credit().await);
    let credit = create().await.unwrap();
    let draft = documents::list_documents(&db, PROFILE, None, None, Some("einvoices"), Some(credit.record_id), 1)
        .await.unwrap().pop().unwrap();
    assert_eq!(draft.data["type"], "381");
    assert_eq!(draft.data["number"], "");
    assert_eq!(draft.data["original"], "FA-42");
    assert_eq!(draft.data["seller"]["name"], "Kompress Sandbox A");
    assert_eq!(draft.data["lines"][0]["quantity"], "2");
    assert_eq!(draft.data["lines"][0]["amount"], "20.00");
    assert_eq!(draft.data["vat"][0]["tax"], "4.60");
    assert_eq!(draft.data["payable"], "24.60");
    let line = draft.source_records.iter().find(|r| r.table_name == "einvoice_lines").unwrap();
    let positions = sqlx::query_scalar::<_, sqlx::types::Json<Positions>>(
        "SELECT positions FROM table_row_link_positions WHERE table_definition_id = $1 AND row_id = $2",
    ).bind(line.table_def_id).bind(line.record_id).fetch_one(&pool).await.unwrap();
    assert!(!positions.is_empty());
    for position in positions.values() {
        assert_eq!((position.table, position.id), (channel.table_id, credit.record_id));
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn blueprint_chairs_xml(pool: sqlx::PgPool) {
    let (db, actor) = profile(&pool).await;
    let synthetic = "0245:1234567890";
    configure(&db, synthetic, "").await;
    let date = today();
    let (record, revision, check) = mapped_invoice(&db, actor, synthetic, "KOMPRESS-CHAIRS", date).await;
    assert!(!check.can_send);
    assert!(check.issues.iter().any(|issue| issue.path == CHANNEL
        && issue.severity() == api::Severity::Error && issue.message.contains("api_key")));
    let blocked = service::send_document(&db, &api::SendDocumentRequest {
        profile_name: PROFILE.into(), channel: CHANNEL.into(), document_revision: Some(revision),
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
    let snapshot = incoming::evaluate(&mut tx, schema_id, &claimed).await.unwrap();
    storage::settle_received(&mut tx, storage::Settled {
        schema_id, channel_id, id, xml_sha256: &claimed.xml_sha256, review: snapshot, archive_id: None,
    }).await.unwrap();
    tx.commit().await.unwrap();

    storage::keep_received(&mut db.acquire().await.unwrap(), receipt()).await.unwrap();
    let inbox = service::list_received(&db, &api::ListReceivedDocumentsRequest {
        profile_name: PROFILE.into(), channel: CHANNEL.into(), ..Default::default()
    }).await.unwrap();
    assert!(inbox.documents.len() == 1 && inbox.documents[0].id == id);
    review(&db, id, synthetic, "KOMPRESS-CHAIRS", Some(&xml)).await;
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
            service::receive_documents(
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

async fn review(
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
    assert!(document.settled && document.status() == api::ReceivedStatus::Pending);
    assert!(
        document.journal_id.is_none()
            && document.archive_id.is_none()
            && document.decided_by.is_empty()
    );
    assert!(document.review_revision == 1 && document.review_error.is_empty());
    assert!(
        document.validation() == api::ReceivedValidation::Passed
            && !document.snapshot_sha256.is_empty()
    );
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
    let invoice = detail.invoice.expect("Missing invoice snapshot");
    verify_invoice(&invoice, participant, reference);
    assert!(
        checked("received XML parse", incoming_invoice::parse(&detail.xml)).to_proto() == invoice
    );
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
        review(db, entry.id, participant, previous, None).await;
    } else {
        assert!(
            before.is_empty(),
            "Supply the expected previous sandbox reference"
        );
    }
    println!("Verified the original sandbox inbox before submission");

    let date = today();
    let (record_id, revision, check) = mapped_invoice(db, actor, participant, reference, date).await;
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
                document_revision: Some(revision),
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
    review(db, id, participant, reference, Some(&xml)).await;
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
    review(db, id, participant, reference, Some(&xml)).await;
    println!("Verified exact XML, EUR 24.60 and one pending unposted receipt");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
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
