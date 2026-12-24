//! Use a fresh SQLx database and the shipped Slovak profile, including its
//! table links, UBL mapping, local checks and delivery reservations.

use super::{
    CHANNEL, CREDIT_NOTE_CHANNEL, CREDIT_NOTE_FORMAT, CREDIT_NOTE_MAPPING, FORMAT, MAPPING,
    import_blueprint, insert, receive_documents, setup,
};
use crate::db::DatabaseContext;
use crate::digest::sha256_hex;
use crate::tables_data::write_transaction;
use crate::modules::einvoicing::{postman, presets, received, service, storage};
use common::proto::kompress::einvoicing as api;
use digital_postman::IPOSTAR_ENDPOINT;
use invoices::{Case, invoice};
use jiff::{Timestamp, civil::Date};
use std::io::Write;
use uuid::Uuid;

macro_rules! report_line {
    ($($arg:tt)*) => {
        println!("{}", report::redact(format!($($arg)*)))
    };
}

mod report;
mod compare;
mod invoices;
mod network;

const PROFILE: &str = "ipostar_sandbox";
const CHAIRS: &str = "Stolička";

fn checked<T, E: std::fmt::Display>(step: &str, result: Result<T, E>) -> T {
    result.unwrap_or_else(|error| panic!("{}", report::redact(format!("{step} failed: {error}"))))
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
    for (name, format, mapping) in [
        (CHANNEL, FORMAT, MAPPING),
        (CREDIT_NOTE_CHANNEL, CREDIT_NOTE_FORMAT, CREDIT_NOTE_MAPPING),
    ] {
        let channel = api::Channel {
            profile_name: PROFILE.into(),
            name: name.into(),
            format: format.into(),
            mapping: mapping.into(),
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
            ("Currency code", "EUR"),
            ("Electronic address", dic),
            ("Electronic address scheme", "0245"),
        ],
    )
    .await
}

#[sqlx::test(migrations = false)]
async fn blueprint_chairs_xml(pool: sqlx::PgPool) {
    let (db, actor) = profile(&pool).await;
    let synthetic = "0245:1234567890";
    configure(&db, synthetic, "").await;
    let date = today();
    let invoices::Document { id: record, check, .. } =
        invoice(&db, synthetic, synthetic, "KOMPRESS-CHAIRS", date, Case::Single).await;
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
    for text in [CHAIRS, &date.to_string(), "Kompress Sandbox A", "Kompress Sandbox B", "KOMPRESS-CHAIRS",
        ">380<", ">EUR<", ">SANDBOX<", "<cbc:PaymentMeansCode>10<", "unitCode=\"H87\">2<",
        ">23</cbc:Percent>", ">S</cbc:ID>", ">10.00</cbc:PriceAmount>", ">20.00</cbc:LineExtensionAmount>",
        ">20.00</cbc:TaxableAmount>", ">24.60</cbc:TaxInclusiveAmount>",
    ] {
        assert!(xml.contains(text), "Unexpected synthetic invoice");
    }
    assert_eq!(xml.matches("<cac:PaymentMeans>").count(), 1);
    for id in ["12345679", "SK1234567890"] {
        assert_eq!(xml.matches(&format!("<cbc:CompanyID>{id}</cbc:CompanyID>")).count(), 2);
    }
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

    let (indexer, _rx) = tokio::sync::mpsc::channel(64);
    let writer = crate::modules::xml::Writer { actor, timezone: "Europe/Bratislava".into() };
    let (id, pending) = write_transaction::retry(|| async {
        let mut tx = write_transaction::begin(&db).await?;
        let storage::Progress::Kept(id) = storage::received_progress(&mut tx, channel_id, "73").await? else {
            panic!("Expected an unsettled inbox entry");
        };
        let claimed = storage::claim_received(&mut tx, schema_id, channel_id, id, false)
            .await?.expect("Missing inbox entry");
        let template = crate::modules::xml::service::template_for(
            &mut tx, schema_id, received::INVOICE_MAPPING, &claimed.xml,
        ).await?;
        let imported = crate::modules::xml::service::import_kept_on(
            &db, &mut tx, &indexer, &writer, PROFILE, &template, &claimed.xml,
        ).await?;
        storage::settle_received(&mut tx, storage::Settled {
            schema_id, channel_id, id, import_id: Some(imported.import_id), import_error: &imported.error, archive_id: None,
        }).await?;
        write_transaction::commit(tx, Some(actor)).await?;
        Ok((id, imported.pending))
    }).await.unwrap();
    if let Some(pending) = pending {
        pending.notify(&indexer, PROFILE);
    }

    storage::keep_received(&mut db.acquire().await.unwrap(), receipt()).await.unwrap();
    let inbox = service::list_received(&db, &api::ListReceivedDocumentsRequest {
        profile_name: PROFILE.into(), channel: CHANNEL.into(), ..Default::default()
    }).await.unwrap();
    assert!(inbox.documents.len() == 1 && inbox.documents[0].id == id);
    verify_receipt(&db, id, synthetic, "KOMPRESS-CHAIRS", Some(&xml)).await;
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
    assert!(document.import_error.is_empty(), "Import failed: {}", document.import_error);
    assert!(document.record_id.is_some(), "Missing imported invoice");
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

