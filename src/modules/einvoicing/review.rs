//! One reviewed XML representation of a document revision.

use common::proto::kompress::document_data::InvoiceXmlReview;
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use super::format::{Checked, Format, Issue, Severity};
use super::protocol::Protocol;
use super::storage::{self, Channel};
use super::{correction, incoming_invoice, official, sapi, service};
use crate::digest::sha256_hex;
use crate::documents::{self, DocumentDataSnapshotRow};
use crate::modules::xml;

#[derive(Clone, Debug, sqlx::FromRow)]
pub(crate) struct FrozenInvoiceXml {
    pub channel_id: i64,
    pub channel: String,
    pub xml: String,
    pub xml_sha256: String,
    pub routing_sha256: String,
    pub validation: Option<Vec<u8>>,
    pub validation_sha256: Option<String>,
    pub number_key: Option<String>,
    pub issue_date: Option<jiff_sqlx::Date>,
    pub corrects_xml_sha256: Option<String>,
    pub correction: Option<Vec<u8>>,
    pub correction_sha256: Option<String>,
}

// Credentials can rotate without changing where the invoice goes. Never put
// secrets (or a digest of them) in data returned to the user.
fn routing_sha256(channel: &Channel) -> Result<String, Status> {
    let route = serde_json::to_vec(&(
        channel.id,
        &channel.name,
        &channel.mapping,
        channel.table_id,
        &channel.format,
        channel.protocol,
        &channel.endpoint,
        &channel.participant_id,
    ))
    .map_err(crate::error::internal)?;
    Ok(sha256_hex(&route))
}

impl FrozenInvoiceXml {
    pub(super) fn routed_to(&self, channel: &Channel) -> Result<bool, Status> {
        Ok(self.channel_id == channel.id && self.routing_sha256 == routing_sha256(channel)?)
    }

    pub(super) fn saved_correction(&self) -> Result<Option<correction::Correction>, Status> {
        let damaged = || crate::error::data_loss("Invalid issued correction evidence");
        match (&self.corrects_xml_sha256, &self.correction, &self.correction_sha256) {
            (None, None, None) => Ok(None),
            (Some(original), Some(bytes), Some(expected))
                if bytes.first() == Some(&1)
                    && correction_digest(&self.xml_sha256, original, bytes) == *expected =>
            {
                let saved: correction::Correction = serde_json::from_slice(&bytes[1..]).map_err(|_| damaged())?;
                if saved.original_xml_sha256 != *original || saved.changes.is_empty() {
                    return Err(damaged());
                }
                Ok(Some(saved))
            }
            _ => Err(damaged()),
        }
    }
}

fn correction_digest(xml: &str, original: &str, evidence: &[u8]) -> String {
    sha256_hex(&[xml.as_bytes(), original.as_bytes(), evidence].concat())
}

fn seal_correction(xml: &str, value: &correction::Correction) -> Result<(Vec<u8>, String), Status> {
    let mut bytes = vec![1];
    serde_json::to_writer(&mut bytes, value).map_err(crate::error::internal)?;
    let digest = correction_digest(xml, &value.original_xml_sha256, &bytes);
    Ok((bytes, digest))
}

/// Only resolved, validated 380s become reference candidates. A correction
/// keeps its own number, together with the digest of the original XML.
#[derive(Default)]
pub(super) struct Evidence {
    pub number_key: Option<String>,
    pub issue_date: Option<Date>,
    pub correction: Option<correction::Correction>,
}

impl Evidence {
    pub fn original_sha256(&self) -> Option<&str> {
        self.correction.as_ref().map(|value| value.original_xml_sha256.as_str())
    }

    pub fn standalone_review(
        &self, schema_id: i64, record_id: i64, channel: &Channel, format: &Format, xml: &str, checked: &Checked,
    ) -> Result<String, Status> {
        let Some(correction) = &self.correction else { return Ok(String::new()) };
        if !checked.can_send() {
            return Ok(String::new());
        }
        let reviewed = serde_json::to_vec(&(
            schema_id, record_id, routing_sha256(channel)?, format.to_proto(), sha256_hex(xml.as_bytes()),
            &checked.official, correction,
        )).map_err(crate::error::internal)?;
        Ok(sha256_hex(&reviewed))
    }
}

fn number_key(supplier: &str, customer: &str, number: &str) -> Result<String, Status> {
    let data = serde_json::to_vec(&(
        supplier.to_ascii_lowercase(), customer.to_ascii_lowercase(), number.trim(),
    )).map_err(crate::error::internal)?;
    Ok(sha256_hex(&data))
}

pub(super) struct Sources<'a> {
    pub schema_id: i64,
    pub table_id: i64,
    pub record_id: i64,
    pub tables: &'a [i64],
}

pub(super) enum NumberUse {
    Invoice,
    NewCorrection,
    IssuedCorrection,
}

fn block(checked: &mut Checked, message: impl Into<String>) {
    checked.issues.push(Issue {
        severity: Severity::Error,
        path: "cac:BillingReference/cac:InvoiceDocumentReference/cbc:ID".into(),
        message: message.into(),
    });
}

/// Fail closed on missing, inaccessible or ambiguous references. The only
/// original used for comparison is a frozen issue or a saved accepted send.
pub(super) async fn evidence(
    connection: &mut PgConnection,
    sources: Sources<'_>,
    document: &xml::XmlElement,
    content: &str,
    checked: &mut Checked,
    issued: Option<&FrozenInvoiceXml>,
) -> Result<Evidence, Status> {
    let saved = issued.map(FrozenInvoiceXml::saved_correction).transpose()?.flatten();
    let mut evidence = current_evidence(connection, sources, document, content, checked, issued.is_some()).await?;
    if issued.is_some() && evidence.correction != saved {
        if checked.can_send() {
            block(checked, crate::i18n::text("server-correction-original"));
        }
        // Even when the original cannot be resolved today, show the changes
        // frozen at issuance and never offer a different original for delivery.
        evidence.correction = saved;
    }
    Ok(evidence)
}

async fn current_evidence(
    connection: &mut PgConnection,
    sources: Sources<'_>,
    document: &xml::XmlElement,
    content: &str,
    checked: &mut Checked,
    issued: bool,
) -> Result<Evidence, Status> {
    if checked.official.is_none() || !checked.can_send() {
        return Ok(Evidence::default());
    }
    if !correction::is_correction(document) {
        let Some(original) = correction::read_original(document)? else { return Ok(Evidence::default()) };
        let key = number_key(&original.supplier_id, &original.customer_id, &original.number)?;
        if storage::number_conflicts(connection, sources.schema_id, &key, None, NumberUse::Invoice).await? {
            block(checked, crate::i18n::text("server-correction-number"));
            return Ok(Evidence::default());
        }
        return Ok(Evidence {
            number_key: Some(key),
            issue_date: Some(original.issue_date),
            correction: None,
        });
    }
    let reference = match correction::read_reference(document) {
        Ok(reference) => reference,
        Err(error) => {
            block(checked, error.message());
            return Ok(Evidence::default());
        }
    };
    let key = number_key(&reference.supplier_id, &reference.customer_id, &reference.original_number)?;
    let own_key = number_key(&reference.supplier_id, &reference.customer_id, &reference.number)?;
    let kind = if issued { NumberUse::IssuedCorrection } else { NumberUse::NewCorrection };
    if storage::number_conflicts(connection, sources.schema_id, &own_key, Some(&key), kind).await? {
        block(checked, crate::i18n::text("server-correction-number"));
        return Ok(Evidence::default());
    }
    let Some(xml) = storage::original_invoice(connection, &sources, &key, reference.original_issue_date).await? else {
        block(checked, crate::i18n::text("server-correction-original"));
        return Ok(Evidence::default());
    };
    let correction = match correction::compare(&xml, content) {
        Ok(value) => value,
        Err(error) => {
            block(checked, error.message());
            return Ok(Evidence::default());
        }
    };
    Ok(Evidence {
        number_key: Some(own_key),
        issue_date: Some(reference.issue_date),
        correction: Some(correction),
    })
}

pub(super) async fn check_content(
    channel: &Channel,
    format: &Format,
    content: &str,
    today: Date,
) -> Result<(Checked, xml::XmlElement), Status> {
    let document = xml::parse(content)?;
    let mut checked = format.check(&document, today);
    if let Some(issues) = incoming_invoice::validate_outgoing(&document, channel.protocol) {
        checked.issues.extend(issues);
        match official::validate(content).await {
            Ok(report) => checked.official = Some(report),
            // A missing validator blocks issue and delivery. Keep previously
            // issued XML and its original report available for inspection.
            Err(error) => checked.issues.push(Issue {
                severity: Severity::Error,
                path: channel.name.clone(),
                message: error.message().to_string(),
            }),
        }
    }
    Ok((checked, document))
}

pub(super) async fn validate(
    channel: &Channel,
    format: &Format,
    content: &str,
    today: Date,
) -> Result<(Checked, xml::XmlElement), Status> {
    let (mut checked, document) = check_content(channel, format, content, today).await?;
    if channel.protocol == Protocol::SapiSk && checked.can_send() {
        let routing =
            sapi::Metadata::for_sender(&document, jiff::Timestamp::now(), &channel.participant_id);
        if let Err(message) = routing {
            checked.issues.push(Issue {
                severity: Severity::Error,
                path: channel.name.clone(),
                message,
            });
        }
    }
    Ok((checked, document))
}

pub(super) struct Preview {
    pub invoice: FrozenInvoiceXml,
    pub checked: Checked,
    pub evidence: Evidence,
    pub review_sha256: String,
}

/// Render from the visual document's data, including its captured links.
/// A changed destination or validation contract also requires another review.
pub(super) async fn preview(
    tx: &mut Transaction<'_, Postgres>,
    draft: &DocumentDataSnapshotRow,
    channel: &Channel,
    format: &Format,
    today: Date,
) -> Result<Preview, Status> {
    let xml = documents::render_invoice_xml(tx, draft, &channel.mapping)
        .await
        .map_err(documents::status)?;
    let (mut checked, document) = validate(channel, format, &xml, today).await?;
    let root = draft.source_records.first().ok_or_else(|| crate::error::internal("missing invoice source"))?;
    let tables = draft.source_records.iter().map(|source| source.table_def_id).collect::<Vec<_>>();
    let evidence = evidence(tx, Sources {
        schema_id: draft.schema_id, table_id: root.table_def_id, record_id: root.record_id, tables: &tables,
    }, &document, &xml, &mut checked, None).await?;
    let xml_sha256 = sha256_hex(xml.as_bytes());
    let (validation, validation_sha256) = checked.official.as_ref()
        .map(|report| report.seal(&xml_sha256)).transpose()?.unzip();
    let (correction, correction_sha256) = evidence.correction.as_ref()
        .map(|value| seal_correction(&xml_sha256, value)).transpose()?.unzip();
    let invoice = FrozenInvoiceXml {
        channel_id: channel.id,
        channel: channel.name.clone(),
        xml_sha256,
        routing_sha256: routing_sha256(channel)?,
        xml,
        validation,
        validation_sha256,
        number_key: evidence.number_key.clone(),
        issue_date: evidence.issue_date.map(|date| date.to_sqlx()),
        corrects_xml_sha256: evidence.original_sha256().map(str::to_owned),
        correction,
        correction_sha256,
    };
    let review = serde_json::to_vec(&(
        draft.schema_id,
        draft.document_run_id,
        draft.version_number,
        draft.template_version_id,
        &draft.data_sha256,
        &invoice.xml_sha256,
        &invoice.routing_sha256,
        format.to_proto(),
        &invoice.validation_sha256,
        &invoice.correction_sha256,
    ))
    .map_err(crate::error::internal)?;
    let review_sha256 = if checked.can_send() {
        sha256_hex(&review)
    } else {
        String::new()
    };
    Ok(Preview {
        invoice,
        checked,
        evidence,
        review_sha256,
    })
}

/// Called in the same transaction that verifies and freezes the document.
pub(crate) async fn reviewed_invoice_xml(
    tx: &mut Transaction<'_, Postgres>,
    draft: &DocumentDataSnapshotRow,
    review: &InvoiceXmlReview,
) -> Result<FrozenInvoiceXml, Status> {
    let schema = service::require_enabled(tx, &draft.profile_name).await?;
    storage::lock_channel(tx, schema, &review.channel).await?;
    let channel = storage::load_channel(tx, schema, &review.channel).await?;
    let (_, format) = storage::load_format(tx, &channel.format).await?;
    // The local date affects deadline warnings only.
    let result = preview(tx, draft, &channel, &format, jiff::Zoned::now().date()).await?;
    if review.review_sha256.is_empty() || result.review_sha256 != review.review_sha256 {
        return Err(crate::i18n::status(
            tonic::Code::Aborted,
            "server-eaf7a715ee6a",
        ));
    }
    Ok(result.invoice)
}

#[test]
fn issued_correction_evidence_is_bound_to_both_documents_and_the_reviewed_changes() {
    let value = correction::Correction {
        original_number: "INV-1".into(),
        original_issue_date: "2027-01-05".into(),
        original_xml_sha256: sha256_hex(b"original"),
        changes: vec![correction::Change {
            path: "cbc:BuyerReference".into(),
            before: "PO-77".into(),
            after: "PO-78".into(),
            payment_sensitive: false,
        }],
    };
    let xml_sha256 = sha256_hex(b"correction");
    let (bytes, digest) = seal_correction(&xml_sha256, &value).unwrap();
    let invoice = FrozenInvoiceXml {
        channel_id: 1,
        channel: "invoice".into(),
        routing_sha256: String::new(),
        xml: "correction".into(),
        xml_sha256,
        validation: None,
        validation_sha256: None,
        number_key: None,
        issue_date: None,
        corrects_xml_sha256: Some(value.original_xml_sha256.clone()),
        correction: Some(bytes),
        correction_sha256: Some(digest),
    };
    assert_eq!(invoice.saved_correction().unwrap(), Some(value));
    let mut changed = invoice.clone();
    changed.correction.as_mut().unwrap().push(b' ');
    assert!(changed.saved_correction().is_err());
    let mut changed = invoice.clone();
    changed.corrects_xml_sha256 = Some(sha256_hex(b"unrelated"));
    assert!(changed.saved_correction().is_err());
    let mut changed = invoice;
    changed.xml_sha256 = sha256_hex(b"replacement");
    assert!(changed.saved_correction().is_err());
}

#[test]
fn an_issued_route_allows_credentials_to_rotate_but_pins_the_destination() {
    let mut channel = Channel {
        id: 1,
        name: "invoice".into(),
        format: "BIS".into(),
        mapping: "UBL".into(),
        table_id: 17,
        endpoint: "https://sender.invalid".into(),
        headers: Default::default(),
        protocol: Protocol::SapiSk,
        credentials: Default::default(),
        participant_id: "0245:1234567890".into(),
        inbound: None,
    };
    let invoice = FrozenInvoiceXml {
        channel_id: channel.id,
        channel: channel.name.clone(),
        routing_sha256: routing_sha256(&channel).unwrap(),
        xml: "<Invoice/>".into(),
        xml_sha256: sha256_hex(b"<Invoice/>"),
        validation: None,
        validation_sha256: None,
        number_key: None,
        issue_date: None,
        corrects_xml_sha256: None,
        correction: None,
        correction_sha256: None,
    };
    channel
        .credentials
        .insert("client_secret".into(), "rotated".into());
    assert!(invoice.routed_to(&channel).unwrap());
    let recreated = Channel {
        id: 2,
        ..channel.clone()
    };
    assert!(!invoice.routed_to(&recreated).unwrap());
    let changed = Channel {
        participant_id: "0245:9876543210".into(),
        ..channel.clone()
    };
    assert!(!invoice.routed_to(&changed).unwrap());
    channel.endpoint = "https://another.invalid".into();
    assert!(!invoice.routed_to(&channel).unwrap());
}

#[tokio::test]
async fn official_unit_code_errors_block_a_locally_balanced_http_invoice() {
    use common::proto::kompress::einvoicing as api;
    use super::received::INVOICE;
    use super::tests::database::EXPECTED;

    let channel = Channel {
        id: 1,
        name: "invoice".into(),
        format: "BIS".into(),
        mapping: "UBL".into(),
        table_id: 17,
        endpoint: "https://sender.invalid".into(),
        headers: Default::default(),
        protocol: Protocol::HttpPost,
        credentials: Default::default(),
        participant_id: String::new(),
        inbound: None,
    };
    let format = Format::from_proto(&api::Format {
        name: "BIS".into(),
        root_element: "Invoice".into(),
        namespaces: vec![api::Namespace { prefix: String::new(), uri: INVOICE.into() }],
        ..Default::default()
    }).unwrap();
    let xml = EXPECTED.replace(r#"unitCode="HUR""#, r#"unitCode="INVALID""#);
    let (checked, _) = validate(&channel, &format, &xml, jiff::civil::date(2027, 1, 10)).await.unwrap();
    assert!(checked.issues.is_empty(), "{:?}", checked.issues);
    assert!(!checked.can_send());
    let report = checked.official.unwrap().to_proto();
    assert!(report.issues.iter().any(|issue| issue.rule_id == "BR-CL-23"
        && issue.layer() == api::OfficialLayer::En16931
        && issue.severity() == api::Severity::Error));
}
