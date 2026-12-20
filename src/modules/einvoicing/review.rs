//! One reviewed XML representation of a document revision.

use common::proto::kompress::document_data::InvoiceXmlReview;
use jiff::civil::Date;
use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::format::{Checked, Format, Issue, Severity};
use super::protocol::Protocol;
use super::storage::{self, Channel};
use super::{incoming_invoice, official, sapi, service};
use crate::digest::sha256_hex;
use crate::documents::{self, DocumentDataSnapshotRow};
use crate::modules::xml;

#[derive(Clone, Debug)]
pub(crate) struct FrozenInvoiceXml {
    pub channel_id: i64,
    pub channel: String,
    pub xml: String,
    pub xml_sha256: String,
    pub routing_sha256: String,
    pub validation: Option<Vec<u8>>,
    pub validation_sha256: Option<String>,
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
) -> Result<Checked, Status> {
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
    Ok(checked)
}

pub(super) struct Preview {
    pub invoice: FrozenInvoiceXml,
    pub checked: Checked,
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
    let checked = validate(channel, format, &xml, today).await?;
    let xml_sha256 = sha256_hex(xml.as_bytes());
    let (validation, validation_sha256) = checked.official.as_ref()
        .map(|report| report.seal(&xml_sha256)).transpose()?.unzip();
    let invoice = FrozenInvoiceXml {
        channel_id: channel.id,
        channel: channel.name.clone(),
        xml_sha256,
        routing_sha256: routing_sha256(channel)?,
        xml,
        validation,
        validation_sha256,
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
    let checked = validate(&channel, &format, &xml, jiff::civil::date(2027, 1, 10)).await.unwrap();
    assert!(checked.issues.is_empty(), "{:?}", checked.issues);
    assert!(!checked.can_send());
    let report = checked.official.unwrap().to_proto();
    assert!(report.issues.iter().any(|issue| issue.rule_id == "BR-CL-23"
        && issue.layer() == api::OfficialLayer::En16931
        && issue.severity() == api::Severity::Error));
}
