//! One reviewed XML representation of a document revision.

use common::proto::kompress::document_data::InvoiceXmlReview;
use jiff::civil::Date;
use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::format::{Checked, Format, Issue, Severity};
use super::protocol::Protocol;
use super::storage::{self, Channel};
use super::{LocalValidators, incoming_invoice, sapi, service};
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

pub(super) fn check_content(
    channel: &Channel,
    format: &Format,
    content: &str,
    today: Date,
) -> Result<(Checked, xml::XmlElement), Status> {
    let document = xml::parse(content)?;
    let mut checked = format.check(&document, today);
    if let Some(issues) = incoming_invoice::validate_outgoing(&document, channel.protocol) {
        checked.issues.extend(issues);
        checked.requires_provider = true;
    }
    Ok((checked, document))
}

pub(super) fn validate(
    channel: &Channel,
    format: &Format,
    content: &str,
    today: Date,
) -> Result<Checked, Status> {
    let (mut checked, document) = check_content(channel, format, content, today)?;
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
    let checked = validate(channel, format, &xml, today)?;
    let invoice = FrozenInvoiceXml {
        channel_id: channel.id,
        channel: channel.name.clone(),
        xml_sha256: sha256_hex(xml.as_bytes()),
        routing_sha256: routing_sha256(channel)?,
        xml,
        validation: None,
        validation_sha256: None,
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
    validators: LocalValidators,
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
    // Advisory diagnostics can change between review and issue. Keep only the
    // issue-time evidence and leave it out of the XML and routing identity.
    let mut invoice = result.invoice;
    if result.checked.requires_provider
        && let Some(report) = validators.validate(&invoice.xml).await
        && let Some((bytes, digest)) = report.seal(&invoice.xml_sha256)
    {
        invoice.validation = Some(bytes);
        invoice.validation_sha256 = Some(digest);
    }
    Ok(invoice)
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

#[test]
fn balanced_peppol_xml_requires_a_provider_regardless_of_local_diagnostics() {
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
    let checked = validate(&channel, &format, &xml, jiff::civil::date(2027, 1, 10)).unwrap();
    assert!(checked.issues.is_empty(), "{:?}", checked.issues);
    assert!(checked.can_send());
    assert!(checked.requires_provider);

    let invalid = xml.replace(">12.00</cbc:PriceAmount>", ">15.00</cbc:PriceAmount>");
    let checked = validate(&channel, &format, &invalid, jiff::civil::date(2027, 1, 10)).unwrap();
    assert!(checked.requires_provider);
    assert!(!checked.can_send());
    assert!(checked.issues.iter().any(|issue| issue.severity == Severity::Error));
}
