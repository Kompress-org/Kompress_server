//! Extract UBL routing and translate provider validation into server issues.

use digital_postman::{Failure, FailureKind, Provider};

use super::super::format::{Issue, Place, Severity};
use crate::modules::xml::XmlElement;

const CBC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2";
const CAC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2";

pub(crate) struct Metadata(digital_postman::Metadata);

impl std::ops::Deref for Metadata {
    type Target = digital_postman::Metadata;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

fn child<'a>(element: &'a XmlElement, namespace: &str, local: &str) -> Option<&'a XmlElement> {
    let mut matched = element.children.iter().filter(|child| {
        child.name.namespace.as_deref() == Some(namespace) && child.name.local == local
    });
    let first = matched.next()?;
    matched.next().is_none().then_some(first)
}

fn missing(path: &str) -> Issue {
    Issue {
        path: path.into(), severity: Severity::Error,
        message: crate::i18n::text("server-invoice-routing"),
    }
}

fn text(element: Option<&XmlElement>, path: &str) -> Result<String, Issue> {
    element
        .filter(|element| !element.has_element_children())
        .map(|element| element.text.trim().to_string())
        .filter(|text| !text.is_empty())
        .ok_or_else(|| missing(path))
}

pub(in crate::modules::einvoicing) fn document_number(document: &XmlElement) -> Result<String, Issue> {
    text(child(document, CBC, "ID"), "cbc:ID").map_err(|mut issue| {
        issue.message = crate::i18n::text("server-invoice-number");
        issue
    })
}

/// `scheme:value` of a party's electronic address.
pub(in crate::modules::einvoicing) fn participant(
    document: &XmlElement,
    party: &str,
) -> Result<String, Issue> {
    let path = format!("cac:{party}/cac:Party/cbc:EndpointID");
    let endpoint = child(document, CAC, party)
        .and_then(|party| child(party, CAC, "Party"))
        .and_then(|party| child(party, CBC, "EndpointID"));
    let value = text(endpoint, &path)?;
    if value.contains(char::is_whitespace) {
        return Err(missing(&path));
    }
    let scheme = endpoint
        .and_then(|endpoint| {
            endpoint
                .attributes
                .iter()
                .find(|(name, _)| name.namespace.is_none() && name.local == "schemeID")
        })
        .map(|(_, scheme)| scheme.trim())
        .filter(|scheme| !scheme.is_empty() && !scheme.contains(':') && !scheme.contains(char::is_whitespace))
        .ok_or_else(|| missing(&format!("{path}/@schemeID")))?;
    Ok(format!("{scheme}:{value}"))
}

impl Metadata {
    pub(in crate::modules::einvoicing) fn for_sender(
        document: &XmlElement,
        created: jiff::Timestamp,
        participant_id: &str,
    ) -> Result<Self, String> {
        Self::review(document, created, participant_id).map_err(|issue| issue.message)
    }

    pub(in crate::modules::einvoicing) fn review(
        document: &XmlElement,
        created: jiff::Timestamp,
        participant_id: &str,
    ) -> Result<Self, Issue> {
        let metadata = Self::of(document, created)?;
        if !participant_id.is_empty()
            && !metadata
                .sender_participant_id
                .eq_ignore_ascii_case(participant_id)
        {
            return Err(Issue {
                severity: Severity::Error,
                path: "cac:AccountingSupplierParty/cac:Party/cbc:EndpointID".into(),
                message: crate::i18n::text_args("server-invoice-sender", &[
                    ("sender", metadata.sender_participant_id.clone()), ("participant", participant_id.into()),
                ]),
            });
        }
        Ok(metadata)
    }

    /// Reads the routing out of a Peppol UBL invoice or credit note.
    pub(crate) fn of(document: &XmlElement, created: jiff::Timestamp) -> Result<Self, Issue> {
        let namespace = document
            .name
            .namespace
            .as_deref()
            .ok_or_else(|| missing(""))?;
        let customization = text(
            child(document, CBC, "CustomizationID"),
            "cbc:CustomizationID",
        )?;
        let version = child(document, CBC, "UBLVersionID")
            .map(|version| version.text.trim())
            .filter(|version| !version.is_empty())
            .unwrap_or("2.1");
        Ok(Self(digital_postman::Metadata {
            document_id: document_number(document)?,
            document_type_id: format!(
                "{namespace}::{}##{customization}::{version}",
                document.name.local
            ),
            process_id: text(child(document, CBC, "ProfileID"), "cbc:ProfileID")?,
            sender_participant_id: participant(document, "AccountingSupplierParty")?,
            receiver_participant_id: participant(document, "AccountingCustomerParty")?,
            creation_date_time: created,
        }))
    }
}

pub(in crate::modules::einvoicing) struct ValidationResult {
    pub(in crate::modules::einvoicing) accepted: bool,
    pub(in crate::modules::einvoicing) issues: Vec<Issue>,
    pub(in crate::modules::einvoicing) omitted: u32,
}

pub(in crate::modules::einvoicing) async fn validate(
    provider: &Provider<'_>,
    participant: &str,
    xml: &str,
) -> Result<ValidationResult, tonic::Status> {
    let report = provider
        .validate(participant, xml)
        .await
        .map_err(|failure| {
            let key = match failure.kind {
                FailureKind::InvalidReport => "server-invoice-provider-invalid-report",
                FailureKind::Http | FailureKind::AccountMismatch => return super::provider_failed(failure),
                _ => "server-invoice-provider-unavailable",
            };
            crate::i18n::status(tonic::Code::FailedPrecondition, key)
        })?;
    let issues = report
        .issues
        .into_iter()
        .map(|issue| Issue {
            severity: match issue.severity {
                digital_postman::Severity::Error => Severity::Error,
                digital_postman::Severity::Warning => Severity::Warning,
            },
            path: Place::Validator(issue.path),
            message: if issue.synthetic {
                crate::i18n::text("server-invoice-provider-rejected")
            } else {
                crate::i18n::text_args("server-invoice-provider-message", &[("message", issue.message)])
            },
        })
        .collect();
    Ok(ValidationResult {
        accepted: report.accepted,
        issues,
        omitted: report.omitted,
    })
}

pub(in crate::modules::einvoicing) fn receive_error(failure: Failure) -> String {
    match failure.kind {
        FailureKind::TooLarge => crate::i18n::text("server-receipt-too-large"),
        FailureKind::InvalidEnvelope => crate::i18n::text("server-receipt-envelope"),
        FailureKind::Checksum => crate::i18n::text("server-receipt-checksum"),
        _ => failure.message,
    }
}
