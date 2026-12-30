//! Extract UBL routing and translate provider validation into server issues.

use digital_postman::{Failure, FailureKind};

#[cfg(test)]
use super::super::format::{Issue, Severity};
use super::super::presets::{DocumentType, SELF_BILLING, SELF_BILLING_PROCESS};
use super::super::received::{CAC, CBC};
use super::super::ubl::Node;
use crate::modules::xml::XmlElement;

pub(crate) struct Metadata(digital_postman::Metadata);

impl std::ops::Deref for Metadata {
    type Target = digital_postman::Metadata;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

fn child<'a>(element: &'a XmlElement, namespace: &str, local: &str) -> Option<&'a XmlElement> {
    element.children.iter().find(|child| {
        child.name.namespace.as_deref() == Some(namespace) && child.name.local == local
    })
}

fn text(element: Option<&XmlElement>, path: &str) -> Result<String, String> {
    element
        .map(|element| element.text.trim().to_string())
        .filter(|text| !text.is_empty())
        .ok_or_else(|| crate::i18n::text_args("server-postman-route-missing", &[("field", path.to_string())]))
}

/// `scheme:value` of a party's electronic address.
pub(in crate::modules::einvoicing) fn participant(
    document: &XmlElement,
    party: &'static str,
) -> Result<String, String> {
    let path = format!("cac:{party}/cac:Party/cbc:EndpointID");
    let endpoint = Node(document).one(CAC, party)
        .and_then(|party| party.one(CAC, "Party"))
        .and_then(|party| party.one(CBC, "EndpointID"))
        .map_err(|_| crate::i18n::text_args("server-postman-route-single", &[("field", path.clone())]))?;
    let value = endpoint.text().map_err(|_| crate::i18n::text_args("server-postman-route-missing", &[("field", path.to_string())]))?;
    let scheme = endpoint.0.attributes.iter()
        .find(|(name, _)| name.namespace.is_none() && name.local == "schemeID")
        .map(|(_, scheme)| scheme.trim())
        .filter(|scheme| !scheme.is_empty())
        .ok_or_else(|| crate::i18n::text_args("server-postman-route-missing", &[("field", format!("{path}/@schemeID"))]))?;
    Ok(format!("{scheme}:{value}"))
}

/// Resolve the same sender and recipient for submission, transfer evidence
/// and inbox checks. The legal supplier and customer stay in their UBL roles.
pub(super) fn participants(document: &XmlElement) -> Result<(String, String), String> {
    let root = Node(document);
    let seller = participant(document, "AccountingSupplierParty")?;
    let buyer = participant(document, "AccountingCustomerParty")?;
    if root.children(CBC, "CustomizationID").any(|id| super::super::presets::customization(&id.0.text, SELF_BILLING))
        || root.children(CBC, "ProfileID").any(|id| id.0.text.trim() == SELF_BILLING_PROCESS)
    {
        if root.value("ProfileID").ok() != Some(SELF_BILLING_PROCESS)
            || !matches!(DocumentType::of(document), Some(DocumentType::SelfBilledInvoice
                | DocumentType::SelfBilledDebitNote | DocumentType::SelfBilledCreditNote))
        {
            return Err(crate::i18n::text("server-postman-route-billing"));
        }
        Ok((buyer, seller))
    } else {
        Ok((seller, buyer))
    }
}

impl Metadata {
    pub(in crate::modules::einvoicing) fn for_sender(
        document: &XmlElement,
        created: jiff::Timestamp,
        participant_id: &str,
    ) -> Result<Self, String> {
        let metadata = Self::of(document, created)?;
        if !participant_id.is_empty()
            && !metadata
                .sender_participant_id
                .eq_ignore_ascii_case(participant_id)
        {
            return Err(crate::i18n::text_args("server-postman-route-sender", &[
                ("sender", metadata.sender_participant_id.clone()), ("account", participant_id.to_string()),
            ]));
        }
        Ok(metadata)
    }

    /// Reads the routing out of a Peppol UBL invoice or credit note.
    pub(crate) fn of(document: &XmlElement, created: jiff::Timestamp) -> Result<Self, String> {
        let namespace = document
            .name
            .namespace
            .as_deref()
            .ok_or_else(|| crate::i18n::text("server-postman-route-namespace"))?;
        let customization = text(
            child(document, CBC, "CustomizationID"),
            "cbc:CustomizationID",
        )?;
        let version = child(document, CBC, "UBLVersionID")
            .map(|version| version.text.trim())
            .filter(|version| !version.is_empty())
            .unwrap_or("2.1");
        let (sender_participant_id, receiver_participant_id) = participants(document)?;
        Ok(Self(digital_postman::Metadata {
            document_id: text(child(document, CBC, "ID"), "cbc:ID")?,
            document_type_id: format!(
                "{namespace}::{}##{customization}::{version}",
                document.name.local
            ),
            process_id: text(child(document, CBC, "ProfileID"), "cbc:ProfileID")?,
            sender_participant_id,
            receiver_participant_id,
            creation_date_time: created,
        }))
    }
}

#[cfg(test)]
pub(in crate::modules::einvoicing) struct ValidationResult {
    pub(in crate::modules::einvoicing) accepted: bool,
    pub(in crate::modules::einvoicing) issues: Vec<Issue>,
    pub(in crate::modules::einvoicing) omitted: u32,
}

#[cfg(test)]
pub(in crate::modules::einvoicing) async fn validate(
    provider: &digital_postman::Provider<'_>,
    participant: &str,
    xml: &str,
) -> Result<ValidationResult, tonic::Status> {
    use super::problem::Problem;

    let report = provider
        .validate(participant, xml)
        .await
        .map_err(|failure| {
            if provider.capabilities().credit && let Some(problem) = Problem::of(&failure) {
                return problem.into();
            }
            if failure.retry_after_seconds.is_some() {
                return super::super::provider_status(failure);
            }
            let key = match failure.kind {
                FailureKind::InvalidReport => "server-invoice-provider-invalid-report",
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
            path: issue.path,
            message: if issue.synthetic {
                crate::i18n::text("server-invoice-provider-rejected")
            } else {
                issue.message
            },
        })
        .collect();
    Ok(ValidationResult {
        accepted: report.accepted,
        issues,
        omitted: report.omitted,
    })
}

pub(in crate::modules::einvoicing) fn receive_error(provider: digital_postman::Kind, failure: Failure) -> String {
    match failure.kind {
        FailureKind::TooLarge => crate::i18n::text("server-receipt-too-large"),
        FailureKind::InvalidEnvelope => crate::i18n::text("server-receipt-envelope"),
        FailureKind::Checksum => crate::i18n::text("server-receipt-checksum"),
        FailureKind::Http | FailureKind::Unavailable | FailureKind::Paused if provider.capabilities().durable_cursor => {
            super::super::provider_failed(failure).message().into()
        }
        _ => failure.message,
    }
}
