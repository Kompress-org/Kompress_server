use jiff::civil::Date;
use tonic::Status;

use super::format::{Checked, Format, Issue, Severity};
use super::storage::Channel;
use super::postman::routing;
use crate::modules::xml;

pub(super) fn validate(
    channel: &Channel,
    format: &Format,
    content: &str,
    today: Date,
) -> Result<(xml::XmlElement, Checked), Status> {
    let document = xml::parse(content)?;
    let mut checked = format.check(&document, today);
    checked.requires_provider = true;
    if let Some(limit) = channel.protocol.postman().capabilities().document_limits {
        let lines = document.children.iter().filter(|child| {
            child.name.namespace.as_deref() == Some(super::received::CAC)
                && matches!(child.name.local.as_str(), "InvoiceLine" | "CreditNoteLine")
        }).count();
        if content.len() > limit.bytes || lines > limit.lines {
            checked.issues.push(Issue {
                severity: Severity::Error,
                path: channel.name.clone(),
                message: crate::i18n::text_args("server-postman-document-limit", &[
                    ("bytes", content.len().to_string()), ("lines", lines.to_string()),
                    ("mb", (limit.bytes / 1_000_000).to_string()), ("max", limit.lines.to_string()),
                ]),
            });
        }
    }
    if checked.can_send() {
        let routing =
            routing::Metadata::for_sender(&document, jiff::Timestamp::now(), &channel.participant_id);
        if let Err(message) = routing {
            checked.issues.push(Issue {
                severity: Severity::Error,
                path: channel.name.clone(),
                message,
            });
        }
    }
    Ok((document, checked))
}
