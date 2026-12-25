use jiff::civil::Date;
use tonic::Status;

use super::format::{Checked, Format, Issue, Severity};
use super::storage::Channel;
use super::postman::routing;
use crate::modules::xml;

pub(super) mod adjustments;
mod supporting_documents;

pub(super) fn validate(
    channel: &Channel,
    format: &Format,
    content: &str,
    today: Date,
) -> Result<(xml::XmlElement, Checked), Status> {
    let document = xml::parse(content)?;
    let mut checked = format.check(&document, today);
    supporting_documents::check(&document, &mut checked.issues);
    checked.requires_provider = true;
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
