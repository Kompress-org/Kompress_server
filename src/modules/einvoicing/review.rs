use jiff::civil::Date;
use tonic::Status;

use super::format::{Checked, Format, Issue, Severity};
use super::prepared;
use super::storage::Channel;
use super::postman::routing;
use super::received::CAC;
use super::ubl::Node;
use crate::modules::xml;

pub(super) fn validate(
    channel: &Channel,
    format: &Format,
    content: &str,
    today: Date,
    books: &prepared::AddressBooks,
) -> Result<(xml::XmlElement, Checked), Status> {
    let document = xml::parse(content)?;
    let mut checked = format.check(&document, today);
    checked.requires_provider = true;
    if let Some(limit) = channel.protocol.postman().capabilities().document_limits {
        let lines = document.children.iter().filter(|child| {
            child.name.namespace.as_deref() == Some(CAC)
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
    checked.issues.extend(missing_addresses(&document, books));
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

/// Says whose electronic address is missing and where it is filled in. The
/// path stays with it for whoever needs the technical detail.
fn missing_addresses(document: &xml::XmlElement, books: &prepared::AddressBooks) -> Vec<Issue> {
    let root = Node(document);
    let customer = prepared::recipient(root);
    ["AccountingSupplierParty", "AccountingCustomerParty"].into_iter().filter_map(|party| {
        routing::participant(document, party).err()?;
        let address = root.one(CAC, party).and_then(|party| party.one(CAC, "Party"))
            .and_then(|party| party.value("EndpointID")).is_ok();
        let name = prepared::name(root, party);
        let key = match (party == customer, address) {
            (true, _) if name.is_empty() => "server-invoice-customer-missing",
            (true, false) => "server-invoice-customer-address",
            (true, true) => "server-invoice-customer-scheme",
            (false, false) => "server-invoice-own-address",
            (false, true) => "server-invoice-own-scheme",
        };
        let field = if address { "/@schemeID" } else { "" };
        Some(Issue {
            severity: Severity::Error,
            path: format!("cac:{party}/cac:Party/cbc:EndpointID{field}"),
            message: crate::i18n::text_args(key, &[
                ("name", name.to_string()),
                ("table", books.get(party).cloned().unwrap_or_else(|| crate::i18n::text("server-invoice-address-book"))),
            ]),
        })
    }).collect()
}

#[test]
fn a_missing_address_names_the_party_and_the_place_to_fill_it_in() {
    let party = |role: &str, name: &str, endpoint: &str| format!(
        r#"<cac:{role}><cac:Party>{endpoint}<cac:PartyLegalEntity>
           <cbc:RegistrationName>{name}</cbc:RegistrationName></cac:PartyLegalEntity></cac:Party></cac:{role}>"#
    );
    let issues = |seller: &str, buyer: &str, name: &str| {
        let xml = format!(
            r#"<Invoice xmlns:cac="{CAC}" xmlns:cbc="{}">{}{}</Invoice>"#, super::received::CBC,
            party("AccountingSupplierParty", "Our firm", seller), party("AccountingCustomerParty", name, buyer),
        );
        let books = prepared::AddressBooks::from([
            ("AccountingSupplierParty", "einvoice_adresar".into()),
            ("AccountingCustomerParty", "adresar".into()),
        ]);
        missing_addresses(&xml::parse(&xml).unwrap(), &books)
    };
    let address = r#"<cbc:EndpointID schemeID="0245">2020123456</cbc:EndpointID>"#;
    assert!(issues(address, address, "Customer").is_empty());

    let ours = issues("", address, "Customer");
    assert_eq!(ours.len(), 1);
    assert_eq!(ours[0].path, "cac:AccountingSupplierParty/cac:Party/cbc:EndpointID");
    assert!(ours[0].message.starts_with("Your company"), "{}", ours[0].message);
    assert!(ours[0].message.contains("DIČ") && ours[0].message.contains("einvoice_adresar"));

    let theirs = issues(address, "<cbc:EndpointID>CZ12345678</cbc:EndpointID>", "Pražské stoly");
    assert_eq!(theirs.len(), 1);
    assert_eq!(theirs[0].path, "cac:AccountingCustomerParty/cac:Party/cbc:EndpointID/@schemeID");
    assert!(theirs[0].message.contains("Pražské stoly") && !theirs[0].message.contains("cac:"));
    assert!(theirs[0].message.contains("adresar") && !theirs[0].message.contains("einvoice_adresar"));

    assert_eq!(issues("", "", "").len(), 2);
}
