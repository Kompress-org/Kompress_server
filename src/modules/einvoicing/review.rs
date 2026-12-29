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
        let book = books.get(party);
        let message = if let Some(book) = book && !book.tax_id_overridable && (party != customer || !name.is_empty()) {
            // The directory owns DIČ. The current draft has its own editable copies.
            crate::i18n::text_args("server-invoice-draft-address", &[
                ("name", if name.is_empty() { crate::i18n::text("server-invoice-own-company") } else { name.into() }),
                ("address", book.draft_address.clone()), ("scheme", book.draft_scheme.clone()),
                ("table", book.name.clone()),
            ])
        } else {
            let key = match (party == customer, address) {
                (true, _) if name.is_empty() => "server-invoice-customer-missing",
                (true, false) => "server-invoice-customer-address",
                (true, true) => "server-invoice-customer-scheme",
                (false, false) => "server-invoice-own-address",
                (false, true) => "server-invoice-own-scheme",
            };
            crate::i18n::text_args(key, &[
                ("name", name.to_string()),
                ("table", book.map(|b| b.name.clone()).unwrap_or_else(|| crate::i18n::text("server-invoice-address-book"))),
            ])
        };
        let field = if address { "/@schemeID" } else { "" };
        Some(Issue {
            severity: Severity::Error,
            path: format!("cac:{party}/cac:Party/cbc:EndpointID{field}"),
            message,
        })
    }).collect()
}

#[test]
fn a_missing_address_names_the_party_and_the_place_to_fill_it_in() {
    let party = |role: &str, name: &str, endpoint: &str| format!(
        r#"<cac:{role}><cac:Party>{endpoint}<cac:PartyLegalEntity>
           <cbc:RegistrationName>{name}</cbc:RegistrationName></cac:PartyLegalEntity></cac:Party></cac:{role}>"#
    );
    let issues = |seller: &str, buyer: &str, name: &str, standalone: bool| {
        let xml = format!(
            r#"<Invoice xmlns:cac="{CAC}" xmlns:cbc="{}">{}{}</Invoice>"#, super::received::CBC,
            party("AccountingSupplierParty", "Our firm", seller), party("AccountingCustomerParty", name, buyer),
        );
        let book = |party: &str| prepared::AddressBook {
            name: if standalone { "einvoice_adresar" } else { "adresar" }.into(),
            tax_id_overridable: standalone,
            draft_address: format!("{party} electronic address"),
            draft_scheme: format!("{party} electronic address scheme"),
        };
        let books = prepared::AddressBooks::from([
            ("AccountingSupplierParty", book("Seller")),
            ("AccountingCustomerParty", book("Buyer")),
        ]);
        missing_addresses(&xml::parse(&xml).unwrap(), &books)
    };
    let address = r#"<cbc:EndpointID schemeID="0245">2020123456</cbc:EndpointID>"#;
    assert!(issues(address, address, "Customer", false).is_empty());

    let ours = issues("", address, "Customer", true);
    assert_eq!(ours.len(), 1);
    assert_eq!(ours[0].path, "cac:AccountingSupplierParty/cac:Party/cbc:EndpointID");
    assert!(ours[0].message.starts_with("Your company"), "{}", ours[0].message);
    assert!(ours[0].message.contains("DIČ") && ours[0].message.contains("einvoice_adresar"));

    let theirs = issues(address, "<cbc:EndpointID>CZ12345678</cbc:EndpointID>", "Pražské stoly", false);
    assert_eq!(theirs.len(), 1);
    assert_eq!(theirs[0].path, "cac:AccountingCustomerParty/cac:Party/cbc:EndpointID/@schemeID");
    assert!(theirs[0].message.contains("Pražské stoly") && !theirs[0].message.contains("cac:"));
    assert!(theirs[0].message.contains("adresar") && !theirs[0].message.contains("einvoice_adresar"));
    assert!(theirs[0].message.contains("Buyer electronic address scheme"));

    let both = issues("", "", "Customer", false);
    assert_eq!(both.len(), 2);
    for (issue, party) in both.iter().zip(["Seller", "Buyer"]) {
        assert!(issue.message.contains(&format!("{party} electronic address scheme")));
        assert!(issue.message.contains("0245") && issue.message.contains("DIČ"));
        assert!(!issue.message.contains("DIČ in adresar"));
    }
    let missing = issues(address, "", "", false);
    assert!(missing[0].message.contains("Choose one from adresar"));
}
