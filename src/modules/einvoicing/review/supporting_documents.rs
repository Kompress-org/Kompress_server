//! Do not transmit broken file references or unmasked card numbers to a
//! validator. The received document and its original bytes are unaffected.
use std::collections::BTreeSet;

use data_encoding::BASE64;

use crate::modules::einvoicing::{
    format::{Issue, Severity},
    presets::DocumentType,
    received::{CAC, CBC},
    ubl::Node,
};
use crate::modules::xml::XmlElement;

// Peppol BIS Billing, MimeCode.
const MEDIA: &[&str] = &[
    "application/pdf",
    "application/vnd.oasis.opendocument.spreadsheet",
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    "image/jpeg",
    "image/png",
    "text/csv",
];

fn attribute<'a>(file: Node<'a>, name: &str) -> Option<&'a str> {
    file.0
        .attributes
        .iter()
        .find(|(key, _)| key.namespace.is_none() && key.local == name)
        .map(|(_, value)| value.as_str())
}

fn embedded(file: Node<'_>, names: &mut BTreeSet<String>) -> Result<(), &'static str> {
    let name = attribute(file, "filename").unwrap_or_default();
    if matches!(name.trim(), "" | "." | "..")
        || name.trim() != name
        || name.contains(['/', '\\'])
        || name.chars().any(char::is_control)
    {
        return Err("Supply a file name without a directory.");
    }
    if !names.insert(name.to_lowercase()) {
        return Err("Each embedded document needs a distinct file name.");
    }
    if !attribute(file, "mimeCode").is_some_and(|kind| MEDIA.contains(&kind)) {
        return Err("Use a supported attachment type (PDF, ODS, XLSX, JPEG, PNG or CSV).");
    }
    let text = file.text().map_err(|_| "The embedded document is empty.")?;
    // XML base64Binary allows whitespace between groups.
    let content = text.split_ascii_whitespace().collect::<String>();
    if BASE64.decode(content.as_bytes()).is_err() {
        return Err("The attachment does not contain valid base64 data.");
    }
    Ok(())
}

// Accept the four-digit suffix on its own or after conventional mask characters.
// Never include the rejected value in an issue.
fn card_suffix(value: &str) -> bool {
    let mut chars = value.chars().rev();
    (0..4).all(|_| chars.next().is_some_and(|c| c.is_ascii_digit()))
        && chars.all(|c| matches!(c, '*' | 'X' | 'x' | '•' | ' ' | '-'))
}

pub(super) fn check(document: &XmlElement, issues: &mut Vec<Issue>) {
    if DocumentType::of(document).is_none() {
        return;
    }
    let root = Node(document);
    let mut names = BTreeSet::new();
    for (index, reference) in root
        .children(CAC, "AdditionalDocumentReference")
        .enumerate()
    {
        let mut error = |message: &str| {
            issues.push(Issue {
                path: format!("cac:AdditionalDocumentReference[{}]", index + 1),
                severity: Severity::Error,
                message: message.into(),
            })
        };
        if reference.value("ID").is_err() {
            error("A supporting document needs a document ID.");
        }
        // A reference alone is also valid.
        for attachment in reference.children(CAC, "Attachment") {
            for file in attachment.children(CBC, "EmbeddedDocumentBinaryObject") {
                if let Err(message) = embedded(file, &mut names) {
                    error(message);
                }
            }
            for external in attachment.children(CAC, "ExternalReference") {
                if external.value("URI").is_err() {
                    error("A document link needs a URI.");
                }
            }
        }
    }
    for payment in root.children(CAC, "PaymentMeans") {
        for card in payment.children(CAC, "CardAccount") {
            let pan = card.value("PrimaryAccountNumberID").unwrap_or_default();
            if !card_suffix(pan) {
                issues.push(Issue {
                    path: "cac:PaymentMeans/cac:CardAccount/cbc:PrimaryAccountNumberID".into(),
                    severity: Severity::Error,
                    message: "Use only the last four digits of the payment card.".into(),
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::modules::einvoicing::received::INVOICE;
    use crate::modules::xml::parse;

    fn errors(body: &str) -> Vec<Issue> {
        let xml = format!(
            r#"<Invoice xmlns="{INVOICE}" xmlns:a="{CAC}" xmlns:b="{CBC}">
            <b:CustomizationID>urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0</b:CustomizationID>
            <b:InvoiceTypeCode>380</b:InvoiceTypeCode>{body}</Invoice>"#
        );
        let mut issues = Vec::new();
        check(&parse(&xml).unwrap(), &mut issues);
        issues
    }

    #[test]
    fn checks_files_in_all_references_without_disclosing_their_contents() {
        let file = r#"<a:AdditionalDocumentReference><b:ID>DL-1</b:ID><a:Attachment>
            <b:EmbeddedDocumentBinaryObject mimeCode="application/pdf" filename="slip.pdf">JVBE Rg==</b:EmbeddedDocumentBinaryObject>
            </a:Attachment></a:AdditionalDocumentReference>"#;
        assert!(errors(file).is_empty());
        for invalid in [
            file.replace("slip.pdf", "../slip.pdf"),
            file.replace("application/pdf", "text/html"),
            file.replace("JVBE Rg==", "wrong"),
            file.replace("<b:ID>DL-1</b:ID>", ""),
            format!("{file}{}", file.replace("slip.pdf", "SLIP.pdf")),
        ] {
            let issues = errors(&invalid);
            assert_eq!(issues.len(), 1);
            assert!(!issues[0].message.contains("wrong"));
        }
    }

    #[test]
    fn card_numbers_require_masking_before_provider_validation() {
        let masked = "<a:PaymentMeans><a:CardAccount><b:PrimaryAccountNumberID>1234</b:PrimaryAccountNumberID></a:CardAccount></a:PaymentMeans>";
        for valid in ["1234", "**** 1234", "xxxx-xxxx-xxxx-1234", "•••• 1234"] {
            assert!(errors(&masked.replace("1234", valid)).is_empty());
        }
        for invalid in ["", "****", "XXX", "123", "12345", "0000 0000 0000 0000", "1234-xxxx-5678"] {
            let findings = errors(&masked.replace("1234", invalid));
            assert_eq!(findings.len(), 1);
            assert!(!findings[0].message.contains("0000"));
        }
    }
}
