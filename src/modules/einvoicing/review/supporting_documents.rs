//! Keep file names safe and card numbers masked before provider submission.
use std::collections::BTreeSet;

use crate::modules::einvoicing::{
    format::{Issue, Severity},
    received::{CAC, CBC, CREDIT_NOTE, INVOICE},
    ubl::Node,
};
use crate::modules::xml::XmlElement;

fn filename<'a>(file: Node<'a>) -> Option<&'a str> {
    file.0
        .attributes
        .iter()
        .find(|(key, _)| key.namespace.is_none() && key.local == "filename")
        .map(|(_, value)| value.as_str())
}

fn check_filename(name: &str, names: &mut BTreeSet<String>) -> Result<(), &'static str> {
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
    Ok(())
}

// Accept the suffix on its own or after conventional mask characters.
// Never include the rejected value in an issue.
fn card_suffix(value: &str) -> bool {
    let suffix = value.trim_start_matches(['*', 'X', 'x', '•', ' ', '-']);
    (4..=6).contains(&suffix.len()) && suffix.bytes().all(|c| c.is_ascii_digit())
}

pub(super) fn check(document: &XmlElement, issues: &mut Vec<Issue>) {
    if !matches!(
        (document.name.namespace.as_deref(), document.name.local.as_str()),
        (Some(INVOICE), "Invoice") | (Some(CREDIT_NOTE), "CreditNote")
    ) {
        return;
    }
    let root = Node(document);
    let mut names = BTreeSet::new();
    for (index, reference) in root
        .children(CAC, "AdditionalDocumentReference")
        .enumerate()
    {
        for attachment in reference.children(CAC, "Attachment") {
            for file in attachment.children(CBC, "EmbeddedDocumentBinaryObject") {
                if let Some(name) = filename(file)
                    && let Err(message) = check_filename(name, &mut names)
                {
                    issues.push(Issue {
                        path: format!("cac:AdditionalDocumentReference[{}]", index + 1),
                        severity: Severity::Error,
                        message: message.into(),
                    });
                }
            }
        }
    }
    for payment in root.children(CAC, "PaymentMeans") {
        for card in payment.children(CAC, "CardAccount") {
            if card
                .children(CBC, "PrimaryAccountNumberID")
                .any(|pan| !pan.text().is_ok_and(card_suffix))
            {
                issues.push(Issue {
                    path: "cac:PaymentMeans/cac:CardAccount/cbc:PrimaryAccountNumberID".into(),
                    severity: Severity::Error,
                    message: "Use only the last 4 to 6 digits of the payment card.".into(),
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::modules::xml::parse;

    fn errors(body: &str) -> Vec<Issue> {
        let xml = format!(
            r#"<Invoice xmlns="{INVOICE}" xmlns:a="{CAC}" xmlns:b="{CBC}">
            <b:CustomizationID>urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0</b:CustomizationID>
            {body}</Invoice>"#
        );
        let mut issues = Vec::new();
        check(&parse(&xml).unwrap(), &mut issues);
        issues
    }

    #[test]
    fn checks_file_names_in_all_references_without_disclosing_their_contents() {
        let file = r#"<a:AdditionalDocumentReference><b:ID>DL-1</b:ID><a:Attachment>
            <b:EmbeddedDocumentBinaryObject mimeCode="application/pdf" filename="slip.pdf">JVBE Rg==</b:EmbeddedDocumentBinaryObject>
            </a:Attachment></a:AdditionalDocumentReference>"#;
        assert!(errors(file).is_empty());
        for invalid in [
            file.replace("slip.pdf", "../slip.pdf"),
            file.replace("slip.pdf", r"..\slip.pdf"),
            file.replace("slip.pdf", ".."),
            format!("{file}{}", file.replace("slip.pdf", "SLIP.pdf")),
        ] {
            let issues = errors(&invalid);
            assert_eq!(issues.len(), 1);
            assert!(!issues[0].message.contains("JVBE"));
        }
    }

    #[test]
    fn attachment_schema_and_media_rules_are_left_to_the_validators() {
        let file = r#"<b:InvoiceTypeCode>380</b:InvoiceTypeCode><a:AdditionalDocumentReference><a:Attachment>
            <b:EmbeddedDocumentBinaryObject mimeCode="text/html" filename="slip.html">wrong</b:EmbeddedDocumentBinaryObject>
            </a:Attachment></a:AdditionalDocumentReference>"#;
        assert!(errors(file).is_empty());
        let missing = file.replace(r#" mimeCode="text/html" filename="slip.html""#, "");
        assert!(errors(&missing).is_empty());
    }

    #[test]
    fn card_numbers_require_masking_before_provider_validation() {
        let masked = "<a:PaymentMeans><a:CardAccount><b:PrimaryAccountNumberID>1234</b:PrimaryAccountNumberID></a:CardAccount></a:PaymentMeans>";
        assert!(errors("<a:PaymentMeans><a:CardAccount/></a:PaymentMeans>").is_empty());
        for valid in ["1234", "12345", "012345", "**** 1234", "xxxx-xxxx-xxxx-12345", "•••• 123456"] {
            assert!(errors(&masked.replace("1234", valid)).is_empty());
        }
        for invalid in ["", "****", "XXX", "123", "1234567", "**** 1234567", "0000000000000000", "0000 0000 0000 0000", "1234-xxxx-5678"] {
            let findings = errors(&masked.replace("1234", invalid));
            assert_eq!(findings.len(), 1);
            assert!(!findings[0].message.contains("0000"));
        }
    }
}
