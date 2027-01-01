//! The literals are what the released server archived.

use serde_json::{Value, json};

use super::*;
use crate::digest::sha256_hex;

fn template() -> api::InvoiceTemplate {
    api::InvoiceTemplate {
        profile_name: "2026".into(),
        template_name: "Faktúra".into(),
        template_revision_id: 7,
        may_use: true,
        format: 1,
    }
}

fn reviewed() -> api::OutgoingInvoicePreview {
    api::OutgoingInvoicePreview {
        xml: "<Invoice/>".into(),
        template: Some(template()),
        problems: vec![api::InvoiceProblem {
            severity: 2,
            path: "Peppol".into(),
            message: "No validator".into(),
        }],
        official_validation: Some(api::OfficialValidation {
            version: "3.1.0".into(),
            problems: vec![api::OfficialProblem {
                layer: 3,
                severity: 1,
                rule_id: "R001".into(),
                location: "/Invoice".into(),
                message: "Missing".into(),
            }],
        }),
        requires_validation_override: true,
        can_issue: true,
        issue_date: "2026-12-31".into(),
        pdf_pages: 2,
        ..Default::default()
    }
}

#[test]
fn a_review_keeps_the_text_and_digest_its_archive_entry_names() {
    let preview = reviewed();
    let snapshot = json!({
        "table": 5, "record": 4, "template": preview.template.as_ref().map(StoredTemplate::from), "print": null,
    });
    let text = serde_json::to_string(&(&snapshot, StoredPreview::from(&preview), "ab12")).unwrap();
    assert_eq!(text, concat!(
        r#"[{"print":null,"record":4,"table":5,"template":{"format":1,"may_use":true,"profile_name":"2026","#,
        r#""template_name":"Faktúra","template_version_id":7}},"#,
        r#"{"xml":"<Invoice/>","template":{"profile_name":"2026","template_name":"Faktúra","#,
        r#""template_version_id":7,"may_use":true,"format":1},"review_sha256":"","xml_unavailable":"","#,
        r#""pdf_unavailable":"","issues":[{"severity":2,"path":"Peppol","message":"No validator"}],"#,
        r#""official_validation":{"version":"3.1.0","issues":[{"layer":3,"severity":1,"rule_id":"R001","#,
        r#""location":"/Invoice","message":"Missing"}]},"requires_validation_override":true,"can_issue":true,"#,
        r#""issue_date":"2026-12-31","pdf":[],"pdf_pages":2,"issue_date_locked":false,"issue_date_source":""},"ab12"]"#,
    ));
    assert_eq!(sha256_hex(text.as_bytes()), "a626d11a653c0b14b40ef748a0af1f8c7e76d007305469a66add131e12cb6bec");
}

#[test]
fn archived_findings_keep_their_keys() {
    let preview = reviewed();
    let validation = json!(preview.official_validation.as_ref().map(StoredValidation::from));
    assert_eq!(validation["issues"][0]["rule_id"], "R001");
    assert!(validation.get("problems").is_none());
    assert!(json!(None::<StoredValidation>).is_null());
    let problems = json!(preview.problems.iter().map(StoredProblem::from).collect::<Vec<_>>());
    assert_eq!(problems, json!([{"severity": 2, "path": "Peppol", "message": "No validator"}]));
}

#[test]
fn an_archived_header_is_read_as_it_was_written() {
    let invoice = api::PreparedInvoice {
        record_id: 4,
        number: "FA-42".into(),
        customer: "Odberateľ".into(),
        total: Some(Money { amount: "12.50".into(), currency: "EUR".into() }),
        issue_date: "2026-12-31".into(),
        recipient_participant_id: "0245:2020123456".into(),
        unreadable: false,
        templates: vec![template()],
        source_profile: "2026".into(),
    };
    let archived = json!({
        "record_id": 4, "number": "FA-42", "customer": "Odberateľ", "total": {"amount": "12.50", "currency": "EUR"},
        "issue_date": "2026-12-31", "recipient_participant_id": "0245:2020123456", "unreadable": false,
        "templates": [], "source_profile": "2026"
    });
    let stored = StoredInvoice::from(&invoice);
    assert_eq!(serde_json::to_value(&stored).unwrap(), archived);
    let read: StoredInvoice = serde_json::from_value(archived.clone()).unwrap();
    assert_eq!(api::PreparedInvoice::from(read), api::PreparedInvoice { templates: vec![], ..invoice });

    // An entry that kept its templates names their revision as it always did.
    let mut with_template = archived;
    with_template["templates"] = json!([StoredTemplate::from(&template())]);
    assert_eq!(with_template["templates"][0]["template_version_id"], 7);
    let read: StoredInvoice = serde_json::from_value(with_template).unwrap();
    assert_eq!(api::PreparedInvoice::from(read).templates, [template()]);

    let kinds = [api::DraftKind::CreditNote, api::DraftKind::Correction].map(StoredDraftKind::from);
    assert_eq!(json!(kinds), json!(["CreditNote", "Correction"]));
}

/// These messages are archived as they are. Renaming a field of one needs a
/// storage type here first.
#[test]
fn messages_archived_as_they_are_keep_their_fields() {
    use common::proto::kompress::xml;
    let keys = |value: Value| value.as_object().unwrap().keys().cloned().collect::<Vec<_>>();
    assert_eq!(keys(json!(xml::XmlMapping::default())), [
        "name", "namespaces", "nodes", "profile_name", "root_element", "table_name",
    ]);
    assert_eq!(keys(json!(xml::XmlMappingNode::default())), [
        "column", "direction", "path", "repeat_table", "value", "via_column",
    ]);
    assert_eq!(keys(json!(xml::XmlNamespace::default())), ["prefix", "uri"]);
    assert_eq!(keys(json!(api::Format::default())), ["description", "name", "namespaces", "root_element"]);
    assert_eq!(keys(json!(api::Namespace::default())), ["prefix", "uri"]);
    assert_eq!(keys(json!(api::DeliveryReconciliation::default())), [
        "decided_at", "decided_by", "evidence", "previous_status",
    ]);
}
