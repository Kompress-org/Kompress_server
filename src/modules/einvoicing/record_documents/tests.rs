//! Documents of an order, printed from the draft invoice that follows it.

use super::*;
use crate::modules::einvoicing::record_documents::standard;
use api::{DocumentLanguage as Language, StandardDocument as Document};

const DELIVERY: &str = "DODACI LIST {{einvoices.Number}}\n\n{{#items}}{{einvoice_lines.Item}} {{einvoice_lines.Quantity}}\n\n{{/items}}";

impl Case {
    async fn documents(
        &self,
        person: Uuid,
        profile: &str,
        table: &str,
        record_id: i64,
    ) -> Result<api::RecordInvoices, Status> {
        let request = api::RecordInvoicesRequest {
            profile_name: PROFILE.into(),
            source_profile_name: profile.into(),
            source_table_name: table.into(),
            record_id,
        };
        Ok(self
            .service
            .list_record_invoices(self.asks(person, request))
            .await?
            .into_inner())
    }

    async fn print(
        &self,
        person: Uuid,
        record_id: i64,
        layout: Layout,
    ) -> Result<docs::DocumentPdf, Status> {
        Ok(self
            .service
            .render_invoice_document(self.asks(person, document(record_id, Some(layout))))
            .await?
            .into_inner())
    }
}

fn standard_layout(document: Document, language: Language) -> Layout {
    Layout::Standard(api::StandardLayout {
        document: document.into(),
        language: language.into(),
    })
}

const DOCUMENTS: [Document; 3] = [
    Document::Invoice,
    Document::DeliveryNote,
    Document::Proforma,
];

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn every_document_prints_the_current_draft_and_changes_nothing(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let (db, actor) = (&case.db, case.actor);
    attach(db, YEAR, "Faktúra", TEXT).await.unwrap();
    attach(db, YEAR, "Dodák", DELIVERY).await.unwrap();
    let order = case.order(YEAR, "F-1").await;

    let found = case
        .documents(actor, YEAR, "orders", order.id)
        .await
        .unwrap();
    assert_eq!(found.table_name, "einvoices");
    assert!(found.followed && found.may_issue && found.conditions.is_empty());
    let [invoice] = found.invoices.as_slice() else {
        panic!("{found:?}")
    };
    assert!(invoice.open);
    assert_eq!(invoice.issue_id, 0);
    let offered = invoice.invoice.as_ref().unwrap();
    assert_eq!(
        (
            offered.record_id,
            offered.number.as_str(),
            offered.source_profile.as_str()
        ),
        (order.invoice, "F-1", YEAR)
    );
    // The invoice's own row leads to the same documents.
    assert_eq!(
        case.documents(actor, PROFILE, "einvoices", order.invoice)
            .await
            .unwrap()
            .invoices,
        found.invoices
    );
    let template = |name: &str| {
        offered
            .templates
            .iter()
            .find(|template| template.template_name == name)
            .unwrap()
            .clone()
    };
    let (faktura, delivery) = (
        Layout::Template(template("Faktúra")),
        Layout::Template(template("Dodák")),
    );

    let before = case.footprint().await;
    let printed = case
        .print(actor, order.invoice, faktura.clone())
        .await
        .unwrap();
    assert_text_pdf(&printed.content, expected("F-1")).await;
    let note = case
        .print(actor, order.invoice, delivery.clone())
        .await
        .unwrap();
    assert_text_pdf(
        &note.content,
        format!("DODACI LIST F-1\n{CHAIRS} 2\nKniha 1\n"),
    )
    .await;
    let mut drafts = Vec::new();
    for document in DOCUMENTS {
        let pdf = case
            .print(actor, order.invoice, standard_layout(document, Language::Slovak))
            .await
            .unwrap();
        assert_eq!(pdf.pages, 1);
        drafts.push(pdf.content);
    }
    assert!(drafts[0] != drafts[1] && drafts[1] != drafts[2] && drafts[0] != drafts[2]);
    assert_eq!(case.footprint().await, before);
    assert_eq!(case.state(order).await, "k");

    // The next click already prints the changed order.
    try_type_over(
        db,
        YEAR,
        "order_lines",
        order.line,
        &[("Item", "Nová kniha")],
    )
    .await
    .unwrap();
    let changed = case
        .print(actor, order.invoice, delivery.clone())
        .await
        .unwrap();
    assert_text_pdf(
        &changed.content,
        format!("DODACI LIST F-1\n{CHAIRS} 2\nNová kniha 1\n"),
    )
    .await;
    assert_ne!(
        case.print(actor, order.invoice, standard_layout(Document::Invoice, Language::Slovak))
            .await
            .unwrap()
            .content,
        drafts[0]
    );

    // Issuing closes the invoice. Its other documents can still be printed.
    let Layout::Template(chosen) = &faktura else {
        unreachable!()
    };
    let seen = case
        .preview(actor, order.invoice, Some(chosen))
        .await
        .unwrap();
    let issued = case
        .issue(actor, &reviewed(order.invoice, &seen))
        .await
        .unwrap();
    let found = case
        .documents(actor, YEAR, "orders", order.id)
        .await
        .unwrap();
    assert!(!found.invoices[0].open);
    assert_eq!(found.invoices[0].issue_id, issued.id);
    assert_eq!(
        case.print(actor, order.invoice, delivery)
            .await
            .unwrap()
            .content,
        changed.content
    );
    case.print(
        actor,
        order.invoice,
        standard_layout(Document::DeliveryNote, Language::Slovak),
    )
    .await
    .unwrap();

    // Reading is enough to print, not to issue.
    let reader = person(db, "citatel", &[("data:*", "read")]).await;
    assert!(!case.documents(reader, YEAR, "orders", order.id).await.unwrap().may_issue);
    let stranger = person(db, "cudzi", &[]).await;
    assert_eq!(
        case.documents(stranger, YEAR, "orders", order.id)
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let refused = case
        .print(stranger, order.invoice, standard_layout(Document::Invoice, Language::Slovak))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn an_order_without_a_draft_names_what_it_waits_for(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let order = insert(
        &case.db,
        YEAR,
        "orders",
        &[
            ("Number", "F-2"),
            ("Date", &today().to_string()),
            ("Seller", &case.seller.to_string()),
            ("Customer", &case.customer.to_string()),
        ],
    )
    .await;
    let found = case
        .documents(case.actor, YEAR, "orders", order)
        .await
        .unwrap();
    assert!(found.followed && found.invoices.is_empty());
    let state = api::InvoiceCondition {
        column: "State".into(),
        values: vec!["k".into()],
        filled: false,
    };
    assert_eq!(found.conditions, [state]);

    // No connection makes invoices from the lines or for another table.
    let lines = case
        .documents(case.actor, YEAR, "order_lines", 1)
        .await
        .unwrap();
    assert!(!lines.followed && lines.invoices.is_empty() && lines.conditions.is_empty());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn the_standard_invoice_is_issued_exactly_as_reviewed(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let actor = case.actor;
    let order = case.order(YEAR, "F-3").await;
    assert!(
        case.preview(actor, order.invoice, None)
            .await
            .unwrap()
            .pdf
            .is_empty()
    );

    let review = async |layout| case.service
        .preview_outgoing_invoice(case.asks(actor, document(order.invoice, Some(layout)))).await;
    let slovak = standard_layout(Document::Invoice, Language::Slovak);
    let seen = review(slovak.clone()).await.unwrap().into_inner();
    assert!(
        seen.can_issue && seen.template.is_none() && seen.pdf_unavailable.is_empty(),
        "{seen:?}"
    );
    assert_eq!(
        seen.pdf,
        case.print(actor, order.invoice, slovak.clone())
            .await
            .unwrap()
            .content
    );
    // Only the invoice itself can be reviewed and archived as one.
    for other in [Document::DeliveryNote, Document::Proforma] {
        assert_eq!(review(standard_layout(other, Language::Slovak)).await.unwrap_err().code(), Code::InvalidArgument);
    }

    // Another language is another PDF, so it needs its own review.
    let mut request = reviewed(order.invoice, &seen);
    let layout = |request: &mut api::IssueOutgoingInvoiceRequest, layout| request.document.as_mut().unwrap().layout = Some(layout);
    layout(&mut request, standard_layout(Document::Invoice, Language::Hungarian));
    assert_eq!(
        case.issue(actor, &request).await.unwrap_err().code(),
        Code::Aborted
    );
    layout(&mut request, slovak);
    let issued = case.issue(actor, &request).await.unwrap();
    assert_eq!(issued.pdf_sha256, sha256_hex(&seen.pdf));
    let files = case.files(actor, issued.id, None).await.unwrap();
    assert!(!files.derived_pdf);
    assert_eq!(files.pdf, seen.pdf);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_template_warning_stands_in_the_review_and_does_not_stop_the_issue(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let (db, actor) = (&case.db, case.actor);
    let source = r#"#let kompress_fields = ("einvoices.Number",)
#let kompress_render(data) = {
  [#metadata("Chýba objednávka") <kompress-warning>]
  [Faktúra #data.einvoices.Number]
}"#;
    attach_design(db, "einvoices", YEAR, "Faktúra", source, DocumentFormat::Typst, None).await.unwrap();
    let order = case.order(YEAR, "F-1").await;

    let seen = case.preview(actor, order.invoice, None).await.unwrap();
    assert!(seen.can_issue && seen.pdf.starts_with(b"%PDF-"), "{}", seen.pdf_unavailable);
    let warning = api::Issue {
        severity: api::Severity::Warning.into(),
        path: String::new(),
        message: "Chýba objednávka".into(),
    };
    assert_eq!(seen.issues.iter().filter(|issue| **issue == warning).count(), 1, "{:?}", seen.issues);
    let template = Layout::Template(seen.template.clone().unwrap());
    let printed = case.print(actor, order.invoice, template).await.unwrap();
    assert_eq!(printed.warnings, ["Chýba objednávka"]);
    assert_eq!(printed.content, seen.pdf);

    let issued = case.issue(actor, &reviewed(order.invoice, &seen)).await.unwrap();
    assert_eq!(issued.pdf_sha256, sha256_hex(&seen.pdf));
    case.closed(order, "fv").await;
}

const CAC: &str = crate::modules::einvoicing::received::CAC;
const CBC: &str = crate::modules::einvoicing::received::CBC;

fn data(document: Document, language: Language, body: &str) -> serde_json::Value {
    let xml = format!(r#"<Invoice xmlns:cac="{CAC}" xmlns:cbc="{CBC}">{body}</Invoice>"#);
    match standard::printable(
        document,
        language,
        &crate::modules::xml::parse(&xml).unwrap(),
    )
    .unwrap()
    {
        Printable::Typst(_, data) => data,
        Printable::Text(..) => panic!("The standard documents are Typst"),
    }
}

#[test]
fn a_standard_document_prints_what_the_invoice_says_and_pads_its_money() {
    let body = r#"<cbc:ID>27101</cbc:ID><cbc:IssueDate>2027-01-05</cbc:IssueDate>
        <cac:AccountingCustomerParty><cac:Party><cac:PostalAddress><cbc:CityName>Žilina</cbc:CityName><cbc:PostalZone>01001</cbc:PostalZone></cac:PostalAddress>
        <cac:PartyLegalEntity><cbc:RegistrationName>Hotel</cbc:RegistrationName><cbc:CompanyID>12345679</cbc:CompanyID></cac:PartyLegalEntity></cac:Party></cac:AccountingCustomerParty>
        <cac:PaymentMeans><cbc:PaymentDueDate>2027-01-19</cbc:PaymentDueDate><cac:PayeeFinancialAccount><cbc:ID>SK31</cbc:ID></cac:PayeeFinancialAccount></cac:PaymentMeans>
        <cac:LegalMonetaryTotal><cbc:PayableAmount currencyID="EUR">12.3</cbc:PayableAmount></cac:LegalMonetaryTotal>
        <cac:InvoiceLine><cbc:InvoicedQuantity unitCode="C62">2</cbc:InvoicedQuantity><cbc:LineExtensionAmount currencyID="EUR">10</cbc:LineExtensionAmount>
        <cac:Item><cbc:Name>Čaj</cbc:Name><cac:ClassifiedTaxCategory><cbc:ID>S</cbc:ID><cbc:Percent>23</cbc:Percent></cac:ClassifiedTaxCategory>
        <cac:AdditionalItemProperty><cbc:Name>Šarža</cbc:Name><cbc:Value>7</cbc:Value></cac:AdditionalItemProperty></cac:Item>
        <cac:Price><cbc:PriceAmount currencyID="EUR">500.125</cbc:PriceAmount><cbc:BaseQuantity unitCode="C62">100</cbc:BaseQuantity></cac:Price></cac:InvoiceLine>"#;
    let invoice = data(Document::Invoice, Language::Slovak, body);
    assert_eq!(
        (invoice["title"].as_str(), invoice["number"].as_str()),
        (Some("Faktúra"), Some("27101"))
    );
    assert_eq!(
        invoice["parties"][1],
        serde_json::json!({"label": "Odberateľ", "name": "Hotel", "lines": ["01001 Žilina", "IČO: 12345679"]})
    );
    assert_eq!(
        invoice["rows"],
        serde_json::json!([
            {"item": "Čaj", "detail": ["Šarža: 7"], "cells": ["2 ks", "500.125 EUR / 100 ks", "23 %", "10.00 EUR"]},
        ])
    );
    assert_eq!(
        invoice["payable"],
        serde_json::json!(["Na úhradu", "12.30 EUR"])
    );
    assert_eq!(
        invoice["facts"],
        serde_json::json!([
            ["Dátum vystavenia", "2027-01-05"],
            ["Dátum splatnosti", "2027-01-19"]
        ])
    );

    // A delivery note goes with the goods and carries no price.
    let note = data(Document::DeliveryNote, Language::Slovak, body);
    assert_eq!(note["rows"][0]["cells"], serde_json::json!(["2 ks"]));
    assert!(note["payable"].is_null() && !note.to_string().contains("EUR"));
    assert_eq!(
        note["signatures"],
        serde_json::json!(["Odovzdal", "Prevzal"])
    );
}

#[tokio::test]
async fn an_empty_draft_prints_every_document_in_every_language() {
    for language in [
        Language::English,
        Language::Slovak,
        Language::Czech,
        Language::Hungarian,
    ] {
        for document in DOCUMENTS {
            let printed = data(document, language, "");
            assert!(!printed.to_string().contains("standard-"), "{printed}");
        }
    }
    let empty = crate::modules::xml::parse(&format!(
        r#"<Invoice xmlns:cac="{CAC}" xmlns:cbc="{CBC}"/>"#
    ))
    .unwrap();
    for document in DOCUMENTS {
        let print = standard::printable(document, Language::Slovak, &empty).unwrap();
        assert_eq!(print.pdf("", Purpose::Preview).await.unwrap().pages, 1);
    }
    for (document, language) in [
        (Document::Unspecified, Language::Slovak),
        (Document::Invoice, Language::Unspecified),
    ] {
        assert!(standard::printable(document, language, &empty).is_err());
    }
}
