//! Documents of an order, printed from the draft invoice that follows it.

use super::*;
use crate::modules::einvoicing::record_documents::standard;
use api::{DocumentLanguage as Language, StandardDocument as Document};
use serde_json::json;
use std::collections::BTreeSet;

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
    let warning = api::InvoiceProblem {
        severity: api::Severity::Warning.into(),
        path: String::new(),
        message: "Chýba objednávka".into(),
    };
    assert_eq!(seen.problems.iter().filter(|problem| **problem == warning).count(), 1, "{:?}", seen.problems);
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

const LANGUAGES: [Language; 4] = [
    Language::English,
    Language::Slovak,
    Language::Czech,
    Language::Hungarian,
];

const TEMPLATES: [(Document, &str); 3] = [
    (Document::Invoice, include_str!("standard/invoice.typ")),
    (Document::Proforma, include_str!("standard/proforma.typ")),
    (Document::DeliveryNote, include_str!("standard/delivery_note.typ")),
];

type Print = (String, serde_json::Value);

/// The template and the data of a standard document, from the XML of `body`.
fn standard_print(document: Document, language: Language, root: &str, body: &str) -> Print {
    let xml = format!(r#"<{root} xmlns:cac="{CAC}" xmlns:cbc="{CBC}">{body}</{root}>"#);
    let invoice = crate::modules::xml::parse(&xml).unwrap();
    match standard::printable(document, language, &invoice).unwrap() {
        Printable::Typst(source, data) => (source, data),
        Printable::Text(..) => panic!("The standard documents are Typst"),
    }
}

fn slovak(document: Document, body: &str) -> Print {
    standard_print(document, Language::Slovak, "Invoice", body)
}

fn raw(body: &str) -> serde_json::Value {
    slovak(Document::Invoice, body).1
}

/// The printed lines. The template hands them over as warnings, six at a time.
async fn printed_lines(document: Document, language: Language, body: &str) -> Vec<String> {
    let (mut source, data) = standard_print(document, language, "Invoice", body);
    source.push_str(
        r#"
#let kompress_render(data) = for (i, lines) in lay-out(data).pages.flatten().chunks(6).enumerate() {
  [#metadata(str(i) + "\n" + lines.join("\n") + "\n|") <kompress-warning>]
}"#,
    );
    let printed = Printable::Typst(source, data)
        .pdf("", Purpose::Preview)
        .await
        .unwrap();
    printed
        .warnings
        .iter()
        .flat_map(|chunk| {
            let lines: Vec<_> = chunk.split('\n').map(str::to_owned).collect();
            lines[1..lines.len() - 1].to_vec()
        })
        .collect()
}

/// What the template says to `expression` about the data of every print. One render
/// answers for up to 32 prints of the same document, each in some 500 characters.
async fn answers(prints: &[Print], expression: &str) -> Vec<String> {
    let source = format!(
        r#"{}
#let kompress_render(all) = for (i, data) in all.prints.enumerate() {{
  [#metadata(str(i) + "\n" + ({expression}) + "\n|") <kompress-warning>]
}}"#,
        prints[0].0
    );
    let data = json!({"prints": prints.iter().map(|(_, data)| data).collect::<Vec<_>>()});
    let printed = Printable::Typst(source, data)
        .pdf("", Purpose::Preview)
        .await
        .unwrap();
    assert_eq!(printed.warnings.len(), prints.len());
    printed
        .warnings
        .iter()
        .map(|answer| {
            let (_, answer) = answer.split_once('\n').unwrap();
            answer.strip_suffix("\n|").expect("the answer is too long").to_owned()
        })
        .collect()
}

/// The names of the missing data, as the warning lists them.
const GAPS: &str = r#"missing(data).join(", ", default: "")"#;

/// The printed lines with one of the words, with single spaces between their columns.
fn lines_with(words: &[&str]) -> String {
    let words: String = words.iter().map(|word| format!("{word:?}, ")).collect();
    format!(
        r#"lay-out(data).pages.flatten().filter(line => ({words}).any(word => line.contains(word))).map(clean).join("\n", default: "")"#
    )
}

#[track_caller]
fn shows(lines: &[String], texts: &[&str]) {
    for text in texts {
        assert!(lines.iter().any(|line| line.contains(text)), "{text}\n{}", lines.join("\n"));
    }
}

#[track_caller]
fn hides(lines: &[String], texts: &[&str]) {
    for text in texts {
        assert!(!lines.iter().any(|line| line.contains(text)), "{text}\n{}", lines.join("\n"));
    }
}

/// A finished invoice. `tail` adds what a single test needs.
fn full(tail: &str) -> String {
    format!(
        r#"<cbc:ID>2700001</cbc:ID><cbc:IssueDate>2027-01-05</cbc:IssueDate><cbc:DueDate>2027-01-19</cbc:DueDate>
        <cbc:InvoiceTypeCode>380</cbc:InvoiceTypeCode><cbc:TaxPointDate>2027-01-03</cbc:TaxPointDate><cbc:DocumentCurrencyCode>EUR</cbc:DocumentCurrencyCode>
        <cac:OrderReference><cbc:ID>OBJ-1</cbc:ID></cac:OrderReference>
        <cac:DespatchDocumentReference><cbc:ID>DL-7</cbc:ID></cac:DespatchDocumentReference>
        <cac:AccountingSupplierParty><cac:Party><cbc:EndpointID schemeID="0245">2120000773</cbc:EndpointID>
        <cac:PostalAddress><cbc:StreetName>Moyzesova 3</cbc:StreetName><cbc:CityName>Bratislava</cbc:CityName>
        <cbc:PostalZone>81105</cbc:PostalZone><cac:Country><cbc:IdentificationCode>SK</cbc:IdentificationCode></cac:Country></cac:PostalAddress>
        <cac:PartyTaxScheme><cbc:CompanyID>SK2120000773</cbc:CompanyID><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:PartyTaxScheme>
        <cac:PartyTaxScheme><cbc:CompanyID>2120000773</cbc:CompanyID><cac:TaxScheme><cbc:ID>TAX</cbc:ID></cac:TaxScheme></cac:PartyTaxScheme>
        <cac:PartyLegalEntity><cbc:RegistrationName>Predajca, s.r.o.</cbc:RegistrationName><cbc:CompanyID>12345678</cbc:CompanyID>
        <cbc:CompanyLegalForm>OS Bratislava, oddiel Sro</cbc:CompanyLegalForm></cac:PartyLegalEntity>
        <cac:Contact><cbc:Name>Anna Malá</cbc:Name><cbc:Telephone>+421900111222</cbc:Telephone></cac:Contact></cac:Party></cac:AccountingSupplierParty>
        <cac:AccountingCustomerParty><cac:Party><cbc:EndpointID schemeID="0245">2020123456</cbc:EndpointID>
        <cac:PostalAddress><cbc:StreetName>Horná 1</cbc:StreetName><cbc:CityName>Žilina</cbc:CityName>
        <cbc:PostalZone>01001</cbc:PostalZone><cac:Country><cbc:IdentificationCode>SK</cbc:IdentificationCode></cac:Country></cac:PostalAddress>
        <cac:PartyLegalEntity><cbc:RegistrationName>Hotel</cbc:RegistrationName><cbc:CompanyID>12345679</cbc:CompanyID></cac:PartyLegalEntity>
        <cac:Contact><cbc:Name>Ján Veľký</cbc:Name></cac:Contact></cac:Party></cac:AccountingCustomerParty>
        <cac:PaymentMeans><cbc:PaymentMeansCode>30</cbc:PaymentMeansCode><cbc:PaymentID>2700001</cbc:PaymentID>
        <cac:PayeeFinancialAccount><cbc:ID>SK3112000000198742637541</cbc:ID></cac:PayeeFinancialAccount></cac:PaymentMeans>
        <cac:Delivery><cbc:ActualDeliveryDate>2027-01-04</cbc:ActualDeliveryDate></cac:Delivery>
        <cac:LegalMonetaryTotal><cbc:TaxExclusiveAmount currencyID="EUR">10</cbc:TaxExclusiveAmount>
        <cbc:TaxInclusiveAmount currencyID="EUR">12.3</cbc:TaxInclusiveAmount><cbc:PayableAmount currencyID="EUR">12.3</cbc:PayableAmount></cac:LegalMonetaryTotal>
        {LINE}{tail}"#
    )
}

const LINE: &str = r#"<cac:InvoiceLine><cbc:InvoicedQuantity unitCode="C62">2.00</cbc:InvoicedQuantity>
    <cac:Item><cbc:Name>Čaj</cbc:Name><cac:SellersItemIdentification><cbc:ID>8571</cbc:ID></cac:SellersItemIdentification>
    <cac:ClassifiedTaxCategory><cbc:ID>S</cbc:ID><cbc:Percent>23.00</cbc:Percent></cac:ClassifiedTaxCategory></cac:Item>
    <cac:Price><cbc:PriceAmount currencyID="EUR">5</cbc:PriceAmount></cac:Price></cac:InvoiceLine>"#;

/// One row of the VAT recap, `extra` belongs to its category.
fn subtotal(category: &str, rate: &str, amounts: (&str, &str), extra: &str) -> String {
    let (net, tax) = amounts;
    format!(
        r#"<cac:TaxSubtotal><cbc:TaxableAmount currencyID="EUR">{net}</cbc:TaxableAmount><cbc:TaxAmount currencyID="EUR">{tax}</cbc:TaxAmount>
        <cac:TaxCategory><cbc:ID>{category}</cbc:ID><cbc:Percent>{rate}</cbc:Percent>{extra}</cac:TaxCategory></cac:TaxSubtotal>"#
    )
}

fn taxes(tax: &str, subtotals: &str) -> String {
    format!(r#"<cac:TaxTotal><cbc:TaxAmount currencyID="EUR">{tax}</cbc:TaxAmount>{subtotals}</cac:TaxTotal>"#)
}

fn ordinary() -> String {
    full(&taxes("2.3", &subtotal("S", "23.00", ("10", "2.3"), "")))
}

const RICH_LINE: &str = r#"<cac:InvoiceLine><cbc:Note>Krehké</cbc:Note><cbc:InvoicedQuantity unitCode="KGM">1.50</cbc:InvoicedQuantity>
    <cbc:LineExtensionAmount currencyID="EUR">6</cbc:LineExtensionAmount>
    <cac:InvoicePeriod><cbc:StartDate>2027-01-01</cbc:StartDate><cbc:EndDate>2027-01-31</cbc:EndDate></cac:InvoicePeriod>
    <cac:OrderLineReference><cbc:LineID>10</cbc:LineID></cac:OrderLineReference>
    <cac:AllowanceCharge><cbc:ChargeIndicator>false</cbc:ChargeIndicator><cbc:AllowanceChargeReason>Vernosť</cbc:AllowanceChargeReason><cbc:Amount currencyID="EUR">1.5</cbc:Amount></cac:AllowanceCharge>
    <cac:Item><cbc:Description>Sypaný</cbc:Description><cbc:Name>Čaj</cbc:Name>
    <cac:BuyersItemIdentification><cbc:ID>T-77</cbc:ID></cac:BuyersItemIdentification>
    <cac:StandardItemIdentification><cbc:ID schemeID="0160">8586000000017</cbc:ID></cac:StandardItemIdentification>
    <cac:OriginCountry><cbc:IdentificationCode>LK</cbc:IdentificationCode></cac:OriginCountry>
    <cac:CommodityClassification><cbc:ItemClassificationCode listID="TSP">09024000</cbc:ItemClassificationCode></cac:CommodityClassification>
    <cac:ClassifiedTaxCategory><cbc:ID>S</cbc:ID><cbc:Percent>5</cbc:Percent></cac:ClassifiedTaxCategory>
    <cac:AdditionalItemProperty><cbc:Name>Šarža</cbc:Name><cbc:Value>7</cbc:Value></cac:AdditionalItemProperty>
    <cac:AdditionalItemProperty><cbc:Name>Expirácia</cbc:Name><cbc:Value>05/2028</cbc:Value></cac:AdditionalItemProperty>
    <cac:AdditionalItemProperty><cbc:Name>Balenie</cbc:Name><cbc:Value>2 ks</cbc:Value></cac:AdditionalItemProperty>
    <cac:AdditionalItemProperty><cbc:Name>Farba</cbc:Name><cbc:Value>zelená</cbc:Value></cac:AdditionalItemProperty></cac:Item>
    <cac:Price><cbc:PriceAmount currencyID="EUR">500.125</cbc:PriceAmount><cbc:BaseQuantity unitCode="KGM">100</cbc:BaseQuantity></cac:Price></cac:InvoiceLine>"#;

const ADJUSTED: &str = r#"<cac:AllowanceCharge><cbc:ChargeIndicator>false</cbc:ChargeIndicator><cbc:AllowanceChargeReason>Akcia</cbc:AllowanceChargeReason><cbc:Amount currencyID="EUR">2</cbc:Amount></cac:AllowanceCharge>
    <cac:AllowanceCharge><cbc:ChargeIndicator>true</cbc:ChargeIndicator><cbc:Amount currencyID="EUR">3.5</cbc:Amount></cac:AllowanceCharge>"#;

fn prepaid(amount: &str) -> String {
    ordinary().replace(
        "</cac:LegalMonetaryTotal>",
        &format!(
            r#"<cbc:PrepaidAmount currencyID="EUR">{amount}</cbc:PrepaidAmount><cbc:PayableRoundingAmount currencyID="EUR">-0.01</cbc:PayableRoundingAmount></cac:LegalMonetaryTotal>{ADJUSTED}"#
        ),
    )
}

const REFERENCE: &str = "<cac:BillingReference><cac:InvoiceDocumentReference><cbc:ID>2600009</cbc:ID>\
    <cbc:IssueDate>2026-12-01</cbc:IssueDate></cac:InvoiceDocumentReference></cac:BillingReference>";

/// One with a file and one that only has its number and an address.
const ATTACHMENTS: &str = r#"<cac:AdditionalDocumentReference><cbc:ID>P-1</cbc:ID><cbc:DocumentDescription>Ceny</cbc:DocumentDescription><cac:Attachment>
    <cbc:EmbeddedDocumentBinaryObject mimeCode="application/pdf" filename="Cenník jar 2027.pdf">JVBERg==</cbc:EmbeddedDocumentBinaryObject></cac:Attachment></cac:AdditionalDocumentReference>
    <cac:AdditionalDocumentReference><cbc:ID>P-2</cbc:ID><cac:Attachment>
    <cac:ExternalReference><cbc:URI>https://example.com/slip</cbc:URI></cac:ExternalReference></cac:Attachment></cac:AdditionalDocumentReference>"#;

/// A meter that is invoiced and the project of a credit note.
const OTHER_REFERENCES: &str = "<cac:AdditionalDocumentReference><cbc:ID>MERAC-1</cbc:ID><cbc:DocumentTypeCode>130</cbc:DocumentTypeCode></cac:AdditionalDocumentReference>\
    <cac:AdditionalDocumentReference><cbc:ID>PROJEKT-1</cbc:ID><cbc:DocumentTypeCode>50</cbc:DocumentTypeCode></cac:AdditionalDocumentReference>";

/// The numbers of the buyer and of the other documents, and who gets the money.
const NUMBERS: &str = r#"<cbc:BuyerReference>ODB-7</cbc:BuyerReference>
    <cac:ReceiptDocumentReference><cbc:ID>PR-3</cbc:ID></cac:ReceiptDocumentReference>
    <cac:OriginatorDocumentReference><cbc:ID>VO-9</cbc:ID></cac:OriginatorDocumentReference>
    <cac:ContractDocumentReference><cbc:ID>ZML-5</cbc:ID></cac:ContractDocumentReference>
    <cac:PayeeParty><cac:PartyIdentification><cbc:ID schemeID="0088">9501101530003</cbc:ID></cac:PartyIdentification>
    <cac:PartyName><cbc:Name>Faktoring</cbc:Name></cac:PartyName>
    <cac:PartyLegalEntity><cbc:CompanyID>35840773</cbc:CompanyID></cac:PartyLegalEntity></cac:PayeeParty>"#;

/// A direct debit and a card beside the account of the finished invoice.
const PAYMENTS: &str = "<cac:PaymentMeans><cbc:PaymentMeansCode>59</cbc:PaymentMeansCode><cbc:PaymentID>2700002</cbc:PaymentID>\
    <cac:PaymentMandate><cbc:ID>MANDAT-1</cbc:ID><cac:PayerFinancialAccount><cbc:ID>SK8975000000000012345671</cbc:ID></cac:PayerFinancialAccount></cac:PaymentMandate></cac:PaymentMeans>\
    <cac:PaymentMeans><cbc:PaymentMeansCode>48</cbc:PaymentMeansCode><cbc:PaymentID>2700003</cbc:PaymentID>\
    <cac:CardAccount><cbc:PrimaryAccountNumberID>1234</cbc:PrimaryAccountNumberID><cbc:NetworkID>VISA</cbc:NetworkID><cbc:HolderName>Ján Veľký</cbc:HolderName></cac:CardAccount></cac:PaymentMeans>";

/// An invoice with a row in every list and a value in every column the templates read.
fn everything() -> String {
    let lines = format!("{RICH_LINE}{LINE}");
    let seller = "<cac:PostalAddress><cbc:StreetName>Moyzesova 3";
    let creditor = r#"<cac:PartyIdentification><cbc:ID schemeID="SEPA">SK70ZZZ70000000001</cbc:ID></cac:PartyIdentification>"#;
    let place = "<cac:DeliveryLocation><cbc:ID>9501101530010</cbc:ID></cac:DeliveryLocation></cac:Delivery>";
    format!(
        "{}{REFERENCE}{ATTACHMENTS}{OTHER_REFERENCES}{NUMBERS}{PAYMENTS}<cac:InvoicePeriod><cbc:StartDate>2027-02-01</cbc:StartDate><cbc:EndDate>2027-02-28</cbc:EndDate></cac:InvoicePeriod>\
        <cac:PaymentTerms><cbc:Note>bez skonta</cbc:Note></cac:PaymentTerms>",
        prepaid("5")
            .replace(LINE, &lines)
            .replace(seller, &format!("{creditor}{seller}"))
            .replace("</cac:Delivery>", place)
    )
}

/// The finished invoice with other numbers of its order.
fn ordered(reference: &str) -> String {
    ordinary().replace("<cbc:ID>OBJ-1</cbc:ID>", reference)
}

#[test]
fn every_document_gets_the_same_raw_data() {
    for (root, body) in [
        ("Invoice", String::new()),
        ("Invoice", everything()),
        ("Invoice", ordinary().replace(">380<", ">386<")),
        ("CreditNote", ordinary().replace(">380<", ">381<")),
    ] {
        for language in LANGUAGES {
            // Only the template differs. It alone knows what the document shows and hides.
            let [invoice, proforma, delivery_note] = TEMPLATES.map(|(document, template)| {
                let (source, data) = standard_print(document, language, root, &body);
                assert!(source == template, "{document:?}");
                data
            });
            assert_eq!(invoice, proforma);
            assert_eq!(invoice, delivery_note);
        }
    }
}

#[test]
fn the_raw_data_say_what_the_xml_says() {
    let data = raw(&everything());
    let euros = |amount: &str| json!({"amount": amount, "currency": "EUR"});
    for (column, value) in [
        ("Root", json!("Invoice")),
        ("Profile ID", json!(null)),
        ("Number", json!("2700001")),
        ("Type code", json!("380")),
        ("Issue date", json!("2027-01-05")),
        ("Tax point date", json!("2027-01-03")),
        ("Delivery date", json!("2027-01-04")),
        ("Due date", json!("2027-01-19")),
        ("Period start", json!("2027-02-01")),
        ("Order reference", json!("OBJ-1")),
        ("Sales order reference", json!(null)),
        ("Delivery note", json!("DL-7")),
        ("Buyer reference", json!("ODB-7")),
        ("Contract reference", json!("ZML-5")),
        ("Project reference", json!("PROJEKT-1")),
        ("Receipt reference", json!("PR-3")),
        ("Tender reference", json!("VO-9")),
        ("Delivery location ID", json!("9501101530010")),
        ("SEPA creditor ID", json!("SK70ZZZ70000000001")),
        ("Payee name", json!("Faktoring")),
        ("Payee identifier", json!("9501101530003")),
        ("Payee registration ID", json!("35840773")),
        ("Currency code", json!("EUR")),
        ("Payment terms", json!("bez skonta")),
        ("Seller name", json!("Predajca, s.r.o.")),
        ("Seller street", json!("Moyzesova 3")),
        ("Seller postal code", json!("81105")),
        ("Seller city", json!("Bratislava")),
        ("Seller country", json!("SK")),
        ("Seller registration id", json!("12345678")),
        ("Seller vat id", json!("SK2120000773")),
        ("Seller legal information", json!("OS Bratislava, oddiel Sro")),
        ("Seller telephone", json!("+421900111222")),
        ("Seller contact", json!("Anna Malá")),
        ("Seller tax id", json!("2120000773")),
        ("Seller electronic address", json!("2120000773")),
        ("Seller electronic address scheme", json!("0245")),
        ("Buyer name", json!("Hotel")),
        ("Buyer contact", json!("Ján Veľký")),
        ("Buyer electronic address", json!("2020123456")),
        ("Buyer electronic address scheme", json!("0245")),
        ("Line total", json!(null)),
        ("Tax exclusive total", euros("10.00")),
        ("Tax total", euros("2.30")),
        ("VAT in EUR", json!(null)),
        ("Tax inclusive total", euros("12.30")),
        ("Prepaid amount", euros("5.00")),
        ("Rounding amount", euros("-0.01")),
        ("Payable amount", euros("12.30")),
    ] {
        assert_eq!(data["einvoices"].get(column), Some(&value), "{column}");
    }
    // The XML has no element for it, so the data have no name for it either.
    assert!(data["einvoices"].get("Buyer tax id").is_none());
    assert_eq!(
        data["einvoice_references"],
        json!([{"einvoice_references": {"Original invoice number": "2600009", "Original issue date": "2026-12-01"}}])
    );
    assert_eq!(
        data["einvoice_accounts"],
        json!([
            {"einvoice_accounts": {
                "IBAN": "SK3112000000198742637541", "Account name": null, "Payment ID": "2700001",
                "Payment means": "30", "Payment means text": null, "Payment provider ID": null,
                "Card last 4 to 6 digits": null, "Card network ID": null, "Card holder": null,
                "Mandate reference": null, "Debited account": null,
            }},
            {"einvoice_accounts": {
                "IBAN": null, "Account name": null, "Payment ID": "2700002",
                "Payment means": "59", "Payment means text": null, "Payment provider ID": null,
                "Card last 4 to 6 digits": null, "Card network ID": null, "Card holder": null,
                "Mandate reference": "MANDAT-1", "Debited account": "SK8975000000000012345671",
            }},
            {"einvoice_accounts": {
                "IBAN": null, "Account name": null, "Payment ID": "2700003",
                "Payment means": "48", "Payment means text": null, "Payment provider ID": null,
                "Card last 4 to 6 digits": "1234", "Card network ID": "VISA", "Card holder": "Ján Veľký",
                "Mandate reference": null, "Debited account": null,
            }},
        ])
    );
    let attachment = |number: &str, code: Option<&str>, file: Option<&str>, about: (Option<&str>, Option<&str>)| {
        let (description, uri) = about;
        json!({"einvoice_attachments": {
            "Document ID": number, "Document type code": code, "Description": description, "File name": file, "URI": uri,
        }})
    };
    assert_eq!(
        data["einvoice_attachments"],
        json!([
            attachment("P-1", None, Some("Cenník jar 2027.pdf"), (Some("Ceny"), None)),
            attachment("P-2", None, None, (None, Some("https://example.com/slip"))),
            attachment("MERAC-1", Some("130"), None, (None, None)),
            attachment("PROJEKT-1", Some("50"), None, (None, None)),
        ])
    );
    assert_eq!(
        data["einvoice_discounts"],
        json!([
            {"einvoice_discounts": {"Charge": false, "Reason": "Akcia", "Amount": euros("2.00")}},
            {"einvoice_discounts": {"Charge": true, "Reason": null, "Amount": euros("3.50")}},
        ])
    );
    let property = |name: &str, value: &str| json!({"einvoice_line_properties": {"Name": name, "Value": value}});
    assert_eq!(
        data["einvoice_lines"][0],
        json!({
            "einvoice_lines": {
                "Line ID": null, "Order line reference": "10", "Buyer item ID": "T-77", "Seller item ID": null,
                "EAN": "8586000000017", "Origin country": "LK", "Item": "Čaj", "Description": "Sypaný", "Line note": "Krehké",
                "Period start": "2027-01-01", "Period end": "2027-01-31", "Quantity": "1.50", "Unit": "KGM",
                "Unit price": euros("500.125"), "Price base quantity": "100", "Price base unit": "KGM",
                "VAT category": "S", "VAT rate": "5", "Line amount": euros("6.00"),
            },
            "einvoice_line_codes": [{"einvoice_line_codes": {"Code": "09024000", "Scheme": "TSP"}}],
            "einvoice_line_properties": [
                property("Šarža", "7"), property("Expirácia", "05/2028"), property("Balenie", "2 ks"), property("Farba", "zelená"),
            ],
            "einvoice_line_discounts": [
                {"einvoice_line_discounts": {"Charge": false, "Reason": "Vernosť", "Amount": euros("1.50")}},
            ],
        })
    );
    assert_eq!(
        data["einvoice_vat"],
        json!([{"einvoice_vat": {
            "VAT category": "S", "VAT rate": "23.00", "Taxable amount": euros("10.00"), "Tax amount": euros("2.30"),
            "Exemption reason code": null, "Exemption reason": null,
        }}])
    );
    assert_eq!((&data["labels"]["invoice"], &data["labels"]["together"]), (&json!("Faktúra"), &json!("Spolu")));
}

#[test]
fn the_raw_data_know_every_place_of_a_value() {
    let notes = raw("<cbc:Note>Prvá</cbc:Note><cbc:Note> </cbc:Note><cbc:Note>Druhá</cbc:Note>");
    assert_eq!(notes["einvoices"]["Note"], "Prvá\nDruhá");
    let due = raw("<cac:PaymentMeans><cbc:PaymentDueDate>2027-01-19</cbc:PaymentDueDate></cac:PaymentMeans>");
    assert_eq!(due["einvoices"]["Due date"], "2027-01-19");
    // The template shows what the XML has, so nothing is hidden here.
    let order = raw(&ordered("<cbc:ID>N/A</cbc:ID><cbc:SalesOrderID>SO-1</cbc:SalesOrderID>"));
    assert_eq!(
        (&order["einvoices"]["Order reference"], &order["einvoices"]["Sales order reference"]),
        (&json!("N/A"), &json!("SO-1"))
    );
    let total = |amount: &str| format!("<cac:TaxTotal><cbc:TaxAmount {amount}</cbc:TaxAmount></cac:TaxTotal>");
    let taxes = raw(&[total(r#"currencyID="CZK">2.3"#), total(r#"currencyID="EUR">0.1"#)].concat());
    assert_eq!(taxes["einvoices"]["Tax total"], json!({"amount": "2.30", "currency": "CZK"}));
    assert_eq!(taxes["einvoices"]["VAT in EUR"], json!({"amount": "0.10", "currency": "EUR"}));
    // An amount without a currency is no money, and dollars are no euros.
    let other = raw(&[total(">2.3"), total(r#"currencyID="USD">0.1"#)].concat());
    assert!(other["einvoices"]["Tax total"].is_null() && other["einvoices"]["VAT in EUR"].is_null());

    let credit = r#"<cbc:CreditNoteTypeCode>381</cbc:CreditNoteTypeCode>
        <cac:CreditNoteLine><cbc:CreditedQuantity unitCode="H87">3</cbc:CreditedQuantity></cac:CreditNoteLine>"#;
    let credit = standard_print(Document::Invoice, Language::Slovak, "CreditNote", credit).1;
    assert_eq!(
        (&credit["einvoices"]["Root"], &credit["einvoices"]["Type code"]),
        (&json!("CreditNote"), &json!("381"))
    );
    let line = &credit["einvoice_lines"][0]["einvoice_lines"];
    assert_eq!((&line["Quantity"], &line["Unit"]), (&json!("3"), &json!("H87")));

    // An invoice has an element for its project, a credit note only a reference with the code 50.
    let project = "<cac:ProjectReference><cbc:ID>PROJEKT-2</cbc:ID></cac:ProjectReference>";
    for (body, number) in [(OTHER_REFERENCES.to_owned(), "PROJEKT-1"), (format!("{OTHER_REFERENCES}{project}"), "PROJEKT-2")] {
        assert_eq!(raw(&body)["einvoices"]["Project reference"], number);
    }
    // The payee can have an identifier of its own and one for direct debits.
    let id = |scheme: &str, id: &str| {
        format!(r#"<cac:PartyIdentification><cbc:ID schemeID="{scheme}">{id}</cbc:ID></cac:PartyIdentification>"#)
    };
    let payee = raw(&format!("<cac:PayeeParty>{}{}</cac:PayeeParty>", id("SEPA", "CID-1"), id("0088", "GLN-1")));
    assert_eq!(
        (&payee["einvoices"]["SEPA creditor ID"], &payee["einvoices"]["Payee identifier"]),
        (&json!("CID-1"), &json!("GLN-1"))
    );
}

#[test]
fn the_raw_data_carry_every_reason_note_and_payment_text_of_the_xml() {
    let reasons = "<cbc:TaxExemptionReasonCode>VATEX-EU-AE</cbc:TaxExemptionReasonCode>\
        <cbc:TaxExemptionReason>Prenesenie daňovej povinnosti</cbc:TaxExemptionReason>";
    let data = raw(&format!(
        r#"<cbc:Note>vyhotovenie faktúry odberateľom</cbc:Note>
        <cac:PaymentMeans><cbc:PaymentMeansCode name="Dobierka">10</cbc:PaymentMeansCode></cac:PaymentMeans>
        <cac:PaymentMeans><cbc:PaymentMeansCode name="Zápočet"/></cac:PaymentMeans>{}"#,
        taxes("0", &subtotal("AE", "0", ("10", "0"), reasons))
    ));
    assert_eq!(data["einvoices"]["Note"], "vyhotovenie faktúry odberateľom");
    let vat = &data["einvoice_vat"][0]["einvoice_vat"];
    assert_eq!(vat["Exemption reason code"], "VATEX-EU-AE");
    assert_eq!(vat["Exemption reason"], "Prenesenie daňovej povinnosti");
    let payment = |row: usize| {
        let account = &data["einvoice_accounts"][row]["einvoice_accounts"];
        (account["Payment means"].clone(), account["Payment means text"].clone())
    };
    assert_eq!(payment(0), (json!("10"), json!("Dobierka")));
    assert_eq!(payment(1), (json!(null), json!("Zápočet")));
}

#[test]
fn every_field_a_template_declares_is_in_the_data() {
    let data = raw(&everything());
    for (document, template) in TEMPLATES {
        for path in DocumentFormat::Typst.fields(template).unwrap() {
            let found = path.split('.').try_fold(&data, |value, step| match step.strip_suffix("[]") {
                Some(list) => value.get(list)?.get(0),
                None => value.get(step),
            });
            assert!(found.is_some(), "{document:?}: {path}");
        }
    }
}

/// Every text a template asks for, as `t("key", "the Slovak words that stand in for it")`.
fn wording(template: &'static str) -> Vec<(&'static str, &'static str)> {
    template
        .match_indices("t(\"")
        // `.split("\n")` ends the same way.
        .filter(|(at, _)| !template[..*at].ends_with(char::is_alphanumeric))
        .map(|(at, start)| {
            let mut quoted = template[at + start.len()..].split('"');
            (quoted.next().unwrap(), quoted.nth(1).unwrap())
        })
        .collect()
}

#[test]
fn every_language_has_exactly_the_wording_the_templates_ask_for() {
    let [slovak, others @ ..] = [
        include_str!("../../../../locales/sk/standard_documents.ftl"),
        include_str!("../../../../locales/cs/standard_documents.ftl"),
        include_str!("../../../../locales/hu/standard_documents.ftl"),
        include_str!("../../../../locales/en/standard_documents.ftl"),
    ]
    .map(|file| {
        assert!(!file.contains([';', '—', '–']));
        let texts = file.lines().map(|line| line.strip_prefix("standard-").unwrap().split_once(" = ").unwrap());
        texts.collect::<Vec<(&str, &str)>>()
    });
    let keys = |texts: &[(&'static str, &'static str)]| texts.iter().map(|(key, _)| *key).collect::<Vec<_>>();
    for other in &others {
        assert_eq!(keys(other), keys(&slovak));
    }
    // The words a template falls back to are the Slovak ones.
    let asked: BTreeSet<_> = TEMPLATES.into_iter().flat_map(|(_, template)| wording(template)).collect();
    let known: BTreeSet<_> = slovak.iter().copied().collect();
    assert_eq!(asked, known);
    // The renderer cuts a warning at 512 characters.
    for texts in others.iter().chain([&slovak]) {
        for (document, template) in TEMPLATES {
            let gaps = wording(template).into_iter().filter(|(key, _)| key.starts_with("missing"));
            let gaps = gaps.map(|(key, _)| texts.iter().find(|(known, _)| *known == key).unwrap().1);
            let warning = gaps.collect::<Vec<_>>().join(", ");
            assert!(warning.chars().count() <= 512, "{document:?}: {warning}");
        }
    }
}

#[test]
fn the_wording_has_labels_and_no_sentences() {
    // Whatever a document says in a sentence has to come from the invoice itself.
    for (document, template) in TEMPLATES {
        for (key, text) in wording(template) {
            assert!(!text.ends_with('.') || text.ends_with("č."), "{document:?}: {key}");
        }
    }
}

#[tokio::test]
#[serial_test::serial]
async fn the_invoice_prints_the_old_form() {
    let lines = printed_lines(Document::Invoice, Language::Slovak, &ordinary()).await;
    shows(&lines, &[
        "                      FAKTÚRA č.: 2700001       VS :2700001",
        "Predávajúci:     IČO:  12345678   Daňová povinnosť :03-01-27",
        "DIČ:2120000773                    Dátum vyhotovenia:05-01-27 Splatná 14 dní",
        "IČ DPH:SK2120000773               Dátum dodania    :04-01-27 do 19-01-27",
        "sídlo: Predajca, s.r.o., Moyzesova 3, 81105 Bratislava",
        "OS Bratislava, oddiel Sro",
        "č. účtu-IBAN: SK31 1200 0000 1987 4263 7541",
        "tel. kontakt: +421900111222",
        "Kupujúci  :          IČO:    12345679   |    Poštová adresa kupujúceho:",
        "DIČ:2020123456,    IČ DPH:              |",
        "01001    Žilina                         |    01001    Žilina",
        "Objednávka: OBJ-1     Dodací list: DL-7      spôsob úhrady: PREVOD",
        "    DPH Tovar                  Šarža                MJ        JCzaMJ  Počet",
        "      %                                                       bezDPH",
        "8571 23 Čaj                                         KS          5.00      2",
        "                                                  Základ          DPH",
        "                                        23%        10.00         2.30",
        "                                      Spolu        10.00         2.30",
        "                                Spolu s DPH        12.30",
        "                                 | K úhrade        12.30 EUR          |",
        "Vyhotovil: Anna Malá             |____________________________________|",
        "                                          Pečiatka a podpis predávajúceho:",
    ]);
    hides(&lines, &["eFaktúra"]);
    assert_eq!(answers(&[slovak(Document::Invoice, &ordinary())], GAPS).await, [""]);
}

#[tokio::test]
#[serial_test::serial]
async fn the_template_names_the_kind_of_the_tax_document() {
    let (mut prints, mut titles) = (Vec::new(), Vec::new());
    for (codes, title) in [
        // A 388 without a delivery is a tax invoice like any other.
        (&["380", "388", "389", "393"][..], "Faktúra"),
        (&["381", "261", "396"][..], "Dobropis"),
        (&["384"][..], "Opravná faktúra"),
        (&["80", "84", "383", "527"][..], "Ťarchopis"),
        (&["386"][..], "Faktúra k platbe"),
        // Nothing else is ever called an invoice.
        (&[""][..], ""),
        (&["999"][..], "999"),
    ] {
        for code in codes {
            prints.push(slovak(Document::Invoice, &format!("<cbc:InvoiceTypeCode>{code}</cbc:InvoiceTypeCode>")));
            titles.push(title);
        }
    }
    let heading = r#"heading-word(wording(data), part(data, "einvoices"))"#;
    assert_eq!(answers(&prints, heading).await, titles);

    let untitled = ["", "999"].map(|code| slovak(Document::Invoice, &ordinary().replace(">380<", &format!(">{code}<"))));
    assert_eq!(answers(&untitled, GAPS).await, ["typ dokladu", "typ dokladu"]);
    assert_eq!(
        answers(&untitled, &lines_with(&["č.: 2700001"])).await,
        ["č.: 2700001 VS :2700001", "999 č.: 2700001 VS :2700001"]
    );

    // The box around the total has no room for the long Hungarian title.
    let credit = ordinary().replace(">380<", ">381<").replace(
        r#"<cbc:PayableAmount currencyID="EUR">12.3<"#,
        r#"<cbc:PayableAmount currencyID="EUR">1234.56<"#,
    );
    let lines = printed_lines(Document::Invoice, Language::Hungarian, &credit).await;
    shows(&lines, &["JÓVÁÍRÓ SZÁMLA sz.: 2700001", "| Jóváírás      1234.56 EUR          |"]);
}

#[tokio::test]
#[serial_test::serial]
async fn the_buyer_signs_an_invoice_it_issues_itself() {
    let own = |xml: &str| ordinary().replace("<cbc:InvoiceTypeCode>380</cbc:InvoiceTypeCode>", xml);
    let code = own("<cbc:InvoiceTypeCode>389</cbc:InvoiceTypeCode>");
    let prints = [
        own("<cbc:ProfileID>urn:fdc:peppol.eu:2017:poacc:selfbilling:01:1.0</cbc:ProfileID>"),
        // Only the note of the invoice says it.
        format!("{code}<cbc:Note>vyhotovenie faktúry odberateľom</cbc:Note>"),
        code,
    ]
    .map(|body| slovak(Document::Invoice, &body));
    let signed = format!("Vyhotovil: Ján Veľký |{}|\nPečiatka a podpis odberateľa:", "_".repeat(36));
    assert_eq!(
        answers(&prints, &lines_with(&["yhotovenie faktúry", "Vyhotovil", "Pečiatka"])).await,
        ["", "vyhotovenie faktúry odberateľom\n", ""].map(|note| format!("{note}{signed}"))
    );
}

#[tokio::test]
#[serial_test::serial]
async fn a_correction_names_its_original_and_misses_it_when_absent() {
    let corrected = ordinary().replace(">380<", ">384<");
    let prints = [corrected.clone(), format!("{corrected}{REFERENCE}")].map(|body| slovak(Document::Invoice, &body));
    assert_eq!(answers(&prints, GAPS).await, ["číslo pôvodnej faktúry", ""]);
    assert_eq!(answers(&prints, &lines_with(&["K faktúre"])).await, ["", "K faktúre č.: 2600009 zo dňa 01-12-26"]);
}

#[tokio::test]
#[serial_test::serial]
async fn the_dates_stand_for_themselves() {
    let issued = |day: &str| format!("<cbc:IssueDate>{day}</cbc:IssueDate>");
    let due = "<cbc:DueDate>2027-01-19</cbc:DueDate>";
    let advance = "<cbc:InvoiceTypeCode>386</cbc:InvoiceTypeCode><cbc:TaxPointDate>2027-01-03</cbc:TaxPointDate>";
    let cases = [
        // The day of issue never stands in for the tax point, and a time zone is not printed.
        (issued("2027-01-05+01:00"), "Predávajúci: IČO: Daňová povinnosť :\nDIČ: Dátum vyhotovenia:05-01-27 Splatná"),
        (due.to_owned(), "Predávajúci: IČO: Daňová povinnosť :\nDIČ: Dátum vyhotovenia: Splatná"),
        (issued("2027-01-18") + due, "Predávajúci: IČO: Daňová povinnosť :\nDIČ: Dátum vyhotovenia:18-01-27 Splatná 1 deň"),
        (issued("2027-01-16") + due, "Predávajúci: IČO: Daňová povinnosť :\nDIČ: Dátum vyhotovenia:16-01-27 Splatná 3 dni"),
        (issued("2027-01-19") + due, "Predávajúci: IČO: Daňová povinnosť :\nDIČ: Dátum vyhotovenia:19-01-27 Splatná 0 dní"),
        // Many days come closer to their word, even more push the label away.
        (issued("2026-09-01") + due, "Predávajúci: IČO: Daňová povinnosť :\nDIČ: Dátum vyhotovenia:01-09-26 Splatná 140dní"),
        (issued("2021-01-19") + due, "Predávajúci: IČO: Daňová povinnosť :\nDIČ: Dátum vyhotovenia:19-01-21 2191 dní"),
        (advance.to_owned(), "Predávajúci: IČO: Daňová povinnosť :03-01-27\nDIČ: Dátum vyhotovenia: Splatná"),
    ];
    let prints = cases.each_ref().map(|(body, _)| slovak(Document::Invoice, body));
    let expected = cases.each_ref().map(|(_, lines)| *lines);
    assert_eq!(answers(&prints, &lines_with(&["Daňová", "vyhotovenia"])).await, expected);

    // The delivery never stands in for the tax point, nor the tax point for anything else.
    let delivery = "<cac:Delivery><cbc:ActualDeliveryDate>2027-01-04</cbc:ActualDeliveryDate></cac:Delivery>";
    let prints = [delivery, advance].map(|body| slovak(Document::Invoice, body));
    assert_eq!(
        answers(&prints, &lines_with(&["Daňová", "dodania", "03-01-27"])).await,
        [
            "Predávajúci: IČO: Daňová povinnosť :\nIČ DPH: Dátum dodania :04-01-27",
            "Predávajúci: IČO: Daňová povinnosť :03-01-27",
        ]
    );
}

#[tokio::test]
#[serial_test::serial]
async fn both_tax_numbers_come_from_the_xml_alone() {
    let party = |role: &str, inside: &str| format!("<cac:{role}><cac:Party>{inside}</cac:Party></cac:{role}>");
    let (seller, buyer) = ("AccountingSupplierParty", "AccountingCustomerParty");
    let endpoint = |scheme: &str, id: &str| format!(r#"<cbc:EndpointID schemeID="{scheme}">{id}</cbc:EndpointID>"#);
    let number = "<cac:PartyTaxScheme><cbc:CompanyID>2120000773</cbc:CompanyID><cac:TaxScheme><cbc:ID>TAX</cbc:ID></cac:TaxScheme></cac:PartyTaxScheme>";
    let cases = [
        // The element of the seller stands before its electronic address.
        (party(seller, &(endpoint("0245", "2120000774") + number)) + &party(buyer, &endpoint("0245", "2020123456")), "2120000773|2020123456,"),
        (party(seller, &endpoint("0245", "2120000774")), "2120000774|"),
        // An address of another scheme is no DIČ, and Peppol has no such element for the buyer.
        (party(seller, &endpoint("0088", "9501101530003")) + &party(buyer, &endpoint("0088", "9501101530003")), "|"),
        (party(buyer, number), "|"),
    ];
    let numbers = r#"lay-out(data).pages.flatten().filter(line => line.contains("DIČ:"))
        .map(line => line.match(regex("DIČ:(\\d*,?)")).captures.first()).join("|", default: "")"#;
    let expected = cases.each_ref().map(|(_, numbers)| *numbers);
    for document in DOCUMENTS {
        let prints = cases.each_ref().map(|(body, _)| slovak(document, body));
        assert_eq!(answers(&prints, numbers).await, expected, "{document:?}");
    }
}

#[tokio::test]
#[serial_test::serial]
async fn the_seller_names_every_account_the_payee_and_its_country_abroad() {
    let account = |id: &str, more: &str| {
        format!("<cac:PaymentMeans><cac:PayeeFinancialAccount><cbc:ID>{id}</cbc:ID>{more}</cac:PayeeFinancialAccount></cac:PaymentMeans>")
    };
    let details = "<cbc:Name>Predajca, s.r.o.</cbc:Name><cac:FinancialInstitutionBranch><cbc:ID>TATRSKBX</cbc:ID></cac:FinancialInstitutionBranch>";
    let country = |role: &str, code: &str| {
        format!("<cac:{role}><cac:Party><cac:PostalAddress><cac:Country><cbc:IdentificationCode>{code}</cbc:IdentificationCode></cac:Country></cac:PostalAddress></cac:Party></cac:{role}>")
    };
    let body = [
        account("SK31 1200 0000 1987 4263 7541", details),
        account("sk3112000000198742637541", ""),
        account("1234567890", "<cbc:Name>Druhá</cbc:Name>"),
        country("AccountingSupplierParty", "SK"),
        country("AccountingCustomerParty", "CZ"),
        "<cac:PayeeParty><cac:PartyName><cbc:Name>Faktoring</cbc:Name></cac:PartyName></cac:PayeeParty>".into(),
    ]
    .concat();
    let print = slovak(Document::Invoice, &body);
    assert_eq!(print.1["einvoice_accounts"].as_array().unwrap().len(), 3);
    // The XML names the holder of the account and no bank.
    let first = &print.1["einvoice_accounts"][0]["einvoice_accounts"];
    assert_eq!(first["Account name"], "Predajca, s.r.o.");
    assert!(first.get("Bank name").is_none());
    assert_eq!(
        answers(&[print], &lines_with(&["sídlo", "Príjemca", "CZ", "úhrady"])).await,
        ["sídlo: SK\nPríjemca platby: Faktoring\nCZ | CZ"]
    );
    // The holder stands beside its own account.
    for document in [Document::Invoice, Document::Proforma] {
        assert_eq!(
            answers(&[slovak(document, &body)], &lines_with(&["majiteľ", "banka", "IBAN", "BIC"])).await,
            ["majiteľ účtu: Predajca, s.r.o.\nč. účtu-IBAN: SK31 1200 0000 1987 4263 7541, BIC: TATRSKBX\n\
              č. účtu-IBAN: SK31 1200 0000 1987 4263 7541\nmajiteľ účtu: Druhá, č. účtu-IBAN: 1234567890"],
            "{document:?}"
        );
    }

    let method = |code: &str| format!("<cac:PaymentMeans><cbc:PaymentMeansCode>{code}</cbc:PaymentMeansCode></cac:PaymentMeans>");
    let methods = [
        (method("10"), "HOTOVOSŤ"),
        (method("30"), "PREVOD"),
        (method("48"), "KARTA"),
        (method("49"), "INKASO"),
        (method("58"), "PREVOD"),
        (method("10") + &method("54") + &method("48"), "HOTOVOSŤ, KARTA"),
    ];
    let prints = methods.each_ref().map(|(body, _)| slovak(Document::Invoice, body));
    let expected = methods.each_ref().map(|(_, name)| format!("Objednávka: spôsob úhrady: {name}"));
    assert_eq!(answers(&prints, &lines_with(&["úhrady"])).await, expected);
    // An account alone says nothing about the method.
    for document in [Document::Invoice, Document::Proforma] {
        let print = slovak(document, &account("SK3112000000198742637541", ""));
        assert_eq!(answers(&[print], &lines_with(&["úhrady"])).await, [""], "{document:?}");
    }
}

#[tokio::test]
#[serial_test::serial]
async fn the_payment_is_the_text_of_the_xml_or_a_word_for_the_code_alone() {
    let method = |code: &str, name: &str| {
        format!("<cac:PaymentMeans><cbc:PaymentMeansCode{name}>{code}</cbc:PaymentMeansCode></cac:PaymentMeans>")
    };
    let delivery = r#" name="Dobierka GLS""#;
    let cases = [
        // The text is printed exactly as it is written, whatever the code says.
        (method("10", delivery), "Dobierka GLS"),
        (method("97", r#" name="Zápočet faktúry 2026-015""#), "Zápočet faktúry 2026-015"),
        (method("", delivery), "Dobierka GLS"),
        (method("10", delivery) + &method("30", ""), "Dobierka GLS, PREVOD"),
        (method("30", r#" name="""#), "PREVOD"),
        (method("10", ""), "HOTOVOSŤ"),
        (method("30", ""), "PREVOD"),
        (method("42", ""), "PREVOD"),
        (method("48", ""), "KARTA"),
        (method("49", ""), "INKASO"),
        (method("54", ""), "KARTA"),
        (method("55", ""), "KARTA"),
        (method("58", ""), "PREVOD"),
        (method("59", ""), "INKASO"),
        (method("97", ""), "ZÁPOČET"),
        // A code without a word is printed as it is, also the one of an undefined method.
        (method("20", ""), "20"),
        (method("1", ""), "1"),
        (method("1", delivery), "Dobierka GLS"),
        (method("", ""), ""),
    ];
    let words = r#"payment-words(wording(data), list(data, "einvoice_accounts"))"#;
    let expected = cases.each_ref().map(|(_, printed)| *printed);
    for document in [Document::Invoice, Document::Proforma] {
        let prints = cases.each_ref().map(|(body, _)| slovak(document, body));
        assert_eq!(answers(&prints, words).await, expected, "{document:?}");
        let printed = [slovak(document, &method("10", delivery))];
        assert_eq!(
            answers(&printed, &lines_with(&["úhrady"])).await,
            ["Objednávka: spôsob úhrady: Dobierka GLS"],
            "{document:?}"
        );
        let offsets = LANGUAGES.map(|language| standard_print(document, language, "Invoice", &method("97", "")));
        assert_eq!(answers(&offsets, words).await, ["OFFSET", "ZÁPOČET", "ZÁPOČET", "BESZÁMÍTÁS"], "{document:?}");
    }
}

#[tokio::test]
#[serial_test::serial]
async fn the_invoice_and_the_proforma_list_their_attachments_by_name() {
    let labels = ["Prílohy", "Přílohy", "Mellékletek", "Attachments"];
    let attached = format!("{}{ATTACHMENTS}{OTHER_REFERENCES}", ordinary());
    // Without an attachment there is no label either.
    let none = [ordinary(), format!("{}{OTHER_REFERENCES}", ordinary())];
    let name = format!("{}-{}.pdf", "a".repeat(60), "b".repeat(20));
    let long = format!("{}{}", ordinary(), ATTACHMENTS.replace("Cenník jar 2027.pdf", &name));
    for document in [Document::Invoice, Document::Proforma] {
        let languages = [Language::Slovak, Language::Czech, Language::Hungarian, Language::English];
        let prints = languages.map(|language| standard_print(document, language, "Invoice", &attached));
        assert_eq!(
            answers(&prints, &lines_with(&labels)).await,
            labels.map(|label| format!("{label}: Cenník jar 2027.pdf (Ceny), P-2 (https://example.com/slip)")),
            "{document:?}"
        );
        let prints = none.each_ref().map(|body| slovak(document, body));
        // The project has a label of its own.
        assert_eq!(answers(&prints, &lines_with(&[labels[0], "MERAC", "PROJEKT"])).await, ["", "Projekt: PROJEKT-1"], "{document:?}");

        // A name too long for its line breaks behind the hyphen.
        let lines = printed_lines(document, Language::Slovak, &long).await;
        let expected = ["Prílohy:".to_owned(), format!("{}-", "a".repeat(60)), format!("{}.pdf (Ceny), P-2 (https://example.com/slip)", "b".repeat(20))];
        assert!(lines.windows(3).any(|found| found == expected), "{document:?}\n{}", lines.join("\n"));
    }
    let delivery_note = [slovak(Document::DeliveryNote, &attached)];
    assert_eq!(answers(&delivery_note, &lines_with(&[labels[0], "Cenník"])).await, [""]);
}

#[tokio::test]
#[serial_test::serial]
async fn everything_else_about_an_item_stands_below_its_name() {
    let words = lines_with(&["Čaj", "Sypaný", "Balenie", "Farba", "Obdobie", "Krehké", "Zľava", "EAN", "zákazníka"]);
    let codes = "EAN: 8586000000017, Colný kód: 09024000, Krajina pôvodu: LK\nKód tovaru u zákazníka: T-77, Riadok objednávky: 10";
    // The amount of the line stands below the count.
    let priced = format!(
        "5 Čaj 7 05/2028 KG 500.125/100 1.5\nSypaný 6.00\nBalenie: 2 ks\nFarba: zelená\nObdobie: 01-01-27 / 31-01-27\nKrehké\n\
         Zľava, Vernosť: -1.50\n{codes}"
    );
    for document in [Document::Invoice, Document::Proforma] {
        assert_eq!(answers(&[slovak(document, RICH_LINE)], &words).await, [priced.as_str()], "{document:?}");
    }
    // A delivery note says nothing about the price and the period it is for.
    assert_eq!(
        answers(&[slovak(Document::DeliveryNote, RICH_LINE)], &words).await,
        [format!("Čaj 7 05/2028 KG 1.5\nSypaný\nBalenie: 2 ks\nFarba: zelená\nKrehké\n{codes}")]
    );
    let units = [("H87", "KS"), ("MLT", "ML"), ("HUR", "HOD"), ("MON", "MES"), ("SET", "SADA"), ("XBX", "KRAB"), ("KWH", "KWH"), ("XYZ", "XYZ")];
    let prints = units.map(|(code, _)| slovak(Document::Invoice, &LINE.replace("C62", code)));
    let expected = units.map(|(_, unit)| format!("8571 23 Čaj {unit} 5.00 2"));
    assert_eq!(answers(&prints, &lines_with(&["Čaj"])).await, expected);
}

#[tokio::test]
#[serial_test::serial]
async fn every_property_but_the_first_batch_and_expiry_stands_below_its_item() {
    let property = |(name, value): (&str, &str)| {
        format!("<cac:AdditionalItemProperty><cbc:Name>{name}</cbc:Name><cbc:Value>{value}</cbc:Value></cac:AdditionalItemProperty>")
    };
    let herbs = |count: usize| vec!["bylinka"; count].join(" ");
    let long = herbs(12);
    let properties = [
        ("Balenie", "2 ks"),
        ("Šarža", "7"),
        ("Šarža", "8"),
        ("Expirácia", "05/2028"),
        ("Expirácia", "06/2028"),
        ("Zloženie", long.as_str()),
    ]
    .map(property)
    .concat();
    let line = LINE.replace("</cac:Item>", &format!("{properties}</cac:Item>"));
    // They keep the order of the XML, and a long one goes on below itself.
    let below = format!("Balenie: 2 ks\nŠarža: 8\nExpirácia: 06/2028\nZloženie: {}\n{}", herbs(7), herbs(5));
    let words = lines_with(&["Tovar", "Čaj", "Balenie", "Šarža", "Expirácia", "bylinka"]);
    for document in DOCUMENTS {
        // The column of the unit has nothing but the unit.
        let table = match document {
            Document::DeliveryNote => "KÓD Tovar Šarža EXP MJ Počet\n8571 Čaj 7 05/2028 KS 2",
            _ => "DPH Tovar Šarža EXP MJ JCzaMJ Počet\n8571 23 Čaj 7 05/2028 KS 5.00 2",
        };
        assert_eq!(answers(&[slovak(document, &line)], &words).await, [format!("{table}\n{below}")], "{document:?}");
    }
}

#[tokio::test]
#[serial_test::serial]
async fn the_amount_of_a_line_stands_below_its_count_and_moves_nothing() {
    let amount = |amount: &str| {
        let written = format!(r#"</cbc:InvoicedQuantity><cbc:LineExtensionAmount currencyID="EUR">{amount}</cbc:LineExtensionAmount>"#);
        LINE.replace("</cbc:InvoicedQuantity>", &written)
    };
    let form = [
        "    DPH Tovar                  Šarža                MJ        JCzaMJ  Počet",
        "      %                                                       bezDPH  Spolu",
        "",
        "8571 23 Čaj                                         KS          5.00      2",
        "                                                                      10.00",
        "8571 23 Čaj                                         KS          5.00      2",
        "                                                                 1234567.89",
    ];
    for document in [Document::Invoice, Document::Proforma] {
        let lines = printed_lines(document, Language::Slovak, &(amount("10") + &amount("1234567.89"))).await;
        assert!(lines.windows(form.len()).any(|found| found == form), "{document:?}\n{}", lines.join("\n"));
    }
    let delivery_note = printed_lines(Document::DeliveryNote, Language::Slovak, &amount("10")).await;
    hides(&delivery_note, &["10.00", "Spolu"]);

    // Beside a text without room for both the amount gets its own line.
    let text = "Zelený čaj z vysokohorských záhrad na juhu ostrova, ručne zbieraný";
    let described = amount("10").replace("<cbc:Name>Čaj", &format!("<cbc:Description>{text}</cbc:Description><cbc:Name>Čaj"));
    let lines = printed_lines(Document::Invoice, Language::Slovak, &described).await;
    let expected = [format!("{:>75}", "10.00"), format!("        {text}")];
    assert!(lines.windows(2).any(|found| found == expected), "{}", lines.join("\n"));
}

#[tokio::test]
#[serial_test::serial]
async fn an_item_names_its_unusual_category_of_vat_and_the_list_of_its_code() {
    let category = |code: &str| LINE.replace("<cbc:ID>S</cbc:ID>", &format!("<cbc:ID>{code}</cbc:ID>"));
    let code = |list: &str| {
        let code = format!(r#"<cac:CommodityClassification><cbc:ItemClassificationCode listID="{list}">0902</cbc:ItemClassificationCode></cac:CommodityClassification>"#);
        LINE.replace("</cac:Item>", &format!("{code}</cac:Item>"))
    };
    let bodies = [category("S"), category("AE"), category("O"), code("TSP"), code("HS"), code("STI")];
    let codes = ["Colný kód: 0902", "Colný kód: 0902", "Kód STI: 0902"];
    for document in DOCUMENTS {
        // A delivery note says nothing about the VAT.
        let categories = match document {
            Document::DeliveryNote => ["", "", ""],
            _ => ["", "Kategória DPH: AE", "Kategória DPH: O"],
        };
        let prints = bodies.each_ref().map(|body| slovak(document, body));
        assert_eq!(
            answers(&prints, &lines_with(&["Kategória", "0902"])).await,
            [categories, codes].concat(),
            "{document:?}"
        );
    }
}

#[tokio::test]
#[serial_test::serial]
async fn a_long_batch_number_stays_whole_beside_a_long_name() {
    let batch = "KOL-2027-000123456789";
    let line = LINE.replace("Čaj", "Káva zrnková arabica výberová z Kolumbie, balená vo vrecku").replace(
        "</cac:Item>",
        &format!("<cac:AdditionalItemProperty><cbc:Name>Šarža</cbc:Name><cbc:Value>{batch}</cbc:Value></cac:AdditionalItemProperty></cac:Item>"),
    );
    for document in DOCUMENTS {
        let whole = format!("repr(lay-out(data).pages.flatten().any(line => line.contains({batch:?})))");
        assert_eq!(answers(&[slovak(document, &line)], &whole).await, ["true"], "{document:?}");
    }
}

#[tokio::test]
#[serial_test::serial]
async fn the_vat_recap_goes_by_rate_and_prints_only_the_reasons_of_the_xml() {
    let reason = "<cbc:TaxExemptionReason>§ 43 zákona</cbc:TaxExemptionReason>";
    let code = |code: &str| format!("<cbc:TaxExemptionReasonCode>{code}</cbc:TaxExemptionReasonCode>");
    let rows = [
        subtotal("S", "23", ("10", "2.3"), ""),
        subtotal("AE", "0", ("4", "0"), "<cbc:TaxExemptionReason>PRENESENIE daňovej povinnosti</cbc:TaxExemptionReason>"),
        subtotal("K", "0.00", ("3", "0"), &(code("VATEX-EU-IC") + reason)),
        subtotal("E", "0", ("1", "0"), &code("VATEX-EU-132")),
        subtotal("S", "5", ("20", "1"), ""),
    ]
    .concat();
    let prints = [
        taxes("3.3", &rows),
        taxes("0", &subtotal("AE", "0", ("10", "0"), "")),
        taxes("0", &subtotal("E", "0", ("10", "0"), "")),
    ]
    .map(|taxes| slovak(Document::Invoice, &full(&taxes)));
    assert_eq!(
        answers(&prints, &lines_with(&["%", "povinnosti", "§ 43", "VATEX", "oslobodené"])).await,
        [
            "% bezDPH\nPRENESENIE daňovej povinnosti\nVATEX-EU-IC: § 43 zákona\nVATEX-EU-132\n\
             0% AE 4.00 0.00\n0% K 3.00 0.00\n0% E 1.00 0.00\n5% 20.00 1.00\n23% 10.00 2.30",
            // Without a reason in the XML nothing is said about it.
            "% bezDPH\n0% AE 10.00 0.00",
            "% bezDPH\n0% E 10.00 0.00",
        ]
    );
    // Reverse charge and a delivery to the EU need the VAT number of the buyer.
    assert_eq!(answers(&prints, GAPS).await, ["IČ DPH kupujúceho", "IČ DPH kupujúceho", "dôvod oslobodenia od dane"]);
}

#[tokio::test]
#[serial_test::serial]
async fn a_seller_without_vat_misses_nothing_about_it_and_gets_no_sentence() {
    let number = "<cac:PartyTaxScheme><cbc:CompanyID>SK2120000773</cbc:CompanyID><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:PartyTaxScheme>";
    let line = LINE.replace("<cbc:ID>S</cbc:ID><cbc:Percent>23.00</cbc:Percent>", "<cbc:ID>O</cbc:ID>");
    let taxed = full(&taxes("0", &subtotal("O", "", ("12.3", "0"), ""))).replace(LINE, &line);
    let prints = [taxed.replace(number, ""), taxed].map(|body| slovak(Document::Invoice, &body));
    assert_eq!(
        answers(&prints, &lines_with(&["platiteľom", "predmetom", "Základ", "Spolu"])).await,
        [
            "Spolu 10.00",
            // A payer can still sell something the VAT does not concern.
            "Základ DPH\nSpolu 10.00 0.00\nSpolu s DPH 12.30",
        ]
    );
    assert_eq!(answers(&prints, GAPS).await, ["", ""]);
}

#[tokio::test]
#[serial_test::serial]
async fn an_invoice_in_another_currency_repeats_its_tax_in_euros() {
    let foreign = ordinary()
        .replace(">EUR</cbc:DocumentCurrencyCode>", ">CZK</cbc:DocumentCurrencyCode>")
        .replace(r#"currencyID="EUR""#, r#"currencyID="CZK""#);
    let repeated = |currency: &str| {
        format!(r#"{foreign}<cac:TaxTotal><cbc:TaxAmount currencyID="{currency}">0.1</cbc:TaxAmount></cac:TaxTotal>"#)
    };
    let prints = [foreign.clone(), repeated("USD"), repeated("EUR")].map(|body| slovak(Document::Invoice, &body));
    let expected = |euros: &str| {
        format!("Predávajúci: IČO: 12345678 Daňová povinnosť :03-01-27 Mena: CZK\nDPH v EUR{euros}\n| K úhrade 12.30 CZK |")
    };
    assert_eq!(
        answers(&prints, &lines_with(&["Mena", "v EUR", "K úhrade"])).await,
        [expected(""), expected(""), expected(" 0.10 EUR")]
    );
    assert_eq!(answers(&prints, GAPS).await, ["DPH v EUR", "DPH v EUR", ""]);
}

#[tokio::test]
#[serial_test::serial]
async fn discounts_stand_above_the_vat_base_and_carry_one_minus() {
    let prints = ["5", "-5"].map(|written| slovak(Document::Invoice, &prepaid(written)));
    let summary = "Zľava, Akcia -2.00\nPríplatok 3.50\nZáklad DPH\n23% 10.00 2.30\nSpolu 10.00 2.30\nSpolu s DPH 12.30\n\
        Preddavok -5.00\nZaokrúhlenie -0.01";
    let words = ["Zľava", "Príplatok", "Základ", "23%", "Spolu", "Preddavok", "Zaokrúhlenie"];
    assert_eq!(answers(&prints, &lines_with(&words)).await, [summary, summary]);
}

#[tokio::test]
#[serial_test::serial]
async fn a_proforma_asks_for_the_money_and_names_no_amount_of_tax() {
    let lines = printed_lines(Document::Proforma, Language::Slovak, &prepaid("5")).await;
    let cleaned: Vec<_> = lines.iter().map(|line| line.split_whitespace().collect::<Vec<_>>().join(" ")).collect();
    let expected = [
        "PREDFAKTÚRA č.: 2700001 VS :2700001",
        "Predávajúci: IČO: 12345678 Dátum vyhotovenia:05-01-27",
        "DIČ:2120000773 Splatná do :19-01-27 14 dní",
        "IČ DPH:SK2120000773 Plánované dodanie:04-01-27",
        "Objednávka: OBJ-1 spôsob úhrady: PREVOD",
        "Zľava, Akcia -2.00",
        "Príplatok 3.50",
        "Spolu bez DPH 10.00",
        "Preddavok -5.00",
        "Zaokrúhlenie -0.01",
        "| K úhrade 12.30 EUR |",
    ];
    // Everything stands there once, in this order.
    let found: Vec<_> = cleaned.iter().map(String::as_str).filter(|line| expected.contains(line)).collect();
    assert_eq!(found, expected, "{}", lines.join("\n"));
    hides(&lines, &[" 2.30", "Základ", "Spolu s DPH", "eFaktúra", "Dodací list", "daňový doklad", "vystavíme", "vrátane DPH"]);

    let prints = [">380<", ">386<", ">381<"].map(|code| slovak(Document::Proforma, &ordinary().replace(">380<", code)));
    let wrong = "bežná faktúra ako podklad";
    assert_eq!(answers(&prints, GAPS).await, ["", wrong, wrong]);
}

#[tokio::test]
#[serial_test::serial]
async fn every_document_names_our_order_and_the_one_of_the_customer() {
    let cases = [
        ("<cbc:ID>PO-1</cbc:ID><cbc:SalesOrderID>SO-1</cbc:SalesOrderID>", " SO-1/PO-1"),
        ("<cbc:ID>N/A</cbc:ID><cbc:SalesOrderID>SO-1</cbc:SalesOrderID>", " SO-1/N/A"),
        ("<cbc:SalesOrderID>SO-1</cbc:SalesOrderID>", " SO-1"),
        ("<cbc:ID>PO-1</cbc:ID>", " PO-1"),
        ("", ""),
    ];
    for document in DOCUMENTS {
        // Only the invoice names its delivery note beside the order.
        let beside = match document {
            Document::Invoice => " Dodací list: DL-7 spôsob úhrady: PREVOD",
            Document::Proforma => " spôsob úhrady: PREVOD",
            _ => "",
        };
        let prints = cases.map(|(reference, _)| slovak(document, &ordered(reference)));
        let expected = cases.map(|(_, order)| format!("Objednávka:{order}{beside}"));
        assert_eq!(answers(&prints, &lines_with(&["Objednávka"])).await, expected, "{document:?}");
    }
}

#[tokio::test]
#[serial_test::serial]
async fn long_order_numbers_stay_beside_the_payment() {
    let short = ordered("<cbc:ID>PO-4500012345</cbc:ID><cbc:SalesOrderID>ZAK-2027-000123</cbc:SalesOrderID>");
    let long = ordered(
        "<cbc:ID>4500012345000000000000000000</cbc:ID><cbc:SalesOrderID>ZAK-2027-00000000000000000123</cbc:SalesOrderID>",
    );
    let beside_payment = |order: &str| format!("{order:<45}spôsob úhrady: PREVOD");
    for document in [Document::Invoice, Document::Proforma] {
        for (body, expected) in [
            (&short, vec![beside_payment("Objednávka: ZAK-2027-000123/PO-4500012345")]),
            // Too long for its place, so it breaks behind the slash.
            (
                &long,
                vec![
                    beside_payment("Objednávka:"),
                    "ZAK-2027-00000000000000000123/".to_owned(),
                    "4500012345000000000000000000".to_owned(),
                ],
            ),
        ] {
            let lines = printed_lines(document, Language::Slovak, body).await;
            assert!(
                lines.windows(expected.len()).any(|found| found == expected.as_slice()),
                "{document:?}\n{}",
                lines.join("\n")
            );
        }
    }
}

#[tokio::test]
#[serial_test::serial]
async fn a_delivery_note_carries_no_price_and_a_place_for_the_driver() {
    let body = format!("{}{RICH_LINE}<cbc:Note>Tajná poznámka</cbc:Note>", prepaid("5"));
    let lines = printed_lines(Document::DeliveryNote, Language::Slovak, &body).await;
    shows(&lines, &[
        "DODACÍ LIST č.: DL-7  Faktúra č.: 2700001",
        "Dodávateľ :      IČO:  12345678   Dátum dodania    :04-01-27",
        "Poštová adresa odberateľa:",
        "KÓD   Tovar                         Šarža                EXP      MJ  Počet",
        "Objednávka: OBJ-1",
        "Viditeľné vady a chýbajúce kusy:",
        "Odovzdal:                               Prevzal:",
        "(meno, podpis)                          (meno paličkovým písmom, podpis)",
        "EČ vozidla: ______________              Dátum prevzatia: _________________",
        "Vodič: ___________________              Miesto prevzatia: ________________",
        "Podpis vodiča: ___________",
    ]);
    hides(
        &lines,
        &["EUR", "IBAN", "SK31", "Tajná", "VS :", "5.00", "6.00", "12.30", "500.125", "%", "Zľava", "Základ", "Spolu", "K úhrade", "eFaktúra", "prevzatý"],
    );
    assert_eq!(answers(&[slovak(Document::DeliveryNote, &ordinary())], GAPS).await, [""]);

    // The number of the invoice stays the number of the invoice.
    let own = "<cac:DespatchDocumentReference><cbc:ID>DL-7</cbc:ID></cac:DespatchDocumentReference>";
    let unnumbered = [slovak(Document::DeliveryNote, &ordinary().replace(own, ""))];
    assert_eq!(answers(&unnumbered, GAPS).await, ["číslo dodacieho listu"]);
    assert_eq!(answers(&unnumbered, &lines_with(&["DODACÍ LIST"])).await, ["DODACÍ LIST č.: Faktúra č.: 2700001"]);
}

/// What a draft with nothing in it still needs, by the keys of the wording.
const DRAFT: [(Document, &[&str]); 3] = [
    (
        Document::Invoice,
        &[
            "invoice-number", "seller-name", "buyer-name", "issued", "due", "base", "tax", "payable", "lines", "recap",
            "seller-address", "buyer-address", "seller-vat", "delivered", "type-code",
        ],
    ),
    (
        Document::Proforma,
        &[
            "proforma-number", "seller-name", "seller-address", "buyer-name", "buyer-address", "issued", "due", "payable",
            "iban", "reference", "proforma-lines",
        ],
    ),
    (
        Document::DeliveryNote,
        &[
            "delivery-note-number", "supplier-name", "supplier-address", "customer-name", "delivery-address", "delivered",
            "delivery-note-lines",
        ],
    ),
];

#[tokio::test]
#[serial_test::serial]
async fn an_empty_draft_prints_one_page_and_names_its_gaps_in_every_language() {
    for language in LANGUAGES {
        for (document, gaps) in DRAFT {
            let (source, data) = standard_print(document, language, "Invoice", "");
            assert!(!data.to_string().contains("standard-"), "{data}");
            let label = |key: &str| data["labels"][key].as_str().unwrap().to_owned();
            let gaps: Vec<_> = gaps.iter().map(|gap| label(&format!("missing-{gap}"))).collect();
            let warning = format!("{}: {}", label("missing"), gaps.join(", "));
            let printed = Printable::Typst(source, data).pdf("", Purpose::Preview).await.unwrap();
            assert_eq!((printed.pages, printed.warnings), (1, vec![warning]), "{document:?} {language:?}");
        }
    }
    let empty = crate::modules::xml::parse(&format!(
        r#"<Invoice xmlns:cac="{CAC}" xmlns:cbc="{CBC}"/>"#
    ))
    .unwrap();
    for (document, language) in [
        (Document::Unspecified, Language::Slovak),
        (Document::Invoice, Language::Unspecified),
    ] {
        assert!(standard::printable(document, language, &empty).is_err());
    }
}

#[tokio::test]
#[serial_test::serial]
async fn a_started_invoice_names_only_what_it_still_needs() {
    let account = "<cac:PayeeFinancialAccount><cbc:ID>SK3112000000198742637541</cbc:ID></cac:PayeeFinancialAccount>";
    let unpaid = ordinary().replace(account, "").replace("<cbc:DueDate>2027-01-19</cbc:DueDate>", "");
    let bare = ordinary().replace(LINE, "<cac:InvoiceLine/>");
    let prints = [
        unpaid.clone(),
        // Money goes back with a credit note, so it needs no due date and no account.
        unpaid.replace(">380<", ">381<"),
        bare,
    ]
    .map(|body| slovak(Document::Invoice, &body));
    assert_eq!(
        answers(&prints, GAPS).await,
        [
            "dátum splatnosti, IBAN",
            "číslo pôvodnej faktúry",
            "názov položky, množstvo položky, cena položky, sadzba DPH položky",
        ]
    );
}

#[tokio::test]
#[serial_test::serial]
async fn every_line_fits_the_75_columns_in_every_language() {
    let foreign = everything()
        .replace(">EUR</cbc:DocumentCurrencyCode>", ">CZK</cbc:DocumentCurrencyCode>")
        .replace(r#"currencyID="EUR""#, r#"currencyID="CZK""#)
        .replace(">380<", ">261<");
    let bodies = [String::new(), everything(), foreign];
    // The middle line of the buyer and the box around the total stay straight in every language.
    let straight = r#"lay-out(data).pages.flatten().filter(line => length-of(line) > width).join("\n", default: "")
        + repr(lay-out(data).pages.flatten().filter(line => line.contains("|")).map(line => line.clusters().position(letter => letter == "|")).dedup())"#;
    for language in LANGUAGES {
        for document in DOCUMENTS {
            let prints = bodies.each_ref().map(|body| standard_print(document, language, "Invoice", body));
            let columns = if document == Document::DeliveryNote { "(40,)" } else { "(40, 33)" };
            assert_eq!(answers(&prints, straight).await, [columns; 3], "{document:?} {language:?}");
        }
    }
}

#[tokio::test]
#[serial_test::serial]
async fn every_document_prints_the_numbers_of_the_xml() {
    let numbers = [
        "Referencia zákazníka: ODB-7, Zmluva: ZML-5, Projekt: PROJEKT-1",
        "Verejná zákazka: VO-9, Príjemka: PR-3, ID miesta dodania: 9501101530010",
    ];
    let payments = [
        "č. účtu-IBAN: SK31 1200 0000 1987 4263 7541, VS: 2700001",
        "VS: 2700002, mandát: MANDAT-1, inkaso z účtu: SK89 7500 0000 0000 1234 5671",
        "VS: 2700003, karta: VISA 1234, držiteľ karty: Ján Veľký",
        "SEPA ID veriteľa: SK70ZZZ70000000001",
        "Príjemca platby: Faktoring, ID príjemcu: 9501101530003",
        "IČO príjemcu: 35840773",
    ];
    for document in DOCUMENTS {
        let lines = printed_lines(document, Language::Slovak, &everything()).await;
        shows(&lines, &numbers);
        if document == Document::DeliveryNote {
            hides(&lines, &["VS", "MANDAT", "VISA", "SEPA", "Faktoring", "príjemcu"]);
        } else {
            shows(&lines, &payments);
        }
        // An invoice without them has no labels for them either.
        let ordinary = printed_lines(document, Language::Slovak, &ordinary()).await;
        hides(
            &ordinary,
            &[
                "Referencia", "Zmluva", "Projekt", "zákazka", "Príjemka", "ID miesta", "mandát", "inkaso", "karta", "karty",
                "SEPA", "príjemcu", "EAN", "Colný", "Krajina", "u zákazníka", "Riadok", "Kategória",
            ],
        );
    }
}

#[tokio::test]
#[serial_test::serial]
async fn every_value_of_the_xml_fits_its_line_in_every_language() {
    let everywhere = [
        "ODB-7", "ZML-5", "PROJEKT-1", "VO-9", "PR-3", "9501101530010", "8586000000017", "09024000", ": LK", "T-77", ": 10", "2 ks",
    ];
    let paid = [
        "SK31 1200 0000 1987 4263 7541", "2700002", "MANDAT-1", "SK89 7500 0000 0000 1234 5671", "2700003", "VISA 1234", "Ján Veľký",
        "SK70ZZZ70000000001", "Faktoring", "9501101530003", "35840773", "Ceny", "https://example.com/slip", "6.00",
    ];
    for language in LANGUAGES {
        for document in DOCUMENTS {
            let lines = printed_lines(document, language, &everything()).await;
            shows(&lines, &everywhere);
            if document != Document::DeliveryNote {
                shows(&lines, &paid);
            }
            let long: Vec<_> = lines.iter().filter(|line| line.chars().count() > 75).collect();
            assert!(long.is_empty(), "{document:?} {language:?}: {long:?}");
        }
    }
}

#[tokio::test]
#[serial_test::serial]
async fn a_template_prints_the_same_slovak_without_its_labels() {
    let same = "repr((lay-out(data), missing(data)) == (lay-out(data + (labels: (:))), missing(data + (labels: (:)))))";
    for document in DOCUMENTS {
        let prints = [slovak(document, ""), slovak(document, &everything())];
        assert_eq!(answers(&prints, same).await, ["true", "true"], "{document:?}");
    }
}

#[tokio::test]
#[serial_test::serial]
async fn many_items_and_long_notes_go_on_over_the_pages() {
    let body = format!("{}{}", ordinary(), LINE.repeat(80));
    let lines = printed_lines(Document::Invoice, Language::Hungarian, &body).await;
    let pages = lines.iter().filter(|line| line.contains("SZÁMLA sz.: 2700001")).count();
    assert!(pages > 1);
    assert!(lines.iter().any(|line| line.ends_with(&format!("oldal {pages}/{pages}"))));
    assert_eq!(lines.iter().filter(|line| line.ends_with("folytatás a következő oldalon")).count(), pages - 1);
    assert_eq!(lines.iter().filter(|line| line.contains("Čaj")).count(), 81);

    let notes: String = (0..60).map(|i| format!("<cbc:Note>Poznámka {i}</cbc:Note>")).collect();
    let counted = r#"repr((lay-out(data).pages.len() > 1, lay-out(data).pages.flatten().filter(line => line.contains("Poznámka")).len()))"#;
    for document in [Document::Invoice, Document::Proforma] {
        let print = slovak(document, &format!("{}{notes}", ordinary()));
        assert_eq!(answers(&[print], counted).await, ["(true, 60)"], "{document:?}");
    }
}
