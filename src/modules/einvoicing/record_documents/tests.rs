//! Documents of an order, printed from the draft invoice that follows it.

use super::*;
use crate::modules::einvoicing::record_documents::standard;
use api::{DocumentLanguage as Language, StandardDocument as Document};
use serde_json::json;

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

const LANGUAGES: [Language; 4] = [
    Language::English,
    Language::Slovak,
    Language::Czech,
    Language::Hungarian,
];

/// The layout and the data of a standard document, from the XML of `body`.
fn standard_print(
    document: Document,
    language: Language,
    root: &str,
    body: &str,
) -> (String, serde_json::Value) {
    let xml = format!(r#"<{root} xmlns:cac="{CAC}" xmlns:cbc="{CBC}">{body}</{root}>"#);
    let invoice = crate::modules::xml::parse(&xml).unwrap();
    match standard::printable(document, language, &invoice).unwrap() {
        Printable::Typst(source, data) => (source, data),
        Printable::Text(..) => panic!("The standard documents are Typst"),
    }
}

fn data(document: Document, language: Language, body: &str) -> serde_json::Value {
    standard_print(document, language, "Invoice", body).1
}

fn slovak(body: &str) -> serde_json::Value {
    data(Document::Invoice, Language::Slovak, body)
}

/// The printed lines. The layout hands them over as warnings, six at a time.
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

/// A finished invoice. `tail` adds what a single test needs.
fn full(tail: &str) -> String {
    format!(
        r#"<cbc:ID>2700001</cbc:ID><cbc:IssueDate>2027-01-05</cbc:IssueDate><cbc:DueDate>2027-01-19</cbc:DueDate>
        <cbc:InvoiceTypeCode>380</cbc:InvoiceTypeCode><cbc:DocumentCurrencyCode>EUR</cbc:DocumentCurrencyCode>
        <cac:OrderReference><cbc:ID>OBJ-1</cbc:ID></cac:OrderReference>
        <cac:DespatchDocumentReference><cbc:ID>DL-7</cbc:ID></cac:DespatchDocumentReference>
        <cac:AccountingSupplierParty><cac:Party><cac:PostalAddress><cbc:StreetName>Moyzesova 3</cbc:StreetName><cbc:CityName>Bratislava</cbc:CityName>
        <cbc:PostalZone>81105</cbc:PostalZone><cac:Country><cbc:IdentificationCode>SK</cbc:IdentificationCode></cac:Country></cac:PostalAddress>
        <cac:PartyTaxScheme><cbc:CompanyID>SK2120000773</cbc:CompanyID><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:PartyTaxScheme>
        <cac:PartyTaxScheme><cbc:CompanyID>2120000773</cbc:CompanyID><cac:TaxScheme><cbc:ID>TAX</cbc:ID></cac:TaxScheme></cac:PartyTaxScheme>
        <cac:PartyLegalEntity><cbc:RegistrationName>Predajca, s.r.o.</cbc:RegistrationName><cbc:CompanyID>12345678</cbc:CompanyID>
        <cbc:CompanyLegalForm>OS Bratislava, oddiel Sro</cbc:CompanyLegalForm></cac:PartyLegalEntity>
        <cac:Contact><cbc:Name>Anna Malá</cbc:Name><cbc:Telephone>+421900111222</cbc:Telephone></cac:Contact></cac:Party></cac:AccountingSupplierParty>
        <cac:AccountingCustomerParty><cac:Party><cac:PostalAddress><cbc:StreetName>Horná 1</cbc:StreetName><cbc:CityName>Žilina</cbc:CityName>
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

#[test]
fn a_standard_invoice_says_what_the_xml_says_and_pads_its_money() {
    let invoice = slovak(&ordinary());
    assert_eq!(
        (&invoice["title"], &invoice["number"], &invoice["reference"]),
        (&json!("Faktúra"), &json!("2700001"), &json!("VS: 2700001"))
    );
    assert_eq!(
        invoice["seller"],
        json!({
            "label": "Predávajúci:",
            "company": "IČO: 12345678",
            "numbers": ["DIČ: 2120000773", "IČ DPH: SK2120000773"],
            "lines": [
                "sídlo: Predajca, s.r.o., Moyzesova 3, 81105 Bratislava",
                "OS Bratislava, oddiel Sro",
                "č. účtu-IBAN: SK31 1200 0000 1987 4263 7541",
                "tel. kontakt: +421900111222",
            ],
        })
    );
    assert_eq!(invoice["buyer"]["address"], json!(["Hotel", "Horná 1", "01001 Žilina"]));
    assert_eq!(
        invoice["facts"],
        json!([
            {"label": "Daňová povinnosť:", "date": "2027-01-04"},
            {"label": "Dátum vyhotovenia:", "date": "2027-01-05"},
            {"label": "Dátum dodania:", "date": "2027-01-04"},
        ])
    );
    assert_eq!(invoice["due"], json!({"text": "Splatná 14 dní", "until": "do", "date": "2027-01-19"}));
    assert_eq!(invoice["orders"], json!(["Objednávka: OBJ-1", "Dodací list: DL-7"]));
    assert_eq!(invoice["payment"], "spôsob úhrady: prevod");
    assert_eq!(
        invoice["items"],
        json!([{
            "code": "8571", "rate": "23", "texts": ["Čaj"], "period": null, "batch": "", "expiry": "",
            "unit": "ks", "price": "5.00", "count": "2",
        }])
    );
    assert!(invoice["columns"]["expiry"].is_null());
    assert_eq!(
        invoice["summary"],
        json!({
            "changes": [],
            "heads": ["Základ", "DPH"],
            "rows": [["23%", "10.00", "2.30"], ["Spolu", "10.00", "2.30"], ["Spolu s DPH", "12.30", ""]],
            "payable": {"label": "K úhrade", "amount": "12.30", "currency": "EUR"},
            "remark": "",
        })
    );
    assert_eq!(
        (&invoice["author"], &invoice["signature"]),
        (&json!("Vyhotovil: Anna Malá"), &json!("Pečiatka a podpis predávajúceho:"))
    );
    assert!(invoice["copy"].as_str().unwrap().starts_with("Ak bola táto faktúra odoslaná"));
    assert!(invoice["currency"] == "" && invoice["warning"].is_null(), "{}", invoice["warning"]);
}

#[test]
fn the_heading_names_the_kind_of_the_tax_document() {
    let titled = |code: &str, more: &str| {
        let body = format!("<cbc:InvoiceTypeCode>{code}</cbc:InvoiceTypeCode>{more}");
        slovak(&body)["title"].as_str().unwrap().to_owned()
    };
    let delivery = "<cac:Delivery><cbc:ActualDeliveryDate>2027-01-04</cbc:ActualDeliveryDate></cac:Delivery>";
    for (codes, more, title) in [
        (&["380", "389", "393"][..], "", "Faktúra"),
        (&["381", "261", "396"][..], "", "Dobropis"),
        (&["384"][..], "", "Opravná faktúra"),
        (&["80", "84", "383", "527"][..], "", "Ťarchopis"),
        (&["386", "388"][..], "", "Faktúra k platbe"),
        (&["388"][..], delivery, "Faktúra"),
    ] {
        for code in codes {
            assert_eq!(titled(code, more), title, "{code}");
        }
    }
    let credit = standard_print(Document::Invoice, Language::Slovak, "CreditNote", "").1;
    assert_eq!(
        (&credit["title"], &credit["summary"]["payable"]["label"]),
        (&json!("Dobropis"), &json!("Dobropis"))
    );
    assert!(credit["due"].is_null());
    // The box around the total has no room for the long Hungarian title.
    let credit = standard_print(Document::Invoice, Language::Hungarian, "CreditNote", "").1;
    assert_eq!(
        (&credit["title"], &credit["summary"]["payable"]["label"]),
        (&json!("Jóváíró számla"), &json!("Jóváírás"))
    );
    let paid = slovak("<cbc:InvoiceTypeCode>386</cbc:InvoiceTypeCode><cbc:TaxPointDate>2027-01-03</cbc:TaxPointDate>");
    assert_eq!(paid["facts"][0], json!({"label": "Platba prijatá:", "date": "2027-01-03"}));
}

#[test]
fn the_buyer_signs_an_invoice_it_issues_itself() {
    let phrase = "Vyhotovenie faktúry odberateľom.";
    for own in [
        "<cbc:ProfileID>urn:fdc:peppol.eu:2017:poacc:selfbilling:01:1.0</cbc:ProfileID>",
        "<cbc:InvoiceTypeCode>389</cbc:InvoiceTypeCode>",
    ] {
        let body = ordinary().replace("<cbc:InvoiceTypeCode>380</cbc:InvoiceTypeCode>", own);
        let invoice = slovak(&body);
        assert_eq!(invoice["notes"], json!([phrase]));
        assert_eq!(invoice["author"], "Vyhotovil: Ján Veľký");
        assert_eq!(invoice["signature"], "Pečiatka a podpis odberateľa:");
        // The note of the invoice already says it.
        let noted = slovak(&format!("{body}<cbc:Note>vyhotovenie faktúry odberateľom</cbc:Note>"));
        assert_eq!(noted["notes"], json!(["vyhotovenie faktúry odberateľom"]));
    }
}

#[test]
fn a_correction_names_its_original_and_misses_it_when_absent() {
    let body = ordinary().replace(">380<", ">384<");
    assert_eq!(slovak(&body)["warning"], "Chýbajú údaje: číslo pôvodnej faktúry");
    let reference = "<cac:BillingReference><cac:InvoiceDocumentReference><cbc:ID>2600009</cbc:ID><cbc:IssueDate>2026-12-01</cbc:IssueDate>\
        </cac:InvoiceDocumentReference></cac:BillingReference>";
    let named = slovak(&format!("{body}{reference}"));
    assert_eq!(named["originals"], json!([{"text": "K faktúre č.: 2600009", "date": "2026-12-01"}]));
    assert!(named["warning"].is_null());
}

#[test]
fn the_tax_point_is_never_the_issue_date_and_the_due_date_stands_alone() {
    let invoice = slovak("<cbc:IssueDate>2027-01-05</cbc:IssueDate>");
    assert_eq!(invoice["facts"][0], json!({"label": "Daňová povinnosť:", "date": ""}));
    let due = "<cac:PaymentMeans><cbc:PaymentDueDate>2027-01-19</cbc:PaymentDueDate></cac:PaymentMeans>";
    assert_eq!(slovak(due)["due"], json!({"text": "Splatná", "until": "do", "date": "2027-01-19"}));
    for (issued, text) in [("2027-01-18", "Splatná 1 deň"), ("2027-01-16", "Splatná 3 dni"), ("2027-01-19", "Splatná 0 dní")] {
        let body = format!("<cbc:IssueDate>{issued}</cbc:IssueDate>{due}");
        assert_eq!(slovak(&body)["due"]["text"], text);
    }
    // The time zone XML may add to a day is not printed.
    let zoned = slovak("<cbc:IssueDate>2027-01-05+01:00</cbc:IssueDate>");
    assert_eq!(zoned["facts"][1]["date"], "2027-01-05");
}

#[test]
fn the_seller_names_every_account_the_payee_and_its_country_abroad() {
    let account = |id: &str, more: &str| {
        format!("<cac:PaymentMeans><cac:PayeeFinancialAccount><cbc:ID>{id}</cbc:ID>{more}</cac:PayeeFinancialAccount></cac:PaymentMeans>")
    };
    let bank = "<cbc:Name>Tatra banka</cbc:Name><cac:FinancialInstitutionBranch><cbc:ID>TATRSKBX</cbc:ID></cac:FinancialInstitutionBranch>";
    let country = |role: &str, code: &str| {
        format!("<cac:{role}><cac:Party><cac:PostalAddress><cac:Country><cbc:IdentificationCode>{code}</cbc:IdentificationCode></cac:Country></cac:PostalAddress></cac:Party></cac:{role}>")
    };
    let body = [
        account("SK31 1200 0000 1987 4263 7541", bank),
        account("sk3112000000198742637541", ""),
        account("1234567890", ""),
        country("AccountingSupplierParty", "SK"),
        country("AccountingCustomerParty", "CZ"),
        "<cac:PayeeParty><cac:PartyName><cbc:Name>Faktoring</cbc:Name></cac:PartyName></cac:PayeeParty>".into(),
    ]
    .concat();
    let invoice = slovak(&body);
    assert_eq!(
        invoice["seller"]["lines"],
        json!([
            "sídlo: SK",
            "č. účtu-IBAN: SK31 1200 0000 1987 4263 7541, BIC: TATRSKBX, Tatra banka",
            "č. účtu-IBAN: 1234567890",
            "Príjemca platby: Faktoring",
        ])
    );
    assert_eq!(invoice["buyer"]["address"], json!(["CZ"]));
    // An account without a payment method is paid by transfer.
    assert_eq!(invoice["payment"], "spôsob úhrady: prevod");
    for (code, name) in [("10", "hotovosť"), ("30", "prevod"), ("48", "karta"), ("49", "inkaso"), ("58", "prevod")] {
        let body = format!("<cac:PaymentMeans><cbc:PaymentMeansCode>{code}</cbc:PaymentMeansCode></cac:PaymentMeans>");
        assert_eq!(slovak(&body)["payment"], format!("spôsob úhrady: {name}"));
    }
}

const RICH_LINE: &str = r#"<cac:InvoiceLine><cbc:Note>Krehké</cbc:Note><cbc:InvoicedQuantity unitCode="KGM">1.50</cbc:InvoicedQuantity>
    <cac:InvoicePeriod><cbc:StartDate>2027-01-01</cbc:StartDate><cbc:EndDate>2027-01-31</cbc:EndDate></cac:InvoicePeriod>
    <cac:AllowanceCharge><cbc:ChargeIndicator>false</cbc:ChargeIndicator><cbc:AllowanceChargeReason>Vernosť</cbc:AllowanceChargeReason><cbc:Amount currencyID="EUR">1.5</cbc:Amount></cac:AllowanceCharge>
    <cac:Item><cbc:Description>Sypaný</cbc:Description><cbc:Name>Čaj</cbc:Name>
    <cac:ClassifiedTaxCategory><cbc:ID>S</cbc:ID><cbc:Percent>5</cbc:Percent></cac:ClassifiedTaxCategory>
    <cac:AdditionalItemProperty><cbc:Name>Šarža</cbc:Name><cbc:Value>7</cbc:Value></cac:AdditionalItemProperty>
    <cac:AdditionalItemProperty><cbc:Name>Expirácia</cbc:Name><cbc:Value>05/2028</cbc:Value></cac:AdditionalItemProperty>
    <cac:AdditionalItemProperty><cbc:Name>Ks v kartóne</cbc:Name><cbc:Value>12</cbc:Value></cac:AdditionalItemProperty>
    <cac:AdditionalItemProperty><cbc:Name>Farba</cbc:Name><cbc:Value>zelená</cbc:Value></cac:AdditionalItemProperty></cac:Item>
    <cac:Price><cbc:PriceAmount currencyID="EUR">500.125</cbc:PriceAmount><cbc:BaseQuantity unitCode="KGM">100</cbc:BaseQuantity></cac:Price></cac:InvoiceLine>"#;

#[test]
fn everything_else_about_an_item_stands_below_its_name() {
    let invoice = slovak(RICH_LINE);
    assert_eq!(
        invoice["items"],
        json!([{
            "code": "", "rate": "5", "texts": ["Čaj", "Sypaný", "Farba: zelená", "Krehké", "Zľava -1.50, Vernosť"],
            "period": ["2027-01-01", "2027-01-31"], "batch": "7", "expiry": "05/2028",
            "unit": "kg/12", "price": "500.125/100", "count": "1.5",
        }])
    );
    assert_eq!(
        (&invoice["columns"]["expiry"], &invoice["columns"]["unit"], &invoice["columns"]["price"]),
        (&json!(["EXP", ""]), &json!(["MJ/KART", ""]), &json!(["JCzaMJ", "bezDPH"]))
    );
    for (code, unit) in [("H87", "ks"), ("MLT", "ml"), ("SET", "sada"), ("XBX", "krab."), ("KWH", "kWh"), ("XYZ", "XYZ")] {
        assert_eq!(slovak(&LINE.replace("C62", code))["items"][0]["unit"], unit);
    }
}

#[test]
fn the_vat_recap_goes_by_rate_and_explains_every_zero() {
    let reason = "<cbc:TaxExemptionReason>§ 43 zákona</cbc:TaxExemptionReason>";
    let code = "<cbc:TaxExemptionReasonCode>VATEX-EU-132</cbc:TaxExemptionReasonCode>";
    let rows = [
        subtotal("S", "23", ("10", "2.3"), ""),
        subtotal("AE", "0", ("4", "0"), "<cbc:TaxExemptionReason>PRENESENIE daňovej povinnosti</cbc:TaxExemptionReason>"),
        subtotal("K", "0.00", ("3", "0"), reason),
        subtotal("E", "0", ("1", "0"), code),
        subtotal("S", "5", ("20", "1"), ""),
    ]
    .concat();
    let invoice = slovak(&full(&taxes("3.3", &rows)));
    let labels: Vec<_> = invoice["summary"]["rows"].as_array().unwrap().iter().map(|row| row[0].as_str().unwrap()).collect();
    assert_eq!(labels, ["0% AE", "0% K", "0% E", "5%", "23%", "Spolu", "Spolu s DPH"]);
    assert_eq!(
        invoice["notes"],
        json!(["PRENESENIE daňovej povinnosti", "§ 43 zákona", "Dodanie je oslobodené od dane."])
    );
    // Reverse charge and a delivery to the EU need the VAT number of the buyer.
    assert_eq!(invoice["warning"], "Chýbajú údaje: IČ DPH kupujúceho");

    let reverse = slovak(&full(&taxes("0", &subtotal("AE", "0", ("10", "0"), ""))));
    assert_eq!(reverse["notes"], json!(["Prenesenie daňovej povinnosti."]));
    let bare = slovak(&full(&taxes("0", &subtotal("E", "0", ("10", "0"), ""))));
    assert_eq!(bare["notes"], json!([]));
    assert_eq!(bare["warning"], "Chýbajú údaje: dôvod oslobodenia od dane");
}

#[test]
fn a_seller_without_vat_says_so_and_misses_nothing_about_it() {
    let number = "<cac:PartyTaxScheme><cbc:CompanyID>SK2120000773</cbc:CompanyID><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:PartyTaxScheme>";
    let outside = subtotal("O", "", ("12.3", "0"), "");
    let line = LINE.replace("<cbc:ID>S</cbc:ID><cbc:Percent>23.00</cbc:Percent>", "<cbc:ID>O</cbc:ID>");
    let body = full(&taxes("0", &outside)).replace(number, "").replace(LINE, &line);
    let invoice = slovak(&body);
    assert_eq!(invoice["notes"], json!(["Dodávateľ nie je platiteľom DPH."]));
    assert!(invoice["summary"]["heads"].is_null() && invoice["warning"].is_null(), "{}", invoice["warning"]);
    assert_eq!(invoice["summary"]["rows"], json!([["Spolu", "10.00", ""]]));
}

#[test]
fn an_invoice_in_another_currency_repeats_its_tax_in_euros() {
    let foreign = full(&taxes("2.3", &subtotal("S", "23", ("10", "2.3"), "")))
        .replace(">EUR</cbc:DocumentCurrencyCode>", ">CZK</cbc:DocumentCurrencyCode>")
        .replace(r#"currencyID="EUR""#, r#"currencyID="CZK""#);
    let missing = slovak(&foreign);
    assert_eq!(missing["currency"], "Mena: CZK");
    assert_eq!(missing["warning"], "Chýbajú údaje: DPH v EUR");
    let both = slovak(&format!(r#"{foreign}<cac:TaxTotal><cbc:TaxAmount currencyID="EUR">0.1</cbc:TaxAmount></cac:TaxTotal>"#));
    assert!(both["warning"].is_null(), "{}", both["warning"]);
    assert_eq!(
        both["summary"]["rows"],
        json!([["23%", "10.00", "2.30"], ["Spolu", "10.00", "2.30"], ["DPH v EUR", "", "0.10"], ["Spolu s DPH", "12.30", ""]])
    );
    assert_eq!(both["summary"]["payable"]["currency"], "CZK");
}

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

#[test]
fn discounts_and_advances_carry_one_minus() {
    for written in ["5", "-5"] {
        let summary = &slovak(&prepaid(written))["summary"];
        assert_eq!(summary["changes"], json!([["Zľava, Akcia", "-2.00"], ["Príplatok", "3.50"]]));
        assert_eq!(
            summary["rows"],
            json!([
                ["23%", "10.00", "2.30"],
                ["Spolu", "10.00", "2.30"],
                ["Spolu s DPH", "12.30", ""],
                ["Preddavok", "-5.00", ""],
                ["Zaokrúhlenie", "-0.01", ""],
            ])
        );
    }
}

#[test]
fn a_proforma_asks_for_the_money_and_names_no_tax() {
    let proforma = data(Document::Proforma, Language::Slovak, &prepaid("5"));
    assert_eq!(proforma["title"], "Predfaktúra");
    assert!(proforma["notice"].as_str().unwrap().starts_with("Toto je výzva na úhradu, nie daňový doklad."));
    assert_eq!(
        proforma["facts"],
        json!([
            {"label": "Dátum vyhotovenia:", "date": "2027-01-05"},
            {"label": "Plánované dodanie:", "date": "2027-01-04"},
        ])
    );
    assert_eq!(proforma["orders"], json!(["Objednávka: OBJ-1"]));
    assert_eq!(
        proforma["summary"],
        json!({
            "changes": [["Zľava, Akcia", "-2.00"], ["Príplatok", "3.50"]],
            "heads": null,
            "rows": [
                ["Spolu bez DPH", "10.00", ""],
                ["Preddavok", "-5.00", ""],
                ["Zaokrúhlenie", "-0.01", ""],
            ],
            "payable": {"label": "K úhrade", "amount": "12.30", "currency": "EUR"},
            "remark": "Suma na úhradu je vrátane DPH.",
        })
    );
    assert!(proforma["copy"] == "" && proforma["handover"].is_null() && proforma["warning"].is_null());
    let wrong = data(Document::Proforma, Language::Slovak, &ordinary().replace(">380<", ">386<"));
    assert_eq!(wrong["warning"], "Predfaktúra má mať typ dokladu 380.");
}

/// The finished invoice with other numbers of its order.
fn ordered(reference: &str) -> String {
    ordinary().replace("<cbc:ID>OBJ-1</cbc:ID>", reference)
}

#[test]
fn every_document_names_the_order_of_the_seller_and_of_the_buyer() {
    for (reference, order) in [
        ("<cbc:ID>PO-1</cbc:ID><cbc:SalesOrderID>SO-1</cbc:SalesOrderID>", Some("Objednávka: SO-1/PO-1")),
        ("<cbc:ID>N/A</cbc:ID><cbc:SalesOrderID>SO-1</cbc:SalesOrderID>", Some("Objednávka: SO-1")),
        ("<cbc:ID>n/a</cbc:ID><cbc:SalesOrderID>SO-1</cbc:SalesOrderID>", Some("Objednávka: SO-1")),
        ("<cbc:SalesOrderID>SO-1</cbc:SalesOrderID>", Some("Objednávka: SO-1")),
        ("<cbc:ID>PO-1</cbc:ID>", Some("Objednávka: PO-1")),
        ("<cbc:ID>SO-1</cbc:ID><cbc:SalesOrderID>SO-1</cbc:SalesOrderID>", Some("Objednávka: SO-1")),
        ("<cbc:ID>N/A</cbc:ID>", None),
        ("", None),
    ] {
        for document in DOCUMENTS {
            let printed = data(document, Language::Slovak, &ordered(reference));
            // Only the invoice names its delivery note beside the order.
            let note = (document == Document::Invoice).then_some("Dodací list: DL-7");
            let expected: Vec<_> = order.into_iter().chain(note).collect();
            assert_eq!(printed["orders"], json!(expected), "{document:?} {reference}");
            assert!(!printed.to_string().to_uppercase().contains("N/A"), "{document:?} {reference}");
        }
    }
}

#[tokio::test]
#[serial_test::serial]
async fn long_order_numbers_stay_beside_the_payment() {
    let short = ordered("<cbc:ID>PO-4500012345</cbc:ID><cbc:SalesOrderID>ZAK-2027-000123</cbc:SalesOrderID>");
    let long = ordered(
        "<cbc:ID>4500012345000000000000000000</cbc:ID><cbc:SalesOrderID>ZAK-2027-00000000000000000123</cbc:SalesOrderID>",
    );
    for document in DOCUMENTS {
        let beside_payment = |order: &str| {
            if document == Document::DeliveryNote {
                order.to_owned()
            } else {
                format!("{order:<45}spôsob úhrady: prevod")
            }
        };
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
            assert!(lines.iter().all(|line| line.chars().count() <= 75), "{document:?}\n{}", lines.join("\n"));
            assert!(
                lines.windows(expected.len()).any(|found| found == expected.as_slice()),
                "{document:?}\n{}",
                lines.join("\n")
            );
        }
    }
}

#[test]
fn a_delivery_note_carries_no_price_and_a_place_for_the_driver() {
    let body = format!("{}{RICH_LINE}<cbc:Note>Tajná poznámka</cbc:Note>", ordinary());
    let note = data(Document::DeliveryNote, Language::Slovak, &body);
    assert_eq!(
        (&note["title"], &note["number"], &note["reference"]),
        (&json!("Dodací list"), &json!("DL-7"), &json!("Faktúra č.: 2700001"))
    );
    assert_eq!(
        note["facts"],
        json!([
            {"label": "Dátum dodania:", "date": "2027-01-04"},
            {"label": "Dátum vyhotovenia:", "date": "2027-01-05"},
        ])
    );
    assert_eq!(note["seller"]["label"], "Dodávateľ:");
    assert_eq!(note["buyer"]["postal"], "Poštová adresa odberateľa:");
    assert_eq!(note["items"][1]["texts"], json!(["Čaj", "Sypaný", "Farba: zelená", "Krehké"]));
    assert!(note["columns"]["rate"].is_null() && note["columns"]["price"].is_null());
    for nothing in ["due", "summary", "author", "signature", "period", "warning"] {
        assert!(note[nothing].is_null(), "{nothing}");
    }
    let written = note.to_string();
    for hidden in ["EUR", "IBAN", "SK31", "Tajná", "VS:", "12.30", "eFaktúra", "OP"] {
        assert!(!written.contains(hidden), "{hidden}");
    }
    let blanks: Vec<_> = note["handover"]["blanks"].as_array().unwrap().iter().flat_map(|pair| pair.as_array().unwrap())
        .map(|blank| blank["label"].as_str().unwrap()).collect();
    assert_eq!(
        blanks,
        ["Odovzdal:", "Prevzal:", "EČ vozidla:", "Dátum prevzatia:", "Vodič:", "Miesto prevzatia:", "Podpis vodiča:", ""]
    );
}

#[test]
fn an_empty_draft_names_what_each_document_still_needs() {
    for (document, missing) in [
        (
            Document::Invoice,
            "číslo faktúry, názov predávajúceho, názov kupujúceho, dátum vyhotovenia, dátum splatnosti, základ DPH spolu, \
             DPH spolu, suma na úhradu, položky faktúry, rozpis DPH, adresa predávajúceho, adresa kupujúceho, \
             IČ DPH predávajúceho, dátum dodania",
        ),
        (
            Document::Proforma,
            "číslo predfaktúry, názov predávajúceho, názov kupujúceho, dátum vyhotovenia, dátum splatnosti, suma na úhradu, \
             položky, adresa predávajúceho, adresa kupujúceho, IBAN, variabilný symbol",
        ),
        (
            Document::DeliveryNote,
            "číslo dodacieho listu, názov dodávateľa, názov odberateľa, dátum dodania, položky, adresa dodávateľa, adresa dodania",
        ),
    ] {
        assert_eq!(data(document, Language::Slovak, "")["warning"], format!("Chýbajú údaje: {missing}"));
    }
    let line = "<cac:InvoiceLine/>";
    let unpriced = data(Document::Invoice, Language::Slovak, line);
    assert!(unpriced["warning"].as_str().unwrap().ends_with("názov položky, množstvo položky, cena položky, sadzba DPH položky"));
    let account = "<cac:PayeeFinancialAccount><cbc:ID>SK3112000000198742637541</cbc:ID></cac:PayeeFinancialAccount>";
    assert_eq!(slovak(&ordinary().replace(account, ""))["warning"], "Chýbajú údaje: IBAN");
    // The renderer cuts a warning at 512 characters.
    for language in LANGUAGES {
        for document in DOCUMENTS {
            let warning = data(document, language, line)["warning"].as_str().unwrap().to_owned();
            assert!(warning.chars().count() <= 512, "{warning}");
        }
    }
}

#[test]
fn every_language_has_all_the_wording_without_dashes_and_semicolons() {
    let files = [
        include_str!("../../../../locales/sk/standard_documents.ftl"),
        include_str!("../../../../locales/cs/standard_documents.ftl"),
        include_str!("../../../../locales/hu/standard_documents.ftl"),
        include_str!("../../../../locales/en/standard_documents.ftl"),
    ];
    let keys = |file: &'static str| -> Vec<&str> { file.lines().filter_map(|line| Some(line.split_once(" = ")?.0)).collect() };
    for file in files {
        assert_eq!(keys(file), keys(files[0]));
        assert!(!file.contains([';', '—', '–']));
    }
}

#[tokio::test]
#[serial_test::serial]
async fn every_line_fits_the_75_columns_in_every_language() {
    let body = format!("{}{RICH_LINE}", prepaid("5"));
    for language in LANGUAGES {
        for document in DOCUMENTS {
            for body in ["", body.as_str()] {
                let lines = printed_lines(document, language, body).await;
                assert!(lines.len() > 20, "{lines:#?}");
                for line in &lines {
                    assert!(line.chars().count() <= 75, "{document:?} {language:?}: {line}");
                }
            }
        }
    }
    let lines = printed_lines(Document::Invoice, Language::Slovak, &body).await;
    let contains = |text: &str| assert!(lines.iter().any(|line| line.contains(text)), "{text}\n{}", lines.join("\n"));
    contains("FAKTÚRA č.: 2700001       VS: 2700001");
    contains("Daňová povinnosť:  04-01-27");
    contains("Dátum vyhotovenia: 05-01-27  Splatná 14 dní");
    contains("Dátum dodania:     04-01-27  do 19-01-27");
    contains("| K úhrade        12.30 EUR");
    contains("Obdobie: 01-01-27 /");
    // The discounts and charges stand above the VAT base that already counts them in.
    let at = |text: &str| lines.iter().position(|line| line.contains(text)).unwrap();
    let order = ["Zľava, Akcia", "Príplatok", "Základ", "Spolu s DPH"].map(at);
    assert!(order.is_sorted(), "{order:?}\n{}", lines.join("\n"));
    let credit = ordinary().replace(">380<", ">381<").replace(
        r#"<cbc:PayableAmount currencyID="EUR">12.3<"#,
        r#"<cbc:PayableAmount currencyID="EUR">1234.56<"#,
    );
    let lines = printed_lines(Document::Invoice, Language::Hungarian, &credit).await;
    let total = "| Jóváírás      1234.56 EUR          |";
    assert!(lines.iter().any(|line| line.contains(total)), "{}", lines.join("\n"));
}

#[tokio::test]
#[serial_test::serial]
async fn many_items_go_on_over_the_pages() {
    let body = format!("{}{}", ordinary(), LINE.repeat(80));
    let (source, data) = standard_print(Document::Invoice, Language::Hungarian, "Invoice", &body);
    let pages = Printable::Typst(source, data).pdf("", Purpose::Preview).await.unwrap().pages;
    assert!(pages > 1);
    let lines = printed_lines(Document::Invoice, Language::Hungarian, &body).await;
    assert!(lines.iter().any(|line| line.ends_with(&format!("oldal 1/{pages}"))));
    assert!(lines.iter().any(|line| line.ends_with("folytatás a következő oldalon")));
}

#[tokio::test]
#[serial_test::serial]
async fn an_empty_draft_prints_every_document_in_every_language() {
    for language in LANGUAGES {
        for document in DOCUMENTS {
            let (source, data) = standard_print(document, language, "Invoice", "");
            assert!(!data.to_string().contains("standard-"), "{data}");
            let warning = data["warning"].as_str().unwrap().to_owned();
            let printed = Printable::Typst(source, data).pdf("", Purpose::Preview).await.unwrap();
            assert_eq!((printed.pages, printed.warnings), (1, vec![warning]));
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
