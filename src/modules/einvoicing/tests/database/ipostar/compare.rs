use super::*;
use invoices::Document;
use std::collections::HashMap;

pub(super) async fn import(db: &DatabaseContext, actor: Uuid, xml: &str) -> Option<i64> {
    use crate::modules::xml::{Writer, service};
    let template = {
        let mut connection = db.acquire().await.unwrap();
        let schema = super::service::require_enabled(&mut connection, PROFILE).await.unwrap();
        service::template_for(&mut connection, schema, received::INVOICE_MAPPING, xml).await.unwrap()
    };
    let (indexer, _receiver) = tokio::sync::mpsc::channel(64);
    let writer = Writer {
        actor,
        timezone: "Europe/Bratislava".into(),
    };
    let imported = service::import(db, &indexer, &writer, PROFILE, &template, xml)
        .await
        .unwrap();
    if imported.record.is_some() {
        let detail = imported.import.unwrap();
        assert!(detail.error.is_empty(), "Import failed: {}", detail.error);
    }
    imported.record.map(|r| r.record_id)
}

type Row = HashMap<String, String>;
async fn row(db: &DatabaseContext, table: &str, id: i64) -> Row {
    crate::tables_data::get_table_data(
        db,
        common::proto::kompress::tables_data::GetTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: table.into(),
            id,
        },
    )
    .await
    .unwrap()
    .data
    .into_iter()
    .collect()
}

use super::super::child_ids;

pub(super) async fn round_trip(db: &DatabaseContext, sent: &Document, id: i64) {
    let source = row(db, "einvoices", sent.id).await;
    let header = row(db, "received_invoices", id).await;
    let mut equal = true;
    report_line!("{:32} {:25} {:25} Result", "Column", "Sent", "Received");
    let mut compare = |name: &str, a: &str, b: &str| {
        let result = if a == b {
            "OK"
        } else {
            equal = false;
            "DIFFERENT"
        };
        report_line!("{name:32} {a:25} {b:25} {result}");
    };
    for name in [
        "Number",
        "Type code",
        "Issue date",
        "Due date",
        "Delivery date",
        "Currency code",
        "Note",
        "Order reference",
        "Buyer reference",
        "Line total",
        "Tax exclusive total",
        "Tax inclusive total",
        "Payable amount",
    ] {
        compare(name, &source[name], &header[name]);
    }
    let refs = child_ids(db, "received_references", "Invoice", id).await;
    assert!(refs.is_empty());
    let payment = child_ids(db, "received_accounts", "Invoice", id).await;
    assert_eq!(payment.len(), 1);
    let payment = row(db, "received_accounts", payment[0]).await;
    let account = child_ids(db, "einvoice_accounts", "Invoice", sent.id).await;
    let account = row(db, "einvoice_accounts", account[0]).await;
    for name in ["Payment means", "Payment ID", "IBAN", "Account name", "Payment provider ID"] {
        compare(name, &account[name], &payment[name]);
    }
    for role in ["Seller", "Buyer"] {
        for target in [
            "name", "registration id", "street", "city", "postal code", "country",
            "electronic address", "electronic address scheme",
        ] {
            let label = format!("{role} {target}");
            compare(&label, &source[&label], &header[&label]);
        }
        if role == "Seller" {
            let taxes = child_ids(db, "received_seller_tax_ids", "Invoice", id)
            .await;
            assert_eq!(taxes.len(), 1);
            let tax = row(db, "received_seller_tax_ids", taxes[0]).await;
            compare("Seller VAT ID", &source[&format!("{role} vat id")], &tax["Tax ID"]);
        } else {
            compare("Buyer VAT ID", &source[&format!("{role} vat id")], &header["Buyer vat id"]);
        }
    }
    let totals = child_ids(db, "received_vat_totals", "Invoice", id).await;
    assert_eq!(totals.len(), 1);
    let total = row(db, "received_vat_totals", totals[0]).await;
    compare("Tax total", &source["Tax total"], &total["Tax amount"]);
    let lines = child_ids(db, "received_lines", "Invoice", id)
    .await;
    assert_eq!(lines.len(), sent.lines.len());
    for (&a, b) in sent.lines.iter().zip(lines) {
        let line = row(db, "einvoice_lines", a).await;
        let received = row(db, "received_lines", b).await;
        report_line!("Line {}", line["Line ID"]);
        for name in [
            "Line ID",
            "Item",
            "Quantity",
            "Unit",
            "Line amount",
            "VAT category",
            "VAT rate",
        ] {
            compare(name, &line[name], &received[name]);
        }
        compare("Unit price", &line["Unit price"], &received["Unit price"]);
    }
    let vats = child_ids(db, "received_vat", "VAT total", totals[0])
    .await;
    assert_eq!(vats.len(), sent.vats.len());
    for (&a, b) in sent.vats.iter().zip(vats) {
        let vat = row(db, "einvoice_vat", a).await;
        let received = row(db, "received_vat", b).await;
        report_line!("VAT {} %", vat["VAT rate"]);
        for name in [
            "VAT category",
            "VAT rate",
            "Exemption reason",
            "Taxable amount",
            "Tax amount",
        ] {
            compare(name, &vat[name], &received[name]);
        }
    }
    report_line!(
        "Not transferred: Seller and Buyer Tax ID, local Seller and Buyer links, line Invoice and VAT row links, VAT Invoice link."
    );
    assert!(equal, "Mapped values changed");
}

fn same(sent: &Row, received: &Row, columns: &[&str]) {
    for &name in columns {
        assert_eq!(sent[name], received[name], "{name}");
    }
}

async fn children(db: &DatabaseContext, kind: &str, owner: &str, from: i64, to: i64, columns: &[&str]) {
    let source = format!("einvoice_{kind}");
    let target = format!("received_{kind}");
    let sent = child_ids(db, &source, owner, from).await;
    let received = child_ids(db, &target, owner, to).await;
    assert_eq!(sent.len(), received.len(), "{kind}");
    for (a, b) in sent.into_iter().zip(received) {
        same(&row(db, &source, a).await, &row(db, &target, b).await, columns);
    }
}

async fn document(db: &DatabaseContext, sent: &Document, id: i64, case: Case) {
    let source = row(db, "einvoices", sent.id).await;
    let header = row(db, "received_invoices", id).await;
    same(&source, &header, &[
        "Number", "Type code", "Currency code", "Issue date", "Due date", "Delivery date", "Tax point date",
        "Buyer reference", "Order reference", "Sales order reference", "Delivery note", "Receipt reference",
        "Tender reference", "Contract reference", "Project reference", "Payment terms", "Period start", "Period end",
        "Delivery location ID", "Delivery name", "Delivery street", "Delivery city", "Delivery postal code",
        "Delivery country", "Payee identifier", "Payee identifier scheme", "Payee name", "Payee registration ID",
        "Payee registration scheme", "Line total", "Discount total", "Charge total", "Tax exclusive total",
        "Tax inclusive total", "Prepaid amount", "Rounding amount", "Payable amount",
        "Seller name", "Seller street", "Seller city", "Seller postal code", "Seller country",
        "Seller registration id", "Seller registration ID scheme", "Seller electronic address", "Seller electronic address scheme",
        "Seller legal information", "Seller contact", "Seller telephone", "Seller email",
        "Buyer name", "Buyer street", "Buyer city", "Buyer postal code", "Buyer country",
        "Buyer registration id", "Buyer registration ID scheme", "Buyer vat id", "Buyer electronic address", "Buyer electronic address scheme",
        "Buyer contact", "Buyer telephone", "Buyer email",
    ]);
    if matches!(case, Case::Kind("389" | "527" | "261")) {
        assert_eq!(header["Note"], crate::modules::einvoicing::presets::SELF_BILLING_NOTE);
    } else {
        same(&source, &header, &["Note"]);
    }
    let taxes = child_ids(db, "received_seller_tax_ids", "Invoice", id).await;
    assert_eq!(taxes.len(), 1);
    assert_eq!(row(db, "received_seller_tax_ids", taxes[0]).await["Tax ID"], source["Seller vat id"]);
    if case == Case::Sepa {
        let ids = child_ids(db, "received_seller_ids", "Invoice", id).await;
        assert_eq!(ids.len(), 1);
        let creditor = row(db, "received_seller_ids", ids[0]).await;
        assert_eq!(creditor["Scheme"], "SEPA");
        assert_eq!(creditor["Identifier"], source["SEPA creditor ID"]);
    }
    if case == Case::Kind("381") {
        let ids = child_ids(db, "received_accounts", "Invoice", id).await;
        assert_eq!(ids.len(), 1);
        assert_eq!(row(db, "received_accounts", ids[0]).await["Payment means"], "1");
    } else {
        children(db, "accounts", "Invoice", sent.id, id, &[
            "Payment means", "Payment ID", "IBAN", "Account name", "Payment provider ID", "Card last 4 to 6 digits",
            "Card network ID", "Card holder", "Mandate reference", "Debited account",
        ]).await;
    }
    children(db, "references", "Invoice", sent.id, id, &["Original invoice number", "Original issue date"]).await;
    children(db, "attachments", "Invoice", sent.id, id, &[
        "Document ID", "Document type code", "Description", "File name", "MIME type", "Content", "URI",
    ]).await;
    let adjustments = ["Charge", "Reason code", "Reason", "Percent", "Base amount", "Amount"];
    children(db, "discounts", "Invoice", sent.id, id, &adjustments).await;
    let totals = child_ids(db, "received_vat_totals", "Invoice", id).await;
    assert_eq!(totals.len(), 1);
    assert_eq!(row(db, "received_vat_totals", totals[0]).await["Tax amount"], source["Tax total"]);
    let vats = child_ids(db, "received_vat", "VAT total", totals[0]).await;
    assert_eq!(vats.len(), sent.vats.len());
    for (&a, b) in sent.vats.iter().zip(vats) {
        same(&row(db, "einvoice_vat", a).await, &row(db, "received_vat", b).await, &[
            "VAT category", "VAT rate", "Taxable amount", "Tax amount", "Exemption reason code", "Exemption reason",
        ]);
    }
    let lines = child_ids(db, "received_lines", "Invoice", id).await;
    assert_eq!(lines.len(), sent.lines.len());
    for (&a, b) in sent.lines.iter().zip(lines) {
        let line = row(db, "einvoice_lines", a).await;
        let received = row(db, "received_lines", b).await;
        same(&line, &received, &[
            "Line ID", "Item", "Quantity", "Unit", "Line amount", "VAT category", "VAT rate", "Unit price",
            "Price base quantity", "Order line reference", "Period start", "Period end", "Line note", "Description",
            "Buyer item ID", "Seller item ID", "Origin country",
        ]);
        assert_eq!(line["EAN"], received["Standard item ID"]);
        children(db, "line_discounts", "Line", a, b, &adjustments).await;
        children(db, "line_codes", "Line", a, b, &["Code", "Scheme", "Scheme version"]).await;
        children(db, "line_properties", "Line", a, b, &["Name", "Value"]).await;
    }
}

async fn supplier(db: &DatabaseContext, id: i64, currency: &str) {
    let header = row(db, "received_invoices", id).await;
    for (name, value) in [
        ("Seller country", "AT"),
        ("Currency code", currency),
        ("Line total", "20.00"),
        ("Tax exclusive total", "20.00"),
        ("Tax inclusive total", "24.00"),
        ("Payable amount", "24.00"),
    ] {
        assert_eq!(header[name], value, "{name}");
    }
    let line = child_ids(db, "received_lines", "Invoice", id).await;
    let line = row(db, "received_lines", line[0]).await;
    assert_eq!(line["Currency code"], currency);
    assert_eq!(line["Unit price"], "10.004");
    assert_eq!(line["Line amount"], "20.00");
    let total = child_ids(db, "received_vat_totals", "Invoice", id).await;
    let tax = row(db, "received_vat_totals", total[0]).await;
    assert_eq!(tax["Currency code"], currency);
    assert_eq!(tax["Tax amount"], "4.00");
    let vats = child_ids(db, "received_vat", "VAT total", total[0]).await;
    let vat = row(db, "received_vat", vats[0]).await;
    assert_eq!(vat["Currency code"], currency);
    assert_eq!(vat["Taxable amount"], "20.00");
    assert_eq!(vat["Tax amount"], "4.00");
}

#[sqlx::test(migrations = false)]
async fn offline_sandbox_fixtures(pool: sqlx::PgPool) {
    let (db, actor) = profile(&pool).await;
    let fixture = |xml: &str, number: &str| {
        xml.replace("{NUMBER}", number)
            .replace("{DIC}", "1234567890")
    };
    let xml = fixture(include_str!("fixtures/foreign.xml"), "AT-1");
    let id = import(&db, actor, &xml).await.unwrap();
    supplier(&db, id, "EUR").await;
    assert_eq!(row(&db, "received_invoices", id).await["Number"], "AT-1");
    // The same file once more is a record of its own. Received only warns about it.
    assert_ne!(import(&db, actor, &xml).await.unwrap(), id);
    let usd = fixture(include_str!("fixtures/usd.xml"), "AT-2");
    let id = import(&db, actor, &usd).await.expect("Missing USD invoice");
    supplier(&db, id, "USD").await;
}

#[sqlx::test(migrations = false)]
async fn every_document_type_keeps_its_values_from_the_preview_to_the_import(pool: sqlx::PgPool) {
    let (db, actor) = profile(&pool).await;
    let participant = "0245:1234567890";
    configure(&db, participant, "fixture").await;
    let mut cases: Vec<_> = invoices::TYPES.into_iter().map(|code| (code, Case::Kind(code))).collect();
    cases.extend([
        ("FULL380", Case::Full("380")), ("FULL381", Case::Full("381")),
        ("SEPA", Case::Sepa), ("ADVANCE", Case::Advance),
    ]);
    for (label, case) in cases {
        let doc = invoice(&db, participant, participant, label, today(), case, invoices::Validator::Fixture).await;
        let id = import(&db, actor, &doc.preview.xml).await.unwrap();
        document(&db, &doc, id, case).await;
    }
}
