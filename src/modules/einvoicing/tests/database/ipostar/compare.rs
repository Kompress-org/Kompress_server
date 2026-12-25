use super::*;
use invoices::Document;
use std::collections::HashMap;

pub(super) async fn import(db: &DatabaseContext, actor: Uuid, xml: &str) -> Option<i64> {
    use crate::modules::xml::{Writer, service};
    let template = service::template(db, PROFILE, received::INVOICE_MAPPING)
        .await
        .unwrap();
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

async fn ids(db: &DatabaseContext, query: &'static str, parent: i64) -> Vec<i64> {
    sqlx::query_scalar(query)
        .bind(parent)
        .fetch_all(&mut *db.acquire().await.unwrap())
        .await
        .unwrap()
}

pub(super) async fn round_trip(db: &DatabaseContext, sent: &Document, id: i64) {
    let source = row(db, "einvoices", sent.id).await;
    let header = row(db, "inbox_invoices", id).await;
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
        "Tax exclusive total",
        "Tax inclusive total",
    ] {
        compare(name, &source[name], &header[name]);
    }
    for (name, target) in [
        ("Tax exclusive total", "Line total"),
        ("Tax inclusive total", "Payable amount"),
    ] {
        compare(target, &source[name], &header[target]);
    }
    let refs = ids(db, "SELECT id FROM invoice_refs WHERE invoice_id = $1", id).await;
    assert!(refs.is_empty());
    for name in ["Original invoice number", "Original issue date"] {
        compare(name, &source[name], "");
    }
    let payment = ids(
        db,
        "SELECT id FROM invoice_payments WHERE invoice_id = $1",
        id,
    )
    .await;
    assert_eq!(payment.len(), 1);
    let payment = row(db, "invoice_payments", payment[0]).await;
    for (name, target) in [
        ("Payment means", "Means code"),
        ("Payment ID", "Payment ID"),
        ("IBAN", "Account number"),
        ("Payment provider ID", "Bank"),
    ] {
        compare(name, &source[name], &payment[target]);
    }
    for role in ["Seller", "Buyer"] {
        let party = row(db, "einvoice_adresar", source[role].parse().unwrap()).await;
        for (name, target) in [
            ("Name", "name"),
            ("Registration ID", "registration ID"),
            ("Street", "street"),
            ("City", "city"),
            ("Postal code", "postal code"),
            ("Country", "country"),
            ("Electronic address", "electronic address"),
            ("Electronic address scheme", "electronic address scheme"),
        ] {
            let label = format!("{role} {target}");
            compare(&label, &party[name], &header[&label]);
        }
        if role == "Seller" {
            let taxes = ids(
                db,
                "SELECT id FROM seller_tax_ids WHERE invoice_id = $1",
                id,
            )
            .await;
            assert_eq!(taxes.len(), 1);
            let tax = row(db, "seller_tax_ids", taxes[0]).await;
            compare("Seller VAT ID", &party["VAT ID"], &tax["Tax ID"]);
        } else {
            compare("Buyer VAT ID", &party["VAT ID"], &header["Buyer VAT ID"]);
        }
    }
    let totals = ids(db, "SELECT id FROM tax_totals WHERE invoice_id = $1", id).await;
    assert_eq!(totals.len(), 1);
    let total = row(db, "tax_totals", totals[0]).await;
    compare("Tax total", &source["Tax total"], &total["Tax amount"]);
    let lines = ids(
        db,
        "SELECT id FROM invoice_lines WHERE invoice_id = $1 ORDER BY line_id",
        id,
    )
    .await;
    assert_eq!(lines.len(), sent.lines.len());
    for (&a, b) in sent.lines.iter().zip(lines) {
        let line = row(db, "einvoice_lines", a).await;
        let received = row(db, "invoice_lines", b).await;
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
        compare("Unit price", &line["Unit price"], &received["Price"]);
    }
    let vats = ids(
        db,
        "SELECT id FROM vat_breakdown WHERE tax_total_id = $1 ORDER BY vat_rate DESC",
        totals[0],
    )
    .await;
    assert_eq!(vats.len(), sent.vats.len());
    for (&a, b) in sent.vats.iter().zip(vats) {
        let vat = row(db, "einvoice_vat", a).await;
        let received = row(db, "vat_breakdown", b).await;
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

pub(super) async fn supplier(db: &DatabaseContext, id: i64, currency: &str) {
    let header = row(db, "inbox_invoices", id).await;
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
    let line = ids(db, "SELECT id FROM invoice_lines WHERE invoice_id = $1", id).await;
    let line = row(db, "invoice_lines", line[0]).await;
    assert_eq!(line["Currency"], currency);
    assert_eq!(line["Price"], "10.004");
    assert_eq!(line["Line amount"], "20.00");
    let total = ids(db, "SELECT id FROM tax_totals WHERE invoice_id = $1", id).await;
    let tax = row(db, "tax_totals", total[0]).await;
    assert_eq!(tax["Currency"], currency);
    assert_eq!(tax["Tax amount"], "4.00");
    let vats = ids(db, "SELECT id FROM vat_breakdown WHERE tax_total_id = $1", total[0]).await;
    let vat = row(db, "vat_breakdown", vats[0]).await;
    assert_eq!(vat["Currency"], currency);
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
    assert!(import(&db, actor, &xml).await.is_none());
    let usd = fixture(include_str!("fixtures/usd.xml"), "AT-2");
    let id = import(&db, actor, &usd).await.expect("Missing USD invoice");
    supplier(&db, id, "USD").await;
}
