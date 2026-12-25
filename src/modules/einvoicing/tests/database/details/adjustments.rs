use super::super::{amount, constant, from_vat_row, linked};
use super::{Document, Mapping, Node, before, node, outgoing, xml_api};

fn adjustment(mapping: &mut Mapping, doc: Document, line: Option<&str>) {
    let source = if doc == Document::Correction {
        Document::Invoice
    } else {
        doc
    };
    let (path, table, parent, next) = match line {
        Some(line) => (
            format!("{line}/cac:AllowanceCharge"),
            source.table("line_adjustments"),
            "Line",
            format!("{line}/cac:Item"),
        ),
        None => (
            "cac:AllowanceCharge".to_owned(),
            source.table("adjustments"),
            source.parent(),
            "cac:TaxTotal".to_owned(),
        ),
    };
    let mut group = outgoing(&path, &table, parent);
    // Corrections read both the lines and document adjustments of the original.
    // Nested adjustments are already reached through that original line.
    if doc == Document::Correction && line.is_none() {
        group.via_column = "Original invoice".into();
    }
    let mut nodes = vec![group];
    for (tag, field) in [
        ("ChargeIndicator", "Charge"),
        ("AllowanceChargeReasonCode", "Reason code"),
        ("AllowanceChargeReason", "Reason"),
        ("MultiplierFactorNumeric", "Percent"),
    ] {
        nodes.push(node(&format!("{path}/cbc:{tag}"), field));
    }
    for (tag, field) in [("Amount", "Amount"), ("BaseAmount", "Base amount")] {
        let amount = format!("{path}/cbc:{tag}");
        nodes.push(node(&amount, field));
        nodes.push(Node {
            direction: xml_api::XmlDirection::Export.into(),
            ..linked(
                &format!("{amount}/@currencyID"),
                source.parent(),
                "Currency code",
                "",
            )
        });
    }
    if line.is_none() {
        let tax = format!("{path}/cac:TaxCategory");
        nodes.extend([
            from_vat_row(&format!("{tax}/cbc:ID"), "VAT category"),
            from_vat_row(&format!("{tax}/cbc:Percent"), "VAT rate"),
            constant(&format!("{tax}/cac:TaxScheme/cbc:ID"), "VAT"),
        ]);
    }
    before(mapping, &next, nodes);
}

pub(super) fn add(mapping: &mut Mapping, doc: Document) {
    adjustment(mapping, doc, None);
    adjustment(
        mapping,
        doc,
        Some(if doc == Document::Credit {
            "cac:CreditNoteLine"
        } else {
            "cac:InvoiceLine"
        }),
    );
    mapping
        .nodes
        .iter_mut()
        .find(|node| node.path == "cac:LegalMonetaryTotal/cbc:LineExtensionAmount")
        .unwrap()
        .column = "Line total".into();
    for (tag, field) in [
        ("AllowanceTotalAmount", "Discount total"),
        ("ChargeTotalAmount", "Charge total"),
    ] {
        before(
            mapping,
            "cac:LegalMonetaryTotal/cbc:PrepaidAmount",
            amount(&format!("cac:LegalMonetaryTotal/cbc:{tag}"), field),
        );
    }
}

#[sqlx::test(migrations = false)]
async fn applies_line_and_document_adjustments_once_to_the_right_vat_rate(pool: sqlx::PgPool) {
    use super::super::{MAPPING, PROFILE, build_preset, fill_invoice, insert, setup, values};
    use crate::modules::xml::service;
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
    let id = invoice.to_string();
    for (charge, reason, amount) in [("false", "Reduction", "4.00"), ("true", "Packing", "1.00")] {
        insert(
            &db,
            PROFILE,
            "einvoice_line_adjustments",
            &[
                ("Invoice", &id),
                ("Line", "1"),
                ("Charge", charge),
                ("Reason", reason),
                ("Amount", amount),
            ],
        )
        .await;
    }
    assert_eq!(
        values(&db, PROFILE, "einvoice_lines", 1, &["Line amount"]).await,
        ["117.00"]
    );
    for (charge, reason, amount) in [("false", "Discount", "10.00"), ("true", "Freight", "2.00")] {
        insert(
            &db,
            PROFILE,
            "einvoice_adjustments",
            &[
                ("Invoice", &id),
                ("VAT row", "1"),
                ("Charge", charge),
                ("Reason", reason),
                ("Amount", amount),
            ],
        )
        .await;
    }
    // A second tax bucket has no adjustments.
    let vat = insert(
        &db,
        PROFILE,
        "einvoice_vat",
        &[("Invoice", &id), ("VAT category", "S"), ("VAT rate", "19")],
    )
    .await;
    insert(
        &db,
        PROFILE,
        "einvoice_lines",
        &[
            ("Invoice", &id),
            ("VAT row", &vat.to_string()),
            ("Line ID", "3"),
            ("Item", "Other"),
            ("Unit price", "10.00"),
            ("Quantity", "1"),
        ],
    )
    .await;
    assert_eq!(
        values(
            &db,
            PROFILE,
            "einvoice_vat",
            1,
            &["Taxable amount", "Tax amount"]
        )
        .await,
        ["139.00", "31.97"]
    );
    assert_eq!(
        values(
            &db,
            PROFILE,
            "einvoice_vat",
            vat,
            &["Taxable amount", "Tax amount"]
        )
        .await,
        ["10.00", "1.90"]
    );
    assert_eq!(
        values(
            &db,
            PROFILE,
            "einvoices",
            invoice,
            &[
                "Line total",
                "Discount total",
                "Charge total",
                "Tax exclusive total",
                "Tax total",
                "Payable amount"
            ]
        )
        .await,
        ["157.00", "10.00", "2.00", "149.00", "33.87", "182.87"]
    );
    let template = service::template(&db, PROFILE, MAPPING).await.unwrap();
    let xml = service::export(&db, PROFILE, &template, invoice)
        .await
        .unwrap();
    assert_eq!(xml.matches("<cac:AllowanceCharge>").count(), 4);
    assert_eq!(
        xml.matches("<cbc:ChargeIndicator>true</cbc:ChargeIndicator>")
            .count(),
        2
    );
    assert!(xml.contains(
        r#"<cbc:AllowanceTotalAmount currencyID="EUR">10.00</cbc:AllowanceTotalAmount>"#
    ));
    assert!(
        xml.contains(r#"<cbc:ChargeTotalAmount currencyID="EUR">2.00</cbc:ChargeTotalAmount>"#)
    );
    assert!(!xml.contains("BaseAmount"));
}

#[sqlx::test(migrations = false)]
async fn foreign_vat_and_line_links_block_both_documents(pool: sqlx::PgPool) {
    use super::super::{CHANNEL, PROFILE, api, build_preset, fill_invoice, insert, service, setup};
    use jiff::civil::date;

    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let first = fill_invoice(&db, PROFILE, "2020123456").await;
    let second = fill_invoice(&db, PROFILE, "2020123456").await;
    for (table, link) in [("einvoice_adjustments", "VAT row"), ("einvoice_line_adjustments", "Line")] {
        insert(&db, PROFILE, table, &[
            ("Invoice", &second.to_string()), (link, "1"), ("Charge", "false"),
            ("Reason", "Foreign discount"), ("Amount", "1.00"),
        ]).await;
    }
    for record_id in [first, second] {
        let checked = service::check_document(&db, &api::CheckDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id,
        }, None, date(2027, 1, 10)).await.unwrap();
        assert!(!checked.can_send);
        for path in ["cac:AllowanceCharge", "cac:InvoiceLine/cac:AllowanceCharge"] {
            assert!(checked.issues.iter().any(|issue| issue.path == path && issue.severity() == api::Severity::Error));
        }
    }
}

#[sqlx::test(migrations = false)]
async fn credit_adjustments_affect_the_refund_without_altering_the_invoice(pool: sqlx::PgPool) {
    use super::super::{CREDIT_NOTE_MAPPING, PROFILE, TOTALS, build_preset, fill_credit_note, insert, setup, values};
    use crate::modules::xml::service;
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let [invoice, _, note, line] = fill_credit_note(&db).await;
    let original = values(&db, PROFILE, "einvoices", invoice, &TOTALS).await;
    let id = note.to_string();
    insert(&db, PROFILE, "einvoice_credit_note_line_adjustments", &[
        ("Credit note", &id), ("Line", &line.to_string()), ("Charge", "false"),
        ("Reason", "Reduction"), ("Base amount", "20.00"), ("Percent", "10"), ("Amount", "2.00"),
    ]).await;
    insert(&db, PROFILE, "einvoice_credit_note_adjustments", &[
        ("Credit note", &id), ("VAT row", "1"), ("Charge", "true"),
        ("Reason", "Freight"), ("Amount", "1.00"),
    ]).await;
    assert_eq!(values(&db, PROFILE, "einvoice_credit_notes", note, &TOTALS).await, ["19.00", "4.37", "23.37"]);
    assert_eq!(values(&db, PROFILE, "einvoices", invoice, &TOTALS).await, original);
    let template = service::template(&db, PROFILE, CREDIT_NOTE_MAPPING).await.unwrap();
    let xml = service::export(&db, PROFILE, &template, note).await.unwrap();
    assert_eq!(xml.matches("<cac:AllowanceCharge>").count(), 2);
    assert!(xml.contains("<cbc:MultiplierFactorNumeric>10</cbc:MultiplierFactorNumeric>"));
    assert!(xml.contains(r#"<cbc:BaseAmount currencyID="EUR">20.00</cbc:BaseAmount>"#));
    assert!(xml.contains(r#"<cbc:PayableAmount currencyID="EUR">23.37</cbc:PayableAmount>"#));
}
