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
            "einvoice_line_discounts",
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
            "einvoice_discounts",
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
    for (table, link) in [("einvoice_discounts", "VAT row"), ("einvoice_line_discounts", "Line")] {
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
    insert(&db, PROFILE, "einvoice_line_discounts", &[
        ("Invoice", &id), ("Line", &line.to_string()), ("Charge", "false"),
        ("Reason", "Reduction"), ("Base amount", "20.00"), ("Percent", "10"), ("Amount", "2.00"),
    ]).await;
    insert(&db, PROFILE, "einvoice_discounts", &[
        ("Invoice", &id), ("VAT row", "2"), ("Charge", "true"),
        ("Reason", "Freight"), ("Amount", "1.00"),
    ]).await;
    assert_eq!(values(&db, PROFILE, "einvoices", note, &TOTALS).await, ["19.00", "4.37", "23.37"]);
    assert_eq!(values(&db, PROFILE, "einvoices", invoice, &TOTALS).await, original);
    let template = service::template(&db, PROFILE, CREDIT_NOTE_MAPPING).await.unwrap();
    let xml = service::export(&db, PROFILE, &template, note).await.unwrap();
    assert_eq!(xml.matches("<cac:AllowanceCharge>").count(), 2);
    assert!(xml.contains("<cbc:MultiplierFactorNumeric>10</cbc:MultiplierFactorNumeric>"));
    assert!(xml.contains(r#"<cbc:BaseAmount currencyID="EUR">20.00</cbc:BaseAmount>"#));
    assert!(xml.contains(r#"<cbc:PayableAmount currencyID="EUR">23.37</cbc:PayableAmount>"#));
}
