#[sqlx::test(migrations = false)]
async fn exports_supplied_line_and_document_adjustments_with_their_vat_rates(pool: sqlx::PgPool) {
    use super::super::{MAPPING, PROFILE, build_preset, fill_invoice, insert, setup, type_over, values};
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
    assert_eq!(values(&db, PROFILE, "einvoice_lines", 1, &["Line amount"]).await, ["120.00"]);
    type_over(&db, "einvoice_lines", 1, &[("Line amount", "117.00")]).await;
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
    assert_eq!(values(&db, PROFILE, "einvoice_vat", 1, &["Taxable amount", "Tax amount"]).await, ["150.00", "34.50"]);
    type_over(&db, "einvoice_vat", 1, &[("Taxable amount", "139.00"), ("Tax amount", "31.97")]).await;
    // A second tax bucket has no adjustments.
    let vat = insert(
        &db,
        PROFILE,
        "einvoice_vat",
        &[
            ("Invoice", &id), ("VAT category", "S"), ("VAT rate", "19"),
            ("Taxable amount", "10.00"), ("Tax amount", "1.90"),
        ],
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
            ("Line amount", "10.00"),
        ],
    )
    .await;
    type_over(&db, "einvoices", invoice, &[
        ("Line total", "157.00"), ("Discount total", "10.00"), ("Charge total", "2.00"),
        ("Tax exclusive total", "149.00"), ("Tax total", "33.87"),
        ("Tax inclusive total", "182.87"), ("Payable amount", "182.87"),
    ]).await;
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
    assert!(xml.contains(r#"<cbc:LineExtensionAmount currencyID="EUR">117.00</cbc:LineExtensionAmount>"#));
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
async fn credit_adjustments_keep_the_supplied_refund_and_original_invoice(pool: sqlx::PgPool) {
    use super::super::{CREDIT_NOTE_MAPPING, PROFILE, TOTALS, build_preset, fill_credit_note, insert, setup, type_over, values};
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
    assert_eq!(values(&db, PROFILE, "einvoices", note, &TOTALS).await, ["20.00", "4.60", "24.60"]);
    type_over(&db, "einvoice_lines", line, &[("Line amount", "18.00")]).await;
    type_over(&db, "einvoice_vat", 2, &[("Taxable amount", "19.00"), ("Tax amount", "4.37")]).await;
    type_over(&db, "einvoices", note, &[
        ("Line total", "18.00"), ("Charge total", "1.00"), ("Tax exclusive total", "19.00"),
        ("Tax total", "4.37"), ("Tax inclusive total", "23.37"), ("Payable amount", "23.37"),
    ]).await;
    assert_eq!(values(&db, PROFILE, "einvoices", invoice, &TOTALS).await, original);
    let template = service::template(&db, PROFILE, CREDIT_NOTE_MAPPING).await.unwrap();
    let xml = service::export(&db, PROFILE, &template, note).await.unwrap();
    assert_eq!(xml.matches("<cac:AllowanceCharge>").count(), 2);
    assert!(xml.contains("<cbc:MultiplierFactorNumeric>10</cbc:MultiplierFactorNumeric>"));
    assert!(xml.contains(r#"<cbc:BaseAmount currencyID="EUR">20.00</cbc:BaseAmount>"#));
    assert!(xml.contains(r#"<cbc:PayableAmount currencyID="EUR">23.37</cbc:PayableAmount>"#));
}
