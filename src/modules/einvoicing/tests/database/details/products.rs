#[sqlx::test(migrations = false)]
async fn price_per_hundred_and_item_details_are_exported(pool: sqlx::PgPool) {
    use super::super::{
        MAPPING, PROFILE, build_preset, fill_invoice, insert, setup, type_over, values,
    };
    use crate::modules::xml::service;
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
    type_over(
        &db,
        "einvoice_lines",
        1,
        &[
            ("Price base quantity", "100"),
            ("Line amount", "1.20"),
            ("Seller item ID", "SKU"),
            ("Description", "A long name"),
            ("EAN", "4006381333931"),
            ("Origin country", "SK"),
        ],
    )
    .await;
    type_over(&db, "einvoice_vat", 1, &[("Taxable amount", "31.20"), ("Tax amount", "7.18")]).await;
    type_over(&db, "einvoices", invoice, &[
        ("Line total", "31.20"), ("Tax exclusive total", "31.20"), ("Tax total", "7.18"),
        ("Tax inclusive total", "38.38"), ("Payable amount", "38.38"),
    ]).await;
    assert_eq!(
        values(&db, PROFILE, "einvoice_lines", 1, &["Line amount"]).await,
        ["1.20"]
    );
    let template = service::template(&db, PROFILE, MAPPING).await.unwrap();
    let xml = service::export(&db, PROFILE, &template, invoice)
        .await
        .unwrap();
    assert!(xml.contains(r#"<cbc:BaseQuantity unitCode="HUR">100</cbc:BaseQuantity>"#));
    assert!(xml.contains(r#"<cbc:ID schemeID="0160">4006381333931</cbc:ID>"#));
    assert_eq!(xml.matches("<cac:StandardItemIdentification>").count(), 1);
    for (table, data) in [
        ("einvoice_line_codes", [("Line", "1"), ("Code", "12"), ("Scheme", "STI")]),
        ("einvoice_line_properties", [("Line", "1"), ("Name", "Colour"), ("Value", "Blue")]),
    ] {
        insert(&db, PROFILE, table, &data).await;
    }
    let xml = service::export(&db, PROFILE, &template, invoice).await.unwrap();
    assert!(xml.contains("listID=\"STI\">12</cbc:ItemClassificationCode>"));
    assert!(xml.contains("<cbc:Value>Blue</cbc:Value>"));
}
