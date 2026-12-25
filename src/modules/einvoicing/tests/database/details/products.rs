use super::super::{constant, with_default};
use super::{Document, Mapping, Node, before, node, xml_api};

pub(super) fn add(mapping: &mut Mapping, doc: Document) {
    let (line, qty) = if doc == Document::Credit {
        ("cac:CreditNoteLine", "CreditedQuantity")
    } else {
        ("cac:InvoiceLine", "InvoicedQuantity")
    };
    let item = format!("{line}/cac:Item");
    before(
        mapping,
        &format!("{line}/cbc:{qty}"),
        [node(&format!("{line}/cbc:Note"), "Line note")],
    );
    before(
        mapping,
        &format!("{item}/cbc:Name"),
        [node(&format!("{item}/cbc:Description"), "Description")],
    );
    before(
        mapping,
        &format!("{item}/cac:ClassifiedTaxCategory"),
        [
            node(
                &format!("{item}/cac:BuyersItemIdentification/cbc:ID"),
                "Buyer item ID",
            ),
            node(
                &format!("{item}/cac:SellersItemIdentification/cbc:ID"),
                "Seller item ID",
            ),
            node(
                &format!("{item}/cac:StandardItemIdentification/cbc:ID"),
                "EAN",
            ),
            constant(
                &format!("{item}/cac:StandardItemIdentification/cbc:ID/@schemeID"),
                "0160",
            ),
            node(
                &format!("{item}/cac:OriginCountry/cbc:IdentificationCode"),
                "Origin country",
            ),
        ],
    );
    let base = format!("{line}/cac:Price/cbc:BaseQuantity");
    mapping.nodes.extend([
        node(&base, "Price base quantity"),
        Node {
            direction: xml_api::XmlDirection::Export.into(),
            ..with_default(&format!("{base}/@unitCode"), "Unit", "C62")
        },
    ]);
}

#[sqlx::test(migrations = false)]
async fn price_per_hundred_is_used_on_invoice_and_return(pool: sqlx::PgPool) {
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
            ("Seller item ID", "SKU"),
            ("Description", "A long name"),
            ("EAN", "4006381333931"),
            ("Origin country", "SK"),
        ],
    )
    .await;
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
    let note = insert(
        &db,
        PROFILE,
        "einvoice_credit_notes",
        &[("Original invoice", &invoice.to_string())],
    )
    .await;
    let line = insert(
        &db,
        PROFILE,
        "einvoice_credit_note_lines",
        &[
            ("Credit note", &note.to_string()),
            ("Original line", "1"),
            ("Quantity", "3"),
        ],
    )
    .await;
    assert_eq!(
        values(
            &db,
            PROFILE,
            "einvoice_credit_note_lines",
            line,
            &["Seller item ID", "Price base quantity", "Line amount"]
        )
        .await,
        ["SKU", "100", "0.36"]
    );
}
