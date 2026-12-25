#[sqlx::test(migrations = false)]
async fn credit_note_keeps_first_and_additional_invoices_in_order(pool: sqlx::PgPool) {
    use super::super::{
        CREDIT_NOTE_MAPPING, PROFILE, build_preset, fill_credit_note, insert, setup, type_over,
    };
    use crate::modules::xml::service;
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let [_, _, credit, line] = fill_credit_note(&db).await;
    for number in ["FA-2", "FA-3"] {
        insert(
            &db,
            PROFILE,
            "einvoice_references",
            &[
                ("Invoice", &credit.to_string()),
                ("Original invoice number", number), ("Purpose", "change"),
            ],
        )
        .await;
    }
    type_over(
        &db,
        "einvoices",
        credit,
        &[
            ("Contract reference", "Contract X"),
            ("Delivery date", "2027-01-05"),
            ("Period end", "2027-01-31"),
        ],
    )
    .await;
    type_over(
        &db,
        "einvoice_lines",
        line,
        &[("Order line reference", "A2")],
    )
    .await;
    let template = service::template(&db, PROFILE, CREDIT_NOTE_MAPPING)
        .await
        .unwrap();
    let xml = service::export(&db, PROFILE, &template, credit)
        .await
        .unwrap();
    assert_eq!(xml.matches("<cac:BillingReference>").count(), 3);
    assert!(xml.find(">FA-2027-0001<").unwrap() < xml.find(">FA-2<").unwrap());
    assert!(xml.find(">FA-2<").unwrap() < xml.find(">FA-3<").unwrap());
    assert!(xml.contains("<cbc:ID>Contract X</cbc:ID>"));
    assert!(xml.contains("<cbc:ActualDeliveryDate>2027-01-05</cbc:ActualDeliveryDate>"));
    assert!(xml.contains("<cbc:EndDate>2027-01-31</cbc:EndDate>"));
    assert!(xml.contains("<cbc:LineID>A2</cbc:LineID>"));
}
