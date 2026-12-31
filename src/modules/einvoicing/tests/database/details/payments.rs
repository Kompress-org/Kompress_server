#[sqlx::test(migrations = false)]
async fn credit_note_has_optional_refund_accounts_and_terms(pool: sqlx::PgPool) {
    use super::super::{
        CREDIT_NOTE_MAPPING, PROFILE, build_preset, fill_credit_note, insert, setup, type_over,
    };
    use crate::modules::xml::service;
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let [_, _, credit, _] = fill_credit_note(&db).await;
    type_over(&db, "einvoices", credit, &[
        ("Due date", "2027-02-20"), ("Payment terms", "Within 14 days"), ("Project reference", "P-77"),
    ]).await;
    let template = service::template(&db, PROFILE, CREDIT_NOTE_MAPPING).await.unwrap();
    let xml = service::export(&db, PROFILE, &template, credit).await.unwrap();
    assert!(xml.contains("<cbc:ID>P-77</cbc:ID>"));
    assert!(xml.contains("<cbc:DocumentTypeCode>50</cbc:DocumentTypeCode>"));
    // Nobody chose a payment method, so the document names none.
    assert!(!xml.contains("PaymentMeansCode"));
    assert_eq!(xml.matches("<cbc:PaymentDueDate>2027-02-20</cbc:PaymentDueDate>").count(), 1);
    insert(&db, PROFILE, "einvoice_accounts", &[
        ("Invoice", &credit.to_string()), ("Payment means", "30"),
        ("IBAN", "SK1"), ("Account name", "Refunds"),
    ]).await;
    insert(
        &db,
        PROFILE,
        "einvoice_accounts",
        &[
            ("Invoice", &credit.to_string()),
            ("Payment means", "30"),
            ("IBAN", "SK2"),
        ],
    )
    .await;
    let xml = service::export(&db, PROFILE, &template, credit)
        .await
        .unwrap();
    assert_eq!(xml.matches("<cac:PaymentMeans>").count(), 2);
    assert_eq!(xml.matches("<cbc:PaymentDueDate>2027-02-20</cbc:PaymentDueDate>").count(), 1);
    assert!(xml.contains("<cbc:Note>Within 14 days</cbc:Note>"));
    assert!(xml.contains("<cbc:Name>Refunds</cbc:Name>"));
    assert!(xml.find(">SK1<").unwrap() < xml.find(">SK2<").unwrap());
}

#[sqlx::test(migrations = false)]
async fn card_and_sepa_debit_do_not_emit_empty_accounts(pool: sqlx::PgPool) {
    use super::super::{MAPPING, PROFILE, build_preset, fill_invoice, setup, type_over};
    use crate::modules::xml::service;
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
    let template = service::template(&db, PROFILE, MAPPING).await.unwrap();
    type_over(&db, "einvoice_accounts", 1, &[
        ("Payment means", "48"), ("IBAN", ""), ("Card last 4 to 6 digits", "012345"), ("Card network ID", "NA"),
    ]).await;
    let card = service::export(&db, PROFILE, &template, invoice).await.unwrap();
    assert!(card.contains("<cbc:PrimaryAccountNumberID>012345</cbc:PrimaryAccountNumberID>"));
    assert!(!card.contains("PayeeFinancialAccount"));
    assert!(!card.contains("PartyIdentification"));
    type_over(&db, "einvoice_accounts", 1, &[
        ("Payment means", "59"), ("Card last 4 to 6 digits", ""), ("Card network ID", ""),
        ("Mandate reference", "M1"), ("Debited account", "SK1"), ("IBAN", "SK3112000000198742637541"),
    ]).await;
    type_over(&db, "einvoices", invoice, &[("SEPA creditor ID", "SK2")]).await;
    let debit = service::export(&db, PROFILE, &template, invoice).await.unwrap();
    assert!(debit.contains(r#"<cbc:ID schemeID="SEPA">SK2</cbc:ID>"#));
    assert!(debit.contains("<cbc:ID>M1</cbc:ID>"));
    assert!(debit.contains("<cbc:ID>SK1</cbc:ID>"));
    assert!(debit.contains("<cbc:ID>SK3112000000198742637541</cbc:ID>"));
    assert!(!debit.contains("CardAccount"));
}

#[sqlx::test(migrations = false)]
async fn every_outgoing_document_carries_the_payment_means_text_only_when_it_is_filled(pool: sqlx::PgPool) {
    use super::super::{
        CREDIT_NOTE_MAPPING, MAPPING, PROFILE, build_preset, child_ids, fill_credit_note, insert, self_billing, setup, type_over,
    };
    use crate::modules::xml::service;
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let [invoice, _, credit, _] = fill_credit_note(&db).await;
    insert(&db, PROFILE, "einvoice_accounts", &[
        ("Invoice", &credit.to_string()), ("Payment means", "30"), ("IBAN", "SK1"),
    ]).await;
    for (mapping, record) in [
        (MAPPING, invoice),
        (self_billing::INVOICE.2, invoice),
        (CREDIT_NOTE_MAPPING, credit),
        (self_billing::CREDIT.2, credit),
    ] {
        let template = service::template(&db, PROFILE, mapping).await.unwrap();
        let account = child_ids(&db, "einvoice_accounts", "Invoice", record).await[0];
        for (code, text, written) in [
            ("30", "", "<cbc:PaymentMeansCode>30</cbc:PaymentMeansCode>"),
            ("10", "Dobierka", r#"<cbc:PaymentMeansCode name="Dobierka">10</cbc:PaymentMeansCode>"#),
            // A cleared text leaves no empty attribute behind.
            ("97", "", "<cbc:PaymentMeansCode>97</cbc:PaymentMeansCode>"),
        ] {
            type_over(&db, "einvoice_accounts", account, &[("Payment means", code), ("Payment means text", text)]).await;
            let xml = service::export(&db, PROFILE, &template, record).await.unwrap();
            assert!(xml.contains(written), "{mapping}\n{xml}");
        }
    }
}
