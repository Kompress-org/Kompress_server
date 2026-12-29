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
    assert!(xml.contains("<cbc:PaymentMeansCode>1</cbc:PaymentMeansCode>"));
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
async fn warehouse_draft_keeps_overrides_with_their_party_and_stops_stale_payments(pool: sqlx::PgPool) {
    use super::super::{import_blueprint, insert, presets, setup, try_type_over, values};
    use crate::modules::einvoicing::{format::Severity, warehouse};
    use crate::modules::xml::{parse, service as xml};

    let (db, writer) = setup(&pool, &[]).await;
    import_blueprint(&db, "global", presets::warehouse_preset(), writer.actor).await;
    let contact = async |name: &str, number: &str| {
        let firm = insert(&db, "global", "company_directory", &[
            ("name", name), ("country_code", "SK"), ("registration_number", number),
            ("vat_id", &format!("SK20{number}")),
        ]).await;
        insert(&db, "global", "adresar", &[("Firma", &firm.to_string())]).await.to_string()
    };
    let seller = contact("Seller A", "12345678").await;
    let buyer = contact("Buyer B", "23456789").await;
    let other = contact("Seller C", "34567890").await;
    let invoice = insert(&db, "global", "einvoices", &[
        ("Number", "100"), ("Seller", &seller), ("Buyer", &buyer), ("Currency code", "EUR"),
    ]).await;
    let edit = async |input: &[(&str, &str)]| try_type_over(&db, "global", "einvoices", invoice, input).await;
    edit(&[("Buyer vat id", ""), ("Buyer email", "invoices@example.org")]).await.unwrap();
    edit(&[("Note", "Contract 123")]).await.unwrap();
    edit(&[("Seller", &other)]).await.unwrap();
    assert_eq!(values(&db, "global", "einvoices", invoice, &[
        "Seller name", "Buyer name", "Buyer vat id", "Buyer email", "Note",
    ]).await, ["Seller C", "Buyer B", "", "invoices@example.org", "Contract 123"]);
    assert_eq!(values(&db, "global", "adresar", buyer.parse().unwrap(), &["IC DPH"]).await, ["SK2023456789"]);
    let refused = edit(&[("Buyer", &seller)]).await.unwrap_err();
    assert_eq!(refused.metadata().get("kompress-message-key").unwrap(), "server-invoice-party-override");

    let switch = async || {
        let refused = edit(&[("Seller", &seller)]).await.unwrap_err();
        assert_eq!(refused.metadata().get("kompress-message-key").unwrap(), "server-invoice-party-payments");
        assert_eq!(values(&db, "global", "einvoices", invoice, &["Seller name"]).await, ["Seller C"]);
    };
    edit(&[("Payee name", "Factor")]).await.unwrap();
    switch().await;
    edit(&[("Payee name", ""), ("SEPA creditor ID", "SK1")]).await.unwrap();
    switch().await;
    edit(&[("SEPA creditor ID", "")]).await.unwrap();
    let account = insert(&db, "global", "einvoice_accounts", &[
        ("Invoice", &invoice.to_string()), ("IBAN", "SK3112000000198742637541"),
    ]).await;
    switch().await;
    try_type_over(&db, "global", "einvoice_accounts", account, &[("IBAN", "")]).await.unwrap();
    let template = xml::template(&db, "global", super::super::MAPPING).await.unwrap();
    let exported = xml::export(&db, "global", &template, invoice).await.unwrap();
    assert!(!exported.contains("SK2023456789"));
    let document = parse(&exported).unwrap();
    let mut tx = db.begin().await.unwrap();
    for output in [warehouse::Output::Electronic, warehouse::Output::Paper] {
        let mut issues = Vec::new();
        warehouse::review(&mut tx, &db, template.scopes[0].table_id, &document, output, &mut issues).await.unwrap();
        assert!(issues.iter().any(|issue| issue.severity == Severity::Error && issue.path.contains("PayeeFinancialAccount")));
    }
}
