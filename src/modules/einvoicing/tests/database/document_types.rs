use super::{
    CREDIT_NOTE_MAPPING, EXPECTED, MAPPING, PROFILE, build_preset, credit_note_format, date,
    expected_credit_note, fill_credit_note, peppol_format, setup, type_over,
};
use crate::modules::einvoicing::{format::Format, presets::DocumentType};
use crate::modules::xml::{parse, service as xml};

#[test]
fn billing_codes_are_delegated_except_for_local_operations() {
    let invoice = Format::from_proto(&peppol_format()).unwrap();
    let credit = Format::from_proto(&credit_note_format()).unwrap();
    let today = date(2027, 1, 10);
    // Unknown codes still reach the validators for the selected release.
    for code in ["82", "877", "999"] {
        let doc = parse(&EXPECTED.replace(">380<", &format!(">{code}<"))).unwrap();
        assert_eq!(
            DocumentType::of(&doc),
            Some(DocumentType::CommercialInvoice)
        );
        assert!(invoice.check(&doc, today).can_send(), "{code}");
    }
    for code in ["80", "84", "383"] {
        let debit = EXPECTED.replace(">380<", &format!(">{code}<"));
        let doc = parse(&debit).unwrap();
        assert_eq!(DocumentType::of(&doc), Some(DocumentType::DebitNote));
        assert!(!invoice.check(&doc, today).can_send(), "{code}");
        let foreign = debit.replace(">SK</cbc:IdentificationCode>", ">CZ</cbc:IdentificationCode>");
        assert!(invoice.check(&parse(&foreign).unwrap(), today).can_send(), "{code}");
    }
    for code in ["381", "81", "532", "999"] {
        let doc = parse(&expected_credit_note().replace(">381<", &format!(">{code}<"))).unwrap();
        assert_eq!(DocumentType::of(&doc), Some(DocumentType::CreditNote));
        assert!(credit.check(&doc, today).can_send(), "{code}");
    }
    for code in ["389", "527"] {
        let doc = parse(&EXPECTED.replace(">380<", &format!(">{code}<"))).unwrap();
        assert!(!invoice.check(&doc, today).can_send(), "{code}");
    }
    let doc = parse(&expected_credit_note().replace(">381<", ">261<")).unwrap();
    assert!(!credit.check(&doc, today).can_send());
}

#[test]
fn slovak_billing_exclusions_apply_only_to_invoices_from_slovak_suppliers() {
    let invoice = Format::from_proto(&peppol_format()).unwrap();
    let today = date(2027, 1, 10);
    for code in ["71", "102", "218", "219", "386", "553", "817"] {
        let xml = EXPECTED.replace(">380<", &format!(">{code}<"));
        let checked = invoice.check(&parse(&xml).unwrap(), today);
        assert!(!checked.can_send(), "{code}");
        assert_eq!(checked.issues[0].path, "cbc:InvoiceTypeCode");

        let foreign = xml.replacen(">SK</cbc:IdentificationCode>", ">CZ</cbc:IdentificationCode>", 1);
        assert!(invoice.check(&parse(&foreign).unwrap(), today).can_send(), "{code}");
        let credit = expected_credit_note().replace(">381<", &format!(">{code}<"));
        assert_eq!(DocumentType::of(&parse(&credit).unwrap()), Some(DocumentType::CreditNote));
        let self_billed = xml.replace("poacc:billing:", "poacc:selfbilling:");
        assert_eq!(DocumentType::of(&parse(&self_billed).unwrap()), None);
    }
}

#[sqlx::test(migrations = false)]
async fn exemption_code_flows_to_corrections_and_copied_credit_vat_rows(pool: sqlx::PgPool) {
    use super::{CORRECTION_MAPPING, fill_invoice, insert, self_billing};

    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
    type_over(&db, "einvoice_vat", 1, &[
        ("VAT category", "E"), ("VAT rate", "0"), ("Exemption reason code", "VATEX-EU-132"),
    ]).await;
    let correction = insert(&db, PROFILE, "einvoice_corrections", &[
        ("Original invoice", &invoice.to_string()), ("Number", "OP-1"), ("Issue date", "2027-01-06"),
    ]).await;
    let credit = insert(&db, PROFILE, "einvoice_credit_notes", &[
        ("Original invoice", &invoice.to_string()), ("Number", "DB-1"), ("Issue date", "2027-01-07"),
    ]).await;
    let vat = insert(&db, PROFILE, "einvoice_credit_note_vat", &[
        ("Credit note", &credit.to_string()), ("Original VAT row", "1"),
    ]).await;
    insert(&db, PROFILE, "einvoice_credit_note_lines", &[
        ("Credit note", &credit.to_string()), ("Original line", "1"),
        ("VAT row", &vat.to_string()), ("Quantity", "1"),
    ]).await;
    for (mapping, record) in [
        (MAPPING, invoice), (CORRECTION_MAPPING, correction), (CREDIT_NOTE_MAPPING, credit),
        (self_billing::INVOICE.2, invoice), (self_billing::CREDIT.2, credit),
    ] {
        if mapping == self_billing::INVOICE.2 {
            type_over(&db, "einvoices", invoice, &[("Type code", "389")]).await;
        } else if mapping == self_billing::CREDIT.2 {
            type_over(&db, "einvoice_credit_notes", credit, &[("Type code", "261")]).await;
        }
        let template = xml::template(&db, PROFILE, mapping).await.unwrap();
        let doc = xml::export(&db, PROFILE, &template, record).await.unwrap();
        assert!(doc.contains("<cbc:TaxExemptionReasonCode>VATEX-EU-132</cbc:TaxExemptionReasonCode>"), "{mapping}");
        assert!(!doc.contains("<cbc:TaxExemptionReason>"), "{mapping}");
    }

    type_over(&db, "einvoice_vat", 1, &[
        ("Exemption reason code", ""), ("Exemption reason", "Exempt"),
    ]).await;
    let template = xml::template(&db, PROFILE, self_billing::INVOICE.2).await.unwrap();
    let doc = xml::export(&db, PROFILE, &template, invoice).await.unwrap();
    assert!(doc.contains("<cbc:TaxExemptionReason>Exempt</cbc:TaxExemptionReason>"));
    assert!(!doc.contains("<cbc:TaxExemptionReasonCode>"));
}

#[sqlx::test(migrations = false)]
async fn debit_notes_and_factoring_use_their_own_reference_and_payee_fields(pool: sqlx::PgPool) {
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let [id, _, note, _] = fill_credit_note(&db).await;
    let today = date(2027, 1, 10);
    let invoice = xml::template(&db, PROFILE, MAPPING).await.unwrap();
    let format = Format::from_proto(&peppol_format()).unwrap();
    type_over(&db, "einvoices", id, &[("Type code", "383")]).await;
    let doc = xml::export(&db, PROFILE, &invoice, id).await.unwrap();
    assert!(!format.check(&parse(&doc).unwrap(), today).can_send());
    type_over(
        &db,
        "einvoices",
        id,
        &[("Original invoice number", "INV-99")],
    )
    .await;
    let doc = xml::export(&db, PROFILE, &invoice, id).await.unwrap();
    assert!(doc.contains("<cbc:InvoiceTypeCode>383</cbc:InvoiceTypeCode>"));
    assert!(format.check(&parse(&doc).unwrap(), today).can_send());

    for (table, record, mapping, code, format) in [
        ("einvoices", id, MAPPING, "393", peppol_format()),
        (
            "einvoice_credit_notes",
            note,
            CREDIT_NOTE_MAPPING,
            "396",
            credit_note_format(),
        ),
    ] {
        type_over(
            &db,
            table,
            record,
            &[
                ("Type code", code),
                ("Payee name", "Factor"),
                ("Payee identifier", "123"),
                ("Payee identifier scheme", "0088"),
                ("Payee registration ID", "456"),
                ("Payee registration scheme", "0060"),
                ("Note", "Assigned to Factor"),
            ],
        )
        .await;
        let template = xml::template(&db, PROFILE, mapping).await.unwrap();
        let doc = xml::export(&db, PROFILE, &template, record).await.unwrap();
        assert!(doc.contains(&format!("TypeCode>{code}</cbc:")));
        assert!(doc.contains("<cac:PayeeParty>"));
        assert!(doc.contains(r#"<cbc:ID schemeID="0088">123</cbc:ID>"#));
        assert!(doc.contains("<cbc:Name>Factor</cbc:Name>"));
        assert!(doc.contains(r#"<cbc:CompanyID schemeID="0060">456</cbc:CompanyID>"#));
        let checked = Format::from_proto(&format)
            .unwrap()
            .check(&parse(&doc).unwrap(), today);
        assert!(checked.can_send(), "{:?}", checked.issues);
    }
}

#[test]
fn a_buyer_reference_does_not_replace_a_credit_notes_preceding_invoice() {
    let format = Format::from_proto(&credit_note_format()).unwrap();
    let source = expected_credit_note();
    let start = source.find("<cac:BillingReference>").unwrap();
    let end = source.find("</cac:BillingReference>").unwrap() + "</cac:BillingReference>".len();
    for code in ["381", "396"] {
        for reference in ["", "<cac:BillingReference/>"] {
            let mut xml = source.clone();
            xml.replace_range(start..end, reference);
            let doc = parse(&xml.replace(">381<", &format!(">{code}<"))).unwrap();
            let checked = format.check(&doc, date(2027, 2, 4));
            assert!(
                checked
                    .issues
                    .iter()
                    .any(|issue| issue.path.starts_with("cac:BillingReference"))
            );
        }
    }
    let mut missing_id = source;
    missing_id.replace_range(start..end,
        "<cac:BillingReference><cac:InvoiceDocumentReference/></cac:BillingReference>");
    assert!(format.check(&parse(&missing_id).unwrap(), date(2027, 2, 4)).can_send());
}
