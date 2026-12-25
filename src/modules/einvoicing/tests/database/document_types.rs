use super::{
    CREDIT_NOTE_MAPPING, EXPECTED, MAPPING, PROFILE, build_preset, credit_note_format, date,
    expected_credit_note, fill_credit_note, peppol_format, setup, type_over,
};
use crate::modules::einvoicing::{format::Format, presets::DocumentType};
use crate::modules::xml::{parse, service as xml};

#[test]
fn billing_codes_use_the_correct_root_and_exclude_other_processes() {
    let invoice = Format::from_proto(&peppol_format()).unwrap();
    let credit = Format::from_proto(&credit_note_format()).unwrap();
    let today = date(2027, 1, 10);
    for code in [
        "80", "82", "84", "102", "218", "219", "331", "382", "395", "553", "575", "623", "780",
        "817", "870", "875", "876", "877",
    ] {
        let doc = parse(&EXPECTED.replace(">380<", &format!(">{code}<"))).unwrap();
        assert_eq!(
            DocumentType::of(&doc),
            Some(DocumentType::CommercialInvoice)
        );
        assert!(invoice.check(&doc, today).can_send(), "{code}");
    }
    for code in ["381", "81", "83", "532"] {
        let doc = parse(&expected_credit_note().replace(">381<", &format!(">{code}<"))).unwrap();
        assert_eq!(DocumentType::of(&doc), Some(DocumentType::CreditNote));
        assert!(credit.check(&doc, today).can_send(), "{code}");
    }
    for code in ["71", "326", "384", "386", "389", "527", "381", "396", "261"] {
        let doc = parse(&EXPECTED.replace(">380<", &format!(">{code}<"))).unwrap();
        assert!(!invoice.check(&doc, today).can_send(), "{code}");
    }
    for code in ["261", "380", "393"] {
        let doc = parse(&expected_credit_note().replace(">381<", &format!(">{code}<"))).unwrap();
        assert!(!credit.check(&doc, today).can_send(), "{code}");
    }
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
    for code in ["381", "396", "81", "83", "532"] {
        for reference in [
            "",
            "<cac:BillingReference/>",
            "<cac:BillingReference><cac:InvoiceDocumentReference/></cac:BillingReference>",
        ] {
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
}
