//! What the preview says about an invoice before anybody issues it.
use super::*;

#[sqlx::test(migrations = false)]
async fn a_missing_buyer_name_can_still_be_filled_in_after_the_preview(pool: sqlx::PgPool) {
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let id = fill_invoice(&db, PROFILE, "2020123456").await;
    let complete = preview(&db, PROFILE, id).await.unwrap();
    assert_eq!(complete.xml, EXPECTED);
    let buyer = values(&db, PROFILE, "einvoices", id, &["Buyer"]).await[0].parse().unwrap();
    type_over(&db, "einvoice_adresar", buyer, &[("Nazov", "")]).await;
    let seen = preview(&db, PROFILE, id).await.unwrap();
    let (_, customer) = seen.xml.split_once("<cac:AccountingCustomerParty>").unwrap();
    let (buyer_xml, _) = customer.split_once("</cac:AccountingCustomerParty>").unwrap();
    assert!(!buyer_xml.contains("RegistrationName"));
    assert_ne!(seen.review_sha256, complete.review_sha256);
    assert_eq!(record_state(&db, PROFILE, id).await, (RecordLockState::Unlocked, RecordDelivery::None));
    type_over(&db, "einvoice_adresar", buyer, &[("Nazov", "Odberateľ a.s.")]).await;
    assert_eq!(preview(&db, PROFILE, id).await.unwrap().xml, EXPECTED);
}

#[sqlx::test(migrations = false)]
async fn self_billed_documents_skip_the_local_validator(pool: sqlx::PgPool) {
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let [invoice, _, note, _] = fill_credit_note(&db).await;
    for (record, code) in [(invoice, "389"), (note, "261")] {
        type_over(&db, "einvoices", record, &[("Type code", code)]).await;
        let seen = preview(&db, PROFILE, record).await.unwrap();
        assert!(seen.can_issue && !seen.requires_validation_override, "{:?}", seen.problems);
        assert!(seen.official_validation.is_none());
        let document = crate::modules::xml::parse(&seen.xml).unwrap();
        assert!(!presets::is_peppol_billing(&document), "{code}");
    }
}

#[test]
fn peppol_detection_uses_the_contract_even_if_type_is_missing() {
    use crate::modules::xml::parse;
    let untyped = EXPECTED.replace("<cbc:InvoiceTypeCode>380</cbc:InvoiceTypeCode>", "");
    assert!(presets::is_peppol_billing(&parse(&untyped).unwrap()));
    assert!(!presets::is_peppol_billing(
        &parse(&untyped.replace("poacc:billing:", "poacc:selfbilling:")).unwrap()
    ));
    assert!(!presets::is_peppol_billing(
        &parse(&untyped.replace("poacc:billing:", "other:profile:")).unwrap()
    ));
}

#[sqlx::test(migrations = false)]
async fn a_record_xml_cannot_carry_stays_listed_and_its_preview_names_the_place(pool: sqlx::PgPool) {
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let broken = fill_invoice(&db, PROFILE, "2020123456").await;
    type_over(&db, "einvoices", broken, &[("Number", "BROKEN")]).await;
    let buyer = values(&db, PROFILE, "einvoices", broken, &["Buyer"]).await[0].parse().unwrap();
    type_over(&db, "einvoice_adresar", buyer, &[("Nazov", "Firma\u{b}s.r.o.")]).await;
    fill_invoice(&db, PROFILE, "2020123456").await;
    let seen = preview(&db, PROFILE, broken).await.unwrap();
    assert!(seen.xml.is_empty());
    assert_eq!(seen.xml_unavailable, crate::i18n::text_args("server-xml-character", &[
        ("column", "Buyer name".into()), ("character", "U+000B".into()),
    ]));
    let listed = crate::modules::einvoicing::prepared::page(&db, crate::auth::rbac::SUPERADMIN, &api::ListPreparedInvoicesRequest {
        profile_name: PROFILE.into(), before_id: 0,
    }).await.unwrap().invoices;
    assert_eq!(listed.iter().map(|invoice| (invoice.number.as_str(), invoice.unreadable)).collect::<Vec<_>>(),
        [("FA-2027-0001", false), ("BROKEN", true)]);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_type_without_a_layout_has_no_xml_and_still_prints(pool: sqlx::PgPool) {
    use crate::auth::rbac;
    use crate::modules::einvoicing::{outgoing, prepared};

    let (db, writer) = setup(&pool, &[]).await;
    // The bundled column refuses both values. A profile can loosen its own.
    let mut preset: serde_json::Value = serde_json::from_str(&local_setup()).unwrap();
    let header = preset["tables"].as_array_mut().unwrap().iter_mut()
        .find(|table| table["name"] == "einvoices").unwrap();
    header["validations"].as_array_mut().unwrap().retain(|rule| rule["column"] != "Type code");
    header["columns"].as_array_mut().unwrap().iter_mut().find(|column| column["name"] == "Type code").unwrap()
        .as_object_mut().unwrap().remove("required");
    import_blueprint(&db, PROFILE, &preset.to_string(), writer.actor).await;
    let id = fill_invoice(&db, PROFILE, "2020123456").await;
    let layout = api::StandardLayout {
        document: api::StandardDocument::Invoice.into(), language: api::DocumentLanguage::Slovak.into(),
    };
    for (code, reason) in [
        ("", crate::i18n::text("server-outgoing-type-missing")),
        ("999", crate::i18n::text_args("server-outgoing-type-unknown", &[("code", "999".into())])),
    ] {
        type_over(&db, "einvoices", id, &[("Type code", code)]).await;
        let seen = preview(&db, PROFILE, id).await.unwrap();
        assert!(seen.can_issue && seen.xml.is_empty() && seen.problems.is_empty(), "{seen:?}");
        assert_eq!((seen.xml_unavailable, seen.issue_date.as_str()), (reason, "2027-01-05"));
        let listed = prepared::page(&db, rbac::SUPERADMIN, &api::ListPreparedInvoicesRequest {
            profile_name: PROFILE.into(), before_id: 0,
        }).await.unwrap().invoices;
        assert_eq!((listed[0].number.as_str(), listed[0].unreadable), ("FA-2027-0001", true));
        let printed = outgoing::print(&db, rbac::SUPERADMIN, &api::InvoiceDocumentRequest {
            profile_name: PROFILE.into(), record_id: id,
            layout: Some(api::invoice_document_request::Layout::Standard(layout)),
        }).await.unwrap();
        assert!(printed.content.starts_with(b"%PDF-"));
        assert!(printed.warnings.iter().any(|warning| warning.ends_with("typ dokladu")), "{:?}", printed.warnings);
    }
}
