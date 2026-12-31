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
    assert_eq!(record_state(&db, PROFILE, id).await, (RowFreezeState::Open, RecordDelivery::None));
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
        assert!(seen.can_issue && !seen.requires_validation_override, "{:?}", seen.issues);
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
