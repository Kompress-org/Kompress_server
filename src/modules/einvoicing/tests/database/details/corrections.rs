use super::super::{
    CORRECTION_MAPPING, PROFILE, build_preset, fill_invoice, insert, setup, try_type_over,
    type_over, values,
};
use crate::modules::xml::service;

#[sqlx::test(migrations = false)]
async fn correction_changes_payment_and_party_details_but_reuses_immutable_adjustments(
    pool: sqlx::PgPool,
) {
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
    let id = invoice.to_string();
    insert(
        &db,
        PROFILE,
        "einvoice_adjustments",
        &[
            ("Invoice", &id),
            ("VAT row", "1"),
            ("Charge", "false"),
            ("Reason", "Discount"),
            ("Amount", "10.00"),
        ],
    )
    .await;
    let table = "einvoice_corrections";
    let correction = insert(
        &db,
        PROFILE,
        table,
        &[
            ("Original invoice", &id),
            ("Number", "OP1"),
            ("Issue date", "2027-01-10"),
        ],
    )
    .await;
    type_over(
        &db,
        table,
        correction,
        &[
            ("Buyer registration id", "00001234"),
            ("Seller vat id", "SK1234567890"),
            ("Due date", "2027-01-20"),
            ("Tax point date", "2027-01-05"),
            ("Payment means", "58"),
            ("Contract reference", "Contract X"),
            ("Buyer email", "fix@example.com"),
        ],
    )
    .await;
    for field in [
        "Line total",
        "Discount total",
        "Rounding amount",
        "Prepaid amount",
        "Payable amount",
    ] {
        let error = try_type_over(&db, PROFILE, table, correction, &[(field, "99.00")])
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }
    assert_eq!(
        values(
            &db,
            PROFILE,
            table,
            correction,
            &["Tax exclusive total", "Payable amount"]
        )
        .await,
        ["140.00", "172.20"]
    );
    let template = service::template(&db, PROFILE, CORRECTION_MAPPING)
        .await
        .unwrap();
    let xml = service::export(&db, PROFILE, &template, correction)
        .await
        .unwrap();
    assert!(xml.contains("<cbc:PaymentMeansCode>58</cbc:PaymentMeansCode>"));
    assert!(xml.contains("<cbc:DueDate>2027-01-20</cbc:DueDate>"));
    assert!(xml.contains("<cbc:CompanyID>00001234</cbc:CompanyID>"));
    assert!(xml.contains("<cbc:CompanyID>SK1234567890</cbc:CompanyID>"));
    assert!(xml.contains("<cbc:ElectronicMail>fix@example.com</cbc:ElectronicMail>"));
    assert!(xml.contains("Contract X"));
    assert!(xml.contains(r#"<cbc:InvoicedQuantity unitCode="HUR">10</cbc:InvoicedQuantity>"#));
    assert_eq!(xml.matches("<cac:AllowanceCharge>").count(), 1);
    assert!(xml.contains(r#"<cbc:Amount currencyID="EUR">10.00</cbc:Amount>"#));
}
