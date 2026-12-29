#[sqlx::test(migrations = false)]
async fn rounding_and_prepayment_preserve_supplied_totals(pool: sqlx::PgPool) {
    use super::super::{MAPPING, PROFILE, build_preset, fill_invoice, setup, type_over, values};
    use crate::modules::xml::service;
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
    for (delta, previous, expected) in [("-0.02", "184.50", "124.48"), ("0.01", "124.48", "124.51")] {
        type_over(
            &db,
            "einvoices",
            invoice,
            &[("Prepaid amount", "60.00"), ("Rounding amount", delta)],
        )
        .await;
        assert_eq!(values(&db, PROFILE, "einvoices", invoice, &["Payable amount"]).await, [previous]);
        type_over(&db, "einvoices", invoice, &[("Payable amount", expected)]).await;
        assert_eq!(
            values(
                &db,
                PROFILE,
                "einvoices",
                invoice,
                &["Tax total", "Tax inclusive total", "Payable amount"]
            )
            .await,
            ["34.50", "184.50", expected]
        );
        let template = service::template(&db, PROFILE, MAPPING).await.unwrap();
        let xml = service::export(&db, PROFILE, &template, invoice)
            .await
            .unwrap();
        assert!(xml.contains(&format!(
            r#"<cbc:PayableRoundingAmount currencyID="EUR">{delta}</cbc:PayableRoundingAmount>"#
        )));
        assert!(xml.contains(&format!(
            r#"<cbc:PayableAmount currencyID="EUR">{expected}</cbc:PayableAmount>"#
        )));
    }
}
