//! Exercise Check with controlled local validator responses and no provider calls.
use super::*;
use crate::modules::einvoicing::{format::Severity, local_validation::Report};
use jiff::civil::Date;
use uuid::Uuid;

// Provider and mapping fixtures pass a known successful local result. Tests
// explicitly exercising installed validators use service::check_document.
pub(super) async fn fixture_check(
    db: &DatabaseContext,
    request: &api::CheckDocumentRequest,
    actor: Option<Uuid>,
    today: Date,
) -> Result<api::CheckDocumentResponse, tonic::Status> {
    service::check_with_validator(db, request, actor, today, None, async |_| {
        Some(Report::fixture(None))
    })
    .await
}

async fn checked(
    db: &DatabaseContext,
    request: &api::CheckDocumentRequest,
    report: Option<Report>,
) -> api::CheckDocumentResponse {
    service::check_with_validator(db, request, None, date(2027, 2, 4), None, async move |_| {
        report
    })
    .await
    .unwrap()
}

fn input(channel: &str, record_id: i64) -> api::CheckDocumentRequest {
    api::CheckDocumentRequest {
        profile_name: PROFILE.into(),
        channel: channel.into(),
        record_id,
    }
}

#[cfg(unix)]
#[sqlx::test(migrations = false)]
async fn missing_buyer_name_is_reported_before_any_freeze(pool: sqlx::PgPool) {
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let (endpoint, seen) = sapi_stub(Box::new(access_point)).await;
    service::put_channel(&db, outgoing_sapi_channel(endpoint))
        .await
        .unwrap();
    let id = fill_invoice(&db, PROFILE, "2020123456").await;
    let buyer = values(&db, PROFILE, "einvoices", id, &["Buyer"]).await[0]
        .parse()
        .unwrap();
    type_over(&db, "einvoice_parties", buyer, &[("Name", "")]).await;

    let dir = tempfile::tempdir().unwrap();
    let helper = crate::modules::einvoicing::LocalValidators::test_helper(
        dir.path(),
        r#"cat > checked.xml
printf '{"version":"%s","issues":[{"layer":"en16931","severity":"error","rule_id":"BR-07","location":"/Invoice/AccountingCustomerParty","message":"Missing buyer name"}]}' "$1""#,
    );
    let result = service::check_with_validator(
        &db,
        &input(CHANNEL, id),
        None,
        date(2027, 2, 4),
        None,
        async move |xml| helper.validate(xml).await,
    )
    .await
    .unwrap();
    assert_eq!(
        std::fs::read_to_string(dir.path().join("checked.xml")).unwrap(),
        result.xml
    );
    let (_, customer) = result
        .xml
        .split_once("<cac:AccountingCustomerParty>")
        .unwrap();
    let (buyer_xml, _) = customer
        .split_once("</cac:AccountingCustomerParty>")
        .unwrap();
    assert!(!buyer_xml.contains("RegistrationName"));
    assert!(!result.can_send);
    assert_eq!(result.freeze_state(), RowFreezeState::Open);
    let report = result.official_validation.unwrap();
    assert_eq!(report.issues[0].rule_id, "BR-07");
    assert_eq!(report.issues[0].message, "Missing buyer name");
    type_over(
        &db,
        "einvoice_parties",
        buyer,
        &[("Name", "Odberateľ a.s.")],
    )
    .await;
    type_over(&db, "einvoices", id, &[("Number", "FIXED")]).await;
    assert!(seen.lock().unwrap().is_empty());
}

#[sqlx::test(migrations = false)]
async fn peppol_errors_and_missing_reports_leave_the_invoice_editable(pool: sqlx::PgPool) {
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let (endpoint, seen) = sapi_stub(Box::new(access_point)).await;
    service::put_channel(&db, outgoing_sapi_channel(endpoint))
        .await
        .unwrap();
    let id = fill_invoice(&db, PROFILE, "2020123456").await;
    let request = input(CHANNEL, id);
    let revision = values(&db, PROFILE, "einvoices", id, &["row_revision"]).await;
    let failed = checked(&db, &request, Some(Report::fixture(Some(Severity::Error)))).await;
    assert_eq!(failed.xml, EXPECTED);
    assert!(!failed.can_send);
    assert_eq!(failed.freeze_state(), RowFreezeState::Open);
    let report = failed.official_validation.unwrap();
    assert_eq!(report.issues[0].rule_id, "TEST-001");
    assert_eq!(report.issues[0].severity(), api::Severity::Error);
    let unavailable = checked(&db, &request, None).await;
    assert!(!unavailable.can_send && unavailable.official_validation.is_none());
    assert_eq!(unavailable.freeze_state(), RowFreezeState::Open);
    assert!(
        unavailable
            .issues
            .iter()
            .any(|issue| issue.severity() == api::Severity::Error
                && issue.message == crate::i18n::text("server-invoice-local-unavailable"))
    );
    assert_eq!(
        values(&db, PROFILE, "einvoices", id, &["row_revision"]).await,
        revision
    );
    type_over(&db, "einvoices", id, &[("Number", "FIX-1")]).await;
    let warned = checked(
        &db,
        &request,
        Some(Report::fixture(Some(Severity::Warning))),
    )
    .await;
    assert!(warned.can_send && warned.xml.contains("FIX-1"));
    assert_eq!(warned.freeze_state(), RowFreezeState::Frozen);
    assert_eq!(
        warned.official_validation.unwrap().issues[0].severity(),
        api::Severity::Warning
    );
    let failed = checked(&db, &request, None).await;
    assert!(!failed.can_send);
    assert_eq!(failed.freeze_state(), RowFreezeState::Frozen);
    assert!(
        try_type_over(&db, PROFILE, "einvoices", id, &[("Number", "FIX-2")])
            .await
            .is_err()
    );
    assert!(seen.lock().unwrap().is_empty());
}

#[sqlx::test(migrations = false)]
async fn a_successful_report_cannot_freeze_bytes_edited_during_validation(pool: sqlx::PgPool) {
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let (endpoint, seen) = sapi_stub(Box::new(access_point)).await;
    service::put_channel(&db, outgoing_sapi_channel(endpoint))
        .await
        .unwrap();
    let id = fill_invoice(&db, PROFILE, "2020123456").await;
    let request = input(CHANNEL, id);
    let result =
        service::check_with_validator(&db, &request, None, date(2027, 1, 10), None, async |xml| {
            assert_eq!(xml, EXPECTED);
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                type_over(&db, "einvoices", id, &[("Number", "EDIT-1")]),
            )
            .await
            .expect("Check held the invoice while validating");
            Some(Report::fixture(None))
        })
        .await;
    assert_eq!(result.unwrap_err().code(), tonic::Code::Aborted);
    type_over(&db, "einvoices", id, &[("Number", "EDIT-2")]).await;
    let current = checked(&db, &request, Some(Report::fixture(None))).await;
    assert!(current.can_send && current.xml.contains("EDIT-2"));
    assert_eq!(current.freeze_state(), RowFreezeState::Frozen);
    assert!(seen.lock().unwrap().is_empty());
}

#[sqlx::test(migrations = false)]
async fn credit_notes_and_buyer_issued_documents_require_a_local_report(pool: sqlx::PgPool) {
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let (endpoint, seen) = sapi_stub(Box::new(access_point)).await;
    let [invoice, _, note, _] = fill_credit_note(&db).await;
    for ((name, format, mapping), table, record, code, sender) in [
        (
            (CREDIT_NOTE_CHANNEL, CREDIT_NOTE_FORMAT, CREDIT_NOTE_MAPPING),
            "einvoice_credit_notes",
            note,
            "381",
            "0245:2020123456",
        ),
        (
            self_billing::INVOICE,
            "einvoices",
            invoice,
            "389",
            "0245:2020654321",
        ),
        (
            self_billing::CREDIT,
            "einvoice_credit_notes",
            note,
            "261",
            "0245:2020654321",
        ),
    ] {
        service::put_channel(
            &db,
            api::Channel {
                name: name.into(),
                format: format.into(),
                mapping: mapping.into(),
                participant_id: sender.into(),
                ..outgoing_sapi_channel(endpoint.clone())
            },
        )
        .await
        .unwrap();
        type_over(&db, table, record, &[("Type code", code)]).await;
        let request = input(name, record);
        let failed = checked(&db, &request, None).await;
        assert!(!failed.can_send);
        assert!(failed.issues.iter().any(|issue| issue.path == "Peppol"));
        assert_eq!(failed.freeze_state(), RowFreezeState::Open);
        let rejected = checked(&db, &request, Some(Report::fixture(Some(Severity::Error)))).await;
        assert!(!rejected.can_send);
        assert_eq!(rejected.freeze_state(), RowFreezeState::Open);
        assert_eq!(rejected.official_validation.unwrap().issues.len(), 1);
    }
    assert!(seen.lock().unwrap().is_empty());
}

#[test]
fn peppol_detection_uses_the_contract_even_if_type_is_missing() {
    use crate::modules::xml::parse;
    let untyped = EXPECTED.replace("<cbc:InvoiceTypeCode>380</cbc:InvoiceTypeCode>", "");
    assert!(presets::is_peppol_billing(&parse(&untyped).unwrap()));
    assert!(presets::is_peppol_billing(
        &parse(&untyped.replace("poacc:billing:", "poacc:selfbilling:")).unwrap()
    ));
    assert!(!presets::is_peppol_billing(
        &parse(&untyped.replace("poacc:billing:", "other:profile:")).unwrap()
    ));
}
