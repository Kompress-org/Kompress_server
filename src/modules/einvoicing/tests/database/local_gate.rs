//! Exercise Check with controlled local validator responses and no provider calls.
use super::*;
use crate::modules::einvoicing::{
    LocalValidators, format::{Checked, Issue, Severity}, local_validation::{LocalCheck, Report},
};
use jiff::civil::Date;
use uuid::Uuid;

fn review(local: LocalCheck) -> Checked {
    let mut checked = Checked { issues: Vec::new(), due_date: None, requires_provider: true, official: None };
    checked.apply_local_report(&local);
    checked
}

#[tokio::test]
async fn no_selected_validator_defers_to_the_provider_without_a_warning() {
    let local = LocalValidators::default().check(EXPECTED).await;
    let checked = review(local);
    assert!(checked.can_send() && checked.requires_provider);
    assert!(checked.issues.is_empty() && checked.official.is_none());
}

#[cfg(unix)]
#[tokio::test]
async fn failed_helper_returns_a_warning_without_suppressing_provider_validation() {
    let dir = tempfile::tempdir().unwrap();
    let helper = LocalValidators::test_helper(dir.path(), "exit 1");
    let checked = review(helper.check(EXPECTED).await);
    assert!(checked.can_send() && checked.requires_provider);
    assert_eq!(checked.issues[0].severity, Severity::Warning);
    assert!(checked.official.is_none());
}

#[test]
fn unavailable_validator_warns_and_still_requires_the_provider() {
    let mut checked = review(LocalCheck::Attempted(None));
    assert!(checked.can_send() && checked.requires_provider);
    assert!(checked.official.is_none());
    assert_eq!(checked.issues.len(), 1);
    assert_eq!(checked.issues[0].severity, Severity::Warning);
    assert_eq!(checked.issues[0].message, crate::i18n::text("server-invoice-local-unavailable"));
    checked.issues.push(Issue {
        severity: Severity::Error,
        path: "Channel".into(),
        message: "Invalid sender".into(),
    });
    assert!(!checked.can_send());
}

#[test]
fn only_errors_in_a_current_report_block_check() {
    for severity in [None, Some(Severity::Warning), Some(Severity::Error)] {
        let checked = review(LocalCheck::Attempted(Some(Report::fixture(severity))));
        assert_eq!(checked.can_send(), severity != Some(Severity::Error));
        assert!(checked.requires_provider);
        assert_eq!(checked.official.unwrap().has_errors(), severity == Some(Severity::Error));
    }
}

// Provider and mapping fixtures pass a known successful local result. Tests
// explicitly exercising installed validators use service::check_document.
pub(super) async fn fixture_check(
    db: &DatabaseContext,
    request: &api::CheckDocumentRequest,
    actor: Option<Uuid>,
    today: Date,
) -> Result<api::CheckDocumentResponse, tonic::Status> {
    service::check_with_validator(db, request, actor, today, None, async |_| {
        LocalCheck::Attempted(Some(Report::fixture(None)))
    })
    .await
}

async fn checked(
    db: &DatabaseContext,
    request: &api::CheckDocumentRequest,
    report: Option<Report>,
) -> api::CheckDocumentResponse {
    service::check_with_validator(db, request, None, date(2027, 2, 4), None, async move |_| {
        LocalCheck::Attempted(report)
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
    type_over(&db, "einvoices", id, &[("Buyer name", "")]).await;

    let dir = tempfile::tempdir().unwrap();
    let helper = crate::modules::einvoicing::LocalValidators::test_helper(
        dir.path(),
        r#"while IFS= read -r line; do printf '%s\n' "$line"; done > checked.xml
printf '%s' "$line" >> checked.xml
printf '{"version":"%s","issues":[{"layer":"en16931","severity":"error","rule_id":"BR-07","location":"/Invoice/AccountingCustomerParty","message":"Missing buyer name"}]}' "$1""#,
    );
    let result = service::check_with_validator(
        &db,
        &input(CHANNEL, id),
        None,
        date(2027, 2, 4),
        None,
        async move |xml| helper.check(xml).await,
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
    type_over(&db, "einvoices", id, &[("Buyer name", "Odberateľ a.s.")]).await;
    type_over(&db, "einvoices", id, &[("Number", "FIXED")]).await;
    assert!(seen.lock().unwrap().is_empty());
}

#[sqlx::test(migrations = false)]
async fn only_local_errors_keep_the_draft_editable(pool: sqlx::PgPool) {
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
    assert_eq!(
        values(&db, PROFILE, "einvoices", id, &["row_revision"]).await,
        revision
    );
    type_over(&db, "einvoices", id, &[("Number", "FIX-1")]).await;
    let unavailable = checked(&db, &request, None).await;
    assert!(unavailable.can_send && unavailable.xml.contains("FIX-1"));
    assert_eq!(unavailable.freeze_state(), RowFreezeState::Frozen);
    assert!(unavailable.official_validation.is_none());
    assert!(unavailable.issues.iter().any(|issue| issue.severity() == api::Severity::Warning
        && issue.message == crate::i18n::text("server-invoice-local-unavailable")));
    let warned = checked(&db, &request, Some(Report::fixture(Some(Severity::Warning)))).await;
    assert!(warned.can_send);
    assert_eq!(warned.freeze_state(), RowFreezeState::Frozen);
    assert_eq!(warned.official_validation.unwrap().issues[0].severity(), api::Severity::Warning);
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
            LocalCheck::Attempted(Some(Report::fixture(None)))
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
async fn billing_credit_uses_available_reports_and_self_billing_skips_the_local_validator(pool: sqlx::PgPool) {
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let (endpoint, seen) = sapi_stub(Box::new(access_point)).await;
    let [invoice, _, note, _] = fill_credit_note(&db).await;
    for (record, code, sender) in [
        (note, "381", "0245:2020123456"),
        (invoice, "389", "0245:2020654321"),
        (note, "261", "0245:2020654321"),
    ] {
        service::put_channel(&db, api::Channel {
            participant_id: sender.into(),
            ..outgoing_sapi_channel(endpoint.clone())
        }).await.unwrap();
        type_over(&db, "einvoices", record, &[("Type code", code)]).await;
        let request = input(CHANNEL, record);
        if code != "381" {
            let result = service::check_with_validator(&db, &request, None, date(2027, 2, 4), None,
                async |_| panic!("unexpected local validation of a self-billed document")).await.unwrap();
            assert!(result.can_send, "{:?}", result.issues);
            assert!(result.official_validation.is_none());
            assert_eq!(result.freeze_state(), RowFreezeState::Frozen);
            continue;
        }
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
    assert!(!presets::is_peppol_billing(
        &parse(&untyped.replace("poacc:billing:", "poacc:selfbilling:")).unwrap()
    ));
    assert!(!presets::is_peppol_billing(
        &parse(&untyped.replace("poacc:billing:", "other:profile:")).unwrap()
    ));
}

#[sqlx::test(migrations = false)]
async fn a_record_xml_cannot_carry_stays_listed_and_check_names_the_place(pool: sqlx::PgPool) {
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let (endpoint, _) = sapi_stub(Box::new(access_point)).await;
    service::put_channel(&db, outgoing_sapi_channel(endpoint)).await.unwrap();
    if crate::auth::rbac::init_rbac(&pool).await.is_err() {
        crate::auth::rbac::reload(&pool).await.unwrap();
    }
    let broken = fill_invoice(&db, PROFILE, "2020123456").await;
    type_over(&db, "einvoices", broken, &[("Number", "BROKEN"), ("Buyer name", "Firma\u{b}s.r.o.")]).await;
    fill_invoice(&db, PROFILE, "2020123456").await;
    let listed = crate::modules::einvoicing::prepared::page(&db, crate::auth::rbac::SUPERADMIN, &api::ListPreparedInvoicesRequest {
        profile_name: PROFILE.into(), channel: CHANNEL.into(), before_id: 0,
    }).await.unwrap().invoices;
    assert_eq!(listed.iter().map(|invoice| (invoice.number.as_str(), invoice.unreadable)).collect::<Vec<_>>(),
        [("FA-2027-0001", false), ("BROKEN", true)]);
    let refused = service::check_document(&db, &input(CHANNEL, broken), None, date(2027, 1, 10)).await.unwrap_err();
    assert_eq!(refused.message(), crate::i18n::text_args("server-xml-character", &[
        ("column", "Buyer name".into()), ("character", "U+000B".into()),
    ]));
}
