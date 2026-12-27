use super::*;
use crate::{AccountSection, PdfSource, WarningCode};

#[tokio::test]
async fn warnings_from_list_and_silent_detail_keep_unknown_codes() {
    let (url,server)=mock(vec![
 json(r#"{"documents":[{"id":7,"updated_at":"2026-12-01T10:00:02Z","warnings":[{"code":"iban_changed","message":"…7541 → …5671"},{"code":"new_supplier","message":"New"},{"code":"sender_mismatch","message":"Different"}]},{"id":8,"updated_at":"2026-12-01T10:00:03Z","warnings":null}],"nextCursor":"next","hasMore":false}"#),
 json(r#"{"id":7,"warnings":[{"code":"later","message":"Keep this"}]}"#)
 ]).await;
    let provider = test_provider(&url);
    let list = provider.inbox(COMPANY, None).await.unwrap();
    let warnings = list.items[0].warnings.as_ref().unwrap();
    assert_eq!(warnings[0].code, WarningCode::IbanChanged);
    assert_eq!(warnings[1].code, WarningCode::NewSupplier);
    assert_eq!(warnings[2].code, WarningCode::SenderMismatch);
    assert!(list.items[1].warnings.is_none());
    let detail = provider.invoice_warnings("7").await.unwrap().unwrap();
    assert_eq!(detail[0].code, WarningCode::Unknown("later".into()));
    assert_eq!(detail[0].message, "Keep this");
    assert!(server.await.unwrap()[1].contains("/inbox/7?silentDownload=true"));
}

#[tokio::test]
async fn pdf_is_silent_and_only_missing_embedded_falls_back() {
    let (url, server) = mock(vec![
        Reply(404, "", "{}"),
        json("%PDF-1.7"),
        json("%PDF-1.4"),
        Reply(403, "", "{}"),
        json("wrong"),
    ])
    .await;
    let p = test_provider(&url);
    assert_eq!(
        p.pdf(Direction::Incoming, "7", PdfSource::Auto)
            .await
            .unwrap()
            .source,
        PdfSource::Generated
    );
    assert_eq!(
        p.pdf(Direction::Outgoing, "8", PdfSource::Auto)
            .await
            .unwrap()
            .source,
        PdfSource::Embedded
    );
    assert_eq!(
        p.pdf(Direction::Incoming, "7", PdfSource::Auto)
            .await
            .unwrap_err()
            .http_status,
        403
    );
    assert!(
        p.pdf(Direction::Outgoing, "8", PdfSource::Generated)
            .await
            .is_err()
    );
    let requests = server.await.unwrap();
    assert!(requests[0].contains("/inbox/7/pdf?silentDownload=true&source=embedded"));
    assert!(requests[1].contains("/inbox/7/pdf?silentDownload=true&source=generated"));
    assert!(requests[2].contains("/invoices/8/pdf?source=embedded"));
}

#[tokio::test]
async fn directory_preserves_unknown_and_false() {
    let (url,server)=mock(vec![json(r#"{"peppolId":"0245:2020123456","registered":true,"receivesInvoices":true,"accessPoint":{"name":"Provider","peppolCertificate":"PSK000123","host":"ap.example.sk"},"name":"Firma s.r.o.","country":"SK","registeredOn":"2026-10-14","checkedAt":"2026-12-05T18:00:00+01:00"}"#),
 json(r#"{"peppolId":"9925:BE0123456789","registered":null,"receivesInvoices":false,"accessPoint":null,"name":null,"country":null,"registeredOn":null,"checkedAt":"2026-12-05T18:00:00+01:00"}"#)]).await;
    let p = test_provider(&url);
    let first = p.participant("SK2020123456").await.unwrap();
    assert_eq!(
        first.access_point.unwrap().peppol_certificate.as_deref(),
        Some("PSK000123")
    );
    assert_eq!(first.registered_on.unwrap().to_string(), "2026-10-14");
    let second = p.participant("9925:BE0123456789").await.unwrap();
    assert_eq!(
        (second.registered, second.receives_invoices),
        (None, Some(false))
    );
    assert!(server.await.unwrap()[0].contains("/participants/SK2020123456"));
}

#[tokio::test]
async fn partial_account_and_notifications_preserve_numbers_and_dates() {
    let (url,server)=mock(vec![
 json(r#"{"dic":2020123456,"sandbox":true,"name":{},"state":"active","balanceCents":9700,"price":0.0400,"pct":80,"other":"secret-value"}"#),
 json(r#"{"transactions":[{"at":"2026-12-01T10:00:00Z","amountCents":-10,"currency":"EUR"},null]}"#),
 json(r#"{"sent":4,"received":2,"consumption":null}"#),
 json(r#"[{"message":"Older","created_at":"2026-12-01T10:00:00Z"},{"message":"New","created_at":"2026-12-04T10:00:00Z"}]"#),
 Reply(204,"","")
 ]).await;
    let p = test_provider(&url);
    let (profile, account) = p.credit_profile(COMPANY).await.unwrap();
    assert_eq!(profile.sandbox, Some(true));
    assert!(profile.company_name.is_empty());
    assert!(account.incomplete);
    assert!(account.fields.iter().all(|s| !s.contains("secret-value")));
    let price = account.entries[0].price.as_ref().unwrap();
    assert_eq!(price.literal, "0.0400");
    assert!(price.currency.is_none());
    assert_eq!(account.entries[0].threshold, Some(80));
    let movements = p.account_page(AccountSection::Movements).await.unwrap();
    assert!(movements.incomplete);
    assert_eq!(
        movements.entries[0]
            .amount
            .as_ref()
            .unwrap()
            .currency
            .as_deref(),
        Some("EUR")
    );
    assert_eq!(
        p.account_page(AccountSection::Monthly)
            .await
            .unwrap()
            .entries[0]
            .received,
        Some(2)
    );
    assert_eq!(
        p.account_page(AccountSection::Notifications)
            .await
            .unwrap()
            .entries[0]
            .message
            .as_deref(),
        Some("New")
    );
    p.set_threshold(80).await.unwrap();
    let request = &server.await.unwrap()[4];
    assert!(request.starts_with("PUT /api/v1/account/notify-threshold "));
    assert!(request.ends_with(r#"{"pct":80}"#));
}

#[tokio::test]
async fn sandbox_injection_requires_verified_sandbox_and_created() {
    let (url, server) = mock(vec![
        json(r#"{"dic":"2020123456","sandbox":false}"#),
        json(r#"{"dic":"2020123456","sandbox":true}"#),
        Reply(201, "", r#"{"id":7,"message_id":"sandbox-inject-7"}"#),
    ])
    .await;
    let p = test_provider(&url);
    assert!(p.inject(COMPANY, XML).await.is_err());
    let result = p.inject(COMPANY, "<CreditNote/>").await.unwrap();
    assert_eq!(result.id.get(), 7);
    assert_eq!(result.message_id, "sandbox-inject-7");
    let requests = server.await.unwrap();
    assert!(requests[2].starts_with("POST /api/v1/sandbox/inbox "));
    assert!(requests[2].ends_with("<CreditNote/>"));
}

#[test]
fn submission_balance_keeps_the_providers_units() {
    let outcome = Response {
        status: reqwest::StatusCode::ACCEPTED,
        body: r#"{"id":1234,"status":"QUEUED","invoiceRef":"FA-2026-0007","sandbox":false,"billing":"bundle","balanceCents":9700}"#.into(),
        replayed: false,
        retry_after: None,
    }.outcome("FA-2026-0007");
    let billing = outcome.billing.unwrap();
    assert_eq!(billing.plan.as_deref(), Some("bundle"));
    let balance = billing.balance.unwrap();
    assert!(balance.currency.is_none() && balance.cents);
    assert_eq!(balance.literal, "9700");
}

#[test]
fn malformed_billing_cannot_change_acceptance_or_invent_a_price() {
    for billing in ["null", "false", r#"{"price":{},"status":"unknown"}"#, "[]"] {
        let reply = Response {
            status: reqwest::StatusCode::ACCEPTED,
            body: format!(r#"{{"id":7,"invoiceRef":"X","status":"QUEUED","sandbox":false,"billing":{billing},"balanceCents":9700}}"#),
            replayed: false,
            retry_after: None,
        }.outcome("X");
        assert_eq!(reply.status, DeliveryStatus::Accepted);
        let facts = reply.billing.unwrap();
        assert!(facts.price.is_none());
        assert_eq!(facts.balance.unwrap().literal, "9700");
    }
}

#[tokio::test]
async fn download_history_is_silent_and_never_relays_keys() {
    let (url, server) = mock(vec![json(r#"{"id":7,"read":false,"downloaded":null,"downloads":[
        {"at":"2026-12-01T10:00:00Z","source":"agent","actor":"Office"},
        {"at":"2026-12-02T10:00:00Z","source":"api","actor":"ipk_redacted"},
        null]}"#)]).await;
    let history = test_provider(&url).download_history("7").await.unwrap();
    assert!(history.incomplete);
    assert_eq!(history.state.read, Some(false));
    assert_eq!(history.state.downloaded, None);
    assert_eq!(history.downloads[0].actor, None);
    assert_eq!(history.downloads[1].actor.as_deref(), Some("Office"));
    assert!(server.await.unwrap()[0].contains("/inbox/7?silentDownload=true"));
}

#[tokio::test]
async fn account_pages_expose_more_entries_without_exposing_the_cursor() {
    let (url, server) = mock(vec![
        json(r#"{"transactions":[{"at":"2026-12-03T00:00:00Z","amount":2,"currency":"EUR"}],"hasMore":true}"#),
        json(r#"{"notifications":[{"at":"2026-12-03T00:00:00Z","message":"New"}],"nextCursor":"private-token"}"#),
        json(r#"{"items":[],"hasMore":false,"nextCursor":"last-checkpoint"}"#),
        json(r#"{"transactions":[],"hasMore":"maybe","nextCursor":null}"#),
    ]).await;
    let provider = test_provider(&url);
    for section in [AccountSection::Movements, AccountSection::Notifications] {
        let page = provider.account_page(section).await.unwrap();
        assert_eq!(page.entries.len(), 1);
        assert!(page.has_more && !page.incomplete);
        assert!(page.fields.iter().all(|field| !field.contains("private-token")));
    }
    let last = provider.account_page(AccountSection::Notifications).await.unwrap();
    assert!(!last.has_more && !last.incomplete);
    let unknown = provider.account_page(AccountSection::Movements).await.unwrap();
    assert!(unknown.incomplete && !unknown.has_more);
    assert_eq!(server.await.unwrap().len(), 4);
}
