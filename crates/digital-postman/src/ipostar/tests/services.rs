use super::*;
use crate::{PdfSource, WarningCode};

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
    // Neither row tells its approval. That is not the same as having none.
    assert!(list.items.iter().all(|item| item.approval.is_none()));
    let detail = provider.invoice_warnings("7").await.unwrap().unwrap();
    assert_eq!(detail[0].code, WarningCode::Unknown("later".into()));
    assert_eq!(detail[0].message, "Keep this");
    assert!(server.await.unwrap()[1].contains("/inbox/7?silentDownload=true"));
}

#[tokio::test]
async fn pdf_auto_asks_once_per_document_and_keeps_incoming_download_silent() {
    let (url, server) = mock(vec![
        json("%PDF-1.7"),
        json("%PDF-1.4"),
        Reply(404, "", "{}"),
        json("wrong"),
    ]).await;
    let p = test_provider(&url);
    for (direction, id) in [(Direction::Incoming, "7"), (Direction::Outgoing, "8")] {
        assert_eq!(p.pdf(direction, id, PdfSource::Auto).await.unwrap().source, PdfSource::Auto);
    }
    assert_eq!(
        p.pdf(Direction::Incoming, "7", PdfSource::Auto).await.unwrap_err().http_status,
        404
    );
    assert!(p.pdf(Direction::Outgoing, "8", PdfSource::Generated).await.is_err());
    let requests = server.await.unwrap();
    assert_eq!(requests.len(), 4);
    assert!(requests[0].contains("/inbox/7/pdf?silentDownload=true&source=auto"));
    assert!(requests[1].contains("/invoices/8/pdf?source=auto"));
    assert!(requests[2].contains("/inbox/7/pdf?silentDownload=true&source=auto"));
    assert!(requests[3].contains("/invoices/8/pdf?source=generated"));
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

// The replies have the fields of the sandbox of 28 December 2026. A company
// without a card has no name, and one that is not found has no access point.
#[tokio::test]
async fn a_registered_company_is_found_in_every_written_form() {
    let found = r#"{"peppolId":"0245:2020123456","registered":true,"receivesInvoices":true,"accessPoint":{"name":"Provider","peppolCertificate":"PSK000123","host":"ap.example.sk"},"name":null,"country":null,"registeredOn":"2026-06-24","checkedAt":"2026-12-28T15:42:20Z"}"#;
    let missing = r#"{"peppolId":"0245:2020123456","registered":false,"receivesInvoices":false,"name":"Firma s.r.o.","country":"SK","registeredOn":"2026-05-25","checkedAt":"2026-12-28T15:42:22Z"}"#;
    let (url, server) = mock(vec![json(found), json(found), json(found), json(found), json(missing)]).await;
    let p = test_provider(&url);
    for id in ["0245:2020123456", "2020123456", "SK2020123456", " 2020123456 "] {
        let company = p.participant(id).await.unwrap();
        assert_eq!((company.registered, company.receives_invoices), (Some(true), Some(true)), "{id}");
        assert_eq!(company.access_point.unwrap().name.as_deref(), Some("Provider"));
        assert!(company.name.is_none() && company.country.is_none());
    }
    let company = p.participant(COMPANY).await.unwrap();
    assert_eq!((company.registered, company.receives_invoices), (Some(false), Some(false)));
    assert!(company.access_point.is_none() && company.name.is_some());
    assert!(server.await.unwrap()[3].starts_with("GET /api/v1/participants/2020123456 "));
}

/// iPoštár answers "not registered" to a number with a digit too few. The
/// person would then send to nobody instead of correcting the number.
#[tokio::test]
async fn a_mistyped_slovak_number_is_refused_before_anybody_is_asked() {
    let (url, server) = mock(vec![]).await;
    let p = test_provider(&url);
    for id in ["0245:202012345", "0245:20201234567", "0245:SK2020123456", "0245:not-a-number", "0245: 2020123456"] {
        assert_eq!(p.participant(id).await.unwrap_err().kind, FailureKind::Configuration, "{id}");
    }
    assert!(server.await.unwrap().is_empty());
}

#[tokio::test]
async fn threshold_uses_the_documented_request() {
    let (url, server) = mock(vec![Reply(204, "", "")]).await;
    test_provider(&url).set_threshold(80).await.unwrap();
    let request = &server.await.unwrap()[0];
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
    assert_eq!(billing.balance_cents, Some(9700));
}

#[test]
fn malformed_billing_cannot_change_acceptance_or_invent_a_plan() {
    for billing in ["null", "false", r#"{"price":{},"status":"unknown"}"#, "[]"] {
        let reply = Response {
            status: reqwest::StatusCode::ACCEPTED,
            body: format!(r#"{{"id":7,"invoiceRef":"X","status":"QUEUED","sandbox":false,"billing":{billing},"balanceCents":9700}}"#),
            replayed: false,
            retry_after: None,
        }.outcome("X");
        assert_eq!(reply.status, DeliveryStatus::Accepted);
        let facts = reply.billing.unwrap();
        assert!(facts.plan.is_none());
        assert_eq!(facts.balance_cents, Some(9700));
    }
}

#[tokio::test]
async fn download_state_is_silent_and_uses_only_the_named_fields() {
    let (url, server) = mock(vec![json(r#"{"id":7,"read":false,"downloaded":null,"downloads":[{"at":"2026-12-01T10:00:00Z"}]}"#)]).await;
    let state = test_provider(&url).download_state("7").await.unwrap();
    assert_eq!((state.read, state.downloaded), (Some(false), None));
    assert!(server.await.unwrap()[0].contains("/inbox/7?silentDownload=true"));
}
