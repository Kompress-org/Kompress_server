mod answers;
mod services;

use std::time::Duration;

use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::{Ipostar, Response, report};
use crate::{
    Approval, Connector, DeliveryStatus, Direction, FailureKind, IPOSTAR_ENDPOINT, Kind, Metadata,
    MlsStatus, Provider, Severity, SubmissionIssue, TransferStatus,
};

const TEST_KEY: &str = "ipk_mock_only";
const COMPANY: &str = "0245:2020123456";
const VALIDATION: &str = include_str!("fixtures/validation.json");
const EVIDENCE: &str = include_str!("fixtures/evidence.json");
const XML: &str = "<?xml version=\"1.0\"?><Invoice>Žilina</Invoice>\r\n";
const QUEUED: &str = r#"{"id":812,"invoiceRef":"FA-7","status":"QUEUED","sandbox":true,"warnings":[{"ruleId":"RECEIVER_NOT_IN_PEPPOL","flag":"warning","message":"Recipient unavailable"}]}"#;

fn metadata() -> Metadata {
    Metadata {
        document_id: "FA-7".into(),
        document_type_id: "Invoice".into(),
        process_id: "billing".into(),
        sender_participant_id: COMPANY.into(),
        receiver_participant_id: "0245:9999999997".into(),
        creation_date_time: jiff::Timestamp::UNIX_EPOCH,
    }
}

struct Reply(u16, &'static str, &'static str);
fn json(body: &'static str) -> Reply {
    Reply(200, "", body)
}
fn test_provider(url: &str) -> Provider<'_> {
    Provider(Connector::Ipostar(Ipostar {
        api_key: TEST_KEY,
        endpoint: url,
    }))
}

async fn mock(replies: Vec<Reply>) -> (String, JoinHandle<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/api/v1", listener.local_addr().unwrap());
    let handle = tokio::spawn(async move {
        let mut requests = Vec::new();
        for Reply(status, headers, body) in replies {
            let (mut socket, _) = tokio::time::timeout(Duration::from_secs(20), listener.accept())
                .await
                .unwrap()
                .unwrap();
            let mut raw = Vec::new();
            let mut buf = [0; 4096];
            loop {
                let n = socket.read(&mut buf).await.unwrap();
                assert_ne!(n, 0);
                raw.extend_from_slice(&buf[..n]);
                if let Some(end) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                    let head = std::str::from_utf8(&raw[..end])
                        .unwrap()
                        .to_ascii_lowercase();
                    let len = head
                        .lines()
                        .find_map(|line| line.strip_prefix("content-length: "))
                        .map(|n| n.parse::<usize>().unwrap())
                        .unwrap_or_default();
                    if raw.len() >= end + 4 + len {
                        break;
                    }
                }
            }
            let request = String::from_utf8(raw).unwrap();
            assert!(request.contains("x-api-key: ipk_mock_only\r\n"));
            assert!(!request.lines().next().unwrap().contains(TEST_KEY));
            requests.push(request);
            if status == 0 {
                // Drop the socket after reading the whole request.
                continue;
            }
            let mime = if body.starts_with("%PDF-") {
                "application/pdf"
            } else if body.starts_with('<') {
                "application/xml"
            } else {
                "application/json"
            };
            let reply = format!(
                "HTTP/1.1 {status} Response\r\nConnection: close\r\nContent-Type: {mime}; charset=UTF-8\r\n{headers}Content-Length: {}\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(reply.as_bytes()).await.unwrap();
        }
        requests
    });
    (endpoint, handle)
}

#[tokio::test(start_paused = true)]
async fn pacing_wait_releases_slot_and_observes_later_backoff() {
    let pacer = super::Pacer::new(1);
    let start = Instant::now();
    drop(pacer.admit(None).await.unwrap());
    let mut waiting = std::pin::pin!(pacer.admit(None));
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(waiting.as_mut().poll(&mut context).is_pending());
    assert_eq!(pacer.connections.available_permits(), 1);
    assert!(pacer.next.try_lock().is_ok());

    pacer.observe(reqwest::StatusCode::SERVICE_UNAVAILABLE, Some(4));
    pacer.observe(reqwest::StatusCode::CONFLICT, Some(5));
    pacer.observe(reqwest::StatusCode::TOO_MANY_REQUESTS, Some(1));
    tokio::time::advance(Duration::from_secs(2)).await;
    assert!(waiting.as_mut().poll(&mut context).is_pending());
    assert_eq!(pacer.connections.available_permits(), 1);
    drop(waiting.await.unwrap());
    assert!(Instant::now() >= start + Duration::from_secs(5));

    let start = Instant::now();
    pacer.observe(reqwest::StatusCode::SERVICE_UNAVAILABLE, Some(3600));
    let backoff = pacer.admit(None).await.err().unwrap();
    assert_eq!(backoff.kind, crate::FailureKind::Paused);
    assert_eq!(backoff.retry_after_seconds, Some(3600));
    assert_eq!(Instant::now(), start);
    tokio::time::advance(Duration::from_secs(3599)).await;
    drop(pacer.admit(None).await.unwrap());
    assert!(Instant::now() >= start + Duration::from_secs(3600));
}

#[tokio::test(start_paused = true)]
async fn pacing_after_connection_contention_spaces_actual_starts() {
    let pacer = super::Pacer::new(2);
    let held = pacer.connections.acquire_many(2).await.unwrap();
    let start = || async {
        let _slot = pacer.admit(None).await.unwrap();
        Instant::now()
    };
    let mut first = std::pin::pin!(start());
    let mut second = std::pin::pin!(start());
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(first.as_mut().poll(&mut context).is_pending());
    assert!(second.as_mut().poll(&mut context).is_pending());
    tokio::time::advance(Duration::from_secs(1)).await;
    let earliest = Instant::now() + Duration::from_secs(3);
    pacer.backoff(Some(3));
    drop(held);

    let (a, b) = tokio::join!(first, second);
    assert!(a.min(b) >= earliest);
    assert!(a.max(b) - a.min(b) >= super::SPACING);
}

#[tokio::test(start_paused = true)]
async fn pacing_deadline_rejects_late_admission_without_reserving_a_slot() {
    let pacer = super::Pacer::new(1);
    let start = Instant::now();
    pacer.backoff(Some(10));
    let failure = pacer.admit(Some(start + Duration::from_secs(5))).await.err().unwrap();
    assert!(failure.retryable);
    assert_eq!(Instant::now(), start);
    assert_eq!(pacer.connections.available_permits(), 1);
    assert_eq!(*pacer.next.lock().unwrap(), Some(start + Duration::from_secs(10)));

    // Expired sends must fail even before payload preparation or connection admission.
    let provider = test_provider("http://127.0.0.1:1");
    let result = provider.send(&metadata(), "", uuid::Uuid::from_u128(1), start).await;
    assert_eq!(result.status, DeliveryStatus::Failed);
}

#[test]
fn rejects_ambiguous_reports_and_late_errors() {
    let result = report::validation(VALIDATION).unwrap();
    assert!(result.accepted);
    assert_eq!(result.issues.len(), 1);
    assert_eq!(result.issues[0].severity, Severity::Warning);
    for body in [
        r#"{"valid":true}"#,
        r#"{"valid":true,"errors":0,"issues":[],"valid":false}"#,
        r#"{"valid":true,"errors":0,"issues":[{"flag":{"warning":null},"message":"x","ruleId":"x"}]}"#,
        r#"{"valid":true,"errors":0,"issues":[],"metadata":{"error":true}}"#,
        r#"{"valid":true,"errors":0,"issues":[{"flag":"warning","message":"x","ruleId":"x","severity":"ERROR"}]}"#,
        r#"{"valid":true,"errors":0,"issues":[],"warnings":[{"flag":"fatal","message":"x","ruleId":"x"}]}"#,
        r#"{"valid":true,"errors":0,"issues":[["X","x",null,"warning"]]}"#,
    ] {
        assert!(report::validation(body).is_none());
    }
    let mut report = json!({"valid":true,"errors":0,"issues":vec![json!({"flag":"warning","ruleId":"W","message":"Review"});105]});
    report["issues"][104]["flag"] = "fatal".into();
    let result = report::validation(&report.to_string()).unwrap();
    assert!(!result.accepted);
    assert_eq!(result.issues[0].severity, Severity::Error);
    assert_eq!(result.omitted, 5);
    report["issues"][103]["message"] = " ".into();
    assert!(report::validation(&report.to_string()).is_none());
}

#[test]
fn nullable_warnings_require_complete_validation_and_submission_evidence() {
    let report = report::validation(r#"{"valid":true,"errors":0,"issues":[],"warnings":null}"#).unwrap();
    assert!(report.accepted && report.issues.is_empty());
    for body in [
        r#"{"valid":true,"errors":0,"warnings":null}"#,
        r#"{"valid":true,"errors":0,"issues":null,"warnings":null}"#,
        r#"{"valid":true,"errors":null,"issues":[],"warnings":null}"#,
        r#"{"valid":true,"errors":0,"issues":[],"warnings":{}}"#,
        r#"{"valid":true,"errors":0,"issues":[],"warnings":null,"warnings":[]}"#,
    ] {
        assert!(report::validation(body).is_none());
    }
    let outcome = |body: &str| Response {
        status: reqwest::StatusCode::ACCEPTED,
        body: body.into(),
        replayed: false,
        retry_after: None,
    }.outcome("FA-7");
    let accepted = outcome(r#"{"id":7,"invoiceRef":"FA-7","status":"QUEUED","sandbox":true,"warnings":null}"#);
    assert_eq!(accepted.status, DeliveryStatus::Accepted);
    assert_eq!(accepted.provider_document_id, "7");
    for body in [
        r#"{"id":null,"invoiceRef":"FA-7","status":"QUEUED","sandbox":true,"warnings":null}"#,
        r#"{"id":7,"invoiceRef":"FA-7","status":"QUEUED","sandbox":null,"warnings":null}"#,
        r#"{"id":7,"invoiceRef":"FA-7","status":"QUEUED","sandbox":true,"warnings":{}}"#,
        r#"{"id":7,"invoiceRef":"FA-7","status":"QUEUED","sandbox":true,"warnings":null,"error":"REJECTED"}"#,
    ] {
        assert_eq!(outcome(body).status, DeliveryStatus::Unconfirmed);
    }
}

#[test]
fn refusal_code_survives_invalid_optional_details() {
    let outcome = |status, body: &str| Response {
        status: reqwest::StatusCode::from_u16(status).unwrap(),
        body: body.into(),
        replayed: false,
        retry_after: Some(8),
    }.outcome("FA-7");
    for body in [
        r#"{"error":"IDEMPOTENCY_IN_PROGRESS","id":0,"issues":null}"#,
        r#"{"error":"IDEMPOTENCY_IN_PROGRESS","id":null,"issues":[{}]}"#,
        r#"{"error":"IDEMPOTENCY_IN_PROGRESS","id":"invalid","issues":false}"#,
    ] {
        let pending = outcome(409, body);
        assert_eq!(pending.status, DeliveryStatus::Failed);
        assert_eq!(pending.retry_after_seconds, Some(8));
        assert!(pending.response.contains("IDEMPOTENCY_IN_PROGRESS"));
        assert!(pending.provider_document_id.is_empty());
    }
    for body in [r#"{"message":"NO_SEND_PLAN"}"#, r#"{"error":"FORBIDDEN","message":"NO_SEND_PLAN: text"}"#] {
        assert_eq!(outcome(403, body).response, "HTTP 403: NO_SEND_PLAN");
    }
    let duplicate = outcome(409, r#"{"error":"DUPLICATE_INVOICE_REF","id":7,"issues":{}}"#);
    assert_eq!(duplicate.status, DeliveryStatus::Unconfirmed);
    assert_eq!(duplicate.provider_document_id, "7");
    let missing = outcome(409, r#"{"error":"DUPLICATE_INVOICE_REF","id":0}"#);
    assert!(missing.response.contains("DUPLICATE_INVOICE_REF"));
    assert!(missing.provider_document_id.is_empty());
    let refused = outcome(422, r#"{"error":"VALIDATION_FAILED","id":0,"issues":null}"#);
    assert_eq!(refused.status, DeliveryStatus::Rejected);
    assert!(refused.response.contains("VALIDATION_FAILED"));
    let conflict = outcome(409, r#"{"error":"IDEMPOTENCY_IN_PROGRESS","error":"IDEMPOTENCY_KEY_REUSED"}"#);
    assert_eq!(conflict.status, DeliveryStatus::Unconfirmed);
}

#[test]
fn reference_conflict_is_never_confirmation() {
    let outcome = |status, body: &str| {
        Response {
            status: reqwest::StatusCode::from_u16(status).unwrap(),
            body: body.into(),
            replayed: false,
            retry_after: Some(10),
        }
        .outcome("FA-7")
    };
    let duplicate = outcome(409, r#"{"error":"DUPLICATE_INVOICE_REF","id":42}"#);
    assert_eq!(duplicate.status, DeliveryStatus::Unconfirmed);
    assert_eq!(duplicate.provider_document_id, "42");
    let reused = outcome(409, r#"{"error":"IDEMPOTENCY_KEY_REUSED"}"#);
    assert_eq!(reused.status, DeliveryStatus::Rejected);
    assert_eq!(reused.issue, Some(SubmissionIssue::KeyReused));
    let pending = outcome(409, r#"{"error":"IDEMPOTENCY_IN_PROGRESS"}"#);
    assert_eq!(pending.status, DeliveryStatus::Failed);
    assert_eq!(pending.retry_after_seconds, Some(10));
    for body in [
        r#"{}"#,
        r#"{"id":0,"invoiceRef":"FA-7","status":"QUEUED","sandbox":false}"#,
        r#"{"id":7,"invoiceRef":"OTHER","status":"QUEUED","sandbox":false}"#,
        r#"{"id":7,"invoiceRef":"FA-7","status":"QUEUED","sandbox":false,"error":"REJECTED"}"#,
        r#"{"id":7,"invoiceRef":"FA-7","status":"QUEUED","sandbox":false,"warnings":[{"ruleId":"X","flag":"warning","message":""}]}"#,
    ] {
        assert_eq!(outcome(202, body).status, DeliveryStatus::Unconfirmed);
    }
    assert_eq!(
        outcome(422, r#"{"error":"VALIDATION_FAILED"}"#).status,
        DeliveryStatus::Rejected
    );
    assert_eq!(outcome(503, "timeout").status, DeliveryStatus::Rejected);
    assert_eq!(
        Kind::Ipostar.capabilities().idempotency_window,
        jiff::SignedDuration::from_hours(720)
    );
}

#[test]
fn refused_submissions_free_the_key_and_keep_the_entire_retry_after() {
    for (status, body, issue) in [
        (400, "bad XML", SubmissionIssue::InvalidDocument),
        (402, "", SubmissionIssue::Credit),
        (403, r#"{"error":"NOT_AUTHORIZED_PARTICIPANT"}"#, SubmissionIssue::Participant),
        (422, r#"{"error":"VALIDATION_FAILED"}"#, SubmissionIssue::Validation),
        (429, r#"{"error":"queue_full"}"#, SubmissionIssue::QueueFull),
        (429, r#"{"error":"validation_busy"}"#, SubmissionIssue::ValidationBusy),
        (429, "", SubmissionIssue::RateLimit),
        (503, r#"{"error":"VALIDATOR_UNAVAILABLE"}"#, SubmissionIssue::ValidatorUnavailable),
    ] {
        let reply = Response {
            status: reqwest::StatusCode::from_u16(status).unwrap(),
            body: body.into(), replayed: false, retry_after: Some(3600),
        }.outcome("FA-7");
        assert_eq!(reply.status, DeliveryStatus::Rejected);
        assert_eq!(reply.issue, Some(issue));
        assert_eq!(reply.retry_after_seconds, Some(3600));
    }
}

#[tokio::test]
async fn lost_submission_replays_once_with_the_same_key_and_bytes() {
    let (url, requests) = mock(vec![
        Reply(0, "", ""),
        Reply(202, "Idempotent-Replayed: true\r\n", QUEUED),
    ]).await;
    let key = uuid::Uuid::from_u128(101);
    let response = test_provider(&url).send(&metadata(), XML, key, Instant::now() + Duration::from_secs(30)).await;
    assert!(response.replayed && response.receiver_not_in_peppol);
    assert_eq!(response.status, DeliveryStatus::Accepted);
    let sent = requests.await.unwrap();
    assert_eq!(sent.len(), 2);
    for request in sent {
        assert!(request.contains(&format!("idempotency-key: {key}\r\n")));
        assert_eq!(request.split_once("\r\n\r\n").unwrap().1, XML);
    }
}

#[tokio::test]
async fn duplicate_reference_requires_the_original_xml_to_match_byte_for_byte() {
    for (reply, status, issue) in [
        (json(XML), DeliveryStatus::Accepted, None),
        (json("<Invoice>Žilina</Invoice>"), DeliveryStatus::Rejected, Some(SubmissionIssue::NumberTaken)),
        (Reply(403, "", ""), DeliveryStatus::Unconfirmed, Some(SubmissionIssue::DuplicateUnverified)),
    ] {
        let (url, requests) = mock(vec![
            Reply(409, "", r#"{"error":"DUPLICATE_INVOICE_REF","id":812}"#),
            reply,
        ]).await;
        let result = test_provider(&url).send(
            &metadata(), XML, uuid::Uuid::from_u128(102), Instant::now() + Duration::from_secs(30),
        ).await;
        assert_eq!(result.status, status);
        assert_eq!(result.issue, issue);
        assert_eq!(result.provider_document_id, "812");
        assert!(result.transfer.is_none());
        let requests = requests.await.unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests[1].starts_with("GET /api/v1/invoices/812/xml "));
    }
}

#[tokio::test]
async fn validation_leaves_the_invoice_size_to_the_provider() {
    let (url, requests) = mock(vec![json(VALIDATION)]).await;
    let provider = test_provider(&url);
    let xml = format!("<Invoice>{}</Invoice>", " ".repeat(5_000_000));
    assert!(provider.validate(COMPANY, &xml).await.unwrap().accepted);
    let requests = requests.await.unwrap();
    assert!(requests[0].starts_with("POST /api/v1/validate "));
    assert!(requests[0].ends_with(xml.as_str()));
}

#[tokio::test]
async fn verifies_company_and_sends_exact_bytes_with_stable_key() {
    let (url, requests) = mock(vec![
        json(r#"{"dic":2020123456,"ico":"00123456","name":"Fixture"}"#),
        json(r#"{"environment":"sandbox"}"#),
        json(VALIDATION),
        Reply(202, "", QUEUED),
        Reply(202, "Idempotent-Replayed: true\r\n", QUEUED),
    ])
    .await;
    let provider = test_provider(&url);
    let account = provider.account(COMPANY).await.unwrap();
    assert_eq!(account.sandbox, Some(true));
    assert_eq!(account.company_id, "00123456");
    assert!(provider.validate(COMPANY, XML).await.unwrap().accepted);
    let key = uuid::Uuid::from_u128(123);
    let metadata = metadata();
    let body = provider.submission(&metadata, XML);
    for replay in [false, true] {
        let response = provider
            .send(
                &metadata,
                &body,
                key,
                Instant::now() + Duration::from_secs(30),
            )
            .await;
        assert_eq!(response.status, DeliveryStatus::Accepted);
        assert_eq!(response.sandbox, Some(true));
        assert_eq!(response.transfer, Some(TransferStatus::Queued));
        assert_eq!(response.replayed, replay);
        assert!(response.receiver_not_in_peppol);
        assert!(response.response.contains("RECEIVER_NOT_IN_PEPPOL"));
        assert!(!response.response.contains("QUEUED"));
        assert!(!response.response.contains("Idempotent-Replayed"));
    }
    let requests = requests.await.unwrap();
    assert!(requests[0].starts_with("GET /api/v1/account "));
    assert!(requests[1].starts_with("GET /api/v1/validator "));
    assert!(requests[2].starts_with("POST /api/v1/validate "));
    assert!(!requests[2].contains("idempotency-key"));
    for request in &requests[2..] {
        assert_eq!(request.split_once("\r\n\r\n").unwrap().1, XML);
        assert!(request.contains("content-type: application/xml"));
    }
    for request in &requests[3..] {
        assert!(request.starts_with("POST /api/v1/invoices?attachPdf=false "));
        assert!(request.contains(&format!("idempotency-key: {key}\r\n")));
    }
}

#[tokio::test]
async fn inbox_download_and_outgoing_changes_preserve_distinct_receipt_and_mls() {
    let (url,requests)=mock(vec![
        json(r#"{"documents":[{"id":15,"received_at":"2026-11-27T18:00:00Z","updated_at":"2026-12-01T10:00:00Z","approval":"pending"}],"nextCursor":"page+/=","hasMore":true}"#),
        json(r#"{"documents":[{"id":15,"updated_at":"2026-12-01T10:00:02Z","approval":"approved"}],"nextCursor":"last","hasMore":false}"#),
        json(r#"{"id":15,"direction":"inbound","source":"PEPPOL","sender_id":"0245:9999999997","receiver_id":"0245:2020123456","receipt":{"sent":true,"sent_at":"2026-12-01T10:00:00Z","xml_available":false}}"#),
        json(XML),
        json(r#"{"items":[{"id":812,"updated_at":"2026-12-01T10:00:02Z","status":"SENT","mls_status":"REJECTED","mls_reason":"Test rejection","sandbox":true}],"nextCursor":"out","hasMore":false}"#),
        json(EVIDENCE),
        json("<Receipt/>"),
        json(XML),
        json(r#"{"id":812,"status":"FAILED","error":"Unknown recipient","sandbox":true}"#),
        json("<StandardBusinessDocument/>"),
    ]).await;
    let provider = test_provider(&url);
    let first = provider.inbox(COMPANY, None).await.unwrap();
    assert!(first.has_more);
    assert_eq!(first.items[0].approval, Some(Some(Approval::Pending)));
    assert_eq!(first.items[0].received_at, Some("2026-11-27T18:00:00Z".parse().unwrap()));
    let last = provider
        .inbox(COMPANY, first.next_cursor.as_deref())
        .await
        .unwrap();
    assert_eq!(last.next_cursor.as_deref(), Some("last"));
    assert_eq!(last.items[0].approval, Some(Some(Approval::Approved)));
    let (metadata, xml) = provider.fetch(COMPANY, "15").await.unwrap();
    assert_eq!(metadata["senderParticipantId"], "0245:9999999997");
    assert_eq!(metadata["evidence"]["id"], 15);
    assert_eq!(metadata["evidence"]["direction"], "inbound");
    assert!(metadata["evidence"].get("simulated").is_none());
    assert_eq!(xml, XML);
    provider.acknowledge(COMPANY, "15").await.unwrap();
    let outgoing = provider.outgoing(None).await.unwrap();
    assert_eq!(outgoing.items[0].status, TransferStatus::Sent);
    assert_eq!(outgoing.items[0].mls_status, Some(MlsStatus::Rejected));
    let evidence = provider.evidence(Direction::Outgoing, "812").await.unwrap();
    assert!(
        evidence.simulated == Some(true)
            && evidence.receipt_received == Some(true)
            && evidence.receipt_xml_available
    );
    assert_eq!(evidence.raw, EVIDENCE);
    assert_eq!(provider.receipt("812").await.unwrap(), "<Receipt/>");
    assert_eq!(provider.outgoing_xml("812").await.unwrap(), XML);
    assert_eq!(
        provider.status("812").await.unwrap().status,
        TransferStatus::Failed
    );
    assert_eq!(provider.received_envelope("15").await.unwrap(), "<StandardBusinessDocument/>");
    let requests = requests.await.unwrap();
    assert!(requests[9].starts_with("GET /api/v1/inbox/15/sbd?silentDownload=true "));
    assert!(requests[0].starts_with("GET /api/v1/inbox?updatedSince="));
    assert!(requests[0].contains("includePending=true"));
    assert!(requests[1].contains("cursor=page%2B%2F%3D"));
    assert!(!requests[1].contains("updatedSince"));
    assert!(requests[2].starts_with("GET /api/v1/inbox/15/evidence "));
    assert!(requests[3].starts_with("GET /api/v1/inbox/15/xml?silentDownload=true "));
    assert!(requests[4].contains("excludeDrafts=true"));
    assert!(requests[6].starts_with("GET /api/v1/invoices/812/evidence/receipt "));
}

#[tokio::test]
async fn fails_closed_on_wrong_account_routing_and_unsafe_answers() {
    assert_eq!(IPOSTAR_ENDPOINT, "https://ipostar.app/api/v1");
    assert!(Provider::ipostar("agk_agent").is_err());
    assert!(Provider::ipostar("key\r\nBad: value").is_err());
    let (url, requests) = mock(vec![
        json(r#"{"peppol_id":"0245:9999999997","sandbox":false}"#),
        json(EVIDENCE),
        json(r#"{"documents":[],"hasMore":true,"nextCursor":"a"}"#),
        json(r#"{"id":99,"status":"SENT","sandbox":false}"#),
        Reply(302, "Location: /wrong\r\n", ""),
        Reply(
            401,
            "",
            r#"{"error":"secret text","message":"ipk_mock_only"}"#,
        ),
    ])
    .await;
    let provider = test_provider(&url);
    assert_eq!(
        provider.account(COMPANY).await.unwrap_err().kind,
        FailureKind::AccountMismatch
    );
    assert!(provider.fetch(COMPANY, "812").await.is_err());
    assert!(provider.inbox(COMPANY, Some("a")).await.is_err());
    assert!(provider.status("../").await.is_err());
    assert!(provider.status("812").await.is_err());
    assert_eq!(
        provider.account(COMPANY).await.unwrap_err().http_status,
        302
    );
    let error = provider.account(COMPANY).await.unwrap_err();
    assert!(!format!("{error:?}").contains(TEST_KEY));
    assert_eq!(requests.await.unwrap().len(), 6);
}

/// Opt-in compatibility probe. GET only, no invoice, key logging or mutations.
#[tokio::test]
#[ignore = "requires explicit iPoštár sandbox credentials"]
async fn sandbox_account_smoke() {
    let key = std::env::var("IPOSTAR_SANDBOX_API_KEY").expect("sandbox API key");
    let participant =
        std::env::var("IPOSTAR_SANDBOX_PARTICIPANT").expect("expected sandbox Peppol ID");
    let provider = Provider::ipostar(&key).unwrap();
    let account = tokio::time::timeout(Duration::from_secs(45), provider.account(&participant))
        .await
        .unwrap()
        .unwrap();
    assert!(
        account.sandbox == Some(true) && account.participant_id.eq_ignore_ascii_case(&participant)
    );
}

#[tokio::test]
async fn discovery_never_reads_documents_or_authorizes_empty_routing() {
    let (url, requests) = mock(vec![json(
        r#"{"peppol_id":"0245:2020123456","ico":12345678,"sandbox":true}"#,
    )])
    .await;
    let provider = test_provider(&url);
    let account = provider.test("").await.unwrap();
    assert_eq!(account.participant_id, COMPANY);
    assert_eq!(account.company_id, "12345678");
    assert_eq!(account.sandbox, Some(true));
    assert!(!account.inbox_readable);
    assert!(provider.account("").await.is_err());
    assert!(provider.inbox("", None).await.is_err());
    assert!(provider.validate("", XML).await.is_err());
    assert!(provider.fetch("", "7").await.is_err());
    assert_eq!(requests.await.unwrap().len(), 1);
}

#[tokio::test]
async fn only_discovery_allows_an_absent_peppol_id() {
    let account = r#"{"name":"Example","sandbox":true}"#;
    let (url, requests) = mock(vec![json(account), json(account)]).await;
    let provider = test_provider(&url);
    let result = provider.test("").await.unwrap();
    assert!(result.participant_id.is_empty());
    assert_eq!(result.company_name, "Example");
    assert_eq!(result.sandbox, Some(true));
    assert_eq!(provider.test(COMPANY).await.unwrap_err().kind, FailureKind::AccountMismatch);
    assert_eq!(requests.await.unwrap().len(), 2);
}

#[tokio::test]
async fn verifies_evidence_id_and_distinguishes_unknown_receipt_from_refusal() {
    let (url,requests)=mock(vec![
        json(EVIDENCE),
        json(r#"{"sender_id":"0245:2020123456","receiver_id":"0245:9999999997","simulated":false,"receipt":null}"#),
        json(r#"{"sender_id":"0245:2020123456","receiver_id":"0245:9999999997","simulated":false,"receipt":{"received":false}}"#),
        json(r#"{"sender_id":"0245:2020123456","receiver_id":"0245:9999999997","simulated":false,"receipt":{"received":false,"xml_available":true}}"#),
    ]).await;
    let provider = test_provider(&url);
    assert!(provider.evidence(Direction::Outgoing, "813").await.is_err());
    let missing = provider.evidence(Direction::Outgoing, "812").await.unwrap();
    assert_eq!(missing.receipt_received, None);
    let absent = provider.evidence(Direction::Outgoing, "812").await.unwrap();
    assert_eq!(absent.receipt_received, Some(false));
    assert!(provider.evidence(Direction::Outgoing, "812").await.is_err());
    assert_eq!(requests.await.unwrap().len(), 4);
}

mod live;

#[tokio::test]
async fn only_identified_inbound_evidence_may_omit_simulated() {
    let (url, requests) = mock(vec![
        json(r#"{"id":7,"direction":"inbound","sender_id":"0245:9999999997","receiver_id":"0245:2020123456"}"#),
        json(r#"{"id":7,"direction":"outbound","sender_id":"0245:9999999997","receiver_id":"0245:2020123456"}"#),
        json(r#"{"id":7,"direction":"outbound","sender_id":"0245:9999999997","receiver_id":"0245:2020123456","simulated":null}"#),
        json(r#"{"id":7,"direction":"inbound","sender_id":"0245:9999999997","receiver_id":"0245:2020123456","simulated":true}"#),
        json(r#"{"id":7,"direction":"outbound","sender_id":"0245:9999999997","receiver_id":"0245:2020123456","simulated":true}"#),
        json(r#"{"direction":"inbound","sender_id":"0245:9999999997","receiver_id":"0245:2020123456"}"#),
        json(r#"{"id":7,"sender_id":"0245:9999999997","receiver_id":"0245:2020123456"}"#),
        json(r#"{"id":8,"direction":"inbound","sender_id":"0245:9999999997","receiver_id":"0245:2020123456"}"#),
        json(r#"{"id":7,"direction":"inbound","sender_id":"0245:9999999997","receiver_id":"0245:2020123456","simulated":null}"#),
        json(r#"{"id":7,"direction":"inbound","sender_id":"0245:9999999997","receiver_id":"0245:2020123456","simulated":true,"receipt":{"sandbox":false}}"#),
    ]).await;
    let provider = test_provider(&url);
    let incoming = provider.evidence(Direction::Incoming, "7").await.unwrap();
    assert_eq!(incoming.simulated, None);
    assert!(!incoming.raw.contains("simulated"));
    for _ in 0..3 {
        assert!(provider.evidence(Direction::Outgoing, "7").await.is_err());
    }
    for _ in 0..6 {
        assert!(provider.evidence(Direction::Incoming, "7").await.is_err());
    }
    requests.await.unwrap();
}

#[tokio::test]
async fn failed_sandbox_transfer_has_no_receipt_sample() {
    let (url, requests) = mock(vec![
        json(r#"{"id":7,"direction":"outbound","sender_id":"0245:2020123456","receiver_id":"0245:9999999998","sandbox":true,"simulated":true,"receipt":{"received":false,"xml_available":false,"sandbox":false,"message_id":null,"ref_to_message_id":null,"received_at":null,"timestamp":null}}"#),
        json(r#"{"id":7,"direction":"outbound","sender_id":"0245:2020123456","receiver_id":"0245:9999999998","sandbox":false,"simulated":true}"#),
        json(r#"{"id":7,"direction":"outbound","sender_id":"0245:2020123456","receiver_id":"0245:9999999998","sandbox":true,"simulated":true,"receipt":{"received":true,"xml_available":true,"sandbox":false}}"#),
        json(r#"{"id":7,"direction":"outbound","sender_id":"0245:2020123456","receiver_id":"0245:9999999998","sandbox":true,"simulated":true,"receipt":{"received":false,"xml_available":false,"sandbox":false,"message_id":"unexpected"}}"#),
        json(r#"{"direction":"outbound","sender_id":"0245:2020123456","receiver_id":"0245:9999999998","sandbox":true,"simulated":true,"receipt":{"received":false,"xml_available":false,"sandbox":false}}"#),
    ]).await;
    let provider = test_provider(&url);
    let failed = provider.evidence(Direction::Outgoing, "7").await.unwrap();
    assert_eq!(failed.simulated, Some(true));
    assert_eq!(failed.receipt_received, Some(false));
    assert!(!failed.receipt_xml_available);
    for _ in 0..4 {
        assert!(provider.evidence(Direction::Outgoing, "7").await.is_err());
    }
    requests.await.unwrap();
}

#[tokio::test]
async fn outgoing_pages_resume_the_saved_cursor_and_keep_repeat_ids() {
    let (url, requests) = mock(vec![
        json(r#"{"items":[{"id":812,"updated_at":"2026-12-01T10:00:02Z","status":"SENT"}],"nextCursor":"p+/=","hasMore":true}"#),
        json(r#"{"items":[{"id":812,"updated_at":"2026-12-21T10:00:02Z","status":"SENT","mls_status":"REJECTED"}],"nextCursor":"last","hasMore":false}"#),
    ]).await;
    let provider = test_provider(&url);
    let first = provider.outgoing(None).await.unwrap();
    assert!(first.has_more);
    let last = provider.outgoing(first.next_cursor.as_deref()).await.unwrap();
    assert!(!last.has_more);
    assert_eq!(last.next_cursor.as_deref(), Some("last"));
    assert_eq!(first.items[0].id, last.items[0].id);
    assert_eq!(last.items[0].mls_status, Some(MlsStatus::Rejected));
    let requests = requests.await.unwrap();
    assert!(requests[0].starts_with("GET /api/v1/invoices?updatedSince="));
    assert!(requests[1].starts_with("GET /api/v1/invoices?cursor=p%2B%2F%3D"));
    assert!(requests.iter().all(|request| request.contains("excludeDrafts=true")));
}
