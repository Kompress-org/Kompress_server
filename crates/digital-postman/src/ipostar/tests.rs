mod answers;
mod services;

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::{Ipostar, Response};
use crate::{
    Approval, Connector, Direction, FailureKind, IPOSTAR_ENDPOINT, MlsStatus, Provider,
    TransferStatus, http::test_client,
};

const TEST_KEY: &str = "ipk_mock_only";
const COMPANY: &str = "0245:2020123456";
const EVIDENCE: &str = include_str!("fixtures/evidence.json");
const XML: &str = "<?xml version=\"1.0\"?><Invoice>Žilina</Invoice>\r\n";

struct Reply(u16, &'static str, &'static str);
fn json(body: &'static str) -> Reply {
    Reply(200, "", body)
}
fn test_provider(url: &str) -> Provider<'_> {
    Provider(Connector::Ipostar(Ipostar {
        client: test_client(),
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
    drop(pacer.admit().await.unwrap());
    let mut waiting = std::pin::pin!(pacer.admit());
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
    let backoff = pacer.admit().await.err().unwrap();
    assert!(backoff.retryable);
    assert_eq!(pacer.connections.available_permits(), 1);
    assert_eq!(*pacer.next.lock().unwrap(), Some(start + Duration::from_secs(3600)));
    assert_eq!(backoff.kind, crate::FailureKind::Paused);
    assert_eq!(backoff.retry_after_seconds, Some(3600));
    assert_eq!(Instant::now(), start);
    tokio::time::advance(Duration::from_secs(3599)).await;
    drop(pacer.admit().await.unwrap());
    assert!(Instant::now() >= start + Duration::from_secs(3600));
}

#[tokio::test(start_paused = true)]
async fn pacing_after_connection_contention_spaces_actual_starts() {
    let pacer = super::Pacer::new(2);
    let held = pacer.connections.acquire_many(2).await.unwrap();
    let start = || async {
        let _slot = pacer.admit().await.unwrap();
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

#[test]
fn refusal_code_survives_invalid_optional_details() {
    let failure = |status, body: &str| Response {
        status: reqwest::StatusCode::from_u16(status).unwrap(),
        body: body.into(),
        retry_after: Some(8),
    }.failure();
    for body in [
        r#"{"error":"IDEMPOTENCY_IN_PROGRESS","id":0,"issues":null}"#,
        r#"{"error":"IDEMPOTENCY_IN_PROGRESS","id":null,"issues":[{}]}"#,
        r#"{"error":"IDEMPOTENCY_IN_PROGRESS","id":"invalid","issues":false}"#,
    ] {
        let pending = failure(409, body);
        assert!(pending.retryable);
        assert_eq!(pending.retry_after_seconds, Some(8));
        assert_eq!(pending.message, "HTTP 409: IDEMPOTENCY_IN_PROGRESS");
    }
    for body in [r#"{"message":"NO_SEND_PLAN"}"#, r#"{"error":"FORBIDDEN","message":"NO_SEND_PLAN: text"}"#] {
        assert_eq!(failure(403, body).message, "HTTP 403: NO_SEND_PLAN");
    }
    let refused = failure(422, r#"{"error":"VALIDATION_FAILED","id":0,"issues":null}"#);
    assert_eq!(refused.message, "HTTP 422: VALIDATION_FAILED");
    assert!(!refused.retryable);
    let conflict = failure(409, r#"{"error":"IDEMPOTENCY_IN_PROGRESS","error":"IDEMPOTENCY_KEY_REUSED"}"#);
    assert_eq!(conflict.message, "HTTP 409");
    assert!(!conflict.retryable);
}

#[test]
fn failures_keep_the_known_code_and_the_entire_retry_after() {
    for (status, body, message, retryable) in [
        (400, "bad XML", "HTTP 400", false),
        (402, "", "HTTP 402", false),
        (403, r#"{"error":"NOT_AUTHORIZED_PARTICIPANT"}"#, "HTTP 403: NOT_AUTHORIZED_PARTICIPANT", false),
        (409, r#"{"error":"DUPLICATE_INVOICE_REF","id":42}"#, "HTTP 409: DUPLICATE_INVOICE_REF", false),
        (409, r#"{"error":"IDEMPOTENCY_KEY_REUSED"}"#, "HTTP 409: IDEMPOTENCY_KEY_REUSED", false),
        (429, r#"{"error":"queue_full"}"#, "HTTP 429: queue_full", true),
        (429, r#"{"error":"validation_busy"}"#, "HTTP 429: validation_busy", true),
        (429, "", "HTTP 429", true),
        (503, r#"{"error":"VALIDATOR_UNAVAILABLE"}"#, "HTTP 503: VALIDATOR_UNAVAILABLE", true),
        (503, "timeout", "HTTP 503", true),
    ] {
        let failure = Response {
            status: reqwest::StatusCode::from_u16(status).unwrap(),
            body: body.into(), retry_after: Some(3600),
        }.failure();
        assert_eq!(failure.kind, FailureKind::Http);
        assert_eq!(failure.http_status, i32::from(status));
        assert_eq!(failure.message, message);
        assert_eq!(failure.retryable, retryable, "{message}");
        assert_eq!(failure.retry_after_seconds, Some(3600));
    }
}

#[tokio::test]
async fn verifies_company_and_reads_the_environment_from_the_validator() {
    let (url, requests) = mock(vec![
        json(r#"{"dic":2020123456,"ico":"00123456","name":"Fixture"}"#),
        json(r#"{"environment":"sandbox"}"#),
    ])
    .await;
    let provider = test_provider(&url);
    let account = provider.account(COMPANY).await.unwrap();
    assert_eq!(account.sandbox, Some(true));
    assert_eq!(account.company_id, "00123456");
    let requests = requests.await.unwrap();
    assert!(requests[0].starts_with("GET /api/v1/account "));
    assert!(requests[1].starts_with("GET /api/v1/validator "));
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
    assert!(Provider::ipostar(test_client(), "agk_agent").is_err());
    assert!(Provider::ipostar(test_client(), "key\r\nBad: value").is_err());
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
    let provider = Provider::ipostar(test_client(), &key).unwrap();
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
