use super::{COMPANY, Reply, json as response, mock, test_provider};
use crate::{Approval, Kind, answers::*};
use serde_json::json;

fn answer(status: AnswerStatus) -> Answer {
    Answer {
        status,
        reason_code: None,
        reason: None,
    }
}

#[tokio::test]
async fn approval_and_response_are_exclusive() {
    let (url, calls) = mock(vec![
        response(r#"{"id":1234,"approval":"approved","approvalBy":"majiteľ (API)","approvalAt":"2026-11-30T09:15:00Z","approvalNote":null,"response":{"status":"QUEUED"}}"#),
        response(r#"{"id":1235,"approval":"rejected","response":{"status":"SENT","id":88,"message_id":"7f3c…","message":"Odpoveď dodávateľovi cez Peppol je odoslaná."}}"#),
        Reply(202, "", r#"{"status":"SENT"}"#),
        Reply(202, "", r#"{"status":"SANDBOX"}"#),
    ]).await;
    let provider = test_provider(&url);
    let approved = provider
        .answer_invoice(
            "1234",
            Some(Approval::Pending),
            &answer(AnswerStatus::Accepted),
            Some("Reviewed"),
        )
        .await
        .unwrap();
    assert_eq!(approved.receipt.delivery, AnswerDelivery::Queued);
    assert_eq!(
        approved.decision.unwrap().approval,
        Some(Approval::Approved)
    );
    let mut rejection = Answer {
        status: AnswerStatus::Rejected,
        reason_code: Some(AnswerReason::Reference),
        reason: Some("Neobjednaná služba".into()),
    };
    let rejected = provider
        .answer_invoice("1235", Some(Approval::Approved), &rejection, None)
        .await
        .unwrap();
    assert_eq!(rejected.receipt.id.unwrap().get(), 88);
    assert_eq!(rejected.receipt.delivery, AnswerDelivery::Sent);
    rejection.reason = Some("Nesprávna objednávka".into());
    assert!(
        provider
            .answer_invoice("1236", None, &rejection, None)
            .await
            .unwrap()
            .decision
            .is_none()
    );
    let paid = provider
        .answer_invoice(
            "1237",
            Some(Approval::Rejected),
            &answer(AnswerStatus::Paid),
            None,
        )
        .await
        .unwrap();
    assert_eq!(paid.receipt.delivery, AnswerDelivery::Sandbox);
    let requests = calls.await.unwrap();
    for (request, (path, body)) in requests.iter().zip([
        ("1234/approve", json!({"notify_supplier":true, "note":"Reviewed"})),
        (
            "1235/reject",
            json!({"note":"Neobjednaná služba","notify_supplier":true,"reason_code":"REF"}),
        ),
        (
            "1236/response",
            json!({"status":"RE","reasonCode":"REF","reason":"Nesprávna objednávka"}),
        ),
        ("1237/response", json!({"status":"PD"})),
    ]) {
        assert!(request.starts_with(&format!("POST /api/v1/inbox/{path} ")));
        assert!(!request.to_ascii_lowercase().contains("idempotency-key"));
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(request.split_once("\r\n\r\n").unwrap().1)
                .unwrap(),
            body
        );
    }
}

#[tokio::test]
async fn saved_approval_survives_unsent_notification() {
    use AnswerDelivery::*;
    let (url, calls) = mock(vec![
        response(r#"{"id":1,"approval":"approved","response":{"status":"NOT_SENT","error":"not_supported"}}"#),
        response(r#"{"id":1,"approval":"approved","response":{"status":"NOT_SENT","error":"not_peppol"}}"#),
        response(r#"{"id":1,"approval":"approved","response":{"status":"NOT_SENT","error":"unavailable"}}"#),
        response(r#"{"id":1,"approval":"approved","response":{"status":"FAILED"}}"#),
        response(r#"{"id":1,"approval":"approved","response":{"status":"unexpected"}}"#),
    ]).await;
    for expected in [NotSupported, NotPeppol, Unavailable, Failed, Unknown] {
        let outcome = test_provider(&url)
            .answer_invoice(
                "1",
                Some(Approval::Pending),
                &answer(AnswerStatus::Accepted),
                None,
            )
            .await
            .unwrap();
        assert_eq!(outcome.decision.unwrap().approval, Some(Approval::Approved));
        assert_eq!(outcome.receipt.delivery, expected);
    }
    calls.await.unwrap();
}

#[tokio::test]
async fn refusal_is_specific_to_the_route() {
    use AnswerDelivery::*;
    let (url, calls) = mock(vec![
        Reply(409, "", r#"{"error":"not_supported"}"#),
        Reply(409, "", "{}"),
        Reply(403, "", r#"{"error":"company_denied_invoice_response"}"#),
        Reply(400, "", "{}"),
        Reply(422, "", r#"{"error":"invalid"}"#),
        Reply(503, "", "{}"),
    ])
    .await;
    for (approval, expected) in [
        (None, NotSupported),
        (Some(Approval::Pending), Conflict),
        (None, Forbidden),
        (None, BadRequest),
        (None, Invalid),
        (None, Unavailable),
    ] {
        let outcome = test_provider(&url)
            .answer_invoice("1", approval, &answer(AnswerStatus::Accepted), None)
            .await
            .unwrap();
        assert!(outcome.decision.is_none());
        assert_eq!(outcome.receipt.delivery, expected);
    }
    calls.await.unwrap();
}

#[tokio::test]
async fn approval_without_notification_uses_only_the_private_note() {
    let (url, calls) = mock(vec![
        response(r#"{"id":7,"approval":"approved","approvalNote":"For our team"}"#),
        response(r#"{"id":7,"approval":"rejected","approvalNote":null}"#),
        Reply(409, "", "{}"),
    ]).await;
    let provider = test_provider(&url);
    let saved = provider.decide_invoice("7", AnswerStatus::Accepted, Some("For our team")).await.unwrap();
    assert_eq!(saved.approval_note.as_deref(), Some("For our team"));
    let changed = provider.decide_invoice("7", AnswerStatus::Rejected, None).await.unwrap();
    assert_eq!(changed.approval, Some(Approval::Rejected));
    assert_eq!(provider.decide_invoice("7", AnswerStatus::Accepted, None).await.unwrap_err().http_status, 409);
    let requests = calls.await.unwrap();
    for (request, (path, body)) in requests.iter().zip([
        ("approve", json!({"notify_supplier":false,"note":"For our team"})),
        ("reject", json!({"notify_supplier":false})),
        ("approve", json!({"notify_supplier":false})),
    ]) {
        assert!(request.starts_with(&format!("POST /api/v1/inbox/7/{path} ")));
        assert_eq!(serde_json::from_str::<serde_json::Value>(request.split_once("\r\n\r\n").unwrap().1).unwrap(), body);
    }
}

#[tokio::test]
async fn the_history_reads_the_live_rows_and_an_unknown_shape_is_incomplete() {
    assert!(!Kind::SapiSk.capabilities().invoice_answers);
    assert!(Kind::Ipostar.capabilities().invoice_answers);
    let (url, calls) = mock(vec![
        response(r#"{"responses":[]}"#),
        response("[]"),
        response(r#"{"responses":[
            {"id":41,"inbound_id":7,"status_code":"AB","reason_code":null,"reason":null,"status":"SANDBOX","error":null,
             "attempts":0,"created_at":"2026-12-28T15:20:00.123Z","sent_at":null,"sbdh_instance_id":"b1"},
            {"id":43,"inbound_id":7,"status_code":"UQ","reason_code":"PRI","reason":"Iná cena","status":"QUEUED","error":null,
             "attempts":2,"created_at":"2026-12-28T15:21:00Z","sent_at":null,"sbdh_instance_id":"b2"}
        ]}"#),
        response(r#"{"responses":[
            {"id":41,"inbound_id":7,"status_code":"AB","reason_code":null,"status":"SENT","created_at":"2026-12-28T15:20:00Z"},
            {"id":44,"inbound_id":7,"status_code":"XX","reason_code":null,"status":"SENT","created_at":"2026-12-28T15:22:00Z"},
            {"id":45,"inbound_id":7,"status_code":"AP","reason_code":null,"status":"LATER","created_at":"2026-12-28T15:23:00Z"},
            {"id":46,"inbound_id":8,"status_code":"AP","reason_code":null,"status":"SENT","created_at":"2026-12-28T15:24:00Z"}
        ]}"#),
        response(r#"[{"id":88,"response_code":"AP","status":"SENT","created_at":"2026-11-30T09:15:00Z"}]"#),
        response(r#"{"answers":[]}"#),
        response(r#"{"responses":null}"#),
    ]).await;
    let provider = test_provider(&url);
    let none = AnswerHistory { answers: Vec::new(), complete: true };
    for _ in 0..2 {
        assert_eq!(provider.invoice_answers("7").await.unwrap(), none);
    }
    let history = provider.invoice_answers("7").await.unwrap();
    assert!(history.complete);
    let [first, second] = &history.answers[..] else { panic!("{history:?}") };
    assert_eq!((first.id.get(), first.answer.clone(), first.delivery), (41, answer(AnswerStatus::Received), AnswerDelivery::Sandbox));
    assert_eq!(first.created_at, "2026-12-28T15:20:00.123Z".parse().unwrap());
    assert_eq!((second.id.get(), second.delivery), (43, AnswerDelivery::Queued));
    assert_eq!(second.answer, Answer {
        status: AnswerStatus::Disputed, reason_code: Some(AnswerReason::Price), reason: Some("Iná cena".into()),
    });
    let partial = provider.invoice_answers("7").await.unwrap();
    assert!(!partial.complete);
    assert_eq!(partial.answers.iter().map(|row| row.id.get()).collect::<Vec<_>>(), [41]);
    for _ in 0..3 {
        assert_eq!(provider.invoice_answers("7").await.unwrap(), AnswerHistory::default());
    }
    let requests = calls.await.unwrap();
    assert!(requests[0].starts_with("GET /api/v1/inbox/7/responses "));
}

#[tokio::test]
async fn a_lost_document_is_told_from_one_that_can_not_be_asked() {
    let (url, calls) = mock(vec![
        Reply(404, "", "{}"),
        Reply(410, "", "{}"),
        Reply(503, "", "{}"),
        response(r#"{"id":7,"read":true}"#),
        response(r#"{"documents":[{"id":7,"approval":"pending","content_deleted":true}]}"#),
        response(r#"{"documents":[{"id":7,"approval":"pending"}]}"#),
        response(r#"{"documents":[{"id":7,"approval":"pending","updated_at":"2026-12-01T10:00:00Z","content_deleted":true},
            {"id":8,"approval":"rejected","approval_at":"2026-11-30T10:00:00Z","updated_at":"2026-12-01T10:00:00Z","content_deleted":true},
            {"id":9,"approval":"pending","approval_at":"soon","updated_at":"2026-12-01T10:00:00Z","content_deleted":false},
            {"id":10,"approval":null,"updated_at":"2026-12-01T10:00:00Z","content_deleted":true},
            {"id":11,"approval":null,"updated_at":"2026-12-01T10:00:00Z","content_deleted":false}],"hasMore":false,"nextCursor":"a"}"#),
    ]).await;
    let provider = test_provider(&url);
    let mut lost = Vec::new();
    for _ in 0..4 {
        lost.push(provider.lacks_document("7").await);
    }
    assert_eq!(lost, [true, true, false, false]);
    for deleted in [true, false] {
        assert_eq!(provider.invoice_decision("7", None).await.unwrap().unwrap().content_deleted, deleted);
    }
    // Nobody can decide about a row without its document, so only a decision made before tells something.
    let page = provider.inbox(COMPANY, None).await.unwrap();
    assert_eq!(page.items.iter().map(|item| item.approval).collect::<Vec<_>>(),
        [None, Some(Some(Approval::Rejected)), Some(Some(Approval::Pending)), None, Some(None)]);
    assert_eq!(page.items.iter().map(|item| item.approval_at).collect::<Vec<_>>(),
        [None, Some("2026-11-30T10:00:00Z".parse().unwrap()), None, None, None]);
    let requests = calls.await.unwrap();
    assert!(requests[0].starts_with("GET /api/v1/inbox/7?silentDownload=true "));
}

#[tokio::test]
async fn the_present_decision_comes_from_the_list_and_a_missing_one_is_not_none() {
    let (url, calls) = mock(vec![
        response(r#"{"count":2,"unread":1,"documents":[{"id":70,"approval":"approved","approval_at":"2026-12-01T10:00:00Z"},
            {"id":7,"invoice_ref":"FA/7 1","read":false,"approval":"pending","approval_at":null,"content_deleted":false,
             "updated_at":"2026-12-28T15:33:04.608Z","warnings":[]}]}"#),
        response(r#"{"documents":[{"id":7,"approval":"rejected","approval_at":"2026-12-02T10:00:00Z"}]}"#),
        response(r#"{"documents":[{"id":7,"approval":null}]}"#),
        response(r#"{"documents":[{"id":7,"read":false}]}"#),
        response(r#"{"documents":[{"id":70,"approval":"pending"}]}"#),
        response(r#"{"id":7,"approval":"pending"}"#),
    ]).await;
    let provider = test_provider(&url);
    let mut told = Vec::new();
    for search in [Some("FA/7 1"), Some("0245:2020123456"), None, None, None] {
        told.push(provider.invoice_decision("7", search).await.unwrap().map(|listed| (listed.approval, listed.approval_at)));
    }
    assert_eq!(told, [
        Some((Some(Approval::Pending), None)),
        Some((Some(Approval::Rejected), Some("2026-12-02T10:00:00Z".parse().unwrap()))),
        Some((None, None)),
        None,
        None,
    ]);
    assert!(provider.invoice_decision("7", None).await.is_err());
    let requests = calls.await.unwrap();
    assert!(requests[0].starts_with("GET /api/v1/inbox?q=FA%2F7+1&includePending=true&limit=500 "));
    assert!(requests[2].starts_with("GET /api/v1/inbox?includePending=true&limit=500 "));
}
