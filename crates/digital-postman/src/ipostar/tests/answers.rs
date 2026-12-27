use super::{Reply, json as response, mock, test_provider};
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
        .answer_invoice("1235", Some(Approval::Approved), &rejection)
        .await
        .unwrap();
    assert_eq!(rejected.receipt.id.unwrap().get(), 88);
    assert_eq!(rejected.receipt.delivery, AnswerDelivery::Sent);
    rejection.reason = Some("Nesprávna objednávka".into());
    assert!(
        provider
            .answer_invoice("1236", None, &rejection)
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
        )
        .await
        .unwrap();
    assert_eq!(paid.receipt.delivery, AnswerDelivery::Sandbox);
    let requests = calls.await.unwrap();
    for (request, (path, body)) in requests.iter().zip([
        ("1234/approve", json!({"notify_supplier":true})),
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
            .answer_invoice("1", approval, &answer(AnswerStatus::Accepted))
            .await
            .unwrap();
        assert!(outcome.decision.is_none());
        assert_eq!(outcome.receipt.delivery, expected);
    }
    calls.await.unwrap();
}

#[tokio::test]
async fn silent_decision_and_complete_history_only() {
    assert!(!Kind::SapiSk.capabilities().invoice_answers);
    assert!(Kind::Ipostar.capabilities().invoice_answers);
    // History fixture is an assumption, not a published example.
    let (url, calls) = mock(vec![
        response(r#"{"id":7,"approval":"pending"}"#),
        response(r#"{"responses":[{"id":88,"response_code":"RE","reason_code":"REF","status":"SENT","created_at":"2026-11-30T09:15:00Z"}]}"#),
        response(r#"{"responses":[],"hasMore":true}"#),
        response(r#"{"responses":[{"id":88,"status":"SENT"}]}"#),
        response(r#"{"id":8,"approval":"pending"}"#),
    ]).await;
    let provider = test_provider(&url);
    assert_eq!(
        provider.invoice_decision("7").await.unwrap().approval,
        Some(Approval::Pending)
    );
    let rows = provider.invoice_answers("7").await.unwrap();
    assert_eq!(rows.items[0].answer.reason_code, Some(AnswerReason::Reference));
    assert!(provider.invoice_answers("7").await.unwrap().incomplete);
    assert!(provider.invoice_answers("7").await.unwrap().incomplete);
    assert!(provider.invoice_decision("7").await.is_err());
    let requests = calls.await.unwrap();
    assert!(requests[0].starts_with("GET /api/v1/inbox/7?silentDownload=true "));
    assert!(requests[1].starts_with("GET /api/v1/inbox/7/responses "));
}

#[tokio::test]
async fn partial_history_keeps_known_rows_and_logs_only_shape() {
    let (url, calls) = mock(vec![response(r#"{"responses":[{"id":88,"response_code":"AP","status":"SENT","created_at":"2026-11-30T09:15:00Z"},{"unknown":"private text","nested":{"amount":123456}}]}"#)]).await;
    let history = test_provider(&url).invoice_answers("7").await.unwrap();
    assert!(history.incomplete);
    assert_eq!(history.items.len(), 1);
    assert!(history.fields.contains("unknown: string"));
    assert!(history.fields.contains("amount: number"));
    assert!(!history.fields.iter().any(|field| field.contains("private") || field.contains("123456")));
    calls.await.unwrap();
}
