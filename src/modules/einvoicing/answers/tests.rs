use super::{history::Journal, *};
use crate::auth::{jwt::Claims, rbac};
use crate::modules::einvoicing::{
    grpc::EinvoicingService,
    service, storage,
    tests::database::{CHANNEL, build_preset},
};
use crate::modules::xml::tests::database::{PROFILE, setup};
use api::einvoicing_server::Einvoicing;
use digital_postman::{
    Approval, IPOSTAR_TRANSPORT,
    answers::{Answer, AnswerReason, AnswerStatus::*, Decision, ListedAnswer},
};
use jiff::civil::date;
use reqwest::StatusCode;
use serde_json::json;
use sqlx::PgPool;
use tonic::Request;

fn draft(status: digital_postman::answers::AnswerStatus) -> Answer {
    Answer {
        status,
        reason_code: None,
        reason: None,
    }
}

#[test]
fn every_first_and_next_answer() {
    let empty = Journal::default();
    for first in rules::ALL {
        assert!(empty.allows(first));
    }
    for (previous, expected) in [
        (
            Received,
            vec![
                InProcess,
                Disputed,
                ConditionallyAccepted,
                Rejected,
                Accepted,
                Paid,
            ],
        ),
        (
            InProcess,
            vec![Disputed, ConditionallyAccepted, Rejected, Accepted, Paid],
        ),
        (
            Disputed,
            vec![Disputed, ConditionallyAccepted, Rejected, Accepted, Paid],
        ),
        (ConditionallyAccepted, vec![Rejected, Accepted, Paid]),
        (Rejected, vec![]),
        (Accepted, vec![Paid]),
        (Paid, vec![]),
    ] {
        let allowed: Vec<_> = rules::ALL
            .into_iter()
            .filter(|next| rules::may_follow(&draft(previous), *next))
            .collect();
        assert_eq!(allowed, expected);
    }
    let partial = Answer {
        status: Paid,
        reason_code: Some(AnswerReason::PartialPayment),
        reason: Some("First instalment paid.".into()),
    };
    assert!(rules::may_follow(&partial, Paid));
    assert!(!rules::may_follow(&partial, Accepted));
}

#[test]
fn reasons_and_partial_payment_are_validated_at_the_boundary() {
    for status in rules::ALL {
        let required = matches!(status, Rejected | Disputed | ConditionallyAccepted);
        let mut answer = draft(status);
        assert_eq!(rules::valid(&answer), !required);
        answer.reason = Some("Please check the price.".into());
        assert!(rules::valid(&answer));
        answer.reason_code = Some(AnswerReason::Price);
        answer.reason = None;
        assert!(rules::valid(&answer));
        answer.reason_code = Some(AnswerReason::PartialPayment);
        assert!(!rules::valid(&answer));
        answer.reason = Some("   ".into());
        assert!(!rules::valid(&answer));
        answer.reason = Some("First instalment paid.".into());
        assert_eq!(rules::valid(&answer), status == Paid);
    }
    let note = api::InvoiceAnswer {
        status: api::AnswerStatus::InProcess.into(),
        reason: "Checking delivery.".into(),
        ..Default::default()
    };
    assert_eq!(wire::read(&note).unwrap().reason_code, Some(AnswerReason::Other));
    for status in [api::AnswerStatus::Disputed, api::AnswerStatus::Rejected, api::AnswerStatus::ConditionallyAccepted] {
        let text = api::InvoiceAnswer { status: status.into(), ..note.clone() };
        assert_eq!(wire::read(&text).unwrap().reason_code, Some(AnswerReason::Other));
        assert!(wire::read(&api::InvoiceAnswer { reason: "   ".into(), ..text }).is_err());
    }
    for code in [0, 99] {
        assert!(
            wire::read(&api::InvoiceAnswer {
                status: code,
                ..Default::default()
            })
            .is_err()
        );
        assert!(
            wire::read(&api::InvoiceAnswer {
                status: api::AnswerStatus::Paid.into(),
                reason_code: Some(code),
                ..Default::default()
            })
            .is_err()
        );
    }
}

#[test]
fn first_answer_uses_the_postmans_receipt_and_never_the_download_time() {
    use crate::modules::einvoicing::received::receipt_time;
    let journal = Journal::default();
    for metadata in [
        json!({"receivedAt": "2026-11-27T18:00:00Z"}),
        json!({"evidence":{"transmission":{"received_at":"2026-11-27T18:00:00Z"}}}),
    ] {
        let receipt = receipt_time(&metadata);
        assert_eq!(journal.summary(receipt).unwrap().answer_by, "2026-12-02");
        let view = journal.view(receipt, None, State::Current, true).unwrap();
        assert_eq!(view.summary.unwrap().answer_by, "2026-12-02");
    }
    let missing = receipt_time(&json!({"evidence":{"receipt":{"sent_at":"2026-12-10T10:00:00Z"}}}));
    assert!(journal.summary(missing).unwrap().answer_by.is_empty());
}

#[test]
fn first_answer_skips_weekends() {
    for (received, expected) in [
        ("2026-12-24T11:00:00Z", date(2026, 12, 29)),
        ("2026-12-24T23:30:00Z", date(2026, 12, 30)),
        ("2026-12-26T11:00:00Z", date(2026, 12, 30)),
        ("2026-12-30T11:00:00Z", date(2027, 1, 4)),
    ] {
        assert_eq!(
            rules::answer_by(received.parse().unwrap()).unwrap(),
            expected
        );
    }
}

#[test]
fn unknown_blocks_and_queued_reserves_a_step() {
    let mut journal = Journal::default();
    let attempt = journal.reserve(Uuid::new_v4(), draft(Accepted));
    assert!(!journal.allows(Accepted));
    assert!(!journal.allows(Paid));
    assert_eq!(journal.unresolved(), Some(attempt));
    assert!(journal.finish(attempt, Outcome { decision: None, receipt: Receipt::new(AnswerDelivery::Queued) }));
    assert!(journal.allows(Paid));
    assert!(!journal.allows(Accepted));
    assert!(journal.unresolved().is_none());
}

#[test]
fn a_person_records_what_became_of_a_waiting_answer() {
    let queued = || {
        let mut journal = Journal::default();
        let attempt = journal.reserve(Uuid::new_v4(), Answer { reason_code: Some(AnswerReason::Price), ..draft(Rejected) });
        assert!(journal.finish(attempt, Outcome { decision: None, receipt: Receipt::new(AnswerDelivery::Queued) }));
        journal
    };
    let view = |journal: &Journal| journal.view(None, Some(Uuid::new_v4()), State::LimitedHistory, true).unwrap();
    let mut journal = queued();
    assert!(view(&journal).can_resolve && view(&journal).allowed.is_empty());
    journal.resolve(history::Resolution { finding: history::Finding::NotSent, ..manual_sent() }).unwrap();
    assert_eq!(view(&journal).allowed.len(), rules::ALL.len());
    assert!(!view(&journal).can_resolve && !journal.rejected());
    let mut journal = queued();
    journal.resolve(manual_sent()).unwrap();
    assert!(view(&journal).allowed.is_empty() && journal.rejected());
}

#[test]
fn queued_rejection_warns_before_allow_without_claiming_dispatch() {
    let mut journal = Journal::default();
    let answer = Answer { reason_code: Some(AnswerReason::Price), ..draft(Rejected) };
    let attempt = journal.reserve(Uuid::new_v4(), answer.clone());
    assert!(!journal.rejected());
    assert!(journal.finish(attempt, Outcome {
        decision: None,
        receipt: Receipt { id: std::num::NonZeroU64::new(42), ..Receipt::new(AnswerDelivery::Queued) },
    }));
    assert!(journal.rejected());
    assert!(!journal.entries[0].communicated());
    let summary = journal.summary(Some(Timestamp::now())).unwrap();
    assert_eq!(summary.latest.unwrap().delivery(), api::AnswerDelivery::Queued);
    assert!(!summary.answer_by.is_empty());

    for (delivery, rejected) in [(AnswerDelivery::Failed, false), (AnswerDelivery::Sent, true)] {
        let mut other = Journal::default();
        let attempt = other.reserve(Uuid::new_v4(), answer.clone());
        assert!(other.finish(attempt, Outcome { decision: None, receipt: Receipt::new(delivery) }));
        assert_eq!(other.rejected(), rejected);
    }
}

#[test]
fn without_an_approval_the_newest_undeliverable_answer_is_the_decision() {
    let person = Uuid::new_v4();
    let answered = |journal: &mut Journal, answer: Answer, delivery| {
        let attempt = journal.reserve(person, answer);
        assert!(journal.finish(attempt, Outcome { decision: None, receipt: Receipt::new(delivery) }));
    };
    let rejection = || Answer { reason_code: Some(AnswerReason::Price), ..draft(Rejected) };
    for delivery in [AnswerDelivery::NotSupported, AnswerDelivery::NotPeppol] {
        let mut journal = Journal::default();
        answered(&mut journal, rejection(), delivery);
        // Who and when stay with it.
        assert_eq!(journal.entries[0].actor, Some(person));
        assert!(journal.rejected());
        // The supplier knows nothing, so the person can still change it.
        assert!(journal.allows(Accepted));
        answered(&mut journal, draft(Accepted), delivery);
        assert!(!journal.rejected());
        answered(&mut journal, rejection(), delivery);
        assert!(journal.rejected());
        // The postman's own approval is the decision where there is one.
        journal.decision.approval = Some(Approval::Pending);
        assert!(!journal.rejected());
    }
    let mut failed = Journal::default();
    answered(&mut failed, rejection(), AnswerDelivery::Failed);
    assert!(!failed.rejected());
}

#[test]
fn saved_rejection_is_distinct_from_an_unsupported_supplier() {
    let mut journal = Journal::default();
    let attempt = journal.reserve(
        Uuid::new_v4(),
        Answer {
            reason_code: Some(AnswerReason::Price),
            ..draft(Rejected)
        },
    );
    assert!(journal.finish(
        attempt,
        Outcome {
            decision: Some(Decision {
                approval: Some(Approval::Rejected),
                ..Default::default()
            }),
            receipt: Receipt::new(AnswerDelivery::NotSupported),
        }
    ));
    assert!(journal.rejected());
    assert!(journal.allows(Accepted));
    let view = journal
        .view(Some(Timestamp::now()), Some(Uuid::new_v4()), State::Current, true)
        .unwrap();
    assert_eq!(
        view.history[0].delivery(),
        api::AnswerDelivery::NotSupported
    );
    assert_eq!(
        view.decision.unwrap().approval(),
        api::ProviderApproval::Rejected
    );
    assert!(!view.summary.unwrap().answer_by.is_empty());
}

#[test]
fn sandbox_cannot_report_a_live_dispatch() {
    let mut journal = Journal {
        sandbox: Some(true),
        ..Default::default()
    };
    let attempt = journal.reserve(Uuid::new_v4(), draft(Accepted));
    journal.finish(
        attempt,
        Outcome {
            decision: None,
            receipt: Receipt::new(AnswerDelivery::Sent),
        },
    );
    assert_eq!(journal.entries[0].receipt.delivery, AnswerDelivery::Sandbox);
    assert!(journal.allows(Paid));
    assert!(!journal.allows(Rejected));
    assert_eq!(
        journal.summary(Some(Timestamp::now())).unwrap().environment(),
        api::ProviderEnvironment::Sandbox
    );
}

async fn fixture(pool: &PgPool) -> (DatabaseContext, Uuid, api::GetReceivedDocumentRequest) {
    let (db, writer) = setup(pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    service::put_channel(
        &db,
        api::Channel {
            name: CHANNEL.into(),
            profile_name: PROFILE.into(),
            format: "Peppol BIS Billing 3.0 (SK eFaktúra 2027)".into(),
            mapping: "Peppol invoice".into(),
            protocol: api::Protocol::Ipostar.into(),
            participant_id: "0245:2020654321".into(),
            credentials: [("api_key".into(), "ipk_answer_fixture".into())].into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut c = db.acquire().await.unwrap();
    let schema = service::require_enabled(&mut c, PROFILE).await.unwrap();
    let channel = storage::load_channel(&mut c, schema, CHANNEL)
        .await
        .unwrap();
    storage::keep_received(
        &mut c,
        storage::NewReceived {
            schema_id: schema,
            channel_id: channel.id,
            actor: writer.actor,
            receiver: &channel.participant_id,
            provider_document_id: "73",
            metadata: &json!({}),
            xml: "<Invoice/>",
        },
    )
    .await
    .unwrap();
    let id = sqlx::query_scalar("UPDATE e_inbox SET settled_at = CURRENT_TIMESTAMP WHERE schema_id = $1 AND channel_id = $2 RETURNING id")
        .bind(schema).bind(channel.id).fetch_one(&mut *c).await.unwrap();
    drop(c);
    (
        db,
        writer.actor,
        api::GetReceivedDocumentRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            id,
        },
    )
}

/// The list as the sandbox sends it. The detail of the invoice leaves its
/// approval out, so nothing here ever asks for it.
fn listed(approval: serde_json::Value) -> serde_json::Value {
    json!({"count":2,"documents":[
        {"id":74,"approval":"approved","approval_at":"2026-12-01T10:00:00Z"},
        {"id":73,"sender_id":"0245:2020123456","invoice_ref":"INV-7","read":false,"approval":approval,"approval_at":null,
            "content_deleted":false,"updated_at":"2026-12-01T10:00:00Z","warnings":[]}
    ]})
}

fn reply(path: &str, body: Option<&str>) -> (StatusCode, String) {
    let response = match path {
        "/api/v1/account" => json!({"dic":"2020654321","sandbox":false}),
        "/api/v1/inbox/73/responses" => json!({"responses":[]}),
        "/api/v1/inbox" => listed("pending".into()),
        "/api/v1/inbox/73/approve" => {
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(body.unwrap()).unwrap(),
                json!({"notify_supplier":true})
            );
            json!({"id":73,"approval":"approved","response":{"status":"SENT","id":88}})
        }
        _ => panic!("unexpected route {path}"),
    };
    (StatusCode::OK, response.to_string())
}

/// A message of ours to the supplier that ended like this.
async fn sent(db: &DatabaseContext, input: &api::GetReceivedDocumentRequest, actor: Uuid, answer: Answer, receipt: Receipt) {
    let mut invoice = Invoice::load(db, input).await.unwrap();
    let mut next = invoice.journal.clone();
    let attempt = next.reserve(actor, answer);
    invoice.replace(db, PROFILE, next).await.unwrap();
    invoice.finish(db, attempt, Outcome { decision: None, receipt }).await.unwrap();
}

fn delivered(id: u64) -> Receipt {
    Receipt { id: std::num::NonZeroU64::new(id), ..Receipt::new(AnswerDelivery::Sent) }
}

fn accepted() -> Option<api::InvoiceAnswer> {
    Some(api::InvoiceAnswer { status: api::AnswerStatus::Accepted.into(), ..Default::default() })
}

/// A person decides, perhaps with a message, and the background tells it once.
async fn decided(
    db: &DatabaseContext, input: &api::GetReceivedDocumentRequest, actor: Uuid, decision: api::ProviderApproval, message: Option<api::InvoiceAnswer>,
) {
    use crate::modules::einvoicing::checklist;
    let request = api::DecideReceivedInvoiceRequest {
        checklist: Some(api::ChecklistRequest { document: Some(input.clone()), ..Default::default() }),
        decision: decision.into(),
        with_open_items: true,
        tell_supplier: message,
        ..Default::default()
    };
    checklist::decide(db, actor, &request).await.unwrap();
    checklist::telling::round(db).await.unwrap();
}

#[sqlx::test(migrations = false)]
async fn previous_postman_keeps_its_own_answers(pool: PgPool) {
    let (db, actor, input) = fixture(&pool).await;
    sqlx::query("UPDATE einvoicing_channels SET disabled = TRUE WHERE name = $1")
        .bind(CHANNEL)
        .execute(&pool)
        .await
        .unwrap();
    service::put_channel(
        &db,
        api::Channel {
            profile_name: PROFILE.into(),
            name: "Current".into(),
            protocol: api::Protocol::Ipostar.into(),
            format: "Peppol BIS Billing 3.0 (SK eFaktúra 2027)".into(),
            mapping: "Peppol invoice".into(),
            participant_id: "0245:1234567890".into(),
            credentials: [("api_key".into(), "ipk_other_fixture".into())].into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    IPOSTAR_TRANSPORT
        .scope(reply, async {
            let other = api::GetReceivedDocumentRequest {
                channel: "Current".into(),
                ..input.clone()
            };
            assert!(open(&db, &other, true).await.is_err());
            decided(&db, &input, actor, api::ProviderApproval::Approved, accepted()).await;
            let result = open(&db, &input, true).await.unwrap();
            assert_eq!(told(&result), [("88".to_string(), api::AnswerDelivery::Sent, false)]);
            assert_eq!(result.allowed, vec![api::AnswerStatus::Paid as i32]);
        })
        .await;
    let saved = IPOSTAR_TRANSPORT
        .scope(
            |_, _| (StatusCode::FORBIDDEN, "{}".into()),
            open(&db, &input, true),
        )
        .await
        .unwrap();
    assert_eq!(saved.state(), State::Forbidden);
    assert!(saved.allowed.is_empty());
    assert_eq!(told(&saved), [("88".to_string(), api::AnswerDelivery::Sent, false)]);
}

#[sqlx::test(migrations = false)]
async fn lost_result_is_durable_and_an_empty_history_does_not_unlock_it(pool: PgPool) {
    let (db, actor, input) = fixture(&pool).await;
    fn lost(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path.ends_with("/approve") { (StatusCode::BAD_GATEWAY, "".into()) } else { reply(path, body) }
    }
    let approve = || decided(&db, &input, actor, api::ProviderApproval::Approved, accepted());
    IPOSTAR_TRANSPORT.scope(lost, approve()).await;
    let uncertain = IPOSTAR_TRANSPORT.scope(reply, open(&db, &input, true)).await.unwrap();
    assert_eq!(told(&uncertain), [(String::new(), api::AnswerDelivery::Unknown, false)]);
    assert!(uncertain.allowed.is_empty());
    // One more click tells the decision, but never the message again.
    IPOSTAR_TRANSPORT.scope(deciding::<false>, approve()).await;
    let reconciled = IPOSTAR_TRANSPORT.scope(|path,body| {
        assert!(body.is_none());
        if path.ends_with("/responses") {
            return (StatusCode::OK, json!({"responses":[row(88, "AP", "SENT", Timestamp::now())]}).to_string());
        }
        reply(path, body)
    }, open(&db, &input, true)).await.unwrap();
    // The same answer at the same time may still be another one. A person decides.
    assert_eq!(reconciled.history_read(), HistoryRead::Complete);
    assert_eq!(told(&reconciled), [
        (String::new(), api::AnswerDelivery::Unknown, false), ("88".to_string(), api::AnswerDelivery::Sent, true),
    ]);
    assert!(reconciled.allowed.is_empty() && reconciled.can_resolve);
}

/// A row of the history with every field the sandbox sent.
fn row(id: u64, status_code: &str, status: &str, created_at: Timestamp) -> serde_json::Value {
    json!({"id":id,"inbound_id":73,"status_code":status_code,"reason_code":null,"reason":null,"status":status,"error":null,
        "attempts":1,"created_at":created_at,"sent_at":null,"sbdh_instance_id":"b1"})
}

/// The messages, without the decisions that stand beside them.
fn told(view: &api::InvoiceAnswers) -> Vec<(String, api::AnswerDelivery, bool)> {
    let messages = view.history.iter().filter(|entry| !entry.decision_only);
    messages.map(|entry| (entry.provider_id.clone(), entry.delivery(), entry.from_postman)).collect()
}

#[sqlx::test(migrations = false)]
async fn answers_from_the_website_stand_beside_ours(pool: PgPool) {
    fn website(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path.ends_with("/responses") {
            let at = |text: &str| text.parse().unwrap();
            return (StatusCode::OK, json!({"responses":[
                row(41, "AB", "SENT", at("2026-12-01T10:00:00Z")), row(88, "AP", "SENT", Timestamp::now()),
                row(90, "PD", "SENT", at("2099-01-01T10:00:00Z"))
            ]}).to_string());
        }
        reply(path, body)
    }
    let (db, actor, input) = fixture(&pool).await;
    sent(&db, &input, actor, draft(Accepted), delivered(88)).await;
    let expected = [("41", true), ("88", false), ("90", true)].map(|(id, listed)| (id.to_string(), api::AnswerDelivery::Sent, listed));
    let mut revision = String::new();
    for _ in 0..2 {
        let view = IPOSTAR_TRANSPORT.scope(website, open(&db, &input, true)).await.unwrap();
        assert_eq!((view.state(), view.history_read()), (State::Current, HistoryRead::Complete));
        assert_eq!(told(&view), expected);
        assert_eq!(view.summary.as_ref().unwrap().latest.as_ref().unwrap().provider_id, "90");
        // Paid in full on the website, so nothing is left to answer here.
        assert!(view.allowed.is_empty() && !view.can_resolve);
        assert!(revision.is_empty() || revision == view.revision);
        revision = view.revision;
    }
}

#[test]
fn the_list_ends_an_answer_that_waited_at_the_postman() {
    let mut journal = Journal::default();
    let attempt = journal.reserve(Uuid::new_v4(), draft(Accepted));
    let id = std::num::NonZeroU64::new(42).unwrap();
    assert!(journal.finish(attempt, Outcome {
        decision: None, receipt: Receipt { id: Some(id), ..Receipt::new(AnswerDelivery::Queued) },
    }));
    let listed = |id, status, delivery| ListedAnswer { id, answer: draft(status), delivery, created_at: Timestamp::now() };
    let other = std::num::NonZeroU64::new(43).unwrap();
    journal.include(vec![listed(id, Accepted, AnswerDelivery::Failed), listed(other, Received, AnswerDelivery::Queued)]);
    assert_eq!(journal.entries.len(), 2);
    assert_eq!(journal.entries[0].receipt.delivery, AnswerDelivery::Failed);
    // Only our own answer can be closed by hand.
    assert!(journal.resolvable().is_none() && journal.allows(Accepted));
    journal.include(vec![listed(id, Accepted, AnswerDelivery::Sent), listed(other, Received, AnswerDelivery::Sent)]);
    assert_eq!(journal.entries.iter().map(|entry| entry.receipt.delivery).collect::<Vec<_>>(),
        [AnswerDelivery::Failed, AnswerDelivery::Sent]);
}

fn request<T>(actor: Uuid, data: T) -> Request<T> {
    let mut request = Request::new(data);
    request.extensions_mut().insert(Claims {
        sub: actor,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    request
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn inbox_read_alone_cannot_answer(pool: PgPool) {
    let (db, actor, input) = fixture(&pool).await;
    sqlx::query("INSERT INTO roles (name, kind, built_in) VALUES ('answerreader', 'data', FALSE)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE users SET role = 'answerreader' WHERE id = $1")
        .bind(actor)
        .execute(&pool)
        .await
        .unwrap();
    let object =
        rbac::resolve_table_object(&pool, PROFILE, crate::modules::einvoicing::RECEIVED_TABLE)
            .await
            .unwrap()
            .unwrap();
    sqlx::query(
        "INSERT INTO role_permissions (role, object, action) VALUES ('answerreader', $1, $2)",
    )
    .bind(object)
    .bind(rbac::action::READ)
    .execute(&pool)
    .await
    .unwrap();
    if rbac::init_rbac(&pool).await.is_err() {
        rbac::reload(&pool).await.unwrap();
    }
    let service = EinvoicingService {
        db_pool: db,
        indexer_tx: tokio::sync::mpsc::channel(1).0,
    };
    IPOSTAR_TRANSPORT
        .scope(reply, async {
            let view = service
                .get_invoice_answers(request(actor, input.clone()))
                .await
                .unwrap()
                .into_inner();
            assert!(view.allowed.is_empty());
            assert!(!view.can_decide);
            let decide = api::DecideReceivedInvoiceRequest {
                checklist: Some(api::ChecklistRequest {
                    document: Some(input),
                    ..Default::default()
                }),
                decision: api::ProviderApproval::Approved.into(),
                with_open_items: true,
                ..Default::default()
            };
            let error = service
                .decide_received_invoice(request(actor, decide))
                .await
                .unwrap_err();
            assert_eq!(error.code(), Code::PermissionDenied);
        })
        .await;
}

#[sqlx::test(migrations = false)]
async fn only_one_confirmation_can_reserve_the_same_revision(pool: PgPool) {
    let (db, actor, input) = fixture(&pool).await;
    IPOSTAR_TRANSPORT
        .scope(reply, open(&db, &input, true))
        .await
        .unwrap();
    let mut first = Invoice::load(&db, &input).await.unwrap();
    let mut second = Invoice::load(&db, &input).await.unwrap();
    let mut left = first.journal.clone();
    let mut right = second.journal.clone();
    left.reserve(actor, draft(Accepted));
    right.reserve(actor, draft(Received));
    first.replace(&db, PROFILE, left).await.unwrap();
    assert_eq!(
        second
            .replace(&db, PROFILE, right)
            .await
            .unwrap_err()
            .code(),
        Code::Aborted
    );
    let held = Invoice::load(&db, &input).await.unwrap();
    assert_eq!(held.journal.entries.len(), 1);
    assert!(!held.journal.allows(Received));
}

#[sqlx::test(migrations = false)]
async fn a_new_decision_does_not_consume_or_reverse_supplier_answers(pool: PgPool) {
    fn rejected(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path == "/api/v1/inbox" { (StatusCode::OK, listed("rejected".into()).to_string()) } else { reply(path, body) }
    }
    let (db, actor, input) = fixture(&pool).await;
    IPOSTAR_TRANSPORT.scope(reply, decided(&db, &input, actor, api::ProviderApproval::Approved, accepted())).await;
    IPOSTAR_TRANSPORT.scope(deciding::<false>, decided(&db, &input, actor, api::ProviderApproval::Rejected, None)).await;
    let result = IPOSTAR_TRANSPORT.scope(rejected, open(&db, &input, true)).await.unwrap();
    assert_eq!(told(&result), [("88".to_string(), api::AnswerDelivery::Sent, false)]);
    assert_eq!(result.allowed, [api::AnswerStatus::Paid as i32]);
    let decision = result.decision.unwrap();
    assert_eq!((decision.approval(), decision.decided_by.as_str()), (api::ProviderApproval::Rejected, "xml-test"));
    assert!(Invoice::load(&db, &input).await.unwrap().journal.rejected());
}

#[sqlx::test(migrations = false)]
async fn notified_rejection_maps_text_to_other_and_keeps_unsent_separate(pool: PgPool) {
    fn rejecting(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path.ends_with("/reject") {
            assert_eq!(serde_json::from_str::<serde_json::Value>(body.unwrap()).unwrap(),
                json!({"notify_supplier":true,"note":"Wrong quantity","reason_code":"OTH"}));
            return (StatusCode::OK, r#"{"id":73,"approval":"rejected","approvalNote":"Wrong quantity","response":{"status":"NOT_SENT","error":"not_peppol"}}"#.into());
        }
        reply(path, body)
    }
    let (db, actor, input) = fixture(&pool).await;
    let message = api::InvoiceAnswer {
        status: api::AnswerStatus::Rejected.into(), reason: "Wrong quantity".into(), reason_code: None,
    };
    let result = IPOSTAR_TRANSPORT.scope(rejecting, async {
        decided(&db, &input, actor, api::ProviderApproval::Rejected, Some(message)).await;
        open(&db, &input, true).await.unwrap()
    }).await;
    assert_eq!(told(&result), [(String::new(), api::AnswerDelivery::NotPeppol, false)]);
    assert_eq!(result.decision.unwrap().approval(), api::ProviderApproval::Rejected);
}

#[sqlx::test(migrations = false)]
async fn unreadable_history_allows_answers_and_audited_resolution(pool: PgPool) {
    fn unfamiliar(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path.ends_with("/responses") {
            return (StatusCode::OK, r#"{"different":[{"status":"new"}]}"#.into());
        }
        reply(path, body)
    }
    let (db, actor, input) = fixture(&pool).await;
    IPOSTAR_TRANSPORT.scope(unfamiliar, async {
        let mut view = open(&db, &input, true).await.unwrap();
        assert_eq!(view.history_read(), HistoryRead::Incomplete);
        assert_eq!(view.state(), State::LimitedHistory);
        for finding in [api::InvoiceAnswerFinding::NotSent, api::InvoiceAnswerFinding::Sent] {
            assert!(view.allowed.contains(&(api::AnswerStatus::Accepted as i32)));
            sent(&db, &input, actor, draft(Accepted), Receipt::new(AnswerDelivery::Unknown)).await;
            let lost = open(&db, &input, true).await.unwrap();
            assert!(lost.allowed.is_empty() && lost.can_resolve);
            let request = api::ResolveInvoiceAnswerRequest {
                document: Some(input.clone()), revision: lost.revision, finding: finding.into(),
            };
            view = resolve(&db, &request, actor).await.unwrap();
            let saved = view.history.last().unwrap().resolution.as_ref().unwrap();
            assert_eq!(saved.finding(), finding);
            assert_eq!(saved.recorded_by, "xml-test");
            assert!(saved.recorded_at.parse::<Timestamp>().is_ok());
            assert!(!view.can_resolve);
            assert_eq!(resolve(&db, &request, actor).await.unwrap().state(), State::Changed);
        }
        assert_eq!(view.allowed, [api::AnswerStatus::Paid as i32]);
        let again = open(&db, &input, true).await.unwrap();
        assert_eq!(again.history_read(), HistoryRead::Incomplete);
        assert_eq!(again.history, view.history);
    }).await;
}

async fn installed_versions(pool: &PgPool) {
    let events: Vec<i64> = sqlx::query_scalar(
        "SELECT version FROM public._sqlx_migrations_einvoicing
         WHERE success AND version IN (20261227195812, 20261227202751, 20261227223139) ORDER BY installed_on, version",
    ).fetch_all(pool).await.unwrap();
    assert_eq!(events, [20261227195812, 20261227202751, 20261227223139]);
    let ready: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM public._sqlx_migrations_xml WHERE success AND version = 20261227202743)
            AND to_regclass('xml_imports_table_record_idx') IS NOT NULL
            AND to_regclass('einvoicing_invoice_answers') IS NOT NULL
            AND to_regclass('einvoicing_received_import_idx') IS NOT NULL
            AND to_regclass('einvoicing_deliveries_reported_balance_idx') IS NOT NULL
            AND to_regclass('einvoicing_outgoing_id_idx') IS NOT NULL",
    ).fetch_one(pool).await.unwrap();
    assert!(ready);
}

#[sqlx::test(migrations = false)]
async fn fresh_start_installs_the_answer_journal_and_indexes(pool: PgPool) {
    crate::db::migrate(&pool).await.unwrap();
    installed_versions(&pool).await;
}

#[sqlx::test(migrations = false)]
async fn startup_adds_the_answer_journal_and_indexes_to_existing_modules(pool: PgPool) {
    crate::db::MIGRATOR.run(&pool).await.unwrap();
    for (name, mut migrator) in crate::capabilities::registry().migrations() {
        let version = match name {
            "xml" => 20261017213457,
            "einvoicing" => 20261017213456,
            _ => continue,
        };
        migrator.dangerous_set_table_name(format!("public._sqlx_migrations_{name}"));
        migrator.run_to(version, &pool).await.unwrap();
    }
    sqlx::query("INSERT INTO einvoicing_formats (name, root_element) VALUES ('Existing format', 'Invoice')")
        .execute(&pool).await.unwrap();
    crate::db::migrate(&pool).await.unwrap();
    crate::db::migrate(&pool).await.unwrap();
    installed_versions(&pool).await;
    let retained: String = sqlx::query_scalar("SELECT root_element FROM einvoicing_formats WHERE name = 'Existing format'")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(retained, "Invoice");
}

#[sqlx::test(migrations = false)]
async fn portal_history_and_approval_fail_independently(pool: PgPool) {
    let (db, actor, input) = fixture(&pool).await;
    sent(&db, &input, actor, draft(Accepted), delivered(88)).await;
    let history = IPOSTAR_TRANSPORT.scope(|path, body| {
        assert!(body.is_none());
        match path {
            "/api/v1/inbox/73/responses" => (StatusCode::OK, json!({"responses":[
                row(41, "AB", "SENT", "2026-12-01T10:00:00Z".parse().unwrap()), row(88, "AP", "SENT", Timestamp::now())
            ]}).to_string()),
            "/api/v1/inbox" => (StatusCode::FORBIDDEN, "{}".into()),
            _ => reply(path, body),
        }
    }, open(&db, &input, true)).await.unwrap();
    assert_eq!(history.state(), State::Forbidden);
    assert_eq!(history.history_read(), HistoryRead::Complete);
    assert!(history.allowed.is_empty());
    assert_eq!(history.history.len(), 2);
    let decision = IPOSTAR_TRANSPORT.scope(|path, body| {
        if path.ends_with("/responses") {
            return (StatusCode::FORBIDDEN, "{}".into());
        }
        reply(path, body)
    }, open(&db, &input, true)).await.unwrap();
    assert_eq!(decision.history_read(), HistoryRead::Forbidden);
    assert_eq!(decision.state(), State::LimitedHistory);
    assert_eq!(decision.history, history.history);
    assert_eq!(decision.allowed, [api::AnswerStatus::Paid as i32]);
}

fn manual_sent() -> history::Resolution {
    history::Resolution {
        actor: Uuid::new_v4(),
        name: "Anna".into(),
        recorded_at: Timestamp::now(),
        finding: history::Finding::Sent,
    }
}

#[test]
fn provider_clock_cannot_hide_an_open_attempt() {
    let mut journal = Journal::default();
    let actor = Uuid::new_v4();
    let first = journal.reserve(actor, draft(Received));
    let created = journal.entries[0].created_at;
    assert!(journal.finish(first, Outcome { decision: None, receipt: Receipt::new(AnswerDelivery::Sent) }));
    let lost = journal.reserve(actor, draft(InProcess));
    // An older saved journal may already have the attempts out of order.
    journal.entries.reverse();
    let view = journal.view(Some(created), Some(Uuid::new_v4()), State::Current, true).unwrap();
    assert!(view.can_resolve && view.allowed.is_empty());
    assert_eq!(view.summary.unwrap().latest.unwrap().delivery(), api::AnswerDelivery::Unknown);
    assert_eq!(journal.unresolved(), Some(lost));
    journal.resolve(manual_sent()).unwrap();
    assert!(journal.unresolved().is_none() && journal.allows(Accepted));
}

#[sqlx::test(migrations = false)]
async fn unverified_history_cannot_change_a_saved_answer(pool: PgPool) {
    let (db, actor, input) = fixture(&pool).await;
    sent(&db, &input, actor, draft(Accepted), delivered(88)).await;
    let sent = IPOSTAR_TRANSPORT.scope(reply, open(&db, &input, true)).await.unwrap();
    assert_eq!(sent.history[0].provider_id, "88");
    for _ in 0..2 {
        let read = IPOSTAR_TRANSPORT.scope(|path, body| {
            assert!(body.is_none());
            if path.ends_with("/responses") {
                return (StatusCode::OK, json!([
                    {"id":88,"response_code":"AB","status":"SENT","created_at":"2026-12-01T10:00:00Z"},
                    {"id":89,"response_code":"PD","status":"SENT","created_at":"2026-12-01T11:00:00Z"}
                ]).to_string());
            }
            reply(path, body)
        }, open(&db, &input, true)).await.unwrap();
        assert_eq!(read.state(), State::LimitedHistory);
        assert_eq!(read.history_read(), HistoryRead::Incomplete);
        assert_eq!(read.history, sent.history);
        assert_eq!(read.allowed, [api::AnswerStatus::Paid as i32]);
    }
    assert_eq!(Invoice::load(&db, &input).await.unwrap().journal.entries.len(), 1);
}

fn failed_history<const HTTP: u16>(path: &str, body: Option<&str>) -> (StatusCode, String) {
    if path.ends_with("/responses") {
        return (StatusCode::from_u16(HTTP).unwrap(), "{}".into());
    }
    if HTTP != 404 && HTTP != 405 {
        assert!(body.is_none(), "transient failures must not cause a POST");
    }
    reply(path, body)
}

#[sqlx::test(migrations = false)]
async fn temporary_history_failure_stops_a_message_before_post(pool: PgPool) {
    let (db, actor, input) = fixture(&pool).await;
    for (transport, expected) in [
        (failed_history::<408> as fn(&str, Option<&str>) -> (StatusCode, String), State::Offline),
        (failed_history::<503>, State::Offline),
        (failed_history::<429>, State::RateLimited),
    ] {
        let result = IPOSTAR_TRANSPORT.scope(transport, async {
            decided(&db, &input, actor, api::ProviderApproval::Approved, accepted()).await;
            open(&db, &input, true).await.unwrap()
        }).await;
        assert_eq!(result.state(), expected);
        assert_eq!(result.history_read(), HistoryRead::TemporaryFailure);
        assert!(result.allowed.is_empty() && told(&result).is_empty());
    }
    // It waited, so it goes out now, once.
    let sent = IPOSTAR_TRANSPORT.scope(reply, async {
        decided(&db, &input, actor, api::ProviderApproval::Approved, None).await;
        open(&db, &input, true).await.unwrap()
    }).await;
    assert_eq!(sent.state(), State::Current);
    assert_eq!(told(&sent), [("88".to_string(), api::AnswerDelivery::Sent, false)]);
}

#[sqlx::test(migrations = false)]
async fn missing_history_route_still_allows_a_message(pool: PgPool) {
    let (db, actor, input) = fixture(&pool).await;
    let view = IPOSTAR_TRANSPORT.scope(failed_history::<404>, open(&db, &input, true)).await.unwrap();
    assert_eq!(view.state(), State::LimitedHistory);
    assert_eq!(view.history_read(), HistoryRead::NotOffered);
    assert!(view.allowed.contains(&(api::AnswerStatus::Accepted as i32)));
    let sent = IPOSTAR_TRANSPORT.scope(failed_history::<405>, async {
        decided(&db, &input, actor, api::ProviderApproval::Approved, accepted()).await;
        open(&db, &input, true).await.unwrap()
    }).await;
    assert_eq!(sent.state(), State::LimitedHistory);
    assert_eq!(sent.history_read(), HistoryRead::NotOffered);
    assert_eq!(told(&sent), [("88".to_string(), api::AnswerDelivery::Sent, false)]);
}

#[sqlx::test(migrations = false)]
async fn the_newest_known_decision_counts_in_the_window_and_beside_allow(pool: PgPool) {
    let (db, actor, input) = fixture(&pool).await;
    IPOSTAR_TRANSPORT.scope(reply, decided(&db, &input, actor, api::ProviderApproval::Approved, accepted())).await;
    let unreachable = || IPOSTAR_TRANSPORT.scope(
        |_, _| (StatusCode::UNAUTHORIZED, "{}".into()), open(&db, &input, true),
    );
    let approval = |view: api::InvoiceAnswers| view.decision.unwrap().approval();
    assert_eq!(approval(unreachable().await.unwrap()), api::ProviderApproval::Approved);
    // Somebody rejects it on iPoštár's website and the background look brings it.
    sqlx::query("UPDATE e_inbox SET provider_approval = $2, provider_updated_at = '2026-12-05T10:00:00Z' WHERE id = $1")
        .bind(input.id).bind(i32::from(api::ProviderApproval::Rejected)).execute(&pool).await.unwrap();
    let saved = unreachable().await.unwrap();
    assert_eq!(saved.problem.as_ref().unwrap().kind(), ProblemKind::Key);
    assert_eq!(approval(saved), api::ProviderApproval::Rejected);
    assert!(Invoice::load(&db, &input).await.unwrap().journal.rejected());
    // A decision read later than that listing is not overwritten by it.
    let read = IPOSTAR_TRANSPORT.scope(|path, body| match path {
        "/api/v1/inbox" => (StatusCode::OK,
            r#"{"documents":[{"id":73,"approval":"approved","approval_at":"2026-12-06T10:00:00Z"}]}"#.into()),
        _ => reply(path, body),
    }, open(&db, &input, true)).await.unwrap();
    assert_eq!(approval(read), api::ProviderApproval::Approved);
    let listed: i32 = sqlx::query_scalar("SELECT provider_approval FROM e_inbox WHERE id = $1")
        .bind(input.id).fetch_one(&pool).await.unwrap();
    assert_eq!(listed, i32::from(api::ProviderApproval::Approved));
}

async fn saved_approval(pool: &PgPool, input: &api::GetReceivedDocumentRequest) -> Option<i32> {
    sqlx::query_scalar("SELECT provider_approval FROM e_inbox WHERE id = $1").bind(input.id).fetch_one(pool).await.unwrap()
}

#[sqlx::test(migrations = false)]
async fn opening_the_answers_keeps_a_pending_approval(pool: PgPool) {
    const PENDING: Option<i32> = Some(api::ProviderApproval::Pending as i32);
    fn absent(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path == "/api/v1/inbox" { (StatusCode::OK, r#"{"documents":[]}"#.into()) } else { reply(path, body) }
    }
    fn untold(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path == "/api/v1/inbox" { (StatusCode::OK, r#"{"documents":[{"id":73,"read":false}]}"#.into()) } else { reply(path, body) }
    }
    let (db, _, input) = fixture(&pool).await;
    sqlx::query("UPDATE e_inbox SET provider_approval = $1, provider_updated_at = '2026-12-01T10:00:00Z'")
        .bind(PENDING).execute(&pool).await.unwrap();
    let view = IPOSTAR_TRANSPORT.scope(reply, open(&db, &input, true)).await.unwrap();
    assert!(view.can_decide && view.allowed.contains(&(api::AnswerStatus::Rejected as i32)));
    // The invoice is not in the list, or the list does not tell its approval.
    for transport in [absent as fn(&str, Option<&str>) -> (StatusCode, String), untold] {
        let unsure = IPOSTAR_TRANSPORT.scope(transport, open(&db, &input, true)).await.unwrap();
        assert_eq!(unsure.state(), State::Incomplete);
        assert_eq!(unsure.decision.unwrap().approval(), api::ProviderApproval::Pending);
        assert!(unsure.allowed.is_empty() && !unsure.can_decide);
        assert_eq!(saved_approval(&pool, &input).await, PENDING);
    }
}

/// Only the decision routes may be used, and the supplier hears of it only on request.
fn deciding<const NOTIFY: bool>(path: &str, body: Option<&str>) -> (StatusCode, String) {
    let approval = match path {
        "/api/v1/inbox/73/approve" => "approved",
        "/api/v1/inbox/73/reject" => "rejected",
        _ => return reply(path, body),
    };
    let sent: serde_json::Value = serde_json::from_str(body.unwrap()).unwrap();
    assert_eq!(sent["notify_supplier"], NOTIFY);
    let mut answer = json!({"id":73,"approval":approval,"approvalBy":"majiteľ (API)","approvalAt":"2026-12-02T10:00:00Z"});
    if NOTIFY {
        answer["response"] = json!({"status":"SENT","id":88});
    }
    (StatusCode::OK, answer.to_string())
}

#[sqlx::test(migrations = false)]
async fn a_decision_listed_during_an_answer_is_shown_at_once(pool: PgPool) {
    let (db, actor, input) = fixture(&pool).await;
    IPOSTAR_TRANSPORT.scope(reply, open(&db, &input, true)).await.unwrap();
    let mut invoice = Invoice::load(&db, &input).await.unwrap();
    let mut next = invoice.journal.clone();
    let attempt = next.reserve(actor, draft(Accepted));
    invoice.replace(&db, PROFILE, next).await.unwrap();
    sqlx::query("UPDATE e_inbox SET provider_approval = $2, provider_updated_at = '2026-12-05T10:00:00Z' WHERE id = $1")
        .bind(input.id).bind(i32::from(api::ProviderApproval::Rejected)).execute(&pool).await.unwrap();
    invoice.finish(&db, attempt, Outcome { decision: None, receipt: Receipt::new(AnswerDelivery::Unknown) }).await.unwrap();
    assert_eq!(invoice.journal.decision.approval, Some(Approval::Rejected));
}

/// A background look brings the row of the invoice as the postman lists it.
async fn look(db: &DatabaseContext, approval: Option<Approval>, approval_at: Option<&str>, updated_at: &str) {
    use digital_postman::{InboxItem, Page};
    let (schema, channel) = service::load_channel(db, PROFILE, CHANNEL).await.unwrap();
    let cursor = sqlx::query_scalar::<_, Option<String>>("SELECT inbox_cursor FROM einvoicing_channels WHERE id = $1")
        .bind(channel.id).fetch_one(db.pool()).await.unwrap();
    let page = Page {
        items: vec![InboxItem {
            id: "73".into(), approval: Some(approval), approval_at: approval_at.map(|at| at.parse().unwrap()),
            updated_at: Some(updated_at.parse().unwrap()), received_at: None, warnings: None, download_state: Default::default(),
        }],
        next_cursor: Some(Uuid::new_v4().to_string()), has_more: false,
    };
    postman::inbox::checkpoint(db, schema, &channel, cursor.as_deref(), &page, None, &mut Default::default()).await.unwrap();
}

/// How many documents stand under Approved and Rejected, and the decision the list shows.
async fn counted(db: &DatabaseContext) -> (u32, u32, api::ProviderApproval) {
    let request = api::ListReceivedDocumentsRequest { profile_name: PROFILE.into(), ..Default::default() };
    let page = service::list_received(db, &request).await.unwrap();
    let counts = page.counts.unwrap();
    (counts.approved, counts.rejected, page.documents[0].provider_approval())
}

/// As if nobody had ever decided or answered.
async fn start_over(pool: &PgPool) {
    for sql in [
        "DELETE FROM einvoicing_received_decisions",
        "DELETE FROM einvoicing_invoice_answers",
        "UPDATE e_inbox SET provider_approval = NULL, provider_updated_at = NULL",
    ] {
        sqlx::query(sql).execute(pool).await.unwrap();
    }
}

/// iPoštár no longer has the invoice. Nothing may be sent to it then.
fn gone<const HTTP: u16>(path: &str, body: Option<&str>) -> (StatusCode, String) {
    assert!(body.is_none(), "{path}");
    match path {
        "/api/v1/account" => reply(path, body),
        "/api/v1/inbox" => (StatusCode::OK, r#"{"documents":[]}"#.into()),
        "/api/v1/inbox/73" | "/api/v1/inbox/73/responses" => (StatusCode::from_u16(HTTP).unwrap(), "{}".into()),
        _ => panic!("unexpected route {path}"),
    }
}

#[sqlx::test(migrations = false)]
async fn a_decision_about_a_lost_document_is_kept_here(pool: PgPool) {
    use api::ProviderApproval::{Approved, Pending, Rejected};
    let (db, actor, input) = fixture(&pool).await;
    for transport in [gone::<404> as fn(&str, Option<&str>) -> (StatusCode, String), gone::<410>] {
        IPOSTAR_TRANSPORT.scope(reply, open(&db, &input, true)).await.unwrap();
        assert_eq!(counted(&db).await, (0, 0, Pending));
        IPOSTAR_TRANSPORT.scope(transport, async {
            assert!(!open(&db, &input, false).await.unwrap().can_decide);
            let view = open(&db, &input, true).await.unwrap();
            assert_eq!((view.state(), view.can_decide), (State::NotFound, true));
            assert!(view.allowed.is_empty() && view.problem.is_none());
            for (decision, expected) in [(Rejected, (0, 1, Rejected)), (Approved, (1, 0, Approved))] {
                decided(&db, &input, actor, decision, None).await;
                let kept = open(&db, &input, true).await.unwrap();
                let shown = kept.decision.unwrap();
                assert_eq!((shown.approval(), shown.decided_by.as_str()), (decision, "xml-test"));
                assert_eq!(kept.history.last().unwrap().saved_decision.as_ref(), Some(&shown));
                assert_eq!(counted(&db).await, expected);
            }
        }).await;
        // The document is back and waits there. Ours is a decision and that is none.
        look(&db, Some(Approval::Pending), None, "2099-01-01T10:00:00Z").await;
        let back = IPOSTAR_TRANSPORT.scope(reply, open(&db, &input, true)).await.unwrap();
        assert_eq!((back.state(), back.decision.unwrap().approval()), (State::Current, Approved));
        assert_eq!(back.history.len(), 2);
        assert_eq!(counted(&db).await, (1, 0, Approved));
        start_over(&pool).await;
    }
}

#[sqlx::test(migrations = false)]
async fn what_the_postman_tells_later_replaces_a_decision_kept_here(pool: PgPool) {
    use api::ProviderApproval::{Approved, Rejected};
    let (db, actor, input) = fixture(&pool).await;
    IPOSTAR_TRANSPORT.scope(reply, open(&db, &input, true)).await.unwrap();
    look(&db, Some(Approval::Pending), None, "2026-12-01T10:00:00Z").await;
    IPOSTAR_TRANSPORT.scope(gone::<404>, decided(&db, &input, actor, Rejected, None)).await;
    // An account without approvals says nothing about it. The row keeps the postman's clock.
    look(&db, None, None, "2026-12-01T10:00:00Z").await;
    assert_eq!(counted(&db).await, (0, 1, Rejected));
    look(&db, Some(Approval::Approved), Some("2099-01-01T10:00:00Z"), "2099-01-01T10:00:00Z").await;
    assert_eq!(counted(&db).await, (1, 0, Approved));
    let journal = Invoice::load(&db, &input).await.unwrap().journal;
    assert_eq!((journal.decision.approval, journal.decision.approval_by, journal.entries.len()), (Some(Approval::Approved), None, 1));
}

#[test]
fn of_two_decisions_the_newer_one_counts() {
    use digital_postman::answers::ListedDecision;
    let mut kept = Journal::default();
    kept.record(Uuid::new_v4(), "anna".into(), Rejected, None, None);
    let ours = kept.decision.approval_at.unwrap();
    let [before, after] = [-1, 1].map(|hours| ours + jiff::SignedDuration::from_hours(hours));
    for (approval, approval_at, content_deleted, replaced) in [
        (Some(Approval::Approved), Some(before), false, false),
        (Some(Approval::Approved), Some(before), true, false),
        (Some(Approval::Approved), None, false, false),
        (Some(Approval::Approved), Some(after), true, true),
        (Some(Approval::Rejected), Some(after), false, true),
        // The document waits there, with its content or without it.
        (Some(Approval::Pending), None, false, false),
        (Some(Approval::Pending), None, true, false),
        (None, None, false, false),
    ] {
        let mut journal = kept.clone();
        journal.tell(ListedDecision { approval, approval_at, content_deleted });
        assert_eq!(journal.kept.is_none(), replaced);
        assert_eq!(journal.decision.approval, if replaced { approval } else { Some(Approval::Rejected) });
        assert_eq!(journal.entries.last(), kept.entries.last());
        // The older one of the postman stands before ours, however often it is told.
        let outweighed = !replaced && approval == Some(Approval::Approved) && approval_at.is_some();
        assert_eq!(journal.entries.len(), if outweighed { 2 } else { 1 });
        let first = journal.clone();
        journal.tell(ListedDecision { approval, approval_at, content_deleted });
        assert_eq!(journal, first);
    }
}

#[sqlx::test(migrations = false)]
async fn an_older_decision_of_the_postman_never_replaces_one_kept_here(pool: PgPool) {
    use api::ProviderApproval::{Approved, Rejected};
    const OLD: &str = "2026-01-10T10:00:00Z";
    fn listing(approval_at: &str, content_deleted: bool) -> (StatusCode, String) {
        (StatusCode::OK, json!({"documents":[
            {"id":73,"approval":"approved","approval_at":approval_at,"content_deleted":content_deleted}
        ]}).to_string())
    }
    // Approved long ago. The content was deleted by its age, only the row is left.
    fn emptied(path: &str, body: Option<&str>) -> (StatusCode, String) {
        match path {
            "/api/v1/inbox" => listing(OLD, true),
            "/api/v1/inbox/73/reject" => (StatusCode::NOT_FOUND, "{}".into()),
            _ => reply(path, body),
        }
    }
    fn decided_later(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path == "/api/v1/inbox" { listing("2099-01-01T10:00:00Z", false) } else { reply(path, body) }
    }
    let (db, actor, input) = fixture(&pool).await;
    look(&db, Some(Approval::Approved), Some(OLD), OLD).await;
    assert_eq!(counted(&db).await, (1, 0, Approved));
    let kept = IPOSTAR_TRANSPORT.scope(emptied, async {
        let view = open(&db, &input, true).await.unwrap();
        assert_eq!((view.state(), view.decision.as_ref().unwrap().approval()), (State::Current, Approved));
        decided(&db, &input, actor, Rejected, None).await;
        open(&db, &input, true).await.unwrap()
    }).await;
    assert_eq!((kept.state(), kept.decision.as_ref().unwrap().approval()), (State::Current, Rejected));
    let decisions = |view: &api::InvoiceAnswers| view.history.iter()
        .map(|entry| (entry.from_postman, entry.delivery(), entry.saved_decision.as_ref().unwrap().approval())).collect::<Vec<_>>();
    let both = [(true, api::AnswerDelivery::NotSent, Approved), (false, api::AnswerDelivery::NotSent, Rejected)];
    assert_eq!(decisions(&kept), both);
    assert_eq!(kept.history[0].created_at, OLD);

    // Listed again as before, after a change of the row, and without a time.
    for (approval_at, updated_at) in [(Some(OLD), OLD), (Some(OLD), "2026-12-01T10:00:00Z"), (None, "2026-12-02T10:00:00Z")] {
        look(&db, Some(Approval::Approved), approval_at, updated_at).await;
        assert_eq!(counted(&db).await, (0, 1, Rejected));
        assert!(Invoice::load(&db, &input).await.unwrap().journal.rejected());
        let view = IPOSTAR_TRANSPORT.scope(emptied, open(&db, &input, true)).await.unwrap();
        assert_eq!(view.decision.as_ref().unwrap().approval(), Rejected);
        assert_eq!(decisions(&view), both);
        assert_eq!((view.state(), view.can_decide), (State::Current, true));
        assert_eq!(counted(&db).await, (0, 1, Rejected));
    }
    let later = IPOSTAR_TRANSPORT.scope(decided_later, open(&db, &input, true)).await.unwrap();
    assert_eq!(decisions(&later), both);
    assert!(!later.allowed.is_empty());
    let decision = later.decision.unwrap();
    assert_eq!((decision.approval(), decision.decided_at.as_str()), (Approved, "2099-01-01T10:00:00Z"));
    assert_eq!(counted(&db).await, (1, 0, Approved));
}

#[sqlx::test(migrations = false)]
async fn a_message_about_a_deleted_invoice_is_offered_only_until_the_postman_refuses_it(pool: PgPool) {
    fn emptied(path: &str, body: Option<&str>) -> (StatusCode, String) {
        match path {
            "/api/v1/inbox" => (StatusCode::OK, json!({"documents":[
                {"id":73,"approval":"approved","approval_at":"2026-01-10T10:00:00Z","content_deleted":true}
            ]}).to_string()),
            "/api/v1/inbox/73/approve" => (StatusCode::NOT_FOUND, "{}".into()),
            _ => reply(path, body),
        }
    }
    let (db, actor, input) = fixture(&pool).await;
    IPOSTAR_TRANSPORT.scope(emptied, async {
        let view = open(&db, &input, true).await.unwrap();
        assert_eq!((view.state(), view.can_decide, view.allowed.is_empty()), (State::Current, true, false));
        decided(&db, &input, actor, api::ProviderApproval::Approved, accepted()).await;
        let view = open(&db, &input, true).await.unwrap();
        let entry = view.history.last().unwrap();
        assert_eq!((entry.delivery(), entry.saved_decision.as_ref()), (api::AnswerDelivery::NotFound, None));
        assert_eq!((view.state(), view.can_decide, view.allowed.is_empty()), (State::Current, true, true));
    }).await;
}

#[sqlx::test(migrations = false)]
async fn a_document_lost_while_deciding_is_decided_here(pool: PgPool) {
    use std::sync::atomic::{AtomicBool, Ordering};
    static SENT: AtomicBool = AtomicBool::new(false);
    fn row(deleted: bool) -> String {
        json!({"documents":[{"id":73,"approval":"pending","approval_at":null,"content_deleted":deleted}]}).to_string()
    }
    // Only the row is left in the list. The detail still answers.
    fn emptied(path: &str, body: Option<&str>) -> (StatusCode, String) {
        match path {
            "/api/v1/inbox" => (StatusCode::OK, row(true)),
            "/api/v1/inbox/73/reject" => (StatusCode::NOT_FOUND, "{}".into()),
            _ => reply(path, body),
        }
    }
    fn deleted(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path.ends_with("/reject") { (StatusCode::GONE, "{}".into()) } else { reply(path, body) }
    }
    fn missing(path: &str, body: Option<&str>) -> (StatusCode, String) {
        match path {
            "/api/v1/inbox/73" | "/api/v1/inbox/73/reject" => (StatusCode::NOT_FOUND, "{}".into()),
            _ => reply(path, body),
        }
    }
    // It disappears with the very message.
    fn vanishing(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path.ends_with("/approve") {
            SENT.store(true, Ordering::SeqCst);
            return (StatusCode::NOT_FOUND, "{}".into());
        }
        if SENT.load(Ordering::SeqCst) { gone::<404>(path, body) } else { reply(path, body) }
    }
    let (db, actor, input) = fixture(&pool).await;
    for transport in [deleted as fn(&str, Option<&str>) -> (StatusCode, String), missing, emptied] {
        start_over(&pool).await;
        IPOSTAR_TRANSPORT.scope(transport, decided(&db, &input, actor, api::ProviderApproval::Rejected, None)).await;
        assert_eq!(counted(&db).await, (0, 1, api::ProviderApproval::Rejected));
    }
    // The row that is left still says pending. Nobody can decide there, so ours holds.
    let again = IPOSTAR_TRANSPORT.scope(emptied, open(&db, &input, true)).await.unwrap();
    assert_eq!(again.decision.unwrap().approval(), api::ProviderApproval::Rejected);
    assert_eq!(counted(&db).await, (0, 1, api::ProviderApproval::Rejected));

    let lost = IPOSTAR_TRANSPORT.scope(vanishing, async {
        decided(&db, &input, actor, api::ProviderApproval::Approved, accepted()).await;
        open(&db, &input, true).await.unwrap()
    }).await;
    assert_eq!((lost.state(), lost.can_decide), (State::NotFound, true));
    assert_eq!(told(&lost), [(String::new(), api::AnswerDelivery::NotFound, false)]);
    assert_eq!(counted(&db).await, (1, 0, api::ProviderApproval::Approved));
}

#[sqlx::test(migrations = false)]
async fn a_deleted_invoice_outside_the_approvals_is_decided_here(pool: PgPool) {
    use api::ProviderApproval::{Approved, Rejected, Unspecified};
    // The row is still in the list. Nothing may be sent about it.
    fn emptied(path: &str, body: Option<&str>) -> (StatusCode, String) {
        assert!(body.is_none(), "{path}");
        match path {
            "/api/v1/inbox" => (StatusCode::OK, json!({"documents":[
                {"id":73,"approval":null,"approval_at":null,"content_deleted":true}
            ]}).to_string()),
            "/api/v1/account" | "/api/v1/inbox/73/responses" => reply(path, body),
            _ => panic!("unexpected route {path}"),
        }
    }
    let (db, actor, input) = fixture(&pool).await;
    IPOSTAR_TRANSPORT.scope(emptied, async {
        let view = open(&db, &input, true).await.unwrap();
        assert_eq!((view.state(), view.can_decide), (State::NotFound, true));
        assert!(view.allowed.is_empty() && view.problem.is_none());
        assert_eq!(counted(&db).await, (0, 0, Unspecified));
        for (decision, expected) in [(Rejected, (0, 1, Rejected)), (Approved, (1, 0, Approved))] {
            decided(&db, &input, actor, decision, None).await;
            assert_eq!(counted(&db).await, expected);
            look(&db, None, None, "2026-12-01T10:00:00Z").await;
            assert_eq!(counted(&db).await, expected);
        }
    }).await;
}

#[sqlx::test(migrations = false)]
async fn a_decision_kept_here_can_be_changed_and_told_outside_the_approvals(pool: PgPool) {
    use api::ProviderApproval::{Approved, Rejected};
    // The account uses no approvals, so only answers go out.
    fn outside(path: &str, body: Option<&str>) -> (StatusCode, String) {
        match path {
            "/api/v1/inbox" => (StatusCode::OK, listed(json!(null)).to_string()),
            "/api/v1/inbox/73/approve" | "/api/v1/inbox/73/reject" => panic!("nobody can decide there"),
            "/api/v1/inbox/73/response" => {
                let answer: serde_json::Value = serde_json::from_str(body.unwrap()).unwrap();
                if answer["status"] == "AP" {
                    assert_eq!(answer, json!({"status":"AP"}));
                    return (StatusCode::CONFLICT, r#"{"error":"not_supported"}"#.into());
                }
                assert_eq!(answer, json!({"status":"RE","reasonCode":"PRI","reason":"Another price was agreed."}));
                (StatusCode::ACCEPTED, r#"{"status":"SENT","id":88}"#.into())
            }
            _ => reply(path, body),
        }
    }
    let (db, actor, input) = fixture(&pool).await;
    let because = api::InvoiceAnswer {
        status: api::AnswerStatus::Rejected.into(), reason_code: Some(api::AnswerReason::Price.into()), reason: "Another price was agreed.".into(),
    };
    IPOSTAR_TRANSPORT.scope(outside, async {
        for (decision, message, expected, last) in [
            (Rejected, None, (0, 1, Rejected), None),
            // The supplier takes no answers. The decision stays all the same.
            (Approved, accepted(), (1, 0, Approved), Some(api::AnswerDelivery::NotSupported)),
            (Rejected, Some(because), (0, 1, Rejected), Some(api::AnswerDelivery::Sent)),
        ] {
            decided(&db, &input, actor, decision, message).await;
            let view = open(&db, &input, true).await.unwrap();
            assert_eq!((view.state(), view.can_decide), (State::Current, true));
            let shown = view.decision.as_ref().unwrap();
            assert_eq!((shown.approval(), shown.decided_by.as_str()), (decision, "xml-test"));
            assert_eq!(told(&view).last().map(|message| message.1), last);
            look(&db, None, None, "2026-12-02T10:00:00Z").await;
            assert_eq!(counted(&db).await, expected);
        }
    }).await;
}

/// iPoštár's answer to an approval, by its own clock.
fn approved_at(at: Timestamp) -> Decision {
    Decision { approval: Some(Approval::Approved), approval_at: Some(at), approval_by: Some("majiteľ (API)".into()), approval_note: None }
}

#[test]
fn a_decision_made_while_an_earlier_one_is_told_stays() {
    use digital_postman::answers::ListedDecision;
    let person = Uuid::new_v4();
    let minutes = jiff::SignedDuration::from_mins;
    // With a message and without one, and the list can be read before the answer comes.
    for (with_message, list_first) in [(false, false), (false, true), (true, false), (true, true)] {
        let mut journal = Journal::default();
        let first = journal.record(person, "anna".into(), Accepted, None, None);
        let message = with_message.then(|| journal.reserve(person, draft(Accepted)));
        let second = journal.record(person, "eva".into(), Rejected, None, None);
        // The clock of iPoštár is minutes ahead of ours.
        let at = Timestamp::now() + minutes(3);
        let listed = ListedDecision {
            approval: Some(Approval::Approved), approval_at: Some(at + jiff::SignedDuration::from_millis(300)), content_deleted: false,
        };
        if list_first {
            journal.tell(listed);
        }
        match message {
            Some(message) => assert!(journal.finish(message, Outcome { decision: Some(approved_at(at)), receipt: Receipt::new(AnswerDelivery::Sent) })),
            None => assert!(journal.taken(first, &approved_at(at))),
        }
        let stands = |journal: &Journal| {
            assert_eq!((journal.decision.approval, journal.kept), (Some(Approval::Rejected), Some(second)));
            assert_eq!(journal.own().unwrap().attempt, Some(second));
        };
        stands(&journal);
        // The list tells the first one again and again. It is no news and no other decision.
        let entries = journal.entries.len();
        journal.tell(listed);
        stands(&journal);
        assert_eq!(journal.entries.len(), entries);
        // Whoever approves there after that is newer.
        journal.tell(ListedDecision { approval_at: Some(at + minutes(5)), ..listed });
        assert_eq!((journal.decision.approval, journal.kept), (Some(Approval::Approved), None));
    }
}

#[test]
fn a_change_of_mind_counts_although_the_clock_of_the_postman_is_ahead() {
    use digital_postman::answers::ListedDecision;
    let person = Uuid::new_v4();
    let at = Timestamp::now() + jiff::SignedDuration::from_mins(3);
    let mut journal = Journal::default();
    let first = journal.record(person, "anna".into(), Accepted, None, None);
    assert!(journal.taken(first, &approved_at(at)));
    let second = journal.record(person, "anna".into(), Rejected, None, Some(at));
    journal.tell(ListedDecision { approval: Some(Approval::Approved), approval_at: Some(at), content_deleted: false });
    assert_eq!((journal.decision.approval, journal.kept), (Some(Approval::Rejected), Some(second)));
    // A person reads when it was made, not what the clocks needed.
    let shown = journal.local().unwrap().1.decided_at;
    assert_eq!(shown, journal.entries.last().unwrap().created_at.to_string());
}

#[sqlx::test(migrations = false)]
async fn the_answer_to_an_earlier_decision_finds_the_later_one_in_the_list_too(pool: PgPool) {
    use api::ProviderApproval::{Approved, Rejected};
    let (db, actor, input) = fixture(&pool).await;
    let save = async |decision: api::ProviderApproval| {
        let request = api::DecideReceivedInvoiceRequest { decision: decision.into(), ..Default::default() };
        let mut tx = db.begin().await.unwrap();
        let saved = decide::save(&mut tx, input.id, actor, decide::Decision::read(&request).unwrap()).await.unwrap();
        tx.commit().await.unwrap();
        saved.entry.unwrap()
    };
    let first = save(Approved).await;
    let mut invoice = Invoice::load(&db, &input).await.unwrap();
    let second = save(Rejected).await;
    // The list comes before the answer and tells the first decision as a newer one.
    let list = async || look(&db, Some(Approval::Approved), Some("2099-01-01T10:00:00.3Z"), "2099-01-01T10:00:02Z").await;
    list().await;
    assert_eq!(counted(&db).await, (1, 0, Approved));
    invoice.taken(&db, first, approved_at("2099-01-01T10:00:00Z".parse().unwrap())).await.unwrap();
    assert_eq!(invoice.journal.kept, Some(second));
    assert_eq!(counted(&db).await, (0, 1, Rejected));
    list().await;
    assert_eq!(counted(&db).await, (0, 1, Rejected));
}

#[sqlx::test(migrations = false)]
async fn a_document_that_waits_there_again_never_takes_our_decision_back(pool: PgPool) {
    use api::ProviderApproval::Approved;
    let (db, actor, input) = fixture(&pool).await;
    let request = api::DecideReceivedInvoiceRequest { decision: Approved.into(), ..Default::default() };
    let mut tx = db.begin().await.unwrap();
    let saved = decide::save(&mut tx, input.id, actor, decide::Decision::read(&request).unwrap()).await.unwrap();
    tx.commit().await.unwrap();
    // The postman took it, and nothing is left to tell.
    let mut invoice = Invoice::load(&db, &input).await.unwrap();
    invoice.taken(&db, saved.entry.unwrap(), approved_at("2026-12-02T10:00:00Z".parse().unwrap())).await.unwrap();
    assert!(invoice.journal.kept.is_none());
    for approval in [Some(Approval::Pending), None] {
        look(&db, approval, None, "2099-01-01T10:00:00Z").await;
        assert_eq!(counted(&db).await, (1, 0, Approved));
    }
    let view = IPOSTAR_TRANSPORT.scope(reply, open(&db, &input, true)).await.unwrap();
    assert_eq!(view.decision.unwrap().decided_by, "xml-test");
    assert_eq!(counted(&db).await, (1, 0, Approved));
}
