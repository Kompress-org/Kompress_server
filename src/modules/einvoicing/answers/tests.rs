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
    answers::{AnswerReason, AnswerStatus::*, Decision, HistoryItem},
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
        assert_eq!(rules::valid(&answer), !required);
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
    assert!(wire::read(&api::InvoiceAnswer { status: api::AnswerStatus::Disputed.into(), ..note }).is_err());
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
    journal.reserve(Uuid::new_v4(), draft(Accepted));
    let now = Timestamp::now();
    let row = |id, delivery| HistoryItem {
        answer: draft(Accepted),
        created_at: now,
        receipt: Receipt {
            id: std::num::NonZeroU64::new(id),
            ..Receipt::new(delivery)
        },
    };
    assert_eq!(journal.reconcile(vec![], false), HistoryRead::Complete);
    assert!(!journal.allows(Accepted));
    assert!(!journal.allows(Paid));
    let mut ambiguous = journal.clone();
    assert_eq!(ambiguous.reconcile(vec![
        row(7, AnswerDelivery::Sent), row(8, AnswerDelivery::Sent),
        portal_row(9, now, draft(InProcess), AnswerDelivery::Sent),
    ], false), HistoryRead::Incomplete);
    assert!(ambiguous.unresolved().is_some());
    assert!(ambiguous.entries.iter().any(|entry| entry.answer.status == InProcess));
    assert_eq!(journal.reconcile(vec![row(7, AnswerDelivery::Sent)], true), HistoryRead::Incomplete);
    assert!(journal.unresolved().is_some());
    assert_eq!(journal.reconcile(vec![row(7, AnswerDelivery::Queued)], false), HistoryRead::Complete);
    assert!(journal.allows(Paid));
    assert!(!journal.allows(Accepted));
    assert_eq!(journal.reconcile(vec![row(7, AnswerDelivery::Sent)], false), HistoryRead::Complete);
    assert_eq!(journal.reconcile(vec![], false), HistoryRead::Complete);
    assert_eq!(journal.entries.len(), 1);
    assert!(!journal.allows(Accepted));
    assert!(journal.allows(Paid));
    assert!(journal.summary(now).unwrap().answer_by.is_empty());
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
    let summary = journal.summary(Timestamp::now()).unwrap();
    assert_eq!(summary.latest.unwrap().delivery(), api::AnswerDelivery::Queued);
    assert!(!summary.answer_by.is_empty());

    for (delivery, rejected) in [(AnswerDelivery::Failed, false), (AnswerDelivery::Sent, true)] {
        let mut refreshed = journal.clone();
        let row = portal_row(42, Timestamp::now(), answer.clone(), delivery);
        assert_eq!(refreshed.reconcile(vec![row], false), HistoryRead::Complete);
        assert_eq!(refreshed.rejected(), rejected);
    }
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
        .view(Timestamp::now(), Some(Uuid::new_v4()), State::Current, true)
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
        journal.summary(Timestamp::now()).unwrap().environment(),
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

fn reply(path: &str, body: Option<&str>) -> (StatusCode, String) {
    let response = match path {
        "/api/v1/account" => json!({"dic":"2020654321","sandbox":false}),
        "/api/v1/inbox/73/responses" => json!([]),
        "/api/v1/inbox/73" => json!({"id":73,"approval":"pending"}),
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

fn accept(view: &api::InvoiceAnswers, actor: Uuid) -> Confirmation {
    Confirmation {
        actor,
        revision: view.revision.parse().unwrap(),
        answer: draft(Accepted),
    }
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
            let view = open(&db, &input, true, None).await.unwrap();
            let other = api::GetReceivedDocumentRequest {
                channel: "Current".into(),
                ..input.clone()
            };
            assert!(open(&db, &other, true, None).await.is_err());
            let result = open(&db, &input, true, Some(accept(&view, actor)))
                .await
                .unwrap();
            assert_eq!(result.history[0].delivery(), api::AnswerDelivery::Sent);
            assert_eq!(result.allowed, vec![api::AnswerStatus::Paid as i32]);
        })
        .await;
    let saved = IPOSTAR_TRANSPORT
        .scope(
            |_, _| (StatusCode::FORBIDDEN, "{}".into()),
            open(&db, &input, true, None),
        )
        .await
        .unwrap();
    assert_eq!(saved.state(), State::Forbidden);
    assert!(saved.allowed.is_empty());
    assert_eq!(saved.history.len(), 1);
    assert_eq!(saved.history[0].provider_id, "88");
}

#[sqlx::test(migrations = false)]
async fn a_changed_decision_or_conflict_never_falls_back(pool: PgPool) {
    let (db, actor, input) = fixture(&pool).await;
    let view = IPOSTAR_TRANSPORT
        .scope(reply, open(&db, &input, true, None))
        .await
        .unwrap();
    let changed = IPOSTAR_TRANSPORT
        .scope(
            |path, body| {
                assert!(body.is_none());
                if path == "/api/v1/inbox/73" {
                    return (StatusCode::OK, r#"{"id":73,"approval":null}"#.into());
                }
                reply(path, body)
            },
            open(&db, &input, true, Some(accept(&view, actor))),
        )
        .await
        .unwrap();
    assert_eq!(changed.state(), State::Changed);
    assert!(changed.history.is_empty());
    let latest = IPOSTAR_TRANSPORT
        .scope(reply, open(&db, &input, true, None))
        .await
        .unwrap();
    let conflict = IPOSTAR_TRANSPORT
        .scope(
            |path, body| {
                if path.ends_with("/approve") {
                    return (StatusCode::CONFLICT, "{}".into());
                }
                reply(path, body)
            },
            open(&db, &input, true, Some(accept(&latest, actor))),
        )
        .await
        .unwrap();
    assert_eq!(conflict.state(), State::Changed);
    assert_eq!(
        conflict.history[0].delivery(),
        api::AnswerDelivery::Conflict
    );
}

#[sqlx::test(migrations = false)]
async fn lost_result_is_durable_and_an_empty_history_does_not_unlock_it(pool: PgPool) {
    let (db, actor, input) = fixture(&pool).await;
    let view = IPOSTAR_TRANSPORT
        .scope(reply, open(&db, &input, true, None))
        .await
        .unwrap();
    let uncertain = IPOSTAR_TRANSPORT
        .scope(
            |path, body| {
                if path.ends_with("/approve") {
                    return (StatusCode::BAD_GATEWAY, "".into());
                }
                reply(path, body)
            },
            open(&db, &input, true, Some(accept(&view, actor))),
        )
        .await
        .unwrap();
    assert_eq!(
        uncertain.history[0].delivery(),
        api::AnswerDelivery::Unknown
    );
    assert!(uncertain.allowed.is_empty());
    let repeat = IPOSTAR_TRANSPORT
        .scope(
            |path, body| {
                assert!(body.is_none());
                reply(path, body)
            },
            open(&db, &input, true, Some(accept(&uncertain, actor))),
        )
        .await;
    assert_eq!(repeat.unwrap_err().code(), Code::InvalidArgument);
    let reconciled = IPOSTAR_TRANSPORT.scope(|path,body| {
        assert!(body.is_none());
        if path.ends_with("/responses") {
            return (StatusCode::OK, json!([{"id":88,"status":"SENT","response_code":"AP","created_at": Timestamp::now()}]).to_string());
        }
        reply(path, body)
    }, open(&db, &input, true, None)).await.unwrap();
    assert_eq!(reconciled.history.len(), 1);
    assert_eq!(reconciled.allowed, vec![api::AnswerStatus::Paid as i32]);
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
            let send = api::SendInvoiceAnswerRequest {
                document: Some(input),
                revision: view.revision,
                answer: Some(api::InvoiceAnswer {
                    status: api::AnswerStatus::Accepted.into(),
                    ..Default::default()
                }),
            };
            let error = service
                .send_invoice_answer(request(actor, send))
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
        .scope(reply, open(&db, &input, true, None))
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
async fn a_portal_answer_supersedes_an_open_confirmation(pool: PgPool) {
    let (db, actor, input) = fixture(&pool).await;
    let view = IPOSTAR_TRANSPORT
        .scope(reply, open(&db, &input, true, None))
        .await
        .unwrap();
    let result = IPOSTAR_TRANSPORT.scope(|path, body| {
        assert!(body.is_none());
        if path.ends_with("/responses") {
            return (StatusCode::OK, json!([{"id":89,"status":"SENT","response_code":"RE","reason_code":"REF","created_at":"2026-12-01T10:00:00Z"}]).to_string());
        }
        reply(path, body)
    }, open(&db, &input, true, Some(accept(&view, actor)))).await.unwrap();
    assert_eq!(result.state(), State::Changed);
    assert!(result.allowed.is_empty());
    assert_eq!(
        result.history[0].answer.as_ref().unwrap().status(),
        api::AnswerStatus::Rejected
    );
    let page = service::list_received(
        &db,
        &api::ListReceivedDocumentsRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(page.documents[0].answer_summary, result.summary);
}

#[sqlx::test(migrations = false)]
async fn unreadable_history_allows_answers_and_audited_resolution(pool: PgPool) {
    fn unfamiliar(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path.ends_with("/responses") {
            return (StatusCode::OK, r#"{"different":[{"status":"new"}]}"#.into());
        }
        if path.ends_with("/approve") {
            return (StatusCode::BAD_GATEWAY, String::new());
        }
        reply(path, body)
    }
    let (db, actor, input) = fixture(&pool).await;
    IPOSTAR_TRANSPORT.scope(unfamiliar, async {
        let mut view = open(&db, &input, true, None).await.unwrap();
        assert_eq!(view.history_read(), HistoryRead::Incomplete);
        assert_eq!(view.state(), State::LimitedHistory);
        for finding in [api::InvoiceAnswerFinding::NotSent, api::InvoiceAnswerFinding::Sent] {
            assert!(view.allowed.contains(&(api::AnswerStatus::Accepted as i32)));
            let lost = open(&db, &input, true, Some(accept(&view, actor))).await.unwrap();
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
        let again = open(&db, &input, true, None).await.unwrap();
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
    let (db, _, input) = fixture(&pool).await;
    let history = IPOSTAR_TRANSPORT.scope(|path, body| {
        assert!(body.is_none());
        match path {
            "/api/v1/inbox/73/responses" => (StatusCode::OK, json!([{
                "id":88,"response_code":"AP","status":"SENT","created_at":"2026-12-01T10:00:00Z"
            }]).to_string()),
            "/api/v1/inbox/73" => (StatusCode::FORBIDDEN, "{}".into()),
            _ => reply(path, body),
        }
    }, open(&db, &input, true, None)).await.unwrap();
    assert_eq!(history.state(), State::Forbidden);
    assert_eq!(history.history_read(), HistoryRead::Complete);
    assert!(history.allowed.is_empty());
    assert_eq!(history.history.len(), 1);
    let decision = IPOSTAR_TRANSPORT.scope(|path, body| {
        if path.ends_with("/responses") {
            return (StatusCode::FORBIDDEN, "{}".into());
        }
        reply(path, body)
    }, open(&db, &input, true, None)).await.unwrap();
    assert_eq!(decision.history_read(), HistoryRead::Forbidden);
    assert_eq!(decision.state(), State::LimitedHistory);
    assert_eq!(decision.history, history.history);
    assert_eq!(decision.allowed, [api::AnswerStatus::Paid as i32]);
}

fn portal_row(id: u64, created_at: Timestamp, answer: Answer, delivery: AnswerDelivery) -> HistoryItem {
    HistoryItem {
        answer,
        created_at,
        receipt: Receipt { id: std::num::NonZeroU64::new(id), ..Receipt::new(delivery) },
    }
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
    let sent = portal_row(7, created, draft(Received), AnswerDelivery::Sent);
    assert!(journal.finish(first, Outcome { decision: None, receipt: sent.receipt }));
    let lost = journal.reserve(actor, draft(InProcess));
    let later = journal.entries[1].created_at + jiff::SignedDuration::from_secs(60);
    assert_eq!(journal.reconcile(vec![
        portal_row(7, later, draft(Received), AnswerDelivery::Sent),
    ], false), HistoryRead::Complete);
    assert_eq!(journal.entries[0].created_at, created);
    assert_eq!(journal.entries[1].attempt, Some(lost));
    // An older saved journal may already have the attempts out of order.
    journal.entries.reverse();
    let view = journal.view(created, Some(Uuid::new_v4()), State::Current, true).unwrap();
    assert!(view.can_resolve && view.allowed.is_empty());
    assert_eq!(view.summary.unwrap().latest.unwrap().delivery(), api::AnswerDelivery::Unknown);
    assert_eq!(journal.unresolved(), Some(lost));
    journal.resolve(manual_sent()).unwrap();
    assert!(journal.unresolved().is_none() && journal.allows(Accepted));
}

#[test]
fn later_identical_portal_answers_remain_separate() {
    for (status, reason) in [(Disputed, AnswerReason::Price), (Paid, AnswerReason::PartialPayment)] {
        let mut journal = Journal::default();
        let answer = Answer { status, reason_code: Some(reason), reason: Some("First instalment.".into()) };
        let attempt = journal.reserve(Uuid::new_v4(), answer.clone());
        assert!(journal.finish(attempt, Outcome { decision: None, receipt: Receipt::new(AnswerDelivery::Sent) }));
        let at = journal.entries[0].created_at;
        let later = at + jiff::SignedDuration::from_secs(3600);
        for _ in 0..2 {
            assert_eq!(journal.reconcile(vec![
                portal_row(9, later, answer.clone(), AnswerDelivery::Sent),
                portal_row(8, at, answer.clone(), AnswerDelivery::Sent),
            ], false), HistoryRead::Complete);
            assert_eq!(journal.entries.len(), 2);
            assert_eq!(journal.entries[0].receipt.id.unwrap().get(), 8);
            assert_eq!(journal.entries[1].attempt, None);
            assert_eq!(journal.entries[1].receipt.id.unwrap().get(), 9);
        }
    }
}

#[test]
fn a_portal_receipt_updates_a_manual_finding_without_erasing_it() {
    for delivery in [AnswerDelivery::Queued, AnswerDelivery::Failed] {
        let mut journal = Journal::default();
        journal.reserve(Uuid::new_v4(), draft(Received));
        let at = journal.entries[0].created_at;
        let finding = manual_sent();
        journal.resolve(finding.clone()).unwrap();
        assert_eq!(journal.reconcile(vec![
            portal_row(7, at, draft(Received), delivery),
            portal_row(8, at, draft(InProcess), AnswerDelivery::Sent),
        ], false), HistoryRead::Complete);
        assert_eq!(journal.entries.len(), 2);
        assert_eq!(journal.entries[0].receipt.delivery, delivery);
        assert_eq!(journal.entries[0].resolution.as_ref(), Some(&finding));
        assert_eq!(journal.entries[1].answer.status, InProcess);
    }
}

#[sqlx::test(migrations = false)]
async fn conflicting_history_keeps_independent_portal_rows(pool: PgPool) {
    let (db, actor, input) = fixture(&pool).await;
    let view = IPOSTAR_TRANSPORT.scope(reply, open(&db, &input, true, None)).await.unwrap();
    let sent = IPOSTAR_TRANSPORT.scope(reply, open(&db, &input, true, Some(accept(&view, actor)))).await.unwrap();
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
        }, open(&db, &input, true, None)).await.unwrap();
        assert_eq!(read.state(), State::LimitedHistory);
        assert_eq!(read.history_read(), HistoryRead::Incomplete);
        assert_eq!(read.history.len(), 2);
        assert!(read.history.iter().any(|entry| entry.provider_id == "89"));
        assert!(read.allowed.is_empty());
    }
    assert_eq!(Invoice::load(&db, &input).await.unwrap().journal.entries.len(), 2);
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
async fn temporary_history_failure_stops_confirmation_before_post(pool: PgPool) {
    let (db, actor, input) = fixture(&pool).await;
    let view = IPOSTAR_TRANSPORT.scope(reply, open(&db, &input, true, None)).await.unwrap();
    for (transport, expected) in [
        (failed_history::<408> as fn(&str, Option<&str>) -> (StatusCode, String), State::Offline),
        (failed_history::<503>, State::Offline),
        (failed_history::<429>, State::RateLimited),
    ] {
        let result = IPOSTAR_TRANSPORT.scope(transport, open(&db, &input, true, Some(accept(&view, actor)))).await.unwrap();
        assert_eq!(result.state(), expected);
        assert_eq!(result.history_read(), HistoryRead::TemporaryFailure);
        assert!(result.allowed.is_empty() && result.history.is_empty());
        assert_eq!(result.revision, view.revision);
    }
    let retry = IPOSTAR_TRANSPORT.scope(reply, open(&db, &input, true, None)).await.unwrap();
    assert_eq!(retry.state(), State::Current);
    assert_eq!(retry.allowed, view.allowed);
}

#[sqlx::test(migrations = false)]
async fn missing_history_route_still_allows_a_confirmed_answer(pool: PgPool) {
    let (db, actor, input) = fixture(&pool).await;
    let view = IPOSTAR_TRANSPORT.scope(failed_history::<404>, open(&db, &input, true, None)).await.unwrap();
    assert_eq!(view.state(), State::LimitedHistory);
    assert_eq!(view.history_read(), HistoryRead::NotOffered);
    assert!(view.allowed.contains(&(api::AnswerStatus::Accepted as i32)));
    let sent = IPOSTAR_TRANSPORT.scope(failed_history::<405>, open(&db, &input, true, Some(accept(&view, actor)))).await.unwrap();
    assert_eq!(sent.state(), State::LimitedHistory);
    assert_eq!(sent.history_read(), HistoryRead::NotOffered);
    assert_eq!(sent.history.len(), 1);
    assert_eq!(sent.history[0].delivery(), api::AnswerDelivery::Sent);
}
