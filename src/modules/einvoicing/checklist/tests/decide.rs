//! A decision counts here first. The postman hears of it afterwards.

use super::*;
use digital_postman::IPOSTAR_TRANSPORT;
use reqwest::StatusCode;
use std::sync::atomic::{AtomicU32, Ordering::SeqCst};

type Reply = fn(&str, Option<&str>) -> (StatusCode, String);

fn ok(body: serde_json::Value) -> (StatusCode, String) {
    (StatusCode::OK, body.to_string())
}

fn listed(approval: &str, at: Option<&str>) -> (StatusCode, String) {
    ok(
        json!({"documents": [{"id": 73, "approval": approval, "approval_at": at, "content_deleted": false}]}),
    )
}

/// iPoštár has the document 73 and waits for a decision. Nothing may be sent.
fn waits(path: &str, _: Option<&str>) -> (StatusCode, String) {
    match path {
        "/api/v1/account" => ok(json!({"dic": "2020654321", "sandbox": false})),
        "/api/v1/inbox/73/responses" => ok(json!({"responses": []})),
        "/api/v1/inbox" => listed("pending", None),
        _ => panic!("unexpected route {path}"),
    }
}

/// It takes a decision that comes without a message to the supplier.
fn takes(path: &str, body: Option<&str>) -> (StatusCode, String) {
    let approval = match path {
        "/api/v1/inbox/73/approve" => "approved",
        "/api/v1/inbox/73/reject" => "rejected",
        _ => return waits(path, body),
    };
    let sent = serde_json::from_str::<serde_json::Value>(body.unwrap()).unwrap();
    assert_eq!(sent["notify_supplier"], false);
    ok(
        json!({"id": 73, "approval": approval, "approvalBy": "owner (API)", "approvalAt": "2026-12-02T10:00:00Z"}),
    )
}

fn silent(_: &str, _: Option<&str>) -> (StatusCode, String) {
    (StatusCode::BAD_GATEWAY, "{}".into())
}

fn nobody(path: &str, _: Option<&str>) -> (StatusCode, String) {
    panic!("nothing is left to ask, but {path} was")
}

impl Case {
    /// One round of the background work with this iPoštár.
    async fn tell(&self, postman: Reply) {
        IPOSTAR_TRANSPORT
            .scope(postman, telling::round(&self.db))
            .await
            .unwrap();
    }

    /// As if the pause after a failure was over.
    async fn later(&self) {
        sqlx::query("UPDATE einvoicing_received_decisions SET tell_at = CURRENT_TIMESTAMP WHERE tell_at IS NOT NULL")
            .execute(self.db.pool())
            .await
            .unwrap();
    }

    async fn decided(&self, id: i64) -> api::LocalDecision {
        summary(&self.read(id).await).decision.clone().unwrap()
    }

    async fn failure(&self) -> (i32, String) {
        sqlx::query_as("SELECT failures, failure FROM einvoicing_received_decisions")
            .fetch_one(self.db.pool())
            .await
            .unwrap()
    }
}

fn message(status: api::AnswerStatus) -> Option<api::InvoiceAnswer> {
    Some(api::InvoiceAnswer {
        status: status.into(),
        ..Default::default()
    })
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn an_approval_stands_while_the_postman_is_gone_and_is_told_later(pool: PgPool) {
    fn takes_the_note(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path == "/api/v1/inbox/73/approve" {
            assert!(body.unwrap().contains("Checked with Eva"));
        }
        takes(path, body)
    }
    fn has_it(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path == "/api/v1/inbox" {
            listed("approved", Some("2026-12-02T10:00:00Z"))
        } else {
            waits(path, body)
        }
    }
    let case = Case::new(&pool).await;
    case.tables().await;
    let id = case.receive("73", FULL_INVOICE).await;
    let approve = api::DecideReceivedInvoiceRequest {
        note: "Checked with Eva".into(),
        ..case.decision(id, Approval::Approved)
    };
    // The person hears first what is still open, and nothing is saved yet.
    let unaware = api::DecideReceivedInvoiceRequest {
        with_open_items: false,
        ..approve.clone()
    };
    let error = case.decide(unaware).await.unwrap_err();
    assert_eq!(
        (error.code(), key(&error)),
        (Code::FailedPrecondition, "server-checklist-open")
    );
    assert!(summary(&case.read(id).await).decision.is_none());

    let checklist = case.decide(approve).await.unwrap();
    let decision = summary(&checklist).decision.clone().unwrap();
    assert_eq!(
        (
            decision.approval(),
            decision.decided_by.as_str(),
            decision.note.as_str()
        ),
        (Approval::Approved, "anna", "Checked with Eva")
    );
    assert!(decision.postman_waiting && decision.decided_at.parse::<jiff::Timestamp>().is_ok());

    case.tell(silent).await;
    assert_eq!(case.decided(id).await, decision);
    let (failures, failure) = case.failure().await;
    assert!(failures == 1 && !failure.is_empty());
    // It is asked again only after a pause.
    case.tell(nobody).await;
    case.later().await;
    case.tell(takes_the_note).await;
    let told = api::LocalDecision {
        postman_waiting: false,
        ..decision
    };
    assert_eq!(case.decided(id).await, told);
    assert_eq!(case.failure().await, (0, String::new()));
    case.tell(nobody).await;

    // What iPoštár lists from then on is this decision, not another one.
    let input = case.asked(id).document.unwrap();
    let view = IPOSTAR_TRANSPORT
        .scope(has_it, answers::open(&case.db, &input, true, None))
        .await
        .unwrap();
    assert!(view.history.len() == 1 && view.history[0].decision_only);
    assert!(view.summary.unwrap().latest.is_none());
    assert_eq!(case.decided(id).await, told);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_refusal_of_the_postman_never_takes_a_decision_back(pool: PgPool) {
    fn conflict(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path == "/api/v1/inbox/73/reject" {
            (StatusCode::CONFLICT, "{}".into())
        } else {
            waits(path, body)
        }
    }
    fn gone(path: &str, body: Option<&str>) -> (StatusCode, String) {
        match path {
            "/api/v1/inbox" => ok(json!({"documents": []})),
            "/api/v1/inbox/73" | "/api/v1/inbox/73/responses" => {
                (StatusCode::NOT_FOUND, "{}".into())
            }
            _ => waits(path, body),
        }
    }
    let case = Case::new(&pool).await;
    case.tables().await;
    let id = case.receive("73", FULL_INVOICE).await;
    for (approval, postman) in [
        (Approval::Rejected, conflict as Reply),
        (Approval::Approved, gone as Reply),
    ] {
        // Rejecting is allowed with anything open, and never asks about it.
        let input = api::DecideReceivedInvoiceRequest {
            with_open_items: approval == Approval::Approved,
            ..case.decision(id, approval)
        };
        case.decide(input).await.unwrap();
        case.tell(postman).await;
        let decision = case.decided(id).await;
        assert_eq!(
            (
                decision.approval(),
                decision.decided_by.as_str(),
                decision.postman_waiting
            ),
            (approval, "anna", false)
        );
        // A sentence for a person, without the code of the answer.
        let refused = decision.postman_refused;
        assert!(refused.ends_with('.') && !refused.contains("HTTP") && !refused.contains("40"));
        // It will never take it, so it is not asked for ever.
        case.later().await;
        case.tell(nobody).await;
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn the_supplier_is_told_only_when_asked_and_only_once(pool: PgPool) {
    static SENT: AtomicU32 = AtomicU32::new(0);
    // The message goes out, but nobody hears how it ended.
    fn lost(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path != "/api/v1/inbox/73/approve" {
            return waits(path, body);
        }
        let sent = serde_json::from_str::<serde_json::Value>(body.unwrap()).unwrap();
        assert_eq!(sent["notify_supplier"], true);
        SENT.fetch_add(1, SeqCst);
        (StatusCode::BAD_GATEWAY, "{}".into())
    }
    let case = Case::new(&pool).await;
    case.tables().await;
    let id = case.receive("73", FULL_INVOICE).await;
    let promise = api::DecideReceivedInvoiceRequest {
        tell_supplier: message(api::AnswerStatus::Accepted),
        ..case.decision(id, Approval::Approved)
    };
    // A message that says something else than the decision is refused.
    let wrong = api::DecideReceivedInvoiceRequest {
        decision: Approval::Rejected.into(),
        ..promise.clone()
    };
    assert_eq!(
        case.decide(wrong).await.unwrap_err().code(),
        Code::InvalidArgument
    );

    case.decide(promise.clone()).await.unwrap();
    // Not reached yet, so it waits, and a second click makes no second one.
    case.tell(silent).await;
    case.decide(promise.clone()).await.unwrap();
    case.tell(lost).await;
    assert_eq!(SENT.load(SeqCst), 1);
    assert!(case.decided(id).await.postman_waiting);
    // The decision is told again, now without a message, and so is a new click.
    case.later().await;
    case.tell(takes).await;
    assert!(!case.decided(id).await.postman_waiting);
    case.decide(promise).await.unwrap();
    case.tell(nobody).await;
    let document = case.read(id).await.document.unwrap();
    let latest = document.answer_summary.unwrap().latest.unwrap();
    assert_eq!(
        (latest.delivery(), latest.decision_only),
        (api::AnswerDelivery::Unknown, false)
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn of_our_decision_and_the_one_of_the_postman_the_newer_one_counts(pool: PgPool) {
    fn older(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path == "/api/v1/inbox" {
            listed("approved", Some("2026-01-10T10:00:00Z"))
        } else {
            takes(path, body)
        }
    }
    fn newer(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path == "/api/v1/inbox" {
            listed("rejected", Some("2099-01-01T10:00:00Z"))
        } else {
            waits(path, body)
        }
    }
    let case = Case::new(&pool).await;
    case.tables().await;
    let id = case.receive("73", FULL_INVOICE).await;
    case.decide(case.decision(id, Approval::Rejected))
        .await
        .unwrap();
    case.tell(older).await;
    let ours = case.decided(id).await;
    assert_eq!(
        (
            ours.approval(),
            ours.decided_by.as_str(),
            ours.postman_waiting
        ),
        (Approval::Rejected, "anna", false)
    );

    // A person changes their mind here, and somebody decides there after that.
    case.decide(case.decision(id, Approval::Approved))
        .await
        .unwrap();
    case.tell(newer).await;
    let theirs = case.decided(id).await;
    assert_eq!(
        (
            theirs.approval(),
            theirs.decided_at.as_str(),
            theirs.postman_waiting
        ),
        (Approval::Rejected, "2099-01-01T10:00:00Z", false)
    );
    assert!(theirs.decided_by.is_empty());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_link_deleted_after_the_approval_is_told_until_somebody_approves_again(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.table(
        YEAR,
        "Bills",
        &[("Number", "text"), ("Document", "link(received_invoices)")],
    )
    .await;
    let id = case.receive("73", FULL_INVOICE).await;
    let row = text(case.read(id).await.items[0].row);
    let bill = case
        .insert(YEAR, "Bills", &[("Number", "1"), ("Document", &row)])
        .await;
    let approve = || api::DecideReceivedInvoiceRequest {
        with_open_items: false,
        ..case.decision(id, Approval::Approved)
    };
    let approved = case.decide(approve()).await.unwrap();
    assert!(!summary(&approved).changed_since_decision);
    let decision = summary(&approved).decision.clone();
    // One more link takes nothing away.
    let second = case
        .insert(YEAR, "Bills", &[("Number", "2"), ("Document", &row)])
        .await;
    assert!(!summary(&case.read(id).await).changed_since_decision);

    case.delete("Bills", bill).await;
    let changed = case.read(id).await;
    assert!(summary(&changed).changed_since_decision);
    assert_eq!(
        (&summary(&changed).decision, progress(&changed)),
        (&decision, (1, 1))
    );
    let again = case.decide(approve()).await.unwrap();
    assert!(!summary(&again).changed_since_decision);
    assert_eq!(summary(&again).decision, decision);

    // Nothing is linked any more, and it stays approved.
    case.delete("Bills", second).await;
    let empty = case.read(id).await;
    assert!(summary(&empty).changed_since_decision);
    assert_eq!(
        (&summary(&empty).decision, progress(&empty)),
        (&decision, (0, 1))
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_superadmin_decides_and_a_postman_without_answers_does_not_matter(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.tables().await;
    let id = case.receive("73", FULL_INVOICE).await;
    let input = case.decision(id, Approval::Approved);
    let decided = case
        .server
        .decide_received_invoice(request(case.root, input))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        summary(&decided).decision.as_ref().unwrap().decided_by,
        "root"
    );

    // A postman that passes on no answers. The decision is as good, only the
    // supplier can not be told through it, and the person hears that first.
    let other = case
        .receive("74", &FULL_INVOICE.replace("INV-7", "INV-8"))
        .await;
    sqlx::query("UPDATE einvoicing_channels SET protocol = 'sapi_sk'")
        .execute(&pool)
        .await
        .unwrap();
    let told = api::DecideReceivedInvoiceRequest {
        tell_supplier: message(api::AnswerStatus::Accepted),
        ..case.decision(other, Approval::Approved)
    };
    let error = case.decide(told).await.unwrap_err();
    assert_eq!(
        (error.code(), key(&error)),
        (Code::FailedPrecondition, "server-checklist-tell")
    );
    assert!(summary(&case.read(other).await).decision.is_none());
    let checklist = case
        .decide(case.decision(other, Approval::Approved))
        .await
        .unwrap();
    let decision = summary(&checklist).decision.as_ref().unwrap();
    assert_eq!(
        (decision.approval(), decision.postman_waiting),
        (Approval::Approved, false)
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn two_people_decide_one_after_the_other(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.tables().await;
    let id = case.receive("73", FULL_INVOICE).await;
    let approve = || case.decide(case.decision(id, Approval::Approved));
    let (first, second) = tokio::join!(approve(), approve());
    let (first, second) = (first.unwrap(), second.unwrap());
    // Both see the same one decision.
    assert_eq!(summary(&first).decision, summary(&second).decision);
    let entries: i32 = sqlx::query_scalar(
        "SELECT jsonb_array_length(journal->'entries') FROM einvoicing_invoice_answers",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(entries, 1);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_late_warning_is_found_for_a_document_no_connection_takes(pool: PgPool) {
    use common::proto::kompress::common::{
        provider_warning::Code as Warned, record_warning::Kind as Warning,
    };
    fn warns(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path != "/api/v1/inbox/73" {
            return waits(path, body);
        }
        ok(json!({"id": 73, "warnings": [{"code": "iban_changed", "message": "…5671"}]}))
    }
    fn gone(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path == "/api/v1/inbox/73" {
            (StatusCode::NOT_FOUND, "{}".into())
        } else {
            waits(path, body)
        }
    }
    fn changed(document: &api::ReceivedDocument) -> bool {
        document.warnings.iter().any(|warning| {
            matches!(&warning.kind, Some(Warning::ProviderWarning(warning)) if warning.code() == Warned::IbanChanged)
        })
    }
    let case = Case::new(&pool).await;
    case.tables().await;
    // Only invoices are taken by a connection.
    case.connect("380").await;
    let id = case.receive("73", FULL_CREDIT_NOTE).await;
    let ask = async |actor: Uuid, postman: Reply| {
        let answer = case
            .server
            .recheck_received_invoice(request(actor, case.asked(id).document.unwrap()));
        IPOSTAR_TRANSPORT
            .scope(postman, answer)
            .await
            .map(|response| response.into_inner())
    };
    let before = case.read(id).await;
    assert!(!before.can_create_missing);
    // Nobody hears of a postman that can not be reached, and nothing changes.
    assert!(!changed(&ask(case.anna, silent).await.unwrap()));
    assert_eq!(case.read(id).await, before);

    // Approved before the answer came. The person has to see it all the same.
    case.decide(case.decision(id, Approval::Approved))
        .await
        .unwrap();
    let table: i64 =
        sqlx::query_scalar("SELECT id FROM table_definitions WHERE table_name = 'e_inbox'")
            .fetch_one(&pool)
            .await
            .unwrap();
    let mut listener = sqlx::postgres::PgListener::connect_with(&pool)
        .await
        .unwrap();
    listener.listen("kompress_record_change").await.unwrap();
    let document = ask(case.anna, warns).await.unwrap();
    assert!(changed(&document));
    assert_eq!(
        document.checklist.unwrap().decision.unwrap().approval(),
        Approval::Approved
    );
    // An open window reads again by itself.
    let announced =
        async { while listener.recv().await.unwrap().payload() != format!("{table}:{id}") {} };
    tokio::time::timeout(std::time::Duration::from_secs(5), announced)
        .await
        .unwrap();
    drop(listener);
    assert!(changed(case.read(id).await.document.as_ref().unwrap()));
    let input = api::ListReceivedDocumentsRequest {
        profile_name: SHARED.into(),
        view: api::InboxView::Approved.into(),
        year: YEAR.into(),
        ..Default::default()
    };
    let page = case
        .server
        .list_received_documents(request(case.anna, input))
        .await
        .unwrap()
        .into_inner();
    assert!(page.documents.len() == 1 && changed(&page.documents[0]));

    // Neither a silent postman nor one that lost the document takes it back,
    // also when the document never got into the received tables.
    sqlx::query("UPDATE e_inbox SET import_id = NULL, import_error = 'unknown type'")
        .execute(&pool)
        .await
        .unwrap();
    for postman in [silent as Reply, gone] {
        assert!(changed(&ask(case.anna, postman).await.unwrap()));
    }

    // Whoever may read the checklist may ask, and nobody else.
    let inbox = rbac::table_object(SHARED, "e_inbox");
    role(&case.db, "checklist_reader", &[(&inbox, "read")]).await;
    role(&case.db, "checklist_stranger", &[]).await;
    let reader = user(&case.db, "reader", "checklist_reader").await;
    let stranger = user(&case.db, "stranger", "checklist_stranger").await;
    assert!(changed(&ask(reader, warns).await.unwrap()));
    assert_eq!(
        ask(stranger, nobody).await.unwrap_err().code(),
        Code::PermissionDenied
    );
}

fn json_of(body: Option<&str>) -> serde_json::Value {
    serde_json::from_str(body.unwrap()).unwrap()
}

/// It takes a decision only together with its message.
fn sends(path: &str, body: Option<&str>) -> (StatusCode, String) {
    let approval = match path {
        "/api/v1/inbox/73/approve" => "approved",
        "/api/v1/inbox/73/reject" => "rejected",
        _ => return waits(path, body),
    };
    assert_eq!(json_of(body)["notify_supplier"], true);
    ok(json!({
        "id": 73, "approval": approval, "approvalBy": "owner (API)", "approvalAt": "2026-12-05T10:00:00Z",
        "response": {"status": "SENT", "id": 88}
    }))
}

fn because(reason: api::AnswerReason) -> Option<api::InvoiceAnswer> {
    Some(api::InvoiceAnswer {
        status: api::AnswerStatus::Rejected.into(),
        reason_code: Some(reason.into()),
        reason: "Please correct it.".into(),
    })
}

impl Case {
    /// The last message about the document, as the page shows it.
    async fn latest(&self, id: i64) -> Option<(api::AnswerStatus, api::AnswerDelivery)> {
        let document = self.read(id).await.document.unwrap();
        let latest = document.answer_summary.unwrap().latest?;
        assert!(!latest.decision_only);
        Some((latest.answer.as_ref().unwrap().status(), latest.delivery()))
    }

    async fn waiting(&self) -> Option<answers::decide::Message> {
        let message: Option<sqlx::types::Json<answers::decide::Message>> =
            sqlx::query_scalar("SELECT message FROM einvoicing_received_decisions")
                .fetch_one(self.db.pool())
                .await
                .unwrap();
        message.map(|message| message.0)
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_promise_to_pay_never_goes_out_against_a_newer_rejection(pool: PgPool) {
    // Eva rejected on the website while iPoštár could not be reached from here.
    fn rejected(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path == "/api/v1/inbox" {
            listed("rejected", Some("2099-01-01T10:00:00Z"))
        } else {
            waits(path, body)
        }
    }
    let case = Case::new(&pool).await;
    case.tables().await;
    let id = case.receive("73", FULL_INVOICE).await;
    let promise = api::DecideReceivedInvoiceRequest {
        tell_supplier: message(api::AnswerStatus::Accepted),
        ..case.decision(id, Approval::Approved)
    };
    case.decide(promise).await.unwrap();
    case.tell(silent).await;
    case.later().await;
    case.tell(rejected).await;
    let theirs = case.decided(id).await;
    assert_eq!(
        (theirs.approval(), theirs.postman_waiting),
        (Approval::Rejected, false)
    );
    // The person hears that the promise never went out.
    assert_eq!(
        case.latest(id).await,
        Some((api::AnswerStatus::Accepted, api::AnswerDelivery::NotSent))
    );
    assert!(case.waiting().await.is_none());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_new_decision_replaces_the_message_a_round_already_holds(pool: PgPool) {
    static SENT: AtomicU32 = AtomicU32::new(0);
    fn counted(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path == "/api/v1/inbox/73/reject" {
            // The corrected reason, not the first one.
            assert_eq!(json_of(body)["reason_code"], "QTY");
            SENT.fetch_add(1, SeqCst);
        }
        sends(path, body)
    }
    let case = Case::new(&pool).await;
    case.tables().await;
    let id = case.receive("73", FULL_INVOICE).await;
    let document = case.asked(id).document.unwrap();
    let decide = async |approval: Approval, message: Option<api::InvoiceAnswer>| {
        let input = api::DecideReceivedInvoiceRequest {
            tell_supplier: message,
            ..case.decision(id, approval)
        };
        case.decide(input).await.unwrap();
        let entry: Option<Uuid> =
            sqlx::query_scalar("SELECT entry FROM einvoicing_received_decisions")
                .fetch_one(&pool)
                .await
                .unwrap();
        (entry, case.waiting().await)
    };
    // What a round has read just before the next decision.
    let (approval, promise) =
        decide(Approval::Approved, message(api::AnswerStatus::Accepted)).await;
    let (rejection, price) = decide(Approval::Rejected, because(api::AnswerReason::Price)).await;
    let old = answers::decide::tell(&case.db, &document, approval, promise);
    IPOSTAR_TRANSPORT.scope(waits, old).await.unwrap();
    assert!(case.waiting().await.is_some());
    // The same rejection with another reason. The first one never goes out.
    decide(Approval::Rejected, because(api::AnswerReason::Quantity)).await;
    let old = answers::decide::tell(&case.db, &document, rejection, price);
    assert!(IPOSTAR_TRANSPORT.scope(waits, old).await.is_err());
    case.tell(counted).await;
    assert_eq!(SENT.load(SeqCst), 1);
    assert_eq!(
        case.latest(id).await,
        Some((api::AnswerStatus::Rejected, api::AnswerDelivery::Sent))
    );
    let view = IPOSTAR_TRANSPORT
        .scope(silent, answers::open(&case.db, &document, true, None))
        .await
        .unwrap();
    let messages = view
        .history
        .iter()
        .filter(|entry| !entry.decision_only)
        .map(|entry| entry.delivery());
    // Only the promise is told as not sent, a corrected text is none.
    assert_eq!(
        messages.collect::<Vec<_>>(),
        [api::AnswerDelivery::NotSent, api::AnswerDelivery::Sent]
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_message_about_a_lost_document_is_told_as_not_sent(pool: PgPool) {
    fn gone(path: &str, body: Option<&str>) -> (StatusCode, String) {
        match path {
            "/api/v1/inbox" => ok(json!({"documents": []})),
            "/api/v1/inbox/73" | "/api/v1/inbox/73/responses" => {
                (StatusCode::NOT_FOUND, "{}".into())
            }
            _ => waits(path, body),
        }
    }
    let case = Case::new(&pool).await;
    case.tables().await;
    let id = case.receive("73", FULL_INVOICE).await;
    let input = api::DecideReceivedInvoiceRequest {
        tell_supplier: because(api::AnswerReason::Price),
        ..case.decision(id, Approval::Rejected)
    };
    case.decide(input).await.unwrap();
    case.tell(gone).await;
    assert_eq!(
        case.latest(id).await,
        Some((api::AnswerStatus::Rejected, api::AnswerDelivery::NotFound))
    );
    let decision = case.decided(id).await;
    assert_eq!(
        (decision.approval(), decision.postman_waiting),
        (Approval::Rejected, false)
    );
    assert!(decision.postman_refused.contains("may not see it"));

    // Perhaps only the key could not see it. Another one asks again, about the
    // decision and never about the message.
    let channel: i64 = sqlx::query_scalar("SELECT channel_id FROM e_inbox")
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut connection = case.db.acquire().await.unwrap();
    telling::ask_again(&mut connection, channel).await.unwrap();
    drop(connection);
    case.tell(takes).await;
    let decision = case.decided(id).await;
    assert!(decision.postman_refused.is_empty() && !decision.postman_waiting);
    assert_eq!(
        case.latest(id).await,
        Some((api::AnswerStatus::Rejected, api::AnswerDelivery::NotFound))
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn telling_the_supplier_later_changes_nothing_about_the_approval(pool: PgPool) {
    fn approved(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path == "/api/v1/inbox" {
            listed("approved", Some("2026-12-02T10:00:00Z"))
        } else {
            sends(path, body)
        }
    }
    // Perhaps iPoštár takes no second approval.
    fn refuses(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path == "/api/v1/inbox/73/approve" {
            (StatusCode::CONFLICT, "{}".into())
        } else {
            approved(path, body)
        }
    }
    let case = Case::new(&pool).await;
    case.table(
        YEAR,
        "Bills",
        &[("Number", "text"), ("Document", "link(received_invoices)")],
    )
    .await;
    let id = case.receive("73", FULL_INVOICE).await;
    let row = text(case.read(id).await.items[0].row);
    let bill = case
        .insert(YEAR, "Bills", &[("Number", "1"), ("Document", &row)])
        .await;
    let input = api::DecideReceivedInvoiceRequest {
        note: "Checked with Eva".into(),
        ..case.decision(id, Approval::Approved)
    };
    case.decide(input).await.unwrap();
    case.tell(takes).await;
    let before = case.decided(id).await;
    assert_eq!(
        (before.decided_by.as_str(), before.note.as_str()),
        ("anna", "Checked with Eva")
    );
    case.delete("Bills", bill).await;

    let tell = || api::DecideReceivedInvoiceRequest {
        tell_supplier: message(api::AnswerStatus::Accepted),
        ..case.decision(id, Approval::Approved)
    };
    for (postman, delivery) in [
        (refuses as Reply, api::AnswerDelivery::NotSent),
        (approved as Reply, api::AnswerDelivery::Sent),
    ] {
        case.decide(tell()).await.unwrap();
        case.tell(postman).await;
        assert_eq!(
            case.latest(id).await,
            Some((api::AnswerStatus::Accepted, delivery))
        );
        let checklist = case.read(id).await;
        assert_eq!(summary(&checklist).decision.as_ref(), Some(&before));
        // Whoever only tells the supplier did not look at the links.
        assert!(summary(&checklist).changed_since_decision);
    }
    // It went out, so one more click sends nothing.
    case.decide(tell()).await.unwrap();
    case.tell(nobody).await;
    // The time iPoštár tells for it now is no other decision either.
    let document = case.asked(id).document.unwrap();
    fn later(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path == "/api/v1/inbox" {
            listed("approved", Some("2026-12-05T10:00:07Z"))
        } else {
            waits(path, body)
        }
    }
    IPOSTAR_TRANSPORT
        .scope(later, answers::open(&case.db, &document, true, None))
        .await
        .unwrap();
    assert_eq!(case.decided(id).await, before);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_look_at_the_account_nobody_answered_is_made_up_for_later(pool: PgPool) {
    use crate::modules::einvoicing::postman::inbox::{background::Failures, warnings};
    use common::proto::kompress::common::record_warning::Kind as Warning;
    fn warns(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path != "/api/v1/inbox/73" {
            return waits(path, body);
        }
        ok(json!({"id": 73, "warnings": [{"code": "iban_changed", "message": "…5671"}]}))
    }
    let case = Case::new(&pool).await;
    case.tables().await;
    let id = case.receive("73", FULL_INVOICE).await;
    // Long after the looks that were planned at the arrival.
    sqlx::query(
        "UPDATE e_inbox SET settled_at = settled_at - INTERVAL '30 days', warnings_due = NULL",
    )
    .execute(&pool)
    .await
    .unwrap();
    let asked = case.asked(id).document.unwrap();
    let answer = case
        .server
        .recheck_received_invoice(request(case.anna, asked));
    let document = IPOSTAR_TRANSPORT
        .scope(silent, answer)
        .await
        .unwrap()
        .into_inner();
    // The person can read that nobody knows.
    assert!(
        matches!(document.warnings[..], [ref warning] if matches!(warning.kind, Some(Warning::UncheckedWarnings(_))))
    );
    assert!(case.read(id).await.document.unwrap().warnings.is_empty());

    // The background asks again, also after a restart, and only until it knows.
    let collect = async |postman: Reply| {
        IPOSTAR_TRANSPORT
            .scope(
                postman,
                warnings::collect(&case.db, &mut Failures::default()),
            )
            .await
            .unwrap();
    };
    collect(silent).await;
    collect(warns).await;
    let document = case.read(id).await.document.unwrap();
    assert!(
        matches!(document.warnings[..], [ref warning] if matches!(warning.kind, Some(Warning::ProviderWarning(_))))
    );
    collect(nobody).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn the_accounts_a_person_confirmed_stay_with_the_approval(pool: PgPool) {
    const ACCOUNT: &str = "SK3112000000198742637541";
    fn approved_there(path: &str, body: Option<&str>) -> (StatusCode, String) {
        if path == "/api/v1/inbox" {
            listed("approved", Some("2099-01-01T10:00:00Z"))
        } else {
            waits(path, body)
        }
    }
    let case = Case::new(&pool).await;
    case.tables().await;
    let id = case.receive("73", FULL_INVOICE).await;
    let with = |approval: Approval, ibans: &[&str]| api::DecideReceivedInvoiceRequest {
        verified_ibans: ibans.iter().map(|iban| iban.to_string()).collect(),
        ..case.decision(id, approval)
    };
    // Only an account of this document can be confirmed, and only by approving.
    let error = case
        .decide(with(
            Approval::Approved,
            &[ACCOUNT, "SK0000000000000000000001"],
        ))
        .await
        .unwrap_err();
    assert_eq!(
        (error.code(), key(&error)),
        (Code::FailedPrecondition, "server-checklist-account")
    );
    assert_eq!(
        case.decide(with(Approval::Rejected, &[ACCOUNT]))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    assert!(summary(&case.read(id).await).decision.is_none());

    let first = api::DecideReceivedInvoiceRequest {
        note: "Checked".into(),
        ..with(Approval::Approved, &[])
    };
    case.decide(first).await.unwrap();
    let without = case.decided(id).await;
    assert!(without.verified_ibans.is_empty());
    // Confirming it later is a new decision, and any spelling will do.
    case.decide(with(Approval::Approved, &["sk31 1200 0000 1987 4263 7541"]))
        .await
        .unwrap();
    let confirmed = case.decided(id).await;
    assert_eq!(confirmed.verified_ibans, [ACCOUNT]);
    assert_eq!(confirmed.note, "Checked");
    assert_ne!(confirmed.decided_at, without.decided_at);
    // The answer of iPoštár names neither the person nor the accounts, and one
    // more click without them takes nothing away.
    case.tell(takes).await;
    case.decide(with(Approval::Approved, &[])).await.unwrap();
    let told = api::LocalDecision {
        postman_waiting: false,
        ..confirmed
    };
    assert_eq!(case.decided(id).await, told);
    let input = api::ListReceivedDocumentsRequest {
        profile_name: SHARED.into(),
        ..Default::default()
    };
    let page = case
        .server
        .list_received_documents(request(case.anna, input))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        page.documents[0].checklist.as_ref().unwrap().decision,
        Some(told)
    );

    // An approval made there has none, because nobody could confirm them.
    case.decide(with(Approval::Rejected, &[])).await.unwrap();
    case.tell(approved_there).await;
    let theirs = case.decided(id).await;
    assert!(theirs.approval() == Approval::Approved && theirs.verified_ibans.is_empty());
}
