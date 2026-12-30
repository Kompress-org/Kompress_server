//! One invoice keeps one key until iPoštár clearly refuses it.

use super::super::{type_over, values};
use super::*;
use common::proto::kompress::tables_data::RecordDelivery;
use reqwest::StatusCode;

fn answer(path: &str, status: StatusCode, submission: &str) -> (StatusCode, String) {
    match path {
        "/api/v1/account" => (StatusCode::OK, r#"{"dic":"1234567890","sandbox":true}"#.into()),
        "/api/v1/validate" => (StatusCode::OK, r#"{"valid":true,"errors":0,"issues":[]}"#.into()),
        "/api/v1/invoices" => (status, submission.into()),
        _ => panic!("Unexpected request {path}"),
    }
}

fn lost(path: &str, _: Option<&str>) -> (StatusCode, String) {
    answer(path, StatusCode::INTERNAL_SERVER_ERROR, "{}")
}

fn no_credit(path: &str, _: Option<&str>) -> (StatusCode, String) {
    answer(path, StatusCode::PAYMENT_REQUIRED, "{}")
}

fn invalid(path: &str, _: Option<&str>) -> (StatusCode, String) {
    answer(path, StatusCode::UNPROCESSABLE_ENTITY, "{}")
}

fn accepted(path: &str, _: Option<&str>) -> (StatusCode, String) {
    answer(path, StatusCode::ACCEPTED, r#"{"id":27,"invoiceRef":"KEY-1","status":"QUEUED","sandbox":true}"#)
}

/// The refusal comes before the submission itself.
fn busy(path: &str, _: Option<&str>) -> (StatusCode, String) {
    match path {
        "/api/v1/validate" => (StatusCode::SERVICE_UNAVAILABLE, "{}".into()),
        "/api/v1/invoices" => panic!("Nothing may be submitted"),
        _ => answer(path, StatusCode::OK, "{}"),
    }
}

#[sqlx::test(migrations = false)]
async fn a_second_key_needs_a_clear_refusal_or_a_new_number(pool: sqlx::PgPool) {
    use api::DeliveryStatus::{Failed, Rejected, Submitted};

    let (db, actor) = profile(&pool).await;
    if crate::auth::rbac::init_rbac(&pool).await.is_err() {
        crate::auth::rbac::reload(&pool).await.unwrap();
    }
    let sender = "0245:1234567890";
    configure(&db, sender, "fixture").await;
    let date = today();
    let doc = invoice(&db, sender, sender, "KEY-1", date, Case::Single, invoices::Validator::Fixture).await;
    let request = api::CheckDocumentRequest {
        profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: doc.id,
    };
    let check = || super::super::local_gate::fixture_check(&db, &request, Some(actor), date);
    let send = async |respond: fn(&str, Option<&str>) -> (StatusCode, String)| {
        digital_postman::IPOSTAR_TRANSPORT.scope(respond, service::send_document(&db, &api::SendDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: doc.id,
            xml_sha256: doc.check.xml_sha256.clone(),
            ..Default::default()
        }, Some(actor), date)).await.unwrap()
    };
    let listed = async || {
        crate::modules::einvoicing::prepared::page(&db, crate::auth::rbac::SUPERADMIN, &api::ListPreparedInvoicesRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), before_id: 0,
        }).await.unwrap().invoices.into_iter().map(|invoice| invoice.number).collect::<Vec<_>>()
    };
    assert_eq!(listed().await, ["KEY-1"]);

    // The lost answer keeps its key through every reply that does not prove
    // these bytes were refused. Only the refusal of the invoice frees it.
    for (respond, status) in [
        (lost as fn(&str, Option<&str>) -> (StatusCode, String), Failed),
        (no_credit, Failed), (invalid, Rejected), (accepted, Submitted),
    ] {
        assert_eq!(send(respond).await.delivery.unwrap().status(), status);
    }
    let keys: Vec<Uuid> = sqlx::query_scalar("SELECT idempotency_key FROM einvoicing_deliveries ORDER BY id")
        .fetch_all(&pool).await.unwrap();
    assert_eq!(keys.len(), 4);
    assert!(keys[0] == keys[1] && keys[1] == keys[2]);
    assert_ne!(keys[2], keys[3]);
    let blocked = send(accepted).await;
    assert!(blocked.delivery.is_none() && blocked.check.unwrap().already_sent);
    assert!(listed().await.is_empty());

    // Tested in the sandbox was handed over too.
    let (schema, channel) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
    let id = sqlx::query_scalar("SELECT max(id) FROM einvoicing_deliveries").fetch_one(&pool).await.unwrap();
    let settled = postman::apply_test_transfer(&db, PROFILE, schema, &channel, id,
        digital_postman::TransferStatus::Sent, true, None, false).await.unwrap();
    storage::settle_submission(&db, PROFILE, None, id, settled).await;
    let tested = check().await.unwrap();
    assert!(tested.already_sent && !tested.can_send);
    assert!(tested.issues.iter().any(|issue| issue.message == crate::i18n::text("server-invoice-tested-number")));
    assert!(send(accepted).await.delivery.is_none());
    assert!(listed().await.is_empty());

    let revision = values(&db, PROFILE, "einvoices", doc.id, &["row_revision"]).await[0].parse().unwrap();
    crate::tables_data::unfreeze_row(&db, PROFILE, "einvoices", doc.id, revision, Some(actor), "").await.unwrap();
    type_over(&db, "einvoices", doc.id, &[("Number", "KEY-2")]).await;
    assert_eq!(listed().await, ["KEY-2"]);
    let renumbered = check().await.unwrap();
    assert!(renumbered.can_send && !renumbered.already_sent);
}

#[sqlx::test(migrations = false)]
async fn an_interrupted_send_stays_out_of_manual_issuance_and_keeps_its_key(pool: sqlx::PgPool) {
    let (db, actor) = profile(&pool).await;
    if crate::auth::rbac::init_rbac(&pool).await.is_err() {
        crate::auth::rbac::reload(&pool).await.unwrap();
    }
    let sender = "0245:1234567890";
    configure(&db, sender, "fixture").await;
    let date = today();
    let doc = invoice(&db, sender, sender, "KEY-3", date, Case::Single, invoices::Validator::Fixture).await;
    let fresh = invoice(&db, sender, sender, "KEY-4", date, Case::Single, invoices::Validator::Fixture).await;
    let request = api::CheckDocumentRequest {
        profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: doc.id,
    };
    let send = async |record_id: i64, xml_sha256: &str, respond: fn(&str, Option<&str>) -> (StatusCode, String)| {
        digital_postman::IPOSTAR_TRANSPORT.scope(respond, service::send_document(&db, &api::SendDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id, xml_sha256: xml_sha256.into(),
            ..Default::default()
        }, Some(actor), date)).await.unwrap()
    };
    let listed = async || {
        crate::modules::einvoicing::prepared::page(&db, crate::auth::rbac::SUPERADMIN, &api::ListPreparedInvoicesRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), before_id: 0,
        }).await.unwrap().invoices.into_iter().map(|invoice| invoice.number).collect::<Vec<_>>()
    };

    // This server still works on it, so nobody else can send it.
    let reservation = service::reserve_for_test(&db, PROFILE, CHANNEL, doc.id, true).await;
    assert_eq!(listed().await, ["KEY-4"]);
    assert!(send(doc.id, &doc.check.xml_sha256, accepted).await.delivery.is_none());

    // A restart ends the work and leaves only the saved reservation.
    let key = reservation.key;
    drop(reservation);
    // A list read neither releases the reservation nor offers manual issuance.
    assert_eq!(listed().await, ["KEY-4"]);
    storage::release_abandoned(&db, PROFILE).await;
    assert_eq!(listed().await, ["KEY-4"]);
    let checked = super::super::local_gate::fixture_check(&db, &request, Some(actor), date).await.unwrap();
    assert!(checked.can_send);
    assert_eq!(checked.delivery_state(), RecordDelivery::SendAgain);
    let uncertain = crate::i18n::text("server-postman-uncertain");
    let history = service::list_deliveries(&db, PROFILE, CHANNEL, doc.id).await.unwrap();
    assert_eq!(history[0].submission_advice, uncertain);
    // After a change of the postman nobody can send it again, so nothing says so.
    for (disabled, advice) in [(true, ""), (false, uncertain.as_str())] {
        sqlx::query("UPDATE einvoicing_channels SET disabled = $1").bind(disabled).execute(&pool).await.unwrap();
        let history = service::list_deliveries(&db, PROFILE, CHANNEL, doc.id).await.unwrap();
        assert_eq!(history[0].submission_advice, advice);
    }

    // The same refusal says more about an invoice nobody has seen yet.
    let stopped = send(doc.id, &doc.check.xml_sha256, busy).await;
    assert!(stopped.delivery.is_none() && stopped.check.unwrap().can_send);
    assert!(stopped.problem.unwrap().message.starts_with(&uncertain));
    let stopped = send(fresh.id, &fresh.check.xml_sha256, busy).await;
    assert!(stopped.delivery.is_none() && stopped.check.unwrap().can_send);
    assert!(stopped.problem.unwrap().message.starts_with(&crate::i18n::text("server-postman-not-sent")));

    let sent = send(doc.id, &doc.check.xml_sha256, |path, _| {
        answer(path, StatusCode::ACCEPTED, r#"{"id":28,"invoiceRef":"KEY-3","status":"QUEUED","sandbox":true}"#)
    }).await.delivery.unwrap();
    assert_eq!((sent.status(), sent.submission_key), (api::DeliveryStatus::Submitted, key.to_string()));
}
