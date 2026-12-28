//! The sandbox account of a connection starts to send for real.

use super::*;
use reqwest::StatusCode;

fn answer(path: &str, sandbox: bool) -> (StatusCode, String) {
    match path {
        "/api/v1/account" => (StatusCode::OK, format!(r#"{{"dic":"1234567890","name":"Example","sandbox":{sandbox}}}"#)),
        "/api/v1/inbox" => (StatusCode::OK, r#"{"documents":[],"hasMore":false}"#.into()),
        "/api/v1/validate" => (StatusCode::OK, r#"{"valid":true,"errors":0,"issues":[]}"#.into()),
        "/api/v1/invoices" if sandbox => (StatusCode::ACCEPTED,
            r#"{"id":27,"invoiceRef":"LIVE-1","status":"QUEUED","sandbox":true}"#.into()),
        _ => panic!("Unexpected request {path}"),
    }
}

fn trial(path: &str, _: Option<&str>) -> (StatusCode, String) {
    answer(path, true)
}

fn live(path: &str, _: Option<&str>) -> (StatusCode, String) {
    answer(path, false)
}

#[sqlx::test(migrations = false)]
async fn an_activated_sandbox_account_lets_its_tries_go_and_is_connected_once_more(pool: sqlx::PgPool) {
    let (db, actor) = profile(&pool).await;
    if crate::auth::rbac::init_rbac(&pool).await.is_err() {
        crate::auth::rbac::reload(&pool).await.unwrap();
    }
    let sender = "0245:1234567890";
    configure(&db, sender, "saved").await;
    let date = today();
    let doc = invoice(&db, sender, sender, "LIVE-1", date, Case::Single, invoices::Validator::Fixture).await;
    let send = || service::send_document(&db, &api::SendDocumentRequest {
        profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: doc.id,
        xml_sha256: doc.check.xml_sha256.clone(),
    }, Some(actor), date);
    let sent = digital_postman::IPOSTAR_TRANSPORT.scope(trial, send()).await.unwrap().delivery.unwrap();
    assert_eq!(sent.status(), api::DeliveryStatus::Submitted);

    let (_, old) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
    let mut draft = old.to_proto(PROFILE);
    draft.name = "Real".into();
    draft.credentials.clear();
    let step = || service::connect_channel(&db, draft.clone(), selection(Change::GoLive, old.id, &[old.id]), no_import());
    let early = digital_postman::IPOSTAR_TRANSPORT.scope(trial, step()).await.unwrap_err();
    assert_eq!(early.metadata().get("kompress-message-key").unwrap(), "server-postman-not-activated");

    // Whatever asks first recognises it and lets the open try go.
    let locks = async || sqlx::query_scalar::<_, i64>("SELECT count(*) FROM table_row_locks WHERE owner_module = $1")
        .bind(crate::modules::einvoicing::ID).fetch_one(&pool).await.unwrap();
    assert_eq!(locks().await, 1);
    let tested = digital_postman::IPOSTAR_TRANSPORT.scope(live, service::test_channel(&db, PROFILE, CHANNEL)).await.unwrap_err();
    assert!(postman::is_activation(&tested));
    let history = service::list_deliveries(&db, PROFILE, CHANNEL, doc.id).await.unwrap();
    assert_eq!(history[0].status(), api::DeliveryStatus::Tested);
    assert_eq!(history[0].submission_advice, crate::i18n::text("server-postman-let-go"));
    assert_eq!(locks().await, 0);
    let mut key = old.to_proto(PROFILE);
    key.credentials.insert("api_key".into(), "newer".into());
    let changed = digital_postman::IPOSTAR_TRANSPORT.scope(live, service::connect_channel(
        &db, key, selection(Change::ChangeKey, old.id, &[old.id]), no_import(),
    )).await.unwrap_err();
    assert!(postman::is_activation(&changed));

    let outcome = digital_postman::IPOSTAR_TRANSPORT.scope(live, step()).await.unwrap();
    assert!(matches!(outcome, Outcome::Saved(_)));
    let (schema, real) = service::load_channel(&db, PROFILE, "Real").await.unwrap();
    assert!(!real.disabled && real.credentials == old.credentials && real.participant_id == old.participant_id);
    let accounts = storage::accounts(&mut db.acquire().await.unwrap(), schema, false).await.unwrap();
    let account = |id: i64| accounts.iter().find(|(channel, _)| channel.id == id).unwrap();
    assert!(account(old.id).0.disabled && account(old.id).1.activated);
    assert_eq!(account(old.id).1.environment(), api::ProviderEnvironment::Sandbox);
    assert_eq!(account(real.id).1.environment(), api::ProviderEnvironment::Production);
    // The try issued nothing, so the invoice can go out for real.
    let ready = crate::modules::einvoicing::prepared::page(&db, crate::auth::rbac::SUPERADMIN, &api::ListPreparedInvoicesRequest {
        profile_name: PROFILE.into(), channel: "Real".into(), before_id: 0,
    }).await.unwrap().invoices;
    assert_eq!(ready.iter().map(|invoice| invoice.number.as_str()).collect::<Vec<_>>(), ["LIVE-1"]);
}

static ISSUED: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// The account was still a sandbox when it was asked, but not any more when the invoice came.
fn between(path: &str, _: Option<&str>) -> (StatusCode, String) {
    match path {
        "/api/v1/invoices" => (StatusCode::ACCEPTED, r#"{"id":28,"invoiceRef":"LIVE-2","status":"QUEUED","sandbox":false}"#.into()),
        _ => answer(path, true),
    }
}

fn issued(path: &str, _: Option<&str>) -> (StatusCode, String) {
    (StatusCode::OK, match path {
        "/api/v1/invoices/28" => r#"{"id":28,"invoice_ref":"LIVE-2","status":"QUEUED","sandbox":false}"#.into(),
        "/api/v1/invoices/28/xml" => ISSUED.get().unwrap().clone(),
        "/api/v1/invoices/28/evidence" => r#"{"id":28,"direction":"outbound","simulated":false,
            "sender_id":"0245:1234567890","receiver_id":"0245:1234567890"}"#.into(),
        _ => return answer(path, false),
    })
}

#[sqlx::test(migrations = false)]
async fn an_invoice_issued_during_the_activation_is_never_let_go(pool: sqlx::PgPool) {
    let (db, actor) = profile(&pool).await;
    if crate::auth::rbac::init_rbac(&pool).await.is_err() {
        crate::auth::rbac::reload(&pool).await.unwrap();
    }
    let sender = "0245:1234567890";
    configure(&db, sender, "saved").await;
    let date = today();
    let doc = invoice(&db, sender, sender, "LIVE-2", date, Case::Single, invoices::Validator::Fixture).await;
    ISSUED.set(doc.check.xml.clone()).unwrap();
    let sent = digital_postman::IPOSTAR_TRANSPORT.scope(between, service::send_document(&db, &api::SendDocumentRequest {
        profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: doc.id,
        xml_sha256: doc.check.xml_sha256.clone(),
    }, Some(actor), date)).await.unwrap().delivery.unwrap();
    assert_eq!(sent.status(), api::DeliveryStatus::Unconfirmed);

    let test = || digital_postman::IPOSTAR_TRANSPORT.scope(live, service::test_channel(&db, PROFILE, CHANNEL));
    assert!(postman::is_activation(&test().await.unwrap_err()));
    let kept = service::list_deliveries(&db, PROFILE, CHANNEL, doc.id).await.unwrap().remove(0);
    assert_eq!(kept.status(), api::DeliveryStatus::Unconfirmed);
    assert!(kept.can_reconcile && kept.submission_advice.is_empty());

    let (_, old) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
    let draft = api::Channel { name: "Real".into(), credentials: Default::default(), ..old.to_proto(PROFILE) };
    digital_postman::IPOSTAR_TRANSPORT.scope(live, service::connect_channel(
        &db, draft, selection(Change::GoLive, old.id, &[old.id]), no_import(),
    )).await.unwrap();
    // Nothing is left to do with the old connection, and nobody is told to connect it again.
    let over = test().await.unwrap_err();
    assert_eq!(over.message(), crate::i18n::text("server-postman-sandbox-over"));
    let ready = crate::modules::einvoicing::prepared::page(&db, crate::auth::rbac::SUPERADMIN, &api::ListPreparedInvoicesRequest {
        profile_name: PROFILE.into(), channel: "Real".into(), before_id: 0,
    }).await.unwrap().invoices;
    assert!(ready.is_empty());

    // The person finds it at iPoštár. From then on it is a real invoice.
    let mut found = super::super::not_accepted(PROFILE, &kept);
    found.resolution = api::DeliveryResolution::Accepted.into();
    let decided = digital_postman::IPOSTAR_TRANSPORT.scope(issued, service::reconcile_delivery(&db, &found, actor)).await.unwrap();
    assert_eq!((decided.channel.as_str(), decided.status()), ("Real", api::DeliveryStatus::Submitted));
    assert_eq!(decided.tracking.unwrap().environment(), api::ProviderEnvironment::Production);
}
