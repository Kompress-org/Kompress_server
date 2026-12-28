//! Sending invoices through SAPI-SK providers and iPoštár.

use super::super::*;
use crate::modules::einvoicing::{postman, providers};
use digital_postman::IPOSTAR_TRANSPORT;
use reqwest::StatusCode;

type Transport = fn(&str, Option<&str>) -> (StatusCode, String);

async fn prepared(pool: &sqlx::PgPool, channel: api::Channel) -> DatabaseContext {
    let (db, _) = setup(pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    service::put_channel(&db, channel)
        .await
        .expect("setup: save the channel");
    db
}

/// A complete invoice with this number. Each one has its own row of the same seller.
async fn numbered(db: &DatabaseContext, number: &str) -> i64 {
    let id = fill_invoice(db, PROFILE, "2020123456").await;
    type_over(db, "einvoices", id, &[("Number", number)]).await;
    id
}

/// The user's **Check**.
async fn check(
    db: &DatabaseContext,
    record_id: i64,
) -> Result<api::CheckDocumentResponse, tonic::Status> {
    let request = api::CheckDocumentRequest {
        profile_name: PROFILE.into(),
        channel: CHANNEL.into(),
        record_id,
    };
    local_gate::fixture_check(db, &request, None, date(2027, 1, 10)).await
}

/// The user's **Send**.
async fn send(
    db: &DatabaseContext,
    record_id: i64,
) -> Result<api::SendDocumentResponse, tonic::Status> {
    let request = api::SendDocumentRequest {
        profile_name: PROFILE.into(),
        channel: CHANNEL.into(),
        record_id,
        ..Default::default()
    };
    send_current(db, &request, None, date(2027, 1, 10)).await
}

async fn newest(db: &DatabaseContext, record_id: i64) -> api::Delivery {
    service::list_deliveries(db, PROFILE, CHANNEL, record_id)
        .await
        .expect("setup: list the deliveries")
        .into_iter()
        .next()
        .expect("setup: the invoice has a delivery")
}

fn submissions(seen: &[Seen]) -> usize {
    seen.iter()
        .filter(|request| request.path == "/sapi/document/send")
        .count()
}

/// A SAPI-SK provider that checks and accepts everything.
fn accepting(request: &Seen, earlier: &[Seen]) -> (u16, String) {
    if request.path != "/sapi/document/send" {
        return access_point(request, earlier);
    }
    (
        202,
        format!(
            r#"{{"providerDocumentId":"doc_{}","status":"ACCEPTED"}}"#,
            submissions(earlier)
        ),
    )
}

fn ipostar_channel() -> api::Channel {
    api::Channel {
        protocol: api::Protocol::Ipostar.into(),
        credentials: HashMap::from([("api_key".into(), "ipk_test_fixture".into())]),
        ..outgoing_sapi_channel(String::new())
    }
}

/// Plays iPoštár in production. Document 27 is the invoice of `fill_invoice`,
/// already delivered. Document 1234 is another invoice with the same number.
fn ipostar(path: &str, submission: (StatusCode, &str)) -> (StatusCode, String) {
    let body: String = match path {
        "/api/v1/account" => r#"{"dic":"2020123456","sandbox":false}"#.into(),
        "/api/v1/validate" => r#"{"valid":true,"errors":0,"issues":[]}"#.into(),
        "/api/v1/invoices" => return (submission.0, submission.1.into()),
        "/api/v1/invoices/27" => r#"{"id":27,"status":"SENT","sandbox":false}"#.into(),
        "/api/v1/invoices/27/xml" => EXPECTED.into(),
        "/api/v1/invoices/1234" => r#"{"id":1234,"status":"SENT","sandbox":false}"#.into(),
        "/api/v1/invoices/1234/xml" => EXPECTED.replace("Consulting", "Another service"),
        _ => return (StatusCode::NOT_FOUND, "{}".into()),
    };
    (StatusCode::OK, body)
}

fn takes(path: &str, _: Option<&str>) -> (StatusCode, String) {
    let queued = r#"{"id":27,"invoiceRef":"FA-2027-0001","status":"QUEUED","sandbox":false}"#;
    ipostar(path, (StatusCode::ACCEPTED, queued))
}

/// Checks an invoice and sends it through iPoštár.
async fn sent_to_ipostar(
    pool: &sqlx::PgPool,
    transport: Transport,
) -> (DatabaseContext, i64, api::Delivery) {
    let db = prepared(pool, ipostar_channel()).await;
    let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
    check_for_send(&db, CHANNEL, invoice).await;
    let sent = IPOSTAR_TRANSPORT
        .scope(transport, send(&db, invoice))
        .await
        .expect("setup: send the invoice");
    let delivery = sent.delivery.expect("setup: the invoice reaches iPoštár");
    (db, invoice, delivery)
}

/// Why a new invoice did not get as far as the submission, if it did not. The
/// provider answers the check before the submission with `answer`.
async fn stopped(
    db: &DatabaseContext,
    number: &str,
    answer: (u16, &'static str),
) -> Option<String> {
    let (endpoint, seen) = sapi_stub(Box::new(move |request, earlier| {
        if request.path == "/sapi/document/validate" {
            return (answer.0, answer.1.into());
        }
        accepting(request, earlier)
    }))
    .await;
    service::put_channel(db, outgoing_sapi_channel(endpoint))
        .await
        .expect("setup: change the provider");
    let invoice = numbered(db, number).await;
    check_for_send(db, CHANNEL, invoice).await;
    let result = send(db, invoice).await;
    if submissions(&seen.lock().unwrap()) > 0 {
        return None;
    }
    Some(match result {
        Ok(answer) => format!("{:?}", answer.check.map(|check| check.issues)),
        Err(error) => error.message().to_string(),
    })
}

/// Customers of ePošťák, Fakturix and eFaktura.sk cannot send any invoice. Kompress
/// first asks for a check that these services do not have, or answer in another shape.
/// Sending without that check, reading the other shape and offering the provider for
/// receiving only are all right, so a provider not offered for sending is left out.
#[sqlx::test(migrations = false)]
async fn every_sapi_provider_offered_for_sending_gets_past_the_check(pool: sqlx::PgPool) {
    let db = prepared(&pool, outgoing_sapi_channel(String::new())).await;
    let control = stopped(
        &db,
        "FA-MRP",
        (200, r#"{"valid":true,"errors":null,"warnings":[]}"#),
    )
    .await;
    assert_eq!(control, None, "setup: a provider with the check must work");
    let mut failed = Vec::new();
    for (at, provider) in providers::all().into_iter().enumerate() {
        let sends = provider
            .capabilities
            .contains(&i32::from(api::ProviderCapability::Send));
        if !sends || provider.protocol() != api::Protocol::SapiSk {
            continue;
        }
        // From the published description of each service.
        let answer = match provider.name.as_str() {
            "MRP Digitálny poštár" => continue,
            "eFaktura.sk" => (
                200,
                r#"{"valid":true,"validatorUnavailable":false,"validation":{"ran":true,"valid":true,"errorCount":0,"warningCount":0},"issues":[],"recipient":{"peppolId":"0245:2020654321","found":true}}"#,
            ),
            _ => (404, ""),
        };
        if let Some(reason) = stopped(&db, &format!("FA-{at}"), answer).await {
            failed.push(format!("{}: {reason}", provider.name));
        }
    }
    assert!(
        failed.is_empty(),
        "S1: invoices stopped before the submission: {failed:#?}"
    );
}

/// An invoice that iPoštár already took stays "awaiting delivery" for as long as its
/// channel is switched off, and nothing tells the user that nobody is asking any more.
#[sqlx::test(migrations = false)]
async fn a_submitted_invoice_is_followed_after_its_channel_is_switched_off(pool: sqlx::PgPool) {
    let (db, invoice, delivery) = sent_to_ipostar(&pool, takes).await;
    assert_eq!(
        delivery.status(),
        api::DeliveryStatus::Submitted,
        "setup: {}",
        delivery.response
    );
    // Make the next look at the provider due now.
    sqlx::query("DELETE FROM einvoicing_tracking WHERE delivery_id = $1")
        .bind(delivery.id)
        .execute(&pool)
        .await
        .expect("setup: forget the last look");
    sqlx::query("UPDATE einvoicing_deliveries SET created_at = CURRENT_TIMESTAMP - INTERVAL '1 minute' WHERE id = $1")
        .bind(delivery.id).execute(&pool).await.expect("setup: age the delivery");
    let follow = async |disabled: bool| {
        let channel = api::Channel {
            disabled,
            ..ipostar_channel()
        };
        service::put_channel(&db, channel)
            .await
            .expect("setup: switch the channel");
        IPOSTAR_TRANSPORT
            .scope(takes, postman::poll(&db, &mut Default::default(), false))
            .await
            .expect("setup: follow the deliveries");
        newest(&db, invoice).await.status()
    };
    let while_off = follow(true).await;
    let while_on = follow(false).await;
    assert_eq!(
        while_on,
        api::DeliveryStatus::Accepted,
        "setup: a channel that is on must be followed"
    );
    assert_eq!(
        while_off,
        api::DeliveryStatus::Accepted,
        "S9: the delivered invoice was not followed while its channel was off"
    );
}

/// After a short outage in which the provider refuses the submission and asks to send
/// it again, Send stays closed and each invoice must be settled by hand with evidence.
/// A 503 stores nothing, so both the same key and a new one are right.
#[sqlx::test(migrations = false)]
async fn a_sapi_invoice_can_be_sent_again_after_an_outage(pool: sqlx::PgPool) {
    let (endpoint, seen) = sapi_stub(Box::new(|request, earlier| {
        if request.path == "/sapi/document/send" && submissions(earlier) == 1 {
            return sapi_error(503, "TEMPORARY", "SAPI-TMP-003", true);
        }
        accepting(request, earlier)
    }))
    .await;
    let db = prepared(&pool, outgoing_sapi_channel(endpoint)).await;
    let [usual, refused] = [numbered(&db, "FA-1").await, numbered(&db, "FA-2").await];
    for invoice in [usual, refused] {
        check_for_send(&db, CHANNEL, invoice).await;
        let _ = send(&db, invoice).await;
    }
    assert_eq!(
        newest(&db, usual).await.status(),
        api::DeliveryStatus::Accepted,
        "setup: sending must work"
    );
    assert!(
        submissions(&seen.lock().unwrap()) >= 2,
        "setup: the second invoice must meet the outage"
    );
    let again = check(&db, refused)
        .await
        .expect("setup: check the invoice again");
    let _ = send(&db, refused).await;
    assert_eq!(
        newest(&db, refused).await.status(),
        api::DeliveryStatus::Accepted,
        "S6: the invoice cannot be sent again after a 503: {:?}",
        again.issues,
    );
}

/// When the app closes or the server stops during Send, the invoice stays without an
/// answer and has to be settled by hand, although iPoštár asks to repeat the submission
/// with the same key. Either the background work or another Send may repeat it.
#[sqlx::test(migrations = false)]
async fn an_interrupted_ipostar_submission_is_repeated_with_its_key(pool: sqlx::PgPool) {
    let db = prepared(&pool, ipostar_channel()).await;
    let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
    check_for_send(&db, CHANNEL, invoice).await;
    // What an interrupted Send leaves behind.
    let (id, key) = {
        let reservation = service::reserve_for_test(&db, PROFILE, CHANNEL, invoice, false).await;
        (reservation.id, reservation.key.to_string())
    };
    sqlx::query("UPDATE einvoicing_deliveries SET created_at = CURRENT_TIMESTAMP - INTERVAL '16 minutes' WHERE id = $1")
        .bind(id).execute(&pool).await.expect("setup: age the submission");
    assert_eq!(
        newest(&db, invoice).await.status(),
        api::DeliveryStatus::Pending,
        "setup: the submission has no answer"
    );
    let repeat = async || {
        let _ = IPOSTAR_TRANSPORT
            .scope(takes, async {
                postman::poll(&db, &mut Default::default(), true)
                    .await
                    .expect("setup: run the background work");
                send(&db, invoice).await
            })
            .await;
        let delivery = newest(&db, invoice).await;
        (delivery.provider_document_id, delivery.submission_key)
    };
    let interrupted = repeat().await;
    // A submission recorded as failed can be repeated already.
    sqlx::query(
        "UPDATE einvoicing_deliveries SET status = 'failed' WHERE id = $1 AND status = 'pending'",
    )
    .bind(id)
    .execute(&pool)
    .await
    .expect("setup: record a failure");
    let expected = ("27".to_string(), key);
    assert_eq!(
        repeat().await,
        expected,
        "setup: a failed submission must be repeated with its key"
    );
    assert_eq!(
        interrupted, expected,
        "S8: the interrupted submission was not repeated with its key"
    );
}

/// iPoštár refuses a number that another invoice already used, but the user reads only
/// "HTTP 409: DUPLICATE_INVOICE_REF" and does not learn that the number is the problem.
/// The wording is free, the answer only has to speak about the number.
#[sqlx::test(migrations = false)]
async fn a_used_invoice_number_is_named_as_the_problem(pool: sqlx::PgPool) {
    fn used(path: &str, _: Option<&str>) -> (StatusCode, String) {
        let duplicate =
            r#"{"error":"DUPLICATE_INVOICE_REF","message":"Duplicate invoiceRef","id":1234}"#;
        ipostar(path, (StatusCode::CONFLICT, duplicate))
    }

    let (_, _, delivery) = sent_to_ipostar(&pool, used).await;
    assert_eq!(delivery.http_status, 409, "setup: {}", delivery.response);
    assert!(
        delivery.response.to_lowercase().contains("number"),
        "S11: the answer does not say that the number is used: {}",
        delivery.response,
    );
}

/// iPoštár takes nothing when it answers 429 and the invoice can simply be sent again,
/// but the record says that the delivery outcome is unknown. Any other state is right.
#[sqlx::test(migrations = false)]
async fn a_busy_provider_does_not_leave_the_outcome_unknown(pool: sqlx::PgPool) {
    fn busy(path: &str, _: Option<&str>) -> (StatusCode, String) {
        ipostar(
            path,
            (StatusCode::TOO_MANY_REQUESTS, r#"{"error":"RATE_LIMIT"}"#),
        )
    }

    let (db, invoice, delivery) = sent_to_ipostar(&pool, busy).await;
    assert_eq!(delivery.http_status, 429, "setup: {}", delivery.response);
    let after = check(&db, invoice)
        .await
        .expect("setup: check the invoice again");
    assert!(
        after.can_send,
        "setup: the invoice can be sent again: {:?}",
        after.issues
    );
    assert_ne!(
        after.delivery_state(),
        RecordDelivery::Unknown,
        "S17: a refused submission has a known outcome"
    );
}

/// Two different invoices go out with one number when the own company is in the address
/// book twice. The second may be refused when it is saved, checked or sent.
#[sqlx::test(migrations = false)]
async fn two_invoices_never_go_out_with_one_number(pool: sqlx::PgPool) {
    let (endpoint, seen) = sapi_stub(Box::new(accepting)).await;
    let db = prepared(&pool, outgoing_sapi_channel(endpoint)).await;
    for number in ["FA-1", "FA-2"] {
        let invoice = numbered(&db, number).await;
        check_for_send(&db, CHANNEL, invoice).await;
        send(&db, invoice).await.expect("setup: send the invoice");
        assert_eq!(
            newest(&db, invoice).await.status(),
            api::DeliveryStatus::Accepted,
            "setup: {number} must be sent"
        );
    }
    let repeated = fill_invoice(&db, PROFILE, "2020123456").await;
    if try_type_over(&db, PROFILE, "einvoices", repeated, &[("Number", "FA-1")])
        .await
        .is_ok()
    {
        let _ = check(&db, repeated).await;
        let _ = send(&db, repeated).await;
    }
    assert_eq!(
        submissions(&seen.lock().unwrap()),
        2,
        "S19: a second invoice went out with the number FA-1"
    );
}
