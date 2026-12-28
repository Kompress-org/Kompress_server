//! Received invoices come by themselves, page after page.

use super::*;
use postman::inbox::background::{Failures, collect};
use reqwest::StatusCode;
use std::sync::atomic::{AtomicUsize, Ordering};

static PAGES: AtomicUsize = AtomicUsize::new(0);

fn reply(path: &str, _: Option<&str>) -> (StatusCode, String) {
    let listed = |id: u32, more: bool, cursor: &str| format!(
        r#"{{"documents":[{{"id":{id},"updated_at":"2026-12-01T10:00:0{}Z","warnings":[]}}],"hasMore":{more},"nextCursor":"{cursor}"}}"#,
        id - 73,
    );
    let body = match path {
        "/api/v1/account" => r#"{"dic":"2020654321","sandbox":true}"#.into(),
        "/api/v1/inbox" => match PAGES.fetch_add(1, Ordering::SeqCst) {
            0 => listed(73, true, "a"),
            1 => listed(74, true, "b"),
            2 => return (StatusCode::BAD_GATEWAY, "{}".into()),
            3 => listed(75, true, "c"),
            4 => listed(76, false, "d"),
            page => panic!("Unexpected page {page}"),
        },
        path if path.ends_with("/evidence") => r#"{"direction":"inbound","sender_id":"0245:2020123456",
            "receiver_id":"0245:2020654321","simulated":true}"#.into(),
        path if path.ends_with("/xml") => super::super::FULL_INVOICE.replace("INV-7", &path.replace('/', "-")),
        _ => panic!("Unexpected request {path}"),
    };
    (StatusCode::OK, body)
}

#[sqlx::test(migrations = false)]
async fn background_and_refresh_take_every_page_and_keep_each_finished_one(pool: sqlx::PgPool) {
    let (db, actor) = profile(&pool).await;
    configure(&db, "0245:2020654321", "ipk_mock_only").await;
    let (indexer, _rx) = tokio::sync::mpsc::channel(64);
    let mut failures = Failures::default();
    let cursor = async || sqlx::query_scalar::<_, Option<String>>("SELECT inbox_cursor FROM einvoicing_channels")
        .fetch_one(&pool).await.unwrap();
    // The third page fails. The two finished ones stay done, and the next
    // look waits instead of asking again at once.
    for _ in 0..2 {
        digital_postman::IPOSTAR_TRANSPORT.scope(reply, collect(&db, &indexer, &mut failures)).await.unwrap();
        assert_eq!(PAGES.load(Ordering::SeqCst), 3);
        assert_eq!(cursor().await.as_deref(), Some("b"));
    }
    let people: Vec<Option<Uuid>> = sqlx::query_scalar("SELECT archived_by FROM legal_archive ORDER BY id")
        .fetch_all(&pool).await.unwrap();
    assert_eq!(people, [None, None]);

    let refreshed = digital_postman::IPOSTAR_TRANSPORT.scope(reply, receive_documents(&db, actor,
        &api::ReceiveDocumentsRequest { profile_name: PROFILE.into(), channel: CHANNEL.into() },
    )).await.unwrap();
    assert_eq!((refreshed.received_count, refreshed.has_more), (2, false));
    assert!(refreshed.failures.is_empty());
    assert_eq!(cursor().await.as_deref(), Some("d"));
    let page = service::list_received(&db, &api::ListReceivedDocumentsRequest {
        profile_name: PROFILE.into(), channel: CHANNEL.into(), ..Default::default()
    }).await.unwrap();
    assert_eq!(page.documents.iter().map(|doc| doc.provider_document_id.as_str()).collect::<Vec<_>>(),
        ["76", "75", "74", "73"]);
}

/// 73 is too large, 74 belongs to another participant, 75 is gone, 76 is fine.
fn lasting(path: &str, _: Option<&str>) -> (StatusCode, String) {
    let evidence = |receiver: &str| format!(
        r#"{{"direction":"inbound","sender_id":"0245:2020123456","receiver_id":"{receiver}","simulated":true}}"#,
    );
    let body = match path {
        "/api/v1/account" => r#"{"dic":"2020654321","sandbox":true}"#.into(),
        "/api/v1/inbox" => r#"{"documents":[
            {"id":73,"updated_at":"2026-12-01T10:00:00Z","received_at":"2026-12-01T09:00:00Z","warnings":[]},
            {"id":74,"updated_at":"2026-12-01T10:00:01Z","warnings":[]},
            {"id":75,"updated_at":"2026-12-01T10:00:02Z","warnings":[]},
            {"id":76,"updated_at":"2026-12-01T10:00:03Z","warnings":[]}
        ],"hasMore":false,"nextCursor":"a"}"#.into(),
        "/api/v1/inbox/73/xml" => format!("<Invoice>{}</Invoice>", " ".repeat(11 * 1024 * 1024)),
        "/api/v1/inbox/74/evidence" => evidence("0245:1111111111"),
        "/api/v1/inbox/75/evidence" => return (StatusCode::NOT_FOUND, "{}".into()),
        path if path.ends_with("/evidence") => evidence("0245:2020654321"),
        "/api/v1/inbox/76/xml" => super::super::FULL_INVOICE.into(),
        _ => panic!("Unexpected request {path}"),
    };
    (StatusCode::OK, body)
}

#[sqlx::test(migrations = false)]
async fn a_document_that_can_not_be_fetched_gets_its_line_and_holds_nothing(pool: sqlx::PgPool) {
    fn repaired(path: &str, body: Option<&str>) -> (StatusCode, String) {
        match path {
            "/api/v1/inbox/73/xml" => (StatusCode::OK, super::super::FULL_INVOICE.replace("INV-7", "INV-73")),
            _ => lasting(path, body),
        }
    }
    let (db, actor) = profile(&pool).await;
    configure(&db, "0245:2020654321", "ipk_mock_only").await;
    let request = api::ReceiveDocumentsRequest { profile_name: PROFILE.into(), channel: CHANNEL.into() };
    let received = digital_postman::IPOSTAR_TRANSPORT.scope(lasting, receive_documents(&db, actor, &request)).await.unwrap();
    assert!(received.failures.is_empty() && received.problem.is_none() && !received.has_more);
    assert_eq!((received.received_count, received.documents.len()), (1, 4));
    let cursor: Option<String> = sqlx::query_scalar("SELECT inbox_cursor FROM einvoicing_channels")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(cursor.as_deref(), Some("a"));

    let list = async || service::list_received(&db, &api::ListReceivedDocumentsRequest {
        profile_name: PROFILE.into(), channel: CHANNEL.into(), ..Default::default()
    }).await.unwrap().documents;
    let rows = list().await;
    assert_eq!(rows.iter().map(|row| (row.provider_document_id.as_str(), row.not_fetched)).collect::<Vec<_>>(),
        [("76", false), ("75", true), ("74", true), ("73", true)]);
    for (row, reason) in rows[1..].iter().zip(["no longer offers", "0245:1111111111", "larger than"]) {
        assert!(row.settled && row.answer_summary.is_none() && row.archive_id.is_none());
        assert!(row.import_error.contains(reason), "{}", row.import_error);
    }
    assert_eq!(rows[3].sender_participant_id, "0245:2020123456");
    assert_eq!(rows[3].received_at, "2026-12-01T09:00:00Z");

    // Trying again completes the same line.
    let (indexer, _rx) = tokio::sync::mpsc::channel(64);
    let writer = crate::modules::xml::Writer { actor, timezone: "Europe/Bratislava".into() };
    let target = api::GetReceivedDocumentRequest {
        profile_name: PROFILE.into(), channel: CHANNEL.into(), id: rows[3].id,
    };
    let again = digital_postman::IPOSTAR_TRANSPORT.scope(repaired, postman::inbox::import_again(&db, &indexer, &writer, &target))
        .await.unwrap();
    assert!(!again.not_fetched && again.archive_id.is_some());
    assert_eq!((again.id, again.document_id.as_str(), again.import_error.contains("larger than")), (rows[3].id, "INV-73", false));
    assert_eq!(list().await.len(), 4);
}

#[sqlx::test(migrations = false)]
async fn a_refused_key_is_shown_until_receiving_works_again(pool: sqlx::PgPool) {
    fn refused(path: &str, _: Option<&str>) -> (StatusCode, String) {
        match path {
            "/api/v1/account" => (StatusCode::UNAUTHORIZED, "{}".into()),
            _ => panic!("Unexpected request {path}"),
        }
    }
    fn empty(path: &str, _: Option<&str>) -> (StatusCode, String) {
        (StatusCode::OK, match path {
            "/api/v1/account" => r#"{"dic":"2020654321","sandbox":true}"#.into(),
            "/api/v1/inbox" => r#"{"documents":[],"hasMore":false,"nextCursor":"a"}"#.into(),
            _ => panic!("Unexpected request {path}"),
        })
    }
    let (db, actor) = profile(&pool).await;
    configure(&db, "0245:2020654321", "ipk_mock_only").await;
    let (indexer, _rx) = tokio::sync::mpsc::channel(64);
    let shown = async || service::list_received(&db, &api::ListReceivedDocumentsRequest {
        profile_name: PROFILE.into(), ..Default::default()
    }).await.unwrap().problem;
    assert!(shown().await.is_none());
    digital_postman::IPOSTAR_TRANSPORT.scope(refused, collect(&db, &indexer, &mut Failures::default())).await.unwrap();
    let first = shown().await.unwrap();
    assert_eq!(first.kind(), api::PostmanProblemKind::Key);
    assert!(!first.since.is_empty() && first.message.contains("API key"));
    // Refresh says the same, and the first failure stays the beginning.
    let request = api::ReceiveDocumentsRequest { profile_name: PROFILE.into(), channel: CHANNEL.into() };
    let refresh = digital_postman::IPOSTAR_TRANSPORT.scope(refused, receive_documents(&db, actor, &request)).await.unwrap();
    assert_eq!(refresh.problem.as_ref(), Some(&first));
    digital_postman::IPOSTAR_TRANSPORT.scope(empty, receive_documents(&db, actor, &request)).await.unwrap();
    assert!(shown().await.is_none());
}
