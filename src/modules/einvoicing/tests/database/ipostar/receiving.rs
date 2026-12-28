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
