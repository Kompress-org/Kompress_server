//! The files of received documents, with and without their postman.

use super::background::{Failures, copy};
use super::*;
use crate::modules::einvoicing::received_list::details;
use crate::modules::einvoicing::tests::database::ipostar::{PROFILE, configure, profile};
use crate::modules::einvoicing::tests::database::{CHANNEL, FULL_INVOICE, receive_documents};
use crate::modules::einvoicing::{postman, service, storage};
use CopyState::{Saved, Unavailable, Waiting};
use digital_postman::IPOSTAR_TRANSPORT;
use reqwest::StatusCode;
use sqlx::PgPool;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use uuid::Uuid;

type Reply = (StatusCode, String);

const COMPANY: &str = "0245:2020654321";

/// One invoice arrives. A receive that asked for its files would end the test.
fn arriving(path: &str, _: Option<&str>) -> Reply {
    let body = match path {
        "/api/v1/account" => r#"{"dic":"2020654321","sandbox":true}"#,
        "/api/v1/inbox" => {
            r#"{"documents":[{"id":73,"updated_at":"2026-12-01T10:00:00Z","received_at":"2026-12-01T09:00:00Z",
            "warnings":[],"read":false,"downloaded":true}],"hasMore":false,"nextCursor":"a"}"#
        }
        "/api/v1/inbox/73/evidence" => {
            r#"{"id":73,"direction":"inbound","sender_id":"0245:2020123456",
            "receiver_id":"0245:2020654321","simulated":true}"#
        }
        "/api/v1/inbox/73/xml" => FULL_INVOICE,
        _ => panic!("Unexpected request {path}"),
    };
    (StatusCode::OK, body.into())
}

fn serving(path: &str, body: Option<&str>) -> Reply {
    match path {
        "/api/v1/account" => arriving(path, body),
        path if path.ends_with("/pdf") => (StatusCode::OK, format!("%PDF-1.7 {path}")),
        path if path.ends_with("/sbd") => (
            StatusCode::OK,
            format!("<StandardBusinessDocument>{path}</StandardBusinessDocument>"),
        ),
        _ => panic!("Unexpected request {path}"),
    }
}

fn never(path: &str, _: Option<&str>) -> Reply {
    panic!("Unexpected request {path}")
}

async fn received(pool: &PgPool) -> (DatabaseContext, i64) {
    let (db, actor) = profile(pool).await;
    configure(&db, COMPANY, "ipk_mock_only").await;
    let request = api::ReceiveDocumentsRequest {
        profile_name: PROFILE.into(),
        channel: CHANNEL.into(),
    };
    let result = IPOSTAR_TRANSPORT
        .scope(arriving, receive_documents(&db, actor, &request))
        .await
        .unwrap();
    assert!(result.failures.is_empty() && result.problem.is_none() && !result.has_more);
    assert_eq!(result.received_count, 1);
    (db, result.documents[0].id)
}

fn file(id: i64, source: api::PdfSource) -> api::GetInvoicePdfRequest {
    api::GetInvoicePdfRequest {
        profile_name: PROFILE.into(),
        channel: CHANNEL.into(),
        source: source.into(),
        document: Some(api::get_invoice_pdf_request::Document::InboxId(id)),
    }
}

fn target(id: i64) -> api::GetReceivedDocumentRequest {
    api::GetReceivedDocumentRequest {
        profile_name: PROFILE.into(),
        channel: CHANNEL.into(),
        id,
    }
}

fn key(error: &Status) -> &str {
    error
        .metadata()
        .get("kompress-message-key")
        .unwrap()
        .to_str()
        .unwrap()
}

/// The PDF and the envelope of each document, as the list tells them.
async fn states(db: &DatabaseContext) -> Vec<[CopyState; 2]> {
    let page = service::list_received(
        db,
        &api::ListReceivedDocumentsRequest {
            profile_name: PROFILE.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    page.documents
        .iter()
        .map(|document| {
            assert_eq!(
                document
                    .copies
                    .iter()
                    .map(|copy| copy.kind())
                    .collect::<Vec<_>>(),
                KINDS
            );
            [document.copies[0].state(), document.copies[1].state()]
        })
        .collect()
}

#[sqlx::test(migrations = false)]
async fn saved_files_outlive_the_document_the_key_and_the_connection(pool: PgPool) {
    fn gone(path: &str, body: Option<&str>) -> Reply {
        match path {
            "/api/v1/account" => arriving(path, body),
            _ => (StatusCode::NOT_FOUND, "{}".into()),
        }
    }
    fn dead(_: &str, _: Option<&str>) -> Reply {
        (StatusCode::UNAUTHORIZED, "{}".into())
    }
    let (db, id) = received(&pool).await;
    assert_eq!(states(&db).await, [[Waiting; 2]]);
    IPOSTAR_TRANSPORT
        .scope(serving, copy(&db, &mut Failures::default()))
        .await
        .unwrap();
    assert_eq!(states(&db).await, [[Saved; 2]]);

    let read = async || {
        let pdf = postman::pdf::get(&db, &file(id, api::PdfSource::Auto))
            .await
            .unwrap();
        // The desktop refuses a file whose source it did not ask for.
        assert_eq!(pdf.source(), api::PdfSource::Auto);
        assert_eq!(pdf.pdf, b"%PDF-1.7 /api/v1/inbox/73/pdf");
        let envelope = postman::pdf::envelope(&db, &target(id)).await.unwrap();
        assert_eq!(
            envelope.xml,
            "<StandardBusinessDocument>/api/v1/inbox/73/sbd</StandardBusinessDocument>"
        );
        assert_eq!(
            service::get_received(&db, &target(id)).await.unwrap().xml,
            FULL_INVOICE
        );
    };
    for respond in [gone as fn(&str, Option<&str>) -> Reply, dead] {
        IPOSTAR_TRANSPORT.scope(respond, read()).await;
    }

    // The copy belongs to this very connection.
    let mut other = service::list_channels(&db, PROFILE)
        .await
        .unwrap()
        .remove(0);
    other.name = "Other".into();
    other.disabled = true;
    other.credentials.insert("api_key".into(), "second".into());
    service::put_channel(&db, other).await.unwrap();
    let foreign = api::GetInvoicePdfRequest {
        channel: "Other".into(),
        ..file(id, api::PdfSource::Auto)
    };
    let error = IPOSTAR_TRANSPORT
        .scope(never, postman::pdf::get(&db, &foreign))
        .await
        .unwrap_err();
    assert_eq!(key(&error), "server-postman-account");

    sqlx::query("UPDATE einvoicing_channels SET disabled = TRUE, participant_id = '0245:9999999999', credentials = '{}' WHERE name = $1")
        .bind(CHANNEL).execute(&pool).await.unwrap();
    IPOSTAR_TRANSPORT.scope(never, read()).await;
}

#[sqlx::test(migrations = false)]
async fn a_failing_pdf_never_touches_the_receive_and_comes_later(pool: PgPool) {
    static ASKED: AtomicUsize = AtomicUsize::new(0);
    fn broken(path: &str, body: Option<&str>) -> Reply {
        if path.ends_with("/pdf") {
            ASKED.fetch_add(1, Ordering::SeqCst);
            return (StatusCode::SERVICE_UNAVAILABLE, "{}".into());
        }
        serving(path, body)
    }
    let (db, _) = received(&pool).await;
    let mut failures = Failures::default();
    // The second look comes too early for the PDF. The envelope is not held.
    for _ in 0..2 {
        IPOSTAR_TRANSPORT
            .scope(broken, copy(&db, &mut failures))
            .await
            .unwrap();
        assert_eq!(ASKED.load(Ordering::SeqCst), 1);
        assert_eq!(states(&db).await, [[Waiting, Saved]]);
    }
    let (cursor, settled): (Option<String>, bool) = sqlx::query_as(
        "SELECT c.inbox_cursor, i.settled_at IS NOT NULL FROM einvoicing_channels c JOIN e_inbox i ON i.channel_id = c.id",
    ).fetch_one(&pool).await.unwrap();
    assert_eq!((cursor.as_deref(), settled), (Some("a"), true));

    sqlx::query(
        "UPDATE einvoicing_received_copies SET retry_at = CURRENT_TIMESTAMP WHERE content IS NULL",
    )
    .execute(&pool)
    .await
    .unwrap();
    IPOSTAR_TRANSPORT
        .scope(serving, copy(&db, &mut failures))
        .await
        .unwrap();
    assert_eq!(states(&db).await, [[Saved; 2]]);
}

#[sqlx::test(migrations = false)]
async fn a_deleted_document_is_not_asked_for_again_by_itself(pool: PgPool) {
    fn deleted(path: &str, body: Option<&str>) -> Reply {
        match path {
            path if path.ends_with("/pdf") => (StatusCode::NOT_FOUND, "{}".into()),
            path if path.ends_with("/sbd") => (StatusCode::GONE, "{}".into()),
            _ => serving(path, body),
        }
    }
    let (db, id) = received(&pool).await;
    IPOSTAR_TRANSPORT
        .scope(deleted, copy(&db, &mut Failures::default()))
        .await
        .unwrap();
    assert_eq!(states(&db).await, [[Unavailable; 2]]);
    IPOSTAR_TRANSPORT
        .scope(never, copy(&db, &mut Failures::default()))
        .await
        .unwrap();
    assert_eq!(
        service::get_received(&db, &target(id)).await.unwrap().xml,
        FULL_INVOICE
    );
    // A person can still try.
    IPOSTAR_TRANSPORT
        .scope(
            serving,
            postman::pdf::get(&db, &file(id, api::PdfSource::Auto)),
        )
        .await
        .unwrap();
    assert_eq!(states(&db).await, [[Saved, Unavailable]]);
}

/// The postman deleted every document, or the key may not see them.
fn unknown(path: &str, body: Option<&str>) -> Reply {
    match path {
        "/api/v1/account" => arriving(path, body),
        _ => (StatusCode::NOT_FOUND, "{}".into()),
    }
}

#[sqlx::test(migrations = false)]
async fn a_new_key_asks_again_for_files_the_previous_one_could_not_see(pool: PgPool) {
    fn deleted(path: &str, body: Option<&str>) -> Reply {
        if path.ends_with("/sbd") {
            return (StatusCode::GONE, "{}".into());
        }
        unknown(path, body)
    }
    let (db, id) = received(&pool).await;
    for (key, respond) in [
        ("ipk_limited", unknown as fn(&str, Option<&str>) -> Reply),
        ("ipk_limited_too", deleted),
    ] {
        configure(&db, COMPANY, key).await;
        IPOSTAR_TRANSPORT
            .scope(respond, copy(&db, &mut Failures::default()))
            .await
            .unwrap();
        assert_eq!(states(&db).await, [[Unavailable; 2]]);
        IPOSTAR_TRANSPORT
            .scope(never, copy(&db, &mut Failures::default()))
            .await
            .unwrap();
    }

    configure(&db, COMPANY, "ipk_unlimited").await;
    // Nothing is promised before the postman has shown the file.
    assert_eq!(states(&db).await, [[Unavailable; 2]]);
    // An answer that still belongs to the previous key does not count.
    let missing = Refusal::Missing;
    note_failure(&db, id, CopyKind::Pdf, "", missing, Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    // Only what is deleted for good is not asked for again.
    IPOSTAR_TRANSPORT
        .scope(serving, copy(&db, &mut Failures::default()))
        .await
        .unwrap();
    assert_eq!(states(&db).await, [[Saved, Unavailable]]);
}

#[sqlx::test(migrations = false)]
async fn a_missing_file_is_asked_for_again_rarely_and_a_deleted_one_never(pool: PgPool) {
    fn broken(path: &str, body: Option<&str>) -> Reply {
        match path {
            "/api/v1/account" => arriving(path, body),
            _ => (StatusCode::BAD_GATEWAY, "{}".into()),
        }
    }
    fn gone(path: &str, body: Option<&str>) -> Reply {
        match path {
            "/api/v1/account" => arriving(path, body),
            _ => (StatusCode::GONE, "{}".into()),
        }
    }
    let (db, _) = received(&pool).await;
    // In days. None: never again.
    let waits = async || {
        sqlx::query_scalar::<_, Option<i32>>(
            "SELECT round(extract(EPOCH FROM retry_at - CURRENT_TIMESTAMP) / 86400)::INTEGER
             FROM einvoicing_received_copies ORDER BY kind",
        )
        .fetch_all(&pool)
        .await
        .unwrap()
    };
    for (respond, days) in [
        (unknown as fn(&str, Option<&str>) -> Reply, Some(30)),
        (unknown, Some(30)),
        (unknown, Some(30)),
        // Says nothing about the file, so it stays missing.
        (broken, Some(1)),
        (unknown, Some(30)),
        (gone, None),
    ] {
        sqlx::query("UPDATE einvoicing_received_copies SET retry_at = CURRENT_TIMESTAMP")
            .execute(&pool)
            .await
            .unwrap();
        IPOSTAR_TRANSPORT
            .scope(respond, copy(&db, &mut Failures::default()))
            .await
            .unwrap();
        assert_eq!(waits().await, [days; 2]);
        assert_eq!(states(&db).await, [[Unavailable; 2]]);
        IPOSTAR_TRANSPORT
            .scope(never, copy(&db, &mut Failures::default()))
            .await
            .unwrap();
    }
}

#[sqlx::test(migrations = false)]
async fn a_round_asks_for_new_files_first_and_for_few_missing_ones(pool: PgPool) {
    static ASKED: Mutex<Vec<String>> = Mutex::new(Vec::new());
    // The postman has only the documents with a 2 in front.
    fn some(path: &str, body: Option<&str>) -> Reply {
        let Some(file) = path.strip_prefix("/api/v1/inbox/") else {
            return arriving(path, body);
        };
        ASKED.lock().unwrap().push(file.into());
        if file.starts_with('2') {
            serving(path, body)
        } else {
            unknown(path, body)
        }
    }
    let asked = || std::mem::take(&mut *ASKED.lock().unwrap());
    let (db, actor) = profile(&pool).await;
    configure(&db, COMPANY, "ipk_mock_only").await;
    older(
        &db,
        actor,
        &[
            ("11", "2026-01-01T10:00:00Z"),
            ("12", "2026-01-02T10:00:00Z"),
            ("13", "2026-01-03T10:00:00Z"),
        ],
    )
    .await;
    let round = async || {
        IPOSTAR_TRANSPORT
            .scope(some, copy(&db, &mut Failures::default()))
            .await
            .unwrap();
        asked()
    };
    let every = ["11/pdf", "12/pdf", "13/pdf", "11/sbd", "12/sbd", "13/sbd"];
    assert_eq!(round().await, every);

    // A month later all of them are due at once, and one more invoice is here.
    sqlx::query("UPDATE einvoicing_received_copies SET retry_at = CURRENT_TIMESTAMP")
        .execute(&pool)
        .await
        .unwrap();
    older(&db, actor, &[("21", "2026-02-01T10:00:00Z")]).await;
    assert_eq!(
        round().await,
        ["21/pdf", "21/sbd", "11/pdf", "12/pdf", "13/pdf", "11/sbd"]
    );
    assert_eq!(round().await, ["12/sbd", "13/sbd"]);
    assert!(round().await.is_empty());

    // Nobody knows yet what a new key can see, so it is asked about all of them
    // at once. A file that was never asked for still comes first.
    configure(&db, COMPANY, "ipk_new").await;
    older(&db, actor, &[("22", "2026-03-01T10:00:00Z")]).await;
    let mut expected = vec!["22/pdf", "22/sbd"];
    expected.extend(every);
    assert_eq!(round().await, expected);
    assert!(round().await.is_empty());
    // What it could not see either is repeated as slowly as before.
    sqlx::query("UPDATE einvoicing_received_copies SET retry_at = CURRENT_TIMESTAMP")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(round().await, every[..4]);
}

/// Finished long ago, before there were details and copies.
async fn older(db: &DatabaseContext, actor: Uuid, documents: &[(&str, &str)]) {
    let (schema, channel) = service::load_channel(db, PROFILE, CHANNEL).await.unwrap();
    let mut connection = db.acquire().await.unwrap();
    for (remote, received) in documents {
        storage::keep_received(
            &mut connection,
            storage::NewReceived {
                schema_id: schema,
                channel_id: channel.id,
                actor,
                receiver: &channel.participant_id,
                provider_document_id: remote,
                metadata: &serde_json::json!({ "receivedAt": received }),
                xml: FULL_INVOICE,
            },
        )
        .await
        .unwrap();
    }
    sqlx::query("UPDATE e_inbox SET settled_at = CURRENT_TIMESTAMP - INTERVAL '30 days'")
        .execute(&mut *connection)
        .await
        .unwrap();
    sqlx::query("DELETE FROM einvoicing_received_details")
        .execute(&mut *connection)
        .await
        .unwrap();
}

#[sqlx::test(migrations = false)]
async fn older_documents_are_copied_oldest_first_until_the_postman_wants_a_pause(pool: PgPool) {
    static ASKED: Mutex<Vec<String>> = Mutex::new(Vec::new());
    fn busy(path: &str, body: Option<&str>) -> Reply {
        if path == "/api/v1/account" {
            return arriving(path, body);
        }
        let mut asked = ASKED.lock().unwrap();
        asked.push(path.trim_start_matches("/api/v1/inbox/").into());
        if asked.len() == 3 {
            return (StatusCode::TOO_MANY_REQUESTS, "{}".into());
        }
        serving(path, body)
    }
    let (db, actor) = profile(&pool).await;
    configure(&db, COMPANY, "ipk_mock_only").await;
    older(
        &db,
        actor,
        &[
            ("30", "2026-03-01T10:00:00Z"),
            ("10", "2026-01-01T10:00:00Z"),
            ("20", "2026-02-01T10:00:00Z"),
        ],
    )
    .await;
    IPOSTAR_TRANSPORT
        .scope(never, details::fill(&db))
        .await
        .unwrap();
    let page = service::list_received(
        &db,
        &api::ListReceivedDocumentsRequest {
            profile_name: PROFILE.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(page.documents.len(), 3);
    for document in &page.documents {
        assert_eq!(document.kind(), api::ReceivedKind::Invoice);
        assert_eq!(
            (document.issue_date.as_str(), document.due_date.as_str()),
            ("2027-01-10", "2027-02-10")
        );
        assert_eq!(document.ibans, ["SK3112000000198742637541"]);
    }

    let mut failures = Failures::default();
    for _ in 0..2 {
        IPOSTAR_TRANSPORT
            .scope(busy, copy(&db, &mut failures))
            .await
            .unwrap();
        assert_eq!(*ASKED.lock().unwrap(), ["10/pdf", "20/pdf", "30/pdf"]);
    }
    assert_eq!(
        states(&db).await,
        [[Saved, Waiting], [Saved, Waiting], [Waiting, Waiting]]
    );
    // After the pause it goes on where it stopped.
    IPOSTAR_TRANSPORT
        .scope(busy, copy(&db, &mut Failures::default()))
        .await
        .unwrap();
    assert_eq!(
        ASKED.lock().unwrap()[3..],
        ["30/pdf", "10/sbd", "20/sbd", "30/sbd"]
    );
    assert_eq!(states(&db).await, [[Saved; 2]; 3]);
}

#[sqlx::test(migrations = false)]
async fn a_refused_kind_of_file_does_not_hold_the_other_one(pool: PgPool) {
    static ASKED: Mutex<Vec<String>> = Mutex::new(Vec::new());
    fn refusing(refused: &str, path: &str, body: Option<&str>) -> Reply {
        if let Some(file) = path.strip_prefix("/api/v1/inbox/") {
            ASKED.lock().unwrap().push(file.into());
        }
        if path.ends_with(refused) {
            return (StatusCode::FORBIDDEN, "{}".into());
        }
        serving(path, body)
    }
    fn no_envelope(path: &str, body: Option<&str>) -> Reply {
        refusing("/sbd", path, body)
    }
    fn no_pdf(path: &str, body: Option<&str>) -> Reply {
        refusing("/pdf", path, body)
    }
    let asked = || std::mem::take(&mut *ASKED.lock().unwrap());
    let (db, actor) = profile(&pool).await;
    configure(&db, COMPANY, "ipk_mock_only").await;
    older(&db, actor, &[("10", "2026-01-01T10:00:00Z")]).await;
    let mut failures = Failures::default();
    IPOSTAR_TRANSPORT
        .scope(no_envelope, copy(&db, &mut failures))
        .await
        .unwrap();
    assert_eq!(asked(), ["10/pdf", "10/sbd"]);
    assert_eq!(states(&db).await, [[Saved, Waiting]]);
    // The next invoice comes while the envelopes still wait.
    older(&db, actor, &[("20", "2026-02-01T10:00:00Z")]).await;
    IPOSTAR_TRANSPORT
        .scope(no_envelope, copy(&db, &mut failures))
        .await
        .unwrap();
    assert_eq!(asked(), ["20/pdf"]);
    assert_eq!(states(&db).await, [[Saved, Waiting]; 2]);

    // The same the other way round, already in the round of the refusal.
    sqlx::query("DELETE FROM einvoicing_received_copies")
        .execute(&pool)
        .await
        .unwrap();
    let mut failures = Failures::default();
    for expected in [vec!["10/pdf", "10/sbd", "20/sbd"], vec![]] {
        IPOSTAR_TRANSPORT
            .scope(no_pdf, copy(&db, &mut failures))
            .await
            .unwrap();
        assert_eq!(asked(), expected);
        assert_eq!(states(&db).await, [[Waiting, Saved]; 2]);
    }
    // A saved change of the connection starts over.
    sqlx::query("UPDATE einvoicing_channels SET updated_at = CURRENT_TIMESTAMP")
        .execute(&pool)
        .await
        .unwrap();
    IPOSTAR_TRANSPORT
        .scope(no_envelope, copy(&db, &mut failures))
        .await
        .unwrap();
    assert_eq!(asked(), ["20/pdf"]);
}

#[sqlx::test(migrations = false)]
async fn a_damaged_copy_is_fetched_again_or_refused(pool: PgPool) {
    fn dead(_: &str, _: Option<&str>) -> Reply {
        (StatusCode::UNAUTHORIZED, "{}".into())
    }
    let (db, id) = received(&pool).await;
    IPOSTAR_TRANSPORT
        .scope(serving, copy(&db, &mut Failures::default()))
        .await
        .unwrap();
    sqlx::query("UPDATE einvoicing_received_copies SET content = content || '!'::BYTEA")
        .execute(&pool)
        .await
        .unwrap();
    let open = async || {
        let pdf = postman::pdf::get(&db, &file(id, api::PdfSource::Auto)).await;
        let envelope = postman::pdf::envelope(&db, &target(id)).await;
        [
            pdf.map(|file| file.pdf),
            envelope.map(|file| file.xml.into_bytes()),
        ]
    };
    for respond in [unknown as fn(&str, Option<&str>) -> Reply, dead] {
        for refused in IPOSTAR_TRANSPORT.scope(respond, open()).await {
            assert_eq!(refused.unwrap_err().code(), tonic::Code::DataLoss);
        }
    }
    // The postman still has the files. They replace the damaged ones.
    let whole: [&[u8]; 2] = [
        b"%PDF-1.7 /api/v1/inbox/73/pdf",
        b"<StandardBusinessDocument>/api/v1/inbox/73/sbd</StandardBusinessDocument>",
    ];
    for respond in [serving as fn(&str, Option<&str>) -> Reply, never] {
        let files = IPOSTAR_TRANSPORT.scope(respond, open()).await;
        assert_eq!(files.map(Result::unwrap), whole);
    }
}

#[test]
fn the_stored_xml_tells_whose_pdf_it_is() {
    use PdfSource::{Auto, Embedded, Generated};
    let (own, made) = (
        b"%PDF-1.4 supplier".as_slice(),
        b"%PDF-1.7 template".as_slice(),
    );
    let mut text = data_encoding::BASE64.encode(own);
    text.insert_str(8, "\n        ");
    let xml = FULL_INVOICE.replace("aG91cnMsOAo=", &text);
    assert_eq!(supplier_pdfs(&xml), [own]);
    assert_eq!(source_of(&xml, Auto, own), Some(api::PdfSource::Embedded));
    // The supplier attached another PDF, such as a delivery note.
    assert_eq!(source_of(&xml, Auto, made), Some(api::PdfSource::Generated));
    assert_eq!(
        source_of(&xml, Embedded, own),
        Some(api::PdfSource::Embedded)
    );
    assert_eq!(source_of(&xml, Generated, made), None);
    assert!(supplier_pdfs(FULL_INVOICE).is_empty());
    assert_eq!(
        source_of(FULL_INVOICE, Generated, made),
        Some(api::PdfSource::Generated)
    );
}

#[sqlx::test(migrations = false)]
async fn a_chosen_source_is_never_answered_with_the_other_pdf(pool: PgPool) {
    fn without(path: &str, body: Option<&str>) -> Reply {
        match path {
            "/api/v1/account" => arriving(path, body),
            _ => (StatusCode::NOT_FOUND, "{}".into()),
        }
    }
    let (db, id) = received(&pool).await;
    IPOSTAR_TRANSPORT
        .scope(serving, copy(&db, &mut Failures::default()))
        .await
        .unwrap();
    let generated = IPOSTAR_TRANSPORT
        .scope(
            never,
            postman::pdf::get(&db, &file(id, api::PdfSource::Generated)),
        )
        .await
        .unwrap();
    assert_eq!(generated.source(), api::PdfSource::Generated);
    let error = IPOSTAR_TRANSPORT
        .scope(
            without,
            postman::pdf::get(&db, &file(id, api::PdfSource::Embedded)),
        )
        .await
        .unwrap_err();
    assert_eq!(key(&error), "server-postman-pdf-missing");
    assert_eq!(states(&db).await, [[Saved; 2]]);
}

#[sqlx::test(migrations = false)]
async fn what_a_person_opens_is_kept_once_the_document_is_finished(pool: PgPool) {
    let (db, id) = received(&pool).await;
    let open = async || {
        postman::pdf::get(&db, &file(id, api::PdfSource::Auto))
            .await
            .unwrap();
        postman::pdf::envelope(&db, &target(id)).await.unwrap();
    };
    IPOSTAR_TRANSPORT.scope(serving, open()).await;
    assert_eq!(states(&db).await, [[Saved; 2]]);
    IPOSTAR_TRANSPORT.scope(never, open()).await;
    // A receive that is still to finish the row would find it locked.
    sqlx::query("DELETE FROM einvoicing_received_copies")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE e_inbox SET settled_at = NULL")
        .execute(&pool)
        .await
        .unwrap();
    IPOSTAR_TRANSPORT.scope(serving, open()).await;
    assert_eq!(states(&db).await, [[Waiting; 2]]);
}

#[sqlx::test(migrations = false)]
async fn a_previous_connection_is_asked_only_while_it_can_answer(pool: PgPool) {
    static ASKED: AtomicUsize = AtomicUsize::new(0);
    fn refused(_: &str, _: Option<&str>) -> Reply {
        ASKED.fetch_add(1, Ordering::SeqCst);
        (StatusCode::UNAUTHORIZED, "{}".into())
    }
    let (db, _) = received(&pool).await;
    sqlx::query("UPDATE einvoicing_channels SET disabled = TRUE")
        .execute(&pool)
        .await
        .unwrap();
    let mut failures = Failures::default();
    for _ in 0..2 {
        IPOSTAR_TRANSPORT
            .scope(refused, copy(&db, &mut failures))
            .await
            .unwrap();
        assert_eq!(ASKED.load(Ordering::SeqCst), 1);
        assert_eq!(states(&db).await, [[Waiting; 2]]);
    }
    IPOSTAR_TRANSPORT
        .scope(serving, copy(&db, &mut Failures::default()))
        .await
        .unwrap();
    assert_eq!(states(&db).await, [[Saved; 2]]);
    // Nobody can ask for a try of an account that sends for real now.
    sqlx::query("DELETE FROM einvoicing_received_copies")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE einvoicing_channels SET activated = TRUE")
        .execute(&pool)
        .await
        .unwrap();
    IPOSTAR_TRANSPORT
        .scope(never, copy(&db, &mut Failures::default()))
        .await
        .unwrap();
    assert_eq!(states(&db).await, [[Unavailable; 2]]);
}
