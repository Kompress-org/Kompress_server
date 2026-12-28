//! Receiving invoices from iPoštár and SAPI-SK providers.

use super::super::{
    CHANNEL, EXPECTED, FORMAT, FULL_CREDIT_NOTE, FULL_INVOICE, MAPPING, PROFILE, access_point, api,
    build_preset, listed, matching_ids, outgoing_sapi_channel, presets, receive_documents,
    sapi_error, sapi_stub, service, setup, storage, values,
};
use crate::db::DatabaseContext;
use crate::modules::einvoicing::postman::inbox::import_again;
use crate::modules::legal_archive;
use crate::modules::xml::Writer;
use digital_postman::IPOSTAR_TRANSPORT;
use reqwest::StatusCode;
use serde_json::{Value, json};
use std::cell::Cell;
use uuid::Uuid;

const MODULES: &[&str] = &["xml", "einvoicing", "legal_archive"];
const SUPPLIER: &str = "0245:2020123456";
const BUYER: &str = "0245:2020654321";
/// The iPoštár document of another participant of the same key.
const STUCK: i64 = 102;

/// The transport shows the stub only the path, not the cursor in the query.
/// So a receive starts after the cursor saved in the channel, and each further
/// listing in the same receive is the next page.
#[derive(Clone, Copy)]
struct Mailbox {
    sandbox: bool,
    documents: i64,
    position: i64,
}

tokio::task_local! {
    static MAILBOX: Cell<Mailbox>;
}

/// Plays iPoštár for the buyer. Documents 1, 2, 3... are listed in the order
/// they changed, 100 on a page.
fn ipostar(path: &str, _: Option<&str>) -> (StatusCode, String) {
    let mailbox = MAILBOX.with(|state| state.get());
    let segments = path
        .trim_start_matches("/api/v1/")
        .split('/')
        .collect::<Vec<_>>();
    let body = match segments.as_slice() {
        ["account"] => json!({"dic": "2020654321", "sandbox": mailbox.sandbox}),
        ["inbox"] => {
            let last = mailbox.documents.min(mailbox.position + 100);
            let page = (mailbox.position + 1..=last)
                .map(|id| {
                    let changed = jiff::Timestamp::from_second(1_800_000_000 + id)
                        .unwrap()
                        .to_string();
                    json!({"id": id, "updated_at": changed})
                })
                .collect::<Vec<_>>();
            MAILBOX.with(|state| {
                state.set(Mailbox {
                    position: last,
                    ..mailbox
                })
            });
            json!({"documents": page, "nextCursor": last.to_string(), "hasMore": last < mailbox.documents})
        }
        ["inbox", id, "evidence"] => {
            let id = id.parse::<i64>().unwrap();
            let receiver = if id == STUCK {
                "0245:1111111111"
            } else {
                BUYER
            };
            json!({"id": id, "direction": "inbound", "sender_id": SUPPLIER, "receiver_id": receiver})
        }
        ["inbox", id, "xml"] => {
            return (
                StatusCode::OK,
                EXPECTED.replace("FA-2027-0001", &format!("FA-{id}")),
            );
        }
        _ => panic!("setup: unexpected request {path}"),
    };
    (StatusCode::OK, body.to_string())
}

async fn ipostar_channel(pool: &sqlx::PgPool) -> (DatabaseContext, Uuid) {
    let (db, writer) = setup(pool, MODULES).await;
    build_preset(&db).await;
    service::put_channel(
        &db,
        api::Channel {
            profile_name: PROFILE.into(),
            name: CHANNEL.into(),
            format: FORMAT.into(),
            mapping: MAPPING.into(),
            protocol: api::Protocol::Ipostar.into(),
            participant_id: BUYER.into(),
            credentials: [("api_key".into(), "ipk_test_fixture".into())].into(),
            ..Default::default()
        },
    )
    .await
    .expect("setup: save the iPoštár channel");
    (db, writer.actor)
}

/// The user's **Receive now**.
async fn receive(
    db: &DatabaseContext,
    actor: Uuid,
) -> Result<api::ReceiveDocumentsResponse, tonic::Status> {
    let request = api::ReceiveDocumentsRequest {
        profile_name: PROFILE.into(),
        channel: CHANNEL.into(),
    };
    receive_documents(db, actor, &request).await
}

/// **Receive now** while iPoštár holds this many documents.
async fn receive_ipostar(
    db: &DatabaseContext,
    actor: Uuid,
    sandbox: bool,
    documents: i64,
) -> Result<api::ReceiveDocumentsResponse, tonic::Status> {
    let saved: Option<String> =
        sqlx::query_scalar("SELECT inbox_cursor FROM einvoicing_channels WHERE name = $1")
            .bind(CHANNEL)
            .fetch_one(db.pool())
            .await
            .expect("setup: read the saved cursor");
    let position = saved.map_or(0, |cursor| {
        cursor.parse::<i64>().expect("setup: a cursor of this stub")
    });
    let mailbox = Cell::new(Mailbox {
        sandbox,
        documents,
        position,
    });
    MAILBOX
        .scope(
            mailbox,
            IPOSTAR_TRANSPORT.scope(ipostar, receive(db, actor)),
        )
        .await
}

/// A channel of a SAPI-SK provider whose inbox holds these documents. Like
/// MRP, it lists a purged document and answers 410 for its content.
async fn sapi_channel(
    pool: &sqlx::PgPool,
    participant: &str,
    documents: Vec<(Value, String)>,
) -> (DatabaseContext, Writer) {
    let (db, writer) = setup(pool, MODULES).await;
    build_preset(&db).await;
    let (endpoint, _) = sapi_stub(Box::new(move |request, before| {
        if request.path == "/sapi/document/receive" {
            let listing = documents
                .iter()
                .map(|(metadata, _)| metadata)
                .collect::<Vec<_>>();
            return (200, json!({"documents": listing}).to_string());
        }
        let id = request.path.trim_start_matches("/sapi/document/receive/");
        match documents
            .iter()
            .find(|(metadata, _)| metadata["documentId"] == id)
        {
            Some((metadata, _)) if metadata["purgedDateTime"].is_string() => {
                sapi_error(410, "VALIDATION", "SAPI-VAL-009", false)
            }
            Some((metadata, xml)) => (
                200,
                json!({"metadata": metadata, "payload": xml, "payloadFormat": "XML"}).to_string(),
            ),
            None => access_point(request, before),
        }
    }))
    .await;
    service::put_channel(
        &db,
        api::Channel {
            participant_id: participant.into(),
            ..outgoing_sapi_channel(endpoint)
        },
    )
    .await
    .expect("setup: save the SAPI-SK channel");
    (db, writer)
}

/// Receives documents that must all be kept, in the order they are listed.
async fn receive_all<const N: usize>(
    db: &DatabaseContext,
    actor: Uuid,
) -> [api::ReceivedDocument; N] {
    let received = receive(db, actor).await.expect("setup: receive");
    assert!(
        received.failures.is_empty(),
        "setup: {:?}",
        received.failures
    );
    received
        .documents
        .try_into()
        .expect("setup: every listed document is kept")
}

/// The document as the user sees it in the inbox.
async fn find(db: &DatabaseContext, provider_id: &str) -> Option<api::ReceivedDocument> {
    let request = api::ListReceivedDocumentsRequest {
        profile_name: PROFILE.into(),
        channel: CHANNEL.into(),
        ..Default::default()
    };
    service::list_received(db, &request)
        .await
        .expect("setup: list the inbox")
        .documents
        .into_iter()
        .find(|document| document.provider_document_id == provider_id)
}

/// Whether the user's **Import again** makes an invoice out of the document.
async fn imports_again(db: &DatabaseContext, writer: &Writer, id: i64) -> bool {
    let (indexer, _receiver) = tokio::sync::mpsc::channel(64);
    let request = api::GetReceivedDocumentRequest {
        profile_name: PROFILE.into(),
        channel: CHANNEL.into(),
        id,
    };
    import_again(db, &indexer, writer, &request)
        .await
        .is_ok_and(|document| document.record_id.is_some())
}

/// RCV-1: one iPoštár document that can never be taken hides every invoice that comes more than 100 changes later.
/// The test leaves open how the document is set aside, and what holds the cursor after a temporary failure.
#[sqlx::test(migrations = false)]
async fn a_document_that_can_never_be_taken_does_not_hide_later_invoices(pool: sqlx::PgPool) {
    let (db, actor) = ipostar_channel(&pool).await;
    // The user received these on other days: the first page, and the 99 changes after the stuck document.
    let (schema_id, channel) = service::load_channel(&db, PROFILE, CHANNEL)
        .await
        .expect("setup: load the channel");
    let mut connection = db.acquire().await.expect("setup: connect");
    for id in (1..=100).chain(STUCK + 1..=STUCK + 99) {
        storage::keep_received(
            &mut connection,
            storage::NewReceived {
                schema_id,
                channel_id: channel.id,
                actor,
                receiver: BUYER,
                provider_document_id: &id.to_string(),
                metadata: &json!({}),
                xml: EXPECTED,
            },
        )
        .await
        .expect("setup: keep an earlier document");
    }
    drop(connection);
    sqlx::query("UPDATE e_inbox SET settled_at = CURRENT_TIMESTAMP WHERE channel_id = $1")
        .bind(channel.id)
        .execute(&pool)
        .await
        .expect("setup: settle the earlier documents");

    // Before the stuck document comes, an invoice on the second page arrives.
    for _ in 0..2 {
        receive_ipostar(&db, actor, false, STUCK - 1)
            .await
            .expect("setup: receive");
    }
    let before = find(&db, "101")
        .await
        .expect("setup: the invoice on the second page is listed");
    assert!(before.record_id.is_some(), "setup: {}", before.import_error);

    let mut failures = Vec::new();
    for _ in 0..5 {
        failures = receive_ipostar(&db, actor, false, STUCK + 100)
            .await
            .expect("setup: receive")
            .failures;
    }
    assert!(
        find(&db, "202")
            .await
            .is_some_and(|invoice| invoice.record_id.is_some()),
        "RCV-1: the cursor must move past document 102, so that invoice 202 arrives. Last failures: {failures:?}"
    );
}

/// RCV-5: an invoice with another amount is reported in the words for a repeated copy, so nobody compares the two.
#[sqlx::test(migrations = false)]
async fn a_different_document_is_not_reported_as_a_repeated_copy(pool: sqlx::PgPool) {
    let (db, writer) = sapi_channel(
        &pool,
        BUYER,
        vec![
            (listed("first"), EXPECTED.into()),
            (listed("copy"), EXPECTED.into()),
            (listed("different"), EXPECTED.replace("184.50", "1184.50")),
        ],
    )
    .await;
    let [first, copy, different]: [_; 3] = receive_all(&db, writer.actor).await;
    assert!(first.record_id.is_some(), "setup: {}", first.import_error);
    assert!(
        copy.record_id.is_some() || !copy.import_error.is_empty(),
        "setup: a repeated copy is imported or refused with a reason"
    );
    assert!(
        different.record_id.is_some() || different.import_error != copy.import_error,
        "RCV-5: the user must be able to tell a different document from a repeated copy: {}",
        different.import_error
    );
}

/// RCV-5: two customers who self-bill us may use the same number on the same day, and the second invoice is refused.
#[sqlx::test(migrations = false)]
async fn self_billed_invoices_of_two_customers_with_one_number_are_both_imported(
    pool: sqlx::PgPool,
) {
    let document = |id: &str, customer: &str| {
        let mut metadata = listed(id);
        metadata["senderParticipantId"] = format!("0245:{customer}").into();
        metadata["receiverParticipantId"] = SUPPLIER.into();
        let xml = EXPECTED
            .replace(
                "urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0",
                presets::SELF_BILLING,
            )
            .replace(
                "urn:fdc:peppol.eu:2017:poacc:billing:01:1.0",
                presets::SELF_BILLING_PROCESS,
            )
            .replace(">380<", ">389<")
            .replace("2020654321", customer);
        (metadata, xml)
    };
    let documents = vec![
        document("first", "2020654321"),
        document("second", "2099999999"),
    ];
    let (db, writer) = sapi_channel(&pool, SUPPLIER, documents).await;
    let [first, second]: [_; 2] = receive_all(&db, writer.actor).await;
    assert!(first.record_id.is_some(), "setup: {}", first.import_error);
    assert!(
        second.record_id.is_some(),
        "RCV-5: the invoice of the second customer must be imported too: {}",
        second.import_error
    );
}

/// RCV-12: a credit note for this year's invoice is linked to last year's invoice with the same number.
#[sqlx::test(migrations = false)]
async fn a_credit_note_is_not_linked_to_an_invoice_with_another_issue_date(pool: sqlx::PgPool) {
    let last_year =
        FULL_INVOICE.replace("<cbc:IssueDate>2027-01-10<", "<cbc:IssueDate>2026-01-10<");
    let for_last_year = FULL_CREDIT_NOTE
        .replace("2027-01-10", "2026-01-10")
        .replace("CN-7", "CN-8");
    let (db, writer) = sapi_channel(
        &pool,
        BUYER,
        vec![
            (listed("invoice"), last_year),
            (listed("for-last-year"), for_last_year),
            (listed("for-this-year"), FULL_CREDIT_NOTE.into()),
        ],
    )
    .await;
    let [invoice, for_last_year, for_this_year]: [_; 3] = receive_all(&db, writer.actor).await;
    let invoice = invoice
        .record_id
        .expect("setup: the invoice is imported")
        .to_string();
    let original = async |note: api::ReceivedDocument| {
        let note = note
            .record_id
            .expect("setup: the credit note is imported")
            .to_string();
        let references = matching_ids(&db, "received_references", "Invoice", &note).await;
        assert_eq!(
            references.len(),
            1,
            "setup: the credit note names one invoice"
        );
        values(
            &db,
            PROFILE,
            "received_references",
            references[0],
            &["Original"],
        )
        .await
        .remove(0)
    };
    assert_eq!(
        original(for_last_year).await,
        invoice,
        "setup: the right number and date find the invoice"
    );
    assert_ne!(
        original(for_this_year).await,
        invoice,
        "RCV-12: a credit note must not be linked to an invoice whose issue date is not the one it names"
    );
}

/// RCV-4: an invoice sent for the supplier by another company is kept, but no button can ever import it.
/// Importing it at once and importing it after the user's **Import again** are both fine here.
#[sqlx::test(migrations = false)]
async fn an_invoice_from_another_network_sender_can_be_imported(pool: sqlx::PgPool) {
    let mut metadata = listed("relayed");
    metadata["senderParticipantId"] = "0245:9999999999".into();
    let (db, writer) = sapi_channel(
        &pool,
        BUYER,
        vec![
            (listed("direct"), EXPECTED.into()),
            (metadata, EXPECTED.replace("FA-2027-0001", "FA-2027-0002")),
        ],
    )
    .await;
    let [direct, relayed]: [_; 2] = receive_all(&db, writer.actor).await;
    assert!(direct.record_id.is_some(), "setup: {}", direct.import_error);
    assert!(
        relayed.record_id.is_some() || imports_again(&db, &writer, relayed.id).await,
        "RCV-4: neither receiving nor Import again makes an invoice out of the document: {}",
        relayed.import_error
    );
}

/// RCV-7: a document whose content the provider has deleted shows an error on every receive, for good.
/// Skipping it and reporting it once are both fine here.
#[sqlx::test(migrations = false)]
async fn a_purged_document_does_not_fail_on_every_receive(pool: sqlx::PgPool) {
    let mut purged = listed("purged");
    purged["purgedDateTime"] = "2026-12-12T02:15:33.000Z".into();
    let (db, writer) = sapi_channel(
        &pool,
        BUYER,
        vec![
            (purged, String::new()),
            (listed("waiting"), EXPECTED.into()),
        ],
    )
    .await;
    receive(&db, writer.actor).await.expect("setup: receive");
    let waiting = find(&db, "waiting")
        .await
        .expect("setup: the other document is kept");
    assert!(
        waiting.record_id.is_some(),
        "setup: {}",
        waiting.import_error
    );
    let again = receive(&db, writer.actor)
        .await
        .expect("setup: receive again");
    assert!(
        again.failures.is_empty(),
        "RCV-7: a purged document must not be asked for and reported again: {:?}",
        again.failures
    );
}

/// RCV-14: a document we kept but did not finish is stuck in the inbox once the provider stops listing it.
/// Finishing it on the next receive and finishing it with **Import again** are both fine here.
#[sqlx::test(migrations = false)]
async fn a_kept_document_can_be_finished_when_the_provider_no_longer_lists_it(pool: sqlx::PgPool) {
    let (db, writer) = sapi_channel(
        &pool,
        BUYER,
        vec![(listed("still-listed"), EXPECTED.into())],
    )
    .await;
    let (schema_id, channel) = service::load_channel(&db, PROFILE, CHANNEL)
        .await
        .expect("setup: load the channel");
    // An earlier receive kept both and stopped before importing and archiving them.
    let mut connection = db.acquire().await.expect("setup: connect");
    for (id, number) in [("still-listed", "FA-2027-0001"), ("gone", "FA-2027-0002")] {
        storage::keep_received(
            &mut connection,
            storage::NewReceived {
                schema_id,
                channel_id: channel.id,
                actor: writer.actor,
                receiver: BUYER,
                provider_document_id: id,
                metadata: &listed(id),
                xml: &EXPECTED.replace("FA-2027-0001", number),
            },
        )
        .await
        .expect("setup: keep a document");
    }
    drop(connection);
    receive(&db, writer.actor).await.expect("setup: receive");
    let finished = find(&db, "still-listed")
        .await
        .expect("setup: the listed document is in the inbox");
    assert!(
        finished.record_id.is_some(),
        "setup: {}",
        finished.import_error
    );
    let gone = find(&db, "gone")
        .await
        .expect("setup: the other document is in the inbox");
    assert!(
        gone.record_id.is_some() || imports_again(&db, &writer, gone.id).await,
        "RCV-14: neither receiving nor Import again finishes a kept document that is no longer listed"
    );
}

/// RCV-11: a test invoice from the sandbox is kept for ten years in the legal archive and looks like a real one.
/// Leaving it out of the archive and marking its entry are both fine here.
#[sqlx::test(migrations = false)]
async fn a_sandbox_invoice_is_not_archived_as_a_real_one(pool: sqlx::PgPool) {
    let (db, actor) = ipostar_channel(&pool).await;
    let received = receive_ipostar(&db, actor, true, 1)
        .await
        .expect("setup: receive");
    assert!(
        received.failures.is_empty(),
        "setup: {:?}",
        received.failures
    );
    let document = find(&db, "1")
        .await
        .expect("setup: the test invoice is in the inbox");
    if let Some(id) = document.archive_id {
        let entry = legal_archive::service::get_entry(&db, PROFILE, id)
            .await
            .expect("setup: read the archive");
        let shown = format!("{} {}", entry.title, entry.metadata_json);
        assert!(
            shown.to_lowercase().contains("sandbox"),
            "RCV-11: the archive must not hold a sandbox invoice without saying so: {shown}"
        );
    }
}

/// RCV-15: after the account goes live, the user is told to check the key and the Peppol ID, which are both right.
/// Any other message, and a channel that simply goes on, are both fine here.
#[sqlx::test(migrations = false)]
async fn going_live_does_not_blame_the_key_and_the_peppol_id(pool: sqlx::PgPool) {
    let (db, actor) = ipostar_channel(&pool).await;
    receive_ipostar(&db, actor, true, 1)
        .await
        .expect("setup: the sandbox account receives");
    // Only the environment of the account changes.
    let live = receive_ipostar(&db, actor, false, 1).await;
    let message = live
        .err()
        .map(|error| error.message().to_string())
        .unwrap_or_default();
    assert_ne!(
        message,
        "The provider could not confirm the same account, environment or document. Check your API key and Peppol ID.",
        "RCV-15: the message must not blame the key and the Peppol ID when the account went live"
    );
}
