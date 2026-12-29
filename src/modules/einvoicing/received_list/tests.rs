//! What a person finds in the inbox. What the tables of a year still miss is
//! tested with the checklist, in checklist/tests.

use super::*;
use crate::modules::einvoicing::postman::inbox::checkpoint;
use crate::modules::einvoicing::tests::database::ipostar::{PROFILE, configure, profile};
use crate::modules::einvoicing::tests::database::{CHANNEL, FULL_INVOICE};
use digital_postman::{InboxItem, Page};
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

async fn inbox(pool: &PgPool) -> (DatabaseContext, Uuid) {
    let (db, actor) = profile(pool).await;
    configure(&db, "0245:2020654321", "ipk_mock_only").await;
    (db, actor)
}

/// One finished invoice. The sender's participant ID ends with its number at
/// the postman.
async fn keep(
    db: &DatabaseContext,
    actor: Uuid,
    remote: &str,
    supplier: &str,
    number: &str,
    received: &str,
) {
    let (schema, channel) = service::load_channel(db, PROFILE, CHANNEL).await.unwrap();
    let mut tx = db.begin().await.unwrap();
    storage::keep_received(&mut tx, storage::NewReceived {
        schema_id: schema, channel_id: channel.id, actor, receiver: &channel.participant_id, provider_document_id: remote,
        metadata: &json!({ "receivedAt": received, "senderParticipantId": format!("0245:20201234{remote:0>2}") }),
        xml: &FULL_INVOICE.replace("Seller s.r.o.", supplier).replace("INV-7", number),
    }).await.unwrap();
    sqlx::query(
        "UPDATE e_inbox SET settled_at = CURRENT_TIMESTAMP WHERE provider_document_id = $1",
    )
    .bind(remote)
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
}

fn asked() -> api::ListReceivedDocumentsRequest {
    api::ListReceivedDocumentsRequest {
        profile_name: PROFILE.into(),
        ..Default::default()
    }
}

async fn read(
    db: &DatabaseContext,
    timezone: &str,
    request: &api::ListReceivedDocumentsRequest,
) -> (Vec<String>, api::ListReceivedDocumentsResponse) {
    let page = page(db, timezone, request).await.unwrap();
    (
        page.documents
            .iter()
            .map(|document| document.provider_document_id.clone())
            .collect(),
        page,
    )
}

#[sqlx::test(migrations = false)]
async fn search_ignores_accents_and_capitals_and_takes_every_sign_literally(pool: PgPool) {
    let (db, actor) = inbox(&pool).await;
    let day = "2026-12-01T10:00:00Z";
    keep(&db, actor, "1", "Železiarne Košice a.s.", "FA_100%", day).await;
    keep(&db, actor, "2", "Zelenina Nitra s.r.o.", "FA-1001", day).await;
    keep(&db, actor, "3", "Łódź Ørsted", "X-3", day).await;
    let cases: [(&str, &[&str]); 13] = [
        ("zeleziarne", &["1"]),
        ("ŽELEZIARNE KOŠICE", &["1"]),
        ("  kosice ", &["1"]),
        ("zele", &["2", "1"]),
        ("lodz ørsted", &["3"]),
        ("fa_100%", &["1"]),
        ("%", &["1"]),
        ("_", &["1"]),
        ("fa-1001", &["2"]),
        ("0245:2020123403", &["3"]),
        ("zelezo", &[]),
        ("\\", &[]),
        ("", &["3", "2", "1"]),
    ];
    // Documents whose details are still to be filled are found the same way.
    for _ in 0..2 {
        for (text, expected) in cases {
            let (found, page) = read(
                &db,
                "UTC",
                &api::ListReceivedDocumentsRequest {
                    text: text.into(),
                    ..asked()
                },
            )
            .await;
            assert_eq!(found, expected, "{text}");
            assert_eq!(page.counts.unwrap().all as usize, expected.len(), "{text}");
        }
        sqlx::query("DELETE FROM einvoicing_received_details")
            .execute(&pool)
            .await
            .unwrap();
    }
}

#[sqlx::test(migrations = false)]
async fn a_filter_holds_on_every_page_and_only_the_first_one_counts(pool: PgPool) {
    let (db, actor) = inbox(&pool).await;
    for number in 1..=9 {
        let supplier = if number % 2 == 1 {
            "Železiarne"
        } else {
            "Zelenina"
        };
        keep(
            &db,
            actor,
            &number.to_string(),
            supplier,
            &format!("FA-{number}"),
            &format!("2026-12-0{number}T10:00:00Z"),
        )
        .await;
    }
    let mut request = api::ListReceivedDocumentsRequest {
        text: "zeleziarne".into(),
        received_from: "2026-12-02".into(),
        received_to: "2026-12-09".into(),
        page_size: 2,
        ..asked()
    };
    let (first, page) = read(&db, "UTC", &request).await;
    assert_eq!(first, ["9", "7"]);
    assert_eq!(
        page.counts,
        // None of them was taken into the received tables.
        Some(api::InboxCounts {
            all: 4,
            problem: 4,
            ..Default::default()
        })
    );
    request.before_id = page.next_before_id;
    let (second, page) = read(&db, "UTC", &request).await;
    assert_eq!(second, ["5", "3"]);
    assert_eq!((page.counts, page.next_before_id), (None, 0));
}

#[sqlx::test(migrations = false)]
async fn dates_are_whole_days_in_the_time_zone_of_the_persons_profile(pool: PgPool) {
    let (db, actor) = inbox(&pool).await;
    for (remote, received) in [
        ("1", "2026-12-10T22:59:59Z"),
        ("2", "2026-12-10T23:00:00Z"),
        ("3", "2026-12-11T22:59:59Z"),
        ("4", "2026-12-11T23:00:00Z"),
    ] {
        keep(&db, actor, remote, "Supplier", remote, received).await;
    }
    let days = async |timezone: &str, from: &str, to: &str| {
        let request = api::ListReceivedDocumentsRequest {
            received_from: from.into(),
            received_to: to.into(),
            ..asked()
        };
        read(&db, timezone, &request).await.0
    };
    let zone = "Europe/Bratislava";
    assert_eq!(days(zone, "2026-12-11", "2026-12-11").await, ["3", "2"]);
    assert_eq!(days(zone, "2026-12-11", "").await, ["4", "3", "2"]);
    assert_eq!(days(zone, "", "2026-12-11").await, ["3", "2", "1"]);
    assert_eq!(days("UTC", "2026-12-11", "2026-12-11").await, ["4", "3"]);

    // The postman can tell the time of receipt later. The day follows what the list shows.
    let (schema, channel) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
    let listed = Page {
        items: vec![InboxItem {
            download_state: Default::default(),
            warnings: None,
            id: "1".into(),
            approval: None,
            approval_at: None,
            received_at: Some("2026-12-11T10:00:00Z".parse().unwrap()),
            updated_at: Some(jiff::Timestamp::now()),
        }],
        next_cursor: Some("a".into()),
        has_more: false,
    };
    checkpoint(
        &db,
        schema,
        &channel,
        None,
        &listed,
        None,
        &mut Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        days(zone, "2026-12-11", "2026-12-11").await,
        ["3", "2", "1"]
    );
}

#[sqlx::test(migrations = false)]
async fn a_wrong_filter_is_refused_with_its_own_message(pool: PgPool) {
    let (db, _) = inbox(&pool).await;
    let dates = |from: &str, to: &str| api::ListReceivedDocumentsRequest {
        received_from: from.into(),
        received_to: to.into(),
        ..asked()
    };
    for (request, key) in [
        (dates("2026-13-01", ""), "server-inbox-dates"),
        (dates("", "11.12.2026"), "server-inbox-dates"),
        (dates("2026-12-02", "2026-12-01"), "server-inbox-dates"),
        (dates("", "9999-12-31"), "server-inbox-dates"),
        (
            api::ListReceivedDocumentsRequest {
                text: "a\0b".into(),
                ..asked()
            },
            "server-inbox-text",
        ),
        (
            api::ListReceivedDocumentsRequest {
                view: 99,
                ..asked()
            },
            "server-inbox-view",
        ),
        // Nobody can say what is missing without a year.
        (
            api::ListReceivedDocumentsRequest {
                view: InboxView::NotFinished.into(),
                ..asked()
            },
            "server-inbox-year",
        ),
        (
            api::ListReceivedDocumentsRequest {
                view: InboxView::ToApprove.into(),
                year: "  ".into(),
                ..asked()
            },
            "server-inbox-year",
        ),
    ] {
        let error = page(&db, "UTC", &request).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument);
        assert_eq!(error.metadata().get("kompress-message-key").unwrap(), key);
    }
}

#[sqlx::test(migrations = false)]
async fn every_view_holds_as_many_documents_as_it_counts(pool: PgPool) {
    let (db, actor) = inbox(&pool).await;
    for number in 1..=7 {
        keep(
            &db,
            actor,
            &number.to_string(),
            "Supplier",
            &number.to_string(),
            "2026-12-01T10:00:00Z",
        )
        .await;
    }
    let approval = async |remote: &str, approval: api::ProviderApproval| {
        sqlx::query("UPDATE e_inbox SET provider_approval = $2, provider_updated_at = CURRENT_TIMESTAMP WHERE provider_document_id = $1")
            .bind(remote).bind(approval as i32).execute(&pool).await.unwrap();
    };
    for remote in ["1", "3", "5", "6", "7"] {
        approval(remote, api::ProviderApproval::Pending).await;
    }
    approval("2", api::ProviderApproval::Rejected).await;
    approval("4", api::ProviderApproval::Approved).await;
    // 3 waits for the supplier to be told that it is rejected.
    sqlx::query(
        "INSERT INTO einvoicing_invoice_answers (inbox_id, revision, journal)
                 SELECT id, gen_random_uuid(), $1 FROM e_inbox WHERE provider_document_id = '3'",
    )
    .bind(json!({
        "decision": {"approval": "pending"}, "pending_decision": null, "sandbox": true,
        "entries": [{
            "attempt": null, "actor": null, "created_at": "2026-12-01T11:00:00Z",
            "answer": {"status": "RE", "reason": "Wrong price"},
            "receipt": {"delivery": "QUEUED", "id": null, "message_id": null, "retry_after": null},
            "saved_decision": null, "resolution": null
        }]
    }))
    .execute(&pool)
    .await
    .unwrap();
    for (remote, change) in [
        ("5", "fetched = FALSE, import_error = 'too large'"),
        ("6", "settled_at = NULL"),
        ("7", "import_error = 'no mapping'"),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE e_inbox SET {change} WHERE provider_document_id = $1"
        )))
        .bind(remote)
        .execute(&pool)
        .await
        .unwrap();
    }
    // 1 waits for approval at the postman, but it is not in the received tables.
    let views: [(InboxView, &[&str]); 4] = [
        (InboxView::Unspecified, &["7", "6", "5", "4", "3", "2", "1"]),
        (InboxView::Approved, &["4"]),
        (InboxView::Rejected, &["3", "2"]),
        (InboxView::Problem, &["7", "6", "5", "1"]),
    ];
    for (view, expected) in views {
        let (found, page) = read(
            &db,
            "UTC",
            &api::ListReceivedDocumentsRequest {
                view: view.into(),
                ..asked()
            },
        )
        .await;
        assert_eq!(found, expected, "{view:?}");
        // The same for every view, so the tabs do not change with it.
        assert_eq!(
            page.counts,
            Some(api::InboxCounts {
                all: 7,
                approved: 1,
                rejected: 2,
                problem: 4,
                to_approve: None,
                not_finished: None
            })
        );
        for document in page.documents {
            // There is nothing to copy of a document that was never fetched.
            assert_eq!(document.copies.is_empty(), document.not_fetched);
            // The desktop goes by this decision alone.
            let decided = document.checklist.unwrap().decision.map(|decision| decision.approval());
            let expected = match document.provider_document_id.as_str() {
                "4" => Some(api::ProviderApproval::Approved),
                "3" | "2" => Some(api::ProviderApproval::Rejected),
                _ => None,
            };
            assert_eq!(decided, expected);
        }
    }
}

#[sqlx::test(migrations = false)]
async fn a_self_billed_document_shows_and_finds_the_customer(pool: PgPool) {
    let (db, actor) = inbox(&pool).await;
    let (schema, channel) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
    let mut connection = db.acquire().await.unwrap();
    storage::keep_received(
        &mut connection,
        storage::NewReceived {
            schema_id: schema,
            channel_id: channel.id,
            actor,
            receiver: &channel.participant_id,
            provider_document_id: "1",
            metadata: &json!({}),
            xml: &FULL_INVOICE
                .replace("poacc:billing:", "poacc:selfbilling:")
                .replace("TypeCode>380<", "TypeCode>389<"),
        },
    )
    .await
    .unwrap();
    drop(connection);
    let shown = async || {
        let find = async |text: &str| {
            read(
                &db,
                "UTC",
                &api::ListReceivedDocumentsRequest {
                    text: text.into(),
                    ..asked()
                },
            )
            .await
        };
        let (found, page) = find("BUYER").await;
        assert_eq!(found, ["1"]);
        assert_eq!(page.documents[0].supplier_name, "Buyer a.s.");
        assert_eq!(page.documents[0].kind(), ReceivedKind::SelfBilling);
        assert!(find("seller").await.0.is_empty());
    };
    shown().await;
    // The program before kept our own firm, or nothing at all.
    for before in [Some("Seller s.r.o."), None] {
        sqlx::query("DELETE FROM einvoicing_received_details")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("UPDATE e_inbox SET supplier_name = $1, settled_at = CURRENT_TIMESTAMP")
            .bind(before)
            .execute(&pool)
            .await
            .unwrap();
        details::fill(&db).await.unwrap();
        shown().await;
    }
}
