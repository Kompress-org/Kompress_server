//! iPoštár adds some warnings only after it has listed the invoice. The fields
//! are those its sandbox sent on 28 December 2026.

use super::*;
use crate::auth::rbac;
use common::proto::kompress::common::{
    RecordWarning, provider_warning::Code, record_warning::Kind,
};
use digital_postman::IPOSTAR_TRANSPORT;
use postman::inbox::{background::Failures, warnings};
use reqwest::StatusCode;

type Transport = fn(&str, Option<&str>) -> (StatusCode, String);

const ACCOUNT: &str = r#"{"id":7,"name":"Firma s.r.o.","ico":"12345678","dic":"2020654321","ic_dph":null,
    "peppol_id":null,"sandbox":true,"sandbox_account":true}"#;

/// The list has no warning yet. Everything after it has the next cursor.
fn arriving(path: &str, body: Option<&str>) -> (StatusCode, String) {
    assert!(body.is_none());
    let answer = match path {
        "/api/v1/account" => ACCOUNT.into(),
        "/api/v1/inbox" => format!(
            r#"{{"count":1,"documents":[{{"id":73,"sender_id":"0245:2020123456","receiver_id":"0245:2020654321",
                "supplier_name":"Seller s.r.o.","invoice_ref":"INV-7","total_cents":13530,"currency":"EUR","received_at":"{}",
                "read":false,"approval":"pending","approval_at":null,"content_deleted":false,
                "updated_at":"2026-12-28T15:33:04.608Z","warnings":[]}}],"nextCursor":"a","hasMore":false}}"#,
            Timestamp::now(),
        ),
        "/api/v1/inbox/73/evidence" => {
            r#"{"id":73,"direction":"inbound","sender_id":"0245:2020123456",
            "receiver_id":"0245:2020654321","source":"PEPPOL"}"#
                .into()
        }
        "/api/v1/inbox/73/xml" => super::super::FULL_INVOICE.into(),
        _ => panic!("Unexpected request {path}"),
    };
    (StatusCode::OK, answer)
}

/// The detail names neither the approval nor any change.
fn detail(path: &str, warnings: &str) -> (StatusCode, String) {
    let answer = match path {
        "/api/v1/account" => ACCOUNT.into(),
        "/api/v1/inbox/73" => format!(
            r#"{{"id":73,"sender_id":"0245:2020123456","receiver_id":"0245:2020654321","invoice_ref":"INV-7",
                "read":false{warnings},"downloads":[]}}"#
        ),
        _ => panic!("Unexpected request {path}"),
    };
    (StatusCode::OK, answer)
}

fn late(path: &str, _: Option<&str>) -> (StatusCode, String) {
    detail(
        path,
        r#","warnings":[{"code":"iban_changed","message":"…5671"}]"#,
    )
}

fn nothing(path: &str, _: Option<&str>) -> (StatusCode, String) {
    detail(path, r#","warnings":[]"#)
}

fn untold(path: &str, _: Option<&str>) -> (StatusCode, String) {
    detail(path, "")
}

fn down(_: &str, _: Option<&str>) -> (StatusCode, String) {
    (StatusCode::BAD_GATEWAY, "{}".into())
}

/// The account works, only this document cannot be opened.
fn broken(path: &str, body: Option<&str>) -> (StatusCode, String) {
    if path == "/api/v1/account" {
        return detail(path, "");
    }
    down(path, body)
}

fn unasked(path: &str, _: Option<&str>) -> (StatusCode, String) {
    panic!("Nobody should be asked now, not even {path}")
}

fn codes(warnings: &[RecordWarning]) -> Vec<Code> {
    warnings
        .iter()
        .map(|warning| match &warning.kind {
            Some(Kind::ProviderWarning(warning)) => warning.code(),
            other => panic!("Unexpected warning {other:?}"),
        })
        .collect()
}

struct Received {
    db: DatabaseContext,
    table: i64,
    record: i64,
}

impl Received {
    async fn new(pool: &sqlx::PgPool) -> Self {
        let (db, actor) = profile(pool).await;
        configure(&db, "0245:2020654321", "ipk_mock_only").await;
        if rbac::init_rbac(pool).await.is_err() {
            rbac::reload(pool).await.unwrap();
        }
        let request = api::ReceiveDocumentsRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
        };
        let page = IPOSTAR_TRANSPORT
            .scope(arriving, receive_documents(&db, actor, &request))
            .await
            .unwrap();
        assert!(page.failures.is_empty() && page.documents[0].warnings.is_empty());
        let template =
            crate::modules::xml::service::template(&db, PROFILE, received::INVOICE_MAPPING)
                .await
                .unwrap();
        Self {
            table: template.scopes[0].table_id,
            record: page.documents[0].record_id.unwrap(),
            db,
        }
    }

    /// The same warnings on the received line and on its record.
    async fn shown(&self) -> Vec<Code> {
        let request = api::ListReceivedDocumentsRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            ..Default::default()
        };
        let mut page = service::list_received(&self.db, &request).await.unwrap();
        storage::report_links(&self.db, rbac::SUPERADMIN, &mut page.documents)
            .await
            .unwrap();
        let mut tx = self.db.begin().await.unwrap();
        let modules = crate::capabilities::for_table_on(&mut tx, self.table)
            .await
            .unwrap();
        let mut review = modules
            .record_warnings(&mut tx, rbac::SUPERADMIN, self.table, &[self.record])
            .await
            .unwrap();
        assert_eq!(
            review.remove(&self.record).unwrap_or_default(),
            page.documents[0].warnings
        );
        codes(&page.documents[0].warnings)
    }

    async fn pass(&self, minutes: i32) {
        sqlx::query(
            "UPDATE e_inbox SET settled_at = settled_at - make_interval(mins => $1),
                                warnings_due = warnings_due - make_interval(mins => $1)",
        )
        .bind(minutes)
        .execute(&self.db)
        .await
        .unwrap();
    }

    async fn look(&self, transport: Transport, failures: &mut Failures) {
        IPOSTAR_TRANSPORT
            .scope(transport, warnings::collect(&self.db, failures))
            .await
            .unwrap();
    }

    async fn recheck(&self, transport: Transport, role: &str) -> Vec<RecordWarning> {
        let mut tx = self.db.begin().await.unwrap();
        let modules = crate::capabilities::for_table_on(&mut tx, self.table)
            .await
            .unwrap();
        tx.rollback().await.unwrap();
        IPOSTAR_TRANSPORT
            .scope(
                transport,
                modules.recheck_warnings(&self.db, role, self.table, self.record),
            )
            .await
            .unwrap()
    }

    async fn feed(&self) -> (Option<String>, Option<jiff_sqlx::Timestamp>) {
        sqlx::query_as(
            "SELECT c.inbox_cursor, i.provider_updated_at FROM e_inbox i JOIN einvoicing_channels c ON c.id = i.channel_id",
        )
        .fetch_one(&self.db)
        .await
        .unwrap()
    }

    async fn planned(&self) -> bool {
        sqlx::query_scalar("SELECT warnings_due > CURRENT_TIMESTAMP IS TRUE FROM e_inbox")
            .fetch_one(&self.db)
            .await
            .unwrap()
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_warning_that_comes_later_is_found_without_the_cursor(pool: sqlx::PgPool) {
    let invoice = Received::new(&pool).await;
    let feed = invoice.feed().await;
    assert_eq!(feed.0.as_deref(), Some("a"));
    let mut failures = Failures::default();
    invoice.look(unasked, &mut failures).await;

    // The postman is down when the first look comes. It stays due and is not repeated at once.
    invoice.pass(5).await;
    invoice.look(down, &mut failures).await;
    invoice.look(unasked, &mut failures).await;
    assert!(!invoice.planned().await);
    assert!(invoice.shown().await.is_empty());

    // After a restart the plan is still there, also for a postman used before.
    sqlx::query("UPDATE einvoicing_channels SET disabled = TRUE")
        .execute(&pool)
        .await
        .unwrap();
    let mut failures = Failures::default();
    invoice.look(late, &mut failures).await;
    assert_eq!(invoice.shown().await, [Code::IbanChanged]);
    assert!(invoice.planned().await);
    invoice.look(unasked, &mut failures).await;

    // Neither an empty nor an incomplete answer takes a known warning back.
    invoice.pass(240).await;
    invoice.look(nothing, &mut failures).await;
    assert_eq!(invoice.shown().await, [Code::IbanChanged]);
    assert!(!invoice.planned().await);
    invoice.pass(240).await;
    invoice.look(unasked, &mut failures).await;
    assert_eq!(invoice.feed().await, feed);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_document_the_postman_cannot_open_lets_the_others_go_first(pool: sqlx::PgPool) {
    let invoice = Received::new(&pool).await;
    invoice.pass(5).await;
    for transport in [broken as Transport, untold] {
        invoice.look(transport, &mut Failures::default()).await;
        assert!(invoice.planned().await);
        invoice.look(unasked, &mut Failures::default()).await;
        // Also after the last planned look nobody gives up on it.
        invoice.pass(300).await;
    }
    invoice.look(late, &mut Failures::default()).await;
    assert_eq!(invoice.shown().await, [Code::IbanChanged]);
    assert!(!invoice.planned().await);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn the_warnings_are_asked_for_again_right_before_the_invoice_is_taken(pool: sqlx::PgPool) {
    let invoice = Received::new(&pool).await;
    let feed = invoice.feed().await;
    // The invoice came a moment ago, so no warning yet does not mean that there is none.
    for transport in [down as Transport, untold, nothing] {
        let unchecked = invoice.recheck(transport, rbac::SUPERADMIN).await;
        assert!(matches!(
            unchecked[..],
            [RecordWarning {
                kind: Some(Kind::UncheckedWarnings(_))
            }]
        ));
        assert!(invoice.shown().await.is_empty());
    }
    sqlx::query("UPDATE e_inbox SET metadata = jsonb_set(metadata, '{receivedAt}', '\"2026-12-28T08:00:00Z\"')")
        .execute(&pool)
        .await
        .unwrap();
    assert!(invoice.recheck(nothing, rbac::SUPERADMIN).await.is_empty());
    assert!(invoice.recheck(late, rbac::SUPERADMIN).await.is_empty());
    assert_eq!(invoice.shown().await, [Code::IbanChanged]);
    for transport in [nothing as Transport, untold, down] {
        invoice.recheck(transport, rbac::SUPERADMIN).await;
        assert_eq!(invoice.shown().await, [Code::IbanChanged]);
    }
    // The looks planned for later stay, and somebody without the inbox learns nothing.
    assert!(invoice.planned().await);
    assert_eq!(invoice.feed().await, feed);
    assert!(
        invoice
            .recheck(unasked, "no_source_access")
            .await
            .is_empty()
    );
}
