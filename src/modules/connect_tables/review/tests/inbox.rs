//! The received list and the review know the same invoices as waiting.

use super::*;
use crate::{
    auth::rbac,
    db::DatabaseContext,
    modules::{connect_tables::setup, einvoicing::grpc::EinvoicingService, xml},
};
use common::proto::kompress::einvoicing::{
    self as postbox, InboxView, einvoicing_server::Einvoicing,
};
use common::proto::kompress::table_definition as td;
use xml::tests::database::PROFILE;

const RECEIPTS: &str = "receipts";
const CREDITS: &str = "credits";

struct Inbox {
    f: Fixture,
    server: EinvoicingService,
    table: i64,
}

/// Takes the received documents with one of the type codes into a table of
/// its own name.
async fn connect(db: &DatabaseContext, profile: &str, name: &str, codes: [&str; 2]) {
    fixture::table(db, profile, name, &[("Number", "text")]).await;
    let source = serde_json::json!({"name": "received_invoices", "global": true});
    let definition = serde_json::from_value(serde_json::json!({
        "profile": profile, "name": name, "source": source,
        "conditions": [{"column": {"name": "Type code"}, "values": codes}],
        "year_dates": [{"name": "Issue date"}],
        "groups": [{
            "key": "document", "main": "row", "link_back": {"name": "Original"},
            "targets": [{
                "key": "row", "table": {"name": name}, "can_create": true,
                "pairs": [{"column": {"name": "Number"}, "value": {"kind": {"Source": {"table": source, "name": "Number"}}}}]
            }]
        }]
    })).unwrap();
    let mut tx = db.begin().await.unwrap();
    setup::put(&mut tx, definition, "").await.unwrap();
    tx.commit().await.unwrap();
}

impl Inbox {
    /// Two years, each with two connections. A correction (384) fits both.
    async fn new(pool: &PgPool) -> Self {
        let (db, writer) = xml::tests::database::setup(pool, &["connect_tables"]).await;
        setup::tests::import(
            &db,
            "global",
            include_str!("../../../einvoicing/presets/sk_efaktura_peppol_bis3.json").into(),
            writer.actor,
        )
        .await;
        sqlx::query("INSERT INTO schemas (name) VALUES ($1)")
            .bind(OTHER)
            .execute(&db)
            .await
            .unwrap();
        crate::capabilities::runtime::configuration::set_configuration(
            &db,
            td::SetModuleConfigurationRequest {
                scope: Some(td::ModuleScope {
                    target: Some(td::module_scope::Target::ProfileName(OTHER.into())),
                }),
                enabled_modules: vec!["connect_tables".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        for profile in [PROFILE, OTHER] {
            connect(&db, profile, RECEIPTS, ["380", "384"]).await;
            connect(&db, profile, CREDITS, ["381", "384"]).await;
        }
        let actor = fixture::reviewer(&db).await;
        let table = xml::service::template(&db, "global", "Peppol invoice (received)")
            .await
            .unwrap()
            .scopes[0]
            .table_id;
        let (indexer, _) = tokio::sync::mpsc::channel(64);
        let server = EinvoicingService {
            db_pool: db.clone(),
            indexer_tx: indexer.clone(),
        };
        Self {
            f: Fixture {
                api: ReviewService { db, indexer },
                actor,
            },
            server,
            table,
        }
    }

    /// A finished receipt with its record in the received tables.
    async fn receive(&self, number: &str, code: &str, approval: postbox::ProviderApproval) -> i64 {
        self.receive_from(number, code, approval, "2026-12-01").await
    }

    async fn receive_from(
        &self,
        number: &str,
        code: &str,
        approval: postbox::ProviderApproval,
        issued: &str,
    ) -> i64 {
        let record = self
            .f
            .insert(
                "global",
                "received_invoices",
                &[
                    ("Specification ID", text("urn:specification")),
                    ("Business process", text("urn:process")),
                    ("Number", text(number)),
                    ("Seller name", text("Northwind")),
                    ("Seller electronic address", text("SK2020123456")),
                    ("Seller electronic address scheme", text("VAT")),
                    ("Currency code", text("EUR")),
                    ("Type code", text(code)),
                    ("Issue date", Cell::Temporal(issued.into())),
                    ("Tax inclusive total", outgoing::money("10.50")),
                ],
            )
            .await;
        sqlx::query(
            "WITH receipt AS (
                 INSERT INTO xml_imports (schema_id, table_id, mapping_name, outcome, record_id, xml, imported_by)
                 SELECT id, $1, 'Peppol invoice (received)', 'exact', $2, '<Invoice/>', $3 FROM schemas WHERE name = 'global'
                 RETURNING id, schema_id
             )
             INSERT INTO e_inbox (schema_id, channel_id, provider_document_id, provider_approval, provider_updated_at, metadata,
                                  xml, xml_sha256, receiver, invoice_number, import_id, received_by, settled_at)
             SELECT receipt.schema_id, channel.id, $6, $4, CURRENT_TIMESTAMP, '{}', '<Invoice/>', $5, '', $6, receipt.id, $3, CURRENT_TIMESTAMP
             FROM receipt JOIN einvoicing_channels channel ON channel.schema_id = receipt.schema_id",
        ).bind(self.table).bind(record).bind(self.f.actor).bind(approval as i32)
            .bind(crate::digest::sha256_hex(b"<Invoice/>")).bind(number)
            .execute(&self.f.api.db).await.unwrap();
        record
    }

    async fn allow(&self, profile: &str, connection: &str, source: i64) {
        let review = api::ReviewRequest {
            profile: profile.into(),
            connection: connection.into(),
            source,
            ..Default::default()
        };
        let shown = self.f.preview(&review).await.unwrap();
        assert!(shown.complete);
        self.f.allow(&review, &shown).await.unwrap();
    }

    async fn list(
        &self,
        request: postbox::ListReceivedDocumentsRequest,
    ) -> Result<postbox::ListReceivedDocumentsResponse> {
        Ok(self
            .server
            .list_received_documents(request_as(self, request))
            .await?
            .into_inner())
    }

    /// What waiting_only of Connect tables lists.
    async fn sources(&self, profile: &str, connection: &str) -> Vec<i64> {
        let input = api::SourcesRequest {
            profile: profile.into(),
            connection: connection.into(),
            waiting_only: true,
            ..Default::default()
        };
        let sources = self
            .f
            .api
            .list_sources(request(self.f.actor, input))
            .await
            .unwrap()
            .into_inner();
        sources.sources.iter().map(|source| source.id).collect()
    }
}

fn request_as<T>(inbox: &Inbox, input: T) -> tonic::Request<T> {
    request(inbox.f.actor, input)
}

fn waiting(profile: &str, connections: &[&str]) -> postbox::ListReceivedDocumentsRequest {
    postbox::ListReceivedDocumentsRequest {
        profile_name: "global".into(),
        view: InboxView::ToImport.into(),
        review: Some(postbox::ReviewScope {
            profile: profile.into(),
            connections: connections.iter().map(|name| name.to_string()).collect(),
        }),
        ..Default::default()
    }
}

fn records(page: &postbox::ListReceivedDocumentsResponse) -> Vec<i64> {
    page.documents
        .iter()
        .filter_map(|document| document.record_id)
        .collect()
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn the_inbox_and_waiting_only_agree_on_what_is_to_be_imported(pool: PgPool) {
    use postbox::ProviderApproval::{Pending, Rejected, Unspecified};
    let inbox = Inbox::new(&pool).await;
    let first = inbox.receive("Wait-1", "380", Unspecified).await;
    let finished = inbox.receive("Done-2", "380", Unspecified).await;
    let taken = inbox.receive("Taken-3", "380", Unspecified).await;
    let rejected = inbox.receive("Rejected-4", "380", Rejected).await;
    // Not approved yet can still be imported.
    let last = inbox.receive("Wait-5", "380", Pending).await;
    inbox.allow(PROFILE, RECEIPTS, finished).await;
    inbox.allow(OTHER, RECEIPTS, taken).await;
    for profile in [PROFILE, OTHER] {
        let mut expected = inbox.sources(profile, RECEIPTS).await;
        assert_eq!(expected, [last, rejected, first]);
        expected.retain(|record| *record != rejected);
        let page = inbox.list(waiting(profile, &[RECEIPTS])).await.unwrap();
        assert_eq!(records(&page), expected);
        let counts = page.counts.unwrap();
        assert_eq!(
            (
                counts.all,
                counts.to_import,
                counts.rejected,
                counts.to_approve
            ),
            (5, Some(2), 1, 1)
        );
        // The other views count it too, when they are told the review.
        let all = inbox
            .list(postbox::ListReceivedDocumentsRequest {
                view: 0,
                ..waiting(profile, &[RECEIPTS])
            })
            .await
            .unwrap();
        assert_eq!((all.documents.len(), all.counts.unwrap()), (5, counts));
    }

    let mut request = postbox::ListReceivedDocumentsRequest {
        page_size: 1,
        ..waiting(PROFILE, &[RECEIPTS])
    };
    let page = inbox.list(request.clone()).await.unwrap();
    assert_eq!(records(&page), [last]);
    request.before_id = page.next_before_id;
    let page = inbox.list(request).await.unwrap();
    assert_eq!(
        (records(&page), page.next_before_id, page.counts),
        (vec![first], 0, None)
    );
    let found = inbox
        .list(postbox::ListReceivedDocumentsRequest {
            text: "wait-1".into(),
            ..waiting(PROFILE, &[RECEIPTS])
        })
        .await
        .unwrap();
    assert_eq!(
        (records(&found), found.counts.unwrap().to_import),
        (vec![first], Some(1))
    );

    inbox.allow(PROFILE, RECEIPTS, first).await;
    assert_eq!(inbox.sources(PROFILE, RECEIPTS).await, [last, rejected]);
    assert_eq!(
        records(&inbox.list(waiting(PROFILE, &[RECEIPTS])).await.unwrap()),
        [last]
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn several_connections_count_each_waiting_document_once(pool: PgPool) {
    use postbox::ProviderApproval::Unspecified;
    let inbox = Inbox::new(&pool).await;
    let invoice = inbox.receive("Invoice-1", "380", Unspecified).await;
    let credit = inbox.receive("Credit-2", "381", Unspecified).await;
    let both = inbox.receive("Correction-3", "384", Unspecified).await;
    // No connection takes it, so it waits nowhere.
    inbox.receive("Self-billed-4", "389", Unspecified).await;
    assert_eq!(inbox.sources(PROFILE, RECEIPTS).await, [both, invoice]);
    assert_eq!(inbox.sources(PROFILE, CREDITS).await, [both, credit]);
    let all = waiting(PROFILE, &[RECEIPTS, CREDITS]);
    let agrees = async || {
        let mut expected = inbox.sources(PROFILE, RECEIPTS).await;
        expected.extend(inbox.sources(PROFILE, CREDITS).await);
        expected.sort_unstable_by(|a, b| b.cmp(a));
        expected.dedup();
        let page = inbox.list(all.clone()).await.unwrap();
        assert_eq!(records(&page), expected);
        assert_eq!(page.counts.unwrap().to_import, Some(expected.len() as u32));
        expected
    };
    assert_eq!(agrees().await, [both, credit, invoice]);
    let page = inbox
        .list(postbox::ListReceivedDocumentsRequest {
            page_size: 2,
            ..all.clone()
        })
        .await
        .unwrap();
    assert_eq!(records(&page), [both, credit]);
    let page = inbox
        .list(postbox::ListReceivedDocumentsRequest {
            page_size: 2,
            before_id: page.next_before_id,
            ..all.clone()
        })
        .await
        .unwrap();
    assert_eq!((records(&page), page.next_before_id), (vec![invoice], 0));

    // Finished in one connection, the others still wait in theirs.
    inbox.allow(PROFILE, RECEIPTS, invoice).await;
    assert_eq!(agrees().await, [both, credit]);
    inbox.allow(PROFILE, CREDITS, both).await;
    assert!(agrees().await.contains(&credit));
    inbox.allow(PROFILE, CREDITS, credit).await;
    assert!(!agrees().await.contains(&credit));

    // Without a connection there is nothing to wait for.
    let none = waiting(PROFILE, &[]);
    let error = inbox.list(none.clone()).await.unwrap_err();
    assert_eq!(
        error.metadata().get("kompress-message-key").unwrap(),
        "server-inbox-review"
    );
    let listed = inbox
        .list(postbox::ListReceivedDocumentsRequest { view: 0, ..none })
        .await
        .unwrap();
    assert_eq!(
        (listed.documents.len(), listed.counts.unwrap().to_import),
        (4, None)
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn what_belongs_to_a_later_year_waits_in_the_inbox_too(pool: PgPool) {
    use postbox::ProviderApproval::Unspecified;
    let inbox = Inbox::new(&pool).await;
    let years = [(PROFILE, "2026-01-01"), (OTHER, "2027-01-01")];
    fixture::years(&inbox.f.api.db, &years).await;
    let present = inbox.receive_from("This-1", "380", Unspecified, "2026-12-30").await;
    let later = inbox.receive_from("Next-2", "380", Unspecified, "2027-01-05").await;
    let both = inbox.receive_from("Next-3", "384", Unspecified, "2027-01-06").await;
    // The page of the connections leaves them to the year they belong to.
    assert_eq!(inbox.sources(PROFILE, RECEIPTS).await, [present]);
    assert_eq!(inbox.sources(OTHER, RECEIPTS).await, [both, later, present]);

    let all = waiting(PROFILE, &[RECEIPTS, CREDITS]);
    let page = inbox.list(all.clone()).await.unwrap();
    assert_eq!(records(&page), [both, later, present]);
    assert_eq!(page.counts.unwrap().to_import, Some(3));
    // Next invoice goes through the same ones.
    let mut request = postbox::ListReceivedDocumentsRequest {
        page_size: 1,
        ..all.clone()
    };
    for expected in [both, later, present] {
        let page = inbox.list(request.clone()).await.unwrap();
        assert_eq!(records(&page), [expected]);
        request.before_id = page.next_before_id;
    }
    assert_eq!(request.before_id, 0);

    // Taken over in its own year, it waits nowhere.
    inbox.allow(OTHER, RECEIPTS, later).await;
    let page = inbox.list(all).await.unwrap();
    assert_eq!(records(&page), [both, present]);
    assert_eq!(page.counts.unwrap().to_import, Some(2));
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn the_inbox_shows_nothing_new_to_a_person_without_the_right(pool: PgPool) {
    use postbox::get_invoice_pdf_request::Document;
    let inbox = Inbox::new(&pool).await;
    inbox
        .receive("Wait-1", "380", postbox::ProviderApproval::Unspecified)
        .await;
    let db = &inbox.f.api.db;
    let id: i64 = sqlx::query_scalar("SELECT id FROM e_inbox")
        .fetch_one(db)
        .await
        .unwrap();
    let all = || postbox::ListReceivedDocumentsRequest {
        view: 0,
        ..waiting(PROFILE, &[RECEIPTS])
    };
    let missing = |view: InboxView| postbox::ListReceivedDocumentsRequest {
        view: view.into(),
        ..waiting(PROFILE, &[RECEIPTS, "missing"])
    };
    // The right is needed for every connection. Otherwise only their own view is lost.
    assert_eq!(
        inbox
            .list(missing(InboxView::ToImport))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    assert_eq!(
        inbox
            .list(missing(InboxView::Unspecified))
            .await
            .unwrap()
            .counts
            .unwrap()
            .to_import,
        None
    );

    let grant = async |object: Option<String>| {
        sqlx::query(
            "DELETE FROM role_permissions WHERE role = 'accountant' AND object LIKE 'data:%'",
        )
        .execute(db)
        .await
        .unwrap();
        if let Some(object) = object {
            sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, 'read')")
                .bind(object).execute(db).await.unwrap();
        }
        rbac::reload(db).await.unwrap();
    };
    // The inbox alone tells nothing about the received tables and their review.
    grant(Some(rbac::table_object("global", "e_inbox"))).await;
    let seen = inbox.list(all()).await;
    let denied = inbox.list(waiting(PROFILE, &[RECEIPTS])).await;
    grant(None).await;
    let target = postbox::GetReceivedDocumentRequest {
        profile_name: "global".into(),
        id,
        ..Default::default()
    };
    let pdf = postbox::GetInvoicePdfRequest {
        profile_name: "global".into(),
        document: Some(Document::InboxId(id)),
        source: postbox::PdfSource::Auto.into(),
        ..Default::default()
    };
    let refused = [
        inbox.list(all()).await.err(),
        inbox
            .server
            .get_received_document(request_as(&inbox, target.clone()))
            .await
            .err(),
        inbox
            .server
            .get_invoice_pdf(request_as(&inbox, pdf))
            .await
            .err(),
        inbox
            .server
            .get_received_envelope(request_as(&inbox, target.clone()))
            .await
            .err(),
        inbox
            .server
            .get_download_history(request_as(&inbox, target))
            .await
            .err(),
    ];
    grant(Some("data:*".into())).await;

    let seen = seen.unwrap();
    assert_eq!(
        (seen.documents.len(), seen.counts.unwrap().to_import),
        (1, None)
    );
    assert_eq!(denied.unwrap_err().code(), Code::PermissionDenied);
    for error in refused {
        assert_eq!(error.unwrap().code(), Code::PermissionDenied);
    }
}
