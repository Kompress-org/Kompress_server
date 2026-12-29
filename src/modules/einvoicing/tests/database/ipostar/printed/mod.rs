//! An invoice made from an order is closed by the company's own PDF, alone or
//! together with the eFaktúra.

use super::super::{try_type_over, values};
use super::*;
use crate::auth::rbac;
use crate::documents::{self, DocumentFormat, DocumentTemplateVersionInput};
use crate::modules::einvoicing::{grpc::EinvoicingService, printed};
use crate::table_definition as definitions;
use api::einvoicing_server::Einvoicing;
use common::proto::kompress::{
    document_data as docs, table_definition as td, tables_data::GetTableDataRequest,
};
use reqwest::StatusCode;
use tonic::{Code, Request, Status};

const YEAR: &str = "rok_2027";
const NEXT: &str = "rok_2028";
const SENDER: &str = "0245:1234567890";

struct Case {
    db: DatabaseContext,
    service: EinvoicingService,
    actor: Uuid,
    seller: i64,
    customer: i64,
}

/// One order of a year with everything that belongs to it.
#[derive(Clone, Copy)]
struct Order {
    year: &'static str,
    id: i64,
    line: i64,
    posting: i64,
    invoice: i64,
}

fn key(error: &Status) -> &str {
    error
        .metadata()
        .get("kompress-message-key")
        .map_or("", |key| key.to_str().unwrap())
}

async fn person(db: &DatabaseContext, name: &str, grants: &[(&str, &str)]) -> Uuid {
    sqlx::query("INSERT INTO roles (name, kind, built_in) VALUES ($1, 'data', FALSE) ON CONFLICT DO NOTHING")
        .bind(name)
        .execute(db)
        .await
        .unwrap();
    for (object, action) in grants {
        sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING")
            .bind(name).bind(object).bind(action).execute(db).await.unwrap();
    }
    let id = sqlx::query_scalar(
        "INSERT INTO users (username, role, phone_country) VALUES ($1, $1, 'SK') RETURNING id",
    )
    .bind(name)
    .fetch_one(db)
    .await
    .unwrap();
    if rbac::init_rbac(db).await.is_err() {
        rbac::reload(db).await.unwrap();
    }
    id
}

async fn attach(db: &DatabaseContext, year: &str, name: &str, source: &str) -> Result<i64, Status> {
    attach_to(db, "einvoices", year, name, source).await
}

async fn attach_to(
    db: &DatabaseContext,
    root: &str,
    year: &str,
    name: &str,
    source: &str,
) -> Result<i64, Status> {
    let version = documents::register_document_template_version(
        db,
        DocumentTemplateVersionInput {
            template_name: name.into(),
            input_table_name: root.into(),
            format: DocumentFormat::PlainText,
            source_code: source.into(),
            renderer_version: common::text_template::VERSION.into(),
            pdf_layout: None,
            created_by: None,
        },
    )
    .await
    .unwrap()
    .id;
    let list = |path: &str, table: &str| docs::TextTemplateList {
        collection_path: path.into(),
        table_name: table.into(),
        parent_link: "Invoice".into(),
    };
    let lists = [
        list("items[]", "einvoice_lines"),
        list("rates[]", "einvoice_vat"),
    ]
    .into_iter()
    .filter(|list| {
        source.contains(&format!(
            "{{{{#{}}}}}",
            list.collection_path.trim_end_matches("[]")
        ))
    });
    let request = td::ApplyInvoiceTemplateTableRequest {
        profile_name: year.into(),
        template_name: name.into(),
        template_version_id: version,
        existing_tables: Some(docs::TextTemplateAttachment {
            root_table: root.into(),
            lists: lists.collect(),
        }),
        ..Default::default()
    };
    definitions::apply_invoice_template_table(db, request)
        .await
        .map(|_| version)
}

async fn detach(db: &DatabaseContext, year: &str, name: &str, version: i64) {
    definitions::apply_invoice_template_table(
        db,
        td::ApplyInvoiceTemplateTableRequest {
            profile_name: year.into(),
            template_name: name.into(),
            template_version_id: version,
            detach: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
}

impl Case {
    async fn new(pool: &sqlx::PgPool) -> Self {
        let (db, admin) = profile(pool).await;
        import_blueprint(&db, YEAR, include_str!("year.json"), admin).await;
        let everything = ["read", "insert", "update", "delete"].map(|action| ("data:*", action));
        let actor = person(&db, "accountant", &everything).await;
        let party = |name: &'static str| {
            synthetic_party(
                &db,
                tax_id(SENDER),
                name,
                "Testovacia 1",
                "Bratislava",
                "81101",
            )
        };
        let (seller, customer) = (party("Predajca").await, party("Kupec").await);
        let (indexer_tx, _) = tokio::sync::mpsc::channel(256);
        Self {
            service: EinvoicingService {
                db_pool: db.clone(),
                indexer_tx,
            },
            db,
            actor,
            seller,
            customer,
        }
    }

    fn asks<T>(&self, person: Uuid, message: T) -> Request<T> {
        let mut request = Request::new(message);
        request.extensions_mut().insert(crate::auth::jwt::Claims {
            sub: person,
            exp: i64::MAX,
            iat: 0,
            epoch: 0,
        });
        request
    }

    async fn order(&self, year: &'static str, number: &str) -> Order {
        let id = insert(
            &self.db,
            year,
            "orders",
            &[
                ("Number", number),
                ("Date", &today().to_string()),
                ("Seller", &self.seller.to_string()),
                ("Customer", &self.customer.to_string()),
                ("Full net", "20.00"),
                ("Full VAT", "4.60"),
                ("Reduced net", "20.00"),
                ("Reduced VAT", "1.00"),
                ("Net", "40.00"),
                ("VAT", "5.60"),
                ("Gross", "45.60"),
            ],
        )
        .await;
        let mut line = 0;
        for (position, item, rate, quantity, price, amount) in [
            ("1", CHAIRS, "23", "2", "10.00", "20.00"),
            ("2", "Kniha", "5", "1", "20.00", "20.00"),
        ] {
            line = insert(
                &self.db,
                year,
                "order_lines",
                &[
                    ("Order", &id.to_string()),
                    ("Position", position),
                    ("Item", item),
                    ("Rate", rate),
                    ("Quantity", quantity),
                    ("Price", price),
                    ("Amount", amount),
                ],
            )
            .await;
        }
        let posting = insert(
            &self.db,
            year,
            "postings",
            &[
                ("Order", &id.to_string()),
                ("Day", "2027-01-02"),
                ("State", "k"),
            ],
        )
        .await;
        let invoice = sqlx::query_scalar(
            "SELECT r.target_id FROM table_connection_reviews r JOIN table_connections c ON c.id = r.connection_id
             JOIN schemas s ON s.id = c.schema_id WHERE s.name = $1 AND r.source_id = $2",
        ).bind(year).bind(id).fetch_one(&*self.db).await.unwrap();
        Order {
            year,
            id,
            line,
            posting,
            invoice,
        }
    }

    async fn state(&self, order: Order) -> String {
        values(&self.db, order.year, "orders", order.id, &["State"])
            .await
            .remove(0)
    }

    async fn prepared(&self, person: Uuid) -> Result<api::ListPreparedInvoicesResponse, Status> {
        let request = api::ListPreparedInvoicesRequest {
            profile_name: PROFILE.into(),
            ..Default::default()
        };
        Ok(self
            .service
            .list_prepared_invoices(self.asks(person, request))
            .await?
            .into_inner())
    }

    async fn offered(&self, order: Order) -> api::PreparedInvoice {
        self.prepared(self.actor)
            .await
            .unwrap()
            .invoices
            .into_iter()
            .find(|invoice| invoice.record_id == order.invoice)
            .unwrap()
    }

    async fn check(
        &self,
        person: Uuid,
        order: Order,
        template: &api::InvoiceTemplate,
    ) -> Result<api::CheckPrintedInvoiceResponse, Status> {
        let request = api::CheckPrintedInvoiceRequest {
            profile_name: PROFILE.into(),
            template: Some(template.clone()),
            invoice: Some(api::check_printed_invoice_request::Invoice::RecordId(
                order.invoice,
            )),
        };
        Ok(self
            .service
            .check_printed_invoice(self.asks(person, request))
            .await?
            .into_inner())
    }

    async fn issue(
        &self,
        person: Uuid,
        order: Order,
        revision: &docs::DocumentRevisionRequest,
    ) -> Result<api::PrintedInvoice, Status> {
        let request = api::IssuePrintedInvoiceRequest {
            profile_name: PROFILE.into(),
            revision: Some(revision.clone()),
            invoice: Some(api::issue_printed_invoice_request::Invoice::RecordId(
                order.invoice,
            )),
        };
        Ok(self
            .service
            .issue_printed_invoice(self.asks(person, request))
            .await?
            .into_inner())
    }

    /// Check and Issue, as a person clicks them.
    async fn print(&self, order: Order) -> Result<api::PrintedInvoice, Status> {
        let template = self.offered(order).await.templates.remove(0);
        let checked = self.check(self.actor, order, &template).await?;
        self.issue(self.actor, order, &checked.revision.unwrap())
            .await
    }

    async fn check_sent(
        &self,
        delivery: &api::Delivery,
        template: &api::InvoiceTemplate,
    ) -> Result<docs::DocumentRevisionRequest, Status> {
        let request = api::CheckPrintedInvoiceRequest {
            profile_name: PROFILE.into(),
            template: Some(template.clone()),
            invoice: Some(api::check_printed_invoice_request::Invoice::DeliveryId(
                delivery.id,
            )),
        };
        let checked = self
            .service
            .check_printed_invoice(self.asks(self.actor, request))
            .await?;
        Ok(checked.into_inner().revision.unwrap())
    }

    async fn issue_sent(
        &self,
        delivery: &api::Delivery,
        revision: docs::DocumentRevisionRequest,
    ) -> Result<api::PrintedInvoice, Status> {
        let request = api::IssuePrintedInvoiceRequest {
            profile_name: PROFILE.into(),
            revision: Some(revision),
            invoice: Some(api::issue_printed_invoice_request::Invoice::DeliveryId(
                delivery.id,
            )),
        };
        let issued = self
            .service
            .issue_printed_invoice(self.asks(self.actor, request))
            .await?;
        Ok(issued.into_inner())
    }

    async fn text(&self, printed: &api::PrintedInvoice) -> String {
        let output = documents::get_document_output(
            &self.db,
            &printed.profile_name,
            printed.document_id,
            printed.version_number,
        );
        String::from_utf8(output.await.unwrap().content).unwrap()
    }

    /// Sends with the template that the call settles on, as the service does.
    async fn send(&self, order: Order, respond: Respond) -> Result<api::Delivery, Status> {
        let request = api::CheckDocumentRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            record_id: order.invoice,
        };
        let check =
            super::super::local_gate::fixture_check(&self.db, &request, Some(self.actor), today())
                .await?;
        assert!(check.can_send, "{:?}", check.issues);
        let mut request = api::SendDocumentRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            record_id: order.invoice,
            xml_sha256: check.xml_sha256,
            template: None,
        };
        request.template = printed::for_sending(&self.db, "accountant", &request).await?;
        let sent = digital_postman::IPOSTAR_TRANSPORT
            .scope(
                respond,
                service::send_document(&self.db, &request, Some(self.actor), today()),
            )
            .await?;
        Ok(sent.delivery.unwrap())
    }

    async fn settle(&self, delivery: i64, sandbox: bool) {
        let (schema, channel) = service::load_channel(&self.db, PROFILE, CHANNEL)
            .await
            .unwrap();
        let sent = digital_postman::TransferStatus::Sent;
        let settled = postman::apply_test_transfer(
            &self.db, PROFILE, schema, &channel, delivery, sent, sandbox, None, false,
        )
        .await
        .unwrap();
        storage::settle_submission(&self.db, PROFILE, None, delivery, settled).await;
    }

    async fn delivery(&self, order: Order) -> api::Delivery {
        let request = api::ListDeliveriesRequest {
            profile_name: PROFILE.into(),
            record_id: order.invoice,
            ..Default::default()
        };
        self.service
            .list_deliveries(self.asks(self.actor, request))
            .await
            .unwrap()
            .into_inner()
            .deliveries
            .remove(0)
    }

    /// Nothing of the order or its invoice can change any more.
    async fn closed(&self, order: Order, state: &str) {
        assert_eq!(self.state(order).await, state);
        assert_eq!(
            values(&self.db, order.year, "postings", order.posting, &["State"]).await,
            [state]
        );
        let edit = async |profile: &str, table: &str, id: i64, change: (&str, &str)| {
            try_type_over(&self.db, profile, table, id, &[change])
                .await
                .unwrap_err()
        };
        edit(order.year, "orders", order.id, ("Number", "X")).await;
        edit(order.year, "order_lines", order.line, ("Item", "X")).await;
        edit(PROFILE, "einvoices", order.invoice, ("Note", "X")).await;
        let line = sqlx::query_scalar(
            "SELECT id FROM table_definitions WHERE table_name = 'einvoice_lines'",
        )
        .fetch_one(&*self.db)
        .await
        .unwrap();
        let source = crate::catalog::shared::table_source::load(
            &mut *self.db.acquire().await.unwrap(),
            line,
        )
        .await
        .unwrap();
        let link: String = sqlx::query_scalar(
            "SELECT physical_name FROM table_definition_columns WHERE table_definition_id = $1 AND display_name = 'Invoice'",
        ).bind(line).fetch_one(&*self.db).await.unwrap();
        let row: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT id FROM {} WHERE \"{link}\" = $1 LIMIT 1",
            source.read_sql(),
        )))
        .bind(order.invoice)
        .fetch_one(&*self.db)
        .await
        .unwrap();
        edit(PROFILE, "einvoice_lines", row, ("Item", "X")).await;
    }
}

type Respond = fn(&str, Option<&str>) -> (StatusCode, String);

fn answer<const ID: u32, const SANDBOX: bool>(path: &str, _: Option<&str>) -> (StatusCode, String) {
    match path {
        "/api/v1/account" => (
            StatusCode::OK,
            format!(r#"{{"dic":"1234567890","sandbox":{SANDBOX}}}"#),
        ),
        "/api/v1/validate" => (
            StatusCode::OK,
            r#"{"valid":true,"errors":0,"issues":[]}"#.into(),
        ),
        "/api/v1/invoices" => (
            StatusCode::ACCEPTED,
            format!(r#"{{"id":{ID},"invoiceRef":"F-{ID}","status":"QUEUED","sandbox":{SANDBOX}}}"#),
        ),
        _ => panic!("Unexpected request {path}"),
    }
}

fn refuses(path: &str, body: Option<&str>) -> (StatusCode, String) {
    match path {
        "/api/v1/invoices" => (StatusCode::UNPROCESSABLE_ENTITY, "{}".into()),
        _ => answer::<0, false>(path, body),
    }
}

const TEXT: &str = include_str!("faktura.txt");

fn expected(number: &str) -> String {
    let day = today();
    format!(
        "FAKTURA {number} zo dna {day}
Dodavatel: Predajca, Bratislava, IC DPH SK1234567890
Odberatel: Kupec, Bratislava
1. {CHAIRS} 2 x 10.00 = 20.00
2. Kniha 1 x 20.00 = 20.00
DPH 23 % zo 20.00 = 4.60
DPH 5 % zo 20.00 = 1.00
Spolu 45.60 EUR
"
    )
}

#[sqlx::test(migrations = false)]
async fn only_the_pdf_closes_the_invoice_and_its_order_without_an_account(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let (db, actor) = (&case.db, case.actor);
    let version = attach(db, YEAR, "Faktúra", TEXT).await.unwrap();
    let order = case.order(YEAR, "F-1").await;

    // The list needs no postman and says what can be done with the invoice.
    let list = case.prepared(actor).await.unwrap();
    assert!(list.may_send && list.may_issue);
    let offered = case.offered(order).await;
    assert_eq!(
        (offered.number.as_str(), offered.source_profile.as_str()),
        ("F-1", YEAR)
    );
    assert_eq!(offered.suggestion(), api::InvoiceSuggestion::SlovakBusiness);
    let template = api::InvoiceTemplate {
        profile_name: YEAR.into(),
        template_name: "Faktúra".into(),
        template_version_id: version,
        may_use: true,
    };
    assert_eq!(offered.templates, [template.clone()]);

    // What the law asks for is missing.
    try_type_over(db, YEAR, "orders", order.id, &[("Customer", "")])
        .await
        .unwrap();
    let incomplete = case.check(actor, order, &template).await.unwrap();
    assert!(!incomplete.can_issue);
    assert!(
        incomplete
            .issues
            .iter()
            .any(|issue| issue.message == crate::i18n::text("server-printed-buyer"))
    );
    let error = case
        .issue(actor, order, &incomplete.revision.unwrap())
        .await
        .unwrap_err();
    assert_eq!(key(&error), "server-printed-errors");
    try_type_over(
        db,
        YEAR,
        "orders",
        order.id,
        &[("Customer", &case.customer.to_string())],
    )
    .await
    .unwrap();

    // The order changes between Check and Issue. The person looks at it again.
    let old = case.check(actor, order, &template).await.unwrap();
    assert!(old.can_issue, "{:?}", old.issues);
    try_type_over(db, YEAR, "orders", order.id, &[("Number", "F-2")])
        .await
        .unwrap();
    let error = case
        .issue(actor, order, &old.revision.unwrap())
        .await
        .unwrap_err();
    assert_eq!(
        (error.code(), key(&error)),
        (Code::Aborted, "server-document-review-again")
    );
    let revision = case
        .check(actor, order, &template)
        .await
        .unwrap()
        .revision
        .unwrap();

    // On the record page the document alone would leave the order open.
    let ordinary = || documents::finalize_document(db, revision.clone().into(), actor, None, None);
    let error = documents::status(ordinary().await.unwrap_err());
    assert_eq!(key(&error), "server-document-invoice-page");

    // The order cannot be finished, so the document and both locks are undone too.
    let saved: serde_json::Value = sqlx::query_scalar("SELECT definition FROM table_connections")
        .fetch_one(&pool)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE table_connections SET definition = definition #- '{groups,0,targets,3,on_issue}'",
    )
    .execute(&pool)
    .await
    .unwrap();
    let error = case.issue(actor, order, &revision).await.unwrap_err();
    assert_eq!(key(&error), "server-connect-issue-missing");
    assert_eq!(case.state(order).await, "k");
    let left: i64 = sqlx::query_scalar(
        "SELECT (SELECT count(*) FROM table_row_locks WHERE lock_level = 'sealed') + (SELECT count(*) FROM doc_runs WHERE finalized_at IS NOT NULL)",
    ).fetch_one(&pool).await.unwrap();
    assert_eq!(left, 0);
    sqlx::query("UPDATE table_connections SET definition = $1")
        .bind(&saved)
        .execute(&pool)
        .await
        .unwrap();

    // Nobody chooses the final value by hand, and two people issue it only once.
    assert!(
        try_type_over(db, YEAR, "postings", order.posting, &[("State", "fv")])
            .await
            .is_err()
    );
    let colleague = person(
        db,
        "kolega",
        &["read", "insert", "update"].map(|action| ("data:*", action)),
    )
    .await;
    let (left, right) = tokio::join!(
        case.issue(actor, order, &revision),
        case.issue(colleague, order, &revision)
    );
    assert_ne!(left.is_ok(), right.is_ok(), "{left:?} {right:?}");
    let printed = left.or(right).unwrap();
    assert_eq!(case.text(&printed).await, expected("F-2"));
    case.closed(order, "fv").await;
    let error = case.issue(actor, order, &revision).await.unwrap_err();
    assert_eq!(key(&error), "server-printed-issued");
    assert_eq!(
        key(&documents::status(ordinary().await.unwrap_err())),
        "server-2c06c3a6c5f8"
    );

    // It left the one list for the other.
    assert!(case.prepared(actor).await.unwrap().invoices.is_empty());
    let request = api::ListPrintedInvoicesRequest {
        profile_name: PROFILE.into(),
        before_id: 0,
    };
    let closed = case
        .service
        .list_printed_invoices(case.asks(actor, request))
        .await
        .unwrap()
        .into_inner()
        .invoices
        .remove(0);
    assert_eq!(closed.document.as_ref(), Some(&printed));
    assert_eq!(closed.invoice.unwrap().number, "F-2");
    assert_eq!(
        closed.draft_kinds,
        [
            api::DraftKind::CreditNote as i32,
            api::DraftKind::Correction as i32
        ]
    );
    let status: Option<String> = tables_status(db, order.invoice).await;
    assert_eq!(status.as_deref(), Some("issued"));

    // Connecting a postman later does not bring it back.
    configure(db, SENDER, "fixture").await;
    let request = api::CheckDocumentRequest {
        profile_name: PROFILE.into(),
        channel: CHANNEL.into(),
        record_id: order.invoice,
    };
    let check = super::super::local_gate::fixture_check(db, &request, Some(actor), today())
        .await
        .unwrap();
    assert!(!check.can_send);
    assert!(
        check
            .issues
            .iter()
            .any(|issue| issue.message == crate::i18n::text("server-printed-issued"))
    );
    let sent = service::send_document(
        db,
        &api::SendDocumentRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            record_id: order.invoice,
            xml_sha256: check.xml_sha256,
            template: None,
        },
        Some(actor),
        today(),
    )
    .await
    .unwrap();
    assert!(sent.delivery.is_none());

    // A mistake is corrected by another document.
    let draft = case
        .service
        .create_invoice_draft(case.asks(
            actor,
            api::CreateInvoiceDraftRequest {
                profile_name: PROFILE.into(),
                record_id: order.invoice,
                kind: api::DraftKind::CreditNote.into(),
                operation_id: Uuid::new_v4().to_string(),
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        values(db, PROFILE, "einvoices", draft.record_id, &["Type code"]).await,
        ["381"]
    );
    let by_hand = case.prepared(actor).await.unwrap().invoices.remove(0);
    assert_eq!(
        (by_hand.record_id, by_hand.source_profile.as_str()),
        (draft.record_id, "")
    );
    assert_eq!(by_hand.templates, [template]);
}

async fn tables_status(db: &DatabaseContext, invoice: i64) -> Option<String> {
    let column: String = sqlx::query_scalar(
        "SELECT c.display_name FROM table_definition_columns c JOIN table_definitions t ON t.id = c.table_definition_id
         WHERE t.table_name = 'einvoices' AND c.field_type = 'einvoice_status'",
    ).fetch_one(&**db).await.unwrap();
    crate::tables_data::get_table_data(
        db,
        GetTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: "einvoices".into(),
            id: invoice,
        },
    )
    .await
    .unwrap()
    .data
    .remove(&column)
}

#[sqlx::test(migrations = false)]
async fn only_an_accepted_efaktura_brings_its_pdf(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let (db, actor) = (&case.db, case.actor);
    configure(db, SENDER, "fixture").await;

    // Without a template sending works as before. The PDF can be issued afterwards.
    let plain = case.order(YEAR, "F-1").await;
    assert!(case.offered(plain).await.templates.is_empty());
    let sent = case.send(plain, answer::<1, false>).await.unwrap();
    case.settle(sent.id, false).await;
    case.closed(plain, "fs").await;
    assert!(case.delivery(plain).await.printed.is_none());

    let version = attach(db, YEAR, "Faktúra", TEXT).await.unwrap();
    let order = case.order(YEAR, "F-2").await;
    let sent = case.send(order, answer::<2, false>).await.unwrap();
    assert_eq!(sent.status(), api::DeliveryStatus::Submitted);
    let template = api::InvoiceTemplate {
        profile_name: YEAR.into(),
        template_name: "Faktúra".into(),
        template_version_id: version,
        may_use: true,
    };
    let error = case.check(actor, order, &template).await.unwrap_err();
    assert_eq!(key(&error), "server-printed-sending");
    assert!(case.delivery(order).await.printed.is_none());
    // The answer comes later, without anybody at the program.
    case.settle(sent.id, false).await;
    case.closed(order, "fs").await;
    let delivery = case.delivery(order).await;
    let printed = delivery.printed.unwrap();
    assert!(delivery.templates.is_empty() && delivery.archive_id.is_some());
    assert_eq!(case.text(&printed).await, expected("F-2"));
    assert_eq!(
        key(&case.check(actor, order, &template).await.unwrap_err()),
        "server-printed-sent"
    );
    storage::settle_submission(
        db,
        PROFILE,
        None,
        delivery.id,
        storage::DeliveryStatus::Accepted,
    )
    .await;
    assert_eq!(case.delivery(order).await.printed, Some(printed));

    // Refused, the invoice stays open, and then the PDF alone is still possible.
    let refused = case.order(YEAR, "F-3").await;
    let answered = case.send(refused, refuses).await.unwrap();
    assert_eq!(answered.status(), api::DeliveryStatus::Rejected);
    assert!(case.delivery(refused).await.printed.is_none());
    assert_eq!(case.state(refused).await, "k");
    case.print(refused).await.unwrap();
    case.closed(refused, "fv").await;

    // The template is gone when the acceptance comes. Nothing is lost, a person issues it.
    let late = case.order(YEAR, "F-4").await;
    let sent = case.send(late, answer::<4, false>).await.unwrap();
    detach(db, YEAR, "Faktúra", version).await;
    case.settle(sent.id, false).await;
    case.closed(late, "fs").await;
    assert!(case.delivery(late).await.printed.is_none());
    attach(db, YEAR, "Faktúra", TEXT).await.unwrap();
    // Two people reviewed it, each with another template. The first PDF is the only one.
    attach(db, YEAR, "Faktúra EN", "INVOICE {{ einvoices.Number }}")
        .await
        .unwrap();
    let delivery = case.delivery(late).await;
    let [first, second] = delivery.templates.as_slice() else {
        panic!("{:?}", delivery.templates)
    };
    let seen = case.check_sent(&delivery, first).await.unwrap();
    let other = case.check_sent(&delivery, second).await.unwrap();
    let printed = case.issue_sent(&delivery, seen).await.unwrap();
    assert_eq!(case.text(&printed).await, expected("F-4"));
    for again in [
        case.issue_sent(&delivery, other).await.map(|_| ()),
        case.check_sent(&delivery, second).await.map(|_| ()),
    ] {
        assert_eq!(key(&again.unwrap_err()), "server-printed-exists");
    }
    assert_eq!(case.delivery(late).await.printed, Some(printed));
    case.closed(late, "fs").await;

    // Two templates and none named. Nothing goes out.
    let choice = case.order(YEAR, "F-5").await;
    let error = case
        .send(choice, |path, _| panic!("Nothing may go out: {path}"))
        .await
        .unwrap_err();
    assert_eq!(key(&error), "server-printed-choose-template");
    detach(db, YEAR, "Faktúra EN", second.template_version_id).await;

    // The sender lost the right to read the invoice before the acceptance came.
    let lost = case.order(YEAR, "F-6").await;
    let sent = case.send(lost, answer::<6, false>).await.unwrap();
    let reads = async |change: &'static str| {
        sqlx::query(change).execute(&pool).await.unwrap();
        rbac::reload(db).await.unwrap();
    };
    reads("DELETE FROM role_permissions WHERE role = 'accountant' AND action = 'read'").await;
    case.settle(sent.id, false).await;
    reads("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', 'data:*', 'read')").await;
    let delivery = case.delivery(lost).await;
    assert!(delivery.printed.is_none() && delivery.templates.len() == 1);
    case.closed(lost, "fs").await;
}

#[sqlx::test(migrations = false)]
async fn a_corrected_template_is_printed_and_the_old_draft_is_not(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let (db, actor) = (&case.db, case.actor);
    attach(db, YEAR, "Faktúra", TEXT).await.unwrap();
    let order = case.order(YEAR, "F-1").await;
    let before = case.offered(order).await.templates.remove(0);
    let seen = case.check(actor, order, &before).await.unwrap();

    attach(db, YEAR, "Faktúra", "OPRAVENA {{ einvoices.Number }}")
        .await
        .unwrap();
    let error = case.issue(actor, order, &seen.revision.unwrap()).await;
    assert_eq!(key(&error.unwrap_err()), "server-printed-template");
    assert_eq!(case.state(order).await, "k");
    let printed = case.print(order).await.unwrap();
    assert_eq!(case.text(&printed).await.trim_end(), "OPRAVENA F-1");
    case.closed(order, "fv").await;
}

#[sqlx::test(migrations = false)]
async fn a_sandbox_try_issues_nothing(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    configure(&case.db, SENDER, "fixture").await;
    attach(&case.db, YEAR, "Faktúra", TEXT).await.unwrap();
    let order = case.order(YEAR, "F-1").await;
    let sent = case.send(order, answer::<1, true>).await.unwrap();
    case.settle(sent.id, true).await;
    let delivery = case.delivery(order).await;
    assert_eq!(delivery.status(), api::DeliveryStatus::Tested);
    assert!(delivery.printed.is_none() && delivery.templates.is_empty());
    assert_eq!(case.state(order).await, "k");
    case.print(order).await.unwrap();
    case.closed(order, "fv").await;
}

#[sqlx::test(migrations = false)]
async fn each_year_prints_its_own_invoices_and_rights_decide(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let (db, actor) = (&case.db, case.actor);
    let version = attach(db, YEAR, "Faktúra", TEXT).await.unwrap();
    // Checked before the first invoice, because a table with rows is never renamed.
    let revision = sqlx::query_scalar(
        "SELECT row_revision FROM table_definitions WHERE table_name = 'einvoices'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let renamed = definitions::put_table_definition(
        db,
        td::PutTableDefinitionRequest {
            profile_name: PROFILE.into(),
            table_name: "einvoices".into(),
            new_table_name: "faktury_spolu".into(),
            expected_row_version: revision,
            ..Default::default()
        },
    )
    .await;
    assert_eq!(key(&renamed.unwrap_err()), "server-document-table-in-use");
    let first = case.order(YEAR, "F-1").await;
    // The copied year and an imported file go on with the same shared invoices.
    let file = super::super::export_blueprint(db, YEAR).await;
    let admin = sqlx::query_scalar("SELECT id FROM users WHERE username = 'xml-test'")
        .fetch_one(&pool)
        .await
        .unwrap();
    import_blueprint(db, "z_blueprintu", &file, admin).await;
    crate::table_definition::operations::copy_profile(
        db,
        td::CopyProfileRequest {
            source_profile_name: YEAR.into(),
            target_profile_name: NEXT.into(),
            table_names: vec![],
        },
    )
    .await
    .unwrap();
    let next = case.order(NEXT, "F-9").await;
    for order in [first, next] {
        let offered = case.offered(order).await;
        assert_eq!(offered.source_profile, order.year);
        assert_eq!(
            offered
                .templates
                .iter()
                .map(|t| t.profile_name.as_str())
                .collect::<Vec<_>>(),
            [order.year]
        );
    }
    let foreign = case.offered(first).await.templates.remove(0);
    assert_eq!(
        key(&case.check(actor, next, &foreign).await.unwrap_err()),
        "server-printed-template"
    );
    let printed = case.print(next).await.unwrap();
    assert_eq!(printed.profile_name, NEXT);
    assert_eq!(case.text(&printed).await, expected("F-9"));
    case.closed(next, "fv").await;
    assert_eq!(case.state(first).await, "k");
    let imported: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM active_templates a JOIN schemas s ON s.id = a.schema_id WHERE s.name = 'z_blueprintu'",
    ).fetch_one(&pool).await.unwrap();
    assert_eq!(imported, 1);

    // Reading is enough to see the list, not to issue.
    let invoices = rbac::table_object(PROFILE, "einvoices");
    let reader = person(db, "citatel", &[("data:*", "read")]).await;
    let list = case.prepared(reader).await.unwrap();
    assert!(!list.may_issue && !list.may_send && list.invoices.len() == 1);
    let own = case.offered(first).await.templates.remove(0);
    assert_eq!(
        case.check(reader, first, &own).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    // A person who may not read a table the template takes cannot use the template.
    let revision = case
        .check(actor, first, &own)
        .await
        .unwrap()
        .revision
        .unwrap();
    let stranger = person(db, "cudzi", &[(&invoices, "read"), (&invoices, "update")]).await;
    assert_eq!(
        case.issue(stranger, first, &revision)
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );

    // Only the tables that e-invoicing issues documents from, not every shared one.
    let error = attach_to(
        db,
        "einvoice_adresar",
        YEAR,
        "Adresa",
        "{{ einvoice_adresar.Nazov }}",
    )
    .await
    .unwrap_err();
    assert_eq!(key(&error), "server-document-input-table");
    // The shared table keeps what the template reads until the last year lets go.
    let held = async || {
        let mut tx = pool.begin().await.unwrap();
        let (table, column): (i64, String) = sqlx::query_as(
            "SELECT t.id, c.physical_name FROM table_definition_columns c
             JOIN table_definitions t ON t.id = c.table_definition_id
             WHERE t.table_name = 'einvoices' AND c.display_name = 'Tax inclusive total'",
        )
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        documents::lifecycle::guard_column_removal(&mut tx, table, &[&column]).await
    };
    for year in [YEAR, NEXT, "z_blueprintu"] {
        assert_eq!(
            key(&held().await.unwrap_err()),
            "server-document-column-in-use"
        );
        detach(db, year, "Faktúra", version).await;
    }
    held().await.unwrap();
    // An issued document stays readable.
    assert_eq!(case.text(&printed).await, expected("F-9"));
}
