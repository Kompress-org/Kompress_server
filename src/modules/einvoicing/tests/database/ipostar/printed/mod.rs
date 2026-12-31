//! Manual eFaktúra from a linked order, through the same RPCs the desktop uses.

use super::super::{try_type_over, values};
use super::*;
use crate::auth::rbac;
use crate::documents::autogenerate::frozen::{Printable, Purpose};
use crate::documents::{self, DocumentFormat, DocumentTemplateVersionInput, grpc::DocumentDataServiceImpl};
use common::proto::kompress::document_data::document_data_service_server::DocumentDataService;
use crate::modules::einvoicing::grpc::EinvoicingService;
use crate::modules::legal_archive::service as archive;
use crate::table_definition as definitions;
use api::{einvoicing_server::Einvoicing, invoice_document_request::Layout};
use common::proto::kompress::{
    document_data as docs, table_definition as td, tables_data::GetTableDataRequest,
};
use tonic::{Code, Request, Status};

#[path = "../../../../record_documents/tests.rs"]
mod record_documents;
mod warehouse;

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
    let layout = common::text_pdf::TextPdfLayout { font_size_pt: 12, ..Default::default() };
    attach_to(db, "einvoices", year, name, source, layout).await
}

async fn attach_to(
    db: &DatabaseContext,
    root: &str,
    year: &str,
    name: &str,
    source: &str,
    layout: common::text_pdf::TextPdfLayout,
) -> Result<i64, Status> {
    attach_design(db, root, year, name, source, DocumentFormat::PlainText, Some(layout)).await
}

async fn attach_design(
    db: &DatabaseContext,
    root: &str,
    year: &str,
    name: &str,
    source: &str,
    format: DocumentFormat,
    pdf_layout: Option<common::text_pdf::TextPdfLayout>,
) -> Result<i64, Status> {
    let version = documents::register_document_template_version(
        db,
        DocumentTemplateVersionInput {
            template_name: name.into(),
            input_table_name: root.into(),
            format,
            source_code: source.into(),
            renderer_version: match format {
                DocumentFormat::PlainText => common::text_template::VERSION.into(),
                DocumentFormat::Typst => "typst".into(),
            },
            pdf_layout,
            created_by: None,
        },
    )
    .await
    .unwrap()
    .id;
    let list = |path: &str, table: &str, link: &str| docs::TextTemplateList {
        collection_path: path.into(),
        table_name: table.into(),
        parent_link: link.into(),
    };
    let fields = format.fields(source).unwrap();
    let lists = [
        list("items[]", "einvoice_lines", "Invoice"),
        list("items[].properties[]", "einvoice_line_properties", "Line"),
        list("rates[]", "einvoice_vat", "Invoice"),
        list("accounts[]", "einvoice_accounts", "Invoice"),
    ]
    .into_iter()
    .filter(|list| fields.iter().any(|field| field.starts_with(&format!("{}.", list.collection_path))));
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
        // A host-installed validator must never see these fixtures by accident.
        sqlx::query("UPDATE einvoicing_local_validators SET revision = 1, enabled = FALSE")
            .execute(pool)
            .await
            .unwrap();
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

    /// The one template attached for this invoice. The person picks it, the server never does.
    async fn template(&self, record_id: i64) -> api::InvoiceTemplate {
        let invoices = self.prepared(self.actor).await.unwrap().invoices;
        let mut invoices = invoices.into_iter();
        let invoice = invoices.find(|invoice| invoice.record_id == record_id).unwrap();
        assert_eq!(invoice.templates.len(), 1);
        invoice.templates[0].clone()
    }

    async fn preview(
        &self,
        person: Uuid,
        record_id: i64,
        template: Option<&api::InvoiceTemplate>,
    ) -> Result<api::OutgoingInvoicePreview, Status> {
        let request = document(record_id, template.cloned().map(Layout::Template));
        Ok(self
            .service
            .preview_outgoing_invoice(self.asks(person, request))
            .await?
            .into_inner())
    }

    async fn issue(
        &self,
        person: Uuid,
        request: &api::IssueOutgoingInvoiceRequest,
    ) -> Result<api::IssuedInvoice, Status> {
        Ok(self
            .service
            .issue_outgoing_invoice(self.asks(person, request.clone()))
            .await?
            .into_inner())
    }

    async fn issued(&self, person: Uuid) -> Result<api::ListIssuedInvoicesResponse, Status> {
        let request = api::ListIssuedInvoicesRequest {
            profile_name: PROFILE.into(),
            before_id: 0,
        };
        Ok(self
            .service
            .list_issued_invoices(self.asks(person, request))
            .await?
            .into_inner())
    }

    async fn files(
        &self,
        person: Uuid,
        issue_id: i64,
        template: Option<&api::InvoiceTemplate>,
    ) -> Result<api::IssuedInvoiceFiles, Status> {
        let request = api::IssuedInvoiceRequest {
            profile_name: PROFILE.into(),
            issue_id,
            template: template.cloned(),
        };
        Ok(self
            .service
            .get_issued_invoice(self.asks(person, request))
            .await?
            .into_inner())
    }

    async fn mark_sent(&self, person: Uuid, issue_id: i64) -> Result<api::IssuedInvoice, Status> {
        let request = api::IssuedInvoiceRequest {
            profile_name: PROFILE.into(),
            issue_id,
            template: None,
        };
        Ok(self
            .service
            .mark_invoice_sent(self.asks(person, request))
            .await?
            .into_inner())
    }

    async fn deliveries(&self, order: Order) -> Vec<api::Delivery> {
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
    }

    // Give an existing reservation its result. There is no provider request.
    async fn finish(&self, id: i64, status: storage::DeliveryStatus) {
        deliveries::finish(&self.db, PROFILE, Some(self.actor), id, status, "82").await;
    }

    // The connection can already own locks. A read must leave those intact too.
    async fn footprint(&self) -> serde_json::Value {
        sqlx::query_scalar(
            "SELECT jsonb_build_object(
                'locks', (SELECT jsonb_agg(l ORDER BY id) FROM table_row_locks l),
                'runs', (SELECT count(*) FROM doc_runs),
                'revisions', (SELECT count(*) FROM doc_snapshots),
                'archive', (SELECT count(*) FROM legal_archive),
                'issues', (SELECT count(*) FROM einvoicing_issues),
                'deliveries', (SELECT count(*) FROM einvoicing_deliveries))",
        )
        .fetch_one(&*self.db)
        .await
        .unwrap()
    }

    async fn archive(
        &self,
        record_id: i64,
        issue: &api::IssuedInvoice,
        xml: &str,
        pdf: &[u8],
    ) -> serde_json::Value {
        let data = archive::get_entry(&self.db, PROFILE, issue.archive_id).await.unwrap();
        assert_eq!(data.media_type, "application/json");
        assert_eq!(data.archived_by, self.actor.to_string());
        assert_eq!(data.archived_at, issue.issued_at);
        let source = data.source.unwrap();
        assert_eq!((source.table_name.as_str(), source.record_id), ("einvoices", record_id));
        let snapshot: serde_json::Value = serde_json::from_slice(&data.content).unwrap();
        let originals: Vec<(String, Vec<u8>)> = sqlx::query_as(
            "SELECT a.media_type, a.content FROM legal_archive a
             JOIN table_definitions t ON t.id = a.source_table_id
             JOIN schemas s ON s.id = a.schema_id
             WHERE s.name = $1 AND t.table_name = 'einvoices' AND a.source_record_id = $2 AND a.id <> $3
             ORDER BY a.media_type",
        )
        .bind(PROFILE)
        .bind(record_id)
        .bind(issue.archive_id)
        .fetch_all(&*self.db)
        .await
        .unwrap();
        let mut expected = Vec::new();
        if !pdf.is_empty() {
            expected.push(("application/pdf".to_owned(), pdf.to_vec()));
        }
        if !xml.is_empty() {
            expected.push(("application/xml".to_owned(), xml.as_bytes().to_vec()));
        }
        assert_eq!(originals, expected);
        snapshot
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

const TEXT: &str = include_str!("faktura.txt");
const TYPST: &str = r#"#let kompress_fields = (
  "einvoices.Number", "einvoices.Tax inclusive total", "items[].einvoice_lines.Item",
)
#let kompress_render(data) = {
  let total = data.einvoices.at("Tax inclusive total")
  assert.eq(total.amount, "45.60")
  assert.eq(total.currency, "EUR")
  assert.eq(data.items.len(), 2)
  [#data.einvoices.Number #total.amount #total.currency]
  for line in data.items [#line.einvoice_lines.Item]
}"#;

async fn assert_text_pdf(bytes: &[u8], expected: impl Into<String>) {
    let layout = common::text_pdf::TextPdfLayout { font_size_pt: 12, ..Default::default() };
    assert_layout_pdf(bytes, expected.into(), layout).await;
}

async fn assert_layout_pdf(bytes: &[u8], expected: String, layout: common::text_pdf::TextPdfLayout) {
    let text = Printable::Text("{{body}}".into(), serde_json::json!({"body": expected}), layout);
    let pdf = text.pdf("", Purpose::Preview).await.unwrap();
    assert_eq!(sha256_hex(bytes), sha256_hex(&pdf.content));
}

fn document(record_id: i64, layout: Option<Layout>) -> api::InvoiceDocumentRequest {
    api::InvoiceDocumentRequest { profile_name: PROFILE.into(), record_id, layout }
}

fn reviewed(
    record_id: i64,
    preview: &api::OutgoingInvoicePreview,
) -> api::IssueOutgoingInvoiceRequest {
    api::IssueOutgoingInvoiceRequest {
        document: Some(document(record_id, preview.template.clone().map(Layout::Template))),
        review_sha256: preview.review_sha256.clone(),
        ..Default::default()
    }
}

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
#[serial_test::serial]
async fn preview_is_read_only_and_only_the_reviewed_invoice_can_be_issued(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let (db, actor) = (&case.db, case.actor);
    let version = attach(db, YEAR, "Faktúra", TEXT).await.unwrap();
    let order = case.order(YEAR, "F-1").await;
    let list = case.prepared(actor).await.unwrap();
    let [offered] = list.invoices.as_slice() else { panic!("{list:?}") };
    assert_eq!(offered.record_id, order.invoice);
    assert_eq!((offered.number.as_str(), offered.source_profile.as_str()), ("F-1", YEAR));
    let template = api::InvoiceTemplate {
        profile_name: YEAR.into(),
        template_name: "Faktúra".into(),
        template_version_id: version,
        format: docs::DocumentFormat::PlainText as i32,
        may_use: true,
    };
    assert_eq!(offered.templates, [template.clone()]);
    let before = case.footprint().await;
    let revision = values(db, PROFILE, "einvoices", order.invoice, &["row_revision"]).await;
    let old = case.preview(actor, order.invoice, Some(&template)).await.unwrap();
    assert!(old.can_issue && !old.requires_validation_override, "{old:?}");
    assert_eq!(old.template.as_ref(), Some(&template));
    assert_text_pdf(&old.pdf, expected("F-1")).await;
    assert_eq!(old.pdf_pages, 1);
    assert!(old.xml.contains("<cbc:ID>F-1</cbc:ID>") && old.xml.contains(CHAIRS));
    assert!(old.xml_unavailable.is_empty() && old.pdf_unavailable.is_empty());
    assert_eq!(old.review_sha256.len(), 64);
    assert_eq!(case.preview(actor, order.invoice, Some(&template)).await.unwrap(), old);
    assert_eq!(case.mark_sent(actor, order.invoice).await.unwrap_err().code(), Code::NotFound);
    assert!(case.issued(actor).await.unwrap().invoices.is_empty());
    assert_eq!(case.footprint().await, before);
    assert_eq!(values(db, PROFILE, "einvoices", order.invoice, &["row_revision"]).await, revision);
    assert_eq!(case.state(order).await, "k");

    // A changed line invalidates the first review, even with both confirmations.
    try_type_over(db, YEAR, "order_lines", order.line, &[("Item", "Nová kniha")])
        .await
        .unwrap();
    let mut stale = reviewed(order.invoice, &old);
    stale.accept_validation_errors = true;
    stale.confirm_missing_file = true;
    assert_eq!(case.issue(actor, &stale).await.unwrap_err().code(), Code::Aborted);
    let seen = case.preview(actor, order.invoice, Some(&template)).await.unwrap();
    assert_ne!(seen.review_sha256, old.review_sha256);
    assert_ne!(seen.pdf, old.pdf);
    assert!(seen.xml.contains("Nová kniha"));
    let request = reviewed(order.invoice, &seen);
    let issued = case.issue(actor, &request).await.unwrap();
    assert_eq!(issued.state(), api::ManualInvoiceState::Issued);
    assert_eq!(issued.issued_by, "accountant");
    let at = issued.issued_at.parse::<Timestamp>().unwrap();
    assert!(issued.sent_by.is_empty() && issued.sent_at.is_empty());
    assert_eq!(issued.invoice.as_ref().unwrap().record_id, order.invoice);
    assert_eq!(issued.xml_sha256, sha256_hex(seen.xml.as_bytes()));
    assert_eq!(issued.pdf_sha256, sha256_hex(&seen.pdf));
    case.archive(order.invoice, &issued, &seen.xml, &seen.pdf).await;
    case.closed(order, "fv").await;
    assert_eq!(tables_status(db, order.invoice).await.as_deref(), Some("issued"));
    assert!(case.prepared(actor).await.unwrap().invoices.is_empty());
    assert_eq!(key(&case.issue(actor, &request).await.unwrap_err()), "server-manual-duplicate");
    let list = case.issued(actor).await.unwrap();
    assert!(list.may_mark_sent);
    assert_eq!(list.invoices, [issued.clone()]);
    assert_eq!(list.next_before_id, 0);
    assert_eq!(
        issued.draft_kinds,
        [api::DraftKind::CreditNote as i32, api::DraftKind::Correction as i32]
    );

    let after = case.footprint().await;
    assert_eq!(after["runs"], before["runs"]);
    assert_eq!(after["revisions"], before["revisions"]);
    assert_eq!(after["deliveries"], before["deliveries"]);
    let originals = case.files(actor, issued.id, None).await.unwrap();
    assert_eq!(originals.issue.as_ref(), Some(&issued));
    assert_eq!(originals.xml.as_bytes(), seen.xml.as_bytes());
    assert_eq!(originals.pdf, seen.pdf);
    assert!(!originals.derived_xml && !originals.derived_pdf);

    // A different person records the send. It must leave the provider history alone.
    let colleague = person(db, "kolega", &[("data:*", "read"), ("data:*", "update")]).await;
    let sent = case.mark_sent(colleague, issued.id).await.unwrap();
    assert_eq!(sent.state(), api::ManualInvoiceState::MarkedSent);
    assert_eq!(sent.sent_by, "kolega");
    assert!(sent.sent_at.parse::<Timestamp>().unwrap() >= at);
    assert_eq!(sent.issued_by, issued.issued_by);
    assert_eq!(sent.issued_at, issued.issued_at);
    assert_eq!(sent.archive_id, issued.archive_id);
    assert_eq!(case.mark_sent(actor, issued.id).await.unwrap(), sent);
    let (by, when): (Uuid, jiff_sqlx::Timestamp) = sqlx::query_as(
        "SELECT sent_by, sent_at FROM einvoicing_manual_sends WHERE issue_id = $1",
    )
    .bind(issued.id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(by, colleague);
    assert_eq!(when.to_jiff().to_string(), sent.sent_at);
    assert_eq!(case.issued(actor).await.unwrap().invoices, [sent.clone()]);
    assert!(case.deliveries(order).await.is_empty());
    let again = case.files(actor, issued.id, None).await.unwrap();
    assert_eq!(again.issue, Some(sent));
    assert_eq!(again.xml, originals.xml);
    assert_eq!(again.pdf, originals.pdf);
    assert_eq!(case.footprint().await, after);
    assert_eq!(tables_status(db, order.invoice).await.as_deref(), Some("issued"));
    case.closed(order, "fv").await;

    // A mistake is corrected by another document. The person sets its type.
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
        ["380"]
    );
    let by_hand = case.prepared(actor).await.unwrap().invoices.remove(0);
    assert_eq!(
        (by_hand.record_id, by_hand.source_profile.as_str()),
        (draft.record_id, "")
    );
    assert_eq!(by_hand.templates, [template]);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn standalone_preview_stays_editable_and_a_pdf_only_issue_keeps_its_bytes(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let (db, actor) = (&case.db, case.actor);
    attach(db, YEAR, "Faktúra", TEXT).await.unwrap();
    let invoice = super::super::fill_invoice(db, PROFILE, "2020123456").await;
    let before = case.footprint().await;
    // A single template is no choice of the person yet.
    let plain = case.preview(actor, invoice, None).await.unwrap();
    assert!(plain.pdf.is_empty() && plain.template.is_none() && !plain.xml.is_empty());
    assert_eq!(plain.pdf_unavailable, crate::i18n::text("server-outgoing-many-templates"));
    let unnamed = case.service.render_invoice_document(case.asks(actor, document(invoice, None))).await.unwrap_err();
    assert_eq!((unnamed.code(), unnamed.message()), (Code::FailedPrecondition, plain.pdf_unavailable.as_str()));
    let template = case.template(invoice).await;
    let old = case.preview(actor, invoice, Some(&template)).await.unwrap();
    assert!(old.xml.contains("FA-2027-0001") && old.pdf.starts_with(b"%PDF-"));
    assert_eq!(tables_status(db, invoice).await.as_deref(), Some("draft"));
    assert_eq!(case.footprint().await, before);

    // Only the XML uses this field. The PDF preview stays the same.
    try_type_over(db, PROFILE, "einvoices", invoice, &[("Note", "A\u{b}B")])
        .await
        .unwrap();
    let seen = case.preview(actor, invoice, Some(&template)).await.unwrap();
    assert_eq!(seen.pdf, old.pdf);
    assert!(seen.xml.is_empty());
    assert_eq!(seen.xml_unavailable, crate::i18n::text_args("server-xml-character", &[
        ("column", "Note".into()), ("character", "U+000B".into()),
    ]));
    assert!(!old.issue_date.is_empty());
    assert_eq!(seen.issue_date, old.issue_date);
    assert_ne!(seen.review_sha256, old.review_sha256);
    let mut request = reviewed(invoice, &seen);
    assert_eq!(key(&case.issue(actor, &request).await.unwrap_err()), "server-manual-missing");
    request.confirm_missing_file = true;
    let issued = case.issue(actor, &request).await.unwrap();
    assert_eq!(issued.pdf_sha256, sha256_hex(&seen.pdf));
    assert!(issued.xml_sha256.is_empty());
    assert_eq!(tables_status(db, invoice).await.as_deref(), Some("issued"));
    case.archive(invoice, &issued, "", &seen.pdf).await;
    let files = without_live_rows(&case, issued.id, None).await;
    assert_eq!(files.pdf, seen.pdf);
    assert!(files.xml.is_empty());
    assert_eq!(files.xml_unavailable, seen.xml_unavailable);
    assert!(!files.derived_pdf && !files.derived_xml);
}

impl Case {
    async fn document(&self, invoice: i64, name: &str, version: i64) -> docs::Document {
        let documents = DocumentDataServiceImpl { db_pool: self.db.clone() };
        documents.get_record_document(self.asks(self.actor, docs::PrepareDocumentRequest {
            profile_name: YEAR.into(),
            template_name: name.into(),
            expected_template_version_id: version,
            record_id: invoice,
        })).await.unwrap().into_inner().document.unwrap()
    }

    async fn finalize(&self, actor: Uuid, draft: &docs::Document) -> Result<(), Status> {
        let documents = DocumentDataServiceImpl { db_pool: self.db.clone() };
        documents.finalize_document(self.asks(actor, docs::FinalizeDocumentRequest {
            revision: Some(docs::DocumentRevisionRequest {
                profile_name: draft.profile_name.clone(),
                document_id: draft.document_id,
                expected_version_number: draft.version_number,
            }),
            ..Default::default()
        })).await?;
        Ok(())
    }

    async fn printed(&self) -> Vec<api::ClosedInvoice> {
        self.service.list_printed_invoices(self.asks(self.actor, api::ListPrintedInvoicesRequest {
            profile_name: PROFILE.into(), before_id: 0,
        })).await.unwrap().into_inner().invoices
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn ordinary_documents_before_and_after_invoice_issue_do_not_post_or_consume_the_order(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let (db, actor) = (&case.db, case.actor);
    let version = attach(db, YEAR, "Faktúra", TEXT).await.unwrap();
    let order = case.order(YEAR, "F-1").await;
    let before = case.footprint().await;
    let draft = case.document(order.invoice, "Faktúra", version).await;
    let reader = person(db, "reader", &[("data:*", "read")]).await;
    assert_eq!(case.finalize(reader, &draft).await.unwrap_err().code(), Code::PermissionDenied);
    let source = rbac::table_object(PROFILE, "einvoices");
    let editor = person(db, "source_editor", &[("data:*", "read"), (&source, "update")]).await;
    case.finalize(editor, &draft).await.unwrap();
    assert_eq!(case.footprint().await["locks"], before["locks"]);
    assert_eq!(case.state(order).await, "k");
    assert_eq!(tables_status(db, order.invoice).await.as_deref(), Some("draft"));
    assert!(case.issued(actor).await.unwrap().invoices.is_empty());
    assert!(case.printed().await.is_empty());
    assert!(case.deliveries(order).await.is_empty());
    assert_eq!(case.offered(order).await.record_id, order.invoice);
    let mut tx = db.begin().await.unwrap();
    let schema = service::require_enabled(&mut tx, PROFILE).await.unwrap();
    assert!(crate::modules::einvoicing::printed::source(&mut tx, schema, order.invoice).await.unwrap().is_none());
    tx.rollback().await.unwrap();

    try_type_over(db, YEAR, "orders", order.id, &[("Number", "F-2")]).await.unwrap();
    let template = case.template(order.invoice).await;
    let seen = case.preview(actor, order.invoice, Some(&template)).await.unwrap();
    assert_text_pdf(&seen.pdf, expected("F-2")).await;
    let issued = case.issue(actor, &reviewed(order.invoice, &seen)).await.unwrap();
    let archived = case.archive(order.invoice, &issued, &seen.xml, &seen.pdf).await;
    let sealed = case.footprint().await;
    let note = attach(db, YEAR, "Dodací list", "Dodací list {{ einvoices.Number }}").await.unwrap();
    let paper = case.document(order.invoice, "Dodací list", note).await;
    case.finalize(actor, &paper).await.unwrap();
    let output = documents::get_document_output(db, YEAR, paper.document_id, paper.version_number).await.unwrap();
    assert_eq!(output.content, "Dodací list F-2".as_bytes());
    let first = documents::get_document_output(db, YEAR, draft.document_id, draft.version_number).await.unwrap();
    assert_eq!(first.content, expected("F-1").as_bytes());
    assert_eq!(case.footprint().await["locks"], sealed["locks"]);
    assert_eq!(case.archive(order.invoice, &issued, &seen.xml, &seen.pdf).await, archived);
    assert_eq!(case.issued(actor).await.unwrap().invoices, [issued]);
    assert!(case.printed().await.is_empty());
    assert!(case.deliveries(order).await.is_empty());
    case.closed(order, "fv").await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn only_the_recorded_legacy_pdf_issue_is_listed_as_an_invoice(pool: sqlx::PgPool) {
    use crate::tables_data::operations::row_lifecycle;
    let case = Case::new(&pool).await;
    let (db, actor) = (&case.db, case.actor);
    let version = attach(db, YEAR, "Faktúra", TEXT).await.unwrap();
    let invoice = super::super::fill_invoice(db, PROFILE, "2020123456").await;
    let first = case.document(invoice, "Faktúra", version).await;
    case.finalize(actor, &first).await.unwrap();
    assert!(case.printed().await.is_empty());

    // Reproduce the exact seal written by the retired PDF-only workflow.
    let mut tx = write_transaction::begin(db).await.unwrap();
    row_lifecycle::seal_after_posting(
        &mut tx, first.source_records[0].table_def_id, invoice,
        documents::ID, format!("invoice:{}", first.document_id), actor,
    ).await.unwrap();
    write_transaction::commit(tx, Some(actor)).await.unwrap();
    let note = attach(db, YEAR, "Dodací list", "DL {{ einvoices.Number }}").await.unwrap();
    let second = case.document(invoice, "Dodací list", note).await;
    case.finalize(actor, &second).await.unwrap();
    let mut closed = case.printed().await;
    assert_eq!(closed.len(), 1);
    let document = closed.remove(0).document.unwrap();
    assert_eq!((document.document_id, document.version_number), (first.document_id, first.version_number));
    assert_eq!(key(&case.preview(actor, invoice, None).await.unwrap_err()), "server-manual-duplicate");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn unavailable_layout_keeps_the_mapped_date_on_a_data_only_issue(pool: sqlx::PgPool) {
    use crate::modules::xml::service as xml;

    let case = Case::new(&pool).await;
    let (db, actor) = (&case.db, case.actor);
    let order = case.order(YEAR, "F-DATE").await;
    let chosen = "2027-01-09";
    try_type_over(db, YEAR, "orders", order.id, &[("Date", chosen)]).await.unwrap();
    let mut mapping = xml::get_mapping(db, PROFILE, MAPPING).await.unwrap();
    mapping.nodes.retain(|node| node.path != "cbc:InvoiceTypeCode");
    xml::put_mapping(db, mapping).await.unwrap();
    let seen = case.preview(actor, order.invoice, None).await.unwrap();
    assert!(seen.xml.is_empty() && seen.pdf.is_empty() && !seen.xml_unavailable.is_empty());
    assert_eq!(seen.issue_date, chosen);
    let mut request = reviewed(order.invoice, &seen);
    request.confirm_missing_file = true;
    let issued = case.issue(actor, &request).await.unwrap();
    assert_eq!(issued.invoice.unwrap().issue_date, chosen);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_connected_issue_date_follows_the_order_until_the_reviewed_version_is_issued(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let (db, actor) = (&case.db, case.actor);
    attach(db, YEAR, "Faktúra", TEXT).await.unwrap();
    let order = case.order(YEAR, "F-DATE").await;
    let template = case.template(order.invoice).await;
    let first = case.preview(actor, order.invoice, Some(&template)).await.unwrap();
    let original = values(db, YEAR, "orders", order.id, &["Date"]).await.remove(0);
    assert_eq!(first.issue_date, original);
    assert!(first.issue_date_locked);
    assert_eq!(first.issue_date_source, "orders");
    let chosen = if original == "2027-01-08" { "2027-01-09" } else { "2027-01-08" };
    try_type_over(db, YEAR, "orders", order.id, &[("Date", chosen)]).await.unwrap();
    let stale = case.issue(actor, &reviewed(order.invoice, &first)).await.unwrap_err();
    assert_eq!(stale.code(), Code::Aborted);
    assert_eq!(case.state(order).await, "k");
    for column in ["Issue date", "Delivery date"] {
        assert!(try_type_over(db, PROFILE, "einvoices", order.invoice, &[(column, "2027-01-06")]).await.is_err());
    }
    assert_eq!(values(db, PROFILE, "einvoices", order.invoice, &["Issue date", "Delivery date"]).await,
        [chosen, chosen]);
    assert_eq!(case.offered(order).await.issue_date, chosen);
    let seen = case.preview(actor, order.invoice, Some(&template)).await.unwrap();
    assert_eq!(seen.issue_date, chosen);
    assert_text_pdf(&seen.pdf, expected("F-DATE").replace(&today().to_string(), chosen)).await;
    assert!(seen.xml.contains(&format!("<cbc:IssueDate>{chosen}</cbc:IssueDate>")));
    assert_eq!(case.preview(actor, order.invoice, Some(&template)).await.unwrap(), seen);
    let issued = case.issue(actor, &reviewed(order.invoice, &seen)).await.unwrap();
    assert_eq!(issued.invoice.as_ref().unwrap().issue_date, chosen);
    assert_eq!(case.files(actor, issued.id, None).await.unwrap().xml, seen.xml);
    assert!(try_type_over(db, PROFILE, "einvoices", order.invoice, &[("Issue date", "2027-02-01")]).await.is_err());
    assert!(try_type_over(db, YEAR, "orders", order.id, &[("Date", "2027-02-01")]).await.is_err());
    case.closed(order, "fv").await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn an_invoice_without_an_issue_date_can_be_seen_but_not_issued(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let (db, actor) = (&case.db, case.actor);
    let order = case.order(YEAR, "F-BLANK").await;
    try_type_over(db, YEAR, "orders", order.id, &[("Date", "")]).await.unwrap();
    assert_eq!(values(db, PROFILE, "einvoices", order.invoice, &["Issue date"]).await, [""]);
    let approved = async || {
        let seen = case.preview(actor, order.invoice, None).await.unwrap();
        let mut request = reviewed(order.invoice, &seen);
        request.confirm_missing_file = true;
        request.accept_validation_errors = true;
        (seen, request)
    };
    let (seen, request) = approved().await;
    assert!(seen.issue_date.is_empty() && !seen.xml.contains("IssueDate"));
    let before = case.footprint().await;
    let refused = case.issue(actor, &request).await.unwrap_err();
    assert_eq!((refused.code(), key(&refused)), (Code::FailedPrecondition, "server-invoice-issue-date"));
    assert_eq!(case.footprint().await, before);
    assert_eq!(case.state(order).await, "k");

    try_type_over(db, YEAR, "orders", order.id, &[("Date", "2027-01-08")]).await.unwrap();
    let issued = case.issue(actor, &approved().await.1).await.unwrap();
    assert_eq!(issued.invoice.unwrap().issue_date, "2027-01-08");
    case.closed(order, "fv").await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_suggested_issue_date_only_initializes_the_invoice_and_uses_normal_edit_rights(pool: sqlx::PgPool) {
    use crate::catalog::shared::cell::Cell;
    use common::proto::kompress::tables_data::{PutTableDataRequest, tables_data_server::TablesData};

    let case = Case::new(&pool).await;
    let db = &case.db;
    sqlx::query("UPDATE table_connections SET definition = jsonb_set(definition, '{groups,0,targets,0,pairs,2,value,kind}', $1)")
        .bind(serde_json::json!({"Ask": {"key": "day", "label": "Issue date", "initial": {"kind": {"Today": {}}}}}))
        .execute(&pool).await.unwrap();
    let order = case.order(YEAR, "F-TODAY").await;
    let initial = values(db, PROFILE, "einvoices", order.invoice, &["Issue date", "row_revision"]).await;
    assert!(!initial[0].is_empty());
    let chosen = if initial[0] == "2027-01-08" { "2027-01-09" } else { "2027-01-08" };
    let rows = crate::tables_data::grpc::TablesDataService {
        db_pool: db.clone(), indexer_tx: case.service.indexer_tx.clone(),
    };
    let change = PutTableDataRequest {
        profile_name: PROFILE.into(), table_name: "einvoices".into(), id: order.invoice,
        expected_revision: initial[1].parse().unwrap(),
        data: [("Issue date".into(), Cell::Temporal(chosen.into()).to_proto().into())].into(),
    };
    let reader = person(db, "invoice_reader", &[("data:*", "read")]).await;
    assert_eq!(rows.put_table_data(case.asks(reader, change.clone())).await.unwrap_err().code(), Code::PermissionDenied);
    let mut both = change.clone();
    both.data.insert("Number".into(), Cell::Text("X".into()).to_proto().into());
    assert!(rows.put_table_data(case.asks(case.actor, both)).await.is_err());
    rows.put_table_data(case.asks(case.actor, change)).await.unwrap();
    try_type_over(db, YEAR, "orders", order.id, &[("Number", "F-EDIT")]).await.unwrap();
    assert_eq!(values(db, PROFILE, "einvoices", order.invoice, &["Number", "Issue date"]).await, ["F-EDIT", chosen]);
    let seen = case.preview(case.actor, order.invoice, None).await.unwrap();
    assert_eq!(seen.issue_date, chosen);
    assert!(!seen.issue_date_locked && seen.issue_date_source.is_empty());
    let mut request = reviewed(order.invoice, &seen);
    request.confirm_missing_file = true;
    let issued = case.issue(case.actor, &request).await.unwrap();
    assert_eq!(issued.invoice.unwrap().issue_date, chosen);
    case.closed(order, "fv").await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn manual_issue_without_a_posting_preserves_the_order_state_and_seals_the_source(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let (db, actor) = (&case.db, case.actor);
    // Keep on_seal, seal_date and seal_source as in the older order setup.
    sqlx::query("UPDATE table_connections SET definition = definition #- '{groups,0,targets,3,on_issue}'")
        .execute(&pool).await.unwrap();
    let order = case.order(YEAR, "F-KEEP").await;
    let before = values(db, YEAR, "postings", order.posting, &["Day", "row_revision"]).await;
    let seen = case.preview(actor, order.invoice, None).await.unwrap();
    let mut request = reviewed(order.invoice, &seen);
    request.confirm_missing_file = true;
    let issued = case.issue(actor, &request).await.unwrap();
    case.archive(order.invoice, &issued, &seen.xml, &[]).await;
    case.closed(order, "k").await;
    case.mark_sent(actor, issued.id).await.unwrap();
    assert_eq!(case.state(order).await, "k");
    assert_eq!(values(db, YEAR, "postings", order.posting, &["Day", "row_revision"]).await, before);
    assert!(case.deliveries(order).await.is_empty());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_failed_order_closure_rolls_back_the_archive_and_concurrent_issue_wins_once(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let (db, actor) = (&case.db, case.actor);
    attach(db, YEAR, "Faktúra", TEXT).await.unwrap();
    let order = case.order(YEAR, "F-1").await;
    let template = case.offered(order).await.templates.remove(0);
    let seen = case.preview(actor, order.invoice, Some(&template)).await.unwrap();
    let request = reviewed(order.invoice, &seen);
    let before = case.footprint().await;
    let saved: serde_json::Value = sqlx::query_scalar("SELECT definition FROM table_connections")
        .fetch_one(&pool)
        .await
        .unwrap();
    // A configured action whose target column is gone must still abort the
    // transaction after the invoice was archived and the seal was acquired.
    sqlx::query("UPDATE table_connections SET definition =
        jsonb_set(definition, '{groups,0,targets,3,on_issue,0,column,id}', '-1')")
    .execute(&pool)
    .await
    .unwrap();
    assert!(case.issue(actor, &request).await.is_err());
    assert_eq!(case.state(order).await, "k");
    assert!(case.issued(actor).await.unwrap().invoices.is_empty());
    assert_eq!(case.footprint().await, before);
    sqlx::query("UPDATE table_connections SET definition = $1")
        .bind(&saved)
        .execute(&pool)
        .await
        .unwrap();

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
    let other = case.preview(colleague, order.invoice, Some(&template)).await.unwrap();
    let second = reviewed(order.invoice, &other);
    let (left, right) = tokio::join!(case.issue(actor, &request), case.issue(colleague, &second));
    assert_ne!(left.is_ok(), right.is_ok(), "{left:?} {right:?}");
    let issued = left.or(right).unwrap();
    assert_eq!(case.issued(actor).await.unwrap().invoices, [issued]);
    case.closed(order, "fv").await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_replaced_template_invalidates_the_review_without_creating_a_draft(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let (db, actor) = (&case.db, case.actor);
    attach(db, YEAR, "Faktúra", TEXT).await.unwrap();
    let order = case.order(YEAR, "F-1").await;
    let before = case.offered(order).await.templates.remove(0);
    let old = case.preview(actor, order.invoice, Some(&before)).await.unwrap();
    let unchanged = case.footprint().await;
    attach(db, YEAR, "Faktúra", "OPRAVENA {{ einvoices.Number }}")
        .await
        .unwrap();
    let error = case.issue(actor, &reviewed(order.invoice, &old)).await.unwrap_err();
    assert_eq!(key(&error), "server-printed-template");
    assert_eq!(case.state(order).await, "k");
    let corrected = case.offered(order).await.templates.remove(0);
    let seen = case.preview(actor, order.invoice, Some(&corrected)).await.unwrap();
    assert_text_pdf(&seen.pdf, "OPRAVENA F-1").await;
    assert_ne!(seen.review_sha256, old.review_sha256);
    assert_eq!(seen.xml, old.xml);
    let mut swapped = reviewed(order.invoice, &old);
    swapped.document.as_mut().unwrap().layout = Some(Layout::Template(corrected));
    assert_eq!(case.issue(actor, &swapped).await.unwrap_err().code(), Code::Aborted);
    assert_eq!(case.footprint().await, unchanged);
    case.issue(actor, &reviewed(order.invoice, &seen)).await.unwrap();
    case.closed(order, "fv").await;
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

// An issued invoice is sealed, so re-reading it can look deceptively correct.
// Leave its metadata available, but make SELECT against live rows impossible.
async fn without_live_rows(
    case: &Case,
    id: i64,
    template: Option<&api::InvoiceTemplate>,
) -> api::IssuedInvoiceFiles {
    without_tables(case, id, template, "einvoice_adresar").await
}

async fn without_tables(
    case: &Case,
    id: i64,
    template: Option<&api::InvoiceTemplate>,
    address_book: &str,
) -> api::IssuedInvoiceFiles {
    let mut held = case.db.begin().await.unwrap();
    for table in [
        "einvoices", "einvoice_lines", "einvoice_vat", "einvoice_accounts",
        "einvoice_line_properties", address_book,
    ] {
        let table_id = sqlx::query_scalar("SELECT id FROM table_definitions WHERE table_name = $1")
            .bind(table)
            .fetch_one(&mut *held)
            .await
            .unwrap();
        let source = crate::catalog::shared::table_source::load(&mut *held, table_id)
            .await
            .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE {} IN ACCESS EXCLUSIVE MODE", source.physical_relation(),
        )))
        .execute(&mut *held)
        .await
        .unwrap();
    }
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        case.files(case.actor, id, template),
    )
    .await;
    held.rollback().await.unwrap();
    result.expect("Issued files waited for live invoice rows").unwrap()
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_later_template_renders_the_frozen_invoice_and_keeps_the_original_xml(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let (db, actor) = (&case.db, case.actor);
    let order = case.order(YEAR, "F-1").await;
    assert!(case.offered(order).await.templates.is_empty());
    let before = case.footprint().await;
    let seen = case.preview(actor, order.invoice, None).await.unwrap();
    assert!(seen.can_issue && !seen.xml.is_empty());
    assert!(seen.pdf.is_empty() && seen.template.is_none() && !seen.pdf_unavailable.is_empty());
    let mut request = reviewed(order.invoice, &seen);
    assert_eq!(key(&case.issue(actor, &request).await.unwrap_err()), "server-manual-missing");
    assert_eq!(case.footprint().await, before);
    assert_eq!(case.state(order).await, "k");
    request.confirm_missing_file = true;
    let issued = case.issue(actor, &request).await.unwrap();
    case.closed(order, "fv").await;
    assert_eq!(issued.xml_sha256, sha256_hex(seen.xml.as_bytes()));
    assert!(issued.pdf_sha256.is_empty());
    let data = case.archive(order.invoice, &issued, &seen.xml, &[]).await;
    let missing = case.files(actor, issued.id, None).await.unwrap();
    assert!(missing.pdf.is_empty() && !missing.derived_pdf);
    assert!(!missing.pdf_unavailable.is_empty());
    assert_eq!(missing.xml, seen.xml);

    let version = attach(db, YEAR, "Faktúra", TEXT).await.unwrap();
    attach(db, YEAR, "Invoice", "INVOICE {{ einvoices.Number }}").await.unwrap();
    let after = case.footprint().await;
    let choices = case.files(actor, issued.id, None).await.unwrap();
    assert_eq!(choices.templates.len(), 2);
    let template = choices.templates.iter().find(|t| t.template_version_id == version).unwrap();
    let later = without_live_rows(&case, issued.id, Some(template)).await;
    assert_text_pdf(&later.pdf, expected("F-1")).await;
    assert!(later.derived_pdf && later.pdf_unavailable.is_empty());
    assert_eq!(later.xml.as_bytes(), seen.xml.as_bytes());
    assert!(!later.derived_xml);
    assert_eq!(later.issue.as_ref(), Some(&issued));
    assert_eq!(case.issued(actor).await.unwrap().invoices, [issued.clone()]);
    assert_eq!(case.archive(order.invoice, &issued, &seen.xml, &[]).await, data);
    assert_eq!(case.footprint().await, after);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_missing_unit_or_payment_method_stays_blank_in_every_file(pool: sqlx::PgPool) {
    use crate::modules::einvoicing::presets::SELF_BILLING_NOTE;

    let case = Case::new(&pool).await;
    let db = &case.db;
    attach(db, YEAR, "Supplied values", concat!(
        "{{ einvoices.Note }}|{{ #accounts }}{{ einvoice_accounts.Payment means }}{{ einvoice_accounts.Payment ID }}{{ /accounts }}",
        "|{{ #items }}{{ einvoice_lines.Unit }}{{ /items }}",
    )).await.unwrap();
    // The law fixes the wording a buyer's own invoice carries. Everything else comes from the rows.
    for (code, note) in [("380", ""), ("381", ""), ("389", SELF_BILLING_NOTE), ("261", SELF_BILLING_NOTE)] {
        let invoice = insert(db, PROFILE, "einvoices", &[
            ("Number", &format!("DEFAULT-{code}")), ("Type code", code),
            ("Currency code", "EUR"), ("Issue date", "2027-01-03"),
        ]).await;
        let id = invoice.to_string();
        insert(db, PROFILE, "einvoice_accounts", &[("Invoice", &id), ("Payment ID", code)]).await;
        let line = insert(db, PROFILE, "einvoice_lines", &[
            ("Invoice", &id), ("Line ID", "1"), ("Quantity", "3"),
        ]).await;
        let template = case.template(invoice).await;
        let preview = case.preview(case.actor, invoice, Some(&template)).await.unwrap();
        assert_text_pdf(&preview.pdf, format!("{note}|{code}|")).await;
        assert!(preview.xml.contains(&format!("<cbc:PaymentID>{code}</cbc:PaymentID>")));
        assert!(preview.xml.contains("Quantity>3<"));
        assert!(!preview.xml.contains("PaymentMeansCode") && !preview.xml.contains("unitCode"));
        assert_eq!(preview.xml.contains(SELF_BILLING_NOTE), !note.is_empty());
        assert_eq!(values(db, PROFILE, "einvoice_lines", line, &["Unit"]).await, [""]);
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_late_custom_layout_gets_the_bank_and_linked_parties_as_issued(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let (db, actor) = (&case.db, case.actor);
    let book = "einvoice_adresar";
    try_type_over(db, PROFILE, book, case.seller, &[("Banka", "Bank A"), ("Kontakt", "Eva")])
        .await
        .unwrap();
    try_type_over(db, PROFILE, book, case.customer, &[("DIC", "2020123456")]).await.unwrap();
    let order = case.order(YEAR, "F-7").await;
    let preview = case.preview(actor, order.invoice, None).await.unwrap();
    assert!(preview.template.is_none() && preview.pdf.is_empty() && !preview.xml.is_empty());
    let mut request = reviewed(order.invoice, &preview);
    request.confirm_missing_file = true;
    let issued = case.issue(actor, &request).await.unwrap();

    try_type_over(db, PROFILE, book, case.seller, &[
        ("Banka", "Bank B"), ("Kontakt", "Adam"), ("DIC", "3210987654"),
    ]).await.unwrap();
    try_type_over(db, PROFILE, book, case.customer, &[("DIC", "9876543210")]).await.unwrap();
    assert_eq!(values(db, PROFILE, book, case.seller, &["Banka", "Kontakt", "DIC"]).await,
        ["Bank B", "Adam", "3210987654"]);
    assert_eq!(values(db, PROFILE, book, case.customer, &["DIC"]).await, ["9876543210"]);
    assert_eq!(values(db, PROFILE, "einvoices", order.invoice, &["Seller contact"]).await, ["Eva"]);

    // A customer's own form can still request fields outside the Peppol mapping.
    attach(db, YEAR, "Bank details", concat!(
        "{{ einvoices.Seller.Banka }} / {{ einvoices.Seller.Kontakt }} / ",
        "{{ einvoices.Seller.DIC }} / {{ einvoices.Buyer.DIC }}",
    )).await.unwrap();
    let choices = case.files(actor, issued.id, None).await.unwrap();
    assert!(choices.pdf.is_empty() && !choices.derived_pdf);
    let [template] = choices.templates.as_slice() else { panic!("{:?}", choices.templates) };
    let later = without_live_rows(&case, issued.id, Some(template)).await;
    assert_text_pdf(&later.pdf, "Bank A / Eva / 1234567890 / 2020123456").await;
    assert_eq!(later.xml, preview.xml);
    assert!(!later.derived_xml && later.derived_pdf);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn data_only_issue_survives_missing_files_and_a_later_mapping_can_render_xml(pool: sqlx::PgPool) {
    use crate::modules::xml::service as xml;

    let case = Case::new(&pool).await;
    let (db, actor) = (&case.db, case.actor);
    let order = case.order(YEAR, "F-1").await;
    // The value is valid table text but has no representation in XML 1.0.
    try_type_over(db, YEAR, "order_lines", order.line, &[("Item", "Kniha\u{b}B")])
        .await
        .unwrap();
    let seen = case.preview(actor, order.invoice, None).await.unwrap();
    assert!(seen.can_issue && seen.xml.is_empty() && seen.pdf.is_empty(), "{seen:?}");
    assert!(!seen.pdf_unavailable.is_empty());
    assert_eq!(seen.xml_unavailable, crate::i18n::text_args("server-xml-character", &[
        ("column", "Item".into()), ("character", "U+000B".into()),
    ]));
    let mut request = reviewed(order.invoice, &seen);
    assert_eq!(key(&case.issue(actor, &request).await.unwrap_err()), "server-manual-missing");
    request.confirm_missing_file = true;

    // Even when neither format can show the change, the review covers the data.
    try_type_over(db, YEAR, "order_lines", order.line, &[("Item", "Kniha\u{b}C")])
        .await
        .unwrap();
    assert_eq!(case.issue(actor, &request).await.unwrap_err().code(), Code::Aborted);
    let fresh = case.preview(actor, order.invoice, None).await.unwrap();
    assert!(fresh.pdf.is_empty() && fresh.xml.is_empty());
    assert_ne!(fresh.review_sha256, seen.review_sha256);
    request.review_sha256 = fresh.review_sha256;
    let issued = case.issue(actor, &request).await.unwrap();
    assert!(issued.xml_sha256.is_empty() && issued.pdf_sha256.is_empty());
    assert!(issued.draft_kinds.is_empty());
    let data = case.archive(order.invoice, &issued, "", &[]).await;
    let tables = data["data"]["tables"].as_object().unwrap();
    assert!(tables.values()
        .flat_map(|rows| rows.as_object().unwrap().values())
        .flat_map(|row| row.as_object().unwrap().values())
        .any(|value| value == "Kniha\u{b}C"));
    case.closed(order, "fv").await;
    assert!(case.prepared(actor).await.unwrap().invoices.is_empty());
    let sent = case.mark_sent(actor, issued.id).await.unwrap();
    assert_eq!(sent.state(), api::ManualInvoiceState::MarkedSent);
    assert!(case.deliveries(order).await.is_empty());

    let mut mapping = xml::get_mapping(db, PROFILE, MAPPING).await.unwrap();
    mapping.nodes.retain(|node| node.path != "cac:InvoiceLine/cac:Item/cbc:Name");
    xml::put_mapping(db, mapping).await.unwrap();
    let after = case.footprint().await;
    let files = without_live_rows(&case, issued.id, None).await;
    assert!(files.derived_xml && files.xml_unavailable.is_empty(), "{files:?}");
    assert!(files.xml.contains("<cbc:ID>F-1</cbc:ID>"));
    assert_eq!(files.xml.matches("<cac:InvoiceLine>").count(), 2);
    assert!(files.pdf.is_empty() && !files.derived_pdf);
    assert_eq!(files.issue, Some(sent));
    assert_eq!(case.archive(order.invoice, &issued, "", &[]).await, data);
    assert_eq!(case.footprint().await, after);
}

// The validator catalog comes from the process environment. Isolate that
// setting from concurrent SQLx tests and use the real loader and RPCs.
#[cfg(unix)]
#[test]
fn local_validation_errors_need_explicit_confirmation() {
    use crate::modules::einvoicing::LocalValidators;

    const TEST: &str = concat!(module_path!(), "::local_validation_errors_need_explicit_confirmation");
    const FIXTURE: &str = "KOMPRESS_MANUAL_INVOICE_VALIDATOR_FIXTURE";
    if let Some(dir) = std::env::var_os(FIXTURE) {
        let path = std::path::Path::new(&dir).join("validate");
        assert_eq!(std::env::var_os("KOMPRESS_PEPPOL_VALIDATORS").as_deref(), Some(path.as_os_str()));
        let test: fn(sqlx::PgPool) -> _ = with_validator;
        return sqlx::testing::TestFn::run_test(test, sqlx::testing::TestArgs::new(TEST));
    }

    let dir = tempfile::tempdir().unwrap();
    LocalValidators::test_helper(
        dir.path(),
        r#"while IFS= read -r line; do printf '%s\n' "$line"; done > checked.xml
printf '%s' "$line" >> checked.xml
printf '{"version":"%s","issues":[{"layer":"en16931","severity":"error","rule_id":"BR-07","location":"/Invoice/AccountingCustomerParty","message":"Missing buyer name"}]}' "$1""#,
    );
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", TEST.split_once("::").unwrap().1])
        .env(FIXTURE, dir.path())
        .env("KOMPRESS_PEPPOL_VALIDATORS", dir.path().join("validate"))
        .status()
        .unwrap();
    assert!(child.success() && dir.path().join("checked.xml").is_file());

    async fn with_validator(pool: sqlx::PgPool) {
        let case = Case::new(&pool).await;
        let (db, actor) = (&case.db, case.actor);
        sqlx::query("UPDATE einvoicing_local_validators SET revision = 0")
            .execute(&pool)
            .await
            .unwrap();
        attach(db, YEAR, "Faktúra", TEXT).await.unwrap();
        let order = case.order(YEAR, "F-1").await;
        try_type_over(db, YEAR, "orders", order.id, &[("Customer", "")])
            .await
            .unwrap();
        let before = case.footprint().await;
        let template = case.template(order.invoice).await;
        let seen = case.preview(actor, order.invoice, Some(&template)).await.unwrap();
        assert!(seen.can_issue && seen.requires_validation_override, "{seen:?}");
        assert!(!seen.pdf.is_empty() && !seen.xml.is_empty());
        let report = seen.official_validation.as_ref().unwrap();
        assert_eq!(report.issues[0].severity(), api::Severity::Error);
        assert_eq!(report.issues[0].rule_id, "BR-07");
        let checked = std::path::PathBuf::from(std::env::var_os(FIXTURE).unwrap()).join("checked.xml");
        assert_eq!(std::fs::read(checked).unwrap(), seen.xml.as_bytes());

        let mut request = reviewed(order.invoice, &seen);
        request.confirm_missing_file = true;
        assert_eq!(key(&case.issue(actor, &request).await.unwrap_err()), "server-manual-override");
        assert_eq!(case.footprint().await, before);
        assert_eq!(case.state(order).await, "k");
        request.confirm_missing_file = false;
        request.accept_validation_errors = true;
        let issued = case.issue(actor, &request).await.unwrap();
        case.closed(order, "fv").await;
        case.archive(order.invoice, &issued, &seen.xml, &seen.pdf).await;
        let entry = archive::get_entry(db, PROFILE, issued.archive_id).await.unwrap();
        let metadata: serde_json::Value = serde_json::from_str(&entry.metadata_json).unwrap();
        assert_eq!(metadata["accepted_validation_errors"], true);
        assert_eq!(metadata["official_validation"], serde_json::json!(report));
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn failed_typst_needs_explicit_confirmation_and_a_later_pdf_uses_the_archive(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let (db, actor) = (&case.db, case.actor);
    let broken = r#"#let kompress_fields = ("einvoices.Number",)
#let kompress_render(data) = panic("broken layout")"#;
    attach_design(db, "einvoices", YEAR, "Faktúra", broken, DocumentFormat::Typst, None).await.unwrap();
    let order = case.order(YEAR, "F-1").await;
    let template = case.template(order.invoice).await;
    let seen = case.preview(actor, order.invoice, Some(&template)).await.unwrap();
    assert!(seen.pdf.is_empty() && !seen.pdf_unavailable.is_empty() && !seen.xml.is_empty());
    let mut request = reviewed(order.invoice, &seen);
    assert_eq!(key(&case.issue(actor, &request).await.unwrap_err()), "server-manual-missing");
    request.confirm_missing_file = true;
    let issued = case.issue(actor, &request).await.unwrap();
    assert!(issued.pdf_sha256.is_empty());
    let original = case.archive(order.invoice, &issued, &seen.xml, &[]).await;
    let missing = without_live_rows(&case, issued.id, Some(&template)).await;
    assert!(missing.pdf.is_empty() && !missing.derived_pdf);
    let version = attach_design(db, "einvoices", YEAR, "Faktúra", TYPST, DocumentFormat::Typst, None).await.unwrap();
    let corrected = api::InvoiceTemplate { template_version_id: version, ..template };
    let files = without_live_rows(&case, issued.id, Some(&corrected)).await;
    assert!(files.derived_pdf && files.pdf.starts_with(b"%PDF-"), "{}", files.pdf_unavailable);
    assert_eq!(files.xml, seen.xml);
    assert_eq!(case.archive(order.invoice, &issued, &seen.xml, &[]).await, original);
    case.closed(order, "fv").await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn text_and_typst_offer_the_same_invoice_and_archive_only_the_reviewed_pdf(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let (db, actor) = (&case.db, case.actor);
    attach(db, YEAR, "Text", TEXT).await.unwrap();
    let version = attach_design(db, "einvoices", YEAR, "Layout", TYPST, DocumentFormat::Typst, None).await.unwrap();
    let order = case.order(YEAR, "F-1").await;
    let offer = case.offered(order).await;
    assert_eq!(offer.templates.len(), 2);
    let choice = |format| offer.templates.iter().find(|t| t.format() == format).unwrap();
    let text = choice(docs::DocumentFormat::PlainText);
    let typst = choice(docs::DocumentFormat::Typst);
    assert_eq!(typst.template_version_id, version);
    let before = case.footprint().await;
    let plain = case.preview(actor, order.invoice, Some(text)).await.unwrap();
    let seen = case.preview(actor, order.invoice, Some(typst)).await.unwrap();
    assert_eq!(case.footprint().await, before);
    assert_eq!(seen.xml, plain.xml);
    assert!(seen.pdf.starts_with(b"%PDF-") && seen.pdf_pages == 1, "{}", seen.pdf_unavailable);
    assert_ne!(seen.pdf, plain.pdf);
    assert_ne!(seen.review_sha256, plain.review_sha256);
    let mut swapped = reviewed(order.invoice, &plain);
    swapped.document.as_mut().unwrap().layout = Some(Layout::Template(typst.clone()));
    swapped.confirm_missing_file = true;
    assert_eq!(case.issue(actor, &swapped).await.unwrap_err().code(), Code::Aborted);
    let issued = case.issue(actor, &reviewed(order.invoice, &seen)).await.unwrap();
    assert_eq!(issued.pdf_sha256, sha256_hex(&seen.pdf));
    detach(db, YEAR, "Layout", version).await;
    let files = without_live_rows(&case, issued.id, Some(text)).await;
    assert_eq!(files.pdf, seen.pdf);
    assert_eq!(files.xml, seen.xml);
    assert!(!files.derived_pdf && !files.derived_xml);
    case.archive(order.invoice, &issued, &seen.xml, &seen.pdf).await;
    let after = case.footprint().await;
    assert_eq!(after["runs"], before["runs"]);
    assert_eq!(after["revisions"], before["revisions"]);
    assert_eq!(after["deliveries"], before["deliveries"]);
    case.closed(order, "fv").await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn pending_and_uncertain_deliveries_cannot_be_issued_manually(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let (db, actor) = (&case.db, case.actor);
    configure(db, SENDER, "fixture").await;
    attach(db, YEAR, "Faktúra", TEXT).await.unwrap();
    for (number, status, expected) in [
        ("F-1", storage::DeliveryStatus::Unconfirmed, api::DeliveryStatus::Unconfirmed),
        ("F-2", storage::DeliveryStatus::Submitted, api::DeliveryStatus::Submitted),
        ("F-3", storage::DeliveryStatus::Failed, api::DeliveryStatus::Failed),
    ] {
        let order = case.order(YEAR, number).await;
        let seen = case.preview(actor, order.invoice, None).await.unwrap();
        let request = reviewed(order.invoice, &seen);
        let pending = deliveries::seed(db, PROFILE, CHANNEL, order.invoice, false).await;
        let blocked = async |state: api::DeliveryStatus| {
            assert_eq!(case.deliveries(order).await[0].status(), state);
            let before = case.footprint().await;
            let error = case.preview(actor, order.invoice, None).await.unwrap_err();
            assert_eq!(key(&error), "server-outgoing-pending");
            assert_eq!(key(&case.issue(actor, &request).await.unwrap_err()), "server-outgoing-pending");
            assert_eq!(case.footprint().await, before);
            assert!(case.prepared(actor).await.unwrap().invoices.is_empty());
            assert!(case.issued(actor).await.unwrap().invoices.is_empty());
            assert_eq!(case.state(order).await, "k");
        };
        blocked(api::DeliveryStatus::Pending).await;
        case.finish(pending.id, status).await;
        blocked(expected).await;
    }
}

async fn version_rule(case: &Case, year: &str, table: &str, script: &str) {
    use common::proto::kompress::tables_data::VersionHook;
    crate::tables_data::operations::record_versions::configure(&case.db, VersionHook {
        profile_name: year.into(), table_name: table.into(), script: script.into(), ..Default::default()
    }, true).await.unwrap();
}

async fn saved_order(case: &Case, order: Order, state: &str) {
    use common::proto::kompress::{common::cell_value::Kind, tables_data::GetRecordVersionRequest};
    let versions = sqlx::query_as::<_, (i64, i64, i64, String, String)>(
        "SELECT v.id, v.table_id, v.row_id, s.name, v.name FROM record_versions v JOIN schemas s ON s.id = v.schema_id",
    ).fetch_all(&*case.db).await.unwrap();
    let [(snapshot, table, row, workspace, name)] = versions.as_slice() else { panic!("{versions:?}") };
    assert_eq!((*row, workspace.as_str(), name.as_str()), (order.id, order.year, "Invoiced"));
    let request = GetRecordVersionRequest {
        profile_name: order.year.into(), table_name: "orders".into(), id: order.id, snapshot_id: *snapshot,
    };
    let graph = crate::tables_data::operations::record_versions::open(&case.db, "accountant", *table, request).await.unwrap();
    assert_eq!(graph.members[0].table_name, "orders");
    let field = graph.members[0].fields.iter().find(|f| f.name == "State").unwrap();
    assert_eq!(field.value.as_ref().unwrap().kind, Some(Kind::Text(state.into())));
    let posting = graph.members.iter()
        .find(|m| !m.baseline && m.table_name == "postings" && m.row_id == order.posting).unwrap();
    let effect = posting.postings.iter().find(|p| p.target_id == Some(order.id) && p.column == "State").unwrap();
    assert_eq!(effect.value.as_ref().unwrap().kind, Some(Kind::Text(state.into())));
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn invoice_version_acceptance_keeps_the_final_order_once_across_retries(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let db = &case.db;
    configure(db, SENDER, "fixture").await;
    let order = case.order(YEAR, "F-1").await;
    version_rule(&case, YEAR, "orders", r#"
        (when (changed-to? "State" "fs") (create-version "Invoiced"))
        (when (changed? "State") (create-version "Invoiced"))"#).await;
    let delivery = deliveries::seed(db, PROFILE, CHANNEL, order.invoice, false).await;
    let revision = values(db, YEAR, "postings", order.posting, &["row_revision"]).await[0].parse().unwrap();
    let frozen = crate::tables_data::freeze_row(
        db, YEAR, "postings", order.posting, revision, Some(case.actor), "",
    ).await.unwrap();
    sqlx::query("ALTER TABLE legal_archive ADD CONSTRAINT archive_unavailable CHECK (FALSE) NOT VALID")
        .execute(&pool).await.unwrap();
    case.finish(delivery.id, storage::DeliveryStatus::Accepted).await;
    assert_eq!(case.state(order).await, "k");
    assert!(sqlx::query_scalar::<_, bool>("SELECT seal_pending FROM einvoicing_deliveries WHERE id = $1")
        .bind(delivery.id).fetch_one(&pool).await.unwrap());
    crate::tables_data::unfreeze_row(
        db, YEAR, "postings", order.posting, frozen.row_revision, Some(case.actor), "",
    ).await.unwrap();

    // Sequence increments survive rollback. The first capture must restart the whole seal.
    sqlx::raw_sql(
        "CREATE SEQUENCE version_attempt;
         CREATE FUNCTION retry_version() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF nextval('version_attempt') = 1 THEN
                 RAISE EXCEPTION 'could not serialize access due to concurrent update' USING ERRCODE = '40001';
             END IF;
             RETURN NEW;
         END; $$;
         CREATE TRIGGER retry_version BEFORE INSERT ON record_versions FOR EACH ROW EXECUTE FUNCTION retry_version();",
    ).execute(&pool).await.unwrap();
    storage::retry_pending(db, PROFILE).await;
    case.closed(order, "fs").await;
    saved_order(&case, order, "fs").await;
    // The system finished this delivery. No zero UUID poses as a person.
    assert_eq!(sqlx::query_scalar::<_, String>("SELECT actor_name FROM record_versions").fetch_one(&pool).await.unwrap(), "");
    assert!(sqlx::query_scalar::<_, bool>("SELECT NOT seal_pending AND archive_id IS NULL FROM einvoicing_deliveries WHERE id = $1")
        .bind(delivery.id).fetch_one(&pool).await.unwrap());
    sqlx::query("ALTER TABLE legal_archive DROP CONSTRAINT archive_unavailable").execute(&pool).await.unwrap();
    storage::retry_pending(db, PROFILE).await;
    saved_order(&case, order, "fs").await;
    assert_eq!(sqlx::query_scalar::<_, i64>("SELECT last_value FROM version_attempt").fetch_one(&pool).await.unwrap(), 2);
    let accepted = case.deliveries(order).await.remove(0);
    assert!(accepted.archive_id.is_some() && accepted.submission_advice.is_empty());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn invoice_version_shared_posting_only_uses_the_originating_year(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let db = &case.db;
    configure(db, SENDER, "fixture").await;
    let mut year: serde_json::Value = serde_json::from_str(include_str!("year.json")).unwrap();
    year["tables"].as_array_mut().unwrap().push(serde_json::json!({
        "name": "register", "global": true, "columns": [
            {"name": "Number", "field_type": "text"}, {"name": "State", "field_type": "text"}
        ]
    }));
    let targets = year["profile"]["table_connections"][0]["groups"][0]["targets"].as_array_mut().unwrap();
    let seal = targets[3]["on_seal"].clone();
    targets.push(serde_json::json!({
        "key": "entry", "table": {"name": "register", "global": true}, "can_create": true,
        "pairs": [{"column": {"name": "Number"}, "value": {"kind": {"Source": {"table": {"name": "orders"}, "name": "Number"}}}}],
        "on_seal": seal
    }));
    let admin = sqlx::query_scalar("SELECT id FROM users WHERE username = 'xml-test'").fetch_one(&pool).await.unwrap();
    import_blueprint(db, NEXT, &year.to_string(), admin).await;
    let order = case.order(NEXT, "F-2").await;
    for profile in [YEAR, NEXT, PROFILE] {
        version_rule(&case, profile, "register", r#"(when (changed-to? "State" "fs") (create-version "Posted"))"#).await;
    }
    let delivery = deliveries::seed(db, PROFILE, CHANNEL, order.invoice, false).await;
    case.finish(delivery.id, storage::DeliveryStatus::Accepted).await;
    let scopes = sqlx::query_scalar::<_, String>(
        "SELECT s.name FROM record_versions v JOIN schemas s ON s.id = v.schema_id WHERE v.root_table_name = 'register'",
    ).fetch_all(&pool).await.unwrap();
    assert_eq!(scopes, [NEXT]);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn invoice_version_failure_preserves_acceptance_and_reports_the_missing_version(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let db = &case.db;
    configure(db, SENDER, "fixture").await;
    let order = case.order(YEAR, "F-3").await;
    version_rule(&case, YEAR, "orders", r#"
        (when (changed-to? "State" "fs") (create-version "Failed"))
        (when (changed-to? "State" "fs") (create-version "Invoiced"))"#).await;
    // Fail after the version header and its members were saved.
    sqlx::query("ALTER TABLE row_audit_events ADD CONSTRAINT refuse_version CHECK (reason <> 'Failed') NOT VALID")
        .execute(&pool).await.unwrap();
    let pending = deliveries::seed(db, PROFILE, CHANNEL, order.invoice, false).await;
    case.finish(pending.id, storage::DeliveryStatus::Accepted).await;
    case.closed(order, "fs").await;
    saved_order(&case, order, "fs").await;
    deliveries::settle(db, PROFILE, None, pending.id).await;
    let delivery = case.deliveries(order).await.remove(0);
    assert_eq!(delivery.status(), api::DeliveryStatus::Accepted);
    assert!(delivery.archive_id.is_some());
    assert_eq!(delivery.submission_advice, crate::i18n::text("server-invoice-version-missing"));
    assert!(!sqlx::query_scalar::<_, bool>("SELECT seal_pending FROM einvoicing_deliveries WHERE id = $1")
        .bind(delivery.id).fetch_one(&pool).await.unwrap());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn invoice_version_manual_issue_uses_the_order_year(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let order = case.order(YEAR, "F-4").await;
    version_rule(&case, YEAR, "orders", r#"(when (changed-to? "State" "fv") (create-version "Invoiced"))"#).await;
    let preview = case.preview(case.actor, order.invoice, None).await.unwrap();
    let mut request = reviewed(order.invoice, &preview);
    request.confirm_missing_file = true;
    // A person sees the refusal. Neither an issue nor a state without its version remains.
    sqlx::query("ALTER TABLE row_audit_events ADD CONSTRAINT refuse_version CHECK (reason <> 'Invoiced') NOT VALID")
        .execute(&pool).await.unwrap();
    assert!(case.issue(case.actor, &request).await.is_err());
    assert_eq!(case.state(order).await, "k");
    assert!(case.issued(case.actor).await.unwrap().invoices.is_empty());
    assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM record_versions").fetch_one(&pool).await.unwrap(), 0);
    sqlx::query("ALTER TABLE row_audit_events DROP CONSTRAINT refuse_version").execute(&pool).await.unwrap();
    case.issue(case.actor, &request).await.unwrap();
    case.closed(order, "fv").await;
    saved_order(&case, order, "fv").await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn old_acceptance_keeps_history_and_inbox_without_issuing_a_pdf(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let (db, actor) = (&case.db, case.actor);
    configure(db, SENDER, "fixture").await;
    let version = attach(db, YEAR, "Faktúra", TEXT).await.unwrap();
    let order = case.order(YEAR, "F-1").await;
    let before = case.footprint().await;
    let seen = case.preview(actor, order.invoice, None).await.unwrap();
    let pending = deliveries::seed(db, PROFILE, CHANNEL, order.invoice, false).await;
    // A previous client already chose a template when it submitted the invoice.
    sqlx::query("UPDATE einvoicing_deliveries SET route = route || $2 WHERE id = $1")
        .bind(pending.id)
        .bind(serde_json::json!({"printed": {"profile": YEAR, "template": "Faktúra", "actor": actor}}))
        .execute(&pool)
        .await
        .unwrap();
    case.finish(pending.id, storage::DeliveryStatus::Accepted).await;
    storage::settle_submission(db, PROFILE, None, pending.id, storage::DeliveryStatus::Accepted).await;
    case.closed(order, "fs").await;
    let delivery = case.deliveries(order).await.remove(0);
    assert_eq!(delivery.status(), api::DeliveryStatus::Accepted);
    assert!(delivery.printed.is_none() && delivery.archive_id.is_some());
    let xml = case.service.get_delivery_xml(case.asks(actor, api::GetDeliveryXmlRequest {
        profile_name: PROFILE.into(),
        channel: CHANNEL.into(),
        delivery_id: delivery.id,
    })).await.unwrap().into_inner().xml;
    assert_eq!(xml, seen.xml);
    assert_eq!(delivery.document_sha256, sha256_hex(xml.as_bytes()));
    let duplicate = case.issue(actor, &reviewed(order.invoice, &seen)).await.unwrap_err();
    assert_eq!(key(&duplicate), "server-manual-duplicate");
    assert!(case.issued(actor).await.unwrap().invoices.is_empty());
    let after = case.footprint().await;
    assert_eq!(after["runs"], before["runs"]);
    assert_eq!(after["revisions"], before["revisions"]);

    // Even the very same template named by an older reservation is independent.
    let copy = case.document(order.invoice, "Faktúra", version).await;
    case.finalize(actor, &copy).await.unwrap();
    assert!(case.deliveries(order).await[0].printed.is_none());
    assert!(case.printed().await.is_empty());
    case.closed(order, "fs").await;

    let (schema, channel) = service::load_channel(db, PROFILE, CHANNEL).await.unwrap();
    let received = super::super::EXPECTED;
    storage::keep_received(&mut *db.acquire().await.unwrap(), storage::NewReceived {
        schema_id: schema,
        channel_id: channel.id,
        actor,
        receiver: &channel.participant_id,
        provider_document_id: "73",
        metadata: &serde_json::json!({}),
        xml: received,
    }).await.unwrap();
    let id = sqlx::query_scalar("SELECT id FROM e_inbox WHERE channel_id = $1 AND provider_document_id = '73'")
        .bind(channel.id)
        .fetch_one(&pool)
        .await
        .unwrap();
    let inbox = case.service.get_received_document(case.asks(actor, api::GetReceivedDocumentRequest {
        profile_name: PROFILE.into(),
        channel: CHANNEL.into(),
        id,
    })).await.unwrap().into_inner();
    assert_eq!(inbox.document.unwrap().id, id);
    assert_eq!(inbox.xml, received);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_refusal_or_sandbox_result_leaves_manual_issue_available(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let (db, actor) = (&case.db, case.actor);
    configure(db, SENDER, "fixture").await;
    attach(db, YEAR, "Faktúra", TEXT).await.unwrap();
    for (number, sandbox, status, expected) in [
        ("F-1", false, storage::DeliveryStatus::Rejected, api::DeliveryStatus::Rejected),
        ("F-2", true, storage::DeliveryStatus::Tested, api::DeliveryStatus::Tested),
    ] {
        let order = case.order(YEAR, number).await;
        let pending = deliveries::seed(db, PROFILE, CHANNEL, order.invoice, sandbox).await;
        case.finish(pending.id, status).await;
        let history = case.deliveries(order).await;
        assert_eq!(history[0].status(), expected);
        assert!(history[0].printed.is_none());
        assert_eq!(case.state(order).await, "k");
        let template = case.template(order.invoice).await;
        let preview = case.preview(actor, order.invoice, Some(&template)).await.unwrap();
        let issued = case.issue(actor, &reviewed(order.invoice, &preview)).await.unwrap();
        case.mark_sent(actor, issued.id).await.unwrap();
        case.closed(order, "fv").await;
        assert_eq!(case.deliveries(order).await, history);
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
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
    let own = case.offered(next).await.templates.remove(0);
    let seen = case.preview(actor, next.invoice, Some(&own)).await.unwrap();
    assert_text_pdf(&seen.pdf, expected("F-9")).await;
    let mut wrong_year = reviewed(next.invoice, &seen);
    wrong_year.document.as_mut().unwrap().layout = Some(Layout::Template(foreign.clone()));
    assert_eq!(key(&case.issue(actor, &wrong_year).await.unwrap_err()), "server-printed-template");
    let issued = case.issue(actor, &reviewed(next.invoice, &seen)).await.unwrap();
    assert_eq!(issued.invoice.as_ref().unwrap().source_profile, NEXT);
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
    assert_eq!(list.invoices.len(), 1);
    let review = case.preview(reader, first.invoice, Some(&foreign)).await.unwrap();
    assert!(!review.can_issue);
    assert_text_pdf(&review.pdf, expected("F-1")).await;
    let request = reviewed(first.invoice, &review);
    assert_eq!(case.issue(reader, &request).await.unwrap_err().code(), Code::PermissionDenied);
    let history = case.issued(reader).await.unwrap();
    assert!(!history.may_mark_sent);
    assert_eq!(history.invoices, [issued.clone()]);
    assert_eq!(case.files(reader, issued.id, None).await.unwrap().pdf, seen.pdf);
    assert_eq!(case.mark_sent(reader, issued.id).await.unwrap_err().code(), Code::PermissionDenied);

    // Updating the header cannot grant access to line, VAT or address data.
    let stranger = person(db, "cudzi", &[(&invoices, "read"), (&invoices, "update")]).await;
    for denied in [
        case.preview(stranger, first.invoice, Some(&foreign)).await.unwrap_err(),
        case.issue(stranger, &request).await.unwrap_err(),
        case.files(stranger, issued.id, None).await.unwrap_err(),
        case.mark_sent(stranger, issued.id).await.unwrap_err(),
    ] {
        assert_eq!(denied.code(), Code::PermissionDenied);
    }
    let hidden = case.issued(stranger).await.unwrap();
    assert!(hidden.invoices.is_empty() && !hidden.may_mark_sent);
    assert_eq!(case.state(first).await, "k");

    // Only the tables that e-invoicing issues documents from, not every shared one.
    let error = attach_to(
        db,
        "einvoice_adresar",
        YEAR,
        "Adresa",
        "{{ einvoice_adresar.Nazov }}",
        Default::default(),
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
    let files = case.files(actor, issued.id, None).await.unwrap();
    assert_eq!(files.xml, seen.xml);
    assert_eq!(files.pdf, seen.pdf);
}
