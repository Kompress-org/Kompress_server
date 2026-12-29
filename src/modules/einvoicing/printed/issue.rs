//! Issuing the PDF: alone with everything that follows from it, or the copy of
//! an accepted eFaktúra. Both ways to close an invoice lock it first and then
//! look for the other one.

use common::proto::kompress::{
    document_data::{DocumentRevisionRequest, PrepareDocumentRequest},
    einvoicing::{self as api, check_printed_invoice_request, issue_printed_invoice_request},
};
use jiff::civil::Date;
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::{Code, Status};
use uuid::Uuid;

use super::{law, refused};
use crate::capabilities::contracts::{RecordEvent, SealedBy};
use crate::db::DatabaseContext;
use crate::documents::{
    self, DocumentFormat, DocumentState, FinalizeDocumentInput, IssuedBy, attached,
};
use crate::error::database;
use crate::modules::einvoicing::{format::Issue, prepared, service, storage, warehouse};
use crate::modules::xml;
use crate::tables_data::{
    operations::{row_batch::TransactionScope, row_lifecycle},
    row_locks, write_transaction,
};

#[derive(Clone, Copy)]
enum Subject {
    /// Open. The PDF closes it.
    Record(i64),
    /// Closed by the postman's acceptance.
    Delivery(i64),
}

impl From<check_printed_invoice_request::Invoice> for Subject {
    fn from(invoice: check_printed_invoice_request::Invoice) -> Self {
        match invoice {
            check_printed_invoice_request::Invoice::RecordId(id) => Self::Record(id),
            check_printed_invoice_request::Invoice::DeliveryId(id) => Self::Delivery(id),
        }
    }
}

impl From<issue_printed_invoice_request::Invoice> for Subject {
    fn from(invoice: issue_printed_invoice_request::Invoice) -> Self {
        match invoice {
            issue_printed_invoice_request::Invoice::RecordId(id) => Self::Record(id),
            issue_printed_invoice_request::Invoice::DeliveryId(id) => Self::Delivery(id),
        }
    }
}

/// An invoice held for this transaction.
struct Invoice {
    table: i64,
    record: i64,
    /// Only an open invoice is still checked.
    issues: Vec<Issue>,
}

impl Subject {
    async fn hold(
        self,
        tx: &mut Transaction<'_, Postgres>,
        db: &DatabaseContext,
        profile: &str,
        today: Date,
    ) -> Result<Invoice, Status> {
        let schema = service::require_enabled(tx, profile).await?;
        let record = match self {
            Self::Record(record) => record,
            Self::Delivery(id) => {
                let (table, record) = sqlx::query_as::<_, (i64, i64)>(
                    "SELECT source_table_id, record_id FROM einvoicing_deliveries
                     WHERE schema_id = $1 AND id = $2 AND status = 'accepted' AND NOT sandbox AND NOT retried FOR UPDATE",
                )
                .bind(schema)
                .bind(id)
                .fetch_optional(&mut **tx)
                .await
                .map_err(database)?
                .ok_or_else(crate::modules::einvoicing::archive::delivery_not_found)?;
                if attached::issued_with(tx, table, &[record])
                    .await?
                    .contains_key(&record)
                {
                    return Err(refused("server-printed-exists"));
                }
                return Ok(Invoice {
                    table,
                    record,
                    issues: Vec::new(),
                });
            }
        };
        let channel = storage::setup(tx, schema).await?;
        let table = channel.table_id;
        let (_, base) = xml::service::mapping_on(tx, schema, &channel.mapping).await?;
        // The same refresh from the source record as before a send, in the same order of locks.
        let mut follows = false;
        let event = RecordEvent::Prepare {
            pool: db.pool(),
            today,
            follows: &mut follows,
        };
        crate::capabilities::registry()
            .record_event(&mut TransactionScope::Borrowed(tx), table, record, event)
            .await?;
        row_lifecycle::preview_for_check(tx, profile, &base.scopes[0].table_name, record).await?;
        require_open(tx, schema, table, record).await?;
        let (layout, template) = service::select_layout(tx, schema, &channel, record, base).await?;
        let (_, format) = storage::load_format(tx, &layout.format).await?;
        let exported = prepared::export(tx, schema, &template, record, None).await?;
        let document = xml::parse(&exported.xml)?;
        let mut issues = law::check(&format, &document);
        warehouse::review(tx, db, table, &document, warehouse::Output::Paper, &mut issues).await?;
        for (table, original) in exported.linked_repeats {
            if !storage::accepted(tx, schema, table, original, &channel).await? {
                issues.push(Issue {
                    severity: crate::modules::einvoicing::format::Severity::Error,
                    path: layout.mapping.clone(),
                    message: crate::i18n::text("server-invoice-original-required"),
                });
                break;
            }
        }
        Ok(Invoice {
            table,
            record,
            issues,
        })
    }
}

/// The row is locked, so neither a send nor another person can come between.
async fn require_open(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    table: i64,
    record: i64,
) -> Result<(), Status> {
    if attached::closed_by_document(tx, schema, table, record)
        .await?
        .is_some()
    {
        return Err(refused("server-printed-issued"));
    }
    let sent = sqlx::query_scalar::<_, String>(
        "SELECT status FROM einvoicing_deliveries
         WHERE schema_id = $1 AND source_table_id = $2 AND record_id = $3 AND NOT retried
           AND status IN ('pending', 'submitted', 'accepted', 'failed', 'unconfirmed')",
    )
    .bind(schema)
    .bind(table)
    .bind(record)
    .fetch_optional(&mut **tx)
    .await
    .map_err(database)?;
    match sent
        .as_deref()
        .map(storage::DeliveryStatus::parse)
        .transpose()?
    {
        Some(storage::DeliveryStatus::Accepted) => return Err(refused("server-printed-sent")),
        Some(_) => return Err(refused("server-printed-sending")),
        None => {}
    }
    // Approved books can seal an invoice before it goes out. That does not stop either way.
    let locks = row_locks::list_row_locks(tx, schema, table, record).await?;
    // A refusal that is saved, but whose lock is not released yet.
    if locks.iter().any(|lock| lock.held_for_delivery()) {
        return Err(refused("server-printed-sending"));
    }
    Ok(())
}

pub(in crate::modules::einvoicing) async fn check(
    db: &DatabaseContext,
    role: &str,
    actor: Uuid,
    today: Date,
    request: &api::CheckPrintedInvoiceRequest,
) -> Result<api::CheckPrintedInvoiceResponse, Status> {
    let subject = Subject::from(
        request
            .invoice
            .ok_or_else(|| Status::invalid_argument("Name an invoice"))?,
    );
    let named = request
        .template
        .as_ref()
        .ok_or_else(|| refused("server-printed-template"))?;
    storage::retry_pending(db, &request.profile_name).await;
    write_transaction::retry(|| async {
        let mut tx = write_transaction::begin(db).await?;
        let invoice = subject
            .hold(&mut tx, db, &request.profile_name, today)
            .await?;
        let template = super::choose(&mut tx, role, invoice.table, invoice.record, Some(named))
            .await?
            .ok_or_else(|| refused("server-printed-template"))?;
        let draft = open(&mut tx, role, Some(actor), &template, invoice.record).await?;
        write_transaction::commit(tx, Some(actor)).await?;
        Ok(api::CheckPrintedInvoiceResponse {
            can_issue: law::may_issue(&invoice.issues),
            issues: law::to_proto(&invoice.issues),
            revision: Some(DocumentRevisionRequest {
                profile_name: draft.profile_name,
                document_id: draft.document_run_id,
                expected_version_number: draft.expected_version_number,
            }),
        })
    })
    .await
}

/// The draft with the current data.
async fn open(
    tx: &mut Transaction<'_, Postgres>,
    role: &str,
    actor: Option<Uuid>,
    template: &api::InvoiceTemplate,
    record: i64,
) -> Result<FinalizeDocumentInput, Status> {
    let request = PrepareDocumentRequest {
        profile_name: template.profile_name.clone(),
        template_name: template.template_name.clone(),
        expected_template_version_id: template.template_version_id,
        record_id: record,
    };
    let draft = documents::record_document_on(tx, role, actor, &request)
        .await
        .map_err(documents::status)?
        .ok_or_else(|| refused("server-printed-template"))?;
    if draft.state == DocumentState::Finalized {
        return Err(refused("server-printed-exists"));
    }
    Ok(FinalizeDocumentInput {
        profile_name: draft.profile_name,
        document_run_id: draft.document_run_id,
        expected_version_number: draft.version_number,
    })
}

pub(in crate::modules::einvoicing) async fn issue(
    db: &DatabaseContext,
    role: &str,
    actor: Uuid,
    today: Date,
    request: &api::IssuePrintedInvoiceRequest,
) -> Result<api::PrintedInvoice, Status> {
    let subject = Subject::from(
        request
            .invoice
            .ok_or_else(|| Status::invalid_argument("Name an invoice"))?,
    );
    let revision = request
        .revision
        .clone()
        .ok_or_else(|| Status::invalid_argument("Name a reviewed draft"))?;
    let input = FinalizeDocumentInput::from(revision);
    storage::retry_pending(db, &request.profile_name).await;
    let issued = write_transaction::retry(|| async {
        let mut tx = write_transaction::begin(db).await?;
        let invoice = subject
            .hold(&mut tx, db, &request.profile_name, today)
            .await?;
        if !law::may_issue(&invoice.issues) {
            return Err(refused("server-printed-errors"));
        }
        let version =
            attached::authorize_draft(&mut tx, role, &input, invoice.table, invoice.record).await?;
        // The draft can be one of another year, or of a template that is gone or changed.
        let offer = super::offers(&mut tx, role, invoice.table, &[invoice.record]).await?;
        let offered = offer
            .values()
            .flat_map(|offer| &offer.templates)
            .any(|template| {
                template.may_use
                    && template.profile_name == input.profile_name
                    && template.template_version_id == version
            });
        if !offered {
            return Err(refused("server-printed-template"));
        }
        let at = documents::finalize_on(
            &mut tx,
            db.pool(),
            &input,
            actor,
            None,
            None,
            IssuedBy::Module,
        )
        .await
        .map_err(documents::status)?;
        match (at, subject) {
            (Some(at), Subject::Record(_)) => {
                close(&mut tx, db, &invoice, input.document_run_id, at, actor).await?;
            }
            (Some(_), Subject::Delivery(id)) => storage::notify_delivery(&mut tx, id).await?,
            (None, _) => {}
        }
        let printed = attached::issued_runs(&mut tx, &[input.document_run_id])
            .await?
            .remove(&input.document_run_id);
        write_transaction::commit(tx, Some(actor)).await?;
        Ok(at.and(printed))
    })
    .await?;
    // The refreshed draft is saved. A fresh review belongs to the person.
    issued
        .map(super::printed)
        .ok_or_else(|| crate::i18n::status(Code::Aborted, "server-document-review-again"))
}

/// The seal an accepted eFaktúra gets, held by the document, and then the
/// source record. If the source cannot be finished, nothing was issued.
async fn close(
    tx: &mut Transaction<'_, Postgres>,
    db: &DatabaseContext,
    invoice: &Invoice,
    run: i64,
    at: jiff::Timestamp,
    actor: Uuid,
) -> Result<(), Status> {
    let owner = DocumentFormat::PlainText.module_id();
    row_lifecycle::seal_after_posting(
        tx,
        invoice.table,
        invoice.record,
        owner,
        format!("invoice:{run}"),
        actor,
    )
    .await?;
    let event = RecordEvent::Sealed {
        pool: db.pool(),
        at,
        by: SealedBy::Document,
    };
    crate::capabilities::registry()
        .record_event(
            &mut TransactionScope::Borrowed(tx),
            invoice.table,
            invoice.record,
            event,
        )
        .await
}

/// Keeps the choice with the delivery, because acceptance can come much later.
pub(in crate::modules::einvoicing) async fn remember(
    db: &mut PgConnection,
    delivery: i64,
    template: &api::InvoiceTemplate,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    sqlx::query("UPDATE einvoicing_deliveries SET route = route || jsonb_build_object('printed', $2::jsonb) WHERE id = $1")
        .bind(delivery)
        .bind(serde_json::json!({
            "profile": template.profile_name, "template": template.template_name, "actor": actor,
        }))
        .execute(db)
        .await
        .map_err(database)?;
    Ok(())
}

/// The postman already has the invoice, so a missing PDF is only reported. A
/// person can issue it from the delivery. False after a wait that took too long,
/// because then the same can succeed later.
pub(in crate::modules::einvoicing) async fn after_acceptance(db: &DatabaseContext, delivery: i64) -> bool {
    let Err(error) = write_transaction::retry(|| issue_accepted(db, delivery)).await else { return true };
    tracing::warn!(delivery, code = ?error.code(), message = error.message(), "Accepted invoice awaits its PDF");
    error.code() != Code::DeadlineExceeded
}

async fn issue_accepted(db: &DatabaseContext, delivery: i64) -> Result<(), Status> {
    let mut tx = write_transaction::begin(db).await?;
    let found = sqlx::query_as::<_, (i64, i64, String, String, Option<Uuid>)>(
        "SELECT source_table_id, record_id, route->'printed'->>'profile', route->'printed'->>'template',
                (route->'printed'->>'actor')::uuid
         FROM einvoicing_deliveries
         WHERE id = $1 AND status = 'accepted' AND NOT sandbox AND NOT retried AND route ? 'printed' FOR UPDATE",
    )
    .bind(delivery)
    .fetch_optional(&mut *tx)
    .await
    .map_err(database)?;
    let Some((table, record, profile, name, actor)) = found else {
        return Ok(());
    };
    if attached::issued_with(&mut tx, table, &[record])
        .await?
        .contains_key(&record)
    {
        return Ok(());
    }
    let attached = attached::attached_to(&mut tx, table)
        .await?
        .into_iter()
        .find(|attached| attached.profile == profile && attached.template == name)
        .ok_or_else(|| refused("server-printed-template"))?;
    // The template can have changed since the person sent the invoice with it.
    let by = actor.unwrap_or_default();
    let role = sqlx::query_scalar::<_, String>("SELECT role FROM users WHERE id = $1")
        .bind(by)
        .fetch_optional(&mut *tx)
        .await
        .map_err(database)?
        .unwrap_or_default();
    if !attached::may_use(&mut tx, &role, &attached, table).await? {
        return Err(refused("server-printed-template"));
    }
    let template = api::InvoiceTemplate {
        profile_name: attached.profile,
        template_name: attached.template,
        template_version_id: attached.version,
        may_use: true,
    };
    let draft = open(&mut tx, &role, actor, &template, record).await?;
    documents::finalize_on(&mut tx, db.pool(), &draft, by, None, None, IssuedBy::Module)
        .await
        .map_err(documents::status)?;
    storage::notify_delivery(&mut tx, delivery).await?;
    write_transaction::commit(tx, actor).await
}
