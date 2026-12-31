//! Manual outgoing invoices. Review reads invoice rows without preparing a
//! delivery, refreshing an order or creating a Documents draft. The archive,
//! invoice seal and the order's final posting commit together.

mod render;
mod snapshot;

pub(super) use render::{missing_pdf, render_missing};

use std::collections::BTreeSet;

use common::proto::kompress::{
    document_data::DocumentPdf, einvoicing::{self as api, invoice_document_request::Layout}, tables_data::LockedColumn,
};
use serde_json::{Value, json};
use sqlx::{Postgres, Transaction};
use tonic::{Code, Status};
use uuid::Uuid;

use super::{LocalValidators, issuance, local_validation::LocalCheck, prepared, presets, printed, record_documents::standard, service, storage};
use crate::auth::rbac::{self, action};
use crate::capabilities::contracts::{RecordEvent, SealedBy};
use crate::catalog::shared::table_source;
use crate::db::DatabaseContext;
use crate::digest::sha256_hex;
use crate::documents::autogenerate::frozen::{Printable, Purpose};
use crate::error::{database, internal};
use crate::modules::xml;
use crate::tables_data::{
    operations::{row_batch::TransactionScope, row_lifecycle},
    row_locks, write_transaction,
};

/// A missing or unusable layout is local to one format. Do not mask a
/// failed database read, an authorization error or an invalid snapshot.
pub(super) fn unavailable(error: &Status) -> bool {
    matches!(error.code(), Code::InvalidArgument | Code::FailedPrecondition | Code::NotFound | Code::ResourceExhausted)
}

fn stale() -> Status {
    crate::i18n::status(Code::Aborted, "server-document-review-again")
}

pub(super) async fn authorize_snapshot(
    tx: &mut Transaction<'_, Postgres>,
    role: &str,
    snapshot: &Value,
) -> Result<(), Status> {
    let ids: Vec<i64> = serde_json::from_value(snapshot["table_ids"].clone()).map_err(crate::error::data_loss)?;
    for table in ids {
        rbac::authorize_catalogue_read_on(tx, role, table).await?;
    }
    Ok(())
}

#[derive(PartialEq)]
struct Review {
    schema: i64,
    table: i64,
    invoice: api::PreparedInvoice,
    snapshot: Value,
    preview: api::OutgoingInvoicePreview,
    print: Option<Printable>,
    billing: bool,
}

impl Review {
    fn apply_validation(&mut self, local: &LocalCheck) {
        if let LocalCheck::Attempted(report) = local {
            match report.as_ref().filter(|report| report.is_current(jiff::Timestamp::now())) {
                Some(report) => {
                    self.preview.requires_validation_override |= report.has_errors();
                    self.preview.official_validation = Some(report.to_proto());
                }
                None => self.preview.issues.push(api::Issue {
                    severity: api::Severity::Warning.into(),
                    path: "Peppol".into(),
                    message: crate::i18n::text("server-outgoing-unavailable-validator"),
                }),
            }
        }
    }

    async fn render(&self, purpose: Purpose) -> Result<api::OutgoingInvoicePreview, Status> {
        let mut preview = self.preview.clone();
        let mut pdf = Vec::new();
        if let Some(print) = &self.print {
            match print.pdf(&preview.issue_date, purpose).await {
                Ok(rendered) => {
                    preview.pdf_pages = rendered.pages;
                    pdf = rendered.content;
                    // What the template warns about stands with the other findings and never stops the issue.
                    preview.issues.extend(rendered.warnings.into_iter().map(|message| api::Issue {
                        severity: api::Severity::Warning.into(),
                        path: String::new(),
                        message,
                    }));
                }
                Err(error) if render::missing_pdf(&error) => preview.pdf_unavailable = error.message().into(),
                Err(error) => return Err(error),
            }
        }
        // Bind the entire invoice even when both files are absent. Hash
        // the PDF separately to avoid expanding large byte arrays in JSON.
        preview.review_sha256 = sha256_hex(
            &serde_json::to_vec(&(&self.snapshot, &preview, sha256_hex(&pdf))).map_err(internal)?,
        );
        preview.pdf = pdf;
        Ok(preview)
    }
}

pub(super) async fn require_open(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    table: i64,
    record: i64,
) -> Result<(), Status> {
    let closed = issuance::exists(tx, schema, table, record).await?
        || printed::closed(tx, schema, table, record).await?;
    if closed {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-manual-duplicate"));
    }
    let status = sqlx::query_scalar::<_, String>(
        "SELECT status FROM einvoicing_deliveries
         WHERE schema_id = $1 AND source_table_id = $2 AND record_id = $3 AND NOT retried
           AND status IN ('pending', 'submitted', 'accepted', 'failed', 'unconfirmed')
         ORDER BY id DESC LIMIT 1",
    ).bind(schema).bind(table).bind(record).fetch_optional(&mut **tx).await.map_err(database)?;
    if let Some(status) = status {
        let key = match storage::DeliveryStatus::parse(&status)? {
            storage::DeliveryStatus::Accepted => "server-manual-duplicate",
            _ => "server-outgoing-pending",
        };
        return Err(crate::i18n::status(Code::FailedPrecondition, key));
    }
    // A provider refusal can be saved before its submission lock is released.
    if row_locks::list_row_locks(tx, schema, table, record).await?.iter().any(|lock| lock.held_for_delivery()) {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-outgoing-pending"));
    }
    Ok(())
}

async fn origin(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    record: i64,
) -> Result<Value, Status> {
    let made = crate::capabilities::registry().made_rows(tx, table, &[record]).await?;
    let Some(row) = made.rows.get(&record) else { return Ok(Value::Null) };
    let (parent, id) = row.source;
    let source = table_source::load(&mut **tx, parent).await?;
    let revision: Option<i64> = if source.has_retirement_columns() {
        Some(sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT row_revision FROM {} WHERE id = $1 AND {}", source.physical_relation(), source.scope_predicate(),
        ))).bind(id).fetch_one(&mut **tx).await.map_err(database)?)
    } else {
        None
    };
    Ok(json!({"maker": row.maker, "table": parent, "record": id, "revision": revision}))
}

/// The mapped issue date of a row, also when its type or XML layout cannot be resolved.
async fn mapped_issue_date(
    tx: &mut Transaction<'_, Postgres>, table: i64, record: i64, data: &snapshot::Snapshot,
) -> Result<Option<String>, Status> {
    let Some(id) = storage::issue_date_column(tx, table).await? else { return Ok(None) };
    let Some(field) = crate::catalog::repo::columns::by_id(&mut **tx, id).await? else { return Ok(None) };
    Ok(data.tables.get(&table).and_then(|rows| rows.get(&record))
        .and_then(|row| row.get(&field.physical_name)).cloned())
}

/// The lock on the mapped issue date, when another record fills it in.
async fn issue_date_lock(
    tx: &mut Transaction<'_, Postgres>, role: &str, schema: i64, table: i64, record: i64,
) -> Result<Option<LockedColumn>, Status> {
    let Some(id) = storage::issue_date_column(tx, table).await? else { return Ok(None) };
    let Some(field) = crate::catalog::repo::columns::by_id(&mut **tx, id).await? else { return Ok(None) };
    let locks = row_locks::list_row_locks(tx, schema, table, record).await?;
    let locked = crate::tables_data::locked_columns(tx, role, table, &locks).await?;
    Ok(locked.into_iter().find(|column| column.column_name == field.display_name))
}

#[derive(Clone, Copy, PartialEq)]
enum Operation {
    /// Any document of an invoice in any state.
    Print,
    Preview,
    Confirm,
    Issue,
}

async fn review(
    tx: &mut Transaction<'_, Postgres>,
    role: &str,
    request: &api::InvoiceDocumentRequest,
    operation: Operation,
) -> Result<Review, Status> {
    let (profile, record) = (request.profile_name.as_str(), request.record_id);
    let (requested, standard) = match &request.layout {
        Some(Layout::Template(named)) => (Some(named), None),
        Some(Layout::Standard(layout)) => (None, Some(layout)),
        None => (None, None),
    };
    // A delivery note or a proforma is never issued as the invoice.
    if operation != Operation::Print && standard.is_some_and(|layout| layout.document() != api::StandardDocument::Invoice) {
        return Err(crate::i18n::status(Code::InvalidArgument, "server-printed-template"));
    }
    let schema = service::require_enabled(tx, profile).await?;
    let channel = storage::setup(tx, schema).await?;
    let table = channel.table_id;
    rbac::authorize_catalogue_read_on(tx, role, table).await?;
    let may_issue = match rbac::authorize_catalogue_on(tx, role, table, action::UPDATE).await {
        Ok(()) => true,
        Err(error) if matches!(operation, Operation::Print | Operation::Preview) && error.code() == Code::PermissionDenied => false,
        Err(error) => return Err(error),
    };
    let source = table_source::load(&mut **tx, table).await?;
    if source.schema_id != schema || record <= 0 {
        return Err(crate::i18n::status(Code::NotFound, "server-row-lock-row-missing"));
    }
    if operation == Operation::Issue
        && !matches!(row_locks::lock_physical_row(tx, &source, record).await?, Some((false, _)))
    {
        return Err(crate::i18n::status(Code::NotFound, "server-row-lock-row-missing"));
    }
    if operation != Operation::Print {
        require_open(tx, schema, table, record).await?;
    }
    let mut preview = api::OutgoingInvoicePreview { can_issue: may_issue, ..Default::default() };
    let data = snapshot::capture(tx, role, table, record).await?;
    row_lifecycle::invoice_state(tx, &source, record).await?;
    let mapping = render::mapping(tx, schema, &channel, record, &data).await;
    let offer = printed::offers(tx, role, table, &[record]).await?.remove(&record).unwrap_or_default();
    let print = match render::choose(&offer.templates, requested) {
        // A standard document follows below, from the XML of the same review.
        _ if standard.is_some() => Err(crate::i18n::status(Code::FailedPrecondition, "server-outgoing-no-template")),
        Ok(choice) => {
            let plan = render::template(tx, role, table, &choice).await;
            preview.template = Some(choice);
            plan
        }
        Err(error) if requested.is_some() => return Err(error),
        Err(error) => Err(error),
    };
    let mut data = data.with_layouts(
        tx, role, table, record, mapping.as_ref().ok().map(|plan| &plan.template), print.as_ref().ok(),
    ).await?;
    let tables = data.tables.keys().copied().collect::<BTreeSet<_>>();
    let mut invoice = api::PreparedInvoice { record_id: record, unreadable: true, ..Default::default() };
    let mut billing = false;
    let mut written = None;
    let mut definition = Value::Null;
    let mut name = channel.mapping.clone();
    match mapping {
        Err(error) if unavailable(&error) => {
            preview.xml_unavailable = error.message().into();
            // The chosen date can still be known when the type or layout
            // cannot be resolved. Read the mapped value from this review.
            if let Some(date) = mapped_issue_date(tx, table, record, &data).await? {
                invoice.issue_date = date;
            }
        }
        Err(error) => return Err(error),
        Ok(plan) => {
            definition = json!({"definition": plan.definition.to_proto(profile), "format": plan.format.to_proto()});
            name = plan.template.name.clone();
            let header = |field| storage::header_column(&plan.template, field)
                .and_then(|column| data.tables.get(&table)?.get(&record)?.get(column))
                .cloned().unwrap_or_default();
            invoice.number = header("ID");
            invoice.issue_date = header("IssueDate");
            // A linked correction still depends on an issued original even
            // when a malformed XML value leaves only the PDF or the data.
            let rendered = match snapshot::tree(&mut data, table, record, &plan.template) {
                Err(error) => Err(error),
                Ok((root, originals)) => {
                    for (original_table, original) in originals {
                        if !storage::accepted(tx, schema, original_table, original, &channel).await? {
                            preview.can_issue = false;
                            preview.issues.push(api::Issue {
                                severity: api::Severity::Error.into(),
                                path: name.clone(),
                                message: crate::i18n::text("server-invoice-original-required"),
                            });
                            break;
                        }
                    }
                    xml::service::render_snapshot(&plan.definition, &plan.template, &root).and_then(|text| {
                        let document = xml::parse(&text)?;
                        Ok((text, document))
                    })
                }
            };
            match rendered {
                Err(error) if unavailable(&error) => preview.xml_unavailable = error.message().into(),
                Err(error) => return Err(error),
                Ok((text, document)) => {
                    invoice = prepared::summary(record, &document);
                    billing = presets::is_peppol_billing(&document);
                    if let Some(layout) = standard {
                        written = Some(standard::printable(layout.document(), layout.language(), &document)?);
                    }
                    preview.xml = text;
                    let check = plan.format.check(&document);
                    preview.requires_validation_override = !check.can_send();
                    preview.issues.extend(check.issues.iter().map(|issue| issue.to_proto()));
                }
            }
        }
    }

    preview.issue_date = invoice.issue_date.clone();
    if operation != Operation::Print
        && let Some(lock) = issue_date_lock(tx, role, schema, table, record).await?
    {
        preview.issue_date_locked = true;
        preview.issue_date_source = lock.source_table;
    }
    invoice.source_profile = offer.source_profile;
    let mut bindings = Value::Null;
    let print = match print.and_then(|plan| {
        bindings = json!(plan.scopes);
        plan.prepare(&data, record).map_err(crate::documents::status)
    }) {
        Ok(print) => Some(print),
        Err(_) if let Some(layout) = standard => {
            bindings = json!({"standard": layout.document().as_str_name(), "language": layout.language().as_str_name()});
            if written.is_none() {
                preview.pdf_unavailable.clone_from(&preview.xml_unavailable);
            }
            written
        }
        Err(error) if unavailable(&error) => {
            preview.pdf_unavailable = error.message().into();
            None
        }
        Err(error) => return Err(error),
    };
    let origin = origin(tx, table, record).await?;
    let snapshot = json!({
        "schema": schema, "profile": profile, "table": table, "record": record,
        "source_profile": invoice.source_profile, "origin": origin, "table_ids": tables,
        "data": data, "mapping": name, "xml_layout": definition,
        "template": preview.template, "print": bindings,
    });
    Ok(Review { schema, table, invoice, snapshot, preview, print, billing })
}

/// Run the external local helper after releasing the read snapshot. Issuing
/// repeats the data read in its write transaction and checks the same XML.
async fn read(
    db: &DatabaseContext,
    role: &str,
    request: &api::InvoiceDocumentRequest,
    operation: Operation,
) -> Result<(Review, LocalCheck), Status> {
    let mut tx = db.begin().await.map_err(database)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx).await.map_err(database)?;
    let mut seen = review(&mut tx, role, request, operation).await?;
    // No renderer or validator needs the database, so a slow one holds no connection.
    tx.rollback().await.map_err(database)?;
    let local = if seen.billing && operation != Operation::Print {
        LocalValidators::load(db).await.check(&seen.preview.xml).await
    } else {
        LocalCheck::Skipped
    };
    seen.apply_validation(&local);
    Ok((seen, local))
}

/// Prints the rows as they are now, whether or not the invoice is issued.
pub(super) async fn print(
    db: &DatabaseContext,
    role: &str,
    request: &api::InvoiceDocumentRequest,
) -> Result<DocumentPdf, Status> {
    let (Review { print, preview, .. }, _) = read(db, role, request, Operation::Print).await?;
    let print = print.ok_or_else(|| Status::failed_precondition(preview.pdf_unavailable))?;
    print.pdf(&preview.issue_date, Purpose::Preview).await
}

pub(super) async fn preview(
    db: &DatabaseContext,
    role: &str,
    request: &api::InvoiceDocumentRequest,
) -> Result<api::OutgoingInvoicePreview, Status> {
    read(db, role, request, Operation::Preview).await?.0.render(Purpose::Preview).await
}

pub(super) async fn issue(
    db: &DatabaseContext,
    role: &str,
    actor: Uuid,
    request: &api::IssueOutgoingInvoiceRequest,
) -> Result<api::IssuedInvoice, Status> {
    let document = request.document.as_ref().ok_or_else(stale)?;
    let (seen, local) = read(db, role, document, Operation::Confirm).await?;
    if !seen.preview.can_issue {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-invoice-original-required"));
    }
    let approved = seen.render(Purpose::Issue).await?;
    if approved.review_sha256 != request.review_sha256 {
        return Err(stale());
    }
    let _plans = crate::catalog::shared::read_plan_cache::read_before_save(db).await;
    write_transaction::retry(|| async {
        let mut tx = write_transaction::begin(db).await?;
        let mut current = review(&mut tx, role, document, Operation::Issue).await?;
        // Repeat authorization and capture under lock. Only the exact
        // reviewed inputs can reuse the PDF rendered before this transaction.
        current.apply_validation(&local);
        if current != seen {
            return Err(stale());
        }
        let input = issuance::Issue {
            invoice: &current.invoice,
            preview: &approved,
            request,
            snapshot: &current.snapshot,
        };
        let issued = issuance::store(&mut tx, current.schema, current.table, actor, input).await?;
        row_lifecycle::seal_after_posting(
            &mut tx, current.table, document.record_id, "einvoicing_issue", issued.id.to_string(), actor,
        ).await?;
        // Use the manual issue posting (fv), never the provider's acceptance (fs).
        let mut workspace = None;
        let event = RecordEvent::Sealed {
            pool: db.pool(),
            at: issued.issued_at.parse().map_err(internal)?,
            by: SealedBy::Document,
            workspace: &mut workspace,
        };
        crate::capabilities::registry().record_event(
            &mut TransactionScope::Borrowed(&mut tx), current.table, document.record_id, event,
        ).await?;
        // A person is waiting for the result. A missing version refuses the
        // issue with its reason, exactly like any other save.
        let workspace = workspace.as_deref().unwrap_or(&document.profile_name);
        write_transaction::commit_rows(tx, Some(actor), workspace).await?;
        Ok(issued)
    }).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::modules::einvoicing::{format::Severity, local_validation::Report};

    async fn reviewed(value: &str, check: &LocalCheck) -> api::OutgoingInvoicePreview {
        let mut review = Review {
            schema: 3,
            table: 5,
            invoice: api::PreparedInvoice::default(),
            snapshot: json!({"table": 5, "record": 4, "data": {"extra": value}}),
            preview: api::OutgoingInvoicePreview { can_issue: true, ..Default::default() },
            print: None,
            billing: true,
        };
        review.apply_validation(check);
        review.render(Purpose::Preview).await.unwrap()
    }

    #[test]
    fn only_layout_failures_can_be_acknowledged_as_a_missing_file() {
        for code in [Code::Internal, Code::DataLoss, Code::PermissionDenied, Code::Unavailable] {
            assert!(!unavailable(&Status::new(code, "failure")));
        }
        assert!(unavailable(&Status::invalid_argument("invalid XML")));
    }

    #[test]
    fn only_the_person_chooses_a_template() {
        let one = api::InvoiceTemplate {
            template_name: "Faktúra".into(), template_version_id: 1, may_use: true, ..Default::default()
        };
        let hidden = api::InvoiceTemplate { may_use: false, ..one.clone() };
        let refused = |templates: &[api::InvoiceTemplate]| {
            let error = render::choose(templates, None).unwrap_err();
            error.metadata().get("kompress-message-key").unwrap().to_str().unwrap().to_owned()
        };
        assert_eq!(refused(&[]), "server-outgoing-no-template");
        assert_eq!(refused(&[hidden]), "server-outgoing-no-template");
        assert_eq!(refused(std::slice::from_ref(&one)), "server-outgoing-many-templates");
        assert_eq!(render::choose(std::slice::from_ref(&one), Some(&one)).unwrap(), one);
    }

    #[test]
    fn a_busy_renderer_cannot_be_acknowledged_as_a_missing_pdf() {
        use common::grpc_error::{DOCUMENT_RENDERER_BUSY_REASON, ERROR_REASON_METADATA_KEY};

        let mut error = Status::resource_exhausted("capacity");
        assert!(missing_pdf(&error));
        error.metadata_mut().insert(
            ERROR_REASON_METADATA_KEY, tonic::metadata::MetadataValue::from_static(DOCUMENT_RENDERER_BUSY_REASON),
        );
        assert!(!missing_pdf(&error));
        assert!(missing_pdf(&Status::failed_precondition("invalid template")));
    }

    #[tokio::test]
    async fn data_only_review_binds_values_even_without_a_template_or_mapping() {
        let original = reviewed("before", &LocalCheck::Skipped).await;
        let fresh = reviewed("after", &LocalCheck::Skipped).await;
        assert!(original.xml.is_empty() && original.pdf.is_empty() && original.can_issue);
        assert_ne!(original.review_sha256, fresh.review_sha256);
        assert_eq!(original, reviewed("before", &LocalCheck::Skipped).await);
    }

    #[tokio::test]
    async fn the_review_binds_the_local_report_and_only_errors_require_an_override() {
        let warning = reviewed("x", &LocalCheck::Attempted(Some(Report::fixture(Some(Severity::Warning))))).await;
        let error = reviewed("x", &LocalCheck::Attempted(Some(Report::fixture(Some(Severity::Error))))).await;
        assert!(error.can_issue && warning.can_issue);
        assert!(error.requires_validation_override && !warning.requires_validation_override);
        assert_ne!(warning.review_sha256, error.review_sha256);
        assert_eq!(error.official_validation.unwrap().issues[0].rule_id, "TEST-001");
        let unavailable = reviewed("x", &LocalCheck::Attempted(None)).await;
        assert_eq!(unavailable.issues[0].severity(), api::Severity::Warning);
        assert!(!unavailable.requires_validation_override);
    }
}
