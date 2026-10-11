use common::proto::komp_ac::single_entry_accounting as api;
use jiff_sqlx::ToSqlx;
use sqlx::PgConnection;
use tonic::Status;
use uuid::Uuid;

use super::journal;
use super::model::{self, StoredChoice};
use super::storage;

/// The book of the classes a receivable or payable may have.
pub(super) fn class_book(kind: api::ObligationKind) -> api::ClassBook {
    match kind {
        api::ObligationKind::Receivable => api::ClassBook::Receivable,
        api::ObligationKind::Payable | api::ObligationKind::Unspecified => api::ClassBook::Payable,
    }
}

/// The statement line of an obligation: its own when it names one, otherwise
/// its class's.
pub(super) fn statement_item(kind: api::ObligationKind, class: &api::BookClass, value: i32) -> Result<api::StatementItem, Status> {
    let selected = if value == 0 { class.statement_item } else { value };
    model::class_statement_item(class_book(kind), selected)
        .map_err(|_| Status::invalid_argument("The statement classification must match the obligation's asset or liability side"))
}

/// Saves a receivable or payable. Its value comes from posting lines; a new
/// obligation may be recorded together with the posting of its document.
pub(super) async fn save(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    actor: Uuid,
    request: api::SaveObligationRequest,
) -> Result<api::Obligation, Status> {
    let input = request
        .obligation
        .ok_or_else(|| Status::invalid_argument("A receivable or payable is required"))?;
    let id = model::optional_id(&input.id, "obligation")?;
    let kind: api::ObligationKind = model::choice(input.kind, "obligation kind")?;
    let document = model::text(&input.document_number, "document number", true, 256)?;
    let counterparty = model::text(&input.counterparty, "counterparty", true, 512)?;
    let description = model::text(&input.description, "description", false, 4096)?;
    let issued = model::date(&input.issued_on, "issue date")?;
    let due = model::date(&input.due_on, "due date")?;
    if due < issued {
        return Err(Status::invalid_argument(
            "The due date cannot precede the issue date",
        ));
    }
    crate::column_types::money::require_iso_currency_code(&input.currency)
        .map_err(Status::invalid_argument)?;
    let source = storage::validate_source(connection, schema, role, input.source.as_ref()).await?;
    let previous = match id {
        Some(id) => Some(storage::obligation(connection, schema, id, None).await?),
        None => None,
    };
    let class = super::books::assigned_class(connection, schema, &input.class_id, class_book(kind), previous.as_ref().map(|value| value.class_id.as_str())).await?;
    // Zero follows the class's statement line, also after the class changes.
    statement_item(kind, &storage::book_class(connection, schema, class).await?, input.statement_item)?;
    let id = if let (Some(id), Some(previous)) = (id, previous) {
        if request.posting.is_some() {
            return Err(Status::invalid_argument(
                "Record later changes of a receivable or payable as separate postings",
            ));
        }
        if model::id(&input.revision, "revision")?
            != model::id(&previous.revision, "stored revision")?
        {
            return Err(Status::aborted(
                "This obligation has changed; reload it before saving",
            ));
        }
        let used: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM single_entry_posting_lines WHERE schema_id = $1 AND obligation_id = $2)")
            .bind(schema).bind(id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        // The issue date places the obligation in the books of each period,
        // and its class decides its valuation and statement line.
        if used
            && (previous.kind != input.kind
                || previous.currency != input.currency
                || model::date(&previous.issued_on, "stored issue date")? != issued
                || previous.class_id != input.class_id)
        {
            return Err(Status::failed_precondition(
                "A receivable or payable with postings must retain its kind, currency, issue date and class; record a separate document",
            ));
        }
        sqlx::query(
            "UPDATE single_entry_obligations SET kind = $3, document_number = $4, counterparty = $5, issued_on = $6, due_on = $7,
                description = $8, currency = $9, source_table_id = $10, source_record_id = $11, source_revision = $12,
                class_id = $13, statement_item = $14, revision = revision + 1
             WHERE schema_id = $1 AND id = $2",
        ).bind(schema).bind(id).bind(kind.storage()).bind(document).bind(counterparty).bind(issued.to_sqlx()).bind(due.to_sqlx())
            .bind(description).bind(&input.currency)
            .bind(source.map(|value| value.table)).bind(source.map(|value| value.record)).bind(source.map(|value| value.revision))
            .bind(class).bind(input.statement_item)
            .execute(&mut *connection).await.map_err(crate::error::internal)?;
        id
    } else {
        if !input.revision.is_empty() {
            return Err(Status::invalid_argument(
                "A new obligation cannot specify an existing revision",
            ));
        }
        sqlx::query_scalar(
            "INSERT INTO single_entry_obligations
                (schema_id, kind, document_number, counterparty, issued_on, due_on, description, currency,
                 source_table_id, source_record_id, source_revision, created_by, class_id, statement_item)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14) RETURNING id",
        ).bind(schema).bind(kind.storage()).bind(document).bind(counterparty).bind(issued.to_sqlx()).bind(due.to_sqlx())
            .bind(description).bind(&input.currency)
            .bind(source.map(|value| value.table)).bind(source.map(|value| value.record)).bind(source.map(|value| value.revision)).bind(actor)
            .bind(class).bind(input.statement_item)
            .fetch_one(&mut *connection).await.map_err(crate::error::internal)?
    };
    record_revision(connection, schema, id, actor).await?;
    if let Some(posting) = &request.posting {
        journal::record(connection, schema, role, actor, posting, Some(id)).await?;
    }
    storage::obligation(connection, schema, id, None).await
}

pub(super) async fn record_revision(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
    actor: Uuid,
) -> Result<(), Status> {
    let current = storage::obligation(connection, schema, id, None).await?;
    sqlx::query("INSERT INTO single_entry_obligation_revisions (schema_id, obligation_id, revision, snapshot, changed_by) VALUES ($1, $2, $3, $4, $5)")
        .bind(schema).bind(id).bind(model::id(&current.revision, "revision")?).bind(serde_json::to_value(current).map_err(crate::error::internal)?).bind(actor)
        .execute(connection).await.map_err(crate::error::internal)?;
    Ok(())
}
