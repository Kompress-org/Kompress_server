//! Invoices from records: preparing, calculating and creating them.

use common::proto::kompress::einvoicing as api;
use sqlx::PgConnection;
use tokio::sync::mpsc;
use tonic::Status;
use uuid::Uuid;

use super::super::service::require_enabled;
use super::draft::{self, Refusal};
use super::mapping::InvoiceSource;
use super::read::{ReadableTables, Reader, record_not_found};
use super::write::{self, Writer};
use super::{source_not_found, storage};
use crate::auth::rbac::{guard, may_read_table_definition};
use crate::capabilities::RowOptions;
use crate::catalog::shared::table_source;
use crate::db::DatabaseContext;
use crate::search::IndexCommand;
use crate::tables_data::grpc::load_user_table_preferences;
use crate::tables_data::operations::row_batch::RowBatch;
use crate::tables_data::retry::{
    TRANSACTION_MAX_ATTEMPTS, is_retryable_transaction_failure, wait_before_transaction_retry,
};

/// Who asks for an invoice.
pub(crate) struct Caller {
    pub role: String,
    pub actor: Uuid,
}

pub(crate) async fn put(
    db: &DatabaseContext,
    proto: api::InvoiceSource,
) -> Result<api::InvoiceSource, Status> {
    let profile = proto.profile_name.trim();
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    let source = InvoiceSource::resolve(&mut tx, schema_id, &proto).await?;
    storage::save(&mut tx, schema_id, &source).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(source.to_proto(profile))
}

pub(crate) async fn get(
    db: &DatabaseContext,
    role: &str,
    profile: &str,
    table: &str,
) -> Result<api::InvoiceSource, Status> {
    guard::authorize_table_read_for_role(db, role, profile, table).await?;
    let source = {
        let mut connection = db.acquire().await.map_err(crate::error::internal)?;
        let schema_id = require_enabled(&mut connection, profile).await?;
        load(&mut connection, schema_id, table).await?
    };
    if !may_read(db, role, &source).await? {
        return Err(crate::i18n::status(tonic::Code::PermissionDenied, "server-invoice-source-read"));
    }
    Ok(source.to_proto(profile))
}

/// Only the sources whose tables the role reads.
pub(crate) async fn list(db: &DatabaseContext, role: &str, profile: &str) -> Result<Vec<api::InvoiceSource>, Status> {
    let sources = {
        let mut connection = db.acquire().await.map_err(crate::error::internal)?;
        let schema_id = require_enabled(&mut connection, profile).await?;
        storage::load(&mut connection, schema_id, None).await?
    };
    let mut readable = Vec::with_capacity(sources.len());
    for source in &sources {
        if may_read(db, role, source).await? {
            readable.push(source.to_proto(profile));
        }
    }
    Ok(readable)
}

/// A source shows the columns of its tables and its constants, so seeing it
/// takes reading every one of them.
async fn may_read(db: &DatabaseContext, role: &str, source: &InvoiceSource) -> Result<bool, Status> {
    for table_id in source.read_tables() {
        if !may_read_table_definition(db, role, table_id).await? {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(crate) async fn delete(db: &DatabaseContext, profile: &str, table: &str) -> Result<(), Status> {
    let mut connection = db.acquire().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut connection, profile).await?;
    let source = load(&mut connection, schema_id, table).await?;
    if !storage::delete(&mut connection, source.table.id).await? {
        return Err(source_not_found(table));
    }
    Ok(())
}

async fn load(connection: &mut PgConnection, schema_id: i64, table: &str) -> Result<InvoiceSource, Status> {
    let table_id = crate::catalog::repo::tables::local_id_in_schema(&mut *connection, schema_id, table.trim())
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| source_not_found(table))?;
    storage::load(connection, schema_id, Some(table_id))
        .await?
        .pop()
        .ok_or_else(|| source_not_found(table))
}

/// A source the caller may read in full.
struct ReadableSource {
    schema_id: i64,
    source: InvoiceSource,
    tables: ReadableTables,
    timezone: String,
}

async fn open(
    db: &DatabaseContext,
    caller: &Caller,
    profile: &str,
    table: &str,
) -> Result<ReadableSource, Status> {
    let (schema_id, source) = {
        let mut connection = db.acquire().await.map_err(crate::error::internal)?;
        let schema_id = require_enabled(&mut connection, profile).await?;
        // Whether a source exists is told only to those who may read its table.
        guard::authorize_table_read_for_role(db, &caller.role, profile, table).await?;
        (schema_id, load(&mut connection, schema_id, table).await?)
    };
    let tables = ReadableTables {
        record: guard::authorize_table_read_for_role(db, &caller.role, profile, &source.table.name).await?,
        lines: guard::authorize_table_read_for_role(db, &caller.role, profile, &source.line_table.name).await?,
    };
    if !may_read(db, &caller.role, &source).await? {
        return Err(crate::i18n::status(tonic::Code::PermissionDenied, "server-invoice-source-read"));
    }
    let timezone = load_user_table_preferences(db, caller.actor).await?.timezone;
    Ok(ReadableSource { schema_id, source, tables, timezone })
}

pub(crate) async fn prepare(
    db: &DatabaseContext,
    caller: &Caller,
    request: &api::PrepareInvoiceRequest,
) -> Result<api::PrepareInvoiceResponse, Status> {
    use api::prepare_invoice_response::Result as Outcome;
    let readable = open(db, caller, &request.profile_name, &request.table_name).await?;
    let outcome = async {
        let reader = Reader::open(db, &request.profile_name, &readable.timezone).await;
        let mut tx = db.begin().await.map_err(crate::error::internal)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(crate::error::internal)?;
        let draft = reader.draft(&mut tx, &readable.source, &readable.tables, request.record_id).await?;
        let invoice_table = write::table_id(&mut tx, readable.schema_id, write::INVOICES).await?;
        let recorded = sqlx::query_scalar!(
            "SELECT invoice_ids FROM einvoicing_source_records
             WHERE table_id = $1 AND record_id = $2 AND invoice_table_id = $3",
            readable.source.table.id,
            request.record_id,
            invoice_table,
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(crate::error::internal)?
        .unwrap_or_default();
        Ok(api::PreparedInvoice {
            missing: draft::missing(&draft),
            draft: Some(draft::to_proto(&draft)?),
            invoice_ids: existing_invoices(&mut tx, invoice_table, &recorded).await?,
        })
    }
    .await;
    let result = match outcome {
        Ok(prepared) => Outcome::Prepared(prepared),
        Err(Refusal::Problem(problem)) => Outcome::Problem(problem),
        Err(Refusal::Failed(status)) => return Err(status),
    };
    Ok(api::PrepareInvoiceResponse { result: Some(result) })
}

pub(crate) fn calculate(draft: &api::InvoiceDraft) -> Result<api::CalculateInvoiceResponse, Status> {
    use api::calculate_invoice_response::Result as Outcome;
    let result = match draft::from_proto(draft).and_then(|draft| draft::calculate(&draft)) {
        Ok(invoice) => Outcome::Invoice(draft::calculated_to_proto(&invoice)?),
        Err(Refusal::Problem(problem)) => Outcome::Problem(problem),
        Err(Refusal::Failed(status)) => return Err(status),
    };
    Ok(api::CalculateInvoiceResponse { result: Some(result) })
}

enum Created {
    New(i64),
    Existing(i64),
}

pub(crate) async fn create(
    db: &DatabaseContext,
    indexer: &mpsc::Sender<IndexCommand>,
    caller: &Caller,
    request: &api::CreateInvoiceRequest,
) -> Result<api::CreateInvoiceResponse, Status> {
    use api::create_invoice_response::Result as Outcome;
    let readable = open(db, caller, &request.profile_name, &request.table_name).await?;
    for attempt in 1..=TRANSACTION_MAX_ATTEMPTS {
        let result = match create_once(db, indexer, caller, request, &readable).await {
            Ok(Created::New(id)) => Outcome::CreatedInvoiceId(id),
            Ok(Created::Existing(id)) => Outcome::ExistingInvoiceId(id),
            Err(Refusal::Problem(problem)) => Outcome::Problem(problem),
            Err(Refusal::Failed(status))
                if attempt < TRANSACTION_MAX_ATTEMPTS && is_retryable_transaction_failure(&status) =>
            {
                tracing::warn!(attempt, "Retrying invoice creation");
                wait_before_transaction_retry(attempt).await;
                continue;
            }
            Err(Refusal::Failed(status)) => return Err(status),
        };
        return Ok(api::CreateInvoiceResponse { result: Some(result) });
    }
    Err(crate::error::internal("Invoice creation retry loop exhausted"))
}

/// One attempt. Anything but a new invoice drops the batch, which saves
/// nothing.
async fn create_once(
    db: &DatabaseContext,
    indexer: &mpsc::Sender<IndexCommand>,
    caller: &Caller,
    request: &api::CreateInvoiceRequest,
    readable: &ReadableSource,
) -> Result<Created, Refusal> {
    let source = &readable.source;
    let reader = match request.draft {
        Some(_) => None,
        None => Some(Reader::open(db, &request.profile_name, &readable.timezone).await),
    };
    let mut batch = RowBatch::begin(db, indexer, RowOptions::new(Default::default(), Vec::new())).await?;
    lock_record(batch.connection(), source.table.id, request.record_id).await?;
    let invoice_table = write::table_id(batch.connection(), readable.schema_id, write::INVOICES).await?;
    // Writing this row makes a second request for the record wait here and
    // then start over, where it sees the invoice the first one created. A row
    // lock alone would let it go on with what it read before.
    let recorded = sqlx::query_scalar!(
        "INSERT INTO einvoicing_source_records AS record (table_id, record_id, invoice_table_id)
         VALUES ($1, $2, $3)
         ON CONFLICT (table_id, record_id, invoice_table_id) DO UPDATE SET invoice_ids = record.invoice_ids
         RETURNING invoice_ids",
        source.table.id,
        request.record_id,
        invoice_table,
    )
    .fetch_one(batch.connection())
    .await
    .map_err(crate::error::internal)?;
    if !request.repeat
        && let Some(id) = existing_invoices(batch.connection(), invoice_table, &recorded).await?.pop()
    {
        return Ok(Created::Existing(id));
    }

    let draft = match (&request.draft, reader) {
        (Some(draft), _) => draft::from_proto(draft)?,
        (None, Some(reader)) => {
            reader.draft(batch.connection(), source, &readable.tables, request.record_id).await?
        }
        (None, None) => return Err(crate::error::internal("No reader for an invoice without a draft").into()),
    };
    let invoice = draft::calculate(&draft)?;
    let writer = Writer {
        profile: &request.profile_name,
        role: &caller.role,
        actor: caller.actor,
        timezone: &readable.timezone,
    };
    let id = write::insert(&mut batch, &writer, readable.schema_id, &invoice).await?;
    sqlx::query!(
        "UPDATE einvoicing_source_records SET invoice_ids = array_append(invoice_ids, $4)
         WHERE table_id = $1 AND record_id = $2 AND invoice_table_id = $3",
        source.table.id,
        request.record_id,
        invoice_table,
        id,
    )
    .execute(batch.connection())
    .await
    .map_err(crate::error::internal)?;
    batch.commit().await?;
    Ok(Created::New(id))
}

/// Keeps the record as it is until the invoice is saved.
async fn lock_record(connection: &mut PgConnection, table_id: i64, record_id: i64) -> Result<(), Status> {
    let table = table_source::load(&mut *connection, table_id).await?;
    sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE id = $1 AND deleted = FALSE AND {} FOR UPDATE",
        table.physical_relation(),
        table.scope_predicate(),
    )))
    .bind(record_id)
    .fetch_optional(connection)
    .await
    .map_err(crate::error::internal)?
    .map(|_| ())
    .ok_or_else(record_not_found)
}

/// Which of the recorded invoices were not deleted since, oldest first.
async fn existing_invoices(
    connection: &mut PgConnection,
    invoice_table: i64,
    recorded: &[i64],
) -> Result<Vec<i64>, Status> {
    if recorded.is_empty() {
        return Ok(Vec::new());
    }
    let invoices = table_source::load(&mut *connection, invoice_table).await?;
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT invoice.id FROM {} invoice WHERE invoice.id = ANY($1) AND invoice.deleted = FALSE ORDER BY invoice.id",
        invoices.read_sql(),
    )))
    .bind(recorded)
    .fetch_all(connection)
    .await
    .map_err(crate::error::internal)
}
