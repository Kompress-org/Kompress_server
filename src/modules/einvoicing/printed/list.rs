//! Historical PDF-only issues are identified by their original invoice seal.

use common::proto::kompress::einvoicing as api;
use tonic::{Code, Status};

use crate::auth::rbac;
use crate::db::DatabaseContext;
use crate::documents::DocumentFormat;
use crate::modules::einvoicing::{prepared, service, storage};
use crate::modules::xml;

const PAGE: usize = 25;

/// The retired PDF-only workflow stored the exact run as invoice:<id>.
/// A generic document, even one issued from the same row and template,
/// is never an invoice or evidence of delivery.
pub(in crate::modules::einvoicing) fn closed_sql(schema: &str, table: &str, row: &str) -> String {
    let owner = DocumentFormat::PlainText.module_id();
    format!(
        "EXISTS (SELECT 1 FROM table_row_locks closing
                 WHERE closing.schema_id = {schema} AND closing.table_definition_id = {table} AND closing.row_id = {row}
                   AND closing.lock_level = 'sealed' AND closing.owner_module = '{owner}'
                   AND closing.owner_ref ~ '^invoice:[1-9][0-9]*$')"
    )
}

pub(in crate::modules::einvoicing) async fn closed(
    db: &mut sqlx::PgConnection, schema: i64, table: i64, record: i64,
) -> Result<bool, Status> {
    let sql = format!("SELECT {}", closed_sql("$1", "$2", "$3"));
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql)).bind(schema).bind(table).bind(record)
        .fetch_one(db).await.map_err(crate::error::database)
}

#[derive(sqlx::FromRow)]
struct Original {
    record: i64,
    run: i64,
    profile: String,
    template: String,
    revision: i32,
    at: jiff_sqlx::Timestamp,
}

pub(in crate::modules::einvoicing) async fn page(
    db: &DatabaseContext,
    role: &str,
    request: &api::ListPrintedInvoicesRequest,
) -> Result<api::ListPrintedInvoicesResponse, Status> {
    if request.before_id < 0 {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-postman-page",
        ));
    }
    let mut tx = db.begin().await.map_err(crate::error::database)?;
    let schema = service::require_enabled(&mut tx, &request.profile_name).await?;
    let channel = storage::setup(&mut tx, schema).await?;
    let table = channel.table_id;
    rbac::authorize_catalogue_read_on(&mut tx, role, table).await?;
    if !crate::documents::attached::installed(&mut tx).await? {
        return Ok(api::ListPrintedInvoicesResponse::default());
    }
    let mut originals = sqlx::query_as::<_, Original>(
        "SELECT DISTINCT ON (closing.row_id) closing.row_id AS record, cycle.document_run_id AS run,
                profile.name AS profile, template.template_name AS template,
                cycle.last_revision AS revision, cycle.finalized_at AS at
         FROM table_row_locks closing
         JOIN doc_draft_cycles cycle ON closing.owner_ref = 'invoice:' || cycle.document_run_id::text
         JOIN doc_snapshots snapshot ON snapshot.schema_id = cycle.schema_id
              AND snapshot.document_run_id = cycle.document_run_id AND snapshot.version_number = cycle.last_revision
         JOIN doc_versions version ON version.id = snapshot.template_version_id
         JOIN doc_templates template ON template.id = version.template_id AND template.schema_id = doc_library_schema_id()
         JOIN schemas profile ON profile.id = cycle.schema_id
         WHERE closing.schema_id = $1 AND closing.table_definition_id = $2
           AND closing.lock_level = 'sealed' AND closing.owner_module = $3
           AND ($4 = 0 OR closing.row_id < $4)
           AND cycle.finalized_at IS NOT NULL AND cycle.discarded_at IS NULL
           AND (snapshot.source_records->0->>'table_def_id')::bigint = closing.table_definition_id
           AND (snapshot.source_records->0->>'record_id')::bigint = closing.row_id
         ORDER BY closing.row_id DESC, cycle.document_version LIMIT $5",
    ).bind(schema).bind(table).bind(DocumentFormat::PlainText.module_id())
        .bind(request.before_id).bind(PAGE as i64 + 1)
        .fetch_all(&mut *tx).await.map_err(crate::error::database)?;
    let next_before_id = if originals.len() > PAGE {
        originals.truncate(PAGE);
        originals[PAGE - 1].record
    } else {
        0
    };
    let records = originals.iter().map(|original| original.record).collect::<Vec<_>>();
    let mut headers = match prepared::read(&mut tx, role, schema, &channel, &records, true).await {
        Ok(headers) => headers,
        Err(error) if super::super::outgoing::unavailable(&error) => Default::default(),
        Err(error) => return Err(error),
    };
    tx.rollback().await.map_err(crate::error::internal)?;
    let invoices = originals.into_iter().map(|original| {
        // The recorded issue is still readable when today's layout cannot
        // supply a summary. No corrections can be proposed in that case.
        let prepared::Header { invoice, drafts } = headers.remove(&original.record).unwrap_or_else(|| prepared::Header {
            invoice: api::PreparedInvoice { record_id: original.record, unreadable: true, ..Default::default() },
            drafts: Vec::new(),
        });
        api::ClosedInvoice {
            invoice: Some(invoice),
            document: Some(api::PrintedInvoice {
                profile_name: original.profile,
                document_id: original.run,
                version_number: original.revision,
                template_name: original.template,
                issued_at: original.at.to_jiff().to_string(),
            }),
            draft_kinds: drafts.into_iter().map(Into::into).collect(),
        }
    });
    Ok(api::ListPrintedInvoicesResponse {
        invoices: invoices.collect(),
        next_before_id,
    })
}

/// The issued original that a correction starts from: its table, record, XML
/// and mapping, as a delivery keeps them.
pub(in crate::modules::einvoicing) async fn source(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    schema: i64,
    record: i64,
) -> Result<Option<(i64, i64, String, String)>, Status> {
    let channel = storage::setup(tx, schema).await?;
    if let Some((xml, mapping)) = super::super::issuance::original(tx, schema, channel.table_id, record).await? {
        return Ok(Some((channel.table_id, record, xml, mapping)));
    }
    if !closed(tx, schema, channel.table_id, record).await? {
        return Ok(None);
    }
    storage::lock_channel(tx, schema, &channel.name).await?;
    let (_, base) = xml::service::mapping_on(tx, schema, &channel.mapping).await?;
    let (layout, template) = service::select_layout(tx, schema, &channel, record, base).await?;
    let exported = prepared::export(tx, schema, &template, record, None).await?;
    Ok(Some((
        channel.table_id,
        record,
        exported.xml,
        layout.mapping,
    )))
}
