//! Archiving issued documents: one entry per finalized document revision.

use std::collections::HashMap;

use common::proto::kompress::legal_archive as api;
use serde_json::json;
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;
use uuid::Uuid;

use super::service::{
    Store, require_enabled, resolve_retention, store_with_retention_on, stored,
};
use super::{EntryKind, text};
use crate::db::DatabaseContext;
use crate::documents::DocumentFormat;

/// Archives the selected issued document version.
/// Retrying an archived revision returns its entry; different content for it
/// is rejected as already existing.
pub async fn store_document(
    db: &DatabaseContext,
    request: api::StoreDocumentRequest,
    actor: Option<Uuid>,
) -> Result<api::Entry, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, &request.profile_name).await?;
    let id = store_document_on(&mut tx, schema_id, &request, actor, None).await?;
    let entry = stored(&mut tx, schema_id, &request.profile_name, id).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(entry)
}

/// The run lock in issued_document_for_archive serializes manual and automatic
/// archival. A delivery can commit both its entries in this same transaction.
pub(crate) async fn store_document_on(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    request: &api::StoreDocumentRequest,
    actor: Option<Uuid>,
    invoice_sha256: Option<&str>,
) -> Result<i64, Status> {
    let (retain_until, archived_at) = resolve_retention(tx, &request.retain_until).await?;
    let issued = crate::documents::issued_document_for_archive(
        tx,
        &request.profile_name,
        request.document_id,
        request.expected_version_number,
    )
    .await
    .map_err(crate::documents::status)?;
    let snapshot = &issued.snapshot;
    if let Some(expected) = invoice_sha256
        && snapshot.invoice_xml.as_ref().is_none_or(|invoice| invoice.xml_sha256 != expected)
    {
        return Err(crate::error::data_loss("Delivered XML differs from the issue"));
    }
    let template = &issued.template_version;
    if let Some((existing_id, existing_sha256)) =
        find_document_entry(tx, schema_id, snapshot.document_run_id, snapshot.id).await?
    {
        if existing_sha256 != issued.output.output_sha256 {
            return Err(crate::i18n::status(
                tonic::Code::AlreadyExists,
                "server-1fe5dd8501d2",
            ));
        }
        return Ok(existing_id);
    }
    let title = match request.title.trim() {
        "" => format!(
            "{} {} v{}",
            template.template_name, snapshot.document_run_id, snapshot.document_version
        ),
        title => title.to_string(),
    };
    // A PDF has no extractable words here, so Typst output is searched by the
    // data it was rendered from; plain text is searched by its own words.
    let search_text = match request.search_text.trim() {
        "" => match template.format {
            DocumentFormat::Typst => text::json_searchable(&snapshot.data),
            DocumentFormat::PlainText => String::new(),
        },
        supplied => supplied.to_string(),
    };
    let id = store_with_retention_on(
        tx,
        schema_id,
        Store {
            kind: EntryKind::Document,
            title,
            media_type: match template.format {
                DocumentFormat::Typst => "application/pdf",
                DocumentFormat::PlainText => "text/plain",
            }
            .into(),
            content: issued.output.content,
            search_text,
            source: snapshot
                .source_records
                .first()
                .map(|source| (source.table_def_id, source.record_id)),
            // Everything needed to show how the output came about.
            metadata: json!({
                "document_id": snapshot.document_run_id,
                "snapshot_id": snapshot.id,
                "version_number": snapshot.document_version,
                "draft_version": snapshot.draft_version,
                "snapshot_revision": snapshot.version_number,
                "template_version_id": template.id,
                "template_version": template.version,
                "template_name": template.template_name,
                "format": template.format,
                "source_records": snapshot.source_records,
                "data": snapshot.data,
                "data_sha256": snapshot.data_sha256,
                "template_source": template.source_code,
                "template_source_sha256": template.source_sha256,
                "renderer_version": template.renderer_version,
                "render_provenance": render_provenance(template.format),
            }),
            archived_by: actor,
        },
        retain_until,
        archived_at,
    )
    .await?;
    Ok(id)
}

/// Who rendered the archived output: the server renders plain text itself,
/// a Typst PDF is compiled by the client and only checked for its inputs.
fn render_provenance(format: DocumentFormat) -> &'static str {
    match format {
        DocumentFormat::PlainText => "server",
        DocumentFormat::Typst => "client_supplied",
    }
}

/// The entry already archived for a document revision, as (id, content digest).
async fn find_document_entry(
    connection: &mut PgConnection,
    schema_id: i64,
    document_id: i64,
    snapshot_id: i64,
) -> Result<Option<(i64, String)>, Status> {
    sqlx::query_as(
        "SELECT id, content_sha256 FROM legal_archive
         WHERE schema_id = $1
           AND kind = 'document'
           AND metadata->>'document_id' = $2
           AND metadata->>'snapshot_id' = $3
         ORDER BY id ASC
         LIMIT 1",
    )
    .bind(schema_id)
    .bind(document_id.to_string())
    .bind(snapshot_id.to_string())
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)
}

/// The archive entries of document revisions, as
/// snapshot id -> (entry id, archived at). Revisions never archived are absent.
pub(crate) async fn find_for_snapshots(
    connection: &mut PgConnection,
    schema_id: i64,
    snapshot_ids: &[i64],
) -> Result<HashMap<i64, (i64, jiff::Timestamp)>, Status> {
    if snapshot_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let keys: Vec<String> = snapshot_ids.iter().map(i64::to_string).collect();
    let rows: Vec<(String, i64, jiff_sqlx::Timestamp)> = sqlx::query_as(
        "SELECT metadata->>'snapshot_id', id, archived_at FROM legal_archive
         WHERE schema_id = $1 AND kind = 'document' AND metadata->>'snapshot_id' = ANY($2::TEXT[])
         ORDER BY id ASC",
    )
    .bind(schema_id)
    .bind(&keys)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let mut found = HashMap::with_capacity(rows.len());
    for (snapshot_id, id, archived_at) in rows {
        let snapshot_id: i64 = snapshot_id.parse().map_err(crate::error::data_loss)?;
        // The first entry is the archived one; a revision is archived once.
        found
            .entry(snapshot_id)
            .or_insert((id, archived_at.to_jiff()));
    }
    Ok(found)
}
