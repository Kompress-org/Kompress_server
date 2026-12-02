//! The archive's API. Other modules store through [`store_on`] inside their
//! own transaction, so a record and what it documents commit together.

use common::proto::komp_ac::legal_archive as api;
use serde_json::{Value, json};
use sqlx::PgConnection;
use tonic::Status;
use uuid::Uuid;

use super::storage::{self, Filter, NewEntry};
use super::{EntryKind, invalid_entry, retention, text};
use crate::db::DatabaseContext;
use crate::documents::DocumentFormat;
use crate::modules::xml;

/// The profile's schema id, if the archive is enabled for it.
pub(crate) async fn require_enabled(
    connection: &mut PgConnection,
    profile: &str,
) -> Result<i64, Status> {
    let schema_id =
        crate::catalog::shared::table_resolution::require_data_scope(&mut *connection, profile)
            .await?;
    let modules = crate::capabilities::for_profile_on(&mut *connection, profile).await?;
    if !modules.contains(super::ID) {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-73a793f299e9",
            &[("v0", super::ID.to_string())],
        ));
    }
    Ok(schema_id)
}

pub(crate) struct Store {
    pub kind: EntryKind,
    pub title: String,
    pub media_type: String,
    pub content: Vec<u8>,
    /// Derived from text and XML content when empty.
    pub search_text: String,
    /// (table definition id, record id)
    pub source: Option<(i64, i64)>,
    pub metadata: Value,
    pub archived_by: Option<Uuid>,
}

/// Keeps a record for the profile, for ten years, and returns its id.
pub(crate) async fn store_on(
    connection: &mut PgConnection,
    schema_id: i64,
    store: Store,
) -> Result<i64, Status> {
    let (today, archived_at) = storage::clock(&mut *connection).await?;
    let retain_until = retention::default_retain_until(today)?;
    store_with_retention_on(connection, schema_id, store, retain_until, archived_at).await
}

/// Keeps a record until `retain_until`, stamped with `archived_at`.
pub(crate) async fn store_with_retention_on(
    connection: &mut PgConnection,
    schema_id: i64,
    store: Store,
    retain_until: jiff::civil::Date,
    archived_at: jiff::Timestamp,
) -> Result<i64, Status> {
    let search_text = if store.search_text.trim().is_empty() {
        text::searchable(&store.media_type, &store.content)
    } else {
        store.search_text
    };
    storage::store_on(
        connection,
        NewEntry {
            schema_id,
            kind: store.kind,
            title: store.title,
            media_type: store.media_type,
            content: store.content,
            search_text,
            source: store.source,
            metadata: store.metadata,
            archived_by: store.archived_by,
            retain_until,
            archived_at,
        },
    )
    .await
}

/// Resolves the requested retention day and archive timestamp from a single
/// database clock query; empty input falls back to ten years from today.
pub(crate) async fn resolve_retention(
    connection: &mut PgConnection,
    input: &str,
) -> Result<(jiff::civil::Date, jiff::Timestamp), Status> {
    let (today, archived_at) = storage::clock(connection).await?;
    let requested = retention::parse_optional(input, today)?;
    let retain_until = retention::resolve(requested, today)?;
    Ok((retain_until, archived_at))
}

async fn resolve_source(
    connection: &mut PgConnection,
    profile: &str,
    source: Option<&api::SourceRecord>,
) -> Result<Option<(i64, i64)>, Status> {
    let Some(source) = source else {
        return Ok(None);
    };
    if source.record_id <= 0 {
        return Err(invalid_entry("the source record id must be positive"));
    }
    let table = crate::catalog::shared::table_resolution::resolve_visible_table(
        &mut *connection,
        profile,
        &source.table_name,
    )
    .await?;
    Ok(Some((table.table_definition_id, source.record_id)))
}

fn metadata(json: &str) -> Result<Value, Status> {
    if json.trim().is_empty() {
        return Ok(json!({}));
    }
    serde_json::from_str(json).map_err(|error| invalid_entry(format!("metadata: {error}")))
}

async fn stored(
    connection: &mut PgConnection,
    schema_id: i64,
    profile: &str,
    id: i64,
) -> Result<api::Entry, Status> {
    storage::get(connection, schema_id, profile, id)
        .await?
        .ok_or_else(|| crate::error::internal("the stored record is missing"))
}

pub async fn store_file(
    db: &DatabaseContext,
    request: api::StoreFileRequest,
    actor: Option<Uuid>,
) -> Result<api::Entry, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, &request.profile_name).await?;
    let source = resolve_source(&mut tx, &request.profile_name, request.source.as_ref()).await?;
    let (retain_until, archived_at) = resolve_retention(&mut tx, &request.retain_until).await?;
    let id = store_with_retention_on(
        &mut tx,
        schema_id,
        Store {
            kind: EntryKind::File,
            title: request.title,
            media_type: request.media_type,
            content: request.content,
            search_text: request.search_text,
            source,
            metadata: metadata(&request.metadata_json)?,
            archived_by: actor,
        },
        retain_until,
        archived_at,
    )
    .await?;
    let entry = stored(&mut tx, schema_id, &request.profile_name, id).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(entry)
}

/// Archives a document revision; a draft is finalized in the same commit.
/// Retrying an archived revision returns its entry; different content for it
/// is rejected as already existing.
pub async fn store_document(
    db: &DatabaseContext,
    request: api::StoreDocumentRequest,
    actor: Option<Uuid>,
) -> Result<api::Entry, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, &request.profile_name).await?;
    let (retain_until, archived_at) = resolve_retention(&mut tx, &request.retain_until).await?;
    let frozen = crate::documents::freeze_document(
        &mut tx,
        &request.profile_name,
        request.document_id,
        request.expected_version_number,
        request.rendered_output,
        &request.renderer_version,
    )
    .await
    .map_err(crate::documents::status)?;
    let snapshot = &frozen.snapshot;
    let template = &frozen.template_version;
    let output_sha256 = crate::digest::sha256_hex(&frozen.output);
    if let Some((existing_id, existing_sha256)) =
        storage::find_document_entry(&mut tx, schema_id, snapshot.document_run_id, snapshot.id)
            .await?
    {
        if existing_sha256 != output_sha256 {
            return Err(Status::already_exists(
                "This document revision is already archived with different content",
            ));
        }
        let entry = stored(&mut tx, schema_id, &request.profile_name, existing_id).await?;
        tx.commit().await.map_err(crate::error::internal)?;
        return Ok(entry);
    }
    let title = match request.title.trim() {
        "" => format!(
            "{} {} v{}",
            template.template_name, snapshot.document_run_id, snapshot.version_number
        ),
        title => title.to_string(),
    };
    let id = store_with_retention_on(
        &mut tx,
        schema_id,
        Store {
            kind: EntryKind::Document,
            title,
            media_type: match frozen.format {
                DocumentFormat::Typst => "application/pdf",
                DocumentFormat::PlainText => "text/plain",
            }
            .into(),
            content: frozen.output,
            search_text: String::new(),
            source: snapshot
                .source_records
                .first()
                .map(|source| (source.table_def_id, source.record_id)),
            // Everything needed to show how the output came about.
            metadata: json!({
                "document_id": snapshot.document_run_id,
                "snapshot_id": snapshot.id,
                "version_number": snapshot.version_number,
                "template_version_id": template.id,
                "template_name": template.template_name,
                "format": frozen.format,
                "source_records": snapshot.source_records,
                "data": snapshot.data,
                "data_sha256": snapshot.data_sha256,
                "template_source": template.source_code,
                "template_source_sha256": template.source_sha256,
                "renderer_version": template.renderer_version,
            }),
            archived_by: actor,
        },
        retain_until,
        archived_at,
    )
    .await?;
    let entry = stored(&mut tx, schema_id, &request.profile_name, id).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(entry)
}

pub async fn store_xml(
    db: &DatabaseContext,
    request: api::StoreXmlRequest,
    actor: Option<Uuid>,
) -> Result<api::Entry, Status> {
    let template = xml::service::template(db, &request.profile_name, &request.mapping).await?;
    store_xml_with_template(db, request, &template, actor).await
}

/// Archives a record rendered through `template`, the one the caller
/// authorized; `request.mapping` is not looked up again.
pub(crate) async fn store_xml_with_template(
    db: &DatabaseContext,
    request: api::StoreXmlRequest,
    template: &xml::service::Template,
    actor: Option<Uuid>,
) -> Result<api::Entry, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, &request.profile_name).await?;
    xml::service::require_enabled(&mut tx, &request.profile_name).await?;
    let (retain_until, archived_at) = resolve_retention(&mut tx, &request.retain_until).await?;
    let (xml, table_id) =
        xml::service::export_template_on(&mut tx, schema_id, template, request.record_id).await?;
    let title = match request.title.trim() {
        "" => format!("{} {}", template.name, request.record_id),
        title => title.to_string(),
    };
    let id = store_with_retention_on(
        &mut tx,
        schema_id,
        Store {
            kind: EntryKind::Xml,
            title,
            media_type: "application/xml".into(),
            content: xml.into_bytes(),
            search_text: String::new(),
            source: Some((table_id, request.record_id)),
            metadata: json!({ "mapping": template.name }),
            archived_by: actor,
        },
        retain_until,
        archived_at,
    )
    .await?;
    let entry = stored(&mut tx, schema_id, &request.profile_name, id).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(entry)
}

/// The record with its content.
pub async fn get_entry(db: &DatabaseContext, profile: &str, id: i64) -> Result<api::Entry, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    let found = storage::get(&mut tx, schema_id, profile, id).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    found.ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-3e8b1d7f2c64"))
}

pub async fn list_entries(
    db: &DatabaseContext,
    request: &api::ListEntriesRequest,
) -> Result<Vec<api::Entry>, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, &request.profile_name).await?;
    let source = resolve_source(&mut tx, &request.profile_name, request.source.as_ref()).await?;
    let entries = storage::list(
        &mut tx,
        schema_id,
        &request.profile_name,
        Filter {
            source,
            kind: EntryKind::from_proto(request.kind)?,
            limit: match request.limit {
                1..=500 => i64::from(request.limit),
                _ => 100,
            },
            before_id: (request.before_id > 0).then_some(request.before_id),
        },
    )
    .await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(entries)
}

/// Verifies every record in the profile's archive chain from genesis onward.
pub async fn verify_chain(
    db: &DatabaseContext,
    profile: &str,
) -> Result<api::VerifyChainResponse, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    let report = super::chain::inspect_chain_on(&mut tx, schema_id).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(api::VerifyChainResponse {
        valid: report.valid,
        verified_count: i64::try_from(report.verified_count).map_err(crate::error::internal)?,
        broken_entry_id: report.broken_entry_id,
        detail: report.detail,
    })
}
