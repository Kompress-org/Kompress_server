//! The archive's API. Other modules store through [`store_on`] inside their
//! own transaction, so the index and queued bytes commit with the business record.

use common::proto::kompress::legal_archive as api;
use serde_json::{Value, json};
use sqlx::PgConnection;
use tonic::Status;
use uuid::Uuid;

use super::storage::{self, Filter, NewEntry};
use super::{EntryKind, invalid_entry, retention, text};
use crate::db::DatabaseContext;
use crate::modules::xml;
use crate::tables_data::write_transaction;

pub use super::documents::store_document;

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

/// A new record must be readable from the queue in its own transaction.
pub(super) async fn stored(
    connection: &mut PgConnection,
    schema_id: i64,
    profile: &str,
    id: i64,
) -> Result<api::Entry, Status> {
    storage::get(connection, schema_id, id)
        .await?
        .ok_or_else(|| crate::error::internal("the stored record is missing"))?
        .with_content(profile, None)
        .await
}

pub async fn store_file(
    db: &DatabaseContext,
    request: api::StoreFileRequest,
    actor: Option<Uuid>,
) -> Result<api::Entry, Status> {
    write_transaction::retry(|| store_file_attempt(db, &request, actor)).await
}

async fn store_file_attempt(
    db: &DatabaseContext,
    request: &api::StoreFileRequest,
    actor: Option<Uuid>,
) -> Result<api::Entry, Status> {
    let mut tx = write_transaction::begin(db).await?;
    let schema_id = require_enabled(&mut tx, &request.profile_name).await?;
    let source = resolve_source(&mut tx, &request.profile_name, request.source.as_ref()).await?;
    let (retain_until, archived_at) = resolve_retention(&mut tx, &request.retain_until).await?;
    let id = store_with_retention_on(
        &mut tx,
        schema_id,
        Store {
            kind: EntryKind::File,
            title: request.title.clone(),
            media_type: request.media_type.clone(),
            content: request.content.clone(),
            search_text: request.search_text.clone(),
            source,
            metadata: metadata(&request.metadata_json)?,
            archived_by: actor,
        },
        retain_until,
        archived_at,
    )
    .await?;
    let entry = stored(&mut tx, schema_id, &request.profile_name, id).await?;
    write_transaction::commit(tx, actor).await?;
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
    write_transaction::retry(|| store_xml_attempt(db, &request, template, actor)).await
}

async fn store_xml_attempt(
    db: &DatabaseContext,
    request: &api::StoreXmlRequest,
    template: &xml::service::Template,
    actor: Option<Uuid>,
) -> Result<api::Entry, Status> {
    let mut tx = write_transaction::begin(db).await?;
    let schema_id = require_enabled(&mut tx, &request.profile_name).await?;
    xml::service::require_enabled(&mut tx, &request.profile_name).await?;
    let (retain_until, archived_at) = resolve_retention(&mut tx, &request.retain_until).await?;
    let xml::service::ExportedRecord { xml, table_id, .. } =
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
    write_transaction::commit(tx, actor).await?;
    Ok(entry)
}

/// The record with its content.
pub async fn get_entry(db: &DatabaseContext, profile: &str, id: i64) -> Result<api::Entry, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    let found = storage::get(&mut tx, schema_id, id).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    let entry = found.ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-3e8b1d7f2c64"))?;
    entry.with_content(profile, db.archive_pool()).await
}

pub async fn list_entries(
    db: &DatabaseContext,
    request: &api::ListEntriesRequest,
) -> Result<Vec<api::Entry>, Status> {
    list_entries_page(db, request).await.map(|page| page.entries)
}

/// One page of entries, newest first; `next_before_id` continues the listing.
pub async fn list_entries_page(
    db: &DatabaseContext,
    request: &api::ListEntriesRequest,
) -> Result<api::ListEntriesResponse, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, &request.profile_name).await?;
    let source = resolve_source(&mut tx, &request.profile_name, request.source.as_ref()).await?;
    let query = request.query.trim();
    let page = storage::list(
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
            query: (!query.is_empty()).then(|| query.to_string()),
        },
    )
    .await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(api::ListEntriesResponse {
        entries: page.entries,
        has_more: page.has_more,
        next_before_id: page.next_before_id,
    })
}

/// Verifies every record in the profile's archive chain from genesis onward.
pub async fn verify_chain(
    db: &DatabaseContext,
    profile: &str,
) -> Result<api::VerifyChainResponse, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    // A follow-up lookup for a concurrent append needs a fresh snapshot.
    sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .execute(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    let report = super::chain::inspect_chain_on(&mut tx, schema_id, db.archive_pool()).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(api::VerifyChainResponse {
        valid: report.valid,
        verified_count: i64::try_from(report.verified_count).map_err(crate::error::internal)?,
        broken_entry_id: report.broken_entry_id,
        detail: report.detail,
    })
}
