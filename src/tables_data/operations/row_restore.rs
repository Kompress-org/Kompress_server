//! Restore the editable inputs of one saved generation. Membership, generated
//! outputs, ledger postings and issued documents are independent of this action.
use std::collections::{BTreeMap, HashMap, HashSet};

use common::field_type::FieldType;
use common::proto::kompress::table_definition::CatalogFeature;
use common::proto::kompress::tables_data::{
    PutTableDataRequest, RowRestoreChange, RowRestoreRequest, RowRestoreResponse,
};
use sqlx::{PgConnection, PgPool};
use tokio::sync::mpsc;
use tonic::{Code, Status};
use uuid::Uuid;

use super::{put_table_data, row_history};
use crate::auth::rbac;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::column_mapping::{TableColumnMapping, load_table_column_mappings};
use crate::catalog::shared::table_resolution::{require_data_scope, resolve_visible_table};
use crate::catalog::shared::table_source;
use crate::column_types::storage::Storage;
use crate::error::internal;
use crate::search::{IndexCommand, IndexCommandData, notify_indexer};
use crate::table_definition::lifecycle_policy::{
    declared_ledger_projection_columns_in_tx, load_table_lifecycle_policy,
};
use crate::tables_data::row_locks::{self, RowMutationKind};

fn stale() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-row-restore-stale")
}

async fn excluded(conn: &mut PgConnection, table_id: i64) -> Result<HashSet<String>, Status> {
    let derived: Vec<String> = sqlx::query_scalar(
        "SELECT target_column FROM table_scripts WHERE table_definitions_id = $1
         UNION SELECT output.physical_name
               FROM table_definition_link_projections projection
               JOIN table_definition_columns output ON output.id = projection.output_column_id
               WHERE output.table_definition_id = $1",
    ).bind(table_id).fetch_all(&mut *conn).await.map_err(internal)?;
    let mut excluded = derived.into_iter().collect::<HashSet<_>>();
    excluded.extend(declared_ledger_projection_columns_in_tx(conn, table_id).await?);
    // Module bindings can store an internal identity while accepting a
    // public key on input. Never replay one as the other.
    let bindings = crate::capabilities::registry().value_bindings(conn, table_id).await?;
    excluded.extend(bindings.import_bindings().into_iter().map(|binding| binding.physical_name.to_owned()));
    for posting in crate::ledgers::posting::load(&mut *conn, table_id).await? {
        excluded.extend(posting.row_columns().map(str::to_owned));
    }
    Ok(excluded)
}

fn restored_value(
    column: &TableColumnMapping, field: &row_history::Field, input: Option<&str>,
) -> Result<Cell, Status> {
    let Some(value) = input else { return Ok(Cell::Empty) };
    // Saved instants are UTC timestamps. The normal row writer binds civil
    // input in the provided zone, so feed it UTC civil values consistently.
    if matches!(column.field_type, FieldType::Instant(_)) {
        let instant: jiff::Timestamp = value.parse().map_err(crate::error::data_loss)?;
        return Ok(Cell::Temporal(instant.to_zoned(jiff::tz::TimeZone::UTC).datetime().to_string()));
    }
    if Storage::of(&column.field_type) == Some(Storage::Text) {
        return Ok(Cell::Text(value.to_owned()));
    }
    Cell::parse(value, &column.field_type, field.currency.as_deref(), &column.display_name)
}

/// A changed reference is a fresh selection. Bind its current revision to
/// the preview so a subsequent change cannot silently refresh copied data.
async fn review_link(
    conn: &mut PgConnection,
    role: &str,
    column: &TableColumnMapping,
    id: i64,
    saved: &serde_json::Value,
) -> Result<(i64, i64, i64), Status> {
    let (target, key): (i64, String) = sqlx::query_as(
        "SELECT linked_table_id, version_column_name FROM table_definition_links WHERE column_id = $1",
    ).bind(column.id).fetch_optional(&mut *conn).await.map_err(internal)?.ok_or_else(stale)?;
    rbac::authorize_catalogue_on(conn, role, target, rbac::action::READ).await?;
    if let Some(position) = saved["$link_positions"].get(&key)
        && (position["table"].as_i64() != Some(target) || position["id"].as_i64() != Some(id))
    {
        return Err(stale());
    }
    let source = table_source::load(&mut *conn, target).await?;
    let revision: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT row_revision FROM {} linked WHERE linked.id = $1 AND NOT linked.deleted",
        source.read_sql(),
    ))).bind(id).fetch_optional(&mut *conn).await.map_err(internal)?.ok_or_else(stale)?;
    Ok((target, id, revision))
}

pub(crate) async fn run(
    pool: &PgPool,
    request: RowRestoreRequest,
    authorized_table_id: i64,
    actor: Uuid,
    role: &str,
    phone_country: &str,
    indexer: Option<&mpsc::Sender<IndexCommand>>,
) -> Result<RowRestoreResponse, Status> {
    if request.id < 1 || request.version < 1 {
        return Err(crate::i18n::status(Code::InvalidArgument, "server-b89bcb2411b4"));
    }
    if indexer.is_some() && request.preview_token.is_empty() {
        return Err(stale());
    }
    let mut tx = pool.begin().await.map_err(internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .execute(&mut *tx).await.map_err(internal)?;
    require_data_scope(&mut *tx, &request.profile_name).await?;
    let table = resolve_visible_table(&mut *tx, &request.profile_name, &request.table_name).await?;
    let table_id = table.table_definition_id;
    if authorized_table_id != table_id { return Err(stale()) }
    crate::catalog::shared::features::require(&mut *tx, table_id, CatalogFeature::SaveRowVersions).await?;
    let schema_revision: i64 = sqlx::query_scalar(
        "SELECT row_revision FROM table_definitions WHERE id = $1 AND NOT deleted FOR SHARE",
    ).bind(table_id).fetch_one(&mut *tx).await.map_err(internal)?;
    let source = table_source::load(&mut *tx, table_id).await?;
    // Restoration is supported on user-managed records. A module remains
    // responsible for its own business commands and any corresponding undo.
    if source.storage.is_some() {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-row-restore-module"));
    }
    let locked: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT row_revision FROM {} WHERE id = $1 AND NOT deleted AND {} FOR UPDATE",
        source.physical_relation(), source.scope_predicate(),
    ))).bind(request.id).fetch_optional(&mut *tx).await.map_err(internal)?;
    let revision = locked.ok_or_else(row_history::missing)?;
    let policy = load_table_lifecycle_policy(&mut *tx, table_id).await?;
    row_locks::guard_stored_owners(&mut tx, &source, table_id, &policy, request.id).await?;
    let columns = load_table_column_mappings(&mut *tx, table_id, &[]).await.map_err(internal)?;
    let visibility = crate::capabilities::for_table_on(&mut tx, table_id).await?
        .column_visibility(&table.table_name, &columns)?;
    let snapshot = row_history::snapshot(&mut tx, table_id, request.id, request.version)
        .await?.ok_or_else(row_history::missing)?;
    let historic = row_history::saved_fields(&snapshot, &columns, &visibility)?
        .into_iter().map(|field| (field.id, field)).collect::<BTreeMap<_, _>>();
    let current = row_history::live_fields(&mut tx, &table, &source, request.id, &columns, &visibility)
        .await?.ok_or_else(row_history::missing)?;
    let live = current.fields.iter().map(|field| (field.id, field)).collect::<BTreeMap<_, _>>();
    let mut ignored = excluded(&mut tx, table_id).await?;
    ignored.extend(policy.owner_link_column);
    let aliases = crate::catalog::shared::option_aliases::load_output_aliases(&mut *tx, table_id).await?;
    let mut data = HashMap::new();
    let mut changed = Vec::new();
    let mut targets = Vec::new();
    let mut response = RowRestoreResponse {
        current_version: current.version,
        row_revision: current.revision,
        ..Default::default()
    };
    for column in &columns {
        let (Some(old), Some(now)) = (historic.get(&column.id), live.get(&column.id)) else { continue };
        if column.generated_from_physical_column.is_some()
            || column.generated_role.is_some()
            || ignored.contains(&column.physical_name)
            || old.physical != column.physical_name
            || old.field_type != now.field_type
            || old.currency != now.currency
            || old.value == now.value
        {
            continue;
        }
        let after = old.public_value(&aliases, &column.display_name);
        let cell = restored_value(column, old, after.as_deref())?;
        if let Cell::Link { id, .. } = &cell {
            targets.push(review_link(&mut tx, role, column, *id, &snapshot).await?);
        }
        data.insert(column.display_name.clone(), cell.to_proto());
        changed.push(column.physical_name.clone());
        response.changes.push(RowRestoreChange {
            column: column.display_name.clone(),
            before: now.public_value(&aliases, &column.display_name),
            after,
            field_type: column.field_type.name().to_owned(),
        });
    }
    row_locks::guard_row_mutation(
        &mut tx, table.schema_id, table_id, request.id, &changed, RowMutationKind::Update,
    ).await?;
    let preview = response.changes.iter().map(|change| (
        &change.column, &change.field_type, &change.before, &change.after,
    )).collect::<Vec<_>>();
    let token = crate::digest::sha256_hex(&serde_json::to_vec(&(
        actor, &request.profile_name, table.schema_id, table_id, schema_revision, request.id,
        request.version, revision, current.version, preview, targets,
    )).map_err(internal)?);
    let Some(indexer) = indexer else {
        tx.rollback().await.map_err(internal)?;
        if !data.is_empty() { response.preview_token = token; }
        return Ok(response);
    };
    if data.is_empty() || token != request.preview_token || current.revision != revision {
        return Err(stale());
    }
    let update = PutTableDataRequest {
        profile_name: request.profile_name.clone(),
        table_name: request.table_name.clone(),
        id: request.id,
        expected_revision: revision,
        data,
    };
    let written = put_table_data::restore_row_in_transaction(
        pool, &mut tx, update, actor, indexer, phone_country, request.version,
    ).await?;
    let restored = row_history::live_fields(&mut tx, &table, &source, request.id, &columns, &visibility)
        .await?.ok_or_else(stale)?;
    if current.version.checked_add(1) != Some(restored.version)
        || restored.revision != written.row_revision
        || !changed.iter().all(|physical| restored.fields.iter().any(|field| {
            &field.physical == physical && historic.get(&field.id).is_some_and(|old| {
                old.value == field.value && old.currency == field.currency
            })
        }))
    {
        return Err(stale());
    }
    response.current_version = restored.version;
    response.row_revision = restored.revision;
    tx.commit().await.map_err(internal)?;
    notify_indexer(indexer, IndexCommand::AddOrUpdate(IndexCommandData {
        profile_name: request.profile_name,
        table_name: request.table_name,
        row_id: request.id,
    }));
    Ok(response)
}
