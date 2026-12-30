use crate::tables_data::audit_events::{RowAuditEventKind, RowAuditEventSpec, record_row_audit_event};
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::column_mapping::TableColumnMapping;
pub(crate) use crate::tables_data::ledger_position::ledger_column_names;
use crate::catalog::shared::schema_qualifier::quote_identifier as quote;
use std::collections::BTreeMap;

use crate::search::{SearchIndexOperation, enqueue_search_index_job};
use crate::tables_data::row_locks::{self, RowLockLevel};
use crate::tables_data::write_transaction;
use common::proto::kompress::tables_data::{
    SaveRowVersionRequest, TableUpdateImpactRequest,
    TableUpdateImpactResponse,
};
use serde_json::Value;
use sqlx::{PgPool, Postgres, Row, Transaction};
use tonic::Status;
use uuid::Uuid;

use crate::catalog::shared::table_resolution::{
    ResolvedTable, require_data_scope, resolve_visible_table,
};

pub async fn table_update_impact(
    db_pool: &PgPool,
    request: TableUpdateImpactRequest,
) -> Result<TableUpdateImpactResponse, Status> {
    let mut tx = db_pool
        .begin()
        .await
        .map_err(internal("start impact transaction"))?;
    require_data_scope(&mut *tx, &request.profile_name).await?;
    let target =
        resolve_visible_table(&mut *tx, &request.profile_name, &request.table_name).await?;
    current_version(&mut tx, &target, request.id).await?;
    // Editing a source no longer changes another profile's accepted values.
    Ok(TableUpdateImpactResponse::default())
}

pub async fn save_row_version(
    db_pool: &PgPool,
    request: SaveRowVersionRequest,
    actor_id: Uuid,
) -> Result<SavedRowVersion, Status> {
    write_transaction::retry(|| save_row_version_attempt(db_pool, &request, actor_id)).await
}

async fn save_row_version_attempt(
    db_pool: &PgPool,
    request: &SaveRowVersionRequest,
    actor_id: Uuid,
) -> Result<SavedRowVersion, Status> {
    if request.expected_revision < 1 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-a5be743ab7ed",
        ));
    }
    let mut tx = write_transaction::begin(db_pool).await?;
    require_data_scope(&mut *tx, &request.profile_name).await?;
    let target =
        resolve_visible_table(&mut *tx, &request.profile_name, &request.table_name).await?;
    let source =
        crate::catalog::shared::table_source::load(&mut *tx, target.table_definition_id).await?;
    crate::catalog::shared::features::require(
        &mut *tx,
        target.table_definition_id,
        common::proto::kompress::table_definition::CatalogFeature::SaveRowVersions,
    )
    .await?;
    let loaded = load_row_snapshot(
        &mut tx, &target, &source, request.id, actor_id, Some(request.expected_revision),
        SnapshotPurpose::OwnedChild,
    ).await?;
    guard_version_save(&mut tx, &request.profile_name, &target, &source, request.id, &loaded, actor_id).await?;
    let saved = store_row_snapshot(&mut tx, &target, &source, request.id, loaded, actor_id).await?;
    if source.storage.is_none() {
        enqueue_search_index_job(
            &mut tx,
            &target.schema_name,
            &target.table_name,
            request.id,
            SearchIndexOperation::Upsert,
        )
        .await
        .map_err(internal("enqueue saved row version for search indexing"))?;
    }
    write_transaction::commit(tx, Some(actor_id)).await?;
    Ok(saved)
}

async fn guard_version_save(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    target: &ResolvedTable,
    source: &crate::catalog::shared::table_source::TableSource,
    row_id: i64,
    loaded: &RowSnapshot,
    actor_id: Uuid,
) -> Result<(), Status> {
    crate::tables_data::row_locks::guard_row_mutation(
        tx,
        target.schema_id,
        target.table_definition_id,
        row_id,
        &[],
        crate::tables_data::row_locks::RowMutationKind::SaveVersion,
    )
    .await?;
    let lifecycle = crate::table_definition::lifecycle_policy::load_table_lifecycle_policy(
        &mut **tx,
        target.table_definition_id,
    )
    .await?;
    crate::tables_data::row_locks::guard_stored_owners(
        tx, source, target.table_definition_id, &lifecycle, row_id,
    ).await?;
    guard_locked_row(tx, profile, target, source, &loaded.columns, row_id, loaded.revision, actor_id)
        .await?;
    Ok(())
}

/// Pin the current business data for an immutable consumer. Protected rows
/// can be read but must keep their live version, revision and locks intact.
pub(crate) async fn preserve_row_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    source: &crate::catalog::shared::table_source::TableSource,
    row_id: i64,
    actor_id: Uuid,
) -> Result<i64, Status> {
    preserve(tx, target, source, row_id, actor_id, SnapshotPurpose::Consumer).await
}

/// A new consumer may reuse the previous snapshot. Before changing an
/// already referenced generation, that exact generation has to be stored.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SnapshotPurpose {
    Consumer,
    OwnedChild,
    BeforeChange,
}

pub(super) async fn preserve(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    source: &crate::catalog::shared::table_source::TableSource,
    row_id: i64,
    actor_id: Uuid,
    purpose: SnapshotPurpose,
) -> Result<i64, Status> {
    let protected = if purpose == SnapshotPurpose::BeforeChange {
        false
    } else if source.storage.is_none() {
        !row_locks::owners_editable(tx, target.table_definition_id, row_id).await?
    } else {
        row_locks::list_row_locks(tx, target.schema_id, target.table_definition_id, row_id)
            .await?.iter().any(|lock| lock.lock_level != RowLockLevel::Columns)
    };
    // A pin of a protected generation is immutable until the final lock
    // release advances the live version. Reuse it even if the table gained
    // a column or an empty owned collection since the original capture.
    if protected {
        let pinned = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
            "SELECT live.version FROM {} live WHERE live.id = $1 AND NOT live.deleted AND {}
               AND EXISTS (SELECT 1 FROM table_row_versions saved
                           WHERE saved.table_definition_id = $2 AND saved.source_row_id = live.id
                             AND saved.version_number = live.version)
             FOR UPDATE",
            source.physical_relation(), source.scope_predicate(),
        )))
        .bind(row_id)
        .bind(target.table_definition_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(row_error)?;
        if let Some(version) = pinned {
            verify_row_version_digest(tx, target.table_definition_id, row_id, version).await?;
            return Ok(version);
        }
    }
    let child_purpose = match purpose {
        SnapshotPurpose::Consumer => SnapshotPurpose::Consumer,
        _ => SnapshotPurpose::OwnedChild,
    };
    let loaded = load_row_snapshot(tx, target, source, row_id, actor_id, None, child_purpose).await?;
    if purpose != SnapshotPurpose::BeforeChange {
        // A protected pin shares the live generation until the final unlock.
        // Ignore only counters, keeping owned membership, link versions and ledger IDs.
        let previous = sqlx::query_scalar::<_, i64>(
            "SELECT version_number FROM table_row_versions
             WHERE table_definition_id = $1 AND source_row_id = $2 AND version_number IN ($3, $3 - 1)
               AND snapshot - 'row_revision' - 'version' = $4::jsonb - 'row_revision' - 'version'
             ORDER BY version_number DESC LIMIT 1",
        ).bind(target.table_definition_id).bind(row_id).bind(loaded.version)
            .bind(&loaded.snapshot).fetch_optional(&mut **tx).await.map_err(row_error)?;
        if let Some(version) = previous {
            return Ok(version);
        }
        if super::link_positions::unchanged_owned_child(
            tx, target.table_definition_id, row_id, loaded.version, &loaded.snapshot,
        ).await? {
            return Ok(loaded.version - 1);
        }
    }
    let version = loaded.version;
    if protected {
        append_row_snapshot(tx, target, row_id, &loaded, actor_id).await?;
    } else {
        guard_version_save(tx, &target.schema_name, target, source, row_id, &loaded, actor_id).await?;
        store_row_snapshot(tx, target, source, row_id, loaded, actor_id).await?;
    }
    if source.storage.is_none() {
        enqueue_search_index_job(
            tx, &target.schema_name, &target.table_name, row_id, SearchIndexOperation::Upsert,
        ).await.map_err(internal("enqueue preserved row for search indexing"))?;
    }
    Ok(version)
}

/// A row version saved by [`save_row_version_in_tx`].
#[derive(Debug)]
pub struct SavedRowVersion {
    pub saved_version: i64,
    pub saved_at: jiff::Timestamp,
    /// Profiles whose saved records read the saved version.
    pub affected_profiles: Vec<String>,
    /// The live row's version after the snapshot.
    pub current_version: i64,
    pub row_revision: i64,
}

/// The live row's exposed values, as a version snapshot stores them.
struct RowSnapshot {
    snapshot: Value,
    restore_from: Option<i64>,
    revision: i64,
    version: i64,
    columns: Vec<TableColumnMapping>,
}

// '$' cannot occur in a physical identifier. The digest covers this metadata
// while jsonb_populate_record exposes only the row's actual columns.
const LEDGER_ENTRY_IDS: &str = "$ledger_entry_ids";

/// Saves the live row as its current version and advances the row to the
/// next version, inside the caller's transaction. The caller has already
/// checked the row's revision, its locks and the module hooks; it holds the
/// row `FOR UPDATE` from here on.
pub(crate) async fn save_row_version_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    source: &crate::catalog::shared::table_source::TableSource,
    row_id: i64,
    actor_id: Uuid,
) -> Result<SavedRowVersion, Status> {
    save_before_edit(tx, target, source, row_id, actor_id, None).await
}

pub(super) async fn save_before_edit(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    source: &crate::catalog::shared::table_source::TableSource,
    row_id: i64,
    actor_id: Uuid,
    restore_from: Option<i64>,
) -> Result<SavedRowVersion, Status> {
    let mut loaded = load_row_snapshot(tx, target, source, row_id, actor_id, None, SnapshotPurpose::OwnedChild).await?;
    loaded.restore_from = restore_from;
    store_row_snapshot(tx, target, source, row_id, loaded, actor_id).await
}

async fn load_row_snapshot(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    source: &crate::catalog::shared::table_source::TableSource,
    row_id: i64,
    actor_id: Uuid,
    expected_revision: Option<i64>,
    child_purpose: SnapshotPurpose,
) -> Result<RowSnapshot, Status> {
    let qualified_table = source.physical_relation();
    let scope = source.scope_predicate();
    let mut columns = crate::catalog::shared::column_mapping::load_table_column_mappings(
        &mut **tx,
        target.table_definition_id,
        &[],
    )
    .await
    .map_err(row_error)?;
    let mut extra =
        crate::tables_data::source_extra_columns(&mut **tx, target.table_definition_id).await?;
    let virtual_columns = crate::catalog::shared::link_paths::virtual_columns(tx, target.table_definition_id).await?;
    // A table with only overridable projections still has virtual effective
    // values. Retain the raw override and the displayed copy separately.
    let projected = source.link_paths.is_some().then(|| columns.clone());
    columns.retain(|column| !virtual_columns.contains(&column.physical_name));
    extra.retain(|column| !virtual_columns.contains(column));
    let selection = super::row_history::HistoryColumns::new(&columns);
    let typed_fields = selection.select(tx, target.table_definition_id, &columns, &extra, "current_row.").await?;
    let mut json_fields = vec![
        "('id', to_jsonb(current_row.id))".to_owned(),
        "('deleted', to_jsonb(current_row.deleted))".to_owned(),
        "('row_revision', to_jsonb(current_row.row_revision))".to_owned(),
        "('version', to_jsonb(current_row.version))".to_owned(),
    ];
    for column in &columns {
        if common::system_column::is_internal_column(&column.physical_name)
            || column.field_type.is_temporal() || column.field_type.is_decimal()
        {
            continue;
        }
        json_fields.push(format!(
            "('{}', to_jsonb(current_row.{}))",
            column.physical_name.replace("'", "''"),
            quote(&column.physical_name),
        ));
    }
    for name in &extra {
        json_fields.push(format!(
            "('{}', to_jsonb(current_row.{}))",
            name.replace("'", "''"),
            quote(name)
        ));
    }
    let json_fields = json_fields.join(", ");
    let snapshot_sql = format!(
        "SELECT (SELECT jsonb_object_agg(value.name, value.data) FROM (VALUES {json_fields}) AS value(name, data)) AS snapshot, {typed_fields} FROM {qualified_table} current_row \
         WHERE id = $1 AND deleted = FALSE AND {scope} FOR UPDATE"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(snapshot_sql))
        .bind(row_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(internal("load row for version saving"))?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-43bf7c34cc60"))?;
    let revision: i64 = row.try_get("row_revision").map_err(row_error)?;
    if let Some(expected) = expected_revision
        && revision != expected
    {
        return Err(super::row_stale_status(
            "server-detail-1cd51e15d842",
            &[
                ("v0", row_id.to_string()),
                ("v1", expected.to_string()),
                ("v2", revision.to_string()),
            ],
        ));
    }
    let version: i64 = row.try_get("version").map_err(row_error)?;
    let mut snapshot: Value = row.try_get("snapshot").map_err(row_error)?;
    let mut typed = selection.read(&row, &columns)?;
    let values = snapshot.as_object_mut()
        .ok_or_else(|| crate::error::internal("Saved version snapshot is not a row"))?;
    // SQL rehydration uses canonical scalars. The history descriptor keeps
    // the complete typed cell, including the amount's original currency.
    for (name, cell) in typed.iter() {
        if matches!(cell, Cell::Temporal(_) | Cell::Money(_) | Cell::Decimal(_) | Cell::Empty) {
            values.insert(name.clone(), match cell {
                Cell::Empty => Value::Null,
                _ => Value::String(cell.to_string()),
            });
        }
    }
    let created_at: Option<jiff_sqlx::Timestamp> = row.try_get("created_at").map_err(row_error)?;
    values.insert("created_at".into(), created_at.map_or(Value::Null, |v| Value::String(v.to_jiff().to_string())));
    if let Some(storage) = &source.storage {
        let values = snapshot
            .as_object_mut()
            .ok_or_else(|| crate::error::internal("Saved version snapshot is not a row"))?;
        values.retain(|physical, _| {
            matches!(
                physical.as_str(),
                "id" | "deleted" | "row_revision" | "version" | "created_at"
            ) || storage
                .columns
                .iter()
                .any(|column| column.physical_name == *physical)
                || storage
                    .links
                    .iter()
                    .any(|link| link.version_column == *physical)
        });
    }
    let modes = super::value_overrides::manual_modes(tx, target.table_definition_id, row_id).await?;
    if modes.values().any(|manual| *manual) {
        // Keep the explanation and its author with the original generation.
        // Match by column identity so a subsequent rename cannot lose it.
        let saved = super::value_overrides::records(tx, target.table_definition_id, &[row_id]).await?
            .remove(&row_id).ok_or_else(|| crate::error::internal("Missing override evidence"))?;
        snapshot["$value_overrides"] = serde_json::to_value(saved).map_err(crate::error::internal)?;
    }
    if !modes.is_empty() {
        snapshot["$manual"] = serde_json::to_value(modes).map_err(crate::error::internal)?;
    }
    super::link_positions::snapshot(tx, target.table_definition_id, source, row_id, &mut snapshot).await?;
    super::row_history::capture_fields(
        tx, target, source, row_id, &columns, projected.as_deref(), &row, &typed, &mut snapshot,
    ).await?;
    if let Some(held) = sqlx::query_scalar::<_, Value>(
        "SELECT lookup_values FROM table_row_lookup_suspensions
         WHERE schema_id = $1 AND table_definition_id = $2 AND row_id = $3",
    )
    .bind(target.schema_id)
    .bind(target.table_definition_id)
    .bind(row_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(row_error)? {
        snapshot["$suspended_lookups"] = held;
    }
    let ledger_columns = ledger_column_names(tx, target.table_definition_id, &columns).await?;
    typed.retain(|name, _| ledger_columns.contains(name));
    let balances = typed;
    if !balances.is_empty() {
        let ids = crate::ledgers::numeric::ledger::column_entry_ids(
            tx, target.schema_id, target.table_definition_id, row_id, &balances,
        )
        .await?;
        snapshot[LEDGER_ENTRY_IDS] = serde_json::to_value(ids).map_err(crate::error::internal)?;
    }
    if source.storage.is_none() {
        super::owned_history::capture(tx, target, row_id, &mut snapshot, actor_id, child_purpose).await?;
    }
    Ok(RowSnapshot {
        snapshot,
        restore_from: None,
        revision,
        version,
        columns,
    })
}

/// Movement IDs by stable physical column. A present key with `None` means
/// the stream had not started. An absent key makes no claim about that column.
/// Pass an ID to [`crate::ledgers::numeric::get_column_ledger_entry`] to read
/// the exact movement even after further postings or an alias change.
pub async fn row_version_ledger_entry_ids(
    conn: &mut sqlx::PgConnection,
    schema_id: i64,
    table_definition_id: i64,
    source_row_id: i64,
    version_number: i64,
) -> Result<BTreeMap<String, Option<i64>>, Status> {
    let ids: Value = sqlx::query_scalar(
        "SELECT COALESCE(saved.snapshot -> $5::TEXT, '{}'::JSONB)
         FROM table_row_versions saved
         JOIN table_definitions owner ON owner.id = saved.table_definition_id
         WHERE owner.schema_id = $1 AND saved.table_definition_id = $2
           AND saved.source_row_id = $3 AND saved.version_number = $4",
    )
    .bind(schema_id)
    .bind(table_definition_id)
    .bind(source_row_id)
    .bind(version_number)
    .bind(LEDGER_ENTRY_IDS)
    .fetch_optional(conn)
    .await
    .map_err(internal("load row version ledger entries"))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-004fac34ae2c"))?;
    serde_json::from_value(ids).map_err(crate::error::data_loss)
}

pub(crate) fn canonical_json_bytes(value: &serde_json::Value) -> Vec<u8> {
    let mut canonical = value.clone();
    canonical.sort_all_objects();
    serde_json::to_vec(&canonical).expect("JSON values serialize")
}

pub fn canonical_json_sha256(value: &serde_json::Value) -> String {
    crate::digest::sha256_hex(&canonical_json_bytes(value))
}

pub async fn verify_row_version_digest(
    conn: &mut sqlx::PgConnection,
    table_definition_id: i64,
    source_row_id: i64,
    version_number: i64,
) -> Result<String, Status> {
    verified_snapshot(conn, table_definition_id, source_row_id, version_number).await?
        .map(|(_, digest)| digest)
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-004fac34ae2c"))
}

pub(super) async fn verified_snapshot(
    conn: &mut sqlx::PgConnection,
    table_definition_id: i64,
    source_row_id: i64,
    version_number: i64,
) -> Result<Option<(Value, String)>, Status> {
    let saved: Option<(Value, String)> = sqlx::query_as(
        "SELECT snapshot, snapshot_sha256 FROM table_row_versions
         WHERE table_definition_id = $1 AND source_row_id = $2 AND version_number = $3",
    )
    .bind(table_definition_id)
    .bind(source_row_id)
    .bind(version_number)
    .fetch_optional(conn)
    .await
    .map_err(internal("load row version digest"))?;
    let Some((snapshot, stored)) = saved else { return Ok(None) };
    let computed = canonical_json_sha256(&snapshot);
    if !stored.is_empty() && stored != computed {
        return Err(crate::i18n::status(tonic::Code::DataLoss, "server-d6bfe6f3b660"));
    }
    Ok(Some((snapshot, computed)))
}

async fn append_row_snapshot(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    row_id: i64,
    loaded: &RowSnapshot,
    actor_id: Uuid,
) -> Result<jiff::Timestamp, Status> {
    let snapshot_sha256 = canonical_json_sha256(&loaded.snapshot);
    // Historical reads freeze every stored link, including a live LOOKUP.
    // Index their targets even if the referencing row later changes or disappears.
    let saved_at = sqlx::query_scalar::<_, jiff_sqlx::Timestamp>(
        "WITH saved AS (
             INSERT INTO table_row_versions
                 (table_definition_id, source_row_id, version_number, source_row_revision,
                  snapshot, saved_by, snapshot_sha256)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (table_definition_id, source_row_id, version_number) DO NOTHING
             RETURNING table_definition_id, snapshot, saved_at
         ), pins AS (
             INSERT INTO table_row_version_links (target_table_id, target_row_id, target_version)
             SELECT link.linked_table_id, (saved.snapshot ->> col.physical_name)::BIGINT,
                    (saved.snapshot ->> link.version_column_name)::BIGINT
             FROM saved
             JOIN table_definition_links link ON link.source_table_id = saved.table_definition_id
             JOIN table_definition_columns col ON col.id = link.column_id
             WHERE saved.snapshot ->> col.physical_name IS NOT NULL
               AND saved.snapshot ->> link.version_column_name IS NOT NULL
             UNION ALL
             SELECT (pin ->> 'table')::bigint, (pin ->> 'id')::bigint, (pin ->> 'version')::bigint
             FROM saved CROSS JOIN LATERAL jsonb_array_elements(saved.snapshot -> '$link_pins') pin
             UNION ALL
             SELECT (pin ->> 'table')::bigint, (pin ->> 'id')::bigint, (pin ->> 'version')::bigint
             FROM saved CROSS JOIN LATERAL jsonb_array_elements(saved.snapshot -> '$suspended_lookups' -> '$pins') pin
             ON CONFLICT DO NOTHING
         )
         SELECT saved_at FROM saved",
    )
    .bind(target.table_definition_id)
    .bind(row_id)
    .bind(loaded.version)
    .bind(loaded.revision)
    .bind(&loaded.snapshot)
    .bind(actor_id)
    .bind(snapshot_sha256)
    .fetch_optional(&mut **tx)
    .await
    .map_err(internal("store row version"))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::AlreadyExists, "server-6315c7c6fee2"))?;
    record_row_audit_event(
        &mut **tx,
        RowAuditEventSpec {
            schema_id: target.schema_id,
            table_definition_id: Some(target.table_definition_id),
            row_id: Some(row_id),
            event_kind: RowAuditEventKind::VersionSaved,
            actor_id: Some(actor_id),
            row_revision: Some(loaded.revision),
            version_number: Some(loaded.version),
            reason: String::new(),
            details: match loaded.restore_from {
                Some(version) => serde_json::json!({ "restored_from": version }),
                None => serde_json::json!({}),
            },
        },
    )
    .await?;
    Ok(saved_at.to_jiff())
}

async fn store_row_snapshot(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    source: &crate::catalog::shared::table_source::TableSource,
    row_id: i64,
    loaded: RowSnapshot,
    actor_id: Uuid,
) -> Result<SavedRowVersion, Status> {
    let saved_at = append_row_snapshot(tx, target, row_id, &loaded, actor_id).await?;
    let advance_sql = format!(
        "UPDATE {} SET version = version + 1 WHERE id = $1 AND {} RETURNING version, row_revision",
        source.physical_relation(),
        source.scope_predicate(),
    );
    let advanced = sqlx::query(sqlx::AssertSqlSafe(advance_sql))
        .bind(row_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| {
            row_locks::immutability_status(&error)
                .unwrap_or_else(|| internal("advance row version")(error))
        })?;
    Ok(SavedRowVersion {
        saved_version: loaded.version,
        saved_at,
        affected_profiles: Vec::new(),
        current_version: advanced.try_get("version").map_err(row_error)?,
        row_revision: advanced.try_get("row_revision").map_err(row_error)?,
    })
}

/// Saving a version advances `version` and `row_revision`, so a module that
/// locks the row (for example a confirmed match) must refuse it like
/// any other write. The hooks see every user column rewritten with its
/// current value. Only `BeforeWrite` runs: no business value changes, so
/// there is nothing to repost or recalculate afterwards.
#[allow(clippy::too_many_arguments)]
async fn guard_locked_row(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    target: &ResolvedTable,
    source: &crate::catalog::shared::table_source::TableSource,
    columns: &[crate::catalog::shared::column_mapping::TableColumnMapping],
    row_id: i64,
    revision: i64,
    actor_id: Uuid,
) -> Result<(), Status> {
    let logical_types: std::collections::HashMap<_, _> = columns
        .iter()
        .map(|column| (column.physical_name.clone(), column.field_type.clone()))
        .collect();
    let mut required_columns: std::collections::HashSet<String> =
        logical_types.keys().cloned().collect();
    required_columns.extend(["id", "deleted", "row_revision"].map(str::to_string));
    let columns_clause = crate::catalog::shared::row_data::stored_row_select(
        &mut **tx,
        target.table_definition_id,
        &required_columns,
        &logical_types,
        columns,
        "current_source.",
    )
    .await?;
    let read_sql = source.read_sql();
    let current = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {columns_clause} FROM {read_sql} current_source WHERE id = $1"
    )))
    .bind(row_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(internal("load row for version guards"))?;
    let previous = crate::catalog::shared::row_data::read_stored_row(
        &current,
        &required_columns,
        &logical_types,
        columns,
    )?;
    let mut changes = previous.clone();
    changes.retain(|column, _| logical_types.contains_key(column));
    crate::capabilities::registry()
        .row(
            tx,
            crate::capabilities::RowPhase::BeforeWrite,
            &crate::capabilities::RowContext {
                table: crate::capabilities::TableContext {
                    schema_id: target.schema_id,
                    profile_name,
                    table_definition_id: target.table_definition_id,
                    table_name: &target.table_name,
                    qualified_table: &read_sql,
                },
                mutation: crate::capabilities::RowMutation::Update,
                result_refresh: false,
                record_id: Some(row_id),
                revision,
                actor_id: Some(actor_id),
                previous: Some(&previous),
                changes: Some(&changes),
                options: None,
            },
        )
        .await?;
    Ok(())
}

pub(super) async fn row_has_lookup_references(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    row_id: i64,
) -> Result<bool, Status> {
    for link in load_incoming_links(tx, target.table_definition_id).await? {
        let sql = format!("SELECT EXISTS (SELECT 1 FROM {} WHERE {} = $1 AND NOT deleted)",
            link.read_source, quote(&link.link_column));
        if sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(sql))
            .bind(row_id).fetch_one(&mut **tx).await.map_err(crate::error::database)?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// A saved link can already contain a joined name. Check all the display links
/// behind each part before asking the picker for that part of the name.
async fn label_sources(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
) -> Result<Vec<(String, Vec<i64>)>, Status> {
    sqlx::query_as(
        "WITH RECURSIVE parts(name, ordinal, target) AS (
             SELECT c.display_name, array_position(t.row_display_columns, c.display_name), l.linked_table_id
             FROM active_table_definitions t
             JOIN table_definition_columns c ON c.table_definition_id = t.id AND c.display_name = ANY(t.row_display_columns)
             LEFT JOIN table_definition_links l ON l.column_id = c.id
             WHERE t.id = $1
             UNION
             SELECT p.name, p.ordinal, l.linked_table_id
             FROM parts p
             JOIN active_table_definitions t ON t.id = p.target
             JOIN table_definition_columns c ON c.table_definition_id = t.id AND c.display_name = ANY(t.row_display_columns)
             JOIN table_definition_links l ON l.column_id = c.id
         )
         SELECT name, array_remove(array_agg(target), NULL) FROM parts GROUP BY name, ordinal ORDER BY ordinal",
    )
    .bind(table)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::database)
}

/// On a refused delete, identify a live reference only if the caller can read both records.
pub(super) async fn lookup_refusal(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    row: i64,
    actor: Option<Uuid>,
) -> Result<Status, Status> {
    use crate::catalog::shared::link_paths;
    use crate::column_types::temporal::InstantText;

    let generic = || crate::i18n::status(tonic::Code::FailedPrecondition, "server-row-has-lookup-references");
    let Some(role) = sqlx::query_scalar::<_, String>("SELECT role FROM users WHERE id = $1")
        .bind(actor).fetch_optional(&mut **tx).await.map_err(crate::error::database)?
    else { return Ok(generic()) };
    let links = load_incoming_links(tx, target.table_definition_id).await?;
    let parts = label_sources(tx, target.table_definition_id).await?;
    let ids = std::iter::once(target.table_definition_id)
        .chain(links.iter().map(|link| link.source_table_id))
        .chain(parts.iter().flat_map(|(_, sources)| sources.iter().copied()))
        .collect::<Vec<_>>();
    let visible = crate::auth::rbac::guard::readable_table_definitions(&mut **tx, &role, &ids).await?;
    if !visible.contains(&target.table_definition_id) {
        return Ok(generic());
    }
    for link in links {
        if !visible.contains(&link.source_table_id) {
            continue;
        }
        let sql = format!("SELECT id FROM {} WHERE {} = $1 AND NOT deleted ORDER BY id LIMIT 1",
            link.read_source, quote(&link.link_column));
        let Some(id) = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
            .bind(row).fetch_optional(&mut **tx).await.map_err(crate::error::database)?
        else { continue };
        let Some(table) = crate::catalog::repo::tables::name_by_id(&mut **tx, link.source_table_id)
            .await.map_err(crate::error::database)?
        else { continue };
        let columns = parts.into_iter()
            .filter(|(_, sources)| sources.iter().all(|id| visible.contains(id)))
            .map(|(name, _)| name)
            .collect::<Vec<_>>();
        let mut labels = link_paths::label_rows(
            tx, target.table_definition_id, &[(row, 0)], Some(&columns),
            link_paths::MAX_DEPTH, InstantText::Canonical,
        ).await?;
        let label = link_paths::joined(&labels.remove(&(row, 0)).unwrap_or_default());
        let label = if label.is_empty() { format!("#{row}") } else { label };
        return Ok(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-row-held-by-record", &[
            ("target", target.table_name.clone()), ("label", label), ("table", table), ("id", id.to_string()),
        ]));
    }
    Ok(generic())
}

struct IncomingLink {
    read_source: String,
    source_table_id: i64,
    link_column: String,
}

async fn load_incoming_links(
    tx: &mut Transaction<'_, Postgres>,
    target_table_id: i64,
) -> Result<Vec<IncomingLink>, Status> {
    let rows = sqlx::query_as::<_, (i64, String)>(
        "SELECT l.source_table_id, c.physical_name
         FROM table_definition_links l
         JOIN active_table_definitions d ON d.id = l.source_table_id
         JOIN table_definition_columns c ON c.id = l.column_id
         WHERE l.linked_table_id = $1 AND l.mode = $2",
    )
    .bind(target_table_id)
    .bind(common::proto::kompress::table_definition::LinkMode::Lookup as i16)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::database)?;
    let mut links = Vec::with_capacity(rows.len());
    for (source_table_id, link_column) in rows {
        let source = crate::catalog::shared::table_source::load(&mut **tx, source_table_id).await?;
        links.push(IncomingLink { read_source: source.read_sql(), source_table_id, link_column });
    }
    Ok(links)
}

/// Whether a saved version or a document reads this version of the row. It goes
/// on reading it when the row is gone, if that version was saved before.
pub(super) async fn row_version_is_kept(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    row_id: i64,
    version: i64,
) -> Result<bool, Status> {
    saved_rows_reference(tx, target.table_definition_id, row_id, version).await
}

// Only independent historical consumers (saved rows and documents) need
// a generation preserved. Accepted links carry all their own values.
async fn saved_rows_reference(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    row_id: i64,
    version: i64,
) -> Result<bool, Status> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_row_version_links
         WHERE target_table_id = $1 AND target_row_id = $2 AND target_version = $3)",
    )
    .bind(table_id).bind(row_id).bind(version)
    .fetch_one(&mut **tx).await.map_err(internal("check saved row links"))
}

/// Track the last business change, including owned membership and descendant
/// edits. Version saves and no-op writes must not reset the 24-hour clock.
pub(super) async fn needs_snapshot_before_change(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    row_id: i64,
    version: i64,
    data_since: Option<jiff::Timestamp>,
    shared: bool,
) -> Result<bool, Status> {
    let changed_at = sqlx::query_scalar::<_, jiff_sqlx::Timestamp>(
        "INSERT INTO table_row_data_changes (table_definition_id, row_id, changed_at)
         VALUES ($1, $2, statement_timestamp())
         ON CONFLICT (table_definition_id, row_id) DO UPDATE SET changed_at = EXCLUDED.changed_at
         RETURNING changed_at",
    )
    .bind(table_id)
    .bind(row_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?
    .to_jiff();
    let stable = data_since.is_some_and(|since| {
        changed_at.duration_since(since) >= jiff::SignedDuration::from_hours(24)
    });
    Ok(stable || shared || saved_rows_reference(tx, table_id, row_id, version).await?)
}

async fn current_version(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    row_id: i64,
) -> Result<i64, Status> {
    let source =
        crate::catalog::shared::table_source::load(&mut **tx, target.table_definition_id).await?;
    let sql = format!(
        "SELECT version FROM {} current_source WHERE id = $1 AND deleted = FALSE FOR KEY SHARE",
        source.read_sql(),
    );
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(row_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(internal("load row version"))?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-43bf7c34cc60"))
}

fn internal(context: &'static str) -> impl FnOnce(sqlx::Error) -> Status {
    move |error| crate::error::internal(format!("Failed to {context}: {error}"))
}

fn row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Invalid saved row version: {error}"))
}
