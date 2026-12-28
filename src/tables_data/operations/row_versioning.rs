use crate::tables_data::audit_events::{RowAuditEventKind, RowAuditEventSpec, record_row_audit_event};
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::column_mapping::TableColumnMapping;
use crate::catalog::shared::row_data::ColumnNames;
use crate::catalog::shared::schema_qualifier::quote_identifier as quote;
use std::collections::{BTreeMap, BTreeSet};

use crate::search::{SearchIndexOperation, enqueue_search_index_job};
use crate::tables_data::row_locks::{self, RowLockLevel};
use crate::tables_data::write_transaction;
use common::proto::kompress::table_definition::ColumnDefinition;
use common::proto::kompress::tables_data::{
    SaveRowVersionRequest, TableUpdateImpactRequest,
    TableUpdateImpactResponse,
};
use serde_json::Value;
use sqlx::{Arguments, PgPool, Postgres, Row, Transaction, postgres::PgArguments};
use tonic::Status;
use uuid::Uuid;

use crate::catalog::shared::table_resolution::{
    GLOBAL_SCHEMA_NAME, ResolvedTable, require_data_scope, resolve_visible_table,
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
    let version = current_version(&mut tx, &target, request.id).await?;
    // The edit is not known yet, so every column counts as changed.
    let impact = update_impact(&mut tx, target.table_definition_id, request.id, version, None).await?;
    Ok(TableUpdateImpactResponse {
        affected_profiles: impact.profiles.into_iter().collect(),
    })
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
    let mut saved = store_row_snapshot(&mut tx, &target, &source, request.id, loaded, actor_id).await?;
    saved.affected_profiles = profiles_using_version(&mut tx, &target, request.id, saved.saved_version)
        .await?.into_iter().collect();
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

pub(crate) async fn ledger_column_names(
    conn: &mut sqlx::PgConnection,
    table_id: i64,
    columns: &[TableColumnMapping],
) -> Result<BTreeSet<String>, Status> {
    if !columns.iter().any(|column| column.field_type.is_numeric()) {
        return Ok(BTreeSet::new());
    }
    let stored = crate::catalog::repo::tables::columns_by_id(conn, table_id)
        .await
        .and_then(crate::catalog::repo::required)
        .map_err(internal("load saved row ledger declarations"))?;
    let declarations: Vec<ColumnDefinition> =
        serde_json::from_value(stored).map_err(crate::error::internal)?;
    if !declarations.iter().any(|column| column.quantity_ledger) {
        return Ok(BTreeSet::new());
    }
    let names = ColumnNames::from_mappings(columns)?;
    declarations
        .iter()
        .filter(|column| column.quantity_ledger)
        .map(|column| names.physical(&column.name).map(str::to_owned))
        .collect()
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

pub async fn row_has_lookup_references(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    row_id: i64,
) -> Result<bool, Status> {
    let links: Vec<_> = load_incoming_links(tx, target.table_definition_id)
        .await?
        .into_iter()
        .filter(|link| link.mode == common::proto::kompress::table_definition::LinkMode::Lookup)
        .collect();
    if links.is_empty() {
        return Ok(false);
    }
    // LOOKUP references match any version, so the version is not used.
    Ok(!profiles_using_incoming_links(tx, links, row_id, 0)
        .await?
        .is_empty())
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
        if link.mode != common::proto::kompress::table_definition::LinkMode::Lookup
            || !visible.contains(&link.source_table_id)
        {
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

/// Whether a live record reads this version of the row.
pub async fn row_version_has_references(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    row_id: i64,
    version: i64,
) -> Result<bool, Status> {
    Ok(!profiles_using_version(tx, target, row_id, version)
        .await?
        .is_empty()
        || saved_rows_reference(tx, target.table_definition_id, &[row_id], &[version], false, true).await?)
}

/// Whether a saved version or a document reads this version of the row. It goes
/// on reading it when the row is gone, if that version was saved before.
pub(super) async fn row_version_is_kept(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    row_id: i64,
    version: i64,
) -> Result<bool, Status> {
    saved_rows_reference(tx, target.table_definition_id, &[row_id], &[version], true, false).await
}

/// Register indirect reads of current versions in the same index used by
/// saved rows. The caller holds the targets FOR SHARE until commit.
pub(crate) async fn protect_version_links(
    tx: &mut Transaction<'_, Postgres>,
    links: &BTreeSet<(i64, i64, i64)>,
) -> Result<(), Status> {
    if links.is_empty() {
        return Ok(());
    }
    let mut tables = Vec::with_capacity(links.len());
    let mut ids = Vec::with_capacity(links.len());
    let mut versions = Vec::with_capacity(links.len());
    for &(table, id, version) in links {
        tables.push(table);
        ids.push(id);
        versions.push(version);
    }
    sqlx::query(
        "INSERT INTO table_row_version_links (target_table_id, target_row_id, target_version)
         SELECT * FROM UNNEST($1::bigint[], $2::bigint[], $3::bigint[])
         ON CONFLICT DO NOTHING",
    ).bind(tables).bind(ids).bind(versions).execute(&mut **tx).await.map_err(row_error)?;
    Ok(())
}

async fn saved_rows_reference(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    ids: &[i64],
    versions: &[i64],
    include_saved: bool,
    include_lookup_pins: bool,
) -> Result<bool, Status> {
    sqlx::query_scalar(
        "SELECT ($5 AND EXISTS (
             SELECT 1 FROM table_row_version_links saved
             JOIN UNNEST($2::BIGINT[], $3::BIGINT[]) target(id, version)
               ON target.id = saved.target_row_id AND target.version = saved.target_version
             WHERE saved.target_table_id = $1
         )) OR ($4 AND EXISTS (
             SELECT 1 FROM UNNEST($2::BIGINT[], $3::BIGINT[]) target(id, version)
             JOIN table_row_link_positions copied
               ON copied.nested_pins @> jsonb_build_array(
                  jsonb_build_object('table', $1::bigint, 'id', target.id, 'version', target.version)
               )
         )) OR ($4 AND EXISTS (
             SELECT 1 FROM UNNEST($2::BIGINT[], $3::BIGINT[]) target(id, version)
             JOIN table_row_lookup_suspensions held
               ON (held.lookup_values -> '$pins') @> jsonb_build_array(
                  jsonb_build_object('table', $1::bigint, 'id', target.id, 'version', target.version)
               )
         ))",
    )
    .bind(table_id)
    .bind(ids)
    .bind(versions)
    .bind(include_lookup_pins)
    .bind(include_saved)
    .fetch_one(&mut **tx)
    .await
    .map_err(internal("check saved row links"))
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
    changed: BTreeSet<String>,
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
    Ok(stable || shared || version_has_copied_references(tx, table_id, row_id, version, changed).await?)
}

/// Stop at the first saved read. A direct COPIED link pins the entire row,
/// even if this particular edit changes none of the displayed columns.
pub(crate) async fn version_has_copied_references(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    row_id: i64,
    version: i64,
    changed: BTreeSet<String>,
) -> Result<bool, Status> {
    walk_impact(
        tx,
        table_definition_id,
        vec![(row_id, version)],
        changed,
        &mut BTreeSet::new(),
        None,
    )
    .await
}

async fn profiles_using_version(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    row_id: i64,
    version: i64,
) -> Result<BTreeSet<String>, Status> {
    let links = load_incoming_links(tx, target.table_definition_id).await?;
    profiles_using_incoming_links(tx, links, row_id, version).await
}

struct IncomingLink {
    schema: String,
    read_source: String,
    source_table_id: i64,
    source_is_global: bool,
    column_id: i64,
    link_column: String,
    version_column: String,
    mode: common::proto::kompress::table_definition::LinkMode,
}

/// What editing a row version in place does to saved records, which read it
/// through COPIED links (and everything inside a COPIED read is frozen too).
#[derive(Default)]
pub(crate) struct UpdateImpact {
    /// A saved linked value would change: the row version must be saved first.
    pub(crate) refused: bool,
    /// Profiles whose saved labels would change: the edit needs their confirmation.
    pub(crate) profiles: BTreeSet<String>,
}

/// Follows `changed` columns (physical names; `None` = every column) of the
/// row version outward through the links that show them.
pub(crate) async fn update_impact(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    row_id: i64,
    version: i64,
    changed: Option<BTreeSet<String>>,
) -> Result<UpdateImpact, Status> {
    let changed = match changed {
        Some(changed) => changed,
        None => sqlx::query_scalar!(
            "SELECT physical_name FROM table_definition_columns WHERE table_definition_id = $1 AND child_link_column_id IS NULL",
            table_definition_id,
        )
        .fetch_all(&mut **tx)
        .await
        .map_err(internal("load table columns"))?
        .into_iter()
        .collect(),
    };
    let mut impact = UpdateImpact::default();
    walk_impact(tx, table_definition_id, vec![(row_id, version)], changed, &mut BTreeSet::new(), Some(&mut impact)).await?;
    Ok(impact)
}

/// One hop: through each incoming link, a changed label column changes the
/// link's label and a changed source changes its linked values. A COPIED hop is
/// a saved record and decides; a LOOKUP hop is live and only passes it on,
/// except that its COPIED linked values are saved records too.
/// With no impact report requested, return as soon as a version must be saved.
/// `seen` ends cycles.
fn walk_impact<'a, 'c: 'a>(
    tx: &'a mut Transaction<'c, Postgres>,
    table_definition_id: i64,
    rows: Vec<(i64, i64)>,
    changed: BTreeSet<String>,
    seen: &'a mut BTreeSet<(i64, i64, i64, Vec<String>)>,
    mut report: Option<&'a mut UpdateImpact>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool, Status>> + Send + 'a>> {
    Box::pin(async move {
        let direct = seen.is_empty();
        let changed = crate::catalog::shared::link_reads::with_generated(&mut **tx, table_definition_id, changed)
            .await
            .map_err(internal("load generated columns"))?;
        let key = changed.iter().cloned().collect::<Vec<_>>();
        let rows = rows.into_iter()
            .filter(|(id, version)| seen.insert((table_definition_id, *id, *version, key.clone())))
            .collect::<Vec<_>>();
        if rows.is_empty() || changed.is_empty() {
            return Ok(false);
        }
        let (ids, versions): (Vec<i64>, Vec<i64>) = rows.into_iter().unzip();
        // A child can display its owner's label. Editing a sibling changes
        // membership only, never a scalar that label or a LOOKUP can read.
        let affects_lookup = changed.iter().any(|key| key != super::owned_history::CHILDREN);
        if saved_rows_reference(tx, table_definition_id, &ids, &versions, true, affects_lookup).await? {
            let Some(impact) = report.as_deref_mut() else {
                return Ok(true);
            };
            impact.refused = true;
        }
        for link in load_incoming_links(tx, table_definition_id).await? {
            let copied = link.mode == common::proto::kompress::table_definition::LinkMode::Copied;
            // The child's owner link cannot pin its own membership. Ordinary
            // COPIED consumers of the parent still pin the entire generation.
            if !affects_lookup && copied
                && row_locks::owner_link(tx, link.source_table_id).await?
                    .is_some_and(|(_, name)| name == link.link_column)
            {
                continue;
            }
            // A live LOOKUP follows the id through later generations. Its
            // stored generation matters only for individual COPIED outputs.
            let matches_version = format!("referencing_rows.{} = target.version", quote(&link.version_column));
            let references = format!(
                "FROM {} referencing_rows JOIN UNNEST($1::BIGINT[], $2::BIGINT[]) target(id, version)
                   ON referencing_rows.{} = target.id
                 WHERE NOT referencing_rows.deleted",
                link.read_source, quote(&link.link_column),
            );
            if direct && copied && report.is_none() {
                let pinned = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
                    "SELECT EXISTS (SELECT 1 {references} AND {matches_version})"
                )))
                .bind(&ids)
                .bind(&versions)
                .fetch_one(&mut **tx)
                .await
                .map_err(internal("check copied row links"))?;
                if pinned {
                    return Ok(true);
                }
                // A field may have been refreshed beyond its link's version.
            }
            let reads = crate::catalog::shared::link_reads::load(&mut **tx, link.column_id)
                .await
                .map_err(internal("load what a link shows"))?;
            let values = reads.changed_values(&changed);
            let copied_values = reads.changed_copied_values(&changed);
            let label = reads.label_changed(&changed);
            if values.is_empty() && !label {
                continue;
            }
            let keys: Vec<String> = copied_values.iter().map(|output| {
                crate::catalog::shared::link_paths::field_position_key(&link.version_column, output)
            }).collect();
            // The link's generation remains the default for untouched terms.
            // A selectively refreshed output protects its own generation only.
            let positions = crate::catalog::shared::link_paths::copied_positions_sql(
                link.source_table_id, "referencing_rows.id",
            );
            let pinned = format!(
                "EXISTS (SELECT 1 FROM unnest($3::text[]) AS fields(key)
                   WHERE COALESCE(({positions} -> fields.key ->> 'version')::bigint,
                       referencing_rows.{}) = target.version)",
                quote(&link.version_column),
            );
            let version_filter = if copied {
                format!(" AND ({matches_version} OR {pinned})")
            } else {
                String::new()
            };
            let referencing = sqlx::query_as::<_, (i64, i64, bool)>(sqlx::AssertSqlSafe(format!(
                "SELECT DISTINCT referencing_rows.id, referencing_rows.version,
                        {pinned} {references}{version_filter}"
            )))
            .bind(&ids)
            .bind(&versions)
            .bind(&keys)
            .fetch_all(&mut **tx)
            .await
            .map_err(internal("load rows showing the row"))?;
            if referencing.is_empty() {
                continue;
            }
            let pinned_outputs = !copied_values.is_empty() && referencing.iter().any(|r| r.2);
            if copied || pinned_outputs {
                let Some(impact) = report.as_deref_mut() else {
                    return Ok(true);
                };
                if link.source_is_global {
                    impact.profiles.extend(
                        crate::catalog::repo::profiles::data_profile_names(&mut **tx)
                            .await
                            .map_err(internal("load profiles"))?,
                    );
                } else {
                    impact.profiles.insert(link.schema.clone());
                }
                // The preview still names the profile; the put refuses. A COPIED
                // link carries only COPIED values, so these are all the pinned ones.
                if pinned_outputs {
                    impact.refused = true;
                    return Ok(true);
                }
            }
            let referencing = referencing.into_iter().map(|(id, version, _)| (id, version)).collect();
            let mut next = values;
            if !copied {
                next.retain(|name| !copied_values.contains(name));
            }
            if label {
                next.insert(link.link_column.clone());
            }
            if walk_impact(tx, link.source_table_id, referencing, next, seen, report.as_deref_mut()).await? {
                return Ok(true);
            }
        }
        Ok(report.is_some_and(|impact| impact.refused))
    })
}

async fn load_incoming_links(
    tx: &mut Transaction<'_, Postgres>,
    target_table_id: i64,
) -> Result<Vec<IncomingLink>, Status> {
    let rows = sqlx::query!(
        r#"SELECT source_schema.name AS schema_name, source.table_name, source.schema_id, binding.storage AS "storage?",
                  source.is_global, source.id AS source_id, source_column.physical_name, link.version_column_name, link.mode,
                  link.column_id
           FROM table_definition_links link
           JOIN table_definitions source ON source.id = link.source_table_id AND source.deleted = FALSE
           JOIN schemas source_schema ON source_schema.id = source.schema_id
           LEFT JOIN table_storage_bindings binding ON binding.table_definition_id = source.id
           JOIN table_definition_columns source_column ON source_column.id = link.column_id
           WHERE link.linked_table_id = $1"#,
        target_table_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(internal("load incoming links"))?;
    let mut links = Vec::with_capacity(rows.len());
    for row in rows {
        let source = crate::catalog::shared::table_source::load(&mut **tx, row.source_id).await?;
        links.push(IncomingLink {
            schema: row.schema_name,
            read_source: source.read_sql(),
            source_table_id: row.source_id,
            source_is_global: row.is_global,
            column_id: row.column_id,
            link_column: row.physical_name,
            version_column: row.version_column_name,
            mode: crate::table_definition::models::parse_link_mode(row.mode)?,
        });
    }
    Ok(links)
}

async fn profiles_using_incoming_links(
    tx: &mut Transaction<'_, Postgres>,
    links: Vec<IncomingLink>,
    row_id: i64,
    version: i64,
) -> Result<BTreeSet<String>, Status> {
    if links.is_empty() {
        return Ok(BTreeSet::new());
    }
    let mut params = PgArguments::default();
    params.add(row_id).map_err(|error| {
        crate::error::internal(format!("Failed to bind referenced row id: {error}"))
    })?;
    params.add(version).map_err(|error| {
        crate::error::internal(format!("Failed to bind referenced row version: {error}"))
    })?;
    let has_global_source = links.iter().any(|link| link.source_is_global);
    if has_global_source {
        params.add(GLOBAL_SCHEMA_NAME).map_err(|error| {
            crate::error::internal(format!("Failed to bind global schema name: {error}"))
        })?;
    }
    let mut branches = Vec::with_capacity(links.len());
    let mut next_parameter = if has_global_source { 4 } else { 3 };
    for link in links {
        let version_condition = match link.mode {
            common::proto::kompress::table_definition::LinkMode::Lookup => String::new(),
            common::proto::kompress::table_definition::LinkMode::Copied => {
                let prefix = crate::catalog::shared::link_paths::field_position_key(&link.version_column, "");
                params.add(prefix).map_err(crate::error::internal)?;
                let position_key = next_parameter;
                next_parameter += 1;
                format!(
                    " AND ({} = $2 OR EXISTS (
                        SELECT 1 FROM table_row_link_positions pos
                        CROSS JOIN LATERAL jsonb_each(pos.positions) term
                        WHERE pos.table_definition_id = {} AND pos.row_id = referencing_rows.id
                          AND starts_with(term.key, ${position_key}::text)
                          AND (term.value ->> 'id')::bigint = $1
                          AND (term.value ->> 'version')::bigint = $2
                    ))",
                    quote(&link.version_column), link.source_table_id,
                )
            }
        };
        let reference_exists = format!(
            "EXISTS (SELECT 1 FROM {} referencing_rows WHERE {} = $1{version_condition} AND deleted = FALSE)",
            link.read_source,
            quote(&link.link_column),
        );
        if link.source_is_global {
            branches.push(format!(
                "SELECT name AS profile FROM schemas WHERE name <> $3 AND {reference_exists}"
            ));
        } else {
            params.add(link.schema).map_err(|error| {
                crate::error::internal(format!("Failed to bind referencing profile: {error}"))
            })?;
            branches.push(format!(
                "SELECT ${next_parameter}::TEXT AS profile WHERE {reference_exists}"
            ));
            next_parameter += 1;
        }
    }
    let sql = format!(
        "SELECT DISTINCT profile FROM ({}) incoming_references WHERE $2::BIGINT IS NOT NULL ORDER BY profile",
        branches.join(" UNION ALL "),
    );
    let profiles = sqlx::query_scalar_with::<_, String, _>(sqlx::AssertSqlSafe(sql), params)
        .fetch_all(&mut **tx)
        .await
        .map_err(internal("check incoming links"))?;
    Ok(profiles.into_iter().collect())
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
