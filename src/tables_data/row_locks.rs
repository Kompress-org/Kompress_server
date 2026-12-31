//! Row lifecycle locks.
//!
//! A module freezes, seals or column-locks one managed row by holding a lock
//! in `table_row_locks`. The strongest local lock is mirrored in
//! `freeze_state`. Writes also check each owner without overwriting the
//! child's own locks. The `enforce_row_immutability` trigger additionally
//! protects locally sealed rows at the database level.
//!
//! Every query here binds `schema_id`: `table_row_locks` is shared by all
//! profiles.

pub(super) mod lookup;
use super::protection;
pub(crate) use lookup::{LookupHold, live_lookup_values, lock_owned_children, lookup_values, release_lookups};

use std::collections::{BTreeSet, HashSet};

use sqlx::{Connection, PgConnection, Postgres, Row, Transaction};
use tonic::{Code, Status};
use uuid::Uuid;

use common::system_column::{
    ROW_FREEZE_STATE_COLUMN, is_system_column,
};

use crate::catalog::module_tables::table_spec::RevisionPolicy;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::table_source::{TableSource, quote};
use crate::table_definition::lifecycle_policy::TableLifecyclePolicy;
use crate::tables_data::operations::owner_move;

/// Postgres's `object_not_in_prerequisite_state`, raised by the lock triggers.
const OBJECT_NOT_IN_PREREQUISITE_STATE: &str = "55000";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum FreezeState {
    Open,
    Frozen,
    Sealed,
}

impl FreezeState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Frozen => "frozen",
            Self::Sealed => "sealed",
        }
    }

    pub fn parse(value: &str) -> Result<Self, Status> {
        match value {
            "open" => Ok(Self::Open),
            "frozen" => Ok(Self::Frozen),
            "sealed" => Ok(Self::Sealed),
            _ => Err(crate::error::internal(format!(
                "Unknown row freeze state '{value}'"
            ))),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowLockLevel {
    Columns,
    Frozen,
    Sealed,
}

impl RowLockLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Columns => "columns",
            Self::Frozen => "frozen",
            Self::Sealed => "sealed",
        }
    }

    pub fn parse(value: &str) -> Result<Self, Status> {
        match value {
            "columns" => Ok(Self::Columns),
            "frozen" => Ok(Self::Frozen),
            "sealed" => Ok(Self::Sealed),
            _ => Err(crate::error::internal(format!(
                "Unknown row lock level '{value}'"
            ))),
        }
    }

    /// The row state this lock alone imposes.
    pub fn freeze_state(self) -> FreezeState {
        match self {
            Self::Columns => FreezeState::Open,
            Self::Frozen => FreezeState::Frozen,
            Self::Sealed => FreezeState::Sealed,
        }
    }
}

/// What an owner asks for. Column names are physical.
#[derive(Clone, Debug)]
pub struct RowLockSpec {
    pub owner_module: String,
    pub owner_ref: String,
    pub lock_level: RowLockLevel,
    pub locked_columns: Vec<String>,
    pub locked_by: Option<Uuid>,
    pub reason: String,
}

impl RowLockSpec {
    fn validate(&self, physical_columns: &BTreeSet<String>) -> Result<(), Status> {
        if self.owner_module.trim().is_empty() || self.owner_ref.trim().is_empty() {
            return Err(invalid_lock("the lock owner is empty"));
        }
        match self.lock_level {
            RowLockLevel::Columns if self.locked_columns.is_empty() => {
                return Err(invalid_lock("a column lock names no column"));
            }
            RowLockLevel::Frozen | RowLockLevel::Sealed if !self.locked_columns.is_empty() => {
                return Err(invalid_lock("only a column lock names locked columns"));
            }
            _ => {}
        }
        for column in &self.locked_columns {
            if !physical_columns.contains(column) || is_system_column(column) {
                return Err(invalid_lock(&format!("unknown column '{column}'")));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct RowLockRecord {
    pub unlock_id: Option<i64>,
    pub id: i64,
    pub schema_id: i64,
    pub table_definition_id: i64,
    pub row_id: i64,
    pub owner_module: String,
    pub owner_ref: String,
    pub lock_level: RowLockLevel,
    pub locked_columns: Vec<String>,
    pub locked_by: Option<Uuid>,
    pub locked_at: jiff::Timestamp,
    pub reason: String,
}

impl RowLockRecord {
    pub(crate) fn held_for_delivery(&self) -> bool {
        self.owner_module == crate::modules::einvoicing::ID
            && matches!(self.lock_level, RowLockLevel::Frozen | RowLockLevel::Sealed)
    }

    /// Whether the lock also closes the lines of the row, new ones included.
    pub(crate) fn covers_lines(&self) -> bool {
        covers_lines(&self.owner_module, self.lock_level)
    }

    /// A lock that covers the lines also holds what the whole tree reads from other records.
    fn hold(&self) -> Option<LookupHold> {
        if self.owner_module == crate::modules::sales::ID {
            return Some(LookupHold::Sales { table: self.table_definition_id, document: self.row_id });
        }
        let period = self.owner_ref.strip_prefix("period:").and_then(|id| id.parse().ok())
            .filter(|_| self.owner_module == "accounting");
        self.covers_lines().then(|| period.map_or(LookupHold::Manual, LookupHold::Period))
    }

    /// Closed for good, or by the issue of a document.
    fn closes(&self) -> bool {
        self.lock_level == RowLockLevel::Sealed
            || self.owner_module == crate::documents::ID
            || crate::modules::connect_tables::issued(self).is_some()
    }

    /// Until a person unlocks the record. [`in_force_sql`] says the same in a query.
    pub(crate) fn in_force(&self) -> bool {
        self.unlock_id.is_none()
    }

    fn owner(&self) -> String {
        format!("{}:{}", self.owner_module, self.owner_ref)
    }

    fn from_row(row: &sqlx::postgres::PgRow) -> Result<Self, Status> {
        let level: String = row.try_get("lock_level").map_err(crate::error::internal)?;
        let locked_at: jiff_sqlx::Timestamp =
            row.try_get("locked_at").map_err(crate::error::internal)?;
        Ok(Self {
            unlock_id: row.try_get("unlock_id").map_err(crate::error::internal)?,
            id: row.try_get("id").map_err(crate::error::internal)?,
            schema_id: row.try_get("schema_id").map_err(crate::error::internal)?,
            table_definition_id: row
                .try_get("table_definition_id")
                .map_err(crate::error::internal)?,
            row_id: row.try_get("row_id").map_err(crate::error::internal)?,
            owner_module: row
                .try_get("owner_module")
                .map_err(crate::error::internal)?,
            owner_ref: row.try_get("owner_ref").map_err(crate::error::internal)?,
            lock_level: RowLockLevel::parse(&level)?,
            locked_columns: row
                .try_get("locked_columns")
                .map_err(crate::error::internal)?,
            locked_by: row.try_get("locked_by").map_err(crate::error::internal)?,
            locked_at: locked_at.to_jiff(),
            reason: row.try_get("reason").map_err(crate::error::internal)?,
        })
    }
}

pub(crate) fn in_force_sql(lock: &str) -> String {
    format!("{lock}.unlock_id IS NULL")
}

/// The state of a Sales document closes its lines too, whatever its own fields still allow.
fn covers_lines(owner_module: &str, level: RowLockLevel) -> bool {
    level != RowLockLevel::Columns || owner_module == crate::modules::sales::ID
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowMutationKind {
    Update,
    Delete,
}

/// A retirement change written in the same `UPDATE` as the row's freeze
/// state, so a retire or restore advances `row_revision` exactly once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetirementChange {
    Retire { retired_by: Option<Uuid> },
    Restore,
}

const LOCK_COLUMNS: &str = "id, unlock_id, schema_id, table_definition_id, row_id, owner_module, owner_ref, lock_level, \
     locked_columns, locked_by, locked_at, reason";

/// Takes or replaces `spec.owner_module`/`spec.owner_ref`'s lock on the row
/// and moves the row's `freeze_state` to the strongest remaining lock.
pub async fn acquire_row_lock(
    tx: &mut Transaction<'_, Postgres>,
    source: &TableSource,
    schema_id: i64,
    table_definition_id: i64,
    row_id: i64,
    spec: RowLockSpec,
) -> Result<RowLockRecord, Status> {
    acquire_row_lock_changing(tx, source, schema_id, table_definition_id, row_id, spec, None).await
}

/// [`acquire_row_lock`] that also retires or restores the row in the same
/// `UPDATE` that moves its freeze state.
pub async fn acquire_row_lock_with_retirement(
    tx: &mut Transaction<'_, Postgres>,
    source: &TableSource,
    schema_id: i64,
    table_definition_id: i64,
    row_id: i64,
    spec: RowLockSpec,
    retirement: RetirementChange,
) -> Result<RowLockRecord, Status> {
    acquire_row_lock_changing(
        tx,
        source,
        schema_id,
        table_definition_id,
        row_id,
        spec,
        Some(retirement),
    )
    .await
}

async fn acquire_row_lock_changing(
    tx: &mut Transaction<'_, Postgres>,
    source: &TableSource,
    schema_id: i64,
    table_definition_id: i64,
    row_id: i64,
    spec: RowLockSpec,
    retirement: Option<RetirementChange>,
) -> Result<RowLockRecord, Status> {
    require_table_schema(tx, schema_id, table_definition_id).await?;
    let physical_columns = physical_columns(tx, table_definition_id).await?;
    spec.validate(&physical_columns)?;
    let current = lock_physical_row(tx, source, row_id).await?;
    let Some((deleted, current_state)) = current else {
        return Err(crate::i18n::status(
            Code::FailedPrecondition,
            "server-row-lock-row-missing",
        ));
    };
    if deleted {
        return Err(crate::i18n::status(
            Code::FailedPrecondition,
            "server-row-lock-row-missing",
        ));
    }
    let existing: Option<(String, String)> = sqlx::query_as(
        "SELECT lock_level, reason FROM table_row_locks
         WHERE schema_id = $1 AND table_definition_id = $2 AND row_id = $3 AND owner_module = $4 AND owner_ref = $5
         FOR UPDATE",
    )
    .bind(schema_id)
    .bind(table_definition_id)
    .bind(row_id)
    .bind(&spec.owner_module)
    .bind(&spec.owner_ref)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if let Some((level, reason)) = existing
        && RowLockLevel::parse(&level)? == RowLockLevel::Sealed
    {
        return Err(sealed(&reason));
    }
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO table_row_locks
             (schema_id, table_definition_id, row_id, owner_module, owner_ref, lock_level,
              locked_columns, locked_by, reason)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
         ON CONFLICT (schema_id, table_definition_id, row_id, owner_module, owner_ref) DO UPDATE SET
             unlock_id = NULL,
             lock_level = EXCLUDED.lock_level,
             locked_columns = EXCLUDED.locked_columns,
             locked_by = EXCLUDED.locked_by,
             locked_at = CURRENT_TIMESTAMP,
             reason = EXCLUDED.reason
         RETURNING {LOCK_COLUMNS}"
    )))
    .bind(schema_id)
    .bind(table_definition_id)
    .bind(row_id)
    .bind(&spec.owner_module)
    .bind(&spec.owner_ref)
    .bind(spec.lock_level.as_str())
    .bind(&spec.locked_columns)
    .bind(spec.locked_by)
    .bind(&spec.reason)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| {
        immutability_status(&error).unwrap_or_else(|| crate::error::internal(error))
    })?;
    let mut record = RowLockRecord::from_row(&row)?;
    protection::join_unlocks(tx, std::slice::from_mut(&mut record)).await?;
    hold_locks(tx, source, std::slice::from_ref(&record)).await?;
    sync_freeze_state(
        tx,
        source,
        schema_id,
        table_definition_id,
        row_id,
        current_state,
        retirement,
    )
    .await?;
    Ok(record)
}

/// Drops one owner's lock. The row reopens only when no frozen or sealed
/// lock remains; a sealed lock can never be released. What the lock kept
/// from following its inputs catches up.
pub async fn release_row_lock(
    tx: &mut Transaction<'_, Postgres>,
    source: &TableSource,
    schema_id: i64,
    table_definition_id: i64,
    row_id: i64,
    owner_module: &str,
    owner_ref: &str,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    let released = release_row_lock_changing(
        tx, source, schema_id, table_definition_id, row_id, owner_module, owner_ref, Vec::new(), None,
    ).await?;
    owner_move::review_unlock(tx, released, actor, (owner_module, owner_ref, row_id), true, "").await.map(|_| ())
}

pub(crate) async fn release_row_lock_changing(
    tx: &mut Transaction<'_, Postgres>,
    source: &TableSource,
    schema_id: i64,
    table_definition_id: i64,
    row_id: i64,
    owner_module: &str,
    owner_ref: &str,
    mut released: TreeRows,
    retirement: Option<RetirementChange>,
) -> Result<TreeRows, Status> {
    require_table_schema(tx, schema_id, table_definition_id).await?;
    let current_state = lock_physical_row(tx, source, row_id)
        .await?
        .map(|(_, state)| state);
    let (level, reason): (String, String) = sqlx::query_as(
        "SELECT lock_level, reason FROM table_row_locks
         WHERE schema_id = $1 AND table_definition_id = $2 AND row_id = $3 AND owner_module = $4 AND owner_ref = $5
         FOR UPDATE",
    )
    .bind(schema_id)
    .bind(table_definition_id)
    .bind(row_id)
    .bind(owner_module)
    .bind(owner_ref)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(Code::NotFound, "server-row-lock-not-found"))?;
    if RowLockLevel::parse(&level)? == RowLockLevel::Sealed {
        return Err(sealed(&reason));
    }
    sqlx::query(
        "DELETE FROM table_row_locks
         WHERE schema_id = $1 AND table_definition_id = $2 AND row_id = $3 AND owner_module = $4 AND owner_ref = $5",
    )
    .bind(schema_id)
    .bind(table_definition_id)
    .bind(row_id)
    .bind(owner_module)
    .bind(owner_ref)
    .execute(&mut **tx)
    .await
    .map_err(|error| {
        immutability_status(&error).unwrap_or_else(|| crate::error::internal(error))
    })?;
    if let Some(current_state) = current_state {
        sync_freeze_state(
            tx,
            source,
            schema_id,
            table_definition_id,
            row_id,
            current_state,
            retirement,
        )
        .await?;
        if RowLockLevel::parse(&level)? != RowLockLevel::Columns {
            released.extend(apply_to_tree(tx, source, table_definition_id, &[row_id], TreeAction::Reopen).await?);
        }
        released.push((table_definition_id, vec![row_id]));
    }
    Ok(released)
}

/// The locks in force. Guards ask these.
pub async fn list_row_locks(
    tx: &mut PgConnection,
    schema_id: i64,
    table_definition_id: i64,
    row_id: i64,
) -> Result<Vec<RowLockRecord>, Status> {
    Ok(stored_row_locks(tx, schema_id, table_definition_id, row_id).await?
        .into_iter().filter(RowLockRecord::in_force).collect())
}

/// Every lock, switched off or not. They tell what happened to the row, and what may reconnect.
pub(crate) async fn stored_row_locks(
    tx: &mut PgConnection,
    schema_id: i64,
    table_definition_id: i64,
    row_id: i64,
) -> Result<Vec<RowLockRecord>, Status> {
    locks_for_rows(tx, schema_id, table_definition_id, &[row_id]).await
}

pub(super) async fn locks_for_rows(
    tx: &mut PgConnection,
    schema_id: i64,
    table_definition_id: i64,
    row_ids: &[i64],
) -> Result<Vec<RowLockRecord>, Status> {
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {LOCK_COLUMNS} FROM table_row_locks
         WHERE schema_id = $1 AND table_definition_id = $2 AND row_id = ANY($3)
         ORDER BY id"
    )))
    .bind(schema_id)
    .bind(table_definition_id)
    .bind(row_ids)
    .fetch_all(tx)
    .await
    .map_err(crate::error::internal)?;
    rows.iter().map(RowLockRecord::from_row).collect()
}

/// Takes or replaces `spec`'s owner lock on every live row of `row_ids` and
/// returns the rows it locked, in id order. Missing and deleted rows are
/// skipped, and so is a whole table without `freeze_state`. A row this owner
/// already sealed stays sealed; asking that owner for a weaker lock on it is
/// refused. Callers locking several tables go in `table_definition_id`
/// order, so concurrent lockers never wait on each other in a cycle.
pub async fn acquire_row_locks_batch_in_tx(
    tx: &mut PgConnection,
    schema_id: i64,
    table_definition_id: i64,
    row_ids: &[i64],
    spec: &RowLockSpec,
) -> Result<Vec<i64>, Status> {
    require_table_schema(tx, schema_id, table_definition_id).await?;
    let source = crate::catalog::shared::table_source::load(&mut *tx, table_definition_id).await?;
    if !supports_row_locks(tx, &source).await? {
        return Ok(Vec::new());
    }
    spec.validate(&physical_columns(tx, table_definition_id).await?)?;
    let row_ids = row_ids
        .iter()
        .copied()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    if row_ids.is_empty() {
        return Ok(Vec::new());
    }
    let held = sqlx::query_as::<_, (String, String)>(
        "SELECT DISTINCT lock_level, reason FROM table_row_locks
         WHERE schema_id = $1 AND table_definition_id = $2 AND row_id = ANY($3) AND owner_module = $4 AND owner_ref = $5",
    )
    .bind(schema_id)
    .bind(table_definition_id)
    .bind(&row_ids)
    .bind(&spec.owner_module)
    .bind(&spec.owner_ref)
    .fetch_all(&mut *tx)
    .await
    .map_err(crate::error::internal)?
    .iter()
    .map(|(level, reason)| Ok((RowLockLevel::parse(level)?, reason.clone())))
    .collect::<Result<Vec<_>, Status>>()?;
    if spec.lock_level != RowLockLevel::Sealed
        && let Some((_, reason)) = held.iter().find(|(level, _)| *level == RowLockLevel::Sealed)
    {
        return Err(sealed(reason));
    }
    // A column lock needs the row locked only when it captures LOOKUPs
    // or replaces a stronger lock of the same owner.
    let changes_state = spec.lock_level != RowLockLevel::Columns
        || held.iter().any(|(level, _)| *level != RowLockLevel::Columns);
    let suspend = covers_lines(&spec.owner_module, spec.lock_level);
    let live: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE id = ANY($1) AND deleted = FALSE AND {} ORDER BY id{}",
        source.physical_relation(),
        source.scope_predicate(),
        if changes_state || suspend { " FOR UPDATE" } else { "" }
    )))
    .bind(&row_ids)
    .fetch_all(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    if live.is_empty() {
        return Ok(live);
    }
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO table_row_locks
             (schema_id, table_definition_id, row_id, owner_module, owner_ref, lock_level,
              locked_columns, locked_by, reason)
         SELECT $1, $2, target.row_id, $4, $5, $6, $7, $8, $9
         FROM unnest($3::BIGINT[]) AS target(row_id)
         ORDER BY target.row_id
         ON CONFLICT (schema_id, table_definition_id, row_id, owner_module, owner_ref) DO UPDATE SET
             unlock_id = NULL,
             lock_level = EXCLUDED.lock_level,
             locked_columns = EXCLUDED.locked_columns,
             locked_by = EXCLUDED.locked_by,
             locked_at = CURRENT_TIMESTAMP,
             reason = EXCLUDED.reason
         WHERE table_row_locks.lock_level <> 'sealed' RETURNING {LOCK_COLUMNS}"
    )))
    .bind(schema_id)
    .bind(table_definition_id)
    .bind(&live)
    .bind(&spec.owner_module)
    .bind(&spec.owner_ref)
    .bind(spec.lock_level.as_str())
    .bind(&spec.locked_columns)
    .bind(spec.locked_by)
    .bind(&spec.reason)
    .fetch_all(&mut *tx)
    .await
    .map_err(|error| {
        immutability_status(&error).unwrap_or_else(|| crate::error::internal(error))
    })?;
    let mut locks = rows.iter().map(RowLockRecord::from_row).collect::<Result<Vec<_>, _>>()?;
    protection::join_unlocks(tx, &mut locks).await?;
    hold_locks(tx, &source, &locks).await?;
    if changes_state {
        sync_freeze_states(tx, &source, schema_id, table_definition_id, &live).await?;
    }
    Ok(live)
}

/// Freezes rows a module recorded, table by table in id order: a closed
/// period freezes the rows it posted. Tables outside the profile, deleted
/// tables and tables without row locks are skipped.
pub async fn freeze_rows_in_tx(
    tx: &mut PgConnection,
    schema_id: i64,
    rows: &[(i64, i64)],
    owner_module: &str,
    owner_ref: &str,
    locked_by: Option<Uuid>,
    reason: &str,
) -> Result<(), Status> {
    let mut by_table = std::collections::BTreeMap::<i64, Vec<i64>>::new();
    for (table_definition_id, row_id) in rows {
        by_table
            .entry(*table_definition_id)
            .or_default()
            .push(*row_id);
    }
    for (table_definition_id, row_ids) in by_table {
        if !table_in_schema(tx, schema_id, table_definition_id).await? {
            continue;
        }
        acquire_row_locks_batch_in_tx(
            tx,
            schema_id,
            table_definition_id,
            &row_ids,
            &RowLockSpec {
                owner_module: owner_module.into(),
                owner_ref: owner_ref.into(),
                lock_level: RowLockLevel::Frozen,
                locked_columns: Vec::new(),
                locked_by,
                reason: reason.into(),
            },
        )
        .await?;
    }
    Ok(())
}

/// Seals every live row of the table for one owner and returns how many rows
/// it sealed. A table without row locks seals nothing.
pub async fn seal_all_live_rows_in_table(
    tx: &mut PgConnection,
    schema_id: i64,
    table_definition_id: i64,
    owner_module: &str,
    owner_ref: &str,
    locked_by: Option<Uuid>,
    reason: &str,
) -> Result<usize, Status> {
    require_table_schema(tx, schema_id, table_definition_id).await?;
    let source = crate::catalog::shared::table_source::load(&mut *tx, table_definition_id).await?;
    // A library shared by every profile is not this profile's to seal.
    let profile_rows = source.storage.as_ref().is_none_or(|storage| {
        matches!(storage.row_scope, common::catalog_storage::RowScope::Profile { .. })
            || storage.schema == source.schema
    });
    if !profile_rows || !supports_row_locks(tx, &source).await? {
        return Ok(0);
    }
    let row_ids: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE deleted = FALSE AND {} ORDER BY id",
        source.physical_relation(),
        source.scope_predicate()
    )))
    .fetch_all(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    let sealed = acquire_row_locks_batch_in_tx(
        tx,
        schema_id,
        table_definition_id,
        &row_ids,
        &RowLockSpec {
            owner_module: owner_module.into(),
            owner_ref: owner_ref.into(),
            lock_level: RowLockLevel::Sealed,
            locked_columns: Vec::new(),
            locked_by,
            reason: reason.into(),
        },
    )
    .await?;
    Ok(sealed.len())
}

/// Drops every lock `(owner_module, owner_ref)` holds in the profile. A row
/// reopens only when no other frozen or sealed lock remains on it. Refused,
/// and nothing released, when the owner sealed any row.
pub async fn release_locks_by_owner_in_tx(
    tx: &mut PgConnection,
    schema_id: i64,
    owner_module: &str,
    owner_ref: &str,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    let mut tx = tx.begin().await.map_err(crate::error::internal)?;
    let released = release_module_locks(&mut tx, schema_id, owner_module, owner_ref).await?;
    owner_move::review_unlock(&mut tx, released, actor, (owner_module, owner_ref), true, "").await?;
    tx.commit().await.map_err(crate::error::internal)
}

pub(crate) async fn release_module_locks(
    tx: &mut PgConnection,
    schema_id: i64,
    owner_module: &str,
    owner_ref: &str,
) -> Result<TreeRows, Status> {
    let mut released = TreeRows::new();
    let locks: Vec<(i64, i64, String, String)> = sqlx::query_as(
        "SELECT table_definition_id, row_id, lock_level, reason FROM table_row_locks
         WHERE schema_id = $1 AND owner_module = $2 AND owner_ref = $3
         ORDER BY table_definition_id, row_id",
    )
    .bind(schema_id)
    .bind(owner_module)
    .bind(owner_ref)
    .fetch_all(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    let mut by_table = std::collections::BTreeMap::<i64, BTreeSet<i64>>::new();
    for (table_definition_id, row_id, level, reason) in locks {
        let level = RowLockLevel::parse(&level)?;
        if level != RowLockLevel::Sealed {
            released.push((table_definition_id, vec![row_id]));
        }
        match level {
            RowLockLevel::Sealed => return Err(sealed(&reason)),
            // Only a frozen lock can leave the row's state behind.
            RowLockLevel::Frozen => {
                by_table.entry(table_definition_id).or_default().insert(row_id);
            }
            RowLockLevel::Columns => {
                by_table.entry(table_definition_id).or_default();
            }
        }
    }
    for (table_definition_id, frozen_rows) in by_table {
        let frozen_rows = frozen_rows.into_iter().collect::<Vec<_>>();
        let source = if frozen_rows.is_empty() || !table_in_schema(tx, schema_id, table_definition_id).await? {
            None
        } else {
            let source =
                crate::catalog::shared::table_source::load(&mut *tx, table_definition_id).await?;
            supports_row_locks(tx, &source).await?.then_some(source)
        };
        // The rows are locked before their locks, as acquiring does.
        if let Some(source) = &source {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT id FROM {} WHERE id = ANY($1) AND {} ORDER BY id FOR UPDATE",
                source.physical_relation(),
                source.scope_predicate()
            )))
            .bind(&frozen_rows)
            .execute(&mut *tx)
            .await
            .map_err(crate::error::internal)?;
        }
        sqlx::query(
            "DELETE FROM table_row_locks
             WHERE schema_id = $1 AND table_definition_id = $2 AND owner_module = $3
               AND owner_ref = $4 AND lock_level <> 'sealed'",
        )
        .bind(schema_id)
        .bind(table_definition_id)
        .bind(owner_module)
        .bind(owner_ref)
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            immutability_status(&error).unwrap_or_else(|| crate::error::internal(error))
        })?;
        if let Some(source) = &source {
            sync_freeze_states(tx, source, schema_id, table_definition_id, &frozen_rows).await?;
            released.extend(apply_to_tree(tx, source, table_definition_id, &frozen_rows, TreeAction::Reopen).await?);
        }
    }
    Ok(released)
}

async fn table_in_schema(
    tx: &mut PgConnection,
    schema_id: i64,
    table_definition_id: i64,
) -> Result<bool, Status> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_definitions WHERE id = $1 AND schema_id = $2 AND deleted = FALSE)",
    )
    .bind(table_definition_id)
    .bind(schema_id)
    .fetch_one(&mut *tx)
    .await
    .map_err(crate::error::internal)
}

/// [`sync_freeze_state`] for many rows of one table at once.
pub(super) async fn sync_freeze_states(
    tx: &mut PgConnection,
    source: &TableSource,
    schema_id: i64,
    table_definition_id: i64,
    row_ids: &[i64],
) -> Result<(), Status> {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {} target SET freeze_state = effective.state
         FROM (
             SELECT target_row.id,
                    CASE WHEN bool_or(held.lock_level = 'sealed') THEN 'sealed'
                         WHEN bool_or(held.lock_level = 'frozen') THEN 'frozen'
                         ELSE 'open' END AS state
             FROM unnest($1::BIGINT[]) AS target_row(id)
             LEFT JOIN table_row_locks held
               ON held.schema_id = $2 AND held.table_definition_id = $3 AND held.row_id = target_row.id AND {}
             GROUP BY target_row.id
         ) effective
         WHERE target.id = effective.id AND {} AND target.freeze_state IS DISTINCT FROM effective.state",
        source.physical_relation(),
        in_force_sql("held"),
        source.scope_predicate()
    )))
    .bind(row_ids)
    .bind(schema_id)
    .bind(table_definition_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| immutability_status(&error).unwrap_or_else(|| crate::error::internal(error)))?;
    Ok(())
}

/// Refuses a generic write the row's locks forbid. `changed_physical_columns`
/// covers explicit and calculated edits as well as LOOKUP changes.
pub async fn guard_row_mutation(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_definition_id: i64,
    row_id: i64,
    changed_physical_columns: &[String],
    mutation_kind: RowMutationKind,
) -> Result<(), Status> {
    match guard_locks(tx, schema_id, table_definition_id, row_id, changed_physical_columns, mutation_kind).await {
        Err(status) => Err(protection::at_row(tx, table_definition_id, row_id, status).await),
        Ok(()) => Ok(()),
    }
}

async fn guard_locks(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_definition_id: i64,
    row_id: i64,
    changed_physical_columns: &[String],
    mutation_kind: RowMutationKind,
) -> Result<(), Status> {
    let locks = list_row_locks(tx, schema_id, table_definition_id, row_id).await?;
    reject_frozen(&locks)?;
    for lock in &locks {
        if lock.lock_level != RowLockLevel::Columns {
            continue;
        }
        let column = match mutation_kind {
            RowMutationKind::Delete => None,
            RowMutationKind::Update => {
                let mut changed = changed_physical_columns.iter().filter(|c| lock.locked_columns.contains(c));
                let Some(column) = changed.next() else { continue };
                if changed.all(|other| other == column)
                    && crate::modules::connect_tables::editable_issue_date(tx, lock).await?.as_ref() == Some(column)
                {
                    continue;
                }
                Some(column)
            }
        };
        return Err(column_locked(tx, table_definition_id, lock, column.map(String::as_str)).await);
    }
    if matches!(mutation_kind, RowMutationKind::Update) && !changed_physical_columns.is_empty() {
        lookup::guard_retarget(tx, schema_id, table_definition_id, row_id, changed_physical_columns).await?;
    }
    Ok(())
}

/// Columns that keep their results while the rest of the row is calculated:
/// those a column lock names and any suspended LOOKUP links.
/// [`guard_row_mutation`] refuses a change of the same columns.
pub(crate) async fn held_columns(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_definition_id: i64,
    row_id: i64,
) -> Result<HashSet<String>, Status> {
    let locks = list_row_locks(tx, schema_id, table_definition_id, row_id).await?;
    let mut held = locks.into_iter().flat_map(|lock| lock.locked_columns).collect::<HashSet<_>>();
    held.extend(lookup::suspended_links(tx, schema_id, table_definition_id, row_id).await?);
    Ok(held)
}

/// Check the row and its owners before evaluating any results.
pub(crate) async fn guard_result_refresh(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_id: i64,
    row_id: i64,
    policy: &TableLifecyclePolicy,
) -> Result<Option<OwnerChain>, Status> {
    let locks = list_row_locks(tx, schema_id, table_id, row_id).await?;
    if let Err(status) = reject_frozen(&locks) {
        return Err(protection::at_row(tx, table_id, row_id, status).await);
    }
    if policy.owner_link_column.is_none() {
        return Ok(None);
    }
    let source = crate::catalog::shared::table_source::load(&mut **tx, table_id).await?;
    guard_stored_owners(tx, &source, table_id, policy, row_id).await
}

async fn ledger_policy(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
) -> Result<(i64, TableLifecyclePolicy), Status> {
    let (schema_id, value): (i64, serde_json::Value) = sqlx::query_as(
        "SELECT schema_id, lifecycle_policy FROM table_definitions WHERE id = $1 FOR SHARE",
    )
    .bind(table_definition_id)
    .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    let policy = crate::table_definition::lifecycle_policy::read_lifecycle_policy(table_definition_id, value)?;
    Ok((schema_id, policy))
}

pub(crate) async fn guard_ledger_projection(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    row_id: i64,
    target_physical_columns: &[String],
) -> Result<(), Status> {
    let (schema_id, policy) = ledger_policy(tx, table_definition_id).await?;
    guard_result_refresh(tx, schema_id, table_definition_id, row_id, &policy).await?;
    guard_row_mutation(tx, schema_id, table_definition_id, row_id, target_physical_columns, RowMutationKind::Update).await
}

/// Only the enum ledger's own column may follow postings through a freeze.
/// The caller has locked the target row and ruled out retirement.
pub(crate) async fn guard_enum_ledger_projection(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    row_id: i64,
    column: &str,
) -> Result<(), Status> {
    let (schema_id, policy) = ledger_policy(tx, table_id).await?;
    let locks = list_row_locks(tx, schema_id, table_id, row_id).await?;
    let refused = if let Err(status) = reject_closed(&locks) {
        Some(status)
    } else if let Some(lock) = locks.iter().find(|lock| {
        lock.lock_level == RowLockLevel::Columns && lock.locked_columns.iter().any(|name| name == column)
    }) {
        Some(column_locked(tx, table_id, lock, Some(column)).await)
    } else {
        None
    };
    if let Some(status) = refused {
        return Err(protection::at_row(tx, table_id, row_id, status).await);
    }
    if policy.owner_link_column.is_some() {
        let source = crate::catalog::shared::table_source::load(&mut **tx, table_id).await?;
        lock_stored_owners(tx, &source, table_id, &policy, row_id, OwnerAccess::EnumLedger).await?;
    }
    Ok(())
}

/// Explains a write the row lock triggers refused.
pub fn immutability_status(error: &sqlx::Error) -> Option<Status> {
    let database_error = error.as_database_error()?;
    if database_error.code().as_deref() != Some(OBJECT_NOT_IN_PREREQUISITE_STATE) {
        return None;
    }
    Some(crate::i18n::status(
        Code::FailedPrecondition,
        "server-row-lock-immutable",
    ))
}

/// Refuses with the sentence stored with a sealed lock. The person reads why
/// the record is closed, never who holds the lock.
pub(crate) fn sealed(reason: &str) -> Status {
    if reason.is_empty() {
        return crate::i18n::status(Code::FailedPrecondition, "server-record-closed");
    }
    Status::failed_precondition(reason)
}

pub(crate) fn reject_sealed(locks: &[RowLockRecord]) -> Result<(), Status> {
    if let Some(lock) = locks
        .iter()
        .find(|lock| lock.lock_level == RowLockLevel::Sealed)
    {
        return Err(sealed(&lock.reason));
    }
    Ok(())
}

/// An issue closes the record it was made from as firmly as a seal, until a person unlocks it.
fn reject_closed(locks: &[RowLockRecord]) -> Result<(), Status> {
    match locks.iter().find(|lock| lock.lock_level != RowLockLevel::Columns && lock.closes()) {
        Some(lock) => Err(sealed(&lock.reason)),
        None => Ok(()),
    }
}

fn reject_frozen(locks: &[RowLockRecord]) -> Result<(), Status> {
    reject_closed(locks)?;
    if let Some(lock) = locks
        .iter()
        .find(|lock| lock.lock_level == RowLockLevel::Frozen)
    {
        return Err(crate::i18n::status_args(
            Code::FailedPrecondition,
            "server-row-lock-frozen",
            &[
                ("owner", lock.owner()),
                (
                    "reason",
                    if lock.reason.is_empty() {
                        String::new()
                    } else {
                        format!(": {}", lock.reason)
                    },
                ),
            ],
        ));
    }
    Ok(())
}

/// Names the record to change instead, the sentence stored with the lock, or its owner.
/// Without a column the whole row was to be deleted.
async fn column_locked(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    lock: &RowLockRecord,
    column: Option<&str>,
) -> Status {
    match crate::capabilities::registry().column_lock_source(tx, lock).await {
        Err(status) => return status,
        Ok(None) => {}
        Ok(Some(id)) => match crate::catalog::repo::tables::name_by_id(&mut **tx, id).await {
            Err(error) => return crate::error::internal(error),
            Ok(None) => {}
            Ok(Some(table)) => return crate::i18n::status_args(
                Code::FailedPrecondition, "server-row-lock-source", &[("table", table)],
            ),
        },
    }
    if lock.closes() {
        return sealed(&lock.reason);
    }
    let Some(column) = column else {
        return crate::i18n::status_args(
            Code::FailedPrecondition, "server-row-lock-columns-delete", &[("owner", lock.owner())],
        );
    };
    let column = column_label(tx, table_definition_id, column).await;
    crate::i18n::status_args(
        Code::FailedPrecondition,
        "server-row-lock-column",
        &[("owner", lock.owner()), ("column", column)],
    )
}

/// The public alias of a physical column, for messages only.
async fn column_label(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    physical: &str,
) -> String {
    sqlx::query_scalar::<_, String>(
        "SELECT display_name FROM table_definition_columns WHERE table_definition_id = $1 AND physical_name = $2",
    )
    .bind(table_definition_id)
    .bind(physical)
    .fetch_optional(&mut **tx)
    .await
    .ok()
    .flatten()
    .unwrap_or_default()
}

fn invalid_lock(detail: &str) -> Status {
    crate::i18n::status_args(
        Code::InvalidArgument,
        "server-row-lock-invalid",
        &[("detail", detail.to_string())],
    )
}

async fn require_table_schema(
    tx: &mut PgConnection,
    schema_id: i64,
    table_definition_id: i64,
) -> Result<(), Status> {
    let owned: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_definitions WHERE id = $1 AND schema_id = $2 AND deleted = FALSE)",
    )
    .bind(table_definition_id)
    .bind(schema_id)
    .fetch_one(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    if !owned {
        return Err(crate::i18n::status(
            Code::NotFound,
            "server-row-lock-table-missing",
        ));
    }
    Ok(())
}

async fn physical_columns(
    tx: &mut PgConnection,
    table_definition_id: i64,
) -> Result<BTreeSet<String>, Status> {
    Ok(
        crate::catalog::shared::column_mapping::load_table_column_mappings(
            &mut *tx,
            table_definition_id,
            &[],
        )
        .await
        .map_err(crate::error::internal)?
        .into_iter()
        .map(|column| column.physical_name)
        .collect(),
    )
}

/// Locks the physical row and reads `(deleted, freeze_state)`.
pub(crate) async fn lock_physical_row(
    tx: &mut Transaction<'_, Postgres>,
    source: &TableSource,
    row_id: i64,
) -> Result<Option<(bool, FreezeState)>, Status> {
    let relation = source.physical_relation();
    if !supports_row_locks(tx, source).await? {
        return Err(crate::i18n::status(
            Code::FailedPrecondition,
            "server-row-lock-unsupported",
        ));
    }
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT deleted, freeze_state FROM {relation} WHERE id = $1 AND {} FOR UPDATE",
        source.scope_predicate()
    )))
    .bind(row_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    row.map(|row| {
        let deleted: bool = row.try_get("deleted").map_err(crate::error::internal)?;
        let state: String = row
            .try_get("freeze_state")
            .map_err(crate::error::internal)?;
        Ok((deleted, FreezeState::parse(&state)?))
    })
    .transpose()
}

/// Whether the table's rows carry `freeze_state`, which every row lock needs.
pub async fn supports_row_locks(
    tx: &mut PgConnection,
    source: &TableSource,
) -> Result<bool, Status> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass($1)
         AND attname = $2 AND attnum > 0 AND NOT attisdropped)",
    )
    .bind(source.physical_relation())
    .bind(ROW_FREEZE_STATE_COLUMN)
    .fetch_one(&mut *tx)
    .await
    .map_err(crate::error::internal)
}

/// The row a link cell points at.
pub(crate) fn linked_row_id(cell: &crate::catalog::shared::cell::Cell) -> Option<i64> {
    match cell {
        Cell::Link { id, .. } | Cell::Integer(id) => Some(*id),
        _ => None,
    }
}

fn missing_owner() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-owner-required")
}

/// Locked once, before history or data writes. Both sides of a transfer
/// share one chain, so a common ancestor is considered only once.
pub(crate) struct OwnerChain {
    pub levels: Vec<OwnerLevel>,
}

pub(crate) struct OwnerLevel {
    pub table_id: i64,
    pub source: TableSource,
    pub rows: Vec<OwnerRow>,
}

pub(crate) struct OwnerRow {
    pub id: i64,
    pub revision: i64,
}

/// Resolve only declared ownership. A deleted or broken owner definition
/// must not turn a restricted child into a freely writable row.
pub(crate) async fn owner_link(
    tx: &mut PgConnection,
    table_id: i64,
) -> Result<Option<(i64, String)>, Status> {
    let (column, parent): (Option<String>, Option<i64>) = sqlx::query_as(
        "SELECT child.lifecycle_policy->>'owner_link_column', parent.id
         FROM active_table_definitions child
         LEFT JOIN table_definition_columns col ON col.table_definition_id = child.id
           AND col.physical_name = child.lifecycle_policy->>'owner_link_column'
           AND col.child_link_column_id IS NULL
         LEFT JOIN table_definition_links link ON link.column_id = col.id AND link.source_table_id = child.id
         LEFT JOIN active_table_definitions parent ON parent.id = link.linked_table_id
           AND parent.schema_id = child.schema_id
         WHERE child.id = $1 FOR SHARE OF child",
    )
    .bind(table_id)
    .fetch_one(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    match column {
        Some(column) => Ok(Some((parent.ok_or_else(missing_owner)?, column))),
        None => Ok(None),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum OwnerAccess {
    Change,
    EnumLedger,
    Reference,
    CheckEditable,
}

/// Walk live owner IDs even when the link's display values are COPIED.
/// Row locks serialize the decision with ancestor moves and state changes.
async fn lock_owners(
    tx: &mut PgConnection,
    mut table_id: i64,
    mut ids: BTreeSet<i64>,
    access: OwnerAccess,
) -> Result<Option<OwnerChain>, Status> {
    let mut levels = Vec::new();
    let mut seen = BTreeSet::new();
    loop {
        if !seen.insert(table_id) {
            return Err(crate::table_definition::lifecycle_policy::invalid_owner());
        }
        let source = crate::catalog::shared::table_source::load(&mut *tx, table_id).await?;
        if source.storage.is_some() {
            return Err(crate::table_definition::lifecycle_policy::invalid_owner());
        }
        let parent = owner_link(tx, table_id).await?;
        let owner = parent.as_ref().map_or_else(
            || "NULL::bigint".to_owned(),
            |(_, column)| format!("live.{}", quote(column)),
        );
        // Edits, moves and lifecycle actions lock the affected row FOR UPDATE.
        // Serialize changes to the same tree, but allow independent references
        // to coexist with each other and with ledger balance updates.
        let lock = match access {
            OwnerAccess::Change | OwnerAccess::EnumLedger | OwnerAccess::CheckEditable => "NO KEY UPDATE",
            OwnerAccess::Reference => "KEY SHARE",
        };
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT live.id, live.row_revision, live.freeze_state,
                    live.retired_at IS NOT NULL AS retired, {owner} AS owner_id
             FROM {} live
             WHERE live.id = ANY($1) AND NOT live.deleted AND {}
             ORDER BY live.id FOR {lock} OF live",
            source.physical_relation(), source.scope_predicate(),
        )))
        .bind(ids.iter().copied().collect::<Vec<_>>())
        .fetch_all(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
        if rows.len() != ids.len() {
            return Err(missing_owner());
        }
        let mut next = BTreeSet::new();
        let mut members = Vec::with_capacity(rows.len());
        for row in rows {
            let id: i64 = row.try_get("id").map_err(crate::error::internal)?;
            let retired: bool = row.try_get("retired").map_err(crate::error::internal)?;
            let state = FreezeState::parse(
                row.try_get("freeze_state").map_err(crate::error::internal)?,
            )?;
            let locks = if state == FreezeState::Open || access == OwnerAccess::Reference {
                Vec::new()
            } else {
                list_row_locks(&mut *tx, source.schema_id, table_id, id).await?
            };
            let closed = reject_closed(&locks);
            let blocked = match access {
                OwnerAccess::Change | OwnerAccess::CheckEditable => state != FreezeState::Open,
                OwnerAccess::EnumLedger => state == FreezeState::Sealed || closed.is_err(),
                OwnerAccess::Reference => false,
            };
            if retired || blocked {
                if access == OwnerAccess::CheckEditable {
                    return Ok(None);
                }
                let mut args = vec![("table", source.relation.clone()), ("row", id.to_string())];
                let key = if retired {
                    "server-owner-retired"
                } else if state == FreezeState::Sealed || closed.is_err() {
                    let refusal = closed.err().unwrap_or_else(|| sealed(""));
                    args.push(("detail", refusal.message().to_owned()));
                    "server-owner-sealed"
                } else {
                    "server-owner-locked"
                };
                return Err(protection::refusal(crate::i18n::status_args(Code::FailedPrecondition, key, &args), &source, id));
            }
            if parent.is_some() {
                let parent_id: Option<i64> = row.try_get("owner_id").map_err(crate::error::internal)?;
                next.insert(parent_id.ok_or_else(missing_owner)?);
            }
            if access == OwnerAccess::Change {
                members.push(OwnerRow {
                    id,
                    revision: row.try_get("row_revision").map_err(crate::error::internal)?,
                });
            }
        }
        if access == OwnerAccess::Change {
            levels.push(OwnerLevel { table_id, source, rows: members });
        }
        let Some((parent_table, _)) = parent else {
            return Ok(Some(OwnerChain { levels }));
        };
        table_id = parent_table;
        ids = next;
    }
}

pub(crate) async fn guard_owner_chain(
    tx: &mut Transaction<'_, Postgres>,
    parent: i64,
    ids: BTreeSet<i64>,
) -> Result<OwnerChain, Status> {
    lock_owners(tx, parent, ids, OwnerAccess::Change).await?.ok_or_else(missing_owner)
}

/// A selection may begin midway through an ownership tree. Skip explicitly
/// restricted branches, while propagating corruption and query failures.
pub(crate) async fn owners_editable(
    tx: &mut PgConnection,
    table_id: i64,
    owner_id: i64,
) -> Result<bool, Status> {
    Ok(lock_owners(tx, table_id, BTreeSet::from([owner_id]), OwnerAccess::CheckEditable)
        .await?.is_some())
}

/// A new reference may point at a locked row but not a retired one.
/// Existing references are not re-selected when an unrelated field changes.
pub(crate) async fn guard_reference_owners(
    tx: &mut Transaction<'_, Postgres>,
    source: &TableSource,
    table_id: i64,
    row_id: i64,
) -> Result<(), Status> {
    if source.storage.is_none() && let Some((parent, column)) = owner_link(tx, table_id).await? {
        let id = stored_parent(tx, source, &column, row_id).await?.ok_or_else(missing_owner)?;
        let _ = lock_owners(tx, parent, BTreeSet::from([id]), OwnerAccess::Reference).await?;
    }
    Ok(())
}

pub(crate) async fn guard_stored_owners(
    tx: &mut Transaction<'_, Postgres>,
    source: &TableSource,
    table_id: i64,
    policy: &TableLifecyclePolicy,
    row_id: i64,
) -> Result<Option<OwnerChain>, Status> {
    lock_stored_owners(tx, source, table_id, policy, row_id, OwnerAccess::Change).await
}

async fn lock_stored_owners(
    tx: &mut Transaction<'_, Postgres>,
    source: &TableSource,
    table_id: i64,
    policy: &TableLifecyclePolicy,
    row_id: i64,
    access: OwnerAccess,
) -> Result<Option<OwnerChain>, Status> {
    let Some(column) = &policy.owner_link_column else {
        return Ok(None);
    };
    let id = stored_parent(tx, source, column, row_id).await?.ok_or_else(missing_owner)?;
    let (parent, _) = owner_link(tx, table_id).await?.ok_or_else(missing_owner)?;
    lock_owners(tx, parent, BTreeSet::from([id]), access).await
}

/// Check the final physical cells, including imports and script results. A
/// partial update inherits the old owner only when the field was omitted.
pub(crate) async fn guard_write_owners(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    policy: &TableLifecyclePolicy,
    previous: Option<&PhysicalRow<Cell>>,
    changes: &PhysicalRow<Cell>,
) -> Result<Option<OwnerChain>, Status> {
    let Some(column) = &policy.owner_link_column else { return Ok(None) };
    let old = previous.and_then(|row| row.get(column));
    let next = changes.get(column).or(old).and_then(linked_row_id).ok_or_else(missing_owner)?;
    let mut ids = BTreeSet::from([next]);
    if let Some(id) = old.and_then(linked_row_id) {
        ids.insert(id);
    }
    let (parent, _) = owner_link(tx, table_id).await?.ok_or_else(missing_owner)?;
    match guard_owner_chain(tx, parent, ids).await {
        Err(status) if common::grpc_error::protected_record(&status).is_some() => {
            let (table, row) = previous.and_then(|row| row.get("id")).and_then(|id| match id {
                Cell::Integer(id) => Some((table_id, *id)),
                _ => None,
            }).unwrap_or((parent, next));
            Err(protection::at_row(tx, table, row, status).await)
        }
        result => result.map(Some),
    }
}

pub(crate) async fn guard_owner_on_delete(
    tx: &mut Transaction<'_, Postgres>,
    source: &TableSource,
    table_id: i64,
    row_id: i64,
) -> Result<(), Status> {
    let mut followed = None;
    for (child_id, _, column) in owned_child_links(tx, table_id, source.schema_id).await? {
        let child = crate::catalog::shared::table_source::load(&mut **tx, child_id).await?;
        let used: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT id FROM {} WHERE {} = $1 AND NOT deleted AND {}",
            child.physical_relation(), quote(&column), child.scope_predicate(),
        )))
        .bind(row_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if used.is_empty() { continue }
        let made = crate::capabilities::registry().made_rows(tx, child_id, &used).await?.rows;
        if made.len() < used.len() {
            return Err(crate::i18n::status(Code::FailedPrecondition, "server-owner-children"));
        }
        followed = made.into_values().next().map(|row| row.source.0);
    }
    // Nobody can delete these children. They go only with the record they were made from.
    if let Some(table) = followed {
        let table = crate::catalog::shared::table_source::load(&mut **tx, table).await?.relation;
        return Err(crate::i18n::status_args(
            Code::FailedPrecondition, "server-row-lock-source", &[("table", table)],
        ));
    }
    Ok(())
}

/// Keep the same definition locks for deletion and history, including links
/// whose ownership could be enabled by a concurrent policy change.
pub(crate) async fn owned_child_links(
    tx: &mut PgConnection,
    table_id: i64,
    schema_id: i64,
) -> Result<Vec<(i64, i64, String)>, Status> {
    let incoming: Vec<(i64, i64, String, Option<String>)> = sqlx::query_as(
        "SELECT child.id, col.id, col.physical_name, child.lifecycle_policy->>'owner_link_column'
         FROM table_definition_links link
         JOIN table_definitions child ON child.id = link.source_table_id
         JOIN table_definition_columns col ON col.id = link.column_id AND col.table_definition_id = child.id
         WHERE link.linked_table_id = $1 AND child.schema_id = $2 AND NOT child.deleted
         ORDER BY child.id, col.id FOR SHARE OF child",
    )
    .bind(table_id)
    .bind(schema_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    Ok(incoming.into_iter().filter_map(|(id, column_id, column, owner)| {
        (owner.as_ref() == Some(&column)).then_some((id, column_id, column))
    }).collect())
}

pub(super) async fn stored_parent(
    tx: &mut Transaction<'_, Postgres>,
    source: &TableSource,
    link_column: &str,
    row_id: i64,
) -> Result<Option<i64>, Status> {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT {} FROM {} WHERE id = $1 AND {} FOR KEY SHARE",
        quote(link_column),
        source.physical_relation(),
        source.scope_predicate()
    )))
    .bind(row_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)
}

/// Moves the row's `freeze_state` to the strongest lock in force.
async fn sync_freeze_state(
    tx: &mut Transaction<'_, Postgres>,
    source: &TableSource,
    schema_id: i64,
    table_definition_id: i64,
    row_id: i64,
    current: FreezeState,
    retirement: Option<RetirementChange>,
) -> Result<(), Status> {
    let effective = list_row_locks(tx, schema_id, table_definition_id, row_id)
        .await?
        .iter()
        .map(|lock| lock.lock_level.freeze_state())
        .max()
        .unwrap_or(FreezeState::Open);
    if effective == current && retirement.is_none() {
        return Ok(());
    }
    let (retirement_set, retired_by) = match retirement {
        None => ("", None),
        Some(RetirementChange::Retire { retired_by }) => (
            ", retired_at = CURRENT_TIMESTAMP, retired_by = $3",
            retired_by,
        ),
        Some(RetirementChange::Restore) => (", retired_at = NULL, retired_by = $3", None),
    };
    let sql = format!(
        "UPDATE {} SET freeze_state = $1{retirement_set} WHERE id = $2 AND {}",
        source.physical_relation(),
        source.scope_predicate()
    );
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(effective.as_str())
        .bind(row_id);
    if retirement.is_some() {
        query = query.bind(retired_by);
    }
    let updated = query.execute(&mut **tx).await;
    let updated = match updated {
        Ok(updated) => updated,
        Err(error) => {
            return Err(
                immutability_status(&error).unwrap_or_else(|| crate::error::internal(error))
            );
        }
    };
    if updated.rows_affected() != 1 {
        return Err(crate::error::internal(
            "Locked row disappeared while changing its freeze state",
        ));
    }
    // The search index reads the revision. A lock alone leaves it as it was.
    if retirement.is_some() {
        crate::search::enqueue_row_revisions(tx, source, &[row_id]).await?;
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TreeAction {
    SuspendLookups(LookupHold),
    Reopen,
}

/// The rows an action reached, by table.
pub(crate) type TreeRows = Vec<(i64, Vec<i64>)>;

/// A module can hold the answers on related rows even without a row lock.
async fn hold_lookups(
    tx: &mut PgConnection,
    schema_id: i64,
    table: i64,
    rows: &[i64],
    hold: LookupHold,
) -> Result<(), Status> {
    if rows.is_empty() || !table_in_schema(tx, schema_id, table).await? {
        return Ok(());
    }
    let source = crate::catalog::shared::table_source::load(&mut *tx, table).await?;
    let live: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE id = ANY($1) AND NOT deleted AND {} ORDER BY id FOR UPDATE",
        source.physical_relation(), source.scope_predicate(),
    )))
    .bind(rows).fetch_all(&mut *tx).await.map_err(crate::error::internal)?;
    apply_to_tree(tx, &source, table, &live, TreeAction::SuspendLookups(hold)).await?;
    Ok(())
}

/// Holds what these locks of one table cover, when they are taken and when they come back.
/// A lock that is switched off holds nothing new.
pub(super) async fn hold_locks(
    tx: &mut PgConnection,
    source: &TableSource,
    locks: &[RowLockRecord],
) -> Result<(), Status> {
    let mut held = std::collections::BTreeMap::<_, Vec<i64>>::new();
    for lock in locks.iter().filter(|lock| lock.in_force()) {
        if let Some(hold) = lock.hold() {
            held.entry((lock.table_definition_id, hold)).or_default().push(lock.row_id);
        }
    }
    for ((table, hold), rows) in held {
        apply_to_tree(tx, source, table, &rows, TreeAction::SuspendLookups(hold)).await?;
        if matches!(hold, LookupHold::Sales { .. }) {
            // Sales lines need not declare the document as their owner.
            for (lines, ids) in crate::modules::sales::lines(tx, source.schema_id, table, &rows).await? {
                hold_lookups(tx, source.schema_id, lines, &ids, hold).await?;
            }
        }
    }
    Ok(())
}

/// A row can lose its own lock while an ancestor still protects the tree. A lock that a
/// person switched off for a while holds the LOOKUPs as well.
pub(crate) async fn open_rows(
    tx: &mut PgConnection,
    source: &TableSource,
    table: i64,
    ids: &[i64],
) -> Result<Vec<i64>, Status> {
    let mut from = format!("{} r0", source.physical_relation());
    let mut seen = BTreeSet::new();
    let mut current = table;
    while source.storage.is_none() && let Some((parent, column)) = owner_link(tx, current).await? {
        if !seen.insert(current) {
            return Err(crate::table_definition::lifecycle_policy::invalid_owner());
        }
        let owner = crate::catalog::shared::table_source::load(&mut *tx, parent).await?;
        let n = seen.len();
        from.push_str(&format!(
            " JOIN {} r{n} ON r{n}.id = r{}.{} AND NOT r{n}.deleted AND r{n}.retired_at IS NULL AND {}",
            owner.physical_relation(), n - 1, quote(&column), lookup::unlocked_sql(parent, &format!("r{n}.id")),
        ));
        current = parent;
    }
    let active = if source.has_retirement_columns() { " AND r0.retired_at IS NULL" } else { "" };
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT r0.id FROM {from} WHERE r0.id = ANY($1) AND NOT r0.deleted AND {}
           AND {}{active} ORDER BY r0.id FOR NO KEY UPDATE",
        source.scope_predicate(), lookup::unlocked_sql(table, "r0.id"),
    )))
    .bind(ids).fetch_all(tx).await.map_err(crate::error::internal)
}

/// Traverse the same ownership edges on lock and release. A child's own
/// protection keeps its whole subtree closed when an ancestor reopens.
async fn apply_to_tree(
    tx: &mut PgConnection,
    source: &TableSource,
    table_id: i64,
    row_ids: &[i64],
    action: TreeAction,
) -> Result<TreeRows, Status> {
    let mut reached = TreeRows::new();
    let reopen = action == TreeAction::Reopen;
    if reopen && source.revision_policy() != RevisionPolicy::Managed {
        return Ok(reached);
    }
    let roots = if reopen {
        open_rows(tx, source, table_id, row_ids).await?
    } else {
        row_ids.to_vec()
    };
    let mut pending = vec![(table_id, roots)];
    let mut visited = BTreeSet::new();
    while let Some((id, rows)) = pending.pop() {
        if rows.is_empty() {
            continue;
        }
        if !visited.insert(id) {
            return Err(crate::table_definition::lifecycle_policy::invalid_owner());
        }
        let child;
        let table = if id == table_id {
            source
        } else {
            child = crate::catalog::shared::table_source::load(&mut *tx, id).await?;
            &child
        };
        match action {
            TreeAction::SuspendLookups(hold) => lookup::capture(tx, id, table, &rows, hold).await?,
            TreeAction::Reopen => {}
        }
        if table.storage.is_none() {
            pending.extend(lookup::children(tx, source.schema_id, id, &rows, reopen, " FOR UPDATE").await?);
        }
        reached.push((id, rows));
    }
    Ok(reached)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn freeze_state_orders_by_strength() {
        assert!(FreezeState::Open < FreezeState::Frozen);
        assert!(FreezeState::Frozen < FreezeState::Sealed);
        for state in [FreezeState::Open, FreezeState::Frozen, FreezeState::Sealed] {
            assert_eq!(FreezeState::parse(state.as_str()).unwrap(), state);
        }
    }

    #[test]
    fn lock_levels_round_trip() {
        for level in [
            RowLockLevel::Columns,
            RowLockLevel::Frozen,
            RowLockLevel::Sealed,
        ] {
            assert_eq!(RowLockLevel::parse(level.as_str()).unwrap(), level);
        }
        assert!(RowLockLevel::parse("open").is_err());
    }

    #[test]
    fn lifecycle_columns_are_reserved_internal_columns() {
        for name in [
            common::system_column::ROW_FREEZE_STATE_COLUMN,
            common::system_column::ROW_RETIRED_AT_COLUMN,
            common::system_column::ROW_RETIRED_BY_COLUMN,
        ] {
            assert!(common::system_column::is_internal_column(name));
            assert!(common::system_column::is_system_column(name));
            assert!(common::system_column::system_column_names().any(|col| col == name));
            assert!(common::system_column::internal_column_names().any(|col| col == name));
        }
    }
}
