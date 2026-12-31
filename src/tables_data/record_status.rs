//! Read models for the record actions menu. All mutations still recheck
//! permissions, row revisions, and the complete owner chain at write time.
use super::row_locks::{self, FreezeState, RowLockLevel, RowLockRecord};
use crate::auth::rbac::{self, action};
use crate::catalog::shared::{
    link_paths, table_resolution::require_data_scope, table_source::{self, quote},
};
use crate::column_types::temporal::InstantText;
use crate::db::DatabaseContext;
use crate::error::internal;
use common::proto::kompress::tables_data::{
    GetTableDataRequest, LockedColumn, RecordStatus, RetiredRecord, RetiredRecords, RetiredRecordsRequest, RowFreezeState, record_timestamp,
};
use std::collections::{BTreeMap, BTreeSet};
use tonic::{Code, Status};

/// Project retirement without changing a descendant's revision, independent
/// retirement timestamp or seal. Navigation, search and browsing use the
/// same owner path. No ancestor values or ids are returned to the caller.
pub(crate) struct RetirementView {
    pub relation: String,
    pub owned: bool,
}

impl RetirementView {
    pub(crate) async fn load(
        conn: &mut sqlx::PgConnection, table_id: i64, source: &table_source::TableSource,
    ) -> Result<Self, Status> {
        let mut current = table_id;
        let mut visited = BTreeSet::from([current]);
        let mut joins = String::new();
        let mut dates = Vec::new();
        // Only same-profile physical tables can participate in ownership.
        if source.storage.is_none() {
            while let Some((parent, column)) = row_locks::owner_link(conn, current).await? {
                if !visited.insert(parent) {
                    return Err(crate::table_definition::lifecycle_policy::invalid_owner());
                }
                let owner = table_source::load(&mut *conn, parent).await?;
                if owner.schema_id != source.schema_id || owner.storage.is_some() {
                    return Err(crate::table_definition::lifecycle_policy::invalid_owner());
                }
                let child = dates.len();
                let next = child + 1;
                joins.push_str(&format!(
                    " LEFT JOIN {} r{next} ON r{next}.id = r{child}.{} AND NOT r{next}.deleted",
                    owner.physical_relation(), quote(&column),
                ));
                dates.push(format!("r{next}.retired_at"));
                current = parent;
            }
        }
        let physical = source.physical_relation();
        let scope = source.scope_predicate();
        let owned = !dates.is_empty();
        let relation = if owned {
            let ancestors = dates.join(", ");
            format!(
                "(SELECT r0.id, r0.row_revision, r0.freeze_state, r0.deleted,
                         COALESCE(r0.retired_at, {ancestors}) AS retired_at,
                         COALESCE({ancestors}) IS NOT NULL AS owner_retired
                  FROM {physical} r0{joins})",
            )
        } else {
            format!(
                "(SELECT id, row_revision, freeze_state, deleted, retired_at, FALSE AS owner_retired
                  FROM {physical} WHERE {scope})",
            )
        };
        Ok(Self { relation, owned })
    }
}

impl From<FreezeState> for RowFreezeState {
    fn from(state: FreezeState) -> Self {
        match state {
            FreezeState::Open => RowFreezeState::Open,
            FreezeState::Frozen => RowFreezeState::Frozen,
            FreezeState::Sealed => RowFreezeState::Sealed,
        }
    }
}

pub(super) async fn get_record_status(
    db: &DatabaseContext, role: &str, args: GetTableDataRequest,
) -> Result<RecordStatus, Status> {
    let target = rbac::guard::authorize_table_read_for_role(
        db, role, &args.profile_name, &args.table_name,
    ).await?;
    require_data_scope(db, &args.profile_name).await?;
    let mut tx = db.begin().await.map_err(internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ").execute(&mut *tx).await.map_err(internal)?;
    let mut result = RecordStatus::default();
    let mut attempt = None;
    let mut seen = BTreeSet::new();
    let mut table_id = target.table_definition_id;
    let mut id = args.id;
    let mut disclose = true;
    loop {
        if !seen.insert(table_id) {
            return Err(crate::table_definition::lifecycle_policy::invalid_owner());
        }
        let source = table_source::load(&mut *tx, table_id).await?;
        if !source.has_retirement_columns() {
            return Ok(result);
        }
        let parent = if source.storage.is_none() {
            row_locks::owner_link(&mut tx, table_id).await?
        } else { None };
        let owner = parent.as_ref().map(|(_, column)| quote(column)).unwrap_or_else(|| "NULL::bigint".into());
        let row: (i64, String, Option<jiff_sqlx::Timestamp>, Option<i64>) =
            sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT row_revision, freeze_state, retired_at, {owner}
                 FROM {} WHERE id = $1 AND NOT deleted AND {}",
                source.physical_relation(), source.scope_predicate(),
            ))).bind(id).fetch_optional(&mut *tx).await.map_err(internal)?
                .ok_or_else(|| crate::i18n::status(Code::NotFound, "server-43bf7c34cc60"))?;
        let state = FreezeState::parse(&row.1)?;
        if table_id == target.table_definition_id {
            result.supported = true;
            if source.storage.is_none() {
                let (dynamic, invoicing) = sqlx::query_as::<_, (bool, bool)>(
                    "SELECT table_kind = 'dynamic',
                            EXISTS (SELECT 1 FROM profile_modules WHERE scope_name = $2 AND module_id = $3)
                     FROM table_definitions WHERE id = $1",
                ).bind(table_id).bind(&source.schema).bind(crate::modules::einvoicing::ID)
                    .fetch_one(&mut *tx).await.map_err(internal)?;
                result.dynamic = dynamic;
                if invoicing {
                    let delivery = crate::modules::einvoicing::record_delivery(
                        &mut tx, source.schema_id, table_id, id,
                    ).await?;
                    let badge = crate::modules::einvoicing::schema::badge(state.into(), delivery.state);
                    result.delivery_state = badge.into();
                    if badge == delivery.state {
                        attempt = Some(delivery);
                    }
                }
            }
            result.row_revision = row.0;
            result.freeze_state = RowFreezeState::from(state).into();
            result.retired_at = row.2.map(|ts| record_timestamp(ts.to_jiff()));
            if let Some((_, column)) = &parent {
                result.owner_link_column = sqlx::query_scalar(
                    "SELECT display_name FROM table_definition_columns WHERE table_definition_id = $1
                     AND physical_name = $2 AND child_link_column_id IS NULL",
                ).bind(table_id).bind(column).fetch_optional(&mut *tx).await.map_err(internal)?;
            }
            let locks = row_locks::list_row_locks(&mut tx, source.schema_id, table_id, id).await?;
            result.manually_locked = state == FreezeState::Frozen
                && locks.iter().any(|lock| lock.owner_module == "manual" && lock.owner_ref == "freeze");
            result.locked_columns = locked_columns(&mut tx, role, table_id, &locks).await?;
        } else {
            if disclose {
                match rbac::authorize_catalogue_on(&mut tx, role, table_id, action::READ).await {
                    Ok(()) => {}
                    Err(error) if error.code() == Code::PermissionDenied => disclose = false,
                    Err(error) => return Err(error),
                }
            }
            // A nearer lock cannot hide an inherited retirement higher up.
            if row.2.is_some() || (!result.inherited && state != FreezeState::Open) {
                result.inherited = true;
                result.owner_retired = row.2.is_some();
                result.owner_table = disclose.then_some(source.relation);
                result.owner_id = disclose.then_some(id);
                if result.owner_retired { break }
            }
        }
        let Some((next, _)) = parent else { break };
        id = row.3.ok_or_else(crate::table_definition::lifecycle_policy::invalid_owner)?;
        table_id = next;
    }
    tx.commit().await.map_err(internal)?;
    if let Some(delivery) = attempt {
        result.delivery_reason = delivery.reason_for(db, role, &args.profile_name).await?;
    }
    Ok(result)
}

/// The columns only another record or module may change, under their public
/// names. The write path refuses the same columns.
pub(crate) async fn locked_columns(
    conn: &mut sqlx::PgConnection, role: &str, table_id: i64, locks: &[RowLockRecord],
) -> Result<Vec<LockedColumn>, Status> {
    let mut sources = BTreeMap::<&str, String>::new();
    for lock in locks.iter().filter(|lock| lock.lock_level == RowLockLevel::Columns) {
        let source = match crate::capabilities::registry().column_lock_source(conn, lock).await {
            Ok(source) => source,
            // The record behind it is closed, so the value is not changed there either.
            Err(error) if error.code() == Code::FailedPrecondition => None,
            Err(error) => return Err(error),
        };
        let mut table = String::new();
        if let Some(id) = source {
            match rbac::authorize_catalogue_on(conn, role, id, action::READ).await {
                Ok(()) => {
                    table = crate::catalog::repo::tables::name_by_id(&mut *conn, id)
                        .await.map_err(internal)?.unwrap_or_default();
                }
                Err(error) if error.code() == Code::PermissionDenied => {}
                Err(error) => return Err(error),
            }
        }
        for column in &lock.locked_columns {
            let known = sources.entry(column).or_default();
            if known.is_empty() {
                known.clone_from(&table);
            }
        }
    }
    if sources.is_empty() {
        return Ok(Vec::new());
    }
    let physical = sources.keys().copied().collect::<Vec<_>>();
    let names: Vec<(String, String)> = sqlx::query_as(
        "SELECT physical_name, display_name FROM table_definition_columns
         WHERE table_definition_id = $1 AND physical_name = ANY($2) AND child_link_column_id IS NULL ORDER BY id",
    ).bind(table_id).bind(&physical).fetch_all(conn).await.map_err(internal)?;
    Ok(names.into_iter().map(|(physical, column_name)| LockedColumn {
        column_name, source_table: sources.remove(physical.as_str()).unwrap_or_default(),
    }).collect())
}

pub(super) async fn list_retired_records(
    db: &DatabaseContext, role: &str, args: RetiredRecordsRequest,
) -> Result<RetiredRecords, Status> {
    let target = rbac::guard::authorize_table_read_for_role(
        db, role, &args.profile_name, &args.table_name,
    ).await?;
    require_data_scope(db, &args.profile_name).await?;
    let mut tx = db.begin().await.map_err(internal)?;
    let source = table_source::load(&mut *tx, target.table_definition_id).await?;
    if !source.has_retirement_columns() {
        return Ok(RetiredRecords::default());
    }
    let view = RetirementView::load(&mut tx, target.table_definition_id, &source).await?;
    let mut rows: Vec<(i64, i64, jiff_sqlx::Timestamp, String, bool)> =
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT id, row_revision, retired_at, freeze_state, owner_retired FROM {} retired
             WHERE id > $1 AND retired_at IS NOT NULL AND NOT deleted ORDER BY id LIMIT 51",
            view.relation,
        ))).bind(args.after_id.max(0)).fetch_all(&mut *tx).await.map_err(internal)?;
    let has_more = rows.len() > 50;
    rows.truncate(50);
    let ids = rows.iter().map(|row| (row.0, 0)).collect::<Vec<_>>();
    let mut labels = link_paths::label_rows(
        &mut tx, target.table_definition_id, &ids, None, link_paths::MAX_DEPTH, InstantText::Canonical,
    ).await?;
    tx.commit().await.map_err(internal)?;
    let rows = rows.into_iter().map(|(id, row_revision, at, state, owner_retired)| {
        Ok(RetiredRecord {
            id, row_revision, owner_retired, retired_at: Some(record_timestamp(at.to_jiff())),
            label: labels.remove(&(id, 0)).unwrap_or_default(),
            sealed: FreezeState::parse(&state)? == FreezeState::Sealed,
        })
    }).collect::<Result<Vec<_>, Status>>()?;
    Ok(RetiredRecords { rows, has_more })
}
