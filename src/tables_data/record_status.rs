//! Read models for the record actions menu. All mutations still recheck
//! permissions, row revisions, and the complete owner chain at write time.
use super::row_locks::{self, FreezeState};
use crate::auth::rbac::{self, action};
use crate::catalog::shared::{
    link_paths, table_resolution::require_data_scope, table_source::{self, quote},
};
use crate::column_types::temporal::InstantText;
use crate::db::DatabaseContext;
use crate::error::internal;
use common::proto::kompress::tables_data::{
    GetTableDataRequest, RecordStatus, RetiredRecord, RetiredRecords, RetiredRecordsRequest, RowFreezeState, record_timestamp,
};
use std::collections::BTreeSet;
use tonic::{Code, Status};

fn state_code(state: FreezeState) -> RowFreezeState {
    match state {
        FreezeState::Open => RowFreezeState::Open,
        FreezeState::Frozen => RowFreezeState::Frozen,
        FreezeState::Sealed => RowFreezeState::Sealed,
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
            result.dynamic = source.storage.is_none() && sqlx::query_scalar::<_, bool>(
                "SELECT table_kind = 'dynamic' FROM table_definitions WHERE id = $1"
            ).bind(table_id).fetch_one(&mut *tx).await.map_err(internal)?;
            if result.dynamic && !target.is_global {
                result.review_link_columns = super::operations::owner_move::review_links(&mut tx, table_id)
                    .await?.into_iter().map(|link| link.display_name).collect();
            }
            result.row_revision = row.0;
            result.freeze_state = state_code(state).into();
            result.retired_at = row.2.map(|ts| record_timestamp(ts.to_jiff()));
            if let Some((_, column)) = &parent {
                result.owner_link_column = sqlx::query_scalar(
                    "SELECT display_name FROM table_definition_columns WHERE table_definition_id = $1
                     AND physical_name = $2 AND child_link_column_id IS NULL",
                ).bind(table_id).bind(column).fetch_optional(&mut *tx).await.map_err(internal)?;
            }
            if state == FreezeState::Frozen {
                result.manually_locked = row_locks::list_row_locks(
                    &mut tx, source.schema_id, table_id, id,
                ).await?.iter().any(|lock| lock.owner_module == "manual" && lock.owner_ref == "freeze");
            }
        } else {
            if disclose {
                match rbac::authorize_catalogue_on(&mut tx, role, table_id, action::READ).await {
                    Ok(()) => {}
                    Err(error) if error.code() == Code::PermissionDenied => disclose = false,
                    Err(error) => return Err(error),
                }
            }
            if state != FreezeState::Open || row.2.is_some() {
                result.inherited = true;
                result.owner_retired = row.2.is_some();
                if disclose {
                    result.owner_table = Some(source.relation);
                    result.owner_id = Some(id);
                }
                break;
            }
        }
        let Some((next, _)) = parent else { break };
        id = row.3.ok_or_else(crate::table_definition::lifecycle_policy::invalid_owner)?;
        table_id = next;
    }
    tx.commit().await.map_err(internal)?;
    Ok(result)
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
    let mut rows: Vec<(i64, i64, jiff_sqlx::Timestamp, String)> =
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT id, row_revision, retired_at, freeze_state FROM {}
             WHERE id > $1 AND retired_at IS NOT NULL AND NOT deleted AND {} ORDER BY id LIMIT 51",
            source.physical_relation(), source.scope_predicate(),
        ))).bind(args.after_id.max(0)).fetch_all(&mut *tx).await.map_err(internal)?;
    let has_more = rows.len() > 50;
    rows.truncate(50);
    let ids = rows.iter().map(|row| (row.0, 0)).collect::<Vec<_>>();
    let mut labels = link_paths::label_rows(
        &mut tx, target.table_definition_id, &ids, None, link_paths::MAX_DEPTH, InstantText::Canonical,
    ).await?;
    tx.commit().await.map_err(internal)?;
    let rows = rows.into_iter().map(|(id, row_revision, at, state)| {
        Ok(RetiredRecord {
            id, row_revision, retired_at: Some(record_timestamp(at.to_jiff())),
            label: labels.remove(&(id, 0)).unwrap_or_default(),
            sealed: FreezeState::parse(&state)? == FreezeState::Sealed,
        })
    }).collect::<Result<Vec<_>, Status>>()?;
    Ok(RetiredRecords { rows, has_more })
}
