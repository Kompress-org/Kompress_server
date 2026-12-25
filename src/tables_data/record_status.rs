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
use sqlx::Row;
use std::collections::BTreeSet;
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
                let owner = table_source::load_physical(&mut *conn, parent).await?;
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

struct RecordStatusAncestor {
    relation: String,
    permission_object: String,
}

pub(crate) struct RecordStatusPlan {
    supported: bool,
    schema_id: i64,
    dynamic: bool,
    invoicing: bool,
    owner_link_display_name: Option<String>,
    query_sql: String,
    ancestors: Vec<RecordStatusAncestor>,
}

async fn build_record_status_plan(
    conn: &mut sqlx::PgConnection,
    target_table_id: i64,
) -> Result<RecordStatusPlan, Status> {
    let mut seen = BTreeSet::from([target_table_id]);
    let source = table_source::load_physical(&mut *conn, target_table_id).await?;
    if !source.has_retirement_columns() {
        return Ok(RecordStatusPlan {
            supported: false,
            schema_id: source.schema_id,
            dynamic: false,
            invoicing: false,
            owner_link_display_name: None,
            query_sql: String::new(),
            ancestors: Vec::new(),
        });
    }
    let (dynamic, invoicing) = if source.storage.is_none() {
        sqlx::query_as::<_, (bool, bool)>(
            "SELECT table_kind = 'dynamic',
                    EXISTS (SELECT 1 FROM profile_modules WHERE scope_name = $2 AND module_id = $3)
             FROM table_definitions WHERE id = $1",
        )
        .bind(target_table_id)
        .bind(&source.schema)
        .bind(crate::modules::einvoicing::ID)
        .fetch_one(&mut *conn)
        .await
        .map_err(internal)?
    } else {
        (false, false)
    };
    let mut parent = if source.storage.is_none() {
        row_locks::owner_link(&mut *conn, target_table_id).await?
    } else {
        None
    };
    let owner_link_display_name = if let Some((_, column)) = &parent {
        sqlx::query_scalar(
            "SELECT display_name FROM table_definition_columns WHERE table_definition_id = $1
             AND physical_name = $2 AND child_link_column_id IS NULL",
        )
        .bind(target_table_id)
        .bind(column)
        .fetch_optional(&mut *conn)
        .await
        .map_err(internal)?
    } else {
        None
    };

    let mut select_cols = vec![
        "r0.row_revision AS __r0_rev".to_string(),
        "r0.freeze_state AS __r0_state".to_string(),
        "r0.retired_at AS __r0_retired".to_string(),
        format!(
            "CASE WHEN r0.freeze_state = 'frozen' THEN EXISTS (
                 SELECT 1 FROM table_row_locks l
                 WHERE l.schema_id = {} AND l.table_definition_id = {}
                   AND l.row_id = r0.id AND l.owner_module = 'manual' AND l.owner_ref = 'freeze'
             ) ELSE FALSE END AS __manually_locked",
            source.schema_id, target_table_id,
        ),
    ];
    let mut from_sql = format!("{} r0", source.physical_relation());
    let where_scope = match source.owner_column() {
        Some(column) => format!("r0.{} = {}", quote(column), source.schema_id),
        None => "TRUE".to_string(),
    };
    let mut ancestors = Vec::new();
    let mut depth = 0usize;
    while let Some((next_table_id, link_column)) = parent {
        if !seen.insert(next_table_id) {
            return Err(crate::table_definition::lifecycle_policy::invalid_owner());
        }
        let row = sqlx::query_as::<_, (i64, String, String, Option<serde_json::Value>, String)>(
            "SELECT definition.schema_id, schema.name, definition.table_name, binding.storage,
                    COALESCE(root.table_name, definition.table_name)
             FROM table_definitions definition
             JOIN schemas schema ON schema.id = definition.schema_id
             LEFT JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
             LEFT JOIN table_definitions root ON root.id = definition.root_table_definition_id
             WHERE definition.id = $1 AND definition.deleted = FALSE",
        )
        .bind(next_table_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(internal)?
        .ok_or_else(|| crate::i18n::status(Code::NotFound, "server-b654319287ec"))?;
        let ancestor_source = table_source::from_metadata(row.0, row.1.clone(), row.2, row.3)?;
        if !ancestor_source.has_retirement_columns() {
            break;
        }
        let permission_object = rbac::table_object(&row.1, &row.4);
        let next_depth = depth + 1;
        let ancestor_scope = match ancestor_source.owner_column() {
            Some(column) => format!(" AND r{next_depth}.{} = {}", quote(column), ancestor_source.schema_id),
            None => String::new(),
        };
        select_cols.push(format!("r{depth}.{} AS __owner_id_{depth}", quote(&link_column)));
        select_cols.push(format!("r{next_depth}.id IS NOT NULL AS __found_{next_depth}"));
        select_cols.push(format!("r{next_depth}.freeze_state AS __state_{next_depth}"));
        select_cols.push(format!("r{next_depth}.retired_at AS __retired_{next_depth}"));
        from_sql.push_str(&format!(
            " LEFT JOIN {} r{next_depth} ON r{next_depth}.id = r{depth}.{} AND NOT r{next_depth}.deleted{ancestor_scope}",
            ancestor_source.physical_relation(),
            quote(&link_column),
        ));
        ancestors.push(RecordStatusAncestor {
            relation: ancestor_source.relation,
            permission_object,
        });
        parent = if ancestor_source.storage.is_none() {
            row_locks::owner_link(&mut *conn, next_table_id).await?
        } else {
            None
        };
        depth = next_depth;
    }

    let query_sql = format!(
        "SELECT {} FROM {from_sql} WHERE r0.id = $1 AND NOT r0.deleted AND {where_scope}",
        select_cols.join(", "),
    );
    Ok(RecordStatusPlan {
        supported: true,
        schema_id: source.schema_id,
        dynamic,
        invoicing,
        owner_link_display_name,
        query_sql,
        ancestors,
    })
}

fn decode_record_status_row(
    plan: &RecordStatusPlan,
    role: &str,
    row: &sqlx::postgres::PgRow,
) -> Result<(RecordStatus, FreezeState), Status> {
    let row_revision: i64 = row.try_get("__r0_rev").map_err(internal)?;
    let state_text: String = row.try_get("__r0_state").map_err(internal)?;
    let retired_at: Option<jiff_sqlx::Timestamp> = row.try_get("__r0_retired").map_err(internal)?;
    let manually_locked: bool = row.try_get("__manually_locked").map_err(internal)?;
    let state = FreezeState::parse(&state_text)?;
    let mut result = RecordStatus {
        supported: true,
        dynamic: plan.dynamic,
        row_revision,
        freeze_state: RowFreezeState::from(state).into(),
        retired_at: retired_at.map(|ts| record_timestamp(ts.to_jiff())),
        owner_link_column: plan.owner_link_display_name.clone(),
        manually_locked,
        ..Default::default()
    };
    let mut disclose = true;
    for (index, ancestor) in plan.ancestors.iter().enumerate() {
        let next_depth = index + 1;
        let owner_id: i64 = row
            .try_get::<Option<i64>, _>(format!("__owner_id_{index}").as_str())
            .map_err(internal)?
            .ok_or_else(crate::table_definition::lifecycle_policy::invalid_owner)?;
        let found: bool = row
            .try_get(format!("__found_{next_depth}").as_str())
            .map_err(internal)?;
        if !found {
            return Err(crate::i18n::status(Code::NotFound, "server-43bf7c34cc60"));
        }
        if disclose
            && !rbac::enforce(role, &ancestor.permission_object, action::READ).map_err(internal)?
        {
            disclose = false;
        }
        let ancestor_state_text: String = row
            .try_get(format!("__state_{next_depth}").as_str())
            .map_err(internal)?;
        let ancestor_state = FreezeState::parse(&ancestor_state_text)?;
        let ancestor_retired: Option<jiff_sqlx::Timestamp> = row
            .try_get(format!("__retired_{next_depth}").as_str())
            .map_err(internal)?;
        // A nearer lock cannot hide an inherited retirement higher up.
        if ancestor_retired.is_some() || (!result.inherited && ancestor_state != FreezeState::Open) {
            result.inherited = true;
            result.owner_retired = ancestor_retired.is_some();
            result.owner_table = disclose.then(|| ancestor.relation.clone());
            result.owner_id = disclose.then_some(owner_id);
            if result.owner_retired {
                break;
            }
        }
    }
    Ok((result, state))
}

pub(super) async fn get_record_status(
    db: &DatabaseContext, role: &str, args: GetTableDataRequest,
) -> Result<RecordStatus, Status> {
    let read_plans = crate::catalog::shared::read_plan_cache::read(db).await;
    let target = rbac::guard::authorize_table_read_for_role(
        db, role, &args.profile_name, &args.table_name,
    ).await?;
    if target.is_global {
        require_data_scope(db, &args.profile_name).await?;
    }
    let plan = read_plans
        .load_record_status(target.table_definition_id, || async {
            let mut conn = db.acquire().await.map_err(internal)?;
            build_record_status_plan(&mut conn, target.table_definition_id).await
        })
        .await?;
    if !plan.supported {
        return Ok(RecordStatus::default());
    }
    if !plan.invoicing {
        let row = sqlx::query(sqlx::AssertSqlSafe(plan.query_sql.clone()))
            .bind(args.id)
            .fetch_optional(db)
            .await
            .map_err(internal)?
            .ok_or_else(|| crate::i18n::status(Code::NotFound, "server-43bf7c34cc60"))?;
        let (result, _) = decode_record_status_row(&plan, role, &row)?;
        return Ok(result);
    }

    let mut tx = db.begin().await.map_err(internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ").execute(&mut *tx).await.map_err(internal)?;
    let row = sqlx::query(sqlx::AssertSqlSafe(plan.query_sql.clone()))
        .bind(args.id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(internal)?
        .ok_or_else(|| crate::i18n::status(Code::NotFound, "server-43bf7c34cc60"))?;
    let (mut result, state) = decode_record_status_row(&plan, role, &row)?;
    let delivery = crate::modules::einvoicing::record_delivery(
        &mut tx, plan.schema_id, target.table_definition_id, args.id, false,
    ).await?;
    let badge = crate::modules::einvoicing::schema::badge(state.into(), delivery.state);
    result.delivery_state = badge.into();
    let attempt = (badge == delivery.state).then_some(delivery);
    tx.commit().await.map_err(internal)?;
    if let Some(delivery) = attempt {
        result.delivery_reason = delivery.reason_for(db, role, &args.profile_name).await?;
    }
    Ok(result)
}

pub(super) async fn list_retired_records(
    db: &DatabaseContext, role: &str, args: RetiredRecordsRequest,
) -> Result<RetiredRecords, Status> {
    let target = rbac::guard::authorize_table_read_for_role(
        db, role, &args.profile_name, &args.table_name,
    ).await?;
    if target.is_global {
        require_data_scope(db, &args.profile_name).await?;
    }
    let mut tx = db.begin().await.map_err(internal)?;
    let source = table_source::load_physical(&mut *tx, target.table_definition_id).await?;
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
