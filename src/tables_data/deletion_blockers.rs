//! A read-only explanation of ownership blockers. A delete still checks
//! direct children under its own locks, including any created after preview.
use super::row_locks;
use crate::auth::rbac::{self, action};
use crate::catalog::shared::{table_resolution::require_data_scope, table_source::{self, quote}};
use crate::db::DatabaseContext;
use crate::error::internal;
use common::proto::kompress::tables_data::{DeletionBlockers, DeletionBlockersRequest, OwnedBlockers};
use sqlx::PgConnection;
use std::collections::BTreeSet;
use tonic::{Code, Status};

pub(super) async fn list_deletion_blockers(
    db: &DatabaseContext, role: &str, args: DeletionBlockersRequest,
) -> Result<DeletionBlockers, Status> {
    let target = rbac::guard::authorize_table_read_for_role(
        db, role, &args.profile_name, &args.table_name,
    ).await?;
    require_data_scope(db, &args.profile_name).await?;
    let mut tx = db.begin().await.map_err(internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ").execute(&mut *tx).await.map_err(internal)?;
    rbac::authorize_catalogue_on(&mut tx, role, target.table_definition_id, action::DELETE).await?;
    super::protection::guard_removal(&mut tx, target.schema_id, target.table_definition_id, args.id).await?;
    let root = table_source::load(&mut *tx, target.table_definition_id).await?;
    let mut result = DeletionBlockers::default();
    if root.storage.is_some() {
        return Ok(result);
    }
    let root_ids = format!(
        "SELECT id FROM {} WHERE id = $1 AND NOT deleted AND {}",
        root.physical_relation(), root.scope_predicate(),
    );
    let mut pending = vec![(target.table_definition_id, root_ids)];
    let mut seen = BTreeSet::new();
    while let Some((parent, parent_ids)) = pending.pop() {
        if !seen.insert(parent) {
            return Err(crate::table_definition::lifecycle_policy::invalid_owner());
        }
        for (table, _, column) in row_locks::owned_child_links(&mut tx, parent, target.schema_id).await? {
            let child = table_source::load(&mut *tx, table).await?;
            // Keep the entire ownership path in SQL. Only a page of readable
            // IDs crosses the boundary, even for a very large order.
            let ids = format!(
                "SELECT id FROM {} WHERE {} IN ({parent_ids}) AND NOT deleted AND {}",
                child.physical_relation(), quote(&column), child.scope_predicate(),
            );
            // Rows a module made from another record go with that record. They are nothing
            // to delete first, but what somebody added below them is.
            let made = made_rows(&mut tx, table, &ids, args.id).await?;
            let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT COUNT(*) FROM ({ids}) children WHERE id <> ALL($2)"
            ))).bind(args.id).bind(&made).fetch_one(&mut *tx).await.map_err(internal)?;
            if count == 0 {
                if !made.is_empty() { pending.push((table, ids)); }
                continue;
            }
            match rbac::authorize_catalogue_on(&mut tx, role, table, action::READ).await {
                Err(error) if error.code() == Code::PermissionDenied => {
                    result.restricted = true;
                    continue;
                }
                Err(error) => return Err(error),
                Ok(()) => {}
            }
            pending.push((table, ids.clone()));
            if args.child_table.as_ref().is_some_and(|name| name != &child.relation) {
                continue;
            }
            let mut rows: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT id FROM ({ids}) children WHERE id > $2 AND id <> ALL($3) ORDER BY id LIMIT 51"
            ))).bind(args.id).bind(args.after_id.max(0)).bind(&made).fetch_all(&mut *tx).await.map_err(internal)?;
            let has_more = rows.len() > 50;
            rows.truncate(50);
            result.groups.push(OwnedBlockers { table_name: child.relation, count, ids: rows, has_more });
        }
    }
    tx.commit().await.map_err(internal)?;
    // Descendants precede their owners in the review.
    result.groups.reverse();
    Ok(result)
}

async fn made_rows(conn: &mut PgConnection, table: i64, ids: &str, root: i64) -> Result<Vec<i64>, Status> {
    let modules = crate::capabilities::registry();
    if modules.made_rows(conn, table, &[]).await?.makers.is_empty() {
        return Ok(Vec::new());
    }
    let rows: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(ids.to_owned()))
        .bind(root).fetch_all(&mut *conn).await.map_err(internal)?;
    Ok(modules.made_rows(conn, table, &rows).await?.rows.into_keys().collect())
}
