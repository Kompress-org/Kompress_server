//! Only the explicit owner link contributes to a row's saved membership.
//! The table graph is acyclic by construction. A child points back to its
//! owner as a normal link, never as another edge to traverse.
use std::collections::{BTreeSet, HashSet};

use common::proto::kompress::tables_data::{OwnedChildGroup, OwnedChildVersion, OwnedChildren};
use serde::Serialize;
use sqlx::{PgPool, Postgres, Transaction};
use tonic::Status;
use uuid::Uuid;

use super::row_versioning::{self, SnapshotPurpose};
use crate::catalog::shared::table_resolution::{GLOBAL_SCHEMA_NAME, ResolvedTable};
use crate::catalog::shared::table_source::{self, TableSource, quote};
use crate::tables_data::row_locks::{self, OwnerChain, owned_child_links};

pub(super) const CHILDREN: &str = "$owned_children";

#[derive(Serialize)]
struct SavedGroup {
    table_id: i64,
    column_id: i64,
    rows: Vec<OwnedChildVersion>,
}

// Owners and children use profile-local tables, including generated document collections.
fn dynamic_table(source: &TableSource, id: i64) -> Result<ResolvedTable, Status> {
    if source.storage.is_some() {
        return Err(crate::error::data_loss("Invalid storage for an ownership link"));
    }
    Ok(ResolvedTable {
        schema_id: source.schema_id,
        schema_name: source.schema.clone(),
        table_definition_id: id,
        table_name: source.relation.clone(),
        is_global: source.schema == GLOBAL_SCHEMA_NAME,
    })
}

/// The parent is already locked FOR UPDATE. Child writes lock the parent
/// before changing membership. Persist children before hashing their parent.
pub(super) async fn capture(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    row_id: i64,
    snapshot: &mut serde_json::Value,
    actor: Uuid,
    purpose: SnapshotPurpose,
) -> Result<(), Status> {
    let links = owned_child_links(tx, target.table_definition_id, target.schema_id).await?;
    let mut groups = Vec::with_capacity(links.len());
    for (table_id, column_id, column) in links {
        let source = table_source::load(&mut **tx, table_id).await?;
        let child = dynamic_table(&source, table_id)?;
        let ids: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT id FROM {} WHERE {} = $1 AND NOT deleted AND {} ORDER BY id FOR UPDATE",
            source.physical_relation(), quote(&column), source.scope_predicate(),
        )))
        .bind(row_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        let mut rows = Vec::with_capacity(ids.len());
        for id in ids {
            let version = Box::pin(row_versioning::preserve(
                tx, &child, &source, id, actor, purpose,
            )).await?;
            rows.push(OwnedChildVersion { id, version });
        }
        groups.push(SavedGroup { table_id, column_id, rows });
    }
    if !groups.is_empty() {
        snapshot[CHILDREN] = serde_json::to_value(groups).map_err(crate::error::internal)?;
    }
    Ok(())
}

pub(crate) enum ReadAccess<'a> {
    Role(&'a str),
    Tables(Option<&'a HashSet<i64>>),
}

/// Resolve only names from today's catalog. The membership, order and
/// versions all come from the parent snapshot, including an empty group.
pub(crate) async fn read(
    pool: &PgPool,
    target: &ResolvedTable,
    row_id: i64,
    version: i64,
    access: ReadAccess<'_>,
) -> Result<Option<OwnedChildren>, Status> {
    if version == 0 {
        return Ok(None);
    }
    let saved: Vec<(i64, String, String, sqlx::types::Json<Vec<OwnedChildVersion>>)> = sqlx::query_as(
        "SELECT child.id, child.table_name, COALESCE(col.display_name, ''), member.rows
         FROM table_row_versions saved
         CROSS JOIN LATERAL jsonb_to_recordset(saved.snapshot -> $4::text)
           AS member(table_id bigint, column_id bigint, rows jsonb)
         JOIN table_definitions child ON child.id = member.table_id
         LEFT JOIN table_definition_columns col ON col.table_definition_id = child.id AND col.id = member.column_id
         WHERE saved.table_definition_id = $1 AND saved.source_row_id = $2 AND saved.version_number = $3
           AND child.schema_id = $5 AND NOT child.deleted
         ORDER BY child.id",
    )
    .bind(target.table_definition_id)
    .bind(row_id)
    .bind(version)
    .bind(CHILDREN)
    .bind(target.schema_id)
    .fetch_all(pool)
    .await
    .map_err(crate::error::internal)?;
    let mut groups = Vec::new();
    for (id, table_name, link_column, sqlx::types::Json(rows)) in saved {
        // Permission on an owner does not grant access to its children.
        let allowed = match access {
            ReadAccess::Role(role) => crate::auth::rbac::may_read_table_definition(pool, role, id).await?,
            ReadAccess::Tables(ids) => ids.is_none_or(|tables| tables.contains(&id)),
        };
        if allowed {
            groups.push(OwnedChildGroup { table_name, link_column, rows });
        }
    }
    Ok((!groups.is_empty()).then_some(OwnedChildren { groups }))
}

/// Use the same locked rows that passed the ownership checks. Preserve
/// descendants first so their owners can reuse those exact snapshots.
pub(crate) async fn before_change(
    tx: &mut Transaction<'_, Postgres>,
    owners: &OwnerChain,
    actor: Uuid,
) -> Result<bool, Status> {
    before_changes(tx, owners, actor, &std::collections::BTreeMap::new()).await
}

/// When restoring a tree, some owners also change their own LOOKUPs. Apply
/// the same preservation policy once per record for both kinds of change.
pub(super) async fn before_changes(
    tx: &mut Transaction<'_, Postgres>,
    owners: &OwnerChain,
    actor: Uuid,
    columns: &std::collections::BTreeMap<(i64, i64), BTreeSet<String>>,
) -> Result<bool, Status> {
    let mut saved = false;
    for level in &owners.levels {
        let table_id = level.table_id;
        let target = dynamic_table(&level.source, table_id)?;
        for row in &level.rows {
            #[cfg(feature = "custom_eshop")]
            let shared = crate::modules::eshop::shared_revision(tx, table_id, row.id, row.revision).await?;
            #[cfg(not(feature = "custom_eshop"))]
            let shared = false;
            let mut changed = columns.get(&(table_id, row.id)).cloned().unwrap_or_default();
            changed.insert(CHILDREN.to_owned());
            if row_versioning::needs_snapshot_before_change(
                tx, table_id, row.id, row.version, Some(row.since), shared,
                changed,
            ).await? {
                row_versioning::preserve(
                    tx, &target, &level.source, row.id, actor, SnapshotPurpose::BeforeChange,
                ).await?;
                saved = true;
            }
        }
    }
    Ok(saved)
}

/// A ledger writes directly to a locked row. A nonzero movement and a
/// changed derived value are known changes. A Boolean or enum contribution
/// may leave the projected value untouched.
pub(crate) enum Projection<'a> {
    Changed,
    Boolean(&'a str, bool),
    Enumeration(&'a str, &'a str),
}

pub(crate) async fn before_projection(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    row_id: i64,
    projection: Projection<'_>,
) -> Result<(), Status> {
    let Some((parent, column)) = row_locks::owner_link(tx, table_id).await? else {
        return Ok(());
    };
    let source = table_source::load(&mut **tx, table_id).await?;
    let changed = match projection {
        Projection::Changed => "TRUE".to_owned(),
        Projection::Boolean(name, _) | Projection::Enumeration(name, _) => {
            format!("{} IS DISTINCT FROM $2", quote(name))
        }
    };
    let sql = format!(
        "SELECT {}, {changed} FROM {} WHERE id = $1 AND {} AND NOT deleted",
        quote(&column), source.physical_relation(), source.scope_predicate(),
    );
    let query = sqlx::query_as::<_, (i64, bool)>(sqlx::AssertSqlSafe(sql)).bind(row_id);
    let query = match projection {
        Projection::Changed => query,
        Projection::Boolean(_, value) => query.bind(value),
        Projection::Enumeration(_, value) => query.bind(value),
    };
    let (id, changed) = query.fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    // An additional contribution can leave a Boolean or enum aggregate
    // unchanged. It still needs permission, but creates no history.
    let owners = row_locks::guard_owner_chain(tx, parent, BTreeSet::from([id])).await?;
    if changed {
        before_change(tx, &owners, Uuid::nil()).await?;
    }
    Ok(())
}
