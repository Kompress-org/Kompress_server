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
use crate::tables_data::row_locks::{OwnerRows, owned_child_links};

const CHILDREN: &str = "$owned_children";

#[derive(Serialize)]
struct SavedGroup {
    table_id: i64,
    column_id: i64,
    rows: Vec<OwnedChildVersion>,
}

// Ownership is restricted to dynamic tables in the same profile.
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
            let version = Box::pin(row_versioning::preserve_row_in_tx(
                tx, &child, &source, id, actor,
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

/// Walk both sides of a move together. Each level can have only one owner
/// table. A shared ancestor must see the complete pre-move tree exactly once.
pub(crate) async fn before_change(
    tx: &mut Transaction<'_, Postgres>,
    owners: &OwnerRows,
    actor: Uuid,
) -> Result<bool, Status> {
    let mut table_id = owners.table_id;
    let mut ids = owners.ids.clone();
    let mut saved = false;
    let mut seen = BTreeSet::new();
    loop {
        if !seen.insert(table_id) {
            return Err(crate::table_definition::lifecycle_policy::invalid_owner());
        }
        let source = table_source::load(&mut **tx, table_id).await?;
        let target = dynamic_table(&source, table_id)?;
        let parent = owner_link(tx, table_id).await?;
        let owner = parent.as_ref().map_or_else(
            || "NULL::bigint".to_owned(),
            |(_, column)| format!("live.{}", quote(column)),
        );
        let rows: Vec<(i64, i64, i64, jiff_sqlx::Timestamp, Option<i64>)> =
            sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT live.id, live.version, live.row_revision,
                        COALESCE(changes.changed_at, live.created_at), {owner}
                 FROM {} live
                 LEFT JOIN table_row_data_changes changes
                   ON changes.table_definition_id = $1 AND changes.row_id = live.id
                 WHERE live.id = ANY($2) AND NOT live.deleted AND {}
                 ORDER BY live.id FOR UPDATE OF live",
                source.physical_relation(), source.scope_predicate(),
            )))
            .bind(table_id)
            .bind(&ids)
            .fetch_all(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
        if rows.len() != ids.len() {
            return Err(crate::table_definition::lifecycle_policy::invalid_owner());
        }
        let mut next = BTreeSet::new();
        for (id, version, _revision, since, parent_id) in rows {
            #[cfg(feature = "custom_eshop")]
            let shared = crate::modules::eshop::shared_revision(tx, table_id, id, _revision).await?;
            #[cfg(not(feature = "custom_eshop"))]
            let shared = false;
            // This changes membership, not a projected scalar. Direct COPIED
            // reads and previously saved references still protect the row.
            if row_versioning::needs_snapshot_before_change(
                tx, table_id, id, version, Some(since.to_jiff()), shared,
                BTreeSet::from([CHILDREN.to_owned()]),
            ).await? {
                row_versioning::preserve(tx, &target, &source, id, actor, SnapshotPurpose::BeforeChange).await?;
                saved = true;
            }
            if parent.is_some() {
                next.insert(parent_id.ok_or_else(crate::table_definition::lifecycle_policy::invalid_owner)?);
            }
        }
        let Some((parent_table, _)) = parent else {
            return Ok(saved);
        };
        table_id = parent_table;
        ids = next.into_iter().collect();
    }
}

async fn owner_link(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<Option<(i64, String)>, Status> {
    sqlx::query_as(
        "SELECT link.linked_table_id, col.physical_name
         FROM table_definitions child
         JOIN table_definition_columns col ON col.table_definition_id = child.id
           AND col.physical_name = child.lifecycle_policy->>'owner_link_column'
         JOIN table_definition_links link ON link.column_id = col.id AND link.source_table_id = child.id
         WHERE child.id = $1 AND NOT child.deleted FOR SHARE OF child",
    )
    .bind(table_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)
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
    let Some((parent, column)) = owner_link(tx, table_id).await? else {
        return Ok(());
    };
    let source = table_source::load(&mut **tx, table_id).await?;
    let condition = match projection {
        Projection::Changed => String::new(),
        Projection::Boolean(name, _) | Projection::Enumeration(name, _) => {
            format!(" AND {} IS DISTINCT FROM $2", quote(name))
        }
    };
    let sql = format!(
        "SELECT {} FROM {} WHERE id = $1 AND {} AND NOT deleted{condition}",
        quote(&column), source.physical_relation(), source.scope_predicate(),
    );
    let query = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql)).bind(row_id);
    let query = match projection {
        Projection::Changed => query,
        Projection::Boolean(_, value) => query.bind(value),
        Projection::Enumeration(_, value) => query.bind(value),
    };
    if let Some(id) = query.fetch_optional(&mut **tx).await.map_err(crate::error::internal)? {
        let owners = OwnerRows { table_id: parent, ids: vec![id] };
        before_change(tx, &owners, Uuid::nil()).await?;
    }
    Ok(())
}
