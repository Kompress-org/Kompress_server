//! Only the explicit owner link contributes to a row's saved membership.
//! The table graph is acyclic by construction. A child points back to its
//! owner as a normal link, never as another edge to traverse.
use std::collections::{BTreeMap, BTreeSet, HashSet};

use common::proto::kompress::tables_data::{OwnedChildGroup, OwnedChildVersion, OwnedChildren};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Postgres, Transaction};
use tonic::Status;
use uuid::Uuid;

use super::row_versioning::{self, SnapshotPurpose};
use crate::capabilities::contracts::MadeRows;
use crate::catalog::shared::table_resolution::{GLOBAL_SCHEMA_NAME, ResolvedTable};
use crate::catalog::shared::table_source::{self, TableSource, quote};
use crate::tables_data::row_locks::{OwnerChain, owned_child_links};

pub(super) const CHILDREN: &str = "$owned_children";

#[derive(Default, Deserialize, Serialize)]
pub(super) struct SavedGroup {
    pub(super) table_id: i64,
    pub(super) column_id: i64,
    pub(super) rows: Vec<OwnedChildVersion>,
    // Rows made from another record when this version was saved, with their maker.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) made: BTreeMap<i64, String>,
}

impl SavedGroup {
    /// Whether this saved row comes back by itself with the record it was made from.
    /// It does not when it was entered by hand, or when its maker was switched off since.
    pub(super) fn remade(&self, id: i64, now: &MadeRows) -> bool {
        self.made.get(&id).is_some_and(|maker| now.makers.contains_key(maker))
    }
}

// Owners and children use profile-local tables, including generated document collections.
pub(super) fn dynamic_table(source: &TableSource, id: i64) -> Result<ResolvedTable, Status> {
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
        let made = crate::capabilities::registry().made_rows(tx, table_id, &ids).await?.rows;
        let mut rows = Vec::with_capacity(ids.len());
        for id in ids {
            let version = Box::pin(row_versioning::preserve(
                tx, &child, &source, id, actor, purpose,
            )).await?;
            rows.push(OwnedChildVersion { id, version });
        }
        let made = made.into_iter().map(|(id, row)| (id, row.maker)).collect();
        groups.push(SavedGroup { table_id, column_id, rows, made });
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
) -> Result<(), Status> {
    before_changes(tx, owners, actor, &std::collections::BTreeMap::new()).await
}

/// When restoring a tree, some owners also change their own LOOKUPs. Apply
/// the same preservation policy once per record for both kinds of change.
pub(super) async fn before_changes(
    tx: &mut Transaction<'_, Postgres>,
    owners: &OwnerChain,
    actor: Uuid,
    columns: &std::collections::BTreeMap<(i64, i64), BTreeSet<String>>,
) -> Result<(), Status> {
    for level in &owners.levels {
        let table_id = level.table_id;
        let target = dynamic_table(&level.source, table_id)?;
        for row in &level.rows {
            #[cfg(feature = "custom_eshop")]
            let shared = crate::modules::eshop::shared_revision(tx, table_id, row.id, row.revision, row.version).await?;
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
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_saved_row_comes_back_by_itself_only_while_its_maker_is_there() {
        let saved = serde_json::json!({"table_id":1, "column_id":2, "rows":[], "made":{"7":"module:3"}});
        let group: SavedGroup = serde_json::from_value(saved).unwrap();
        let on = MadeRows { makers: [("module:3".to_owned(), vec![])].into(), ..Default::default() };
        assert!(group.remade(7, &on));
        // Row 8 was entered by hand. A maker that was switched off makes nothing again.
        assert!(!group.remade(8, &on));
        assert!(!group.remade(7, &MadeRows::default()));
    }
}
