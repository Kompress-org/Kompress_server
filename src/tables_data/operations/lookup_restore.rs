//! Reconnect explicit selections only after the user has reviewed the exact
//! result. The preview and apply paths both resolve the entire selection at
//! once, so a child looking through a restored parent sees its new values.
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};

use common::proto::kompress::common::CellValue;
use common::proto::kompress::tables_data::{
    LookupRestoreChange, LookupRestoreRequest, LookupRestoreResponse, LookupRestoreRow,
};
use sha2::{Digest, Sha256};
use sqlx::{Acquire, Postgres, Row, Transaction};
use tokio::sync::mpsc;
use tonic::{Code, Status};
use uuid::Uuid;

use super::owned_history;
use crate::auth::rbac::{self, action};
use crate::catalog::shared::column_mapping::{TableColumnMapping, load_table_column_mappings};
use crate::catalog::shared::table_resolution::{require_data_scope, resolve_visible_table};
use crate::catalog::shared::table_source::{self, TableSource, quote};
use crate::catalog::shared::cell::{Cell, read_cast};
use crate::column_types::row_currency::{CurrencySources, currency_on_row, currency_select_items};
use crate::db::DatabaseContext;
use crate::error::internal;
use crate::search::{IndexCommand, IndexCommandData, SearchIndexOperation, enqueue_search_index_job, notify_indexer};
use crate::tables_data::audit_events::{RowAuditEventKind, RowAuditEventSpec, record_row_audit_event};
use crate::tables_data::row_locks::{self, FreezeState, OwnerChain, RowMutationKind};

const MAX_ROOTS: usize = 500;
#[derive(Default, PartialEq, serde::Serialize)]
struct ProjectedValue {
    cell: Option<CellValue>,
    label: Option<String>,
}

type Values = BTreeMap<i64, BTreeMap<String, ProjectedValue>>;

struct Batch {
    table_id: i64,
    source: TableSource,
    ids: Vec<i64>,
    columns: Vec<TableColumnMapping>,
    outputs: BTreeSet<String>,
    before: Values,
}

fn stale() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-lookup-restore-stale")
}

pub async fn preview_lookup_restore(
    database: &DatabaseContext,
    request: LookupRestoreRequest,
    actor: Uuid,
    role: Option<&str>,
) -> Result<LookupRestoreResponse, Status> {
    run(database, request, actor, role, None).await
}

pub async fn restore_lookups(
    database: &DatabaseContext,
    request: LookupRestoreRequest,
    actor: Uuid,
    role: Option<&str>,
    indexer: &mpsc::Sender<IndexCommand>,
) -> Result<LookupRestoreResponse, Status> {
    if request.preview_token.is_empty() {
        return Err(stale());
    }
    run(database, request, actor, role, Some(indexer)).await
}

async fn run(
    database: &DatabaseContext,
    mut request: LookupRestoreRequest,
    actor: Uuid,
    role: Option<&str>,
    indexer: Option<&mpsc::Sender<IndexCommand>>,
) -> Result<LookupRestoreResponse, Status> {
    if request.ids.is_empty() || request.ids.len() > MAX_ROOTS || request.ids.iter().any(|id| *id < 1) {
        return Err(crate::i18n::status(Code::InvalidArgument, "server-lookup-restore-selection"));
    }
    request.ids.sort_unstable();
    request.ids.dedup();
    let _plans = crate::catalog::shared::read_plan_cache::read(database).await;
    let mut tx = database.begin().await.map_err(internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .execute(&mut *tx).await.map_err(internal)?;
    require_data_scope(&mut *tx, &request.profile_name).await?;
    let root = resolve_visible_table(&mut *tx, &request.profile_name, &request.table_name).await?;
    let mut pending = vec![(root.table_definition_id, request.ids.clone())];
    let mut visited = BTreeSet::new();
    let mut batches = Vec::new();
    let mut response = LookupRestoreResponse::default();
    let mut digest = Sha256::new();
    digest.update(serde_json::to_vec(&(
        actor, &request.profile_name, root.schema_id, root.table_definition_id, &request.ids,
    )).map_err(internal)?);

    while let Some((table_id, ids)) = pending.pop() {
        if !visited.insert(table_id) {
            return Err(crate::table_definition::lifecycle_policy::invalid_owner());
        }
        crate::catalog::repo::tables::lock_for_share(&mut *tx, table_id).await.map_err(internal)?;
        let source = table_source::load(&mut *tx, table_id).await?;
        if source.schema_id != root.schema_id || !source.has_retirement_columns()
            || (source.storage.is_some() && !row_locks::supports_row_locks(&mut tx, &source).await?)
        {
            return Err(crate::i18n::status(Code::FailedPrecondition, "server-row-lock-unsupported"));
        }
        // Ownership grants no implicit permission to read or edit a child.
        if let Some(role) = role {
            for permission in [action::READ, action::UPDATE] {
                rbac::authorize_catalogue_on(&mut tx, role, table_id, permission).await?;
            }
        }
        let owner = if table_id == root.table_definition_id {
            row_locks::owner_link(&mut tx, table_id).await?
        } else {
            None
        };
        let owner_column = owner.as_ref().map(|(_, col)| format!("live.{}", quote(col)))
            .unwrap_or_else(|| "NULL::bigint".to_owned());
        let rows: Vec<(i64, i64, String, bool, Option<i64>, bool)> = sqlx::query_as(
            sqlx::AssertSqlSafe(format!(
                "SELECT live.id, live.row_revision, live.freeze_state, live.retired_at IS NOT NULL,
                        {owner_column}, EXISTS (
                            SELECT 1 FROM table_row_lookup_suspensions held
                            WHERE held.schema_id = $1 AND held.table_definition_id = $2 AND held.row_id = live.id
                        )
                 FROM {} live WHERE live.id = ANY($3) AND NOT live.deleted AND {}
                 ORDER BY live.id FOR UPDATE OF live",
                source.physical_relation(), source.scope_predicate(),
            )),
        )
        .bind(root.schema_id).bind(table_id).bind(&ids)
        .fetch_all(&mut *tx).await.map_err(internal)?;
        if rows.len() != ids.len() {
            return Err(stale());
        }
        let mut active = Vec::new();
        let mut suspended = Vec::new();
        let mut eligibility = BTreeMap::new();
        for (id, revision, state, retired, owner_id, held) in rows {
            let mut editable = !retired && FreezeState::parse(&state)? == FreezeState::Open;
            if editable && let Some((parent, _)) = &owner {
                let owner_id = owner_id.ok_or_else(crate::table_definition::lifecycle_policy::invalid_owner)?;
                if let std::collections::btree_map::Entry::Vacant(slot) = eligibility.entry(owner_id) {
                    slot.insert(row_locks::owners_editable(&mut tx, *parent, owner_id).await?);
                }
                editable = eligibility[&owner_id];
            }
            digest.update(serde_json::to_vec(&(table_id, id, revision, held, editable)).map_err(internal)?);
            if !editable {
                response.skipped_count += 1;
                continue;
            }
            active.push(id);
            if held {
                suspended.push(id);
            }
        }
        if !active.is_empty() && source.storage.is_none() {
            pending.extend(row_locks::lock_owned_children(&mut tx, root.schema_id, table_id, &active).await?);
        }
        if suspended.is_empty() {
            continue;
        }
        let outputs = row_locks::lookup_columns(&mut tx, table_id).await?.into_iter().collect();
        let columns = load_table_column_mappings(&mut *tx, table_id, &[]).await.map_err(internal)?;
        let mut batch = Batch { table_id, source, ids: suspended, columns, outputs, before: Values::new() };
        batch.before = batch.values(&mut tx).await?;
        batches.push(batch);
    }

    // Removing all holds inside one savepoint exercises the normal link
    // resolver. Restore the holds before snapshotting the pre-change data.
    let mut probe = tx.begin().await.map_err(internal)?;
    for batch in &batches {
        batch.reconnect(&mut probe).await?;
    }
    for batch in &batches {
        for &id in &batch.ids {
            super::write_pipeline::after_refresh(&mut probe, &batch.source, batch.table_id, id, Some(actor)).await?;
        }
    }
    for batch in &mut batches {
        let after = batch.values(&mut probe).await?;
        // A projected link can become non-null for the first time on
        // reconnect. Include its column in visibility, lock and history checks.
        for (id, fields) in &after {
            let before = batch.before.get_mut(id).ok_or_else(stale)?;
            for name in fields.keys() {
                before.entry(name.clone()).or_default();
            }
        }
        digest.update(serde_json::to_vec(&(&batch.before, &after)).map_err(internal)?);
        batch.preview(&after, &mut response)?;
    }
    probe.rollback().await.map_err(internal)?;
    for batch in &batches {
        batch.guard(&mut tx).await?;
    }
    digest.update(serde_json::to_vec(&response.rows).map_err(internal)?);
    let token = format!("{:x}", digest.finalize());
    let Some(indexer) = indexer else {
        tx.rollback().await.map_err(internal)?;
        if !response.rows.is_empty() {
            response.preview_token = token;
        }
        return Ok(response);
    };
    if response.rows.is_empty() || token != request.preview_token {
        return Err(stale());
    }

    preserve(&mut tx, &root, &batches, actor).await?;
    for batch in &batches {
        batch.reconnect(&mut tx).await?;
        record_restored(&mut tx, &batch.source, batch.table_id, &batch.ids, Some(actor)).await?;
    }
    tx.commit().await.map_err(crate::error::database)?;
    for batch in batches {
        for row_id in batch.ids {
            notify_indexer(indexer, IndexCommand::AddOrUpdate(IndexCommandData {
                profile_name: batch.source.schema.clone(),
                table_name: batch.source.relation.clone(),
                row_id,
            }));
        }
    }
    Ok(response)
}

/// Unlocking an issued invoice makes its draft live again. The changed values
/// are reviewed before the next Issue, so they need no confirmation here.
/// A child with a lock of its own keeps what it was locked with.
pub(crate) async fn reconnect_issued(
    tx: &mut Transaction<'_, Postgres>,
    source: &TableSource,
    table_id: i64,
    row_id: i64,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    if !crate::documents::has_issued_invoice(tx, source.schema_id, table_id, row_id).await?
        || super::row_lifecycle::row_state(tx, source, row_id).await?.freeze_state != FreezeState::Open
    {
        return Ok(());
    }
    let mut pending = vec![(table_id, vec![row_id])];
    let mut visited = BTreeSet::new();
    while let Some((table_id, ids)) = pending.pop() {
        if !visited.insert(table_id) {
            return Err(crate::table_definition::lifecycle_policy::invalid_owner());
        }
        let source = table_source::load(&mut **tx, table_id).await?;
        let held: Vec<i64> = sqlx::query_scalar(
            "DELETE FROM table_row_lookup_suspensions
             WHERE schema_id = $1 AND table_definition_id = $2 AND row_id = ANY($3) RETURNING row_id",
        )
        .bind(source.schema_id).bind(table_id).bind(&ids)
        .fetch_all(&mut **tx).await.map_err(internal)?;
        if !held.is_empty() {
            record_restored(tx, &source, table_id, &held, actor).await?;
        }
        if source.storage.is_none() {
            pending.extend(row_locks::open_owned_children(tx, source.schema_id, table_id, &ids).await?);
        }
    }
    Ok(())
}

/// The row revision trigger also protects editors open during restore.
async fn record_restored(
    tx: &mut Transaction<'_, Postgres>, source: &TableSource, table_id: i64, ids: &[i64], actor: Option<Uuid>,
) -> Result<(), Status> {
    let updated: Vec<(i64, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "UPDATE {} SET row_revision = row_revision
         WHERE id = ANY($1) AND NOT deleted AND {} RETURNING id, row_revision",
        source.physical_relation(), source.scope_predicate(),
    )))
    .bind(ids).fetch_all(&mut **tx).await.map_err(internal)?;
    if updated.len() != ids.len() {
        return Err(stale());
    }
    for (id, revision) in updated {
        super::write_pipeline::after_refresh(tx, source, table_id, id, actor).await?;
        record_row_audit_event(tx, RowAuditEventSpec {
            schema_id: source.schema_id,
            table_definition_id: Some(table_id),
            row_id: Some(id),
            event_kind: RowAuditEventKind::LookupsRestored,
            actor_id: actor,
            row_revision: Some(revision),
            version_number: None,
            reason: String::new(),
            details: serde_json::json!({}),
        }).await?;
        enqueue_search_index_job(
            tx, &source.schema, &source.relation, id, SearchIndexOperation::Upsert,
        ).await.map_err(internal)?;
    }
    Ok(())
}

impl Batch {
    async fn values(&self, tx: &mut Transaction<'_, Postgres>) -> Result<Values, Status> {
        let labels = row_locks::lookup_labels(tx, self.table_id, &self.ids).await?;
        let outputs = self.columns.iter().filter(|col| self.outputs.contains(&col.physical_name));
        let currencies = CurrencySources::load(tx, self.table_id, &self.columns).await?;
        let mut select = vec!["live.id".to_owned()];
        for col in outputs.clone() {
            let name = quote(&col.physical_name);
            let cast = read_cast(&col.field_type);
            select.push(format!("live.{name}{cast} AS {name}"));
        }
        select.extend(currency_select_items(outputs.clone(), "live.", &currencies)?);
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {} FROM {} live WHERE live.id = ANY($1) ORDER BY live.id",
            select.join(", "), self.source.read_sql(),
        )))
        .bind(&self.ids).fetch_all(&mut **tx).await.map_err(internal)?;
        let mut values = Values::new();
        for row in rows {
            let id: i64 = row.try_get("id").map_err(internal)?;
            let mut fields = BTreeMap::new();
            for col in outputs.clone() {
                let name = &col.physical_name;
                let currency = currency_on_row(
                    &row, &col.field_type, col.currency.as_deref(), &col.row_currency,
                )?;
                let cell = Cell::read(&row, name, &col.field_type, currency.as_deref())?;
                fields.insert(name.clone(), ProjectedValue { cell: Some(cell.to_proto()), label: None });
            }
            if let Some(links) = labels.get(&id) {
                for (column, parts) in links {
                    fields.entry(column.clone()).or_default().label = Some(parts.join(" · "));
                }
            }
            values.insert(id, fields);
        }
        if values.len() != self.ids.len() {
            return Err(stale());
        }
        Ok(values)
    }

    async fn guard(&self, tx: &mut Transaction<'_, Postgres>) -> Result<(), Status> {
        let visible = crate::capabilities::for_table_on(tx, self.table_id).await?
            .column_visibility(&self.source.relation, &self.columns)?;
        for (&id, fields) in &self.before {
            let changed = fields.keys().cloned().collect::<Vec<_>>();
            if self.columns.iter().any(|c| {
                fields.contains_key(&c.physical_name) && !visible.is_visible(&c.display_name)
            }) {
                return Err(crate::i18n::status(Code::PermissionDenied, "server-lookup-restore-hidden"));
            }
            row_locks::guard_row_mutation(
                tx, self.source.schema_id, self.table_id, id, &changed, RowMutationKind::RestoreLookups,
            ).await?;
        }
        Ok(())
    }

    async fn reconnect(&self, tx: &mut Transaction<'_, Postgres>) -> Result<(), Status> {
        let removed = sqlx::query(
            "DELETE FROM table_row_lookup_suspensions
             WHERE schema_id = $1 AND table_definition_id = $2 AND row_id = ANY($3)",
        )
        .bind(self.source.schema_id).bind(self.table_id).bind(&self.ids)
        .execute(&mut **tx).await.map_err(internal)?;
        if removed.rows_affected() != self.ids.len() as u64 {
            return Err(stale());
        }
        Ok(())
    }

    fn preview(&self, after: &Values, response: &mut LookupRestoreResponse) -> Result<(), Status> {
        for &id in &self.ids {
            let held = self.before.get(&id).ok_or_else(stale)?;
            let live = after.get(&id).ok_or_else(stale)?;
            let mut changes = Vec::new();
            for col in &self.columns {
                let before = held.get(&col.physical_name);
                let after = live.get(&col.physical_name);
                if before != after {
                    changes.push(LookupRestoreChange {
                        column: col.display_name.clone(),
                        field_type: super::row_history::public_type(&col.field_type).into(),
                        before: before.and_then(|v| v.cell.clone()),
                        after: after.and_then(|v| v.cell.clone()),
                        before_label: before.and_then(|v| v.label.clone()),
                        after_label: after.and_then(|v| v.label.clone()),
                    });
                }
            }
            response.rows.push(LookupRestoreRow {
                table_name: self.source.relation.clone(), id, changes,
            });
        }
        Ok(())
    }
}

/// A selected parent and several selected descendants may all affect the
/// same saved version. Visit each row once, deepest first, before reconnecting.
async fn preserve(
    tx: &mut Transaction<'_, Postgres>,
    root: &crate::catalog::shared::table_resolution::ResolvedTable,
    batches: &[Batch],
    actor: Uuid,
) -> Result<(), Status> {
    let mut seen = BTreeSet::new();
    let mut levels = Vec::new();
    let mut columns = BTreeMap::new();
    for batch in batches {
        // Module tables cannot participate in ownership. Use their normal
        // edit policy, including the impact check for current-only storage.
        if batch.source.storage.is_some() {
            for (&id, fields) in &batch.before {
                super::put_table_data::before_module_restore(
                    tx, root, &batch.source, id, fields.keys().cloned().collect(), actor,
                ).await?;
            }
            continue;
        }
        let ids = batch.ids.iter().copied().collect();
        let chain = row_locks::guard_owner_chain(tx, batch.table_id, ids).await?;
        for (depth, mut level) in chain.levels.into_iter().rev().enumerate() {
            level.rows.retain(|row| seen.insert((level.table_id, row.id)));
            if !level.rows.is_empty() {
                levels.push((Reverse(depth), level));
            }
        }
        for (&id, fields) in &batch.before {
            columns.insert((batch.table_id, id), fields.keys().cloned().collect());
        }
    }
    levels.sort_by_key(|(depth, level)| (*depth, level.table_id));
    let chain = OwnerChain { levels: levels.into_iter().map(|(_, level)| level).collect() };
    owned_history::before_changes(tx, &chain, actor, &columns).await?;
    Ok(())
}
