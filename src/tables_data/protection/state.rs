use super::*;
use crate::{
    catalog::shared::read_plan_cache,
    tables_data::{
        audit_events::{RowAuditEventKind, RowAuditEventSpec, record_row_audit_event},
        record_status, write_transaction,
    },
};
use common::proto::kompress::tables_data::{
    GetTableDataRequest, RecordStatus, RecordUnlock, UnlockRecordRequest,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use tonic::Request;

#[derive(sqlx::FromRow)]
pub(super) struct Unlock {
    pub id: i64,
    table_definition_id: i64,
    row_id: i64,
    pub unlocked_by: Uuid,
    pub username: String,
    pub locks_at: jiff_sqlx::Timestamp,
}

impl Unlock {
    pub(super) fn root(&self) -> Key {
        (self.table_definition_id, self.row_id)
    }
}

pub(super) async fn active(db: &mut PgConnection, schema: i64) -> Result<Vec<Unlock>, Status> {
    sqlx::query_as(
        "SELECT r.id, r.table_definition_id, r.row_id, r.unlocked_by, u.username, r.locks_at
         FROM record_unlocks r JOIN users u ON u.id = r.unlocked_by WHERE r.schema_id = $1",
    )
    .bind(schema)
    .fetch_all(db)
    .await
    .map_err(internal)
}

pub(super) async fn ancestors(db: &mut PgConnection, mut key: Key) -> Result<Vec<Key>, Status> {
    let mut keys = Vec::new();
    loop {
        let (table, id) = key;
        if keys.iter().any(|&(t, _)| t == table) {
            return Err(crate::table_definition::lifecycle_policy::invalid_owner());
        }
        keys.push(key);
        let Some((owner, column)) = parent(db, table).await? else {
            break;
        };
        let source = table_source::load(&mut *db, table).await?;
        let next: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT {} FROM {} WHERE id = $1 AND {}",
            quote(&column),
            source.physical_relation(),
            source.scope_predicate()
        )))
        .bind(id)
        .fetch_optional(&mut *db)
        .await
        .map_err(internal)?
        .flatten();
        let Some(next) = next else { break };
        key = (owner, next);
    }
    Ok(keys)
}

pub(super) async fn status(
    db: &mut PgConnection,
    role: &str,
    actor: Uuid,
    chain: &[Key],
) -> Result<Option<RecordUnlock>, Status> {
    let source = table_source::load(&mut *db, chain[0].0).await?;
    let Some(open) = active(db, source.schema_id)
        .await?
        .into_iter()
        .find(|r| chain.contains(&r.root()))
    else {
        return Ok(None);
    };
    let (table, id) = open.root();
    let record = if readable(db, role, table).await? {
        Some(record(&table_source::load(&mut *db, table).await?, id))
    } else {
        None
    };
    Ok(Some(RecordUnlock {
        record,
        by_you: actor == open.unlocked_by,
        unlocked_by: open.username,
        locks_at: Some(record_timestamp(open.locks_at.to_jiff())),
    }))
}

impl Review {
    pub(super) fn root(&self) -> Option<Key> {
        if self.reasons.iter().any(|r| {
            r.lock.lock_level != RowLockLevel::Columns && r.owner.policy().1 != Outcome::Unlock
        }) {
            return None;
        }
        self.rows.iter().rev().copied().find(|&(table, row)| {
            self.reasons.iter().any(|r| {
                (r.lock.table_definition_id, r.lock.row_id) == (table, row)
                    && r.owner.policy().1 == Outcome::Unlock
            })
        })
    }
}

async fn tree(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    root: Key,
) -> Result<BTreeSet<Key>, Status> {
    let sales: bool = sqlx::query_scalar("SELECT to_regclass('sales_line_rules') IS NOT NULL")
        .fetch_one(&mut **tx)
        .await
        .map_err(internal)?;
    let mut seen = BTreeSet::new();
    let mut pending = vec![(root.0, vec![root.1])];
    while let Some((table, mut rows)) = pending.pop() {
        rows.retain(|&id| seen.insert((table, id)));
        if rows.is_empty() {
            continue;
        }
        pending.extend(row_locks::lock_owned_children(tx, schema, table, &rows).await?);
        if sales {
            pending.extend(crate::modules::sales::lines(tx, schema, table, &rows).await?);
        }
    }
    Ok(seen)
}

async fn attach(db: &mut PgConnection, id: i64, locks: &[i64]) -> Result<(), Status> {
    if locks.is_empty() {
        return Ok(());
    }
    let changed = sqlx::query(
        "UPDATE table_row_locks SET unlock_id = $1 WHERE id = ANY($2) AND unlock_id IS NULL",
    )
    .bind(id)
    .bind(locks)
    .execute(db)
    .await
    .map_err(internal)?;
    if changed.rows_affected() != locks.len() as u64 {
        return Err(stale());
    }
    Ok(())
}

pub(crate) async fn join_unlocks(
    db: &mut PgConnection,
    schema: i64,
    locks: &mut [RowLockRecord],
) -> Result<(), Status> {
    let open = active(db, schema).await?;
    if open.is_empty() {
        return Ok(());
    }
    let mut groups = BTreeMap::<i64, Vec<i64>>::new();
    for lock in locks {
        let owner = Owner::parse(db, lock).await?;
        if owner.policy().1 != Outcome::Unlock {
            continue;
        }
        let chain = ancestors(db, (lock.table_definition_id, lock.row_id)).await?;
        let Some(unlock) = open.iter().find(|u| chain.contains(&u.root())) else {
            continue;
        };
        if let Some(source) = owner.source()
            && ancestors(db, source).await?.contains(&unlock.root())
        {
            continue;
        }
        lock.unlock_id = Some(unlock.id);
        groups.entry(unlock.id).or_default().push(lock.id);
    }
    for (id, locks) in groups {
        attach(db, id, &locks).await?;
    }
    Ok(())
}

async fn event(
    db: &mut PgConnection,
    root: Key,
    kind: RowAuditEventKind,
    actor: Option<Uuid>,
    details: Value,
) -> Result<(), Status> {
    let (table, row) = root;
    let source = table_source::load(&mut *db, table).await?;
    let revision = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT row_revision FROM {} WHERE id = $1 AND {}",
        source.physical_relation(),
        source.scope_predicate()
    )))
    .bind(row)
    .fetch_one(&mut *db)
    .await
    .map_err(internal)?;
    record_row_audit_event(
        db,
        RowAuditEventSpec {
            schema_id: source.schema_id,
            table_definition_id: Some(table),
            row_id: Some(row),
            actor_id: actor,
            event_kind: kind,
            row_revision: Some(revision),
            version_number: None,
            reason: String::new(),
            details,
        },
    )
    .await?;
    Ok(())
}

async fn open_tree(
    tx: &mut Transaction<'_, Postgres>,
    review: &Review,
    actor: Uuid,
) -> Result<(), Status> {
    let root = review.root().ok_or_else(refused)?;
    let schema = table_source::load(&mut **tx, root.0).await?.schema_id;
    let keys = tree(tx, schema, root).await?;
    if active(tx, schema)
        .await?
        .iter()
        .any(|u| keys.contains(&u.root()) || review.rows.contains(&u.root()))
    {
        return Err(stale());
    }
    let mut groups = BTreeMap::<i64, Vec<i64>>::new();
    for &(table, row) in &keys {
        groups.entry(table).or_default().push(row);
    }
    let mut reasons = Vec::new();
    let mut ids = Vec::new();
    for (&table, rows) in &groups {
        for lock in row_locks::locks_for_rows(tx, schema, table, rows).await? {
            let owner = Owner::parse(tx, &lock).await?;
            let (cause, outcome) = owner.policy();
            if outcome != Outcome::Unlock {
                if lock.lock_level != RowLockLevel::Columns {
                    return Err(refused());
                }
                continue;
            }
            if owner.source().is_some_and(|key| keys.contains(&key)) {
                continue;
            }
            ids.push(lock.id);
            let mut reason = json!({"cause":cause.as_str_name()});
            if let Some((id, row)) = owner.source() {
                let source = table_source::load(&mut **tx, id).await?;
                reason["source"] = json!({"table_definition_id":id,"profile_name":source.schema,"table_name":source.relation,"id":row});
            }
            reasons.push(reason);
        }
    }
    if ids.is_empty() {
        return Err(refused());
    }
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO record_unlocks (schema_id, table_definition_id, row_id, unlocked_by)
         VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING RETURNING id",
    )
    .bind(schema)
    .bind(root.0)
    .bind(root.1)
    .bind(actor)
    .fetch_optional(&mut **tx)
    .await
    .map_err(internal)?
    .ok_or_else(stale)?;
    attach(tx, id, &ids).await?;
    for (table, rows) in groups {
        let source = table_source::load(&mut **tx, table).await?;
        row_locks::mirror_locks(tx, &source, schema, table, &rows).await?;
    }
    event(
        tx,
        root,
        RowAuditEventKind::RecordUnlocked,
        Some(actor),
        json!({"reasons":reasons}),
    )
    .await
}

async fn close(
    tx: &mut Transaction<'_, Postgres>,
    id: i64,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    let row: Option<(i64, i64, i64)> = sqlx::query_as(
        "SELECT schema_id, table_definition_id, row_id FROM record_unlocks WHERE id = $1 FOR UPDATE",
    ).bind(id).fetch_optional(&mut **tx).await.map_err(internal)?;
    let Some((schema, table, row)) = row else {
        return Ok(());
    };
    let affected: Vec<(i64, Vec<i64>)> = sqlx::query_as(
        "SELECT table_definition_id, array_agg(DISTINCT row_id ORDER BY row_id)
         FROM table_row_locks WHERE unlock_id = $1 GROUP BY table_definition_id ORDER BY table_definition_id",
    ).bind(id).fetch_all(&mut **tx).await.map_err(internal)?;
    sqlx::query("DELETE FROM record_unlocks WHERE id = $1")
        .bind(id)
        .execute(&mut **tx)
        .await
        .map_err(internal)?;
    for (target, rows) in affected {
        let source = table_source::load(&mut **tx, target).await?;
        row_locks::mirror_locks(tx, &source, schema, target, &rows).await?;
        restore_holds(tx, schema, target, &rows).await?;
    }
    event(
        tx,
        (table, row),
        RowAuditEventKind::RecordRelocked,
        actor,
        json!({}),
    )
    .await
}

async fn restore_holds(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    table: i64,
    rows: &[i64],
) -> Result<(), Status> {
    use row_locks::LookupHold;
    for lock in row_locks::locks_for_rows(tx, schema, table, rows).await? {
        if lock.unlock_id.is_some() {
            continue;
        }
        if lock.owner_module == crate::modules::sales::ID {
            let installed: bool = sqlx::query_scalar("SELECT to_regclass('sales_line_rules') IS NOT NULL")
                .fetch_one(&mut **tx).await.map_err(internal)?;
            if !installed { continue; }
            let hold = LookupHold::Sales {
                table,
                document: lock.row_id,
            };
            row_locks::hold_lookups(tx, schema, table, &[lock.row_id], hold).await?;
            for (child, ids) in
                crate::modules::sales::lines(tx, schema, table, &[lock.row_id]).await?
            {
                row_locks::hold_lookups(tx, schema, child, &ids, hold).await?;
            }
        } else if lock.lock_level != RowLockLevel::Columns {
            row_locks::hold_lookups(tx, schema, table, &[lock.row_id], LookupHold::Manual).await?;
        }
    }
    Ok(())
}

async fn response(
    db: &DatabaseContext,
    role: &str,
    actor: Uuid,
    record: ProtectedRecord,
) -> Result<RecordStatus, Status> {
    record_status::get_record_status(
        db,
        role,
        actor,
        GetTableDataRequest {
            profile_name: record.profile_name,
            table_name: record.table_name,
            id: record.id,
        },
    )
    .await
}

pub(in crate::tables_data) async fn unlock(
    db: &DatabaseContext,
    request: Request<UnlockRecordRequest>,
) -> Result<RecordStatus, Status> {
    let actor = rbac::claims(&request)?.sub;
    let role = rbac::role_of(db, &request).await?;
    let input = request.into_inner();
    let record = input.record.ok_or_else(refused)?;
    let confirmation = input.confirmation.ok_or_else(stale)?;
    let _plans = read_plan_cache::read_before_save(db).await;
    write_transaction::retry(|| async {
        let mut tx = write_transaction::begin(db).await?;
        require_data_scope(&mut *tx, &record.profile_name).await?;
        let table = resolve_visible_table(&mut *tx, &record.profile_name, &record.table_name)
            .await?
            .table_definition_id;
        for action in [action::READ, action::UPDATE] {
            rbac::authorize_catalogue_on(&mut tx, &role, table, action).await?;
        }
        let review = Review::load(&mut tx, &role, (table, record.id), true).await?;
        review.verify(actor, &record.profile_name, &confirmation)?;
        if input.expected_revision != review.revision {
            return Err(stale());
        }
        open_tree(&mut tx, &review, actor).await?;
        tx.commit().await.map_err(internal)
    })
    .await?;
    response(db, &role, actor, record).await
}

pub(in crate::tables_data) async fn relock(
    db: &DatabaseContext,
    request: Request<ProtectedRecord>,
) -> Result<RecordStatus, Status> {
    let actor = rbac::claims(&request)?.sub;
    let role = rbac::role_of(db, &request).await?;
    let record = request.into_inner();
    let _plans = read_plan_cache::read_before_save(db).await;
    let disclose = write_transaction::retry(|| async {
        let mut tx = write_transaction::begin(db).await?;
        require_data_scope(&mut *tx, &record.profile_name).await?;
        let selected =
            resolve_visible_table(&mut *tx, &record.profile_name, &record.table_name).await?;
        let chain = ancestors(&mut tx, (selected.table_definition_id, record.id)).await?;
        let open = active(&mut tx, selected.schema_id)
            .await?
            .into_iter()
            .find(|u| chain.contains(&u.root()));
        if let Some(open) = open {
            if open.unlocked_by != actor {
                rbac::authorize_catalogue_on(&mut tx, &role, open.root().0, action::UPDATE).await?;
            }
            close(&mut tx, open.id, Some(actor)).await?;
        }
        let disclose = readable(&mut tx, &role, selected.table_definition_id).await?;
        tx.commit().await.map_err(internal)?;
        Ok(disclose)
    })
    .await?;
    if !disclose {
        return Ok(RecordStatus::default());
    }
    response(db, &role, actor, record).await
}

pub(crate) async fn expire(db: &DatabaseContext) -> Result<(), Status> {
    let ids: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM record_unlocks WHERE locks_at <= CURRENT_TIMESTAMP ORDER BY id",
    )
    .fetch_all(db.pool())
    .await
    .map_err(internal)?;
    for id in ids {
        let _plans = read_plan_cache::read_before_save(db).await;
        let result = write_transaction::retry(|| async {
            let mut tx = write_transaction::begin(db).await?;
            close(&mut tx, id, None).await?;
            tx.commit().await.map_err(internal)
        })
        .await;
        if let Err(error) = result {
            tracing::error!(%error, id, "Could not relock expired record");
        }
    }
    Ok(())
}

pub(crate) async fn start_expiry(db: DatabaseContext) -> tokio::task::JoinHandle<()> {
    if let Err(error) = expire(&db).await {
        tracing::error!(%error, "Could not load expired records");
    }
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            if let Err(error) = expire(&db).await {
                tracing::error!(%error, "Could not load expired records");
            }
        }
    })
}

pub(in crate::tables_data) async fn reconnectable(
    db: &mut PgConnection,
    schema: i64,
    table: i64,
    ids: &[i64],
) -> Result<Vec<i64>, Status> {
    let open = active(db, schema).await?;
    if open.is_empty() { return Ok(ids.to_vec()); }
    let mut result = Vec::new();
    for &id in ids {
        let path = ancestors(db, (table, id)).await?;
        if !open.iter().any(|u| path.contains(&u.root())) {
            result.push(id);
        }
    }
    Ok(result)
}

pub(in crate::tables_data) async fn temporarily_open(
    db: &mut PgConnection,
    schema: i64,
    table: i64,
    id: i64,
) -> Result<bool, Status> {
    Ok(reconnectable(db, schema, table, &[id]).await?.is_empty())
}
