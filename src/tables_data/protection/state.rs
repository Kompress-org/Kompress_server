use super::*;
use crate::tables_data::{
    audit_events::{RowAuditEventKind, RowAuditEventSpec, record_row_audit_event},
    record_status,
};
use common::proto::kompress::tables_data::{
    GetTableDataRequest, RecordStatus, RecordUnlock, RelockRecordRequest, RelockRecordResponse,
    UnlockRecordRequest,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::time::Duration;

#[derive(sqlx::FromRow)]
pub(super) struct Unlock {
    pub id: i64,
    table_definition_id: i64,
    row_id: i64,
    pub unlocked_by: Uuid,
    username: String,
    locks_at: jiff_sqlx::Timestamp,
}

impl Unlock {
    pub(super) fn root(&self) -> Key {
        (self.table_definition_id, self.row_id)
    }

    /// The desktop shows `until` in local time.
    pub(super) fn busy(&self) -> Status {
        crate::i18n::status_args(Code::FailedPrecondition, "server-protection-busy", &[
            ("name", self.username.clone()), ("until", self.locks_at.to_jiff().to_string()),
        ])
    }
}

async fn active(db: &mut PgConnection) -> Result<Vec<Unlock>, Status> {
    sqlx::query_as(
        "SELECT r.id, r.table_definition_id, r.row_id, r.unlocked_by, u.username, r.locks_at
         FROM record_unlocks r JOIN users u ON u.id = r.unlocked_by ORDER BY r.id",
    )
    .fetch_all(db)
    .await
    .map_err(internal)
}

/// The records people have unlocked. An import looks once for all its rows.
#[derive(Default)]
pub(in crate::tables_data) struct Unlocks(Option<Vec<Unlock>>);

impl Unlocks {
    pub(super) async fn load(&mut self, db: &mut PgConnection) -> Result<&[Unlock], Status> {
        if self.0.is_none() {
            self.0 = Some(active(db).await?);
        }
        Ok(self.0.as_deref().unwrap_or_default())
    }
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

/// A line and its order, or two lines of one order.
pub(super) async fn same_record(db: &mut PgConnection, a: Key, b: Key) -> Result<bool, Status> {
    Ok(ancestors(db, a).await?.last() == ancestors(db, b).await?.last())
}

pub(super) async fn status(
    db: &mut PgConnection,
    role: &str,
    actor: Uuid,
    chain: &[Key],
) -> Result<Option<RecordUnlock>, Status> {
    let Some(open) = active(db).await?.into_iter().find(|r| chain.contains(&r.root())) else {
        return Ok(None);
    };
    let (table, id) = open.root();
    let record = if readable(db, role, table).await? {
        Some(record(&table_source::load(&mut *db, table).await?, id))
    } else {
        None
    };
    Ok(Some(RecordUnlock {
        id: open.id,
        record,
        by_you: actor == open.unlocked_by,
        unlocked_by: open.username,
        locks_at: Some(record_timestamp(open.locks_at.to_jiff())),
    }))
}

impl Review {
    /// The topmost owner a person can unlock. Only a lock on the record itself, or on
    /// what owns it, can still close it afterwards.
    fn root(&self) -> Option<Key> {
        let closed = self.reasons.iter().any(|r| {
            r.lock.lock_level != RowLockLevel::Columns && r.owner.policy().1 != Outcome::Unlock
        });
        self.highest.filter(|_| {
            !closed && self.reasons.iter().any(|r| r.owner.policy().1 == Outcome::Unlock)
        })
    }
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

pub(crate) async fn join_unlocks(db: &mut PgConnection, locks: &mut [RowLockRecord]) -> Result<(), Status> {
    let open = active(db).await?;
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

/// Other windows read the state of a lock again, although no value changed.
async fn announce(db: &mut PgConnection, table: i64, rows: &[i64]) -> Result<(), Status> {
    sqlx::query("SELECT public.notify_record_change($1, id) FROM unnest($2::bigint[]) id")
        .bind(table)
        .bind(rows)
        .execute(db)
        .await
        .map_err(internal)?;
    Ok(())
}

pub(super) struct Tree {
    root: Key,
    schema: i64,
    /// Every row of the record.
    rows: BTreeSet<Key>,
    /// The rows that open. A line with a lock that stays keeps all its locks, and its lines too.
    open: BTreeMap<i64, Vec<i64>>,
    locks: Vec<(RowLockRecord, Owner)>,
    /// What the same person opened further down before the whole record was locked.
    opened: Vec<i64>,
}

/// The code covers every lock of the record, also one on a line nobody looked at.
async fn walk(
    tx: &mut Transaction<'_, Postgres>,
    root: Key,
    lock_rows: bool,
    fingerprint: &mut Vec<u8>,
) -> Result<Tree, Status> {
    let schema = table_source::load(&mut **tx, root.0).await?.schema_id;
    let sales = sales_installed(tx).await?;
    let mut tree = Tree { root, schema, rows: BTreeSet::new(), open: BTreeMap::new(), locks: Vec::new(), opened: Vec::new() };
    let mut pending = vec![(root.0, vec![root.1], true)];
    while let Some((table, mut rows, opens)) = pending.pop() {
        rows.retain(|&id| tree.rows.insert((table, id)));
        if rows.is_empty() {
            continue;
        }
        let mut closed = BTreeSet::new();
        for lock in row_locks::locks_for_rows(tx, schema, table, &rows).await? {
            let owner = Owner::parse(tx, &lock).await?;
            let (cause, outcome) = owner.policy();
            serde_json::to_writer(&mut *fingerprint, &(
                table, lock.row_id, lock.id, lock.locked_at.to_string(), &lock.locked_columns,
                cause as i32, outcome as i32, owner.source(),
            )).map_err(internal)?;
            if outcome == Outcome::Unlock {
                tree.locks.push((lock, owner));
            } else if lock.lock_level != RowLockLevel::Columns {
                closed.insert(lock.row_id);
            }
        }
        let (open, shut): (Vec<i64>, Vec<i64>) = rows.into_iter().partition(|id| opens && !closed.contains(id));
        for (rows, opens) in [(shut, false), (open, true)] {
            if rows.is_empty() {
                continue;
            }
            let clause = if lock_rows { " FOR UPDATE" } else { "" };
            let mut children =
                row_locks::lookup::children(tx, schema, table, &rows, false, clause).await?;
            if sales {
                children.extend(crate::modules::sales::lines(tx, schema, table, &rows).await?);
            }
            pending.extend(children.into_iter().map(|(table, rows)| (table, rows, opens)));
            if opens {
                tree.open.entry(table).or_default().extend(rows);
            }
        }
    }
    let Tree { rows, open, locks, .. } = &mut tree;
    locks.retain(|(lock, owner)| {
        open.get(&lock.table_definition_id).is_some_and(|ids| ids.contains(&lock.row_id))
            // A row filled from its own order is a relation inside the record.
            && !owner.source().is_some_and(|key| rows.contains(&key))
    });
    Ok(tree)
}

pub(super) async fn prepare(
    tx: &mut Transaction<'_, Postgres>,
    review: &mut Review,
    lock_rows: bool,
    actor: Uuid,
) -> Result<Option<Tree>, Status> {
    let Some(root) = review.root() else { return Ok(None) };
    let mut tree = walk(tx, root, lock_rows, &mut review.fingerprint).await?;
    // Two unlocks never overlap. Somebody can have opened just one line before the order was locked.
    let mut overlaps = active(tx).await?;
    overlaps.retain(|u| tree.rows.contains(&u.root()) || review.rows.contains(&u.root()));
    if let Some(other) = overlaps.iter().find(|u| u.unlocked_by != actor) {
        return Err(other.busy());
    }
    // What still protects a record the person has unlocked stays, and no code opens it.
    if overlaps.iter().any(|u| u.root() == root || !tree.rows.contains(&u.root())) {
        return Ok(None);
    }
    tree.opened = overlaps.iter().map(|u| u.id).collect();
    Ok(Some(tree).filter(|tree| !tree.locks.is_empty()))
}

async fn open_tree(tx: &mut Transaction<'_, Postgres>, tree: Tree, actor: Uuid) -> Result<(), Status> {
    let Tree { root, schema, open, locks, .. } = tree;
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
    attach(tx, id, &locks.iter().map(|(lock, _)| lock.id).collect::<Vec<_>>()).await?;
    for (&table, rows) in &open {
        let source = table_source::load(&mut **tx, table).await?;
        row_locks::sync_freeze_states(tx, &source, schema, table, rows).await?;
        let_go(tx, &source, table, rows, &open).await?;
        announce(tx, table, rows).await?;
    }
    let mut reasons = Vec::new();
    for (_, owner) in locks {
        let mut reason = json!({"cause": owner.policy().0.as_str_name()});
        if let Some((id, row)) = owner.source() {
            let source = table_source::load(&mut **tx, id).await?;
            reason["source"] = json!({"table_definition_id":id,"profile_name":source.schema,"table_name":source.relation,"id":row});
        }
        reasons.push(reason);
    }
    event(tx, root, RowAuditEventKind::RecordUnlocked, Some(actor), json!({"reasons":reasons})).await
}

/// The person who unlocked the record can lock it again, and so can everybody who may change it.
async fn end(tx: &mut Transaction<'_, Postgres>, open: &Unlock, role: &str, actor: Uuid) -> Result<(), Status> {
    if open.unlocked_by != actor {
        rbac::authorize_catalogue_on(tx, role, open.table_definition_id, action::UPDATE).await?;
    }
    close(tx, open.id, Some(actor)).await
}

/// Locking by hand ends the unlock that covers the record. The new lock would only join it.
pub(in crate::tables_data) async fn end_covering(
    tx: &mut Transaction<'_, Postgres>,
    key: Key,
    actor: Uuid,
) -> Result<(), Status> {
    let open = active(tx).await?;
    if open.is_empty() {
        return Ok(());
    }
    let chain = ancestors(tx, key).await?;
    let Some(open) = open.iter().find(|u| chain.contains(&u.root())) else {
        return Ok(());
    };
    let role: String = sqlx::query_scalar("SELECT role FROM users WHERE id = $1")
        .bind(actor)
        .fetch_one(&mut **tx)
        .await
        .map_err(internal)?;
    end(tx, open, &role, actor).await
}

async fn close(tx: &mut Transaction<'_, Postgres>, id: i64, actor: Option<Uuid>) -> Result<(), Status> {
    // Waits for a save which has already started.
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
        row_locks::sync_freeze_states(tx, &source, schema, target, &rows).await?;
        let locks = row_locks::locks_for_rows(tx, schema, target, &rows).await?;
        row_locks::hold_locks(tx, &source, &locks).await?;
        announce(tx, target, &rows).await?;
    }
    announce(tx, table, &[row]).await?;
    event(tx, (table, row), RowAuditEventKind::RecordRelocked, actor, json!({})).await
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
        let mut review = Review::load(&mut tx, &role, (table, record.id), true).await?;
        let tree = prepare(&mut tx, &mut review, true, actor).await?.ok_or_else(stale)?;
        review.verify(actor, &record.profile_name, &confirmation)?;
        if input.expected_revision != review.revision {
            return Err(stale());
        }
        // The new unlock takes over what they had opened of it.
        for &id in &tree.opened {
            close(&mut tx, id, Some(actor)).await?;
        }
        open_tree(&mut tx, tree, actor).await?;
        tx.commit().await.map_err(internal)
    })
    .await?;
    let status = GetTableDataRequest {
        profile_name: record.profile_name,
        table_name: record.table_name,
        id: record.id,
    };
    write_transaction::retry(|| record_status::get_record_status(db, &role, actor, status.clone())).await
}

/// An unlock that is over already, also because its record is gone, needs nothing more.
pub(in crate::tables_data) async fn relock(
    db: &DatabaseContext,
    request: Request<RelockRecordRequest>,
) -> Result<RelockRecordResponse, Status> {
    let actor = rbac::claims(&request)?.sub;
    let role = rbac::role_of(db, &request).await?;
    let id = request.into_inner().unlock_id;
    let _plans = read_plan_cache::read_before_save(db).await;
    write_transaction::retry(|| async {
        let mut tx = write_transaction::begin(db).await?;
        let open = active(&mut tx).await?.into_iter().find(|u| u.id == id);
        let Some(open) = open else { return Ok(()) };
        end(&mut tx, &open, &role, actor).await?;
        tx.commit().await.map_err(internal)
    })
    .await?;
    Ok(RelockRecordResponse {})
}

const RETRY: Duration = Duration::from_secs(60);

/// Locks what is due and says when to look again. An unlock lasts 30 minutes, so none that
/// starts after this look can be due before that.
pub(crate) async fn expire(db: &DatabaseContext) -> Result<Duration, Status> {
    let ids: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM record_unlocks WHERE locks_at <= CURRENT_TIMESTAMP ORDER BY id",
    )
    .fetch_all(db.pool())
    .await
    .map_err(internal)?;
    let mut failed = false;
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
            failed = true;
        }
    }
    if failed {
        return Ok(RETRY);
    }
    let (next, now): (jiff_sqlx::Timestamp, jiff_sqlx::Timestamp) = sqlx::query_as(
        "SELECT COALESCE(min(locks_at), CURRENT_TIMESTAMP + INTERVAL '30 minutes'), CURRENT_TIMESTAMP FROM record_unlocks",
    )
    .fetch_one(db.pool())
    .await
    .map_err(internal)?;
    Ok(next.to_jiff().duration_since(now.to_jiff()).try_into().unwrap_or_default())
}

async fn lock_due(db: &DatabaseContext) -> Duration {
    expire(db).await.unwrap_or_else(|error| {
        tracing::error!(%error, "Could not load expired records");
        RETRY
    })
}

pub(crate) async fn start_expiry(db: DatabaseContext) -> tokio::task::JoinHandle<()> {
    let mut wait = lock_due(&db).await;
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(wait).await;
            wait = lock_due(&db).await;
        }
    })
}
