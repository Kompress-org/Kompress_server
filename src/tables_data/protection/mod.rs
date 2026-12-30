mod audit;
mod change;
mod copy;
mod owner;
pub(super) use audit::disclose;
pub(crate) use change::run;
pub(crate) use copy::InvoiceDraft;
pub(super) use copy::copy;
use owner::Owner;
pub(crate) use owner::{Owner as LockOwner, issue_level};

use super::row_locks::{self, RowLockLevel, RowLockRecord};
use crate::auth::rbac::{self, action};
use crate::catalog::shared::{
    column_mapping::load_table_column_mappings_by_table,
    row_data::ColumnNames,
    table_resolution::{require_data_scope, resolve_visible_table},
    table_source::{self, TableSource, quote},
};
use crate::db::DatabaseContext;
use crate::error::internal;
use common::proto::kompress::tables_data::{
    ProtectedRecord, ProtectionCause as Cause, ProtectionConfirmation,
    ProtectionOutcome as Outcome, ProtectionReason, RecordProtection, RecordProtectionRequest,
    record_timestamp,
};
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, Postgres, Transaction};
use std::collections::BTreeSet;
use tonic::{Code, Status};
use uuid::Uuid;

type Key = (i64, i64);

fn stale() -> Status {
    let mut status = crate::i18n::status(Code::Aborted, "server-protection-stale");
    status.metadata_mut().insert(
        common::grpc_error::ERROR_REASON_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(common::grpc_error::PROTECTION_STALE_REASON),
    );
    status
}

fn refused() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-protection-refused")
}

fn record(source: &TableSource, id: i64) -> ProtectedRecord {
    ProtectedRecord {
        profile_name: source.schema.clone(),
        table_name: source.relation.clone(),
        id,
    }
}

pub(crate) fn refusal(status: Status, source: &TableSource, id: i64) -> Status {
    common::grpc_error::with_protected_record(status, &record(source, id))
}

pub(crate) async fn at_row(db: &mut PgConnection, table: i64, id: i64, status: Status) -> Status {
    if status.code() != Code::FailedPrecondition {
        return status;
    }
    match table_source::load(db, table).await {
        Ok(source) => refusal(status, &source, id),
        Err(error) => error,
    }
}

async fn readable(db: &mut PgConnection, role: &str, table: i64) -> Result<bool, Status> {
    match rbac::authorize_catalogue_on(db, role, table, action::READ).await {
        Ok(()) => Ok(true),
        Err(error) if error.code() == Code::PermissionDenied => Ok(false),
        Err(error) => Err(error),
    }
}

// Sales can declare a line without installing a lifecycle owner.
async fn parent(db: &mut PgConnection, table: i64) -> Result<Option<(i64, String)>, Status> {
    if let Some(link) = row_locks::owner_link(db, table).await? {
        return Ok(Some(link));
    }
    let installed: bool = sqlx::query_scalar("SELECT to_regclass('sales_line_rules') IS NOT NULL")
        .fetch_one(&mut *db)
        .await
        .map_err(internal)?;
    if !installed {
        return Ok(None);
    }
    sqlx::query_as(
        "SELECT b.table_id, c.physical_name FROM sales_line_rules l
         JOIN sales_rules b ON b.id = l.binding_id AND b.schema_id = l.schema_id AND NOT b.deleted
         JOIN table_definition_columns c ON c.id = l.link_column_id
         WHERE c.table_definition_id = $1 AND NOT l.deleted",
    )
    .bind(table)
    .fetch_optional(db)
    .await
    .map_err(internal)
}

struct Reason {
    owner: Owner,
    lock: RowLockRecord,
    public: ProtectionReason,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Intent {
    Fields,
    Delete,
    NewLine,
}

struct Review {
    rows: Vec<Key>,
    revision: i64,
    reasons: Vec<Reason>,
    locks: Vec<(RowLockRecord, Owner)>,
    fingerprint: Vec<u8>,
}

fn strength(outcome: Outcome) -> u8 {
    match outcome {
        Outcome::CreateCopy => 4,
        Outcome::Final | Outcome::Unspecified => 3,
        Outcome::ResolveFirst => 2,
        Outcome::EditOnce => 1,
        Outcome::Open => 0,
    }
}

impl Review {
    async fn load(
        tx: &mut Transaction<'_, Postgres>,
        role: &str,
        key: Key,
        intent: Intent,
        locked: bool,
    ) -> Result<Self, Status> {
        let mut current = key;
        let mut review = Self {
            rows: vec![],
            revision: 0,
            reasons: vec![],
            locks: vec![],
            fingerprint: vec![],
        };
        let mut disclose = true;
        loop {
            let (table, id) = current;
            if review.rows.iter().any(|&(t, _)| t == table) {
                return Err(crate::table_definition::lifecycle_policy::invalid_owner());
            }
            review.rows.push(current);
            let source = table_source::load(&mut **tx, table).await?;
            if !source.has_retirement_columns() {
                return Err(refused());
            }
            let link = if source.storage.is_none() {
                parent(tx, table).await?
            } else {
                None
            };
            let owner = link
                .as_ref()
                .map_or_else(|| "NULL::bigint".to_owned(), |(_, name)| quote(name));
            let clause = if locked { "FOR UPDATE" } else { "" };
            let (revision, next): (i64,Option<i64>) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT row_revision, {owner} FROM {} WHERE id = $1 AND NOT deleted AND {} {clause}",
                source.physical_relation(),source.scope_predicate()
            ))).bind(id).fetch_optional(&mut **tx).await.map_err(internal)?.ok_or_else(stale)?;
            if current == key {
                review.revision = revision
            } else {
                disclose = disclose && readable(tx, role, table).await?
            }
            serde_json::to_writer(
                &mut review.fingerprint,
                &(source.schema_id, current, revision),
            )
            .map_err(internal)?;
            let locks = row_locks::list_row_locks(tx, source.schema_id, table, id).await?;
            let mut aliases: Option<ColumnNames> = None;
            for lock in locks {
                let owner = Owner::parse(tx, &lock).await?;
                let (cause, outcome) = owner.policy();
                serde_json::to_writer(
                    &mut review.fingerprint,
                    &(
                        lock.id,
                        &lock.owner_module,
                        &lock.owner_ref,
                        lock.lock_level.as_str(),
                        &lock.locked_columns,
                        lock.locked_by,
                        lock.locked_at.to_string(),
                        &lock.reason,
                        cause as i32,
                        outcome as i32,
                        owner.source(),
                    ),
                )
                .map_err(internal)?;
                review.locks.push((lock.clone(), owner));
                let inherited = current != key || intent == Intent::NewLine;
                if inherited && lock.lock_level == RowLockLevel::Columns && owner != Owner::Sales {
                    continue;
                }
                let needs_source = intent == Intent::Delete && matches!(owner, Owner::Filled { follows: true, .. });
                let mut public = ProtectionReason {
                    cause: cause.into(),
                    outcome: if needs_source { Outcome::ResolveFirst } else { outcome }.into(),
                    owner: (current != key && disclose).then(|| record(&source, id)),
                    protected_at: Some(record_timestamp(lock.locked_at)),
                    period_id: owner.period_id(),
                    source_replaces: matches!(owner, Owner::Filled { follows: true, .. }),
                    ..Default::default()
                };
                if !inherited && !lock.locked_columns.is_empty() {
                    if aliases.is_none() {
                        aliases = Some(names(tx, table).await?);
                    }
                    let names = aliases.as_ref().unwrap();
                    let editable = crate::modules::connect_tables::editable_issue_date(tx, &lock).await?;
                    for column in &lock.locked_columns {
                        if editable.as_ref() != Some(column) && let Ok(alias) = names.alias(column) {
                            public.columns.push(alias.to_owned());
                        }
                    }
                    if public.columns.is_empty() && !needs_source {
                        continue;
                    }
                }
                if disclose {
                    if matches!(owner, Owner::Manual | Owner::Retired) {
                        public.note = lock.reason.clone()
                    }
                    if let Some(actor) = lock.locked_by {
                        public.protected_by =
                            sqlx::query_scalar("SELECT username FROM users WHERE id = $1")
                                .bind(actor)
                                .fetch_optional(&mut **tx)
                                .await
                                .map_err(internal)?
                                .unwrap_or_default();
                    }
                    if public.period_id.is_some() {
                        public.source_label = owner.period_label(tx, role, &source).await?;
                    }
                    if let Some((t, r)) = owner.source()
                        && readable(tx, role, t).await?
                    {
                        let linked = table_source::load(&mut **tx, t).await?;
                        public.source = Some(record(&linked, r));
                        public.source_label = crate::table_validation::calculated::caption(tx, role, t, r).await?;
                    }
                }
                review.reasons.push(Reason {
                    owner,
                    lock,
                    public,
                });
            }
            let Some((t, _)) = link else { break };
            current = (t, next.ok_or_else(refused)?);
        }
        // Copying leaves the sealed row's revision alone.
        if let Some((table, row)) = review.invoice() {
            let last: Option<i64> = sqlx::query_scalar(
                "SELECT max(id) FROM row_audit_events WHERE table_definition_id = $1 AND row_id = $2 AND event_kind = 'issued_copied'"
            ).bind(table).bind(row).fetch_one(&mut **tx).await.map_err(internal)?;
            serde_json::to_writer(&mut review.fingerprint, &last).map_err(internal)?;
        }
        Ok(review)
    }

    fn invoice(&self) -> Option<Key> {
        self.reasons.iter().find_map(|r| match r.owner {
            Owner::Invoice => Some((r.lock.table_definition_id, r.lock.row_id)),
            Owner::InvoicePosting(invoice) => Some(invoice),
            _ => None,
        })
    }

    fn decide(&mut self, columns: &[String]) -> Outcome {
        let rank = |r: &Reason| {
            if columns.is_empty()
                || r.public.columns.is_empty()
                || r.public.columns.iter().any(|c| columns.contains(c))
            {
                r.public.outcome()
            } else {
                Outcome::Open
            }
        };
        self.reasons
            .sort_by_key(|r| std::cmp::Reverse(strength(rank(r))));
        self.reasons.first().map(rank).unwrap_or(Outcome::Open)
    }

    fn confirmation(&self, actor: Uuid, workspace: &str, nonce: Uuid) -> ProtectionConfirmation {
        let mut hash = Sha256::new();
        hash.update(nonce.as_bytes());
        hash.update(actor.as_bytes());
        hash.update(workspace.as_bytes());
        hash.update(&self.fingerprint);
        let digest = hash.finalize();
        let alphabet = b"23456789ABCDEFGHJKLMNPQRSTUVWXYZ";
        let code = digest[..4]
            .iter()
            .map(|b| alphabet[(b & 31) as usize] as char)
            .collect();
        ProtectionConfirmation {
            challenge: format!("{nonce}.{}", crate::digest::sha256_hex(&digest)),
            code,
        }
    }

    fn verify(
        &self,
        actor: Uuid,
        workspace: &str,
        input: &ProtectionConfirmation,
    ) -> Result<(), Status> {
        let (nonce, _) = input.challenge.split_once('.').ok_or_else(stale)?;
        let expected = self.confirmation(actor, workspace, nonce.parse().map_err(|_| stale())?);
        if input.challenge != expected.challenge || !input.code.eq_ignore_ascii_case(&expected.code)
        {
            return Err(stale());
        }
        Ok(())
    }
}

async fn names(db: &mut PgConnection, table: i64) -> Result<ColumnNames, Status> {
    let mut tables = load_table_column_mappings_by_table(db, &[table])
        .await
        .map_err(internal)?;
    ColumnNames::from_mappings(&tables.remove(&table).unwrap_or_default())
}

pub(crate) struct Pass {
    review: Review,
    inserted: std::sync::OnceLock<Key>,
    explicit: BTreeSet<String>,
}

impl Pass {
    pub(crate) fn includes(&self, table: i64, row: i64) -> bool {
        self.review.rows.contains(&(table, row)) || self.inserted.get() == Some(&(table, row))
    }
    // A connected write can pass the owner guard, never the target's own locks.
    pub(crate) async fn for_owner<'a>(
        tx: &mut Transaction<'_, Postgres>,
        pass: Option<&'a Self>,
        row: Key,
    ) -> Result<Option<&'a Self>, Status> {
        if let Some(pass) = pass && pass.recalculates(tx, row).await? {
            return Ok(Some(pass));
        }
        Ok(None)
    }

    pub(crate) async fn recalculates(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        (mut table, mut row): Key,
    ) -> Result<bool, Status> {
        let mut seen = BTreeSet::new();
        while !self.includes(table, row) {
            if !seen.insert(table) {
                return Err(crate::table_definition::lifecycle_policy::invalid_owner());
            }
            let Some((next, column)) = parent(tx, table).await? else { return Ok(false) };
            let source = table_source::load(&mut **tx, table).await?;
            let Some(id) = row_locks::stored_parent(tx, &source, &column, row).await? else {
                return Ok(false);
            };
            (table, row) = (next, id);
        }
        Ok(true)
    }

    pub(crate) fn covers(&self, lock: &RowLockRecord) -> bool {
        self.review
            .locks
            .iter()
            .any(|(held, owner)| held == lock && owner.policy().1 == Outcome::EditOnce)
    }
}

pub(super) async fn status(
    tx: &mut Transaction<'_, Postgres>,
    role: &str,
    table: i64,
    id: i64,
) -> Result<(Vec<ProtectionReason>, bool), Status> {
    let mut review = Review::load(tx, role, (table, id), Intent::Fields, false).await?;
    review.decide(&[]);
    let manual = review
        .reasons
        .iter()
        .any(|r| r.owner == Owner::Manual && r.lock.table_definition_id == table);
    Ok((
        review.reasons.into_iter().map(|r| r.public).collect(),
        manual,
    ))
}

pub(super) async fn review(
    db: &DatabaseContext,
    role: &str,
    actor: Uuid,
    request: RecordProtectionRequest,
) -> Result<RecordProtection, Status> {
    let intent = if request.new_line {
        if !request.columns.is_empty() {
            return Err(crate::i18n::status(Code::InvalidArgument, "server-protection-new-line-columns"));
        }
        Intent::NewLine
    } else if request.columns.is_empty() {
        Intent::Delete
    } else {
        Intent::Fields
    };
    let record = request.record.ok_or_else(refused)?;
    let mut tx = db.begin().await.map_err(internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx)
        .await
        .map_err(internal)?;
    require_data_scope(&mut *tx, &record.profile_name).await?;
    let table = resolve_visible_table(&mut *tx, &record.profile_name, &record.table_name)
        .await?
        .table_definition_id;
    rbac::authorize_catalogue_on(&mut tx, role, table, action::READ).await?;
    let mut review = Review::load(&mut tx, role, (table, record.id), intent, false).await?;
    if request.expected_revision != review.revision {
        return Err(stale());
    }
    let names = names(&mut tx, table).await?;
    let mut columns = Vec::new();
    for alias in request.columns {
        let name = names.alias(names.physical(&alias)?)?.to_owned();
        if columns.contains(&name) {
            return Err(refused());
        }
        columns.push(name);
    }
    let outcome = review.decide(&columns);
    let confirmation = matches!(outcome, Outcome::CreateCopy | Outcome::EditOnce)
        .then(|| review.confirmation(actor, &record.profile_name, Uuid::new_v4()));
    tx.commit().await.map_err(internal)?;
    Ok(RecordProtection {
        outcome: outcome.into(),
        confirmation,
        reasons: review.reasons.into_iter().map(|r| r.public).collect(),
    })
}

#[cfg(test)]
mod tests;
