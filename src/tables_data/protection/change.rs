use super::*;
use crate::{
    capabilities::RowOptions,
    modules::pricing,
    catalog::shared::{cell::Cell, row_data::PhysicalRow, table_resolution::ResolvedTable},
    search::{IndexCommand, IndexCommandData, notify_indexer},
    tables_data::{
        grpc::{TablesDataService, UserTablePreferences, load_user_table_preferences},
        operations::{
            delete_table_data::{DeletePurpose, delete_table_data_attempt_with_transaction},
            live_results, owner_move,
            post_table_data::{IncomingRow, TransactionalInsert, insert_row_in_transaction_with_options},
            put_table_data::{UpdatePurpose, put_table_data_attempt_with_transaction},
            row_batch::TransactionScope,
        },
        write_transaction,
    },
};
use common::proto::kompress::{
    common::{CellWrite, cell_write::Operation},
    tables_data::{
        OwnerMovePreview, ProtectedChangeRequest, ProtectedChangeResponse,
        protected_change_request::Change, protected_change_response::Result as Written,
    },
};
use std::sync::Arc;
use tonic::Request;

impl Pass {
    pub(crate) fn picked(&self, table: i64, id: i64, name: &str) -> bool {
        self.review.rows[0] == (table, id) && self.explicit.contains(name)
    }

    pub(crate) fn root(&self) -> Key {
        *self.review.rows.last().expect("reviewed record")
    }

    pub(crate) fn sales(&self, table: i64, id: i64) -> bool {
        self.review.reasons.iter().any(|r| {
            r.owner == Owner::Sales && (r.lock.table_definition_id, r.lock.row_id) == (table, id)
        })
    }

    pub(crate) fn issued_sources(&self) -> Vec<(Key, Key)> {
        self.review
            .locks
            .iter()
            .filter_map(|(lock, owner)| match *owner {
                Owner::Connected(target) | Owner::Taken(target) => {
                    Some(((lock.table_definition_id, lock.row_id), target))
                }
                _ => None,
            })
            .collect()
    }

    pub(crate) async fn check_owner(
        &self,
        db: &mut PgConnection,
        table: i64,
        ids: &BTreeSet<i64>,
        insert: bool,
    ) -> Result<(), Status> {
        if insert && ids.iter().any(|&id| self.review.rows[0] != (table, id)) {
            return Err(stale());
        }
        if ids.len() > 1 {
            if self
                .review
                .locks
                .iter()
                .any(|(lock, _)| lock.table_definition_id != self.review.rows[0].0)
            {
                return Err(refused());
            }
            for &id in ids {
                let source = table_source::load(&mut *db, table).await?;
                if !row_locks::list_row_locks(db, source.schema_id, table, id)
                    .await?
                    .is_empty()
                {
                    return Err(refused());
                }
            }
        }
        Ok(())
    }

    pub(crate) async fn inserted(
        &self,
        db: &mut PgConnection,
        source: &TableSource,
        table: i64,
        id: i64,
    ) -> Result<(), Status> {
        self.inserted.set((table, id)).map_err(|_| refused())?;
        self.hold_inserted(db, source, table, id, None).await
    }

    pub(crate) async fn hold_inserted(
        &self,
        db: &mut PgConnection,
        source: &TableSource,
        table: i64,
        id: i64,
        owners: Option<&row_locks::OwnerChain>,
    ) -> Result<(), Status> {
        for reason in &self.review.reasons {
            if let Some(owners) = owners && !owners.levels.iter().any(|level| {
                level.table_id == reason.lock.table_definition_id
                    && level.rows.iter().any(|row| row.id == reason.lock.row_id)
            }) {
                continue;
            }
            let hold = match reason.owner {
                Owner::Sales => row_locks::LookupHold::Sales {
                    table: reason.lock.table_definition_id,
                    document: reason.lock.row_id,
                },
                _ if reason.lock.lock_level == RowLockLevel::Frozen => {
                    row_locks::LookupHold::Manual
                }
                _ => continue,
            };
            row_locks::hold_lookups(db, source.schema_id, table, &[id], hold).await?;
        }
        Ok(())
    }

    pub(crate) async fn retarget(
        &self,
        db: &mut PgConnection,
        source: &TableSource,
        table: i64,
        id: i64,
        before: &PhysicalRow<Cell>,
        after: &PhysicalRow<Cell>,
    ) -> Result<(), Status> {
        let changed = self
            .explicit
            .iter()
            .filter(|name| {
                before.get(*name).and_then(Cell::link_id)
                    != after.get(*name).and_then(Cell::link_id)
            })
            .cloned()
            .collect::<Vec<_>>();
        if !changed.is_empty() {
            row_locks::recapture(db, source, table, id, &changed).await?
        }
        Ok(())
    }
}

fn target(change: &Change) -> Result<(&str, &str, &'static str), Status> {
    Ok(match change {
        Change::Update(input) => {
            let row = input.update.as_ref().ok_or_else(refused)?;
            (&row.profile_name, &row.table_name, action::UPDATE)
        }
        Change::Insert(row) => (&row.profile_name, &row.table_name, action::INSERT),
        Change::Delete(row) => (&row.profile_name, &row.table_name, action::DELETE),
    })
}

pub(crate) async fn run(
    service: &TablesDataService,
    request: Request<ProtectedChangeRequest>,
    apply: bool,
    pricing: Option<pricing::SaveOptions>,
) -> Result<(ProtectedChangeResponse, OwnerMovePreview), Status> {
    let input = request.get_ref();
    let change = input.change.as_ref().ok_or_else(refused)?;
    let (profile, name, action) = target(change)?;
    let actor = super::super::grpc::authorize_table_action(
        &service.db_pool,
        &request,
        profile,
        name,
        action,
    )
    .await?;
    let role = rbac::role_of(&service.db_pool, &request).await?;
    let preferences = load_user_table_preferences(&service.db_pool, actor).await?;
    let options = match pricing {
        Some(pricing) => Some(pricing::save_options(&service.db_pool, profile, pricing).await?),
        None => None,
    };
    let _plans = crate::catalog::shared::read_plan_cache::read_before_save(&service.db_pool).await;
    let saved = write_transaction::retry(|| async {
        let mut tx = write_transaction::begin(&service.db_pool).await?;
        require_data_scope(&mut *tx, profile).await?;
        let table = resolve_visible_table(&mut *tx, profile, name).await?;
        rbac::authorize_catalogue_on(&mut tx, &role, table.table_definition_id, action).await?;
        if !apply || matches!(change, Change::Update(update) if update.owner_move.is_some()) {
            rbac::authorize_catalogue_on(&mut tx, &role, table.table_definition_id, action::READ)
                .await?;
        }
        let (response, preview, id) = Box::pin(attempt(
            &mut tx,
            service,
            &table,
            &role,
            actor,
            &preferences,
            options.clone(),
            change.clone(),
            input.confirmation.as_ref().ok_or_else(stale)?,
            apply,
        ))
        .await?;
        if apply {
            write_transaction::commit_rows(tx, Some(actor), profile).await?;
            let data = IndexCommandData {
                profile_name: profile.into(),
                table_name: table.table_name,
                row_id: id,
            };
            notify_indexer(
                &service.indexer_tx,
                if matches!(change, Change::Delete(_)) {
                    IndexCommand::Delete(data)
                } else {
                    IndexCommand::AddOrUpdate(data)
                },
            );
        } else {
            tx.rollback().await.map_err(internal)?
        }
        Ok((response, preview))
    })
    .await?;
    if apply && !matches!(change, Change::Delete(_)) {
        drop(_plans);
        super::super::grpc::ensure_pricing_conversion_links(&service.db_pool, profile, name)
            .await?;
    }
    Ok(saved)
}

async fn attempt(
    tx: &mut Transaction<'_, Postgres>,
    service: &TablesDataService,
    table: &ResolvedTable,
    role: &str,
    actor: Uuid,
    prefs: &UserTablePreferences,
    options: Option<RowOptions>,
    change: Change,
    confirmation: &ProtectionConfirmation,
    apply: bool,
) -> Result<(ProtectedChangeResponse, OwnerMovePreview, i64), Status> {
    let profile = target(&change)?.0.to_owned();
    let tid = table.table_definition_id;
    let names = names(tx, tid).await?;
    let mut insert = None;
    let mut explicit = BTreeSet::new();
    let mut columns = Vec::new();
    let (key, expected) = match &change {
        Change::Update(input) => {
            let row = input.update.as_ref().ok_or_else(refused)?;
            for (name, value) in &row.data {
                let physical = names.physical(name)?;
                columns.push(names.alias(physical)?.to_owned());
                if matches!(
                    value.operation,
                    Some(Operation::Value(_) | Operation::Manual(_))
                ) {
                    explicit.insert(physical.to_owned());
                }
            }
            ((tid, row.id), Some(row.expected_revision))
        }
        Change::Delete(row) => ((tid, row.record_id), Some(row.expected_revision)),
        Change::Insert(row) => {
            let (owner, link) = parent(tx, tid).await?.ok_or_else(refused)?;
            let data = PhysicalRow::from_public(row.data.clone(), &names, &[])?;
            let value = match data
                .get(&link)
                .and_then(|v: &CellWrite| v.operation.as_ref())
            {
                Some(Operation::Value(value) | Operation::Manual(value)) => value,
                _ => return Err(refused()),
            };
            let id = Cell::from_request(value.clone(), names.alias(&link)?)?
                .link_id()
                .ok_or_else(refused)?;
            insert = Some(data);
            ((owner, id), None)
        }
    };
    let intent = match &change {
        Change::Insert(_) => Intent::NewLine,
        Change::Delete(_) => Intent::Delete,
        Change::Update(_) => Intent::Fields,
    };
    let mut review = Review::load(tx, role, key, intent, true).await?;
    review.verify(actor, &profile, confirmation)?;
    if expected.is_some_and(|v| review.revision != v) {
        return Err(stale());
    }
    if matches!(change, Change::Delete(_)) && review.rows.len() < 2 {
        return Err(refused());
    }
    let outcome = review.decide(&columns);
    // Calculated fields are known only after evaluation. The mutation guard checks those too.
    if !matches!(outcome, Outcome::EditOnce | Outcome::Open)
        || !review
            .reasons
            .iter()
            .any(|r| r.owner.policy().1 == Outcome::EditOnce)
    {
        return Err(refused());
    }
    let source = table_source::load(&mut **tx, tid).await?;
    let before = if insert.is_none() {
        audit::values(tx, table, &source, key.1).await?
    } else {
        Default::default()
    };
    let pass = Arc::new(Pass {
        review,
        explicit,
        inserted: Default::default(),
    });
    let pool = service.db_pool.pool();
    let indexer = &service.indexer_tx;
    let mut preview = OwnerMovePreview::default();
    let (mut result, id) = match change {
        Change::Update(input) => {
            let row = input.update.ok_or_else(refused)?;
            let purpose = UpdatePurpose::Protected(&pass);
            let result = if !apply || input.owner_move.is_some() {
                let (response, review, _) = Box::pin(owner_move::reviewed_update(
                    tx,
                    pool,
                    indexer,
                    row,
                    actor,
                    &prefs.timezone,
                    Some(&prefs.phone_country),
                    options,
                    input.owner_move.unwrap_or_default(),
                    apply,
                    purpose,
                ))
                .await?;
                preview = review;
                response
            } else {
                Box::pin(put_table_data_attempt_with_transaction(
                    pool,
                    row,
                    indexer,
                    &prefs.timezone,
                    Some(&prefs.phone_country),
                    options,
                    Some(actor),
                    Some(TransactionScope::Recalculating(tx, pass.clone())),
                    purpose,
                    None,
                    None,
                ))
                .await?
            };
            (Written::Updated(result), key.1)
        }
        Change::Insert(row) => {
            let request = TransactionalInsert {
                profile_name: profile.clone(),
                table_name: row.table_name,
                row: IncomingRow::Protected(insert.ok_or_else(refused)?, pass.clone()),
                actor,
                user_timezone: prefs.timezone.clone(),
                phone_country: Some(prefs.phone_country.clone()),
            };
            let result = Box::pin(insert_row_in_transaction_with_options(
                pool,
                TransactionScope::Recalculating(tx, pass.clone()),
                request,
                indexer,
                &mut Default::default(),
                options.clone(),
            ))
            .await?;
            if let Some(options) = options {
                options.values().rows_written(tx).await?;
            }
            let id = result.inserted_id;
            // A line without an aggregate can leave the reviewed owner untouched.
            let owner = table_source::load(&mut **tx, key.0).await?;
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {} SET row_revision = row_revision WHERE id = $1 AND row_revision = $2 AND {}",
                owner.physical_relation(),owner.scope_predicate()
            ))).bind(key.1).bind(pass.review.revision).execute(&mut **tx).await.map_err(crate::error::database)?;
            (Written::Inserted(result), id)
        }
        Change::Delete(row) => {
            let result = Box::pin(delete_table_data_attempt_with_transaction(
                pool,
                row,
                indexer,
                Some(actor),
                Some(TransactionScope::Recalculating(tx, pass.clone())),
                None,
                DeletePurpose::Protected(pass.clone()),
            ))
            .await?;
            if !result.success {
                return Err(stale());
            }
            (Written::Deleted(result), key.1)
        }
    };
    live_results::settle_with_pass(tx, Some(actor), Some(pass.clone())).await?;
    let mut locks = Vec::new();
    for &(table, id) in &pass.review.rows {
        locks.extend(row_locks::list_row_locks(tx, source.schema_id, table, id).await?);
    }
    if !locks.iter().eq(pass.review.locks.iter().map(|(lock, _)| lock)) {
        return Err(refused());
    }
    let revision: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT row_revision FROM {} WHERE id = $1 AND {}",
        source.physical_relation(),
        source.scope_predicate()
    )))
    .bind(id)
    .fetch_one(&mut **tx)
    .await
    .map_err(internal)?;
    if expected == Some(revision) {
        return Err(refused());
    }
    let after = if matches!(result, Written::Deleted(_)) {
        Default::default()
    } else {
        audit::values(tx, table, &source, id).await?
    };
    if let Written::Updated(row) = &mut result {
        row.row_revision = revision;
    } else if let Written::Inserted(row) = &mut result {
        row.row_revision = revision;
    }
    let changes = audit::changes(&before, &after);
    if outcome == Outcome::Open
        && !pass.review.reasons.iter().any(|r| {
            r.owner.policy().1 == Outcome::EditOnce
                && changes.iter().any(|c| r.public.columns.contains(&c.column))
        })
    {
        return Err(refused());
    }
    if apply {
        audit::record(tx, table, id, revision, actor, &pass, changes).await?;
    } else {
        crate::ledgers::numeric::require_final_balances(tx).await?;
        if !matches!(result, Written::Updated(_)) {
            preview.changes = changes;
        }
    }
    Ok((
        ProtectedChangeResponse {
            result: Some(result),
        },
        preview,
        id,
    ))
}
