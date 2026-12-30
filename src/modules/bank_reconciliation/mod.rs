use common::field_type::FieldType;
mod bindings;
mod camt;
mod configuration;
#[cfg(test)]
mod db_tests;
pub mod grpc;
mod imports;
mod matching;
mod model;
mod reconciliation;
mod review;
mod schema;
mod storage;
mod tables;

use crate::capabilities::contracts::{
    Capability, ColumnRestrictions, DefinitionContext, DefinitionPhase, IntrinsicOptions,
    ModuleContext, RowContext, RowMutation, RowPhase, TableGroup,
};
use crate::catalog::module_tables::exposure::ExposedTable;
use crate::catalog::shared::cell::Cell;
use crate::column_types::registry::ColumnTypeSpec;
use crate::column_types::storage::Storage;
use common::proto::kompress::bank_reconciliation as api;
use sqlx::{Postgres, Transaction};
use std::collections::HashSet;
use tonic::Status;

pub(crate) const ID: &str = "bank_reconciliation";

/// A confirmed match settled the amount of a record in its currency, so both
/// stay as they were and the record stays until the match is reversed.
async fn guard_matched_record(
    tx: &mut Transaction<'_, Postgres>,
    context: &RowContext<'_, configuration::Deferred>,
) -> Result<(), Status> {
    let sources = sqlx::query!(
        "SELECT DISTINCT source.amount_column_id AS \"amount_column_id?\", source.credit_column_id, source.currency_column_id
         FROM bank_allocations allocation
         JOIN bank_matches matching ON matching.id = allocation.match_id AND matching.schema_id = allocation.schema_id
         JOIN bank_entries entry ON entry.id = matching.entry_id
         LEFT JOIN bank_sources source ON source.binding_id = entry.binding_id AND source.table_id = allocation.table_id
         WHERE allocation.schema_id = $1 AND allocation.table_id = $2 AND allocation.row_id = $3 AND matching.state = $4",
        context.table.schema_id,
        context.table.table_definition_id,
        context.record_id,
        api::MatchState::Confirmed as i32,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if sources.is_empty() {
        return Ok(());
    }
    let locked = || {
        let status = crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-bank-matched-record-locked",
        );
        let Some(id) = context.record_id else { return status };
        common::grpc_error::with_protected_record(status, &common::proto::kompress::tables_data::ProtectedRecord {
            profile_name: context.table.profile_name.to_owned(),
            table_name: context.table.table_name.to_owned(),
            id,
        })
    };
    if context.mutation == RowMutation::Delete {
        return Err(locked());
    }
    let ids: HashSet<i64> = sources
        .into_iter()
        .flat_map(|source| [source.amount_column_id, source.credit_column_id, source.currency_column_id])
        .flatten()
        .collect();
    let columns = bindings::columns(&mut **tx, context.table.table_definition_id).await?;
    let currency_links = columns.iter().filter(|column| ids.contains(&column.stored.id))
        .filter_map(|column| column.row_currency.amount_source().map(|source| source.link_column.as_str()))
        .collect::<HashSet<_>>();
    for column in columns.iter().filter(|column| ids.contains(&column.stored.id) || currency_links.contains(column.stored.physical_name.as_str())) {
        if let Some(value) = context
            .changes
            .and_then(|changes| changes.get(&column.stored.physical_name))
        {
            let prior = context
                .previous
                .and_then(|previous| previous.get(&column.stored.physical_name));
            // Amounts compare as numbers, so `12.50` written over `12.5` is no change.
            if !prior.unwrap_or(&Cell::Empty).same_value(value) {
                return Err(locked());
            }
        }
    }
    Ok(())
}

/// The row lock a confirmed match holds on every record it settled.
fn match_lock_ref(match_id: i64) -> String {
    format!("match:{match_id}")
}

/// Locks, on every record the confirmed match settled, the amount, credit and
/// currency columns its source reads, plus the links their currency follows.
async fn hold_matched_records(
    connection: &mut sqlx::PgConnection,
    schema: i64,
    match_id: i64,
    actor: uuid::Uuid,
) -> Result<(), Status> {
    use crate::tables_data::row_locks::{self, RowLockLevel, RowLockSpec};
    let allocations: Vec<(i64, i64, Option<i64>, Option<i64>, Option<i64>)> = sqlx::query_as(
        "SELECT allocation.table_id, allocation.row_id, source.amount_column_id, source.credit_column_id, source.currency_column_id
         FROM bank_allocations allocation
         JOIN bank_matches matching ON matching.id = allocation.match_id AND matching.schema_id = allocation.schema_id
         JOIN bank_entries entry ON entry.id = matching.entry_id
         LEFT JOIN bank_sources source ON source.binding_id = entry.binding_id AND source.table_id = allocation.table_id
         WHERE allocation.schema_id = $1 AND allocation.match_id = $2
         ORDER BY allocation.table_id, allocation.row_id",
    )
    .bind(schema)
    .bind(match_id)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let mut tables = std::collections::BTreeMap::<i64, (HashSet<i64>, Vec<i64>)>::new();
    for (table, row, amount, credit, currency) in allocations {
        let (ids, rows) = tables.entry(table).or_default();
        ids.extend([amount, credit, currency].into_iter().flatten());
        rows.push(row);
    }
    for (table, (ids, rows)) in tables {
        let columns = bindings::columns(connection, table).await?;
        let currency_links = columns
            .iter()
            .filter(|column| ids.contains(&column.stored.id))
            .filter_map(|column| column.row_currency.amount_source().map(|source| source.link_column.clone()))
            .collect::<HashSet<_>>();
        let locked = columns
            .iter()
            .filter(|column| ids.contains(&column.stored.id) || currency_links.contains(&column.stored.physical_name))
            .map(|column| column.stored.physical_name.clone())
            .collect::<std::collections::BTreeSet<_>>();
        if locked.is_empty() {
            continue;
        }
        let spec = RowLockSpec {
            owner_module: ID.into(),
            owner_ref: match_lock_ref(match_id),
            lock_level: RowLockLevel::Columns,
            locked_columns: locked.into_iter().collect(),
            locked_by: Some(actor),
            reason: "bank_match_confirmed".into(),
        };
        row_locks::acquire_row_locks_batch_in_tx(connection, schema, table, &rows, &spec).await?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
pub(crate) struct BankReconciliationCapability;

impl Capability for BankReconciliationCapability {
    type DefinitionState = ();
    type WriteState = ();
    type WriteOutput = ();
    type RowOptions = configuration::Deferred;
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();
    type ProfileBlueprint = ();

    fn id(&self) -> &'static str {
        ID
    }

    fn table_group(&self) -> TableGroup {
        TableGroup::new(
            self.id(),
            "Bank",
            &[("sk", "Banka"), ("cs", "Banka"), ("hu", "Bank")],
        )
    }

    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!("./migrations/modules/bank_reconciliation"))
    }

    fn tables(&self) -> Vec<ExposedTable> {
        tables::declarations()
    }

    fn reserved_tables(&self) -> &'static [&'static str] {
        tables::ALL
    }

    fn row_write_tables(&self) -> &'static [&'static str] {
        tables::EDITABLE
    }

    fn column_types(&self) -> &'static [ColumnTypeSpec] {
        schema::COLUMN_TYPES
    }

    fn storage_type(&self, field_type: &FieldType) -> Option<Storage> {
        schema::storage_type(field_type)
    }

    fn validation_type(&self, field_type: &FieldType) -> Option<Storage> {
        schema::storage_type(field_type)
    }

    fn intrinsic_options(&self, field_type: &FieldType) -> Option<IntrinsicOptions> {
        schema::intrinsic_options(field_type)
    }

    async fn activate(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        if context.global {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-a4f564661be0",
            ));
        }
        Ok(())
    }

    async fn validate_deactivation(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        let exists: bool = sqlx::query_scalar!(
            "SELECT EXISTS (SELECT 1 FROM bank_links WHERE schema_id = $1 AND deleted = FALSE) AS \"exists!\"",
            context.schema_id,
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if exists {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-776aa6cf542e",
            ));
        }
        Ok(())
    }

    async fn remove_columns(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table_id: i64,
        physicals: &[&str],
    ) -> Result<(), Status> {
        let schema: i64 = sqlx::query_scalar!("SELECT schema_id FROM table_definitions WHERE id = $1", table_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
        // Removed columns cascade to bank configuration, so no live source may
        // be saved between this check and the delete.
        storage::lock(&mut **tx, schema).await?;
        let referenced = referenced_columns(&mut **tx, table_id).await?;
        let exists: bool = sqlx::query_scalar!(
            "SELECT EXISTS (SELECT 1 FROM table_definition_columns
             WHERE table_definition_id = $1 AND physical_name = ANY($2::text[]) AND id = ANY($3)) AS \"exists!\"",
            table_id,
            physicals as &[&str],
            &referenced,
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if exists {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-00725f9887a2",
            ));
        }
        Ok(())
    }

    async fn column_restrictions(
        &self,
        connection: &mut sqlx::PgConnection,
        table_id: i64,
    ) -> Result<Vec<(i64, ColumnRestrictions)>, Status> {
        let ids = referenced_columns(connection, table_id).await?;
        Ok(ids
            .into_iter()
            .map(|id| {
                (
                    id,
                    ColumnRestrictions {
                        remove_error: Some("server-f1d8bc6df425"),
                        ..Default::default()
                    },
                )
            })
            .collect())
    }

    async fn definition(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: DefinitionPhase,
        table: DefinitionContext<'_>,
        _columns: &[crate::table_definition::managed_table::ManagedColumnDefinition],
        _state: Option<&()>,
    ) -> Result<(), Status> {
        if phase == DefinitionPhase::BeforeDelete
            && let Some(table_id) = table.table_definition_id
        {
            // Bindings only use tables of their own profile; see `remove_columns`.
            storage::lock(&mut **tx, table.schema_id).await?;
            let used: bool = sqlx::query_scalar!("SELECT (EXISTS (SELECT 1 FROM bank_links WHERE account_table_id = $1 AND NOT deleted)
                OR EXISTS (SELECT 1 FROM bank_sources source JOIN bank_links binding ON binding.id = source.binding_id
                    WHERE source.table_id = $1 AND NOT source.deleted AND NOT binding.deleted)
                OR EXISTS (SELECT 1 FROM bank_allocations WHERE table_id = $1)) AS \"exists!\"",
                table_id)
                .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if used || !referenced_columns(&mut **tx, table_id).await?.is_empty() {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-51272349adcc",
                ));
            }
        }
        Ok(())
    }

    async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_, configuration::Deferred>,
    ) -> Result<Option<()>, Status> {
        match common::alias::canonical_table_name(context.table.table_name).as_str() {
            tables::BINDINGS => {
                configuration::binding(tx, phase, context).await?;
                return Ok(None);
            }
            tables::SOURCES => {
                configuration::source(tx, phase, context).await?;
                return Ok(None);
            }
            _ => {}
        }
        if phase != RowPhase::BeforeWrite || context.mutation == RowMutation::Insert {
            return Ok(None);
        }
        let ids: Vec<i64> = sqlx::query_scalar!(
            "SELECT id FROM bank_links
             WHERE schema_id = $1 AND account_table_id = $2 AND account_row_id = $3 AND deleted = FALSE",
            context.table.schema_id,
            context.table.table_definition_id,
            context.record_id,
        )
        .fetch_all(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        for id in ids {
            let binding =
                storage::binding(&mut **tx, context.table.schema_id, &id.to_string()).await?;
            if context.mutation == RowMutation::Delete {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-a117a44e6e74",
                ));
            }
            let columns = bindings::columns(&mut **tx, context.table.table_definition_id).await?;
            for column in columns.iter().filter(|column| {
                column.stored.id.to_string() == binding.iban_column_id
                    || column.stored.id.to_string() == binding.currency_column_id
                    || column.stored.id.to_string() == binding.account_link_column_id
            }) {
                if let Some(value) = context
                    .changes
                    .and_then(|changes| changes.get(&column.stored.physical_name))
                {
                    let prior = context
                        .previous
                        .and_then(|previous| previous.get(&column.stored.physical_name));
                    let unchanged = prior.is_some_and(|prior| prior.same_value(value));
                    if !unchanged {
                        return Err(crate::i18n::status(
                            tonic::Code::FailedPrecondition,
                            "server-ef7a112559ad",
                        ));
                    }
                }
            }
        }
        guard_matched_record(tx, context).await?;
        Ok(None)
    }

    async fn rows_written(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        options: &configuration::Deferred,
    ) -> Result<(), Status> {
        configuration::rows_written(tx, options).await
    }

    async fn delete_profile(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema: i64,
    ) -> Result<(), Status> {
        let history: bool =
            sqlx::query_scalar!("SELECT (EXISTS (SELECT 1 FROM bank_imports WHERE schema_id = $1)
                OR EXISTS (SELECT 1 FROM bank_runs WHERE schema_id = $1)) AS \"exists!\"",
                schema)
                .fetch_one(&mut **tx)
                .await
                .map_err(crate::error::internal)?;
        if history {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-bc9ae91301b1",
            ));
        }
        sqlx::query!("DELETE FROM bank_audit_events WHERE schema_id = $1", schema)
            .execute(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
        sqlx::query!("DELETE FROM bank_sources WHERE schema_id = $1", schema)
            .execute(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
        sqlx::query!("DELETE FROM bank_links WHERE schema_id = $1", schema)
            .execute(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
        Ok(())
    }
}

async fn referenced_columns(
    connection: &mut sqlx::PgConnection,
    table_id: i64,
) -> Result<Vec<i64>, Status> {
    sqlx::query_scalar!(
        "SELECT column_meta.id FROM table_definition_columns column_meta
         WHERE column_meta.table_definition_id = $1
           AND (EXISTS (
               SELECT 1 FROM bank_links binding WHERE NOT binding.deleted AND column_meta.id = ANY(ARRAY[
                   binding.iban_column_id, binding.currency_column_id, binding.account_link_column_id])
           ) OR EXISTS (
               SELECT 1 FROM bank_sources source JOIN bank_links binding ON binding.id = source.binding_id
               WHERE NOT source.deleted AND NOT binding.deleted AND column_meta.id = ANY(ARRAY[
                   source.amount_column_id, source.credit_column_id, source.date_column_id,
                   source.reference_column_id, source.counterparty_column_id,
                   source.account_column_id, source.currency_column_id])
           )) ORDER BY column_meta.id",
        table_id,
    )
    .fetch_all(connection)
    .await
    .map_err(crate::error::internal)
}
