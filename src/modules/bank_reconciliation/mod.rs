mod bindings;
mod camt;
mod configuration;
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
    ModuleContext, RowContext, RowMutation, RowPhase,
};
use crate::catalog::module_tables::exposure::ExposedTable;
use crate::column_types::registry::ColumnTypeSpec;
use sqlx::{Postgres, Transaction};
use tonic::Status;

pub(crate) const ID: &str = "bank_reconciliation";

#[derive(Clone, Copy)]
pub(crate) struct BankReconciliationCapability;

impl Capability for BankReconciliationCapability {
    type DefinitionState = ();
    type WriteState = ();
    type WriteOutput = ();
    type RowOptions = configuration::WriteMode;
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();
    type ProfileBlueprint = ();

    fn id(&self) -> &'static str {
        ID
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

    fn storage_type(&self, field_type: &str) -> Option<&'static str> {
        schema::storage_type(field_type)
    }

    fn validation_type(&self, field_type: &str) -> Option<&'static str> {
        schema::storage_type(field_type)
    }

    fn intrinsic_options(&self, field_type: &str) -> Option<IntrinsicOptions> {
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
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM bank_bindings WHERE schema_id = $1 AND deleted = FALSE)",
        )
        .bind(context.schema_id)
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
        let referenced = referenced_columns(&mut **tx, table_id).await?;
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM table_definition_columns
             WHERE table_definition_id = $1 AND physical_name = ANY($2) AND id = ANY($3))",
        )
        .bind(table_id)
        .bind(physicals)
        .bind(&referenced)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if exists {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-00725f9887a2",
            ));
        }
        let columns: Vec<i64> = sqlx::query_scalar(
            "SELECT id FROM table_definition_columns WHERE table_definition_id = $1 AND physical_name = ANY($2)",
        )
        .bind(table_id)
        .bind(physicals)
        .fetch_all(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        cleanup_deleted_references(&mut **tx, &columns, None).await?;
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
                        remove_error: Some("Column is used by bank reconciliation"),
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
            let used: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM bank_bindings WHERE account_table_id = $1 AND NOT deleted)
                OR EXISTS (SELECT 1 FROM bank_binding_sources source JOIN bank_bindings binding ON binding.id = source.binding_id
                    WHERE source.table_id = $1 AND NOT source.deleted AND NOT binding.deleted)
                OR EXISTS (SELECT 1 FROM bank_allocations WHERE table_id = $1)")
                .bind(table_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if used || !referenced_columns(&mut **tx, table_id).await?.is_empty() {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-51272349adcc",
                ));
            }
            let columns: Vec<i64> = sqlx::query_scalar(
                "SELECT id FROM table_definition_columns WHERE table_definition_id = $1",
            )
            .bind(table_id)
            .fetch_all(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
            cleanup_deleted_references(&mut **tx, &columns, Some(table_id)).await?;
        }
        Ok(())
    }

    async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_, configuration::WriteMode>,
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
        let ids: Vec<i64> = sqlx::query_scalar(
            "SELECT id FROM bank_bindings
             WHERE schema_id = $1 AND account_table_id = $2 AND account_row_id = $3 AND deleted = FALSE",
        )
        .bind(context.table.schema_id)
        .bind(context.table.table_definition_id)
        .bind(context.record_id)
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
                column.id.to_string() == binding.iban_column_id
                    || column.id.to_string() == binding.currency_column_id
                    || column.id.to_string() == binding.account_link_column_id
            }) {
                if let Some(value) = context
                    .changes
                    .and_then(|changes| changes.get(&column.physical))
                {
                    let prior = context
                        .previous
                        .and_then(|previous| previous.get(&column.physical));
                    let unchanged = matches!(&value.kind, Some(prost_types::value::Kind::StringValue(value)) if prior == Some(value));
                    if !unchanged {
                        return Err(crate::i18n::status(
                            tonic::Code::FailedPrecondition,
                            "server-ef7a112559ad",
                        ));
                    }
                }
            }
        }
        Ok(None)
    }

    async fn delete_profile(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema: i64,
    ) -> Result<(), Status> {
        let history: bool =
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM bank_imports WHERE schema_id = $1)")
                .bind(schema)
                .fetch_one(&mut **tx)
                .await
                .map_err(crate::error::internal)?;
        if history {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-bc9ae91301b1",
            ));
        }
        sqlx::query("DELETE FROM bank_audit_events WHERE schema_id = $1")
            .bind(schema)
            .execute(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
        sqlx::query("DELETE FROM bank_binding_sources WHERE schema_id = $1")
            .bind(schema)
            .execute(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
        sqlx::query("DELETE FROM bank_bindings WHERE schema_id = $1")
            .bind(schema)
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
    sqlx::query_scalar(
        "SELECT column_meta.id FROM table_definition_columns column_meta
         WHERE column_meta.table_definition_id = $1
           AND (EXISTS (
               SELECT 1 FROM bank_bindings binding WHERE NOT binding.deleted AND column_meta.id = ANY(ARRAY[
                   binding.iban_column_id, binding.currency_column_id, binding.account_link_column_id])
           ) OR EXISTS (
               SELECT 1 FROM bank_binding_sources source JOIN bank_bindings binding ON binding.id = source.binding_id
               WHERE NOT source.deleted AND NOT binding.deleted AND column_meta.id = ANY(ARRAY[
                   source.amount_column_id, source.credit_column_id, source.date_column_id,
                   source.reference_column_id, source.counterparty_column_id,
                   source.account_column_id, source.currency_column_id])
           )) ORDER BY column_meta.id",
    )
    .bind(table_id)
    .fetch_all(connection)
    .await
    .map_err(crate::error::internal)
}


async fn cleanup_deleted_references(
    connection: &mut sqlx::PgConnection,
    columns: &[i64],
    table: Option<i64>,
) -> Result<(), Status> {
    sqlx::query(
        "DELETE FROM bank_binding_sources source WHERE source.deleted AND (
             source.table_id = $2
             OR $1 && ARRAY[source.amount_column_id, source.credit_column_id, source.date_column_id,
                            source.reference_column_id, source.counterparty_column_id,
                            source.account_column_id, source.currency_column_id]
             OR EXISTS (
                 SELECT 1 FROM bank_bindings binding WHERE binding.id = source.binding_id AND binding.deleted
                   AND (binding.account_table_id = $2
                        OR $1 && ARRAY[binding.iban_column_id, binding.currency_column_id, binding.account_link_column_id])
             ))",
    )
    .bind(columns)
    .bind(table)
    .execute(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    sqlx::query(
        "DELETE FROM bank_bindings binding WHERE binding.deleted
           AND (binding.account_table_id = $2
                OR $1 && ARRAY[binding.iban_column_id, binding.currency_column_id, binding.account_link_column_id])
           AND NOT EXISTS (SELECT 1 FROM bank_binding_sources source WHERE source.binding_id = binding.id)",
    )
    .bind(columns)
    .bind(table)
    .execute(connection)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}
