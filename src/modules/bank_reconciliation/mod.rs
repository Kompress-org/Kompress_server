mod bindings;
mod camt;
pub mod grpc;
mod imports;
mod matching;
mod model;
mod reconciliation;
mod review;
mod storage;

use crate::capabilities::contracts::{
    Capability, ColumnRestrictions, DefinitionContext, DefinitionPhase, ModuleContext, RowContext,
    RowMutation, RowPhase,
};
use crate::catalog::module_tables::exposure::ExposedTable;
use sqlx::{Postgres, Transaction};
use tonic::Status;

pub(crate) const ID: &str = "bank_reconciliation";

#[derive(Clone, Copy)]
pub(crate) struct BankReconciliationCapability;

impl Capability for BankReconciliationCapability {
    type DefinitionState = ();
    type WriteState = ();
    type WriteOutput = ();
    type RowOptions = ();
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
        vec![
            ExposedTable::shared("bank_bindings")
                .columns(["name", "iban", "currency", "revision"])
                .display_by("name"),
            ExposedTable::shared("bank_imports")
                .columns(["filename", "sha256", "committed", "committed_at"])
                .display_by("filename"),
            ExposedTable::shared("bank_statements")
                .columns(["bank_reference", "from_date", "to_date"])
                .display_by("bank_reference"),
            ExposedTable::shared("bank_matches").columns(["entry_id", "kind", "state"]),
            ExposedTable::shared("bank_reconciliation_runs").columns(["binding_id", "actor"]),
        ]
    }

    async fn activate(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        if context.global {
            return Err(Status::invalid_argument(
                "Bank reconciliation belongs to an individual profile",
            ));
        }
        Ok(())
    }

    async fn validate_deactivation(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM bank_bindings WHERE schema_id = $1)")
                .bind(context.schema_id)
                .fetch_one(&mut **tx)
                .await
                .map_err(crate::error::internal)?;
        if exists {
            return Err(Status::failed_precondition(
                "Bank bindings and reconciliation history still depend on this module",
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
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM bank_binding_columns binding
             JOIN table_definition_columns column_meta ON column_meta.id = binding.column_id
             WHERE column_meta.table_definition_id = $1 AND column_meta.physical_name = ANY($2))",
        )
        .bind(table_id)
        .bind(physicals)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if exists {
            return Err(Status::failed_precondition(
                "Column is used by a bank reconciliation binding",
            ));
        }
        Ok(())
    }

    async fn column_restrictions(
        &self,
        connection: &mut sqlx::PgConnection,
        table_id: i64,
    ) -> Result<Vec<(i64, ColumnRestrictions)>, Status> {
        let ids: Vec<i64> = sqlx::query_scalar("SELECT DISTINCT binding.column_id FROM bank_binding_columns binding
            JOIN table_definition_columns column_meta ON column_meta.id = binding.column_id WHERE column_meta.table_definition_id = $1")
            .bind(table_id).fetch_all(connection).await.map_err(crate::error::internal)?;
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
            let used: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM bank_binding_columns binding
                JOIN table_definition_columns column_meta ON column_meta.id = binding.column_id WHERE column_meta.table_definition_id = $1)
                OR EXISTS (SELECT 1 FROM bank_allocations WHERE table_id = $1)")
                .bind(table_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if used {
                return Err(Status::failed_precondition(
                    "Table is referenced by bank bindings or allocation history",
                ));
            }
        }
        Ok(())
    }

    async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_, ()>,
    ) -> Result<Option<()>, Status> {
        if phase != RowPhase::BeforeWrite || context.mutation == RowMutation::Insert {
            return Ok(None);
        }
        let ids: Vec<i64> = sqlx::query_scalar(
            "SELECT DISTINCT binding.id FROM bank_bindings binding
            JOIN bank_binding_columns dependency ON dependency.binding_id = binding.id
            JOIN table_definition_columns column_meta ON column_meta.id = dependency.column_id
            WHERE binding.schema_id = $1 AND column_meta.table_definition_id = $2",
        )
        .bind(context.table.schema_id)
        .bind(context.table.table_definition_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        for id in ids {
            let binding =
                storage::binding(&mut **tx, context.table.schema_id, &id.to_string()).await?;
            if model::id(&binding.account_table_id)? != context.table.table_definition_id
                || context.record_id != Some(model::id(&binding.account_row_id)?)
            {
                continue;
            }
            if context.mutation == RowMutation::Delete {
                return Err(Status::failed_precondition(
                    "Bank account is referenced by a reconciliation binding",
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
                        return Err(Status::failed_precondition(
                            "Account IBAN and currency are referenced by bank reconciliation; create a separate account for a new identity",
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
            return Err(Status::failed_precondition(
                "Company has preserved bank statement files and reconciliation history",
            ));
        }
        sqlx::query("DELETE FROM bank_audit_events WHERE schema_id = $1")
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
