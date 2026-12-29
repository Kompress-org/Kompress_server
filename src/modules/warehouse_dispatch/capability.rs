use super::*;
use crate::{
    capabilities::contracts::{
        Capability, ColumnRestrictions, DefinitionContext, DefinitionPhase, ModuleContext,
        ProfileCopyContext, ProfileCopyPhase, RecordEvent, RowContext, RowMutation, RowPhase,
        SaveOrigin, TableGroup,
    },
    error::database,
    table_definition::managed_table::ManagedColumnDefinition,
    tables_data::operations::row_batch::TransactionScope,
};
use sqlx::{PgConnection, Postgres, Transaction};

#[derive(Clone, Copy)]
pub(crate) struct WarehouseDispatchCapability;

impl Capability for WarehouseDispatchCapability {
    type DefinitionState = ();
    type WriteState = ();
    type WriteOutput = ();
    type RowOptions = ();
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();
    type ProfileBlueprint = blueprint::DispatchBlueprint;

    fn id(&self) -> &'static str {
        ID
    }

    fn required_modules(&self) -> &'static [&'static str] {
        &[crate::modules::connect_tables::ID]
    }

    fn table_group(&self) -> TableGroup {
        TableGroup::new(
            ID,
            "Warehouse dispatch",
            &[
                ("sk", "Výdaj zo skladu"),
                ("cs", "Výdej ze skladu"),
                ("hu", "Raktári kiadás"),
            ],
        )
    }

    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!("./migrations/modules/warehouse_dispatch"))
    }

    fn profile_blueprint(&self) -> Option<Self::ProfileBlueprint> {
        Some(blueprint::DispatchBlueprint)
    }

    async fn profile_copy(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: ProfileCopyPhase,
        context: &ProfileCopyContext<'_>,
    ) -> Result<()> {
        blueprint::copy(tx, phase, context).await
    }

    async fn activate(
        &self,
        _: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<()> {
        if context.global {
            return Err(invalid());
        }
        Ok(())
    }

    async fn reserved_postings(
        &self,
        db: &mut PgConnection,
        schema: i64,
    ) -> Result<Vec<(i64, String)>> {
        sqlx::query_as(
            "SELECT (definition #>> '{posting,id}')::bigint, definition->>'issued_state'
             FROM warehouse_dispatch WHERE schema_id = $1",
        )
        .bind(schema)
        .fetch_all(db)
        .await
        .map_err(database)
    }

    async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_, ()>,
    ) -> Result<Option<()>> {
        if phase == RowPhase::AfterWrite && context.mutation != RowMutation::Delete {
            state::guard_writer(tx, context).await?;
        }
        Ok(None)
    }

    async fn record_event(
        &self,
        tx: &mut TransactionScope<'_, '_>,
        table: i64,
        row: i64,
        event: &mut RecordEvent<'_>,
    ) -> Result<()> {
        if let RecordEvent::Saved {
            origin: SaveOrigin::Indirect { ledger_columns, .. },
            previous: Some(before),
            ..
        } = event
            && !ledger_columns.is_empty()
        {
            state::guard_ledger(tx.as_mut(), table, row, before).await?;
        }
        Ok(())
    }

    async fn column_restrictions(
        &self,
        db: &mut PgConnection,
        table: i64,
    ) -> Result<Vec<(i64, ColumnRestrictions)>> {
        let ids = sqlx::query_scalar(
            "SELECT d.column_id FROM warehouse_dispatch_columns d
             JOIN table_definition_columns c ON c.id = d.column_id WHERE c.table_definition_id = $1"
        ).bind(table).fetch_all(db).await.map_err(database)?;
        Ok(ids
            .into_iter()
            .map(|id| {
                (
                    id,
                    ColumnRestrictions {
                        remove_error: Some("server-dispatch-in-use"),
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
        context: DefinitionContext<'_>,
        _: &[ManagedColumnDefinition],
        _: Option<&()>,
    ) -> Result<()> {
        if phase == DefinitionPhase::BeforeDelete
            && let Some(table) = context.table_definition_id
            && !self.column_restrictions(tx, table).await?.is_empty()
        {
            return Err(refused("server-dispatch-in-use"));
        }
        Ok(())
    }

    async fn validate_deactivation(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<()> {
        let used: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM warehouse_dispatch WHERE schema_id = $1)",
        )
        .bind(context.schema_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(database)?;
        if used {
            return Err(crate::i18n::status_args(
                Code::FailedPrecondition,
                "server-template-de9e7412d863",
                &[("v0", ID.into()), ("v1", context.profile_name.into())],
            ));
        }
        Ok(())
    }

    async fn delete_profile(&self, tx: &mut Transaction<'_, Postgres>, schema: i64) -> Result<()> {
        sqlx::query("DELETE FROM warehouse_dispatch WHERE schema_id = $1")
            .bind(schema)
            .execute(&mut **tx)
            .await
            .map_err(database)?;
        Ok(())
    }
}
