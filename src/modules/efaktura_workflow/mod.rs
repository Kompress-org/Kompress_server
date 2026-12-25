mod accounts;
mod actions;
mod booking;
mod documents;
mod draft;
mod firms;
mod invoice;
mod prepare;
mod receive;
mod starter;
use actions::*;
mod blueprint;
pub mod grpc;
mod setup;
use crate::capabilities::contracts::*;
use crate::record_mapping::*;
use common::proto::kompress::efaktura_workflow as api;
use sqlx::{Postgres, Transaction};

const ID: &str = "efaktura_workflow";
#[derive(Clone, Copy)]
pub(crate) struct WorkflowCapability;
impl Capability for WorkflowCapability {
    type DefinitionState = ();
    type WriteState = ();
    type WriteOutput = ();
    type RowOptions = ();
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();
    type ProfileBlueprint = Self;
    fn id(&self) -> &'static str {
        ID
    }
    fn table_group(&self) -> TableGroup {
        TableGroup::new(
            ID,
            "Invoices and orders",
            &[
                ("sk", "Faktúry a zákazky"),
                ("cs", "Faktury a zakázky"),
                ("hu", "Számlák és megrendelések"),
            ],
        )
    }
    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!("./migrations/modules/efaktura_workflow"))
    }
    fn profile_blueprint(&self) -> Option<Self> {
        Some(*self)
    }
    async fn validate_deactivation(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        ctx: ModuleContext<'_>,
    ) -> Result<()> {
        blueprint::release(tx, ctx.schema_id).await
    }
    async fn enabled(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        ctx: ModuleContext<'_>,
    ) -> Result<()> {
        blueprint::restore(tx, ctx).await
    }
    async fn profile_copy(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: ProfileCopyPhase,
        ctx: &ProfileCopyContext<'_>,
    ) -> Result<()> {
        if phase == ProfileCopyPhase::AfterScripts {
            blueprint::copy_settings(tx, ctx).await?;
        }
        Ok(())
    }
    async fn delete_profile(&self, tx: &mut Transaction<'_, Postgres>, id: i64) -> Result<()> {
        sqlx::query("DELETE FROM workflow_settings WHERE schema_id=$1")
            .bind(id)
            .execute(&mut **tx)
            .await
            .map_err(crate::error::database)?;
        Ok(())
    }
    async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        ctx: &RowContext<'_, ()>,
    ) -> Result<Option<()>> {
        if phase != RowPhase::AfterWrite || ctx.mutation == RowMutation::Delete {
            return Ok(None);
        }
        let fields: &[&str] = match ctx.table.table_name {
            "workflow_documents" => &["Sent", "Received"],
            "workflow_bookings" => &["Sent", "Received", "Payment"],
            "workflow_firms" => &["Our firm"],
            "workflow_orders" => &["Final"],
            _ => return Ok(None),
        };
        let cols = crate::catalog::shared::column_mapping::load_table_column_mappings(
            &mut **tx,
            ctx.table.table_definition_id,
            &[],
        )
        .await
        .map_err(crate::error::database)?;
        let names = crate::catalog::shared::row_data::ColumnNames::from_mappings(&cols)?;
        let names = fields
            .iter()
            .map(|k| {
                names
                    .physical(k)
                    .map(crate::catalog::shared::schema_qualifier::quote_identifier)
            })
            .collect::<Result<Vec<_>>>()?;
        let condition = if names.len() == 1 {
            format!("{} <> 1", names[0])
        } else {
            format!("num_nonnulls({}) <> 1", names.join(","))
        };
        let sql = format!(
            "SELECT EXISTS (SELECT 1 FROM {} WHERE id=$1 AND {condition})",
            ctx.table.qualified_table
        );
        if sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(sql))
            .bind(ctx.record_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::database)?
        {
            return Err(invalid());
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests;
