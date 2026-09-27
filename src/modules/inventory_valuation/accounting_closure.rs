use jiff_sqlx::ToSqlx;
use jiff::civil::Date;
use serde_json::Value;
use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::accounting::PreparedObligation;
use super::configuration::Settings;
use super::configuration_model::ProvisionalClosure;
use super::operation_model::PreparedOperation;

// Accounting holds its exclusive period lock. Every enabled inventory apply
// takes the shared period lock before creating even deferred obligations.
pub(crate) async fn guard_accounting_close(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    cutoff: Date,
) -> Result<(), Status> {
    let registered: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM table_definitions WHERE schema_id = $1 AND table_name = 'inventory_settings' AND deleted = FALSE)")
        .bind(schema_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if !registered {
        return Ok(());
    }
    let configured: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM inventory_settings WHERE schema_id = $1 AND deleted = FALSE)",
    )
    .bind(schema_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if !configured {
        return Ok(());
    }
    let settings = Settings::load(&mut **tx, schema_id).await?;
    if !settings.accounting_enabled {
        return Ok(());
    }
    let pending: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM inventory_accounting_obligations WHERE schema_id = $1 AND state = 'pending' AND recognition_date <= $2)")
        .bind(schema_id).bind(cutoff.to_sqlx()).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if pending {
        return Err(Status::failed_precondition(
            "Inventory has pending accounting obligations through this period; recognize them before closing",
        ));
    }
    let previews: Vec<Value> = sqlx::query_scalar("SELECT prepared FROM inventory_operations WHERE schema_id = $1 AND state = 'ready' AND prepared IS NOT NULL ORDER BY id")
        .bind(schema_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    for preview in previews {
        let operation: PreparedOperation = serde_json::from_value(preview).map_err(|error| {
            Status::data_loss(format!("Invalid pending inventory operation: {error}"))
        })?;
        if operation
            .pools
            .iter()
            .flat_map(|pool| &pool.accounting)
            .any(|obligation| obligation.business_date.0 <= cutoff)
        {
            return Err(Status::failed_precondition(
                "Inventory has an unapplied operation affecting this period; resolve its preview before closing",
            ));
        }
    }
    if settings.provisional_closure == ProvisionalClosure::Block {
        let latest: Vec<Value> = sqlx::query_scalar("SELECT DISTINCT ON (event_id, effect) evidence FROM inventory_accounting_obligations WHERE schema_id = $1 ORDER BY event_id, effect, id DESC")
            .bind(schema_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
        for evidence in latest {
            let obligation: PreparedObligation =
                serde_json::from_value(evidence).map_err(|error| {
                    Status::data_loss(format!("Invalid inventory accounting evidence: {error}"))
                })?;
            if obligation.business_date.0 <= cutoff
                && obligation
                    .change
                    .after
                    .is_some_and(|effect| effect.provisional)
            {
                return Err(Status::failed_precondition(
                    "Inventory costs remain provisional through this period; finalize them or select the explicit disclosure closure policy",
                ));
            }
        }
    }
    Ok(())
}
