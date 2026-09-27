use std::collections::BTreeSet;

use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use crate::auth::rbac::{self, action};
use crate::catalog::shared::table_source;

use super::documents::SourceEvidence;
use super::model::*;
use super::operation_model::*;

pub(super) async fn source(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    event: EventId,
    role: &str,
) -> Result<
    (
        Option<SourceEvidence>,
        Option<super::accounting::BusinessDate>,
    ),
    Status,
> {
    let snapshot: serde_json::Value = sqlx::query_scalar(
        "SELECT source_snapshot FROM inventory_events WHERE schema_id = $1 AND id = $2",
    )
    .bind(schema)
    .bind(event.0)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| {
        Status::not_found("Original inventory movement is unavailable in this profile")
    })?;
    let evidence: Option<SourceEvidence> = serde_json::from_value(
        snapshot
            .get("source")
            .cloned()
            .ok_or_else(|| Status::data_loss("Inventory movement has no source evidence"))?,
    )
    .map_err(crate::error::internal)?;
    if let Some(evidence) = &evidence {
        for record in std::iter::once(&evidence.line).chain(evidence.header.iter()) {
            rbac::authorize_catalogue_read_on(&mut **tx, role, record.source.table_id).await?;
            rbac::authorize_catalogue_on(&mut **tx, role, record.source.table_id, action::UPDATE)
                .await?;
            let source = table_source::load(&mut **tx, record.source.table_id).await?;
            if source.schema_id != schema {
                return Err(Status::data_loss(
                    "Correction source belongs to another profile",
                ));
            }
            let found: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT id FROM {} WHERE id = $1 AND {} AND deleted = FALSE FOR SHARE NOWAIT",
                source.physical_relation(),
                source.scope_predicate()
            )))
            .bind(record.source.row_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(super::operations::lock_error)?;
            if found.is_none() {
                return Err(Status::failed_precondition(
                    "Correction source is no longer available",
                ));
            }
        }
    }
    let date = serde_json::from_value(
        snapshot
            .get("accounting_date")
            .cloned()
            .unwrap_or(serde_json::Value::Null),
    )
    .map_err(crate::error::internal)?;
    Ok((evidence, date))
}

pub(super) fn revise(
    active: Option<i64>,
    events: &mut Vec<Event>,
    costs: &mut Vec<ReceiptCostRevision>,
    corrections: &[MovementCorrection],
) -> Result<Vec<PreparedCorrection>, Status> {
    let mut seen = BTreeSet::new();
    let mut result = Vec::new();
    for correction in corrections {
        if correction.event.0 <= 0 || !seen.insert(correction.event) {
            return Err(Status::invalid_argument(
                "Correct each existing movement only once in an operation",
            ));
        }
        if active != Some(correction.expected_calculation) {
            return Err(Status::failed_precondition(
                "Inventory changed since this correction was opened; reload the current movements",
            ));
        }
        let index = events.iter().position(|event| event.id == correction.event)
            .ok_or_else(|| Status::failed_precondition("Movement is not active in this item; it may already have been cancelled or corrected to another item"))?;
        let mut before = events[index].clone();
        if let Some(cost) = costs
            .iter()
            .rev()
            .find(|cost| cost.receipt == correction.event)
        {
            match &mut before.movement {
                Movement::Receipt { portions, .. } | Movement::Opening { portions, .. } => {
                    *portions = cost.portions.clone()
                }
                _ => {
                    return Err(Status::data_loss(
                        "Accepted receipt cost belongs to an outgoing movement",
                    ));
                }
            }
        }
        let after = match &correction.change {
            MovementChange::Void => None,
            MovementChange::AmendReceiptDetails { effective, location, .. } => {
                let mut after = before.clone();
                let Movement::Receipt { location: current, .. } = &mut after.movement else {
                    return Err(Status::invalid_argument("Receipt detail changes require an existing receipt"));
                };
                *current = *location;
                after.order.time = *effective;
                Some(after)
            },
            MovementChange::Replace { replacement } => {
                if replacement.replaces.is_some() || replacement.external_identity.is_some() {
                    return Err(Status::invalid_argument(
                        "A movement correction preserves its original identity",
                    ));
                }
                if std::mem::discriminant(&before.movement)
                    != std::mem::discriminant(&replacement.movement)
                {
                    return Err(Status::invalid_argument(
                        "A replacement must keep the movement kind; cancel a wrongly classified movement and add the correct one in the same operation",
                    ));
                }
                let mut movement = replacement.movement.clone();
                if let Movement::Opening {
                    acquisition_order, ..
                } = &mut movement
                {
                    acquisition_order.event = correction.event;
                }
                Some(Event {
                    id: correction.event,
                    order: EffectiveOrder {
                        time: replacement.effective,
                        sequence: replacement.sequence,
                        event: correction.event,
                    },
                    movement,
                })
            }
        };
        match &correction.change {
            MovementChange::AmendReceiptDetails { .. } => {}
            MovementChange::Replace { .. } | MovementChange::Void => {
                costs.retain(|cost| cost.receipt != correction.event);
            }
        }
        match &after {
            Some(after) => events[index] = after.clone(),
            None => {
                events.remove(index);
            }
        }
        result.push(PreparedCorrection {
            before,
            after,
            source: None,
            accounting_date: None,
        });
    }
    Ok(result)
}

pub(super) async fn persist(
    tx: &mut Transaction<'_, Postgres>,
    operation: super::calculation::Operation,
    plan: &PreparedPool,
    reason: &str,
) -> Result<(), Status> {
    for correction in plan.corrections.iter().flatten() {
        sqlx::query("INSERT INTO inventory_movement_revisions (schema_id, pool_id, event_id, operation_id, calculation_id, actor_id, reason, evidence) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)")
            .bind(operation.schema_id).bind(plan.pool_id).bind(correction.before.id.0)
            .bind(operation.id).bind(plan.calculation_id).bind(operation.actor_id).bind(reason)
            .bind(serde_json::to_value(correction).map_err(crate::error::internal)?)
            .execute(&mut **tx).await.map_err(crate::error::internal)?;
    }
    Ok(())
}

pub(super) async fn history(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    pool: i64,
    generation: i64,
) -> Result<Vec<(i64, i64, String, PreparedCorrection)>, Status> {
    let rows = sqlx::query("SELECT revision.operation_id, revision.calculation_id, revision.reason, revision.evidence
        FROM inventory_movement_revisions revision JOIN inventory_calculations calculation ON calculation.id = revision.calculation_id
        WHERE revision.schema_id = $1 AND revision.pool_id = $2 AND calculation.expected_generation <= $3
          AND calculation.state IN ('active', 'superseded') ORDER BY calculation.expected_generation, revision.id")
        .bind(schema).bind(pool).bind(generation).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    rows.into_iter()
        .map(|row| {
            Ok((
                row.try_get("operation_id")
                    .map_err(crate::error::internal)?,
                row.try_get("calculation_id")
                    .map_err(crate::error::internal)?,
                row.try_get("reason").map_err(crate::error::internal)?,
                serde_json::from_value(row.try_get("evidence").map_err(crate::error::internal)?)
                    .map_err(crate::error::internal)?,
            ))
        })
        .collect()
}
