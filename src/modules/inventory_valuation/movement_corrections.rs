use std::collections::BTreeSet;

use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use crate::auth::rbac;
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
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-1ce735c32f83"))?;
    let evidence: Option<SourceEvidence> = serde_json::from_value(
        snapshot
            .get("source")
            .cloned()
            .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-baff6a1d8fa0"))?,
    )
    .map_err(crate::error::internal)?;
    if let Some(evidence) = &evidence {
        for record in std::iter::once(&evidence.line).chain(evidence.header.iter()) {
            rbac::authorize_catalogue_read_on(&mut **tx, role, record.source.table_id).await?;
            let source = table_source::load(&mut **tx, record.source.table_id).await?;
            if source.schema_id != schema {
                return Err(crate::i18n::status(
                    tonic::Code::DataLoss,
                    "server-ea75624aafff",
                ));
            }
            crate::tables_data::read_source_record(
                &mut **tx,
                record.source.table_id,
                record.source.row_id,
                &[],
            )
            .await?;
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
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-de21fa6fa84e",
            ));
        }
        if active != Some(correction.expected_calculation) {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-42ee21039a44",
            ));
        }
        let index = events
            .iter()
            .position(|event| event.id == correction.event)
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::FailedPrecondition, "server-7532ebe70a82")
            })?;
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
                    return Err(crate::i18n::status(
                        tonic::Code::DataLoss,
                        "server-b9ed90704e9a",
                    ));
                }
            }
        }
        let after = match &correction.change {
            MovementChange::Void => None,
            MovementChange::AmendReceiptDetails {
                effective,
                location,
                ..
            } => {
                let mut after = before.clone();
                let Movement::Receipt {
                    location: current, ..
                } = &mut after.movement
                else {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-1e4b8b63ee17",
                    ));
                };
                *current = *location;
                after.order.time = *effective;
                Some(after)
            }
            MovementChange::Replace { replacement } => {
                if replacement.replaces.is_some() || replacement.external_identity.is_some() {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-a73a5a01a48f",
                    ));
                }
                if std::mem::discriminant(&before.movement)
                    != std::mem::discriminant(&replacement.movement)
                {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-8f7ed616422b",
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
