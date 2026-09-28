use std::collections::{BTreeMap, BTreeSet};

use rust_decimal::Decimal;
use serde_json::{Value, json};
use sqlx::{Acquire, Postgres, Row, Transaction};
use tonic::Status;

use crate::column_types::money_calculation::rational;
use crate::column_types::stored_decimal;
use crate::quantity_ledger::{
    PostQuantityEntry, QuantityChange, QuantityOwner, QuantityType, ledger,
};

use super::allocation::{add, subtract};
use super::calculation::{self, Calculation, Operation};
use super::model::{EventId, Movement, OpeningMode, ReplayResult};
use super::quantity_target::{self, Target};
use super::snapshot::Inputs;

// Only this module can construct a permit. It binds one exact ledger delta to
// the locked calculation and expected balance; it is never an API option.
enum LedgerWritePhase { SourceReconciliation, Valuation }

pub(crate) struct LedgerPermit {
    phase: LedgerWritePhase,
    schema_id: i64,
    target_id: i64,
    entry: PostQuantityEntry,
    expected_balance: Decimal,
}

pub(crate) async fn source_quantity_permit(
    tx: &mut Transaction<'_, Postgres>, entry: &PostQuantityEntry,
) -> Result<Option<(LedgerPermit, Decimal)>, Status> {
    let owner: Option<(i64, i16, i64)> = sqlx::query_as(
        "SELECT owner.schema_id, owner.owner_kind, owner.owner_id FROM quantity_ledger_owners owner JOIN schemas profile ON profile.id = owner.schema_id WHERE profile.name = $1 AND owner.name = $2",
    ).bind(&entry.profile_name).bind(&entry.name).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    let Some((schema_id, kind, target_id)) = owner else { return Ok(None); };
    QuantityOwner::from_code(kind)?;
    super::configuration::lock(tx, schema_id).await?;
    let current = ledger::lock_current_quantity_in_transaction(tx, &entry.profile_name, &entry.name).await?;
    let before = current.map_or(Decimal::ZERO, |entry| entry.balance);
    Ok(Some((LedgerPermit { phase: LedgerWritePhase::SourceReconciliation, schema_id, target_id, entry: entry.clone(), expected_balance: before }, before)))
}

pub(crate) async fn authorize_ledger_change(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    entry: &PostQuantityEntry,
    previous_balance: Decimal,
    permit: Option<&LedgerPermit>,
) -> Result<(), Status> {
    let owner: Option<(i16, i64)> = sqlx::query_as(
        "SELECT owner_kind, owner_id FROM quantity_ledger_owners WHERE schema_id = $1 AND name = $2",
    )
    .bind(schema_id)
    .bind(&entry.name)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let target = owner
        .map(|(kind, id)| QuantityOwner::from_code(kind).map(|owner| (owner, id)))
        .transpose()?;
    match (target, permit) {
        (None, None) => Ok(()),
        (Some((QuantityOwner::InventoryValuation, target_id)), Some(permit))
            if permit.schema_id == schema_id
                && permit.target_id == target_id
                && permit.entry == *entry
                && permit.expected_balance == previous_balance =>
        {
            let balance = match entry.change {
                QuantityChange::Add(amount) => add(previous_balance, amount)?,
                QuantityChange::Subtract(amount) => subtract(previous_balance, amount)?,
            };
            if entry.quantity_type == QuantityType::Money || (matches!(permit.phase, LedgerWritePhase::Valuation) && balance < Decimal::ZERO) {
                return Err(Status::failed_precondition(
                    "Managed physical stock cannot become negative or use a money ledger",
                ));
            }
            Ok(())
        }
        _ => Err(Status::failed_precondition(
            "This stock change needs source facts for valuation; use the contributing document or an inventory operation",
        )),
    }
}

#[derive(Debug)]
pub(super) struct AppliedQuantities {
    pub calculation_id: i64,
    pub contribution_ids: Vec<i64>,
}

struct TargetChange {
    expected: Decimal,
    after: Decimal,
    delta: Decimal,
    evidence: Value,
    event: Option<EventId>,
}

fn change_for(
    target: &Target,
    calculation: &Calculation,
    before: &ReplayResult,
    after: &ReplayResult,
) -> Result<TargetChange, Status> {
    let first = target.adoption_calculation_id.is_none()
        || target.adoption_calculation_id == Some(calculation.id);
    let mut adopted = Decimal::ZERO;
    let mut opening_events = Vec::new();
    for event in calculation.snapshot.inputs().events() {
        if let Movement::Opening {
            location,
            portions,
            mode: OpeningMode::AttachExistingQuantity,
            ..
        } = &event.movement
        {
            if *location == target.location && !before.quantity_effects.contains_key(&event.id) {
                for portion in portions {
                    adopted = add(adopted, portion.quantity)?;
                }
                opening_events.push(event.id);
            }
        }
    }
    if !adopted.is_zero() && (!first || target.mode != OpeningMode::AttachExistingQuantity) {
        return Err(Status::failed_precondition(
            "Attach-existing opening stock requires its unapplied adopted quantity target",
        ));
    }
    if first && adopted != target.adopted {
        return Err(Status::failed_precondition(
            "Opening valuation quantity does not match the quantity accepted during adoption",
        ));
    }
    let before_quantity = before
        .physical
        .get(&target.location)
        .copied()
        .unwrap_or_default();
    if first && !before_quantity.is_zero() {
        return Err(Status::failed_precondition(
            "An existing valued stock location cannot adopt another quantity target",
        ));
    }
    let expected = add(before_quantity, adopted)?;
    let after_quantity = after
        .physical
        .get(&target.location)
        .copied()
        .unwrap_or_default();
    let delta = subtract(after_quantity, expected)?;
    let mut event_changes = Vec::new();
    let mut event_ids = Vec::new();
    let mut total = rational(Decimal::ZERO);
    for event in before
        .quantity_effects
        .keys()
        .chain(after.quantity_effects.keys())
        .copied()
        .collect::<BTreeSet<_>>()
    {
        let old = before
            .quantity_effects
            .get(&event)
            .and_then(|effects| effects.get(&target.location))
            .copied()
            .unwrap_or_default();
        let new = after
            .quantity_effects
            .get(&event)
            .and_then(|effects| effects.get(&target.location))
            .copied()
            .unwrap_or_default();
        let change = subtract(new, old)?;
        if !change.is_zero() {
            total += rational(change);
            event_ids.push(event);
            event_changes
                .push(json!({ "event": event, "quantity": change.normalize().to_string() }));
        }
    }
    if total - rational(adopted) != rational(delta) {
        return Err(Status::data_loss(
            "Inventory event quantities do not reconcile to the ledger change",
        ));
    }
    Ok(TargetChange {
        expected,
        after: after_quantity,
        delta,
        evidence: json!({ "location": target.location, "before": expected.normalize().to_string(), "after": after_quantity.normalize().to_string(),
            "event_changes": event_changes, "attached_quantity": adopted.normalize().to_string(), "opening_events": opening_events }),
        event: if event_ids.len() == 1 {
            Some(event_ids[0])
        } else {
            None
        },
    })
}

pub(super) async fn apply(
    tx: &mut Transaction<'_, Postgres>,
    operation: Operation,
    calculation: &Calculation,
) -> Result<AppliedQuantities, Status> {
    let mut savepoint = tx.begin().await.map_err(crate::error::internal)?;
    let applied = apply_inner(&mut savepoint, operation, calculation, None).await?;
    savepoint.commit().await.map_err(crate::error::internal)?;
    Ok(applied)
}

pub(super) async fn apply_reconciled(
    tx: &mut Transaction<'_, Postgres>, operation: Operation, calculation: &Calculation,
    reconciliation: &mut crate::quantity_ledger::Reconciliation,
) -> Result<AppliedQuantities, Status> {
    apply_inner(tx, operation, calculation, Some(reconciliation)).await
}

async fn apply_inner(
    tx: &mut Transaction<'_, Postgres>,
    operation: Operation,
    calculation: &Calculation,
    mut reconciliation: Option<&mut crate::quantity_ledger::Reconciliation>,
) -> Result<AppliedQuantities, Status> {
    let setup = calculation.snapshot.inputs().pool();
    if setup.profile_id != operation.schema_id || calculation.operation_id != operation.id {
        return Err(Status::invalid_argument(
            "Inventory quantity operation does not match its calculation",
        ));
    }
    calculation::check_preview_current(tx, calculation).await?;
    let profile: Option<String> = sqlx::query_scalar(
        "SELECT profile.name FROM inventory_operations operation JOIN schemas profile ON profile.id = operation.schema_id
         WHERE operation.schema_id = $1 AND operation.id = $2 AND operation.actor_id = $3",
    ).bind(operation.schema_id).bind(operation.id).bind(operation.actor_id).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    let profile = profile.ok_or_else(|| {
        Status::not_found("Inventory operation not found for this actor and profile")
    })?;
    let before = match calculation.previous_id {
        Some(id) => calculation::load(&mut **tx, operation.schema_id, calculation.pool_id, id)
            .await?
            .snapshot
            .verify()?,
        None => Inputs::new(setup.clone(), vec![], vec![]).evaluate()?,
    };
    let after = calculation.snapshot.verify()?;
    let event_ids = before
        .quantity_effects
        .keys()
        .chain(after.quantity_effects.keys())
        .map(|event| event.0)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let retained_events: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM inventory_events WHERE schema_id = $1 AND pool_id = $2 AND id = ANY($3)",
    ).bind(operation.schema_id).bind(calculation.pool_id).bind(&event_ids).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if usize::try_from(retained_events).ok() != Some(event_ids.len()) {
        return Err(Status::failed_precondition(
            "Persist the accepted inventory events before applying their quantity effects",
        ));
    }
    let mut targets = quantity_target::load(tx, operation.schema_id, calculation.pool_id).await?;
    let locations = targets
        .iter()
        .map(|target| target.location)
        .collect::<BTreeSet<_>>();
    if locations.len() != targets.len()
        || before
            .physical
            .keys()
            .chain(after.physical.keys())
            .any(|location| !locations.contains(location))
    {
        return Err(Status::failed_precondition(
            "Every physical stock location, including transit, needs one adopted quantity target",
        ));
    }
    targets.sort_by_key(|target| {
        target
            .projection
            .as_ref()
            .map(|column| (column.identity.row, column.identity.column_id))
    });
    let mut projected = BTreeMap::new();
    for target in &targets {
        if target.projection.is_none() && target.unit != setup.unit {
            return Err(Status::failed_precondition(
                "Inventory quantity target base unit differs from its pool",
            ));
        }
        if let Some(column) = &target.projection {
            projected.insert(target.id, column.lock(tx).await?);
        }
    }
    targets.sort_by(|left, right| left.ledger_name.cmp(&right.ledger_name));
    let mut contribution_ids = Vec::new();
    for target in targets {
        let mut change = change_for(&target, calculation, &before, &after)?;
        let reconciled = match reconciliation.as_deref_mut() {
            Some(reconciliation) => reconciliation.consume(&target.ledger_name, change.expected, change.after)?,
            None => None,
        };
        if let Some(reconciled) = &reconciled {
            change.evidence["source_contributions"] = serde_json::to_value(reconciled).map_err(crate::error::internal)?;
        }
        let expected_ledger = if reconciled.is_some() { change.after } else { change.expected };
        let current =
            ledger::lock_current_quantity_in_transaction(tx, &profile, &target.ledger_name).await?;
        let prior = sqlx::query(
            "SELECT id, signed_quantity, evidence FROM inventory_quantity_contributions
             WHERE schema_id = $1 AND calculation_id = $2 AND target_id = $3",
        )
        .bind(operation.schema_id)
        .bind(calculation.id)
        .bind(target.id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if let Some(prior) = prior {
            if stored_decimal::read(&prior, "signed_quantity").map_err(crate::error::internal)?
                != change.delta
                || prior
                    .try_get::<Value, _>("evidence")
                    .map_err(crate::error::internal)?
                    != change.evidence
            {
                return Err(Status::data_loss(
                    "Inventory quantity retry does not match its retained contribution",
                ));
            }
            quantity_target::check_balance(
                current.as_ref(),
                target.quantity_type,
                &target.unit,
                change.after,
            )?;
            if projected
                .get(&target.id)
                .is_some_and(|quantity| *quantity != change.after)
            {
                return Err(Status::failed_precondition(
                    "Inventory quantity column differs from its posted ledger balance",
                ));
            }
            contribution_ids.push(prior.try_get("id").map_err(crate::error::internal)?);
            continue;
        }
        quantity_target::check_balance(
            current.as_ref(),
            target.quantity_type,
            &target.unit,
            expected_ledger,
        )?;
        if target.quantity_type == QuantityType::Integer && !change.after.fract().is_zero() {
            return Err(Status::invalid_argument(
                "Fractional stock cannot be projected into an integer quantity column",
            ));
        }
        if projected
            .get(&target.id)
            .is_some_and(|quantity| *quantity != expected_ledger)
        {
            return Err(Status::failed_precondition(
                "Inventory quantity column differs from the expected ledger balance",
            ));
        }
        let ledger_entry_id = if let Some(reconciled) = reconciled {
            reconciled.entries.last().copied()
        } else if change.delta.is_zero() {
            None
        } else {
            let entry = PostQuantityEntry {
                profile_name: profile.clone(),
                name: target.ledger_name.clone(),
                quantity_type: target.quantity_type,
                unit: target.unit.clone(),
                change: if change.delta > Decimal::ZERO {
                    QuantityChange::Add(change.delta)
                } else {
                    QuantityChange::Subtract(subtract(Decimal::ZERO, change.delta)?)
                },
            };
            let permit = LedgerPermit {
                phase: LedgerWritePhase::Valuation,
                schema_id: operation.schema_id,
                target_id: target.id,
                entry: entry.clone(),
                expected_balance: change.expected,
            };
            let posted = if let Some(column) = &target.projection {
                column.reconcile(tx, &target.unit, change.delta, &permit).await?
                    .ok_or_else(|| Status::data_loss("A nonzero stock contribution was not posted"))?
            } else {
                ledger::post_inventory_quantity_in_transaction(tx, entry, &permit).await?
            };
            if posted.balance != change.after {
                return Err(Status::data_loss(
                    "Posted quantity does not match the calculated inventory result",
                ));
            }
            Some(posted.id)
        };
        // The calculation retains all changed event deltas. The direct event FK
        // is populated only when a single already-persisted event caused them.
        let event_id = if let Some(event) = change.event {
            sqlx::query_scalar::<_, i64>(
                "SELECT id FROM inventory_events WHERE schema_id = $1 AND pool_id = $2 AND id = $3",
            )
            .bind(operation.schema_id)
            .bind(calculation.pool_id)
            .bind(event.0)
            .fetch_optional(&mut **tx)
            .await
            .map_err(crate::error::internal)?
        } else {
            None
        };
        if change.event.is_some() && event_id.is_none() {
            return Err(Status::data_loss(
                "Inventory quantity contribution references a missing retained event",
            ));
        }
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO inventory_quantity_contributions (schema_id, operation_id, target_id, calculation_id, event_id, ledger_entry_id, signed_quantity, evidence)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING id",
        ).bind(operation.schema_id).bind(operation.id).bind(target.id).bind(calculation.id).bind(event_id).bind(ledger_entry_id).bind(change.delta).bind(change.evidence)
            .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        sqlx::query("UPDATE inventory_quantity_targets SET adoption_calculation_id = COALESCE(adoption_calculation_id, $1) WHERE schema_id = $2 AND id = $3")
            .bind(calculation.id).bind(operation.schema_id).bind(target.id).execute(&mut **tx).await.map_err(crate::error::internal)?;
        contribution_ids.push(id);
    }
    Ok(AppliedQuantities {
        calculation_id: calculation.id,
        contribution_ids,
    })
}
