use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tonic::Status;

use crate::column_types::money::{IsoMoney, format_decimal};

use super::engine::{CALCULATION_POLICY_VERSION, replay};
use super::impact::{CorrectionImpact, CostSummary};
use super::model::*;

const FORMAT_VERSION: u32 = 1;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Inputs {
    format_version: u32,
    calculation_policy_version: u32,
    pool: Pool,
    events: Vec<Event>,
    cost_revisions: Vec<ReceiptCostRevision>,
}

impl Inputs {
    pub fn new(pool: Pool, events: Vec<Event>, cost_revisions: Vec<ReceiptCostRevision>) -> Self {
        Self {
            format_version: FORMAT_VERSION,
            calculation_policy_version: CALCULATION_POLICY_VERSION,
            pool,
            events,
            cost_revisions,
        }
    }

    pub fn pool(&self) -> &Pool {
        &self.pool
    }

    pub fn events(&self) -> &[Event] {
        &self.events
    }

    pub fn cost_revisions(&self) -> &[ReceiptCostRevision] {
        &self.cost_revisions
    }

    pub fn policy_version(&self) -> u32 {
        self.calculation_policy_version
    }

    fn require_supported(&self) -> Result<(), Status> {
        if self.format_version != FORMAT_VERSION {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-876553dd95b6",
            ));
        }
        if self.calculation_policy_version != CALCULATION_POLICY_VERSION {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-816e0f624bbb",
            ));
        }
        Ok(())
    }

    pub fn evaluate_attributed(&self) -> Result<ReplayResult, super::engine::ReplayFailure> {
        self.require_supported()
            .map_err(super::engine::ReplayFailure::from)?;
        super::engine::replay_attributed(&self.pool, &self.events, &self.cost_revisions)
    }

    pub fn evaluate(&self) -> Result<ReplayResult, Status> {
        self.require_supported()?;
        replay(&self.pool, &self.events, &self.cost_revisions)
    }

    pub fn at(&self, cutoff: EffectiveTime) -> Result<ReplayResult, Status> {
        self.require_supported()?;
        if !self.pool.cutover.same_precision(cutoff) || cutoff < self.pool.cutover {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-84474142f316",
            ));
        }
        let events = self
            .events
            .iter()
            .filter(|event| event.order.time <= cutoff)
            .cloned()
            .collect::<Vec<_>>();
        let ids = events.iter().map(|event| event.id).collect::<BTreeSet<_>>();
        let revisions = self
            .cost_revisions
            .iter()
            .filter(|revision| ids.contains(&revision.receipt))
            .cloned()
            .collect::<Vec<_>>();
        replay(&self.pool, &events, &revisions)
    }

    fn canonical_value(&self) -> Result<Value, Status> {
        let mut canonical = self.clone();
        canonical.events.sort_by_key(|event| event.order);
        // Stable grouping preserves the accepted chain within each receipt.
        canonical
            .cost_revisions
            .sort_by_key(|revision| revision.receipt);
        serde_json::to_value(canonical).map_err(crate::error::internal)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Evidence {
    format_version: u32,
    input_fingerprint: String,
    projection_fingerprint: String,
    projection: Value,
}

#[derive(Clone, Debug)]
pub(super) struct Snapshot {
    inputs: Inputs,
    evidence: Evidence,
}

impl Snapshot {
    pub fn calculate(inputs: Inputs) -> Result<(Self, ReplayResult), Status> {
        Self::calculate_attributed(inputs).map_err(|error| error.status)
    }

    pub fn calculate_attributed(
        inputs: Inputs,
    ) -> Result<(Self, ReplayResult), super::engine::ReplayFailure> {
        let result = inputs.evaluate_attributed()?;
        let projection = projection(&result);
        let evidence = Evidence {
            format_version: FORMAT_VERSION,
            input_fingerprint: fingerprint(&inputs.canonical_value()?)?,
            projection_fingerprint: fingerprint(&projection)?,
            projection,
        };
        Ok((Self { inputs, evidence }, result))
    }

    pub fn decode(inputs: Value, evidence: Value) -> Result<Self, Status> {
        let inputs: Inputs = serde_json::from_value(inputs).map_err(|error| {
            crate::i18n::status_args(
                tonic::Code::DataLoss,
                "server-template-d05633c97cc7",
                &[("detail0", format!("{}", error))],
            )
        })?;
        let evidence: Evidence = serde_json::from_value(evidence).map_err(|error| {
            crate::i18n::status_args(
                tonic::Code::DataLoss,
                "server-template-ed1e846e7acc",
                &[("detail0", format!("{}", error))],
            )
        })?;
        if inputs.format_version != FORMAT_VERSION {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-876553dd95b6",
            ));
        }
        if evidence.format_version != FORMAT_VERSION {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-22cde77c4811",
            ));
        }
        if fingerprint(&inputs.canonical_value()?)? != evidence.input_fingerprint {
            return Err(crate::i18n::status(
                tonic::Code::DataLoss,
                "server-33fbc35452eb",
            ));
        }
        if fingerprint(&evidence.projection)? != evidence.projection_fingerprint {
            return Err(crate::i18n::status(
                tonic::Code::DataLoss,
                "server-66a5daf706b9",
            ));
        }
        Ok(Self { inputs, evidence })
    }

    pub fn verify(&self) -> Result<ReplayResult, Status> {
        let result = self.inputs.evaluate()?;
        if projection(&result) != self.evidence.projection {
            return Err(crate::i18n::status(
                tonic::Code::DataLoss,
                "server-1c3beecb4e28",
            ));
        }
        Ok(result)
    }

    pub fn inputs(&self) -> &Inputs {
        &self.inputs
    }

    pub fn input_fingerprint(&self) -> &str {
        &self.evidence.input_fingerprint
    }

    pub fn saved_projection(&self) -> &Value {
        &self.evidence.projection
    }

    pub fn encode(&self) -> Result<(Value, Value), Status> {
        Ok((
            self.inputs.canonical_value()?,
            serde_json::to_value(&self.evidence).map_err(crate::error::internal)?,
        ))
    }
}

pub(super) fn fingerprint(value: &Value) -> Result<String, Status> {
    let mut canonical = value.clone();
    canonical.sort_all_objects();
    let bytes = serde_json::to_vec(&canonical).map_err(crate::error::internal)?;
    Ok(crate::digest::sha256_hex(&bytes))
}

fn amount(value: IsoMoney) -> Value {
    common::iso_money::serde::to_value(&value)
}

fn summary(value: &CostSummary) -> Value {
    json!({ "acquisition": amount(value.acquisition), "carrying": amount(value.carrying), "provisional": value.provisional })
}

pub(super) fn projection(result: &ReplayResult) -> Value {
    let layers = result.layers.iter().map(|layer| {
        let adjustments = layer.balance.remaining_adjustments().into_iter().map(|(event, delta)| {
            json!({ "event": event, "delta": amount(delta) })
        }).collect::<Vec<_>>();
        json!({ "id": layer.id, "receipt": layer.receipt, "order": layer.order,
            "available_from": layer.available_from, "finality": layer.finality,
            "quantity": format_decimal(&layer.balance.available()),
            "acquisition": amount(layer.balance.acquisition()), "carrying": amount(layer.balance.carrying()),
            "adjustments": adjustments })
    }).collect::<Vec<_>>();
    let outgoing = result.outgoing.values().map(|movement| {
        let allocations = movement.allocations.iter().map(|allocation| {
            let adjustments = allocation.adjustments.iter().map(|(event, delta)| {
                json!({ "event": event, "delta": amount(*delta) })
            }).collect::<Vec<_>>();
            json!({ "layer": allocation.layer, "receipt": allocation.receipt, "finality": allocation.finality,
                "quantity": format_decimal(&allocation.quantity), "acquisition": amount(allocation.acquisition),
                "carrying": amount(allocation.carrying), "adjustments": adjustments })
        }).collect::<Vec<_>>();
        json!({ "event": movement.event, "kind": movement.kind, "allocations": allocations,
            "acquisition": amount(movement.acquisition), "carrying": amount(movement.carrying), "provisional": movement.provisional })
    }).collect::<Vec<_>>();
    let physical = result.physical.iter().map(|(location, quantity)| {
        json!({ "location": location, "quantity": format_decimal(&quantity) })
    }).collect::<Vec<_>>();
    let revisions = result
        .accepted_cost_revisions
        .iter()
        .map(|(receipt, revision)| json!({ "receipt": receipt, "revision": revision }))
        .collect::<Vec<_>>();
    let quantity_effects = result
        .quantity_effects
        .iter()
        .map(|(event, effects)| {
            let effects = effects.iter().map(|(location, quantity)| {
            json!({ "location": location, "quantity": format_decimal(&quantity) })
        }).collect::<Vec<_>>();
            json!({ "event": event, "effects": effects })
        })
        .collect::<Vec<_>>();
    let value_effects = result.value_effects.iter().map(|(event, effect)| {
        json!({ "event": event, "acquisition": amount(effect.acquisition), "carrying": amount(effect.carrying), "provisional": effect.provisional })
    }).collect::<Vec<_>>();
    let adjustments = result
        .adjustments
        .iter()
        .map(|adjustment| {
            let layers = adjustment
                .layers
                .iter()
                .map(|layer| json!({ "layer": layer.layer, "delta": amount(layer.delta) }))
                .collect::<Vec<_>>();
            json!({ "event": adjustment.event, "reverses": adjustment.reverses, "layers": layers })
        })
        .collect::<Vec<_>>();
    json!({ "pool": result.pool, "layers": layers, "outgoing": outgoing, "physical": physical,
        "acquisition": amount(result.acquisition), "carrying": amount(result.carrying), "provisional": result.provisional,
        "accepted_cost_revisions": revisions, "adjustments": adjustments, "quantity_effects": quantity_effects, "value_effects": value_effects })
}

pub(super) fn impact_projection(impact: &CorrectionImpact) -> Value {
    let movements = impact.movements.iter().map(|movement| {
        json!({ "event": movement.event, "before": movement.before.as_ref().map(summary),
            "after": movement.after.as_ref().map(summary), "acquisition_delta": amount(movement.acquisition_delta),
            "carrying_delta": amount(movement.carrying_delta), "allocation_changed": movement.allocation_changed })
    }).collect::<Vec<_>>();
    let physical = impact.physical.iter().map(|location| {
        json!({ "location": location.location, "before": format_decimal(&location.before),
            "after": format_decimal(&location.after), "delta": format_decimal(&location.delta) })
    }).collect::<Vec<_>>();
    json!({ "movements": movements, "physical": physical, "remaining_before": summary(&impact.remaining_before),
        "remaining_after": summary(&impact.remaining_after), "remaining_acquisition_delta": amount(impact.remaining_acquisition_delta),
        "remaining_carrying_delta": amount(impact.remaining_carrying_delta) })
}
