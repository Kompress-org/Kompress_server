use serde::{Deserialize, Serialize};

use super::model::{
    CorrectionMode, CostPortion, EffectiveTime, Event, EventId, Location, Movement,
    ReceiptCostRevision,
};

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum OperationKind {
    AdoptPool,
    PostMovements,
    Opening,
    AcceptCosts,
    CorrectMovements,
}

impl OperationKind {
    pub fn storage(self) -> &'static str {
        match self {
            Self::AdoptPool => "adopt_pool",
            Self::PostMovements => "post_movements",
            Self::Opening => "opening",
            Self::AcceptCosts => "accept_costs",
            Self::CorrectMovements => "correct_movements",
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum OperationState {
    Preparing,
    Ready,
    Applied,
    Cancelled,
}

impl OperationState {
    pub fn parse(value: &str) -> Result<Self, tonic::Status> {
        match value {
            "preparing" => Ok(Self::Preparing),
            "ready" => Ok(Self::Ready),
            "applied" => Ok(Self::Applied),
            "cancelled" => Ok(Self::Cancelled),
            _ => Err(crate::i18n::status(
                tonic::Code::DataLoss,
                "server-35d4ffc6503b",
            )),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct EventDraft {
    pub reserved_id: Option<EventId>,
    pub replaces: Option<EventId>,
    pub effective: EffectiveTime,
    pub sequence: u64,
    pub movement: Movement,
    pub external_identity: Option<String>,
    pub accounting_date: Option<super::accounting::BusinessDate>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CostDraft {
    pub receipt: EventId,
    pub previous_revision: Option<i64>,
    pub portions: Vec<CostPortion>,
    pub reason: String,
    pub mode: CorrectionMode,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PoolChange {
    pub pool_id: i64,
    pub events: Vec<EventDraft>,
    pub costs: Vec<CostDraft>,
    pub corrections: Vec<MovementCorrection>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum MovementChange {
    AmendReceiptDetails {
        effective: EffectiveTime,
        location: Location,
        accounting_date: Option<super::accounting::BusinessDate>,
    },
    Replace {
        replacement: EventDraft,
    },
    Void,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MovementCorrection {
    pub event: EventId,
    pub expected_calculation: i64,
    pub change: MovementChange,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PreparedCorrection {
    pub before: Event,
    pub after: Option<Event>,
    pub source: Option<super::documents::SourceEvidence>,
    pub accounting_date: Option<super::accounting::BusinessDate>,
}

// Manual inputs are explicitly accepted in the pool's base unit and valuation
// currency. Document adapters must build and retain their own source evidence.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ManualRequest {
    pub kind: OperationKind,
    pub reason: String,
    pub pools: Vec<PoolChange>,
    pub accounting: Option<super::accounting::AccountingOptions>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PreparedEvent {
    pub replaces: Option<EventId>,
    pub event: Event,
    pub external_identity: Option<String>,
    pub accounting_date: Option<super::accounting::BusinessDate>,
    pub source: Option<super::documents::SourceEvidence>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PreparedPool {
    pub pool_id: i64,
    pub calculation_id: i64,
    pub dependency_fingerprint: String,
    pub events: Vec<PreparedEvent>,
    pub costs: Vec<ReceiptCostRevision>,
    pub accounting: Vec<super::accounting::PreparedObligation>,
    pub corrections: Option<Vec<PreparedCorrection>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PreparedOperation {
    pub document_accounting: Vec<super::accounting::DocumentAccountingChange>,
    pub format_version: u32,
    pub kind: OperationKind,
    pub reason: String,
    pub pools: Vec<PreparedPool>,
    pub accounting: Option<super::accounting::AccountingOptions>,
}

#[derive(Clone, Debug)]
pub(super) struct Preview {
    pub operation_id: i64,
    pub fingerprint: String,
    pub state: OperationState,
    pub prepared: PreparedOperation,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct AppliedPool {
    pub pool_id: i64,
    pub calculation_id: i64,
    pub generation: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct AppliedOperation {
    pub operation_id: i64,
    pub pools: Vec<AppliedPool>,
}
