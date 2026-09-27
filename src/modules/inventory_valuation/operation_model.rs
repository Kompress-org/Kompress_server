use serde::{Deserialize, Serialize};

use super::model::{
    CorrectionMode, CostPortion, EffectiveTime, Event, EventId, Movement, ReceiptCostRevision,
};

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum OperationKind {
    AdoptPool,
    PostMovements,
    Opening,
    AcceptCosts,
}

impl OperationKind {
    pub fn storage(self) -> &'static str {
        match self {
            Self::AdoptPool => "adopt_pool",
            Self::PostMovements => "post_movements",
            Self::Opening => "opening",
            Self::AcceptCosts => "accept_costs",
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
            _ => Err(tonic::Status::data_loss(
                "Unknown inventory operation state",
            )),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct EventDraft {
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
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PreparedOperation {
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
