use std::collections::BTreeMap;

use jiff::{Timestamp, civil::Date};
use rust_decimal::Decimal;
use rusty_money::iso;
use serde::{Deserialize, Serialize};

use crate::column_types::money::IsoMoney;

use super::snapshot_codec::{currency, date, instant};
use common::{decimal::serde as decimal, iso_money::serde as money};

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(transparent)]
pub(super) struct EventId(pub i64);

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
pub(crate) struct RecordIdentity {
    pub table_id: i64,
    pub row_id: i64,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub(super) enum Location {
    Unlocated,
    Site(RecordIdentity),
    InTransit(EventId),
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub(super) enum EffectiveTime {
    #[serde(with = "date")]
    Date(Date),
    #[serde(with = "instant")]
    Instant(Timestamp),
}

impl EffectiveTime {
    pub fn same_precision(self, other: Self) -> bool {
        matches!(
            (self, other),
            (Self::Date(_), Self::Date(_)) | (Self::Instant(_), Self::Instant(_))
        )
    }
}

impl std::fmt::Display for EffectiveTime {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Date(date) => write!(formatter, "{date}"),
            Self::Instant(instant) => write!(formatter, "{instant}"),
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
pub(super) struct EffectiveOrder {
    pub time: EffectiveTime,
    pub sequence: u64,
    pub event: EventId,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub(super) enum CostFinality {
    Provisional {
        reason: String,
        #[serde(with = "date")]
        estimated_on: Date,
    },
    Final,
}

impl CostFinality {
    pub fn is_provisional(&self) -> bool {
        matches!(self, Self::Provisional { .. })
    }
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum PostingState {
    Draft,
    Posted,
    Reversed,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum CalculationState {
    Preparing,
    Ready,
    Active,
    Superseded,
    Failed,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum AccountingState {
    Disabled,
    Pending,
    Posted,
    CorrectionRequired,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum CorrectionMode {
    RestateHistory,
    ReverseMovement,
    CorrectOpening,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum OpeningMode {
    CreateQuantity,
    AttachExistingQuantity,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum OutgoingKind {
    Delivery,
    Scrap,
    CountShortage,
    SupplierReturn,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum SupplierReturnPolicy {
    OriginalReceiptAvailableCost,
    PoolFifo,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum AllocationBasis {
    Quantity,
    CarryingValue,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub(super) enum ValueTarget {
    Pool,
    Receipt(EventId),
}

#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub(super) enum ValueAdjustment {
    Change {
        target: ValueTarget,
        #[serde(with = "money")]
        delta: IsoMoney,
        basis: AllocationBasis,
    },
    WriteDown {
        target: ValueTarget,
        #[serde(with = "money")]
        amount: IsoMoney,
    },
    ReverseWriteDown {
        original: EventId,
        #[serde(with = "money")]
        amount: IsoMoney,
    },
}

#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(deny_unknown_fields)]
pub(super) struct CostPortion {
    #[serde(with = "decimal")]
    pub quantity: Decimal,
    #[serde(with = "money")]
    pub total: IsoMoney,
    pub finality: CostFinality,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub(super) enum Movement {
    ValueAdjustment {
        adjustment: ValueAdjustment,
        reason: String,
    },
    Receipt {
        location: Location,
        portions: Vec<CostPortion>,
    },
    Opening {
        location: Location,
        portions: Vec<CostPortion>,
        acquisition_order: EffectiveOrder,
        mode: OpeningMode,
    },
    Issue {
        location: Location,
        #[serde(with = "decimal")]
        quantity: Decimal,
        kind: OutgoingKind,
    },
    CustomerReturn {
        location: Location,
        #[serde(with = "decimal")]
        quantity: Decimal,
        issue: EventId,
    },
    SupplierReturn {
        location: Location,
        #[serde(with = "decimal")]
        quantity: Decimal,
        receipt: EventId,
        policy: SupplierReturnPolicy,
    },
    Transfer {
        from: Location,
        to: Location,
        #[serde(with = "decimal")]
        quantity: Decimal,
    },
    Dispatch {
        from: Location,
        to: Location,
        #[serde(with = "decimal")]
        quantity: Decimal,
    },
    Arrival {
        dispatch: EventId,
        #[serde(with = "decimal")]
        quantity: Decimal,
    },
    StockCount {
        location: Location,
        #[serde(with = "decimal")]
        counted: Decimal,
        surplus: Option<CostPortion>,
    },
}

#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(deny_unknown_fields)]
pub(super) struct Event {
    pub id: EventId,
    pub order: EffectiveOrder,
    pub movement: Movement,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(deny_unknown_fields)]
pub(super) struct ReceiptCostRevision {
    pub id: i64,
    pub receipt: EventId,
    pub previous_revision: Option<i64>,
    pub portions: Vec<CostPortion>,
    pub reason: String,
    pub mode: CorrectionMode,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Pool {
    pub profile_id: i64,
    pub item: RecordIdentity,
    pub unit: String,
    #[serde(with = "currency")]
    pub currency: &'static iso::Currency,
    pub cutover: EffectiveTime,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
pub(super) struct LayerId {
    pub incoming: EventId,
    pub portion: u32,
}

#[derive(Clone, Debug)]
pub(super) struct Layer {
    pub id: LayerId,
    pub receipt: EventId,
    pub order: EffectiveOrder,
    pub available_from: EffectiveOrder,
    pub finality: CostFinality,
    pub balance: super::allocation::CostBalance,
}

#[derive(Clone, Debug)]
pub(super) struct Allocation {
    pub layer: LayerId,
    pub receipt: EventId,
    pub finality: CostFinality,
    pub quantity: Decimal,
    pub acquisition: IsoMoney,
    pub carrying: IsoMoney,
    pub adjustments: BTreeMap<EventId, IsoMoney>,
}

#[derive(Clone, Debug)]
pub(super) struct LayerAdjustment {
    pub layer: LayerId,
    pub delta: IsoMoney,
}

#[derive(Clone, Debug)]
pub(super) struct AdjustmentResult {
    pub event: EventId,
    pub reverses: Option<EventId>,
    pub layers: Vec<LayerAdjustment>,
}

#[derive(Clone, Debug)]
pub(super) struct MovementCost {
    pub event: EventId,
    pub kind: OutgoingKind,
    pub allocations: Vec<Allocation>,
    pub acquisition: IsoMoney,
    pub carrying: IsoMoney,
    pub provisional: bool,
}

#[derive(Clone, Debug)]
pub(super) struct ValueEffect {
    pub acquisition: IsoMoney,
    pub carrying: IsoMoney,
    pub provisional: bool,
}

#[derive(Clone, Debug)]
pub(super) struct ReplayResult {
    pub pool: Pool,
    pub layers: Vec<Layer>,
    pub outgoing: BTreeMap<EventId, MovementCost>,
    pub physical: BTreeMap<Location, Decimal>,
    pub quantity_effects: BTreeMap<EventId, BTreeMap<Location, Decimal>>,
    pub value_effects: BTreeMap<EventId, ValueEffect>,
    pub acquisition: IsoMoney,
    pub carrying: IsoMoney,
    pub provisional: bool,
    pub accepted_cost_revisions: BTreeMap<EventId, i64>,
    pub adjustments: Vec<AdjustmentResult>,
}
