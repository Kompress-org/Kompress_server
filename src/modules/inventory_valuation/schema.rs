use common::field_type::{FieldType, InventoryField};
use crate::capabilities::contracts::IntrinsicOptions;
use crate::column_types::registry::ColumnTypeSpec;
use crate::column_types::storage::Storage;

use super::configuration_model::*;

pub(super) const COLUMN_TYPES: &[ColumnTypeSpec] = &[
    ColumnTypeSpec::generated(FieldType::Inventory(InventoryField::CostingPolicy)),
    ColumnTypeSpec::generated(FieldType::Inventory(InventoryField::TemporalPrecision)),
    ColumnTypeSpec::generated(FieldType::Inventory(InventoryField::ProvisionalClosure)),
    ColumnTypeSpec::generated(FieldType::Inventory(InventoryField::ClosedPeriodTreatment)),
    ColumnTypeSpec::generated(FieldType::Inventory(InventoryField::PostingTrigger)),
    ColumnTypeSpec::generated(FieldType::Inventory(InventoryField::AmountSemantics)),
    ColumnTypeSpec::generated(FieldType::Inventory(InventoryField::Ownership)),
    ColumnTypeSpec::generated(FieldType::Inventory(InventoryField::BindingEffect)),
    ColumnTypeSpec::generated(FieldType::Inventory(InventoryField::TableRef)),
    ColumnTypeSpec::generated(FieldType::Inventory(InventoryField::ColumnRef)),
];

pub(super) fn storage_type(field_type: &FieldType) -> Option<Storage> {
    let FieldType::Inventory(kind) = field_type else {
        return None;
    };
    match kind {
        InventoryField::TableRef | InventoryField::ColumnRef => Some(Storage::BigInt),
        InventoryField::CostingPolicy
        | InventoryField::TemporalPrecision
        | InventoryField::ProvisionalClosure
        | InventoryField::ClosedPeriodTreatment
        | InventoryField::PostingTrigger
        | InventoryField::AmountSemantics
        | InventoryField::Ownership
        | InventoryField::BindingEffect => Some(Storage::Text),
    }
}

pub(super) fn options(field_type: &FieldType) -> Option<IntrinsicOptions> {
    let FieldType::Inventory(kind) = field_type else {
        return None;
    };
    let values = match kind {
        InventoryField::CostingPolicy => CostingPolicy::VALUES,
        InventoryField::TemporalPrecision => TemporalPrecision::VALUES,
        InventoryField::ProvisionalClosure => ProvisionalClosure::VALUES,
        InventoryField::ClosedPeriodTreatment => ClosedPeriodTreatment::VALUES,
        InventoryField::PostingTrigger => PostingTrigger::VALUES,
        InventoryField::AmountSemantics => AmountSemantics::VALUES,
        InventoryField::Ownership => Ownership::VALUES,
        InventoryField::BindingEffect => BindingEffect::VALUES,
        InventoryField::TableRef | InventoryField::ColumnRef => return None,
    };
    Some(IntrinsicOptions {
        values,
        case_insensitive: false,
    })
}
