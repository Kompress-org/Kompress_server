use crate::capabilities::contracts::IntrinsicOptions;
use crate::column_types::registry::ColumnTypeSpec;

use super::configuration_model::*;

pub(super) const COLUMN_TYPES: &[ColumnTypeSpec] = &[
    ColumnTypeSpec::generated("inventory_costing_policy"),
    ColumnTypeSpec::generated("inventory_temporal_precision"),
    ColumnTypeSpec::generated("inventory_provisional_closure"),
    ColumnTypeSpec::generated("inventory_closed_period_treatment"),
    ColumnTypeSpec::generated("inventory_posting_trigger"),
    ColumnTypeSpec::generated("inventory_amount_semantics"),
    ColumnTypeSpec::generated("inventory_ownership"),
    ColumnTypeSpec::generated("inventory_binding_effect"),
    ColumnTypeSpec::generated("inventory_table_ref"),
    ColumnTypeSpec::generated("inventory_column_ref"),
    ColumnTypeSpec::generated("inventory_account_ref"),
    ColumnTypeSpec::generated("inventory_accounting_effect"),
    ColumnTypeSpec::generated("inventory_recognition_trigger"),
];

pub(super) fn storage_type(field_type: &str) -> Option<&'static str> {
    match field_type.to_ascii_lowercase().as_str() {
        "inventory_table_ref" | "inventory_column_ref" | "inventory_account_ref" => Some("BIGINT"),
        value if options(value).is_some() => Some("TEXT"),
        _ => None,
    }
}

pub(super) fn options(field_type: &str) -> Option<IntrinsicOptions> {
    let values = match field_type.to_ascii_lowercase().as_str() {
        "inventory_costing_policy" => CostingPolicy::VALUES,
        "inventory_temporal_precision" => TemporalPrecision::VALUES,
        "inventory_provisional_closure" => ProvisionalClosure::VALUES,
        "inventory_closed_period_treatment" => ClosedPeriodTreatment::VALUES,
        "inventory_posting_trigger" => PostingTrigger::VALUES,
        "inventory_amount_semantics" => AmountSemantics::VALUES,
        "inventory_ownership" => Ownership::VALUES,
        "inventory_binding_effect" => BindingEffect::VALUES,
        "inventory_accounting_effect" => super::accounting_effects::EffectKind::VALUES,
        "inventory_recognition_trigger" => RecognitionTrigger::VALUES,
        _ => return None,
    };
    Some(IntrinsicOptions {
        values,
        case_insensitive: false,
    })
}
