use common::field_type::{FieldType, PricingField};
use crate::capabilities::contracts::IntrinsicOptions;
use crate::column_types::registry::ColumnTypeSpec;
use crate::column_types::storage::Storage;
use super::model::{ManualPricePolicy, MissingPricePolicy, PriceOrigin, Publication, SelectionStrategy};

pub(super) const COLUMN_TYPES: &[ColumnTypeSpec] = &[
    ColumnTypeSpec::generated(FieldType::Pricing(PricingField::Publication)),
    ColumnTypeSpec::generated(FieldType::Pricing(PricingField::SelectionStrategy)),
    ColumnTypeSpec::generated(FieldType::Pricing(PricingField::MissingPolicy)),
    ColumnTypeSpec::generated(FieldType::Pricing(PricingField::ManualPolicy)),
    ColumnTypeSpec::generated(FieldType::Pricing(PricingField::Rounding)),
    ColumnTypeSpec::generated(FieldType::Pricing(PricingField::Origin)),
    ColumnTypeSpec::generated(FieldType::Pricing(PricingField::TableRef)),
    ColumnTypeSpec::generated(FieldType::Pricing(PricingField::ColumnRef)),
];

pub(super) fn storage_type(field_type: &FieldType) -> Option<Storage> {
    let FieldType::Pricing(kind) = field_type else {
        return None;
    };
    match kind {
        PricingField::TableRef | PricingField::ColumnRef => Some(Storage::BigInt),
        PricingField::Publication
        | PricingField::SelectionStrategy
        | PricingField::MissingPolicy
        | PricingField::ManualPolicy
        | PricingField::Rounding
        | PricingField::Origin => Some(Storage::Text),
    }
}

pub(super) fn intrinsic_options(field_type: &FieldType) -> Option<IntrinsicOptions> {
    let FieldType::Pricing(kind) = field_type else {
        return None;
    };
    let values: &'static [&'static str] = match kind {
        PricingField::Publication => Publication::VALUES,
        PricingField::SelectionStrategy => SelectionStrategy::VALUES,
        PricingField::MissingPolicy => MissingPricePolicy::VALUES,
        PricingField::ManualPolicy => ManualPricePolicy::VALUES,
        PricingField::Rounding => &["none", "half_up"],
        PricingField::Origin => PriceOrigin::VALUES,
        PricingField::TableRef | PricingField::ColumnRef => return None,
    };
    Some(IntrinsicOptions {
        values,
        case_insensitive: false,
    })
}
