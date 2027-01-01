use common::field_type::{FieldType, PostingTemplateField};
use crate::capabilities::contracts::IntrinsicOptions;
use crate::column_types::registry::ColumnTypeSpec;
use crate::column_types::storage::Storage;
use crate::modules::accounting::AccountSide;

pub(super) const COLUMN_TYPES: &[ColumnTypeSpec] = &[
    ColumnTypeSpec::generated(FieldType::PostingTemplates(PostingTemplateField::TableRef)),
    ColumnTypeSpec::generated(FieldType::PostingTemplates(PostingTemplateField::ColumnRef)),
    ColumnTypeSpec::generated(FieldType::PostingTemplates(PostingTemplateField::InputKind)),
    ColumnTypeSpec::generated(FieldType::PostingTemplates(PostingTemplateField::AmountKind)),
    ColumnTypeSpec::generated(FieldType::PostingTemplates(PostingTemplateField::Side)),
];

pub(super) fn storage_type(field_type: &FieldType) -> Option<Storage> {
    let FieldType::PostingTemplates(kind) = field_type else {
        return None;
    };
    match kind {
        PostingTemplateField::TableRef | PostingTemplateField::ColumnRef => Some(Storage::BigInt),
        PostingTemplateField::InputKind
        | PostingTemplateField::AmountKind
        | PostingTemplateField::Side => Some(Storage::Text),
    }
}

pub(super) fn intrinsic_options(field_type: &FieldType) -> Option<IntrinsicOptions> {
    let FieldType::PostingTemplates(kind) = field_type else {
        return None;
    };
    let values: &'static [&'static str] = match kind {
        PostingTemplateField::InputKind => super::model::InputKind::STORED,
        PostingTemplateField::AmountKind => super::model::AmountKind::STORED,
        PostingTemplateField::Side => <AccountSide as strum::VariantNames>::VARIANTS,
        PostingTemplateField::TableRef | PostingTemplateField::ColumnRef => return None,
    };
    Some(IntrinsicOptions {
        values,
        case_insensitive: false,
    })
}
