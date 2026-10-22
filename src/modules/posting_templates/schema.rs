use common::field_type::{FieldType, PostingTemplateField};
use crate::capabilities::contracts::IntrinsicOptions;
use crate::column_types::registry::ColumnTypeSpec;

pub(super) const COLUMN_TYPES: &[ColumnTypeSpec] = &[
    ColumnTypeSpec::generated(FieldType::PostingTemplates(PostingTemplateField::TableRef)),
    ColumnTypeSpec::generated(FieldType::PostingTemplates(PostingTemplateField::ColumnRef)),
    ColumnTypeSpec::generated(FieldType::PostingTemplates(PostingTemplateField::InputKind)),
    ColumnTypeSpec::generated(FieldType::PostingTemplates(PostingTemplateField::Side)),
];

pub(super) fn storage_type(field_type: &FieldType) -> Option<&'static str> {
    let FieldType::PostingTemplates(kind) = field_type else {
        return None;
    };
    match kind {
        PostingTemplateField::TableRef | PostingTemplateField::ColumnRef => Some("BIGINT"),
        PostingTemplateField::InputKind | PostingTemplateField::Side => Some("TEXT"),
    }
}

pub(super) fn intrinsic_options(field_type: &FieldType) -> Option<IntrinsicOptions> {
    let FieldType::PostingTemplates(kind) = field_type else {
        return None;
    };
    let values: &'static [&'static str] = match kind {
        PostingTemplateField::InputKind => super::model::InputKind::STORED,
        PostingTemplateField::Side => &["debit", "credit"],
        PostingTemplateField::TableRef | PostingTemplateField::ColumnRef => return None,
    };
    Some(IntrinsicOptions {
        values,
        case_insensitive: false,
    })
}
