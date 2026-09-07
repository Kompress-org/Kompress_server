use std::collections::HashSet;

use crate::table_definition::models::GeneratedAliases;

/// Names here belong to definition preparation. Once stored, runtime hooks use
/// physical column identities from the platform's resolver.
pub(crate) struct ExpansionContext<'a> {
    pub aliases: &'a GeneratedAliases,
    pub requested_names: &'a HashSet<String>,
    pub generated_names: &'a mut HashSet<String>,
    pub claimed_aliases: &'a mut HashSet<String>,
}

#[derive(Default)]
pub(crate) struct ColumnPolicy {
    pub required: bool,
    pub physical_name: Option<String>,
}

#[derive(Clone, Copy)]
pub(crate) struct DefinitionContext<'a> {
    pub schema_id: i64,
    pub profile_name: &'a str,
    pub table_definition_id: Option<i64>,
    pub table_name: &'a str,
    pub global: bool,
    pub profile_is_new: bool,
}

pub(crate) struct IndexColumn<'a> {
    pub display_name: &'a str,
    pub physical_name: &'a str,
    pub field_type: &'a str,
}

pub(crate) struct IndexContext<'a> {
    pub profile_name: &'a str,
    pub table_name: &'a str,
    pub columns: &'a [IndexColumn<'a>],
    pub explicit_indexes: &'a [String],
}

#[derive(Default)]
pub(crate) struct ColumnRestrictions {
    pub remove_error: Option<&'static str>,
    pub rename_error: Option<&'static str>,
    pub required: bool,
    pub manual_index: ManualIndexPolicy,
}

#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum ManualIndexPolicy {
    #[default]
    Allowed,
    ExistingOnly,
    Forbidden,
}

impl ManualIndexPolicy {
    pub(crate) fn allows(self, already_stored: bool) -> bool {
        match self {
            Self::Allowed => true,
            Self::ExistingOnly => already_stored,
            Self::Forbidden => false,
        }
    }
}

pub(crate) struct IntrinsicOptions {
    pub values: &'static [&'static str],
    pub case_insensitive: bool,
}

#[derive(Default)]
pub(crate) struct ColumnPresentation {
    pub data_type: Option<&'static str>,
    pub read_only: bool,
}

pub(crate) struct ColumnPresentationContext<'a> {
    pub table_name: &'a str,
    pub physical_name: &'a str,
    pub public_name: &'a str,
    pub logical_type: Option<&'a str>,
}

pub(crate) struct SystemTablePolicy {
    pub blocks_deactivation: bool,
    pub name: &'static str,
    pub user_maintained: bool,
    pub write_error: Option<&'static str>,
    pub delete_error: Option<&'static str>,
}

pub(crate) struct ColumnRole {
    pub name: &'static str,
    pub field_type: &'static str,
}
