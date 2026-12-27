// server/src/table_definition/operations/mod.rs
pub mod add_table_columns;
pub mod copy_profile;
pub mod create_profile;
pub mod delete_profile;
pub mod delete_table;
pub mod get_alias_change_history;
pub mod get_profile_details;
pub mod get_profile_tree;
pub mod get_table_catalog;
pub mod link_column_projection;
mod link_conditions;
pub mod list_column_types;
pub mod post_table_definition;
pub mod put_table_definition;
mod replace_empty_definition;
pub mod reset_module_defaults;
pub mod set_carry_rules;
pub mod set_column_form_visibility;
pub mod set_column_ledger_postings;
pub mod set_column_option_aliases;
pub mod set_column_presentation;
pub mod set_column_required;
pub mod set_column_unique;
pub mod set_row_display_columns;
pub mod set_table_indexes;
pub mod unique_groups;
pub use unique_groups::set_table_unique_groups;
mod table_group;

pub use crate::documents::table_definition::{
    apply_invoice_template_table, create_invoice_template_table,
};
pub use crate::modules::exchange_rates::application::create_table::create_custom_exchange_rates_table;
pub use add_table_columns::add_table_columns;
pub use copy_profile::{
    copy_profile, export_profile_blueprint, import_profile_blueprint, plan_profile_blueprint_import,
};
pub use create_profile::create_profile;
pub use delete_profile::delete_profile;
pub use delete_table::delete_table;
pub use get_alias_change_history::get_alias_change_history;
pub use get_profile_details::get_profile_details;
pub use get_profile_tree::get_profile_tree;
pub use get_table_catalog::get_table_catalog;
pub use list_column_types::list_column_types;
pub use post_table_definition::post_table_definition;
pub use put_table_definition::put_table_definition;
pub use reset_module_defaults::reset_module_defaults;
pub use set_carry_rules::{reset_my_carry_rules, set_carry_rules, set_my_carry_rules};
pub use set_column_form_visibility::set_column_form_visibility;
pub use set_column_ledger_postings::set_column_ledger_postings;
pub use set_column_option_aliases::set_column_option_aliases;
pub(crate) use set_column_option_aliases::set_column_option_aliases_for_actor;
pub use set_column_presentation::set_column_presentation;
pub(crate) use set_column_presentation::set_column_presentation_for_actor;
pub use set_column_required::set_column_required;
pub use set_column_unique::set_column_unique;
pub use set_row_display_columns::set_row_display_columns;
pub use set_table_indexes::set_table_indexes;

pub mod table_deletion_plan;
pub use table_deletion_plan::get_table_deletion_plan;
