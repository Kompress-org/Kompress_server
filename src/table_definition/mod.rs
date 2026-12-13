// src/table_definition/mod.rs

mod carry_rules;
pub(crate) mod child_references;
pub mod grpc;
pub mod lifecycle_policy;
pub(crate) mod managed_table;
pub mod models;
pub(crate) mod operations;
pub mod qr_input_config;
pub mod ui_helper;
mod repo;
pub(crate) mod recipe;

pub use operations::{
    add_table_columns, apply_invoice_template_table, copy_profile,
    create_custom_exchange_rates_table, create_invoice_template_table, create_profile,
    delete_profile, delete_table, export_profile_blueprint, get_alias_change_history,
    get_profile_details, get_profile_tree, get_table_deletion_plan, import_profile_blueprint, list_column_types,
    plan_profile_blueprint_import, post_table_definition, put_table_definition,
    reset_module_defaults, reset_my_carry_rules, set_carry_rules, set_column_form_visibility,
    set_column_ledger_postings, set_column_option_aliases, set_column_presentation,
    set_column_required, set_column_unique,
    set_my_carry_rules, set_row_display_columns, set_table_indexes,
};
pub use repo::{TableDefRow, get_table_definition};
pub use lifecycle_policy::{
    TableLifecyclePolicy, TableLifecyclePreset, load_table_lifecycle_policy,
    set_table_lifecycle_policy,
};
