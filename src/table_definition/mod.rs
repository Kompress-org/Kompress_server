// src/table_definition/mod.rs

pub mod grpc;
pub(crate) mod operations;
pub(crate) mod managed_table;
pub mod models;
mod repo;

pub use operations::{
    create_profile,
    reset_module_defaults,
    add_table_columns, copy_profile, create_custom_exchange_rates_table,
    export_profile_blueprint, import_profile_blueprint, plan_profile_blueprint_import,
    apply_invoice_template_table, create_invoice_template_table, delete_profile, delete_table,
    get_alias_change_history, get_profile_details, get_profile_tree, list_column_types,
    post_table_definition, put_table_definition, set_column_form_visibility,
    set_column_option_aliases, set_column_presentation, set_column_required,
    set_row_display_columns,
    set_table_indexes,
};
pub use repo::{TableDefRow, get_table_definition};
