// server/src/tables_data/operations/mod.rs
pub(crate) mod cell_binding;
pub(crate) mod computed_value;
pub mod delete_table_data;
pub mod get_last_table_data;
pub mod get_table_data;
pub mod get_table_data_by_position;
pub mod get_table_data_count;
pub(crate) mod copied_fields;
pub(crate) mod ledger_correction;
pub(crate) mod ledger_review;
pub(crate) mod owner_move;
pub(crate) mod link_positions;
pub(crate) mod link_projections;
pub(crate) mod live_results;
pub mod post_table_data;
pub mod put_table_data;
pub(crate) mod record_duplicate;
pub(crate) mod record_versions;
pub(crate) mod row_batch;
pub(crate) mod record_fields;
pub mod row_lifecycle;
mod lookup_guard;
pub(crate) mod value_overrides;
mod write_pipeline;

use super::status::{
    computed_value_mismatch as computed_value_mismatch_status,
    row_id_conflict as row_id_conflict_status, row_stale as row_stale_status,
};

pub use delete_table_data::delete_table_data;
pub use get_last_table_data::{
    get_adjacent_table_data, get_adjacent_table_data_for_timezone_with_link_access,
    get_last_table_data, get_last_table_data_for_timezone,
    get_last_table_data_for_timezone_with_link_access,
};
pub use get_table_data::{
    get_table_data, get_table_data_for_timezone, get_table_data_for_timezone_with_link_access,
};
pub use get_table_data_by_position::{
    get_table_data_by_position, get_table_data_by_position_for_timezone,
    get_table_data_by_position_for_timezone_with_link_access,
};
pub use get_table_data_count::get_table_data_count;
pub use post_table_data::{
    post_table_data, post_table_data_for_timezone, post_table_data_idempotent_for_timezone,
};
pub use put_table_data::{
    put_table_data, put_table_data_for_actor_timezone,
    put_table_data_for_timezone,
};
pub use row_lifecycle::{RecordLifecycleOutcome, lock_record_manually, retire_record, unlock_record_manually, restore_record};
