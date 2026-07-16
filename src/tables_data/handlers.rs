// server/src/tables_data/handlers.rs
pub mod delete_table_data;
pub mod derived_recompute;
pub mod get_table_data;
pub mod get_table_data_by_position;
pub mod get_table_data_count;
pub mod post_table_data;
pub mod put_table_data;

fn computed_value_mismatch_status(message: String) -> tonic::Status {
    let mut status = tonic::Status::failed_precondition(message);
    status.metadata_mut().insert(
        common::grpc_error::ERROR_REASON_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(
            common::grpc_error::COMPUTED_VALUE_MISMATCH_REASON,
        ),
    );
    status
}

fn row_stale_status(message: String) -> tonic::Status {
    let mut status = tonic::Status::failed_precondition(message);
    status.metadata_mut().insert(
        common::grpc_error::ERROR_REASON_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(common::grpc_error::ROW_STALE_REASON),
    );
    status
}

fn row_id_conflict_status(message: String) -> tonic::Status {
    let mut status = tonic::Status::already_exists(message);
    status.metadata_mut().insert(
        common::grpc_error::ERROR_REASON_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(common::grpc_error::ROW_ID_CONFLICT_REASON),
    );
    status
}

pub use delete_table_data::{delete_table_data, delete_table_data_checked};
pub use get_table_data::get_table_data;
pub use get_table_data_by_position::get_table_data_by_position;
pub use get_table_data_count::get_table_data_count;
pub use post_table_data::{post_table_data, post_table_data_bulk, post_table_data_with_revision};
pub use put_table_data::{put_table_data, put_table_data_checked};
