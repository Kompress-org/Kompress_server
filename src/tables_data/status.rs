pub(crate) fn computed_value_mismatch(message: String) -> tonic::Status {
    let mut status = tonic::Status::failed_precondition(message);
    status.metadata_mut().insert(
        common::grpc_error::ERROR_REASON_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(
            common::grpc_error::COMPUTED_VALUE_MISMATCH_REASON,
        ),
    );
    status
}

pub(crate) fn row_stale(message: String) -> tonic::Status {
    let mut status = tonic::Status::failed_precondition(message);
    status.metadata_mut().insert(
        common::grpc_error::ERROR_REASON_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(common::grpc_error::ROW_STALE_REASON),
    );
    status
}

pub(crate) fn row_id_conflict(message: String) -> tonic::Status {
    let mut status = tonic::Status::already_exists(message);
    status.metadata_mut().insert(
        common::grpc_error::ERROR_REASON_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(common::grpc_error::ROW_ID_CONFLICT_REASON),
    );
    status
}

pub(crate) fn versioned_update_confirmation(
    message: String,
    affected_profiles: &[String],
) -> tonic::Status {
    let mut status = tonic::Status::failed_precondition(message);
    status.metadata_mut().insert(
        common::grpc_error::ERROR_REASON_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(
            common::grpc_error::VERSIONED_UPDATE_CONFIRMATION_REASON,
        ),
    );
    if let Ok(value) = affected_profiles.join(",").parse() {
        status.metadata_mut().insert(
            common::grpc_error::AFFECTED_PROFILES_METADATA_KEY,
            value,
        );
    }
    status
}
