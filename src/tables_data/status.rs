pub(crate) fn computed_value_mismatch(key: &'static str, args: &[(&str, String)]) -> tonic::Status {
    let mut status = crate::i18n::status_args(tonic::Code::FailedPrecondition, key, args);
    status.metadata_mut().insert(
        common::grpc_error::ERROR_REASON_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(
            common::grpc_error::COMPUTED_VALUE_MISMATCH_REASON,
        ),
    );
    status
}

pub(crate) fn row_stale(key: &'static str, args: &[(&str, String)]) -> tonic::Status {
    let mut status = crate::i18n::status_args(tonic::Code::FailedPrecondition, key, args);
    status.metadata_mut().insert(
        common::grpc_error::ERROR_REASON_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(common::grpc_error::ROW_STALE_REASON),
    );
    status
}

pub(crate) fn row_id_conflict(key: &'static str, args: &[(&str, String)]) -> tonic::Status {
    let mut status = crate::i18n::status_args(tonic::Code::AlreadyExists, key, args);
    status.metadata_mut().insert(
        common::grpc_error::ERROR_REASON_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(common::grpc_error::ROW_ID_CONFLICT_REASON),
    );
    status
}

pub(crate) fn account_not_found(
    account: &str,
    existing_prefix: &str,
    currency: &str,
) -> tonic::Status {
    let mut status = crate::i18n::status_args(
        tonic::Code::NotFound,
        "server-template-fe4c0aa86d36",
        &[("v0", format!("{}", account))],
    );
    status.metadata_mut().insert(
        common::grpc_error::ERROR_REASON_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(common::grpc_error::ACCOUNT_NOT_FOUND_REASON),
    );
    status.metadata_mut().insert_bin(
        common::grpc_error::ACCOUNT_PATH_METADATA_KEY,
        tonic::metadata::MetadataValue::from_bytes(account.as_bytes()),
    );
    status.metadata_mut().insert_bin(
        common::grpc_error::ACCOUNT_PREFIX_METADATA_KEY,
        tonic::metadata::MetadataValue::from_bytes(existing_prefix.as_bytes()),
    );
    if let Ok(value) = currency.parse() {
        status
            .metadata_mut()
            .insert(common::grpc_error::ACCOUNT_CURRENCY_METADATA_KEY, value);
    }
    status
}

pub(crate) fn versioned_update_confirmation(
    key: &'static str,
    args: &[(&str, String)],
    affected_profiles: &[String],
) -> tonic::Status {
    let mut status = crate::i18n::status_args(tonic::Code::FailedPrecondition, key, args);
    status.metadata_mut().insert(
        common::grpc_error::ERROR_REASON_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(
            common::grpc_error::VERSIONED_UPDATE_CONFIRMATION_REASON,
        ),
    );
    if let Ok(value) = affected_profiles.join(",").parse() {
        status
            .metadata_mut()
            .insert(common::grpc_error::AFFECTED_PROFILES_METADATA_KEY, value);
    }
    status
}
