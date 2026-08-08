// server/src/tables_data/handlers.rs
use std::collections::HashMap;

use common::system_column::{ACCOUNT_API_COLUMN, ACCOUNT_REFERENCE_COLUMN};
use prost_types::{Value, value::Kind};
use sqlx::PgPool;
use tonic::Status;

pub mod delete_table_data;
pub mod get_ecb_conversion_evidence;
pub mod get_table_data;
pub mod get_table_data_by_position;
pub mod get_table_data_count;
pub mod post_table_data;
pub mod put_table_data;

const TRANSACTION_MAX_ATTEMPTS: usize = 10;

async fn resolve_account_input(
    db_pool: &PgPool,
    profile_name: &str,
    table_definition_id: i64,
    has_account_reference: bool,
    account_required: bool,
    data: &mut HashMap<String, Value>,
) -> Result<(), Status> {
    if data.contains_key(ACCOUNT_REFERENCE_COLUMN) {
        return Err(Status::invalid_argument(format!(
            "'{}' is internal; use '{}' with a slash-delimited account",
            ACCOUNT_REFERENCE_COLUMN, ACCOUNT_API_COLUMN
        )));
    }
    let Some(value) = data.remove(ACCOUNT_API_COLUMN) else {
        if has_account_reference && account_required {
            return Err(Status::invalid_argument(format!(
                "'{}' is required for an accounting-enabled table",
                ACCOUNT_API_COLUMN
            )));
        }
        return Ok(());
    };
    if !has_account_reference {
        return Err(Status::invalid_argument(format!(
            "Invalid column: {}",
            ACCOUNT_API_COLUMN
        )));
    }
    let resolved = match value.kind {
        None | Some(Kind::NullValue(_)) => {
            return Err(Status::invalid_argument(format!(
                "'{}' cannot be null",
                ACCOUNT_API_COLUMN
            )));
        }
        Some(Kind::StringValue(account)) => {
            let currency = crate::accounting::accounting_reference_currency(
                db_pool,
                table_definition_id,
            )
            .await?
            .ok_or_else(|| Status::internal("Accounting table has no account currency"))?;
            let account_id = crate::accounting::resolve_external_account_id(
                db_pool,
                profile_name,
                &account,
                &currency,
            )
            .await?;
            Value {
                kind: Some(Kind::StringValue(account_id.to_string())),
            }
        }
        _ => {
            return Err(Status::invalid_argument(format!(
                "'{}' must be a slash-delimited string",
                ACCOUNT_API_COLUMN
            )));
        }
    };
    data.insert(ACCOUNT_REFERENCE_COLUMN.to_string(), resolved);
    Ok(())
}

async fn expose_account_output(
    db_pool: &PgPool,
    profile_name: &str,
    data: &mut HashMap<String, String>,
) -> Result<(), Status> {
    let Some(stored) = data.remove(ACCOUNT_REFERENCE_COLUMN) else {
        return Ok(());
    };
    let account = if stored.is_empty() {
        String::new()
    } else {
        let account_id = stored.parse::<i64>().map_err(|_| {
            Status::internal(format!("Stored account reference '{stored}' is invalid"))
        })?;
        crate::accounting::external_account_for_id(db_pool, profile_name, account_id).await?
    };
    data.insert(ACCOUNT_API_COLUMN.to_string(), account);
    Ok(())
}

fn is_retryable_transaction_failure(status: &tonic::Status) -> bool {
    database_message_starts_with(status, "could not serialize access")
        || status.message().contains("SQLSTATE 40001")
        || status.message().contains("code: \"40001\"")
        || database_message_starts_with(status, "deadlock detected")
        || status.message().contains("SQLSTATE 40P01")
        || status.message().contains("code: \"40P01\"")
}

fn database_message_starts_with(status: &tonic::Status, expected: &str) -> bool {
    status.message().rsplit_once(": ").map_or_else(
        || status.message().starts_with(expected),
        |(_, database_message)| database_message.starts_with(expected),
    )
}

async fn wait_before_transaction_retry(failed_attempt: usize) {
    let exponent = failed_attempt.min(8) as u32;
    let base_delay_ms = 1_u64 << exponent;
    let jitter_ms = rand::random_range(0..=base_delay_ms);
    tokio::time::sleep(std::time::Duration::from_millis(base_delay_ms + jitter_ms)).await;
}

#[cfg(test)]
mod tests {
    use super::is_retryable_transaction_failure;
    use tonic::Status;

    #[test]
    fn retryable_transaction_failures_include_serialization_and_deadlock_codes() {
        for message in [
            "Insert failed: could not serialize access due to concurrent update",
            "database error SQLSTATE 40001",
            "database error code: \"40001\"",
            "Failed to lock quantity ledger: deadlock detected at line 123",
            "database error SQLSTATE 40P01",
            "database error code: \"40P01\"",
        ] {
            assert!(
                is_retryable_transaction_failure(&Status::internal(message)),
                "expected retryable transaction failure: {message}"
            );
        }
        assert!(!is_retryable_transaction_failure(&Status::internal(
            "unique constraint violation"
        )));
        assert!(!is_retryable_transaction_failure(&Status::internal(
            r#"constraint violation for value "deadlock detected""#
        )));
        assert!(!is_retryable_transaction_failure(&Status::internal(
            r#"constraint violation for value "could not serialize access""#
        )));
    }
}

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

pub use delete_table_data::delete_table_data;
pub use get_ecb_conversion_evidence::list_ecb_conversion_evidence;
pub use get_table_data::{get_table_data, get_table_data_for_timezone};
pub use get_table_data_by_position::{
    get_table_data_by_position, get_table_data_by_position_for_timezone,
};
pub use get_table_data_count::get_table_data_count;
pub use post_table_data::{
    post_table_data, post_table_data_bulk, post_table_data_bulk_for_timezone,
    post_table_data_for_timezone, post_table_data_idempotent_for_timezone,
};
pub use put_table_data::{put_table_data, put_table_data_for_timezone};
