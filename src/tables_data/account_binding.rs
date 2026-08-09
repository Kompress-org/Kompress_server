use std::collections::HashMap;

use common::system_column::{ACCOUNT_API_COLUMN, ACCOUNT_REFERENCE_COLUMN};
use prost_types::{Value, value::Kind};
use sqlx::PgPool;
use tonic::Status;

pub(crate) async fn resolve_account_input(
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
            .ok_or_else(|| crate::error::internal("Accounting table has no account currency"))?;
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

pub(crate) async fn expose_account_output(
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
            crate::error::internal(format!("Stored account reference '{stored}' is invalid"))
        })?;
        crate::accounting::external_account_for_id(db_pool, profile_name, account_id).await?
    };
    data.insert(ACCOUNT_API_COLUMN.to_string(), account);
    Ok(())
}
