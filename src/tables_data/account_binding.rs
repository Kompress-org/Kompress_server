use std::collections::HashMap;

use prost_types::{Value, value::Kind};
use sqlx::PgPool;
use tonic::Status;

pub(crate) async fn resolve_account_input(
    db_pool: &PgPool,
    profile_name: &str,
    table_definition_id: i64,
    account_required: bool,
    data: &mut HashMap<String, Value>,
) -> Result<(), Status> {
    let Some(account_alias) = account_alias(db_pool, table_definition_id).await? else {
        return Ok(());
    };
    let Some(value) = data.remove(&account_alias) else {
        if account_required {
            return Err(Status::invalid_argument(format!(
                "'{}' is required for an accounting-enabled table",
                account_alias
            )));
        }
        return Ok(());
    };
    let resolved = match value.kind {
        None | Some(Kind::NullValue(_)) => {
            return Err(Status::invalid_argument(format!(
                "'{}' cannot be null",
                account_alias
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
                account_alias
            )));
        }
    };
    data.insert(account_alias, resolved);
    Ok(())
}

pub(crate) async fn expose_account_output(
    db_pool: &PgPool,
    profile_name: &str,
    table_definition_id: i64,
    data: &mut HashMap<String, String>,
) -> Result<(), Status> {
    let Some(account_alias) = account_alias(db_pool, table_definition_id).await? else {
        return Ok(());
    };
    let Some(stored) = data.remove(&account_alias) else {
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
    data.insert(account_alias, account);
    Ok(())
}

async fn account_alias(
    db_pool: &PgPool,
    table_definition_id: i64,
) -> Result<Option<String>, Status> {
    sqlx::query_scalar(
        r#"SELECT column_definition.display_name
           FROM table_accounting_definitions accounting
           JOIN table_definition_columns column_definition
             ON column_definition.table_definition_id = accounting.table_definition_id
            AND column_definition.physical_name = accounting.account_physical_column
           WHERE accounting.table_definition_id = $1"#,
    )
    .bind(table_definition_id)
    .fetch_optional(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load accounting account alias: {error}")))
}
