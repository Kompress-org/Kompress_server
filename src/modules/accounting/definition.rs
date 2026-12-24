//! Accounting source table definitions.
//!
//! `table_accounting_definitions` is owned here: the table-definition layer names the physical
//! columns it created and this module decides what that means on disk.

use std::collections::{HashMap, HashSet};

use sqlx::{Postgres, Transaction};
use tonic::Status;

fn validate_accounting_columns(
    name_physical_column: &str,
    account_physical_column: &str,
    tax_point_date_physical_column: &str,
    debit_physical_column: &str,
    credit_physical_column: &str,
    accounting_amount_physical_column: Option<&str>,
) -> Result<(), String> {
    let columns = [
        name_physical_column,
        account_physical_column,
        tax_point_date_physical_column,
        debit_physical_column,
        credit_physical_column,
    ];
    if columns.iter().any(|column| column.is_empty()) || accounting_amount_physical_column == Some("") {
        return Err("Accounting physical columns cannot be empty".to_string());
    }
    if columns.into_iter().collect::<HashSet<_>>().len() != columns.len()
        || accounting_amount_physical_column.is_some_and(|amount| columns.contains(&amount))
    {
        return Err("Accounting physical columns must be distinct".to_string());
    }
    Ok(())
}

/// Persists the accounting definition of a newly created source table.
///
pub async fn register_accounting_definition(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    name_physical_column: &str,
    account_physical_column: &str,
    tax_point_date_physical_column: &str,
    debit_physical_column: &str,
    credit_physical_column: &str,
    accounting_amount_physical_column: Option<&str>,
) -> Result<(), Status> {
    validate_accounting_columns(
        name_physical_column,
        account_physical_column,
        tax_point_date_physical_column,
        debit_physical_column,
        credit_physical_column,
        accounting_amount_physical_column,
    )
    .map_err(crate::error::internal)?;

    sqlx::query!(
        r#"INSERT INTO table_accounting_definitions (
               schema_id, table_definition_id, name_physical_column, account_physical_column,
               tax_point_date_physical_column, debit_physical_column, credit_physical_column, accounting_amount_physical_column
           ) VALUES ((SELECT schema_id FROM table_definitions WHERE id = $1), $1, $2, $3, $4, $5, $6, $7)"#,
        table_definition_id,
        name_physical_column,
        account_physical_column,
        tax_point_date_physical_column,
        debit_physical_column,
        credit_physical_column,
        accounting_amount_physical_column,
    )
    .execute(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to save accounting definition: {error}")))?;

    crate::table_definition::lifecycle_policy::check_live_when_locked(tx, table_definition_id).await?;
    let schema = crate::catalog::repo::tables::schema_id_by_id(&mut **tx, table_definition_id)
        .await.and_then(crate::catalog::repo::required).map_err(crate::error::internal)?;
    crate::table_script::ledger_sources::validate(tx, schema).await
}

/// The physical columns an accounting source table reserves for posting, and
/// the currency of its debit column.
#[derive(Clone, Debug)]
pub(crate) struct AccountingColumns {
    pub name: String,
    pub account: String,
    pub tax_point_date: String,
    pub debit: String,
    pub credit: String,
    pub accounting_amount: Option<String>,
}

pub(crate) async fn accounting_columns(
    connection: &mut sqlx::PgConnection,
    table_definition_id: i64,
) -> Result<Option<AccountingColumns>, Status> {
    let row = sqlx::query!(
        r#"SELECT accounting.name_physical_column, accounting.account_physical_column,
                  accounting.tax_point_date_physical_column, accounting.debit_physical_column,
                  accounting.credit_physical_column, accounting.accounting_amount_physical_column
           FROM table_accounting_definitions accounting
           WHERE accounting.table_definition_id = $1"#,
        table_definition_id,
    )
    .fetch_optional(connection)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load accounting definition: {error}"))
    })?;
    Ok(row.map(|row| AccountingColumns {
        name: row.name_physical_column,
        account: row.account_physical_column,
        tax_point_date: row.tax_point_date_physical_column,
        debit: row.debit_physical_column,
        credit: row.credit_physical_column,
        accounting_amount: row.accounting_amount_physical_column,
    }))
}

/// Copies the accounting definitions of an entire profile.
/// `table_id_map` maps source table definition ids to their copies.
pub async fn clone_accounting_definitions(
    tx: &mut Transaction<'_, Postgres>,
    table_id_map: &HashMap<i64, i64>,
) -> Result<(), Status> {
    for (source_id, target_id) in table_id_map {
        if let Some(columns) = accounting_columns(tx, *source_id).await? {
            register_accounting_definition(
                tx, *target_id, &columns.name, &columns.account, &columns.tax_point_date,
                &columns.debit, &columns.credit, columns.accounting_amount.as_deref(),
            ).await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_duplicate_columns() {
        assert!(validate_accounting_columns("1", "1", "2", "3", "4", None).is_err());
    }
}
