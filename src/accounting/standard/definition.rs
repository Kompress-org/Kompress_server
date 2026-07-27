//! Standard-accounting source table definitions.
//!
//! `table_accounting_definitions` is owned here: the table-definition layer names the physical
//! columns it created and this module decides what that means on disk.

use std::collections::{HashMap, HashSet};

use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

const DIRECT_ACCOUNT_SOURCE: &str = "direct";
const REFERENCE_ACCOUNT_SOURCE: &str = "reference";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum AccountSource {
    Direct,
    Reference { table_definition_id: i64 },
}

impl AccountSource {
    pub(super) fn from_stored(
        kind: &str,
        table_definition_id: Option<i64>,
    ) -> Result<Self, String> {
        match (kind, table_definition_id) {
            (DIRECT_ACCOUNT_SOURCE, None) => Ok(Self::Direct),
            (REFERENCE_ACCOUNT_SOURCE, Some(table_definition_id)) => Ok(Self::Reference {
                table_definition_id,
            }),
            (DIRECT_ACCOUNT_SOURCE, Some(_)) => {
                Err("A direct accounting account cannot reference an account table".to_string())
            }
            (REFERENCE_ACCOUNT_SOURCE, None) => {
                Err("A referenced accounting account requires an account table".to_string())
            }
            _ => Err(format!(
                "Unsupported accounting account source kind '{kind}'"
            )),
        }
    }

    pub(super) fn kind(self) -> &'static str {
        match self {
            Self::Direct => DIRECT_ACCOUNT_SOURCE,
            Self::Reference { .. } => REFERENCE_ACCOUNT_SOURCE,
        }
    }

    pub(super) fn table_definition_id(self) -> Option<i64> {
        match self {
            Self::Direct => None,
            Self::Reference {
                table_definition_id,
            } => Some(table_definition_id),
        }
    }
}

pub(super) fn validate_accounting_columns(
    name_physical_column: &str,
    account_physical_column: &str,
    debit_physical_column: &str,
    credit_physical_column: &str,
) -> Result<(), String> {
    let columns = [
        name_physical_column,
        account_physical_column,
        debit_physical_column,
        credit_physical_column,
    ];
    if columns.iter().any(|column| column.is_empty()) {
        return Err("Accounting physical columns cannot be empty".to_string());
    }
    if columns.into_iter().collect::<HashSet<_>>().len() != columns.len() {
        return Err("Accounting physical columns must be distinct".to_string());
    }
    Ok(())
}

/// Persists the accounting definition of a newly created source table.
///
/// `account_reference` is `Some(id)` when the `account` column is a link to an account table
/// and `None` when it is a plain column on the source table itself.
pub async fn register_accounting_definition(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    name_physical_column: &str,
    account_physical_column: &str,
    debit_physical_column: &str,
    credit_physical_column: &str,
    account_reference: Option<i64>,
) -> Result<(), Status> {
    let account_source = match account_reference {
        Some(table_definition_id) => AccountSource::Reference {
            table_definition_id,
        },
        None => AccountSource::Direct,
    };
    validate_accounting_columns(
        name_physical_column,
        account_physical_column,
        debit_physical_column,
        credit_physical_column,
    )
    .map_err(Status::internal)?;

    sqlx::query(
        r#"INSERT INTO table_accounting_definitions (
               table_definition_id, name_physical_column, account_physical_column,
               debit_physical_column, credit_physical_column,
               account_source_kind, account_table_definition_id
           ) VALUES ($1, $2, $3, $4, $5, $6, $7)"#,
    )
    .bind(table_definition_id)
    .bind(name_physical_column)
    .bind(account_physical_column)
    .bind(debit_physical_column)
    .bind(credit_physical_column)
    .bind(account_source.kind())
    .bind(account_source.table_definition_id())
    .execute(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to save accounting definition: {error}")))?;

    Ok(())
}

/// Copies the accounting definitions of an entire profile, re-pointing referenced account
/// tables at their copies. `table_id_map` maps source table definition ids to their copies.
pub async fn clone_accounting_definitions(
    tx: &mut Transaction<'_, Postgres>,
    table_id_map: &HashMap<i64, i64>,
) -> Result<(), Status> {
    for (source_id, target_id) in table_id_map {
        let definition = sqlx::query(
            r#"SELECT name_physical_column, account_physical_column,
                      debit_physical_column, credit_physical_column,
                      account_source_kind, account_table_definition_id
               FROM table_accounting_definitions
               WHERE table_definition_id = $1"#,
        )
        .bind(*source_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|error| {
            Status::internal(format!("Failed to load accounting definition: {error}"))
        })?;
        let Some(definition) = definition else {
            continue;
        };
        let source_account_table_id =
            definition.get::<Option<i64>, _>("account_table_definition_id");
        let target_account_table_id = if source_account_table_id.is_some() {
            Some(
                sqlx::query_scalar::<_, i64>(
                    r#"SELECT link.linked_table_id
                       FROM table_definition_links link
                       JOIN table_definitions linked ON linked.id = link.linked_table_id
                       WHERE link.source_table_id = $1
                         AND linked.table_name = 'account'"#,
                )
                .bind(*target_id)
                .fetch_optional(&mut **tx)
                .await
                .map_err(|error| {
                    Status::internal(format!(
                        "Failed to resolve copied accounting account link: {error}"
                    ))
                })?
                .ok_or_else(|| {
                    Status::internal("Copied accounting table is missing its account link")
                })?,
            )
        } else {
            None
        };
        let name_physical_column = definition.get::<String, _>("name_physical_column");
        let account_physical_column = definition.get::<String, _>("account_physical_column");
        let debit_physical_column = definition.get::<String, _>("debit_physical_column");
        let credit_physical_column = definition.get::<String, _>("credit_physical_column");
        let account_source_kind = definition.get::<String, _>("account_source_kind");
        validate_accounting_columns(
            &name_physical_column,
            &account_physical_column,
            &debit_physical_column,
            &credit_physical_column,
        )
        .map_err(|error| {
            Status::internal(format!("Copied accounting definition is invalid: {error}"))
        })?;
        let account_source =
            AccountSource::from_stored(&account_source_kind, target_account_table_id).map_err(
                |error| {
                    Status::internal(format!("Copied accounting definition is invalid: {error}"))
                },
            )?;

        sqlx::query(
            r#"INSERT INTO table_accounting_definitions (
                   table_definition_id, name_physical_column, account_physical_column,
                   debit_physical_column, credit_physical_column,
                   account_source_kind, account_table_definition_id
               )
               VALUES ($1, $2, $3, $4, $5, $6, $7)"#,
        )
        .bind(*target_id)
        .bind(name_physical_column)
        .bind(account_physical_column)
        .bind(debit_physical_column)
        .bind(credit_physical_column)
        .bind(account_source.kind())
        .bind(account_source.table_definition_id())
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            Status::internal(format!("Failed to copy accounting definition: {error}"))
        })?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_direct_and_reference_account_sources() {
        assert_eq!(
            AccountSource::from_stored(DIRECT_ACCOUNT_SOURCE, None),
            Ok(AccountSource::Direct)
        );
        assert_eq!(
            AccountSource::from_stored(REFERENCE_ACCOUNT_SOURCE, Some(42)),
            Ok(AccountSource::Reference {
                table_definition_id: 42
            })
        );
    }

    #[test]
    fn rejects_duplicate_columns_and_inconsistent_account_sources() {
        assert!(validate_accounting_columns("1", "1", "3", "4").is_err());
        assert!(AccountSource::from_stored(DIRECT_ACCOUNT_SOURCE, Some(42)).is_err());
        assert!(AccountSource::from_stored(REFERENCE_ACCOUNT_SOURCE, None).is_err());
    }
}
