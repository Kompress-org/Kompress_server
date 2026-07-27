//! Standard-accounting source table definitions.

use std::collections::HashSet;

const DIRECT_ACCOUNT_SOURCE: &str = "direct";
const REFERENCE_ACCOUNT_SOURCE: &str = "reference";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AccountSource {
    Direct,
    Reference { table_definition_id: i64 },
}

impl AccountSource {
    pub(crate) fn from_stored(
        kind: &str,
        table_definition_id: Option<i64>,
    ) -> Result<Self, String> {
        match (kind, table_definition_id) {
            (DIRECT_ACCOUNT_SOURCE, None) => Ok(Self::Direct),
            (REFERENCE_ACCOUNT_SOURCE, Some(table_definition_id)) => {
                Ok(Self::Reference { table_definition_id })
            }
            (DIRECT_ACCOUNT_SOURCE, Some(_)) => {
                Err("A direct accounting account cannot reference an account table".to_string())
            }
            (REFERENCE_ACCOUNT_SOURCE, None) => {
                Err("A referenced accounting account requires an account table".to_string())
            }
            _ => Err(format!("Unsupported accounting account source kind '{kind}'")),
        }
    }

    pub(crate) fn kind(self) -> &'static str {
        match self {
            Self::Direct => DIRECT_ACCOUNT_SOURCE,
            Self::Reference { .. } => REFERENCE_ACCOUNT_SOURCE,
        }
    }

    pub(crate) fn table_definition_id(self) -> Option<i64> {
        match self {
            Self::Direct => None,
            Self::Reference {
                table_definition_id,
            } => Some(table_definition_id),
        }
    }
}

pub(crate) fn validate_accounting_columns(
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
        assert!(
            AccountSource::from_stored(DIRECT_ACCOUNT_SOURCE, Some(42)).is_err()
        );
        assert!(
            AccountSource::from_stored(REFERENCE_ACCOUNT_SOURCE, None).is_err()
        );
    }
}
