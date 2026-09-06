use std::collections::HashMap;

use common::system_column::{ACCOUNT_API_COLUMN, ACCOUNT_REFERENCE_COLUMN};
use sqlx::PgPool;
use tonic::Status;

const LEDGER_ACCOUNTS_TABLE_NAME: &str = "ledger_accounts";

pub(super) struct AccountPathProjection {
    paths: HashMap<i64, String>,
    account_column: Option<String>,
    accounts_table: bool,
}

impl AccountPathProjection {
    pub(super) async fn load(
        pool: &PgPool,
        profile_name: &str,
        table_name: &str,
        physical_to_display: &HashMap<String, String>,
    ) -> Result<Self, Status> {
        let account_column = physical_to_display.get(ACCOUNT_REFERENCE_COLUMN).cloned();
        let accounts_table = table_name == LEDGER_ACCOUNTS_TABLE_NAME;
        if account_column.is_none() && !accounts_table {
            return Ok(Self {
                paths: HashMap::new(),
                account_column,
                accounts_table,
            });
        }

        let accounts = crate::accounting::accounts::tracking::resolve_account_tracking_relation(
            pool, profile_name,
        ).await?;
        let paths = crate::accounting::accounts::tracking::load_account_full_paths(pool, &accounts)
            .await?.into_iter().collect();

        Ok(Self {
            paths,
            account_column,
            accounts_table,
        })
    }

    pub(super) fn apply(&self, row_id: i64, value: &mut serde_json::Value) -> Result<(), Status> {
        let Some(object) = value.as_object_mut() else {
            return Ok(());
        };
        if let Some(column) = &self.account_column {
            if let Some(stored) = object.get(column).filter(|value| !value.is_null()) {
                let account_id = match stored {
                    serde_json::Value::Number(value) => value.as_i64(),
                    serde_json::Value::String(value) => value.parse().ok(),
                    _ => None,
                }
                .ok_or_else(|| Status::internal("Stored account reference is invalid"))?;
                let path = self.paths.get(&account_id).ok_or_else(|| {
                    Status::internal(format!("Account {account_id} was not found"))
                })?;
                object.insert(column.clone(), serde_json::Value::String(path.clone()));
            }
        }
        if self.accounts_table {
            let path = self
                .paths
                .get(&row_id)
                .ok_or_else(|| Status::internal(format!("Account {row_id} was not found")))?;
            object.insert(
                ACCOUNT_API_COLUMN.to_string(),
                serde_json::Value::String(path.clone()),
            );
        }
        Ok(())
    }

    pub(super) fn row_display_columns(&self, columns: &[String]) -> Vec<String> {
        if self.accounts_table {
            vec![ACCOUNT_API_COLUMN.to_string()]
        } else {
            columns.to_vec()
        }
    }
}
