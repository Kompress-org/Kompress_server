use std::collections::HashMap;

use common::system_column::ACCOUNT_API_COLUMN;
use sqlx::PgPool;
use tonic::Status;

use super::LEDGER_ACCOUNTS_TABLE_NAME;

pub(crate) struct AccountNumberProjection {
    paths: HashMap<i64, String>,
    account_column: Option<String>,
    accounts_table: bool,
}

impl AccountNumberProjection {
    pub(super) async fn load(
        pool: &PgPool,
        profile_name: &str,
        table_name: &str,
        physical_to_display: &HashMap<String, String>,
    ) -> Result<Self, Status> {
        let table = crate::catalog::shared::table_resolution::resolve_visible_table(
            pool,
            profile_name,
            table_name,
        )
        .await?;
        let binding =
            super::value_binding::load_account_binding(pool, table.table_definition_id).await?;
        let account_column = binding
            .map(|binding| {
                physical_to_display
                    .get(binding.physical_name())
                    .cloned()
                    .ok_or_else(|| crate::error::internal("Account column has no public alias"))
            })
            .transpose()?;
        let accounts_table = table_name == LEDGER_ACCOUNTS_TABLE_NAME;
        if account_column.is_none() && !accounts_table {
            return Ok(Self {
                paths: HashMap::new(),
                account_column,
                accounts_table,
            });
        }

        let accounts =
            crate::modules::accounting::accounts::tracking::resolve_account_tracking_relation(
                pool,
                profile_name,
            )
            .await?;
        let mut connection = pool.acquire().await.map_err(crate::error::internal)?;
        let paths = crate::modules::accounting::accounts::tracking::load_account_numbers(
            &mut connection, &accounts,
        )
        .await?
        .into_iter()
        .map(|(id, number)| (id, number.to_string()))
        .collect();

        Ok(Self {
            paths,
            account_column,
            accounts_table,
        })
    }
}

impl crate::capabilities::contracts::PublicProjection for AccountNumberProjection {
    fn apply(&self, row_id: i64, value: &mut serde_json::Value) -> Result<(), Status> {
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
                .ok_or_else(|| crate::error::internal("Stored account reference is invalid"))?;
                let path = self.paths.get(&account_id).ok_or_else(|| {
                    crate::error::internal(format!("Account {account_id} was not found"))
                })?;
                object.insert(column.clone(), serde_json::Value::String(path.clone()));
            }
        }
        if self.accounts_table {
            let path = self
                .paths
                .get(&row_id)
                .ok_or_else(|| crate::error::internal(format!("Account {row_id} was not found")))?;
            object.insert(
                ACCOUNT_API_COLUMN.to_string(),
                serde_json::Value::String(path.clone()),
            );
        }
        Ok(())
    }

    fn row_display_columns(&self, _columns: &[String]) -> Option<Vec<String>> {
        if self.accounts_table {
            Some(vec![ACCOUNT_API_COLUMN.to_string()])
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capabilities::PublicProjections;
    use serde_json::json;

    #[test]
    fn prepared_public_projection_uses_public_aliases_only() {
        let projections = PublicProjections::new(vec![AccountNumberProjection {
            paths: HashMap::from([(42, "22120".to_string())]),
            account_column: Some("Renamed Account".to_string()),
            accounts_table: false,
        }]);
        let mut output = json!({"Renamed Account": 42, "account_id": 99});
        projections.apply(1, &mut output).unwrap();
        assert_eq!(
            output,
            json!({"Renamed Account": "22120", "account_id": 99})
        );
        assert_eq!(
            projections.row_display_columns(&["Renamed Account".to_string()]),
            ["Renamed Account"]
        );
        for value in [json!(99), json!(true), json!("22120")] {
            assert!(
                projections
                    .apply(1, &mut json!({"Renamed Account": value}))
                    .is_err()
            );
        }
    }

    #[test]
    fn managed_catalog_projection_exposes_the_row_number_as_its_display_value() {
        let projections = PublicProjections::new(vec![AccountNumberProjection {
            paths: HashMap::from([(42, "22120".to_string())]),
            account_column: None,
            accounts_table: true,
        }]);
        let mut output = json!({"number": "22120"});
        projections.apply(42, &mut output).unwrap();
        assert_eq!(output, json!({"number": "22120", "account": "22120"}));
        assert_eq!(
            projections.row_display_columns(&["number".to_string()]),
            ["account"]
        );
        assert!(projections.apply(99, &mut json!({})).is_err());
    }
}
