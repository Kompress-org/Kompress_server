use std::collections::{BTreeMap, BTreeSet, HashMap};

use common::system_column::{ACCOUNT_API_COLUMN, ACCOUNT_REFERENCE_COLUMN};
use sqlx::{AssertSqlSafe, PgPool, Row};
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

        let qualified_accounts = format!(
            "\"{}\".\"{}\"",
            profile_name.replace('"', "\"\""),
            LEDGER_ACCOUNTS_TABLE_NAME,
        );
        let rows = sqlx::query(AssertSqlSafe(format!(
            "SELECT id, segment, parent_account_id FROM {qualified_accounts} WHERE deleted = FALSE"
        )))
        .fetch_all(pool)
        .await
        .map_err(|error| Status::internal(format!("Account path lookup failed: {error}")))?;
        let mut nodes = BTreeMap::new();
        for row in rows {
            let id: i64 = row
                .try_get("id")
                .map_err(|error| Status::internal(format!("Account id read failed: {error}")))?;
            let segment: String = row.try_get("segment").map_err(|error| {
                Status::internal(format!("Account segment read failed: {error}"))
            })?;
            let parent: Option<i64> = row.try_get("parent_account_id").map_err(|error| {
                Status::internal(format!("Account parent read failed: {error}"))
            })?;
            nodes.insert(id, (segment, parent));
        }

        let mut paths = HashMap::new();
        for &id in nodes.keys() {
            let mut segments = Vec::new();
            let mut visited = BTreeSet::new();
            let mut current = Some(id);
            while let Some(node_id) = current {
                if !visited.insert(node_id) {
                    return Err(Status::internal(
                        "Stored account hierarchy contains a cycle",
                    ));
                }
                let (segment, parent) = nodes
                    .get(&node_id)
                    .ok_or_else(|| Status::internal(format!("Account {node_id} was not found")))?;
                segments.push(segment.clone());
                current = *parent;
            }
            segments.reverse();
            paths.insert(id, segments.join("/"));
        }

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
