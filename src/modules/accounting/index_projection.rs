use std::collections::HashMap;

use serde_json::Value;
use sqlx::PgConnection;
use tonic::Status;

use crate::capabilities::contracts::IndexProjection;
use crate::catalog::shared::row_data::PhysicalRow;

pub(crate) struct AccountIndexProjection {
    column: String,
    paths: HashMap<i64, String>,
}

pub(crate) async fn load(
    connection: &mut PgConnection,
    profile_name: &str,
    table_definition_id: i64,
) -> Result<Vec<AccountIndexProjection>, Status> {
    let Some(binding) =
        super::value_binding::load_account_binding(&mut *connection, table_definition_id).await?
    else {
        return Ok(Vec::new());
    };
    let accounts = super::accounts::tracking::resolve_account_tracking_relation(
        &mut *connection,
        profile_name,
    )
    .await?;
    let paths = super::accounts::tracking::load_account_full_paths(connection, &accounts)
        .await?
        .into_iter()
        .collect();
    Ok(vec![AccountIndexProjection {
        column: binding.physical_name().to_string(),
        paths,
    }])
}

impl IndexProjection for AccountIndexProjection {
    fn apply(&self, _row_id: i64, row: &mut PhysicalRow<Value>) -> Result<(), Status> {
        let Some(stored) = row.get(&self.column).filter(|value| !value.is_null()) else {
            return Ok(());
        };
        let account_id = stored
            .as_i64()
            .or_else(|| stored.as_str().and_then(|value| value.parse().ok()))
            .ok_or_else(|| {
                crate::error::internal(format!(
                    "Stored account reference in '{}' is invalid",
                    self.column
                ))
            })?;
        let path = self
            .paths
            .get(&account_id)
            .ok_or_else(|| crate::error::internal(format!("Account {account_id} was not found")))?;
        row.insert(self.column.clone(), Value::String(path.clone()));
        Ok(())
    }
}

#[cfg(test)]
pub(crate) fn project_account_path(
    raw_json: Value,
    column: Option<&str>,
    paths: &HashMap<i64, String>,
) -> Result<Value, Status> {
    let Some(column) = column else {
        return Ok(raw_json);
    };
    let Value::Object(object) = raw_json else {
        return Err(crate::error::internal(
            "Indexed storage row is not an object",
        ));
    };
    let mut row = PhysicalRow::from_storage(object.into_iter().collect());
    let projections = crate::capabilities::IndexProjections::new(vec![AccountIndexProjection {
        column: column.to_string(),
        paths: paths.clone(),
    }]);
    projections.apply(1, &mut row)?;
    Ok(Value::Object(row.into_inner().into_iter().collect()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn accounting_reference_is_projected_as_its_public_path() {
        assert_eq!(
            project_account_path(
                json!({"account_id": 1}),
                Some("account_id"),
                &HashMap::from([(1, "501/100".to_string())]),
            )
            .unwrap(),
            json!({"account_id": "501/100"})
        );
    }

    #[test]
    fn account_full_path_projection_rejects_missing_and_invalid_references() {
        let paths = HashMap::from([(42, "Assets/Bank/Main".to_string())]);
        for raw in [
            json!({"7": 99}),
            json!({"7": true}),
            json!({"7": "Assets/Bank/Main"}),
        ] {
            assert!(project_account_path(raw, Some("7"), &paths).is_err());
        }
        for raw in [json!({}), json!({"7": null})] {
            assert_eq!(
                project_account_path(raw.clone(), Some("7"), &paths).unwrap(),
                raw
            );
        }
        assert_eq!(
            project_account_path(json!({"7": "42", "account_id": 99}), Some("7"), &paths).unwrap(),
            json!({"7": "Assets/Bank/Main", "account_id": 99}),
        );
    }
}
