use std::collections::HashMap;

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
    let paths = super::accounts::tracking::load_account_numbers(connection, &accounts)
        .await?
        .into_iter()
        .map(|(id, number)| (id, number.to_string()))
        .collect();
    Ok(vec![AccountIndexProjection {
        column: binding.physical_name().to_string(),
        paths,
    }])
}

impl IndexProjection for AccountIndexProjection {
    fn apply(&self, _row_id: i64, row: &mut PhysicalRow<String>) -> Result<(), Status> {
        let Some(stored) = row.get(&self.column) else {
            return Ok(());
        };
        let account_id = stored.parse::<i64>().map_err(|_| {
            crate::error::internal(format!(
                "Stored account reference in '{}' is invalid",
                self.column
            ))
        })?;
        let path = self
            .paths
            .get(&account_id)
            .ok_or_else(|| crate::error::internal(format!("Account {account_id} was not found")))?;
        row.insert(self.column.clone(), path.clone());
        Ok(())
    }

    fn owned_column(&self) -> Option<&str> {
        Some(&self.column)
    }
}

#[cfg(test)]
pub(crate) fn project_account_number(
    values: HashMap<String, String>,
    column: Option<&str>,
    paths: &HashMap<i64, String>,
) -> Result<PhysicalRow<String>, Status> {
    let mut row = PhysicalRow::from_storage(values);
    let Some(column) = column else {
        return Ok(row);
    };
    let projections = crate::capabilities::IndexProjections::new(vec![AccountIndexProjection {
        column: column.to_string(),
        paths: paths.clone(),
    }]);
    projections.apply(1, &mut row)?;
    Ok(row)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn values(entries: &[(&str, &str)]) -> HashMap<String, String> {
        entries
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect()
    }

    #[test]
    fn accounting_reference_is_projected_as_its_public_path() {
        assert_eq!(
            project_account_number(
                values(&[("account_id", "1")]),
                Some("account_id"),
                &HashMap::from([(1, "501100".to_string())]),
            )
            .unwrap()
            .into_inner(),
            values(&[("account_id", "501100")])
        );
    }

    #[test]
    fn account_number_projection_rejects_missing_and_invalid_references() {
        let paths = HashMap::from([(42, "221201".to_string())]);
        for stored in ["99", "true", "221201"] {
            assert!(project_account_number(values(&[("7", stored)]), Some("7"), &paths).is_err());
        }
        assert!(
            project_account_number(HashMap::new(), Some("7"), &paths)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            project_account_number(values(&[("7", "42"), ("account_id", "99")]), Some("7"), &paths)
                .unwrap()
                .into_inner(),
            values(&[("7", "221201"), ("account_id", "99")]),
        );
    }
}
