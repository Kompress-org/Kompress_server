use sqlx::PgConnection;
use tonic::Status;

use crate::capabilities::contracts::ColumnRestrictions;

pub(crate) async fn load(
    connection: &mut PgConnection,
    table_id: i64,
) -> Result<Vec<(i64, ColumnRestrictions)>, Status> {
    let policy_columns: Vec<i64> = sqlx::query_scalar!(
        "SELECT column_definition.id FROM table_definition_columns column_definition
         JOIN table_definitions definition ON definition.id = column_definition.table_definition_id
         WHERE definition.id = $1 AND definition.canonical_table_name IN ('transfer_settings', 'rounding_rules')",
        table_id,
    ).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    if !policy_columns.is_empty() {
        return Ok(policy_columns
            .into_iter()
            .map(|id| {
                (
                    id,
                    ColumnRestrictions {
                        remove_error: Some("server-e0e4c43e68d5"),
                        rename_error: Some("server-82db694b19e0"),
                        required: true,
                        ..Default::default()
                    },
                )
            })
            .collect());
    }
    let rounding_columns: Vec<i64> = sqlx::query_scalar!(
        "SELECT column_definition.id FROM table_definition_columns column_definition
         WHERE column_definition.table_definition_id = $1
           AND EXISTS (SELECT 1 FROM rounding_rules rule WHERE NOT rule.deleted
               AND column_definition.id IN (rule.amount_due_column_id, rule.amount_due_link_column_id,
                   rule.amount_paid_column_id, rule.payment_method_column_id))",
        table_id,
    ).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    let columns = sqlx::query!(
        r#"SELECT column_definition.id,
                  EXISTS (
                      SELECT 1
                      FROM profile_account_definitions account
                      WHERE account.account_column_id = column_definition.id
                  ) OR EXISTS (
                      SELECT 1
                      FROM table_accounting_definitions posting
                      WHERE posting.table_definition_id = column_definition.table_definition_id
                        AND column_definition.physical_name IN (
                            posting.name_physical_column,
                            posting.account_physical_column,
                            posting.tax_point_date_physical_column,
                            posting.debit_physical_column,
                            posting.credit_physical_column,
                            posting.accounting_amount_physical_column
                        )
                  ) AS "posting_column!",
                  EXISTS (
                      SELECT 1
                      FROM profile_account_definitions account
                      WHERE account.account_column_id = column_definition.id
                  ) OR EXISTS (
                      SELECT 1
                      FROM table_accounting_definitions posting
                      WHERE posting.table_definition_id = column_definition.table_definition_id
                        AND column_definition.physical_name IN (
                            posting.account_physical_column,
                            posting.tax_point_date_physical_column
                        )
                  ) AS "required!",
                  EXISTS (
                      SELECT 1
                      FROM profile_account_definitions account
                      WHERE account.account_column_id = column_definition.id
                  ) AS "account_catalog!"
           FROM table_definition_columns column_definition
           WHERE column_definition.table_definition_id = $1"#,
        table_id,
    )
    .fetch_all(connection)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Accounting column restrictions lookup failed: {error}"
        ))
    })?;
    Ok(columns.into_iter().filter_map(|column| {
        let (id, posting, required, account_catalog) =
            (column.id, column.posting_column, column.required, column.account_catalog);
        let rounding = rounding_columns.contains(&id);
        (posting || required || rounding).then_some((id, ColumnRestrictions {
            remove_error: (posting || rounding).then_some("Backend-managed accounting columns cannot be removed through PutTableDefinition"),
            rename_error: None,
            required,
            manual_index: if account_catalog {
                crate::capabilities::contracts::ManualIndexPolicy::Forbidden
            } else {
                crate::capabilities::contracts::ManualIndexPolicy::Allowed
            },
        }))
    }).collect())
}
