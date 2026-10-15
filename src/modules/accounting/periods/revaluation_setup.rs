use common::proto::komp_ac::table_definition::ColumnDefinition;
use sqlx::{Postgres, Transaction};
use tonic::Status;

pub(crate) const TABLE: &str = "currency_revaluation_rules";

pub(crate) async fn provision_currency(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile: &str,
) -> Result<(), Status> {
    let selected = crate::capabilities::for_profile_on(&mut **tx, profile).await?;
    if !selected.contains("accounting") || !selected.contains("exchange_rates") {
        return Ok(());
    }
    let table = sqlx::query_scalar::<_, String>(
        r#"SELECT definition.table_name
           FROM profile_account_definitions account_catalogue
           JOIN table_definitions definition
             ON definition.id = account_catalogue.table_definition_id
           WHERE account_catalogue.schema_id = $1
             AND NOT EXISTS (
                 SELECT 1
                 FROM table_definition_columns column_definition
                 WHERE column_definition.table_definition_id = definition.id
                   AND LOWER(column_definition.field_type) = 'account_currency'
             )"#,
    )
    .bind(schema_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if let Some(table_name) = table {
        use crate::table_definition::operations::add_table_columns::{
            execute_add_columns, prepare_add_columns,
        };
        let prepared = prepare_add_columns(
            common::proto::komp_ac::table_definition::AddTableColumnsRequest {
                profile_name: profile.to_string(),
                table_name: table_name.clone(),
                columns: vec![ColumnDefinition {
                    name: "Account currency".to_string(),
                    field_type: "account_currency".to_string(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        )?;
        execute_add_columns(tx, prepared).await?;
        let (account_column, currency_column) = sqlx::query_as::<_, (String, String)>(
            r#"SELECT account_column.physical_name, currency_column.physical_name
               FROM profile_account_definitions account_catalogue
               JOIN table_definition_columns account_column
                 ON account_column.id = account_catalogue.account_column_id
               JOIN table_definition_columns currency_column
                 ON currency_column.table_definition_id = account_catalogue.table_definition_id
                AND LOWER(currency_column.field_type) = 'account_currency'
               WHERE account_catalogue.schema_id = $1"#,
        )
        .bind(schema_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        let tracking =
            crate::modules::accounting::accounts::tracking::resolve_account_tracking_relation(
                &mut **tx, profile,
            )
            .await?;
        let quote = crate::catalog::shared::schema_qualifier::quote_identifier;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"UPDATE {profile}.{table} account_catalogue
               SET {currency_column} = ledger.denomination_currency
               FROM {ledger} ledger
               WHERE ledger.id = account_catalogue.{account_column}
                 AND account_catalogue.deleted = FALSE"#,
            profile = quote(profile),
            ledger = tracking.table(),
            table = quote(&table_name),
            currency_column = quote(&currency_column),
            account_column = quote(&account_column),
        )))
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    }
    Ok(())
}
