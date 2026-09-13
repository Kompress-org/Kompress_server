use common::proto::komp_ac::table_definition::{ColumnDefinition, MoneyRounding};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::table_definition::managed_table::{
    ManagedColumnDefinition, ManagedTableDefinition, ManagedTableKind, create_managed_table,
};

pub(crate) const TABLE: &str = "currency_revaluation_rules";

pub(crate) async fn provision(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile: &str,
) -> Result<(), Status> {
    sqlx::query(
        r#"SELECT id
           FROM schemas
           WHERE id = $1
           FOR UPDATE"#,
    )
    .bind(schema_id)
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let existing = sqlx::query_as::<_, (ManagedTableKind, bool)>(
        r#"SELECT table_kind, deleted
           FROM table_definitions
           WHERE schema_id = $1
             AND canonical_table_name = $2"#,
    )
    .bind(schema_id)
    .bind(TABLE)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if let Some((kind, deleted)) = existing {
        return if kind == ManagedTableKind::System && !deleted {
            Ok(())
        } else {
            Err(Status::failed_precondition(
                "The currency_revaluation_rules table name is reserved for accounting setup",
            ))
        };
    }
    let accounts = sqlx::query_scalar::<_, i64>(
        r#"SELECT id
           FROM table_definitions
           WHERE schema_id = $1
             AND table_name = 'ledger_accounts'
             AND deleted = FALSE"#,
    )
    .bind(schema_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let fields = [
        ("account", "LINK(ledger_accounts)", true),
        ("mode", "account_revaluation_mode", true),
        ("reason", "TEXT", false),
        ("adjustment_account", "LINK(ledger_accounts)", false),
        ("gain_account", "LINK(ledger_accounts)", false),
        ("loss_account", "LINK(ledger_accounts)", false),
        ("policy", "account_revaluation_policy", false),
        ("rate_source", "account_revaluation_source", false),
        ("period", "account_revaluation_period", false),
    ];
    create_managed_table(
        tx,
        &ManagedTableDefinition {
            default_currency: None,
            schema_id,
            global: false,
            profile_name: profile.to_string(),
            table_name: TABLE.to_string(),
            stored_columns: fields
                .iter()
                .map(|(name, kind, required)| ColumnDefinition {
                    name: (*name).to_string(),
                    field_type: (*kind).to_string(),
                    required: *required,
                    ..Default::default()
                })
                .collect(),
            columns: fields
                .iter()
                .enumerate()
                .map(|(index, (name, kind, required))| ManagedColumnDefinition {
                    ordinal: (index + 1) as i32,
                    display_name: (*name).to_string(),
                    physical_name: (*name).to_string(),
                    field_type: (*kind).to_string(),
                    rounding: MoneyRounding::None,
                    currency: None,
                    required: *required,
                    quantity_ledger: false,
                    boolean_ledger: 0,
                    generated_from_physical_column: None,
                    generated_role: None,
                    hidden_from_forms: false, invoice_template_managed: false, option_aliases: Vec::new(),
                })
                .collect(),
            indexes: vec!["account".to_string()],
            links: [
                "account",
                "adjustment_account",
                "gain_account",
                "loss_account",
            ]
            .iter()
            .map(|name| (accounts, (*name).to_string()))
            .collect(),
            row_display_columns: vec!["account".to_string(), "mode".to_string()],
            table_kind: ManagedTableKind::System,
        },
    )
    .await?;
    Ok(())
}
pub(crate) async fn provision_currency(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile: &str,
) -> Result<(), Status> {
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
        let tracking = crate::modules::accounting::accounts::tracking::resolve_account_tracking_relation(
            &mut **tx, profile,
        ).await?;
        let quote = |name: &str| format!("\"{}\"", name.replace('"', "\"\""));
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
