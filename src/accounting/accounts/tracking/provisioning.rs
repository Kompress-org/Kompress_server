use common::proto::komp_ac::table_definition::{ColumnDefinition, MoneyRounding};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::table_definition::managed_table::{
    ManagedColumnDefinition, ManagedTableDefinition, ManagedTableKind, create_managed_table,
};

use super::relations::LEDGER_ACCOUNTS_TABLE_NAME;

const ACCOUNT_COLUMNS: [(&str, &str); 11] = [
    ("segment", "TEXT"),
    ("parent_account_id", "BIGINT"),
    ("denomination_currency", "TEXT"),
    ("debit", "NUMERIC"),
    ("credit", "NUMERIC"),
    ("subaccount_debit", "NUMERIC"),
    ("subaccount_credit", "NUMERIC"),
    ("closed", "NUMERIC"),
    ("open", "NUMERIC"),
    ("total", "NUMERIC"),
    ("denomination_balance", "NUMERIC"),
];

pub async fn provision_accounts_system_table(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile_name: &str,
) -> Result<(), Status> {
    let stored_profile_name =
        sqlx::query_scalar::<_, String>("SELECT name FROM schemas WHERE id = $1 FOR UPDATE")
            .bind(schema_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(|error| crate::error::internal(format!("Failed to lock profile metadata: {error}")))?
            .ok_or_else(|| Status::not_found(format!("Profile ID {schema_id} was not found")))?;
    if stored_profile_name != profile_name {
        return Err(Status::failed_precondition(format!(
            "Profile ID {schema_id} is named '{stored_profile_name}', not '{profile_name}'"
        )));
    }

    let existing_kind = sqlx::query_scalar::<_, String>(
        r#"SELECT table_kind
           FROM table_definitions
           WHERE schema_id = $1 AND table_name = $2"#,
    )
    .bind(schema_id)
    .bind(LEDGER_ACCOUNTS_TABLE_NAME)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to inspect account metadata: {error}")))?;
    if let Some(existing_kind) = existing_kind {
        if existing_kind == "system" {
            return Ok(());
        }
        return Err(Status::failed_precondition(format!(
            "Profile '{profile_name}' contains a conflicting '{LEDGER_ACCOUNTS_TABLE_NAME}' table"
        )));
    }

    create_managed_table(tx, &managed_accounts_table(schema_id, profile_name)?).await?;

    let table = format!(
        "{}.{}",
        quote_identifier(profile_name),
        quote_identifier(LEDGER_ACCOUNTS_TABLE_NAME)
    );
    let journal_lines = format!(
        "{}.{}",
        quote_identifier(profile_name),
        quote_identifier(crate::accounting::relations::JOURNAL_LINES_TABLE_NAME)
    );
    let currency = sqlx::query_scalar::<_, Option<String>>(
        r#"SELECT accounting_currency FROM schemas WHERE id = $1"#,
    )
    .bind(schema_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load accounting currency: {error}")))?
    .ok_or_else(|| crate::error::internal("General ledger currency is missing"))?;
    execute_ddl(
        tx,
        format!(
            r#"ALTER TABLE {table}
                   ALTER COLUMN segment SET NOT NULL,
                   ALTER COLUMN denomination_currency SET DEFAULT '{}',
                   ALTER COLUMN denomination_currency SET NOT NULL,
                   ALTER COLUMN debit SET DEFAULT 0,
                   ALTER COLUMN debit SET NOT NULL,
                   ALTER COLUMN credit SET DEFAULT 0,
                   ALTER COLUMN credit SET NOT NULL,
                   ALTER COLUMN subaccount_debit SET DEFAULT 0,
                   ALTER COLUMN subaccount_debit SET NOT NULL,
                   ALTER COLUMN subaccount_credit SET DEFAULT 0,
                   ALTER COLUMN subaccount_credit SET NOT NULL,
                   ALTER COLUMN closed SET DEFAULT 0,
                   ALTER COLUMN closed SET NOT NULL,
                   ALTER COLUMN open SET DEFAULT 0,
                   ALTER COLUMN open SET NOT NULL,
                   ALTER COLUMN total SET DEFAULT 0,
                   ALTER COLUMN total SET NOT NULL,
                   ALTER COLUMN denomination_balance SET DEFAULT 0,
                   ALTER COLUMN denomination_balance SET NOT NULL,
                   ADD CONSTRAINT ledger_accounts_deleted_false CHECK (deleted = FALSE),
                   ADD CONSTRAINT ledger_accounts_segment_present CHECK (
                       length(segment) > 0
                   ),
                   ADD CONSTRAINT ledger_accounts_parent_fk
                       FOREIGN KEY (parent_account_id) REFERENCES {table}(id),
                   ADD CONSTRAINT ledger_accounts_denomination_currency_format
                       CHECK (denomination_currency ~ '^[A-Z]{{3}}$'),
                   ADD CONSTRAINT ledger_accounts_debit_nonnegative CHECK (debit >= 0),
                   ADD CONSTRAINT ledger_accounts_credit_nonnegative CHECK (credit >= 0),
                   ADD CONSTRAINT ledger_accounts_subaccount_debit_nonnegative
                       CHECK (subaccount_debit >= 0),
                   ADD CONSTRAINT ledger_accounts_subaccount_credit_nonnegative
                       CHECK (subaccount_credit >= 0),
                   ADD CONSTRAINT ledger_accounts_sibling_unique
                       UNIQUE NULLS NOT DISTINCT (
                           parent_account_id, segment
                       )"#,
            currency.replace('\'', "''")
        ),
        "apply account tracking behavior",
    )
    .await?;
    execute_ddl(
        tx,
        format!(
            r#"ALTER TABLE {journal_lines}
                   ADD CONSTRAINT journal_lines_account_fk
                       FOREIGN KEY (account_id) REFERENCES {table}(id)"#
        ),
        "link journal lines to accounts",
    )
    .await?;
    backfill_accounts(tx, profile_name).await?;

    Ok(())
}

async fn backfill_accounts(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
) -> Result<(), Status> {
    let accounting =
        crate::accounting::relations::resolve_accounting_relations_in_transaction(tx, profile_name)
            .await?;
    let journal_ids = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} ORDER BY id",
        accounting.general_ledger()
    )))
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to load journals for account tracking backfill: {error}"
        ))
    })?;
    for journal_id in journal_ids {
        super::projection::record_existing_journal_lines(tx, &accounting, journal_id).await?;
    }
    Ok(())
}

fn managed_accounts_table(
    schema_id: i64,
    profile_name: &str,
) -> Result<ManagedTableDefinition, Status> {
    let stored_columns = ACCOUNT_COLUMNS
        .iter()
        .map(|(name, field_type)| ColumnDefinition {
            name: (*name).to_string(),
            field_type: (*field_type).to_string(),
            rounding: MoneyRounding::None.into(),
            quantity_ledger: false,
            currency: String::new(),
            required: false,
        })
        .collect::<Vec<_>>();
    let columns = ACCOUNT_COLUMNS
        .iter()
        .enumerate()
        .map(|(index, (name, field_type))| {
            Ok(ManagedColumnDefinition {
                ordinal: i32::try_from(index + 1)
                    .map_err(|_| crate::error::internal("Account column ordinal overflow"))?,
                display_name: (*name).to_string(),
                physical_name: (*name).to_string(),
                field_type: (*field_type).to_string(),
                rounding: MoneyRounding::None,
                currency: None,
                required: false,
                quantity_ledger: false,
                            // A system table's columns are declared, not generated.
                generated_from_display_name: None,
                generated_role: None,
            })
        })
        .collect::<Result<Vec<_>, Status>>()?;

    Ok(ManagedTableDefinition {
        schema_id,
        global: false,
        profile_name: profile_name.to_string(),
        table_name: LEDGER_ACCOUNTS_TABLE_NAME.to_string(),
        stored_columns,
        columns,
        indexes: vec![
            "segment".to_string(),
            "parent_account_id".to_string(),
            "denomination_currency".to_string(),
        ],
        links: Vec::new(),
        accounting_transfer: false,
        row_display_columns: vec!["segment".to_string()],
        table_kind: ManagedTableKind::System,
    })
}

async fn execute_ddl(
    tx: &mut Transaction<'_, Postgres>,
    sql: String,
    action: &str,
) -> Result<(), Status> {
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .execute(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to {action}: {error}")))?;
    Ok(())
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}
