use common::proto::komp_ac::table_definition::{ColumnDefinition, MoneyRounding};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::table_definition::managed_table::{
    ManagedColumnDefinition, ManagedTableDefinition, ManagedTableKind, create_managed_table,
};

use super::relations::QUANTITY_LEDGER_TABLE_NAME;

const QUANTITY_LEDGER_COLUMNS: [(&str, &str); 6] = [
    ("name", "TEXT"),
    ("type", "SMALLINT"),
    ("unit", "TEXT"),
    ("sub", "NUMERIC"),
    ("add", "NUMERIC"),
    ("balance", "NUMERIC"),
];

pub async fn provision_quantity_ledger_system_table(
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

    let existing_kind = sqlx::query_scalar::<_, ManagedTableKind>(
        r#"SELECT table_kind
           FROM table_definitions
           WHERE schema_id = $1 AND table_name = $2"#,
    )
    .bind(schema_id)
    .bind(QUANTITY_LEDGER_TABLE_NAME)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to inspect quantity ledger metadata: {error}"
        ))
    })?;
    if let Some(existing_kind) = existing_kind {
        if existing_kind == ManagedTableKind::System {
            return Ok(());
        }
        return Err(Status::failed_precondition(format!(
            "Profile '{profile_name}' contains a conflicting '{QUANTITY_LEDGER_TABLE_NAME}' table"
        )));
    }

    create_managed_table(tx, &managed_quantity_ledger_table(schema_id, profile_name)?).await?;

    let table = format!(
        "{}.{}",
        quote_identifier(profile_name),
        quote_identifier(QUANTITY_LEDGER_TABLE_NAME)
    );
    execute_ddl(
        tx,
        format!(
            r#"ALTER TABLE {table}
                   ALTER COLUMN name SET NOT NULL,
                   ALTER COLUMN "type" SET NOT NULL,
                   ALTER COLUMN unit SET NOT NULL,
                   ALTER COLUMN balance SET NOT NULL,
                   ALTER COLUMN created_at SET NOT NULL,
                   ADD CONSTRAINT quantity_ledger_deleted_false CHECK (deleted = FALSE),
                   ADD CONSTRAINT quantity_ledger_revision_one CHECK (row_revision = 1),
                   ADD CONSTRAINT quantity_ledger_name_present CHECK (length(btrim(name)) > 0),
                   ADD CONSTRAINT quantity_ledger_type_valid CHECK ("type" IN (1, 2, 3)),
                   ADD CONSTRAINT quantity_ledger_unit_present CHECK (length(btrim(unit)) > 0),
                   ADD CONSTRAINT quantity_ledger_one_change CHECK (
                       ("sub" IS NULL AND "add" > 0)
                       OR ("add" IS NULL AND "sub" > 0)
                   )"#
        ),
        "apply quantity ledger behavior",
    )
    .await?;
    execute_ddl(
        tx,
        format!("CREATE INDEX quantity_ledger_name_latest ON {table} (name, id DESC)"),
        "index current quantity balances",
    )
    .await?;

    Ok(())
}

fn managed_quantity_ledger_table(
    schema_id: i64,
    profile_name: &str,
) -> Result<ManagedTableDefinition, Status> {
    let stored_columns = QUANTITY_LEDGER_COLUMNS
        .iter()
        .map(|(name, field_type)| ColumnDefinition {
            name: (*name).to_string(),
            field_type: (*field_type).to_string(),
            rounding: MoneyRounding::None.into(),
            quantity_ledger: false,
            boolean_ledger: 0,
            currency: String::new(),
            required: false,
            linked_value: None,
        })
        .collect::<Vec<_>>();
    let columns = QUANTITY_LEDGER_COLUMNS
        .iter()
        .enumerate()
        .map(|(index, (name, field_type))| {
            Ok(ManagedColumnDefinition {
                ordinal: i32::try_from(index + 1)
                    .map_err(|_| crate::error::internal("Quantity ledger column ordinal overflow"))?,
                display_name: (*name).to_string(),
                physical_name: (*name).to_string(),
                field_type: (*field_type).to_string(),
                rounding: MoneyRounding::None,
                currency: None,
                required: false,
                quantity_ledger: false,
                boolean_ledger: 0,
                            // A system table's columns are declared, not generated.
                generated_from_physical_column: None,
                generated_role: None,
                    hidden_from_forms: false, invoice_template_managed: false, option_aliases: Vec::new(),
            })
        })
        .collect::<Result<Vec<_>, Status>>()?;

    Ok(ManagedTableDefinition {
        default_currency: None,
        schema_id,
        global: false,
        profile_name: profile_name.to_string(),
        table_name: QUANTITY_LEDGER_TABLE_NAME.to_string(),
        stored_columns,
        columns,
        indexes: Vec::new(),
        links: Vec::new(),
        row_display_columns: vec!["name".to_string()],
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
