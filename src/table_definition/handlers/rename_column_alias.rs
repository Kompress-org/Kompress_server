use crate::table_definition::handlers::post_table_definition::{
    is_reserved_schema, validate_exact_identifier, validate_table_identifier,
};
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, RenameColumnAliasRequest, RenameColumnAliasResponse,
};
use sqlx::{FromRow, PgPool, Postgres, Transaction};
use tonic::Status;

#[derive(FromRow)]
struct RenameTableDefinition {
    id: i64,
    columns: serde_json::Value,
    table_kind: String,
}

pub async fn rename_column_alias(
    db_pool: &PgPool,
    request: RenameColumnAliasRequest,
) -> Result<RenameColumnAliasResponse, Status> {
    let profile_name = validate_exact_identifier(&request.profile_name, "Profile name")?;
    if is_reserved_schema(&profile_name) {
        return Err(Status::invalid_argument(
            "Profile name is reserved and cannot be used",
        ));
    }
    let table_name = validate_table_identifier(&request.table_name, "Table name")?;
    let old_column_name = validate_table_identifier(&request.old_column_name, "Old column name")?;
    let new_column_name = validate_table_identifier(&request.new_column_name, "New column name")?;

    if old_column_name == new_column_name {
        return Err(Status::invalid_argument(
            "Old column name and new column name must differ",
        ));
    }

    let mut tx = db_pool
        .begin()
        .await
        .map_err(|e| Status::internal(format!("Failed to start transaction: {}", e)))?;

    let response = execute_rename_column_alias(
        &mut tx,
        profile_name,
        table_name,
        old_column_name,
        new_column_name,
    )
    .await?;

    tx.commit()
        .await
        .map_err(|e| Status::internal(format!("Failed to commit transaction: {}", e)))?;

    Ok(response)
}

async fn execute_rename_column_alias(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: String,
    table_name: String,
    old_column_name: String,
    new_column_name: String,
) -> Result<RenameColumnAliasResponse, Status> {
    let schema = sqlx::query!("SELECT id FROM schemas WHERE name = $1", &profile_name)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| Status::internal(format!("Profile lookup failed: {}", e)))?
        .ok_or_else(|| Status::not_found("Profile not found"))?;

    let table_def = sqlx::query_as::<_, RenameTableDefinition>(
        r#"
        SELECT id, columns, table_kind
        FROM table_definitions
        WHERE schema_id = $1 AND table_name = $2
        "#,
    )
    .bind(schema.id)
    .bind(&table_name)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|e| Status::internal(format!("Table lookup failed: {}", e)))?
    .ok_or_else(|| Status::not_found("Table not found"))?;

    if table_def.table_kind == "system" {
        return Err(Status::failed_precondition(
            "System tables can only be modified through their dedicated backend APIs",
        ));
    }

    let generated_accounting_column = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM table_accounting_definitions accounting
               JOIN table_definition_columns column_definition
                 ON column_definition.table_definition_id = accounting.table_definition_id
               WHERE accounting.table_definition_id = $1
                 AND column_definition.display_name = $2
                 AND column_definition.physical_name IN (
                     accounting.name_physical_column,
                     accounting.tax_point_date_physical_column,
                     accounting.debit_physical_column,
                     accounting.credit_physical_column
                 )
           )"#,
    )
    .bind(table_def.id)
    .bind(&old_column_name)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to inspect accounting columns: {error}")))?;
    if generated_accounting_column {
        return Err(Status::failed_precondition(
            "Generated accounting columns cannot be renamed",
        ));
    }
    let generated_transfer_column = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM table_accounting_transfer_definitions transfer
               JOIN table_definition_columns column_definition
                 ON column_definition.table_definition_id = transfer.table_definition_id
               WHERE transfer.table_definition_id = $1
                 AND column_definition.display_name = $2
                 AND column_definition.physical_name IN (
                     transfer.source_period_physical_column,
                     transfer.source_account_physical_column,
                     transfer.source_book_balance_physical_column,
                     transfer.source_book_currency_physical_column,
                     transfer.source_denomination_quantity_physical_column,
                     transfer.source_denomination_currency_physical_column,
                     transfer.target_period_physical_column,
                     transfer.target_account_physical_column,
                     transfer.target_book_balance_physical_column,
                     transfer.target_book_currency_physical_column,
                     transfer.target_denomination_quantity_physical_column,
                     transfer.target_denomination_currency_physical_column
                 )
           )"#,
    )
    .bind(table_def.id)
    .bind(&old_column_name)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| {
        Status::internal(format!(
            "Failed to inspect accounting transfer columns: {error}"
        ))
    })?;
    if generated_transfer_column {
        return Err(Status::failed_precondition(
            "Generated accounting transfer columns cannot be renamed",
        ));
    }

    // Renaming touches no row. The data column is named by something the user
    // never sees and never changes, and every stored reference to it -- scripts,
    // dependencies, validation rules, links -- is by that same real name. So
    // there is nothing about holding data that makes a rename unsafe.

    let mut columns: Vec<ColumnDefinition> = serde_json::from_value(table_def.columns.clone())
        .map_err(|e| Status::internal(format!("Failed to parse table columns: {}", e)))?;

    let old_exists = columns.iter().any(|column| column.name == old_column_name);
    if !old_exists {
        return Err(Status::not_found(format!(
            "Column '{}' not found in table '{}'",
            old_column_name, table_name
        )));
    }

    let validation_locked = sqlx::query_scalar::<_, bool>(
        r#"
        SELECT COALESCE((
            SELECT locked
            FROM table_validation_rules
            WHERE table_def_id = $1 AND data_key = $2
        ), FALSE)
        "#,
    )
    .bind(table_def.id)
    .bind(&old_column_name)
    .fetch_one(&mut **tx)
    .await
    .map_err(|e| Status::internal(format!("Failed to check validation lock: {}", e)))?;

    if validation_locked {
        return Err(Status::failed_precondition(format!(
            "Validation for column '{}' is locked and the column cannot be renamed",
            old_column_name
        )));
    }

    if columns.iter().any(|column| column.name == new_column_name) {
        return Err(Status::already_exists(format!(
            "Column '{}' already exists in table '{}'",
            new_column_name, table_name
        )));
    }

    for column in &mut columns {
        if column.name == old_column_name {
            column.name = new_column_name.clone();
        }
    }

    let columns_json = serde_json::to_value(&columns)
        .map_err(|e| Status::internal(format!("Failed to serialize updated columns: {}", e)))?;

    sqlx::query(
        r#"
        UPDATE table_definitions
        SET columns = $1,
            row_display_columns = array_replace(row_display_columns, $3, $4),
            -- The index list names user columns too, so it is renamed with
            -- them. The physical index itself is on the real column and does
            -- not move.
            indexes = COALESCE(
                (
                    SELECT jsonb_agg(
                        CASE WHEN entry = to_jsonb($3::text)
                             THEN to_jsonb($4::text)
                             ELSE entry
                        END
                        ORDER BY position
                    )
                    FROM jsonb_array_elements(indexes) WITH ORDINALITY AS listed(entry, position)
                ),
                indexes
            )
        WHERE id = $2
        "#,
    )
    .bind(columns_json)
    .bind(table_def.id)
    .bind(&old_column_name)
    .bind(&new_column_name)
    .execute(&mut **tx)
    .await
    .map_err(|e| Status::internal(format!("Failed to update table definition: {}", e)))?;

    let mapping_update = sqlx::query!(
        r#"
        UPDATE table_definition_columns
        SET display_name = $1
        WHERE table_definition_id = $2 AND display_name = $3
        "#,
        &new_column_name,
        table_def.id,
        &old_column_name
    )
    .execute(&mut **tx)
    .await
    .map_err(|e| {
        if let Some(db_err) = e.as_database_error() {
            if db_err.constraint()
                == Some("table_definition_columns_table_definition_id_display_name_key")
            {
                return Status::already_exists(format!(
                    "Column '{}' already exists in table '{}'",
                    new_column_name, table_name
                ));
            }
        }
        Status::internal(format!("Failed to update column mapping: {}", e))
    })?;

    if mapping_update.rows_affected() != 1 {
        return Err(Status::not_found(format!(
            "Column mapping for '{}' not found in table '{}'",
            old_column_name, table_name
        )));
    }

    sqlx::query!(
        r#"
        UPDATE table_validation_rules
        SET data_key = $1
        WHERE table_def_id = $2 AND data_key = $3
        "#,
        &new_column_name,
        table_def.id,
        &old_column_name
    )
    .execute(&mut **tx)
    .await
    .map_err(|e| Status::internal(format!("Failed to update validation rules: {}", e)))?;


    record_column_alias_rename_history(
        tx,
        &profile_name,
        table_def.id,
        &table_name,
        &old_column_name,
        &new_column_name,
    )
    .await?;

    Ok(RenameColumnAliasResponse {
        success: true,
        message: format!(
            "Renamed column alias '{}' to '{}' in {}.{}",
            old_column_name, new_column_name, profile_name, table_name
        ),
    })
}


async fn record_column_alias_rename_history(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_definition_id: i64,
    table_name: &str,
    old_column_name: &str,
    new_column_name: &str,
) -> Result<(), Status> {
    sqlx::query!(
        r#"
        INSERT INTO column_alias_rename_history (
            profile_name,
            table_definition_id,
            table_name,
            old_column_name,
            new_column_name
        )
        VALUES ($1, $2, $3, $4, $5)
        "#,
        profile_name,
        table_definition_id,
        table_name,
        old_column_name,
        new_column_name
    )
    .execute(&mut **tx)
    .await
    .map_err(|e| {
        Status::internal(format!(
            "Failed to record column alias rename history: {}",
            e
        ))
    })?;

    Ok(())
}
