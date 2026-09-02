use crate::table_definition::models::{
    is_accounting_transfer_generated_type, map_field_type,
    ACCOUNT_BALANCE_SIDE_FIELD_TYPE, ACCOUNT_STATEMENT_CLASS_FIELD_TYPE,
};
use crate::table_definition::operations::post_table_definition::{
    is_reserved_schema, validate_profile_scope, validate_table_identifier,
};
use crate::table_validation::config::{
    deserialize_field_validation, serialize_field_validation,
};
use crate::catalog::object_naming::required_constraint_name;
use crate::table_definition::managed_table::active_required_constraint_clause;
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, SetColumnRequiredRequest, SetColumnRequiredResponse,
};
use sqlx::{FromRow, PgPool};
use tonic::Status;

#[derive(FromRow)]
struct RequiredTable {
    id: i64,
    row_revision: i64,
    columns: serde_json::Value,
    table_kind: String,
}

#[derive(FromRow)]
struct RequiredColumn {
    display_name: String,
    physical_name: String,
    field_type: String,
    hidden_from_forms: bool,
    generated_from_physical_column: Option<String>,
    intrinsically_required: bool,
}

#[derive(FromRow)]
struct ValidationRule {
    config: serde_json::Value,
    locked: bool,
}

pub async fn set_column_required(
    db_pool: &PgPool,
    request: SetColumnRequiredRequest,
) -> Result<SetColumnRequiredResponse, Status> {
    let profile_name = validate_profile_scope(&request.profile_name)?;
    if is_reserved_schema(&profile_name) {
        return Err(Status::invalid_argument(
            "Profile name is reserved and cannot be used",
        ));
    }
    let table_name = validate_table_identifier(&request.table_name, "Table name")?;
    if request.column_id < 1 {
        return Err(Status::invalid_argument("Column id must be positive"));
    }
    if request.expected_row_version < 1 {
        return Err(Status::invalid_argument(
            "Expected table-definition row version must be positive",
        ));
    }

    let mut tx = db_pool
        .begin()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to start transaction: {error}")))?;
    let resolved = crate::catalog::table_resolution::resolve_visible_table(
        &mut *tx,
        &profile_name,
        &table_name,
    )
    .await?;
    let table = sqlx::query_as::<_, RequiredTable>(
        r#"SELECT id, row_revision, columns, table_kind
           FROM table_definitions
           WHERE id = $1
           FOR UPDATE"#,
    )
    .bind(resolved.table_definition_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Table lookup failed: {error}")))?
    .ok_or_else(|| Status::not_found("Table not found"))?;

    if table.table_kind != "dynamic" {
        return Err(Status::failed_precondition(
            "System tables can only be modified through their dedicated backend APIs",
        ));
    }
    if table.row_revision != request.expected_row_version {
        return Err(Status::failed_precondition(format!(
            "Table definition changed after it was loaded (loaded version {}, current version {}). Your changes were not applied.",
            request.expected_row_version, table.row_revision
        )));
    }

    let column = sqlx::query_as::<_, RequiredColumn>(
        r#"SELECT column_definition.display_name, column_definition.physical_name,
                  column_definition.field_type, column_definition.hidden_from_forms,
                  column_definition.generated_from_physical_column,
                  EXISTS (
                    SELECT 1 FROM profile_account_definitions account_definition
                    WHERE account_definition.account_column_id = column_definition.id
                  ) OR EXISTS (
                    SELECT 1 FROM table_accounting_definitions accounting_definition
                    WHERE accounting_definition.table_definition_id = column_definition.table_definition_id
                      AND column_definition.physical_name IN (
                        accounting_definition.account_physical_column,
                        accounting_definition.tax_point_date_physical_column
                      )
                  ) OR (
                    $3 = 'custom_exchange_rates'
                    AND column_definition.display_name <> 'note'
                  ) AS intrinsically_required
           FROM table_definition_columns column_definition
           WHERE column_definition.table_definition_id = $1
             AND column_definition.id = $2"#,
    )
    .bind(table.id)
    .bind(request.column_id)
    .bind(&resolved.table_name)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Column lookup failed: {error}")))?
    .ok_or_else(|| {
        Status::invalid_argument(format!(
            "Column id {} does not belong to table '{}'",
            request.column_id, table_name
        ))
    })?;

    let mut definitions = serde_json::from_value::<Vec<ColumnDefinition>>(table.columns)
        .map_err(|error| crate::error::internal(format!("Failed to parse table columns: {error}")))?;
    let definition = definitions
        .iter_mut()
        .find(|definition| definition.name == column.display_name)
        .ok_or_else(|| {
            crate::error::internal(format!(
                "Column definition for '{}' is missing",
                column.display_name
            ))
        })?;

    let validation_rule = sqlx::query_as::<_, ValidationRule>(
        r#"SELECT config, locked
           FROM table_validation_rules
           WHERE table_def_id = $1 AND data_key = $2
           FOR UPDATE"#,
    )
    .bind(table.id)
    .bind(&column.physical_name)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Validation lookup failed: {error}")))?
    .ok_or_else(|| {
        crate::error::internal(format!(
            "Validation metadata for '{}' is missing",
            column.display_name
        ))
    })?;
    let mut validation = deserialize_field_validation(
        column.physical_name.clone(),
        validation_rule.config,
    )
    .map_err(|error| {
        crate::error::internal(format!(
            "Invalid validation metadata for '{}': {error}",
            column.display_name
        ))
    })?;

    if definition.required == request.required && validation.required == request.required {
        tx.commit().await.map_err(|error| {
            crate::error::internal(format!("Failed to commit transaction: {error}"))
        })?;
        return Ok(SetColumnRequiredResponse {
            success: true,
            column_id: request.column_id,
            required: request.required,
            row_version: table.row_revision,
        });
    }
    if !request.required && column.intrinsically_required {
        return Err(Status::failed_precondition(format!(
            "Column '{}' is required by its backend-managed behavior",
            column.display_name
        )));
    }
    if column.generated_from_physical_column.is_some()
        || is_accounting_transfer_generated_type(&column.field_type)
    {
        return Err(Status::failed_precondition(format!(
            "Generated column '{}' cannot have its required setting changed directly",
            column.display_name
        )));
    }
    if request.required && column.hidden_from_forms {
        return Err(Status::failed_precondition(format!(
            "Column '{}' is hidden from forms and cannot be required",
            column.display_name
        )));
    }
    if validation.required != request.required && validation_rule.locked {
        return Err(Status::failed_precondition(format!(
            "Validation for column '{}' is locked and cannot be changed",
            column.display_name
        )));
    }

    if request.required {
        let lock_sql = format!(
            "LOCK TABLE {}.{} IN SHARE MODE",
            quote_identifier(&resolved.schema_name),
            quote_identifier(&resolved.table_name),
        );
        sqlx::query(sqlx::AssertSqlSafe(lock_sql))
            .execute(&mut *tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to lock table data: {error}"))
            })?;
        reject_if_active_row_is_empty(
            &mut tx,
            &resolved.schema_name,
            &resolved.table_name,
            &column,
        )
        .await?;
    }

    let constraint_sql = if request.required {
        format!(
            "ALTER TABLE {}.{} ADD {}",
            quote_identifier(&resolved.schema_name),
            quote_identifier(&resolved.table_name),
            active_required_constraint_clause(&column.physical_name, &column.field_type)?,
        )
    } else {
        format!(
            "ALTER TABLE {}.{} DROP CONSTRAINT IF EXISTS {}",
            quote_identifier(&resolved.schema_name),
            quote_identifier(&resolved.table_name),
            quote_identifier(&required_constraint_name(&column.physical_name)),
        )
    };
    sqlx::query(sqlx::AssertSqlSafe(constraint_sql))
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to update required constraint for '{}': {error}",
                column.display_name
            ))
        })?;

    definition.required = request.required;
    validation.required = request.required;
    if column
        .field_type
        .eq_ignore_ascii_case(ACCOUNT_BALANCE_SIDE_FIELD_TYPE)
        || column
            .field_type
            .eq_ignore_ascii_case(ACCOUNT_STATEMENT_CLASS_FIELD_TYPE)
    {
        if let Some(allowed_values) = &mut validation.allowed_values {
            allowed_values.allow_empty = !request.required;
        }
    }
    let validation_json = serialize_field_validation(&validation)?;
    sqlx::query(
        r#"UPDATE table_validation_rules
           SET config = $1, updated_at = now()
           WHERE table_def_id = $2 AND data_key = $3"#,
    )
    .bind(validation_json)
    .bind(table.id)
    .bind(&column.physical_name)
    .execute(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to update validation: {error}")))?;

    let columns_json = serde_json::to_value(definitions).map_err(|error| {
        crate::error::internal(format!("Failed to serialize table columns: {error}"))
    })?;
    let row_version = sqlx::query_scalar::<_, i64>(
        r#"UPDATE table_definitions
           SET columns = $1
           WHERE id = $2
           RETURNING row_revision"#,
    )
    .bind(columns_json)
    .bind(table.id)
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to update column requirement: {error}"))
    })?;

    tx.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to commit transaction: {error}"))
    })?;

    Ok(SetColumnRequiredResponse {
        success: true,
        column_id: request.column_id,
        required: request.required,
        row_version,
    })
}

async fn reject_if_active_row_is_empty(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    schema_name: &str,
    table_name: &str,
    column: &RequiredColumn,
) -> Result<(), Status> {
    let text_empty = if map_field_type(&column.field_type)? == "TEXT" {
        format!(" OR {} = ''", quote_identifier(&column.physical_name))
    } else {
        String::new()
    };
    let sql = format!(
        "SELECT EXISTS (SELECT 1 FROM {}.{} WHERE deleted = FALSE AND ({} IS NULL{}))",
        quote_identifier(schema_name),
        quote_identifier(table_name),
        quote_identifier(&column.physical_name),
        text_empty,
    );
    let has_empty = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(sql))
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to check existing values for '{}': {error}",
                column.display_name
            ))
        })?;
    if has_empty {
        return Err(Status::failed_precondition(format!(
            "Column '{}' cannot be required while an active row has no value",
            column.display_name
        )));
    }
    Ok(())
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}
