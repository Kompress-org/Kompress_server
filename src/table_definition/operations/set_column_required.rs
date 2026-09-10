use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
use crate::db::DatabaseContext;
use crate::table_definition::managed_table::ManagedTableKind;
use crate::table_definition::models::{map_field_type};
use crate::table_definition::operations::post_table_definition::{
    is_reserved_schema, validate_profile_scope, validate_table_identifier,
};
use crate::table_validation::config::{
    deserialize_field_validation, serialize_field_validation,
};
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, SetColumnRequiredRequest, SetColumnRequiredResponse,
};
use sqlx::FromRow;
use tonic::Status;

#[derive(FromRow)]
struct RequiredTable {
    id: i64,
    row_revision: i64,
    columns: serde_json::Value,
    table_kind: ManagedTableKind,
}

#[derive(FromRow)]
struct RequiredColumn {
    display_name: String,
    physical_name: String,
    field_type: String,
    hidden_from_forms: bool,
    generated_from_physical_column: Option<String>,
    module_required_override: Option<bool>,
}

#[derive(FromRow)]
struct ValidationRule {
    config: serde_json::Value,
    locked: bool,
}

pub async fn set_column_required(
    db_pool: &DatabaseContext,
    request: SetColumnRequiredRequest,
) -> Result<SetColumnRequiredResponse, Status> {
    let profile_name = validate_profile_scope(&request.profile_name)?;
    if is_reserved_schema(&profile_name) {
        return Err(Status::invalid_argument(
            "Profile name is reserved and cannot be used",
        ));
    }
    let table_name = validate_table_identifier(&request.table_name, TableIdentifierKind::UserTable)?;
    if request.column_id < 1 {
        return Err(Status::invalid_argument("Column id must be positive"));
    }
    if request.expected_row_version < 1 {
        return Err(Status::invalid_argument(
            "Expected table-definition row version must be positive",
        ));
    }

    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = db_pool
        .begin()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to start transaction: {error}")))?;
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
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

    let source = crate::catalog::shared::table_source::load(&mut *tx, table.id).await?;
    if table.table_kind != ManagedTableKind::Dynamic && !source.catalog_managed() {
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
                  column_definition.generated_from_physical_column, column_definition.module_required_override
           FROM table_definition_columns column_definition
           WHERE column_definition.table_definition_id = $1
             AND column_definition.id = $2"#,
    )
    .bind(table.id)
    .bind(request.column_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Column lookup failed: {error}")))?
    .ok_or_else(|| {
        Status::invalid_argument(format!(
            "Column id {} does not belong to table '{}'",
            request.column_id, table_name
        ))
    })?;

    if !request.required && source.storage.as_ref().is_some_and(|storage| {
        storage.columns.iter().any(|stored| stored.physical_name == column.physical_name && stored.not_null)
    }) {
        return Err(Status::failed_precondition("The storage column is required and cannot be made optional in this profile"));
    }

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

    if definition.required == request.required && validation.required == request.required
        && (!source.catalog_managed() || column.module_required_override == Some(request.required))
    {
        schema_change.commit(tx).await.map_err(|error| {
            crate::error::internal(format!("Failed to commit transaction: {error}"))
        })?;
        return Ok(SetColumnRequiredResponse {
            success: true,
            column_id: request.column_id,
            required: request.required,
            row_version: table.row_revision,
        });
    }
    let restrictions = crate::capabilities::registry().column_restrictions(&mut *tx, table.id).await?;
    if !request.required && restrictions.get(&request.column_id).is_some_and(|policy| policy.required) {
        return Err(Status::failed_precondition(format!(
            "Column '{}' is required by its backend-managed behavior",
            column.display_name
        )));
    }
    if column.generated_from_physical_column.is_some()
        || !crate::table_definition::models::column_semantics(&column.field_type, None).renameable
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
            "LOCK TABLE {} IN SHARE MODE",
            source.physical_relation(),
        );
        sqlx::query(sqlx::AssertSqlSafe(lock_sql))
            .execute(&mut *tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to lock table data: {error}"))
            })?;
        reject_if_active_row_is_empty(
            &mut tx,
            &source,
            &column,
        )
        .await?;
    }

    definition.required = request.required;
    validation.required = request.required;
    if crate::capabilities::registry().intrinsic_options(&column.field_type).is_some()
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
    if source.catalog_managed() {
        sqlx::query("UPDATE table_definition_columns SET module_required_override = $2 WHERE id = $1")
            .bind(request.column_id).bind(request.required).execute(&mut *tx).await.map_err(crate::error::internal)?;
    }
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

    schema_change.commit(tx).await.map_err(|error| {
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
    source: &crate::catalog::shared::table_source::TableSource,
    column: &RequiredColumn,
) -> Result<(), Status> {
    let text_empty = if map_field_type(&column.field_type)? == "TEXT" {
        format!(" OR {} = ''", quote_identifier(&column.physical_name))
    } else {
        String::new()
    };
    let sql = format!(
        "SELECT EXISTS (SELECT 1 FROM {} catalog_rows WHERE deleted = FALSE AND ({} IS NULL{}))",
        source.read_sql(),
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
