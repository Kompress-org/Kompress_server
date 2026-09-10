use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
use crate::db::DatabaseContext;
use crate::table_definition::managed_table::ManagedTableKind;
use crate::table_definition::operations::post_table_definition::{
    is_reserved_schema, validate_profile_scope, validate_table_identifier,
};
use crate::table_validation::config::{
    deserialize_field_validation,
};
use common::proto::komp_ac::table_definition::{
    SetColumnRequiredRequest, SetColumnRequiredResponse,
};
use sqlx::FromRow;
use tonic::Status;

#[derive(FromRow)]
struct RequiredTable {
    id: i64,
    row_revision: i64,
    table_kind: ManagedTableKind,
}

#[derive(FromRow)]
struct RequiredColumn {
    display_name: String,
    physical_name: String,
    field_type: String,
}

#[derive(FromRow)]
struct ValidationRule {
    config: serde_json::Value,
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
        r#"SELECT id, row_revision, table_kind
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
                  column_definition.field_type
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

    let validation_rule = sqlx::query_as::<_, ValidationRule>(
        r#"SELECT config
           FROM table_validation_rules
           WHERE table_def_id = $1 AND data_key = $2
           FOR UPDATE"#,
    )
    .bind(table.id)
    .bind(&column.physical_name)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Validation lookup failed: {error}")))?;
    let mut validation = match validation_rule {
        Some(rule) => deserialize_field_validation(column.physical_name.clone(), rule.config)
            .map_err(|error| crate::error::internal(format!("Invalid validation metadata for '{}': {error}", column.display_name)))?,
        None => crate::table_validation::config::default_field_validation(column.physical_name.clone(), &column.field_type, false),
    };

    let requirement_changed = validation.required != request.required;
    validation.required = request.required;
    if requirement_changed && crate::capabilities::registry().intrinsic_options(&column.field_type).is_some()
    {
        if let Some(allowed_values) = &mut validation.allowed_values {
            allowed_values.allow_empty = !request.required;
        }
    }
    let row_version = crate::table_validation::repo::store_field_validation(
        &mut tx, table.id, &column.physical_name, validation,
        crate::table_validation::repo::RequiredSettingSource::User, None,
    ).await?;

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
