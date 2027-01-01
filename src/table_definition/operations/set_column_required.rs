use common::field_type::FieldType;
use crate::db::DatabaseContext;
use crate::table_definition::managed_table::ManagedTableKind;
use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
use crate::table_definition::operations::post_table_definition::{
    is_reserved_schema, validate_profile_scope, validate_table_identifier,
};
use crate::table_validation::config::deserialize_field_validation;
use common::proto::kompress::table_definition::{
    SetColumnRequiredRequest, SetColumnRequiredResponse,
};
use tonic::Status;

struct RequiredTable {
    id: i64,
    row_revision: i64,
    table_kind: ManagedTableKind,
}

struct RequiredColumn {
    display_name: String,
    physical_name: String,
    field_type: String,
}

struct ValidationRule {
    config: serde_json::Value,
}

pub async fn set_column_required(
    db_pool: &DatabaseContext,
    request: SetColumnRequiredRequest,
) -> Result<SetColumnRequiredResponse, Status> {
    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = db_pool
        .begin()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to start transaction: {error}")))?;
    let response = execute_set_column_required(
        &mut tx,
        request,
        crate::table_validation::repo::RequiredSettingSource::User,
    )
    .await?;
    schema_change.commit(tx).await.map_err(|error| {
        crate::error::internal(format!("Failed to commit transaction: {error}"))
    })?;

    Ok(response)
}

pub(crate) async fn execute_set_column_required(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    request: SetColumnRequiredRequest,
    origin: crate::table_validation::repo::RequiredSettingSource,
) -> Result<SetColumnRequiredResponse, Status> {
    let profile_name = validate_profile_scope(&request.profile_name)?;
    if is_reserved_schema(&profile_name) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d00d91ff597c",
        ));
    }
    let table_name =
        validate_table_identifier(&request.table_name, TableIdentifierKind::UserTable)?;
    if request.column_id < 1 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-aaaf3e18f081",
        ));
    }
    if request.expected_table_revision < 1 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-4329f0cb8921",
        ));
    }

    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        &mut **tx,
        &profile_name,
        &table_name,
    )
    .await?;
    let table = sqlx::query_as!(
        RequiredTable,
        r#"SELECT id, row_revision, table_kind AS "table_kind: ManagedTableKind"
           FROM table_definitions
           WHERE id = $1 AND deleted = FALSE
           FOR UPDATE"#,
        resolved.table_definition_id,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Table lookup failed: {error}")))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b654319287ec"))?;

    let source = crate::catalog::shared::table_source::load(&mut **tx, table.id).await?;
    crate::catalog::shared::features::CatalogFeatures::new(
        table.table_kind,
        &source.relation,
        source.storage.as_ref(),
    )
    .require(common::proto::kompress::table_definition::CatalogFeature::ColumnRequired)?;
    if table.row_revision != request.expected_table_revision {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-7354ec7031c8",
            &[
                ("v0", format!("{}", request.expected_table_revision)),
                ("v1", format!("{}", table.row_revision)),
            ],
        ));
    }

    let column = sqlx::query_as!(
        RequiredColumn,
        r#"SELECT column_definition.display_name, column_definition.physical_name,
                  column_definition.field_type
           FROM table_definition_columns column_definition
           WHERE column_definition.table_definition_id = $1
             AND column_definition.id = $2 AND column_definition.child_link_column_id IS NULL"#,
        table.id,
        request.column_id,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Column lookup failed: {error}")))?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-d6a164bfcda3",
            &[
                ("v0", format!("{}", request.column_id)),
                ("v1", format!("{}", table_name)),
            ],
        )
    })?;

    let field_type = FieldType::try_from(column.field_type)
        .map_err(|error| crate::error::internal(format!("Invalid column type: {error}")))?;
    if request.required && field_type == FieldType::EinvoiceStatus {
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-invoice-status-required"));
    }
    let validation_rule = sqlx::query_as!(
        ValidationRule,
        r#"SELECT config
           FROM table_validation_rules
           WHERE table_def_id = $1 AND data_key = $2
           FOR UPDATE"#,
        table.id,
        &column.physical_name,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Validation lookup failed: {error}")))?;
    let mut validation = match validation_rule {
        Some(rule) => deserialize_field_validation(column.physical_name.clone(), rule.config)
            .map_err(|error| {
                crate::error::internal(format!(
                    "Invalid validation metadata for '{}': {error}",
                    column.display_name
                ))
            })?,
        None => crate::table_validation::config::default_field_validation(
            column.physical_name.clone(),
            &field_type,
            false,
        ),
    };

    let requirement_changed = validation.required != request.required;
    validation.required = request.required;
    if requirement_changed
        && crate::capabilities::registry()
            .intrinsic_options(&field_type)
            .is_some()
    {
        if let Some(allowed_values) = &mut validation.allowed_values {
            allowed_values.allow_empty = !request.required;
        }
    }
    let table_revision = crate::table_validation::repo::store_field_validation(
        tx,
        table.id,
        &column.physical_name,
        validation,
        origin,
        None,
    )
    .await?;

    Ok(SetColumnRequiredResponse {
        success: true,
        column_id: request.column_id,
        required: request.required,
        table_revision,
    })
}
