use crate::db::DatabaseContext;
use crate::table_definition::managed_table::ManagedTableKind;
use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
use crate::table_definition::operations::post_table_definition::{
    is_reserved_schema, validate_profile_scope, validate_table_identifier,
};
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, SetColumnFormVisibilityRequest, SetColumnFormVisibilityResponse,
};
use sqlx::{FromRow, Row};
use tonic::Status;

#[derive(FromRow)]
struct VisibilityTable {
    id: i64,
    row_revision: i64,
    columns: serde_json::Value,
    row_display_columns: Vec<String>,
    table_kind: ManagedTableKind,
}

pub async fn set_column_form_visibility(
    db_pool: &DatabaseContext,
    request: SetColumnFormVisibilityRequest,
) -> Result<SetColumnFormVisibilityResponse, Status> {
    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = db_pool.begin().await.map_err(crate::error::internal)?;
    let response = execute_set_column_form_visibility(&mut tx, request).await?;
    schema_change
        .commit(tx)
        .await
        .map_err(crate::error::internal)?;
    Ok(response)
}

pub(crate) async fn execute_set_column_form_visibility(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    request: SetColumnFormVisibilityRequest,
) -> Result<SetColumnFormVisibilityResponse, Status> {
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
    if request.expected_row_version < 1 {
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
    let table = sqlx::query_as::<_, VisibilityTable>(
        r#"SELECT id, row_revision, columns, row_display_columns, table_kind
           FROM active_table_definitions
           WHERE id = $1
           FOR UPDATE"#,
    )
    .bind(resolved.table_definition_id)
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
    .require(common::proto::komp_ac::table_definition::CatalogFeature::ColumnFormVisibility)?;
    if table.row_revision != request.expected_row_version {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-7354ec7031c8",
            &[
                ("v0", format!("{}", request.expected_row_version)),
                ("v1", format!("{}", table.row_revision)),
            ],
        ));
    }

    let caller_schema_id =
        crate::table_definition::child_references::profile_schema_id(&mut **tx, &profile_name)
            .await?;
    let column = sqlx::query(
        r#"SELECT display_name, hidden_from_forms
           FROM table_definition_columns
           WHERE table_definition_id = $1 AND id = $2
             AND (scope_schema_id IS NULL OR scope_schema_id = $3)"#,
    )
    .bind(table.id)
    .bind(request.column_id)
    .bind(caller_schema_id)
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
    let display_name: String = column
        .try_get("display_name")
        .map_err(|error| crate::error::internal(format!("Invalid column name: {error}")))?;
    let currently_hidden: bool = column
        .try_get("hidden_from_forms")
        .map_err(|error| crate::error::internal(format!("Invalid column visibility: {error}")))?;

    if request.hidden_from_forms {
        if table
            .row_display_columns
            .iter()
            .any(|name| name == &display_name)
        {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-7af2632090d1",
                &[("v0", format!("{}", display_name))],
            ));
        }
        let definitions =
            serde_json::from_value::<Vec<ColumnDefinition>>(table.columns).map_err(|error| {
                crate::error::internal(format!("Failed to parse table columns: {error}"))
            })?;
        if definitions
            .iter()
            .any(|definition| definition.name == display_name && definition.required)
        {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-bdb7b8623a60",
                &[("v0", format!("{}", display_name))],
            ));
        }
    }

    let row_version = if currently_hidden == request.hidden_from_forms {
        table.row_revision
    } else {
        sqlx::query("UPDATE table_definition_columns SET hidden_from_forms = $1 WHERE id = $2")
            .bind(request.hidden_from_forms)
            .bind(request.column_id)
            .execute(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to update column visibility: {error}"))
            })?;

        sqlx::query_scalar::<_, i64>(
            "UPDATE table_definitions SET columns = columns WHERE id = $1 RETURNING row_revision",
        )
        .bind(table.id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to update table revision: {error}"))
        })?
    };

    Ok(SetColumnFormVisibilityResponse {
        success: true,
        message: if request.hidden_from_forms {
            crate::i18n::text_args(
                "server-detail-974de79116ae",
                &[("v0", format!("{}", display_name))],
            )
        } else {
            crate::i18n::text_args(
                "server-detail-4314ff773e78",
                &[("v0", format!("{}", display_name))],
            )
        },
        column_id: request.column_id,
        hidden_from_forms: request.hidden_from_forms,
        row_version,
    })
}
