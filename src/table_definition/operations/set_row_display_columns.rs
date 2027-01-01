use crate::db::DatabaseContext;
use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
use std::collections::HashSet;

use crate::table_definition::managed_table::ManagedTableKind;
use crate::table_definition::operations::post_table_definition::{
    is_reserved_schema, validate_profile_scope, validate_table_identifier,
};
use common::proto::kompress::table_definition::{
    SetRowDisplayColumnsRequest, SetRowDisplayColumnsResponse,
};
use tonic::Status;

struct DisplayTable {
    id: i64,
    row_revision: i64,
    row_display_columns: Vec<String>,
    table_kind: ManagedTableKind,
    module_row_display_columns_override: Option<Vec<String>>,
}

struct DisplayColumn {
    display_name: String,
    physical_name: String,
    hidden_from_forms: bool,
}

pub async fn set_row_display_columns(
    db_pool: &DatabaseContext,
    request: SetRowDisplayColumnsRequest,
) -> Result<SetRowDisplayColumnsResponse, Status> {
    let profile_name = validate_profile_scope(&request.profile_name)?;
    if is_reserved_schema(&profile_name) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d00d91ff597c",
        ));
    }
    let table_name =
        validate_table_identifier(&request.table_name, TableIdentifierKind::UserTable)?;
    if request.expected_table_revision < 1 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-4329f0cb8921",
        ));
    }

    let mut seen = HashSet::new();
    for column in &request.row_display_columns {
        if column == "id" {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-19b5ae27b1bd",
            ));
        }
        if !seen.insert(column) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-ca92b915e26d",
                &[("v0", format!("{}", column))],
            ));
        }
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
    let table = sqlx::query_as!(
        DisplayTable,
        r#"SELECT id, row_revision, row_display_columns, table_kind AS "table_kind: ManagedTableKind",
               module_row_display_columns_override
           FROM table_definitions
           WHERE id = $1 AND deleted = FALSE
           FOR UPDATE"#,
        resolved.table_definition_id,
    )
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Table lookup failed: {error}")))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b654319287ec"))?;

    let source = crate::catalog::shared::table_source::load(&mut *tx, table.id).await?;
    crate::catalog::shared::features::CatalogFeatures::new(
        table.table_kind,
        &source.relation,
        source.storage.as_ref(),
    )
    .require(common::proto::kompress::table_definition::CatalogFeature::RowDisplayColumns)?;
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

    let columns = sqlx::query_as!(
        DisplayColumn,
        r#"SELECT display_name, physical_name, hidden_from_forms
           FROM table_definition_columns
           WHERE table_definition_id = $1 AND child_link_column_id IS NULL"#,
        table.id,
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Column lookup failed: {error}")))?;
    let mut names = crate::catalog::shared::row_data::ColumnNames::default();
    for column in &columns {
        names.insert(&column.display_name, &column.physical_name)?;
    }
    let physical_display = request
        .row_display_columns
        .iter()
        .map(|alias| names.physical(alias).map(str::to_owned))
        .collect::<Result<Vec<_>, _>>()?;
    let response = store_row_display_columns(&mut tx, table.id, physical_display, false).await?;
    schema_change.commit(tx).await.map_err(|error| {
        crate::error::internal(format!("Failed to commit transaction: {error}"))
    })?;

    Ok(response)
}

pub(crate) async fn store_row_display_columns(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table_id: i64,
    physical_display: Vec<String>,
    reset_override: bool,
) -> Result<SetRowDisplayColumnsResponse, Status> {
    let table = sqlx::query_as!(
        DisplayTable,
        r#"SELECT id, row_revision, row_display_columns, table_kind AS "table_kind: ManagedTableKind",
               module_row_display_columns_override
         FROM table_definitions WHERE id = $1 AND deleted = FALSE FOR UPDATE"#,
        table_id,
    ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    let source = crate::catalog::shared::table_source::load(&mut **tx, table_id).await?;
    let columns = sqlx::query_as!(
        DisplayColumn,
        "SELECT display_name, physical_name, hidden_from_forms
         FROM table_definition_columns WHERE table_definition_id = $1 AND child_link_column_id IS NULL",
        table_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let mut names = crate::catalog::shared::row_data::ColumnNames::default();
    for column in &columns {
        names.insert(&column.display_name, &column.physical_name)?;
    }
    let columns_by_name = columns
        .iter()
        .map(|column| (column.physical_name.as_str(), column))
        .collect::<std::collections::HashMap<_, _>>();
    let mut seen_physical = HashSet::new();
    for physical in &physical_display {
        if !seen_physical.insert(physical) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-b4704251f4ce",
            ));
        }
        if reset_override && physical == "id" {
            continue;
        }
        let display_name = names.alias(physical)?;
        let column = columns_by_name.get(physical.as_str()).ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-c9041d6bd2c4",
                &[("v0", format!("{}", display_name))],
            )
        })?;
        if column.hidden_from_forms {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-b8f339241ca4",
                &[("v0", format!("{}", display_name))],
            ));
        }
    }

    let display_columns = physical_display
        .iter()
        .map(|physical| {
            if reset_override && physical == "id" {
                return Ok(physical.clone());
            }
            names.alias(physical).map(str::to_owned)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let display_override = if source.catalog_managed() && !reset_override {
        Some(physical_display)
    } else {
        None
    };
    let table_revision = if table.row_display_columns == display_columns
        && table.module_row_display_columns_override == display_override
    {
        table.row_revision
    } else {
        sqlx::query_scalar!(
            r#"UPDATE table_definitions
               SET row_display_columns = $1, module_row_display_columns_override = $3
               WHERE id = $2
               RETURNING row_revision"#,
            display_columns.as_slice(),
            table.id,
            display_override.as_deref(),
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to update row display columns: {error}"))
        })?
    };

    if table_revision != table.row_revision {
        crate::search::enqueue_table_search_reindex(tx, &source.schema, &source.relation)
            .await.map_err(crate::error::internal)?;
    }

    Ok(SetRowDisplayColumnsResponse {
        success: true,
        row_display_columns: display_columns,
        table_revision,
    })
}
