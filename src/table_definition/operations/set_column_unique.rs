use crate::catalog::shared::object_naming::column_unique_index_name;
use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::db::DatabaseContext;
use crate::table_definition::managed_table::{ManagedTableKind, active_unique_index_sql};
use crate::table_definition::models::{ColumnDeclaration, validate_unique_configuration};
use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
use crate::table_definition::operations::post_table_definition::{
    is_reserved_schema, validate_profile_scope, validate_table_identifier,
};
use common::proto::kompress::table_definition::{SetColumnUniqueRequest, SetColumnUniqueResponse};
use tonic::Status;

struct UniqueTable {
    id: i64,
    row_revision: i64,
    columns: serde_json::Value,
    indexes: serde_json::Value,
    table_kind: ManagedTableKind,
}

struct UniqueColumn {
    display_name: String,
    physical_name: String,
}

/// Postgres's `unique_violation`, raised while building the index over rows
/// that already share a value.
const UNIQUE_VIOLATION: &str = "23505";

pub async fn set_column_unique(
    db_pool: &DatabaseContext,
    request: SetColumnUniqueRequest,
) -> Result<SetColumnUniqueResponse, Status> {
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
        UniqueTable,
        r#"SELECT id, row_revision, columns, indexes, table_kind AS "table_kind: ManagedTableKind"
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
    .require(common::proto::kompress::table_definition::CatalogFeature::Indexes)?;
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
        UniqueColumn,
        r#"SELECT display_name, physical_name
           FROM table_definition_columns
           WHERE table_definition_id = $1 AND id = $2 AND child_link_column_id IS NULL"#,
        table.id,
        request.column_id,
    )
    .fetch_optional(&mut *tx)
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

    let mut stored_columns = serde_json::from_value::<Vec<ColumnDeclaration>>(table.columns)
        .map_err(|error| {
            crate::error::internal(format!("Failed to parse table columns: {error}"))
        })?;
    // Generated companions have no declaration of their own and cannot be unique.
    let declaration = stored_columns
        .iter_mut()
        .find(|stored| stored.name == column.display_name)
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-unique-not-allowed",
                &[("v0", column.display_name.clone())],
            )
        })?;

    if request.unique && crate::catalog::shared::link_paths::virtual_columns(&mut tx, table.id).await?.contains(&column.physical_name) {
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-0f801dd624f2"));
    }
    if declaration.unique == request.unique {
        schema_change.commit(tx).await.map_err(|error| {
            crate::error::internal(format!("Failed to commit transaction: {error}"))
        })?;
        return Ok(SetColumnUniqueResponse {
            success: true,
            column_id: request.column_id,
            unique: request.unique,
            table_revision: table.row_revision,
        });
    }

    let index_name = column_unique_index_name(&resolved.table_name, &column.physical_name);
    if request.unique {
        declaration.unique = true;
        validate_unique_configuration(declaration)?;
        let stored_indexes =
            serde_json::from_value::<Vec<String>>(table.indexes).map_err(|error| {
                crate::error::internal(format!("Failed to parse table indexes: {error}"))
            })?;
        if stored_indexes.contains(&column.display_name) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-unique-already-indexed",
                &[("v0", column.display_name.clone())],
            ));
        }
        let sql = active_unique_index_sql(
            &index_name,
            &resolved.schema_name,
            &resolved.table_name,
            &[column.physical_name.as_str()],
            None,
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&mut *tx)
            .await
            .map_err(|error| {
                let duplicates = error
                    .as_database_error()
                    .is_some_and(|database| database.code().as_deref() == Some(UNIQUE_VIOLATION));
                if duplicates {
                    crate::i18n::status_args(
                        tonic::Code::FailedPrecondition,
                        "server-unique-existing-duplicates",
                        &[("v0", column.display_name.clone())],
                    )
                } else {
                    crate::error::internal(format!(
                        "Failed to create unique index for '{}': {error}",
                        column.display_name
                    ))
                }
            })?;
    } else {
        declaration.unique = false;
        let sql = format!(
            "DROP INDEX {}.{}",
            quote_identifier(&resolved.schema_name),
            quote_identifier(&index_name),
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&mut *tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!(
                    "Failed to drop unique index for '{}': {error}",
                    column.display_name
                ))
            })?;
    }

    crate::table_definition::recipe::record_unique(
        &mut tx,
        table.id,
        &column.display_name,
        request.unique,
    )
    .await?;

    let columns_json = serde_json::to_value(&stored_columns).map_err(|error| {
        crate::error::internal(format!("Failed to serialize table columns: {error}"))
    })?;
    let table_revision = sqlx::query_scalar!(
        r#"UPDATE table_definitions
           SET columns = $1
           WHERE id = $2
           RETURNING row_revision"#,
        sqlx::types::Json(columns_json) as _,
        table.id,
    )
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to update table columns: {error}")))?;

    schema_change.commit(tx).await.map_err(|error| {
        crate::error::internal(format!("Failed to commit transaction: {error}"))
    })?;

    Ok(SetColumnUniqueResponse {
        success: true,
        column_id: request.column_id,
        unique: request.unique,
        table_revision,
    })
}
