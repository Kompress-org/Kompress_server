use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::db::DatabaseContext;
use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
use std::collections::{HashMap, HashSet};

use crate::catalog::shared::object_naming::column_index_name;
use crate::table_definition::managed_table::ManagedTableKind;
use crate::table_definition::models::ColumnDeclaration;
use crate::table_definition::operations::post_table_definition::{
    is_reserved_schema, validate_column_alias, validate_profile_scope, validate_table_identifier,
};
use common::proto::kompress::table_definition::{SetTableIndexesRequest, SetTableIndexesResponse};
use sqlx::{Postgres, Transaction};
use tonic::Status;

struct IndexedTable {
    id: i64,
    row_revision: i64,
    columns: serde_json::Value,
    indexes: serde_json::Value,
    table_kind: ManagedTableKind,
}

struct IndexedColumn {
    id: i64,
    display_name: String,
    physical_name: String,
    is_link: bool,
}

pub(super) async fn lock_table(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
    expected_table_revision: i64,
) -> Result<crate::catalog::shared::table_resolution::ResolvedTable, Status> {
    let profile_name = validate_profile_scope(profile_name)?;
    if is_reserved_schema(&profile_name) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d00d91ff597c",
        ));
    }
    let table_name =
        validate_table_identifier(table_name, TableIdentifierKind::UserTable)?;
    if expected_table_revision < 1 {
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
    let row_revision = crate::catalog::repo::tables::row_revision_by_id_for_update(
        &mut **tx,
        resolved.table_definition_id,
    )
    .await
    .map_err(|error| crate::error::internal_with("Table lookup failed", error))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b654319287ec"))?;
    if row_revision != expected_table_revision {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-7354ec7031c8",
            &[
                ("v0", format!("{}", expected_table_revision)),
                ("v1", format!("{}", row_revision)),
            ],
        ));
    }
    Ok(resolved)
}

pub async fn set_table_indexes(
    db_pool: &DatabaseContext,
    request: SetTableIndexesRequest,
) -> Result<SetTableIndexesResponse, Status> {
    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = db_pool
        .begin()
        .await
        .map_err(|error| crate::error::internal_with("Failed to start transaction", error))?;
    let resolved = lock_table(&mut tx, &request.profile_name, &request.table_name, request.expected_table_revision).await?;
    let (indexes, table_revision) = store_table_indexes(&mut tx, &resolved, request.indexes).await?;

    schema_change.commit(tx).await.map_err(|error| {
        crate::error::internal_with("Failed to commit transaction", error)
    })?;

    Ok(SetTableIndexesResponse {
        success: true,
        indexes,
        table_revision,
    })
}

/// Makes a table's manual indexes exactly `requested`, display names in the
/// order they are kept, and returns them with the table's new revision.
pub(crate) async fn store_table_indexes(
    tx: &mut Transaction<'_, Postgres>,
    resolved: &crate::catalog::shared::table_resolution::ResolvedTable,
    requested: Vec<String>,
) -> Result<(Vec<String>, i64), Status> {
    let mut seen = HashSet::new();
    let mut requested_indexes = Vec::with_capacity(requested.len());
    for index in requested {
        let index = validate_column_alias(&index)?;
        if !seen.insert(index.clone()) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-c051a5e1c9b5",
                &[("v0", format!("{}", index))],
            ));
        }
        requested_indexes.push(index);
    }
    let table = sqlx::query_as!(
        IndexedTable,
        r#"SELECT id, row_revision, columns, indexes, table_kind AS "table_kind: ManagedTableKind"
           FROM table_definitions
           WHERE id = $1 AND deleted = FALSE
           FOR UPDATE"#,
        resolved.table_definition_id,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal_with("Table lookup failed", error))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b654319287ec"))?;

    let source = crate::catalog::shared::table_source::load(&mut **tx, table.id).await?;
    crate::catalog::shared::features::CatalogFeatures::new(
        table.table_kind,
        &source.relation,
        source.storage.as_ref(),
    )
    .require(common::proto::kompress::table_definition::CatalogFeature::Indexes)?;

    let stored_indexes = serde_json::from_value::<Vec<String>>(table.indexes).map_err(|error| {
        crate::error::internal(format!("Failed to parse table indexes: {error}"))
    })?;
    let stored_columns = serde_json::from_value::<Vec<ColumnDeclaration>>(table.columns)
        .map_err(|error| {
            crate::error::internal(format!("Failed to parse table columns: {error}"))
        })?;

    let columns = sqlx::query_as!(
        IndexedColumn,
        r#"SELECT column_definition.id, column_definition.display_name,
                  column_definition.physical_name,
                  EXISTS (
                      SELECT 1
                      FROM table_definition_links link
                      WHERE link.column_id = column_definition.id
                  ) AS "is_link!"
           FROM table_definition_columns column_definition
           WHERE column_definition.table_definition_id = $1
             AND column_definition.child_link_column_id IS NULL"#,
        table.id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal_with("Column lookup failed", error))?;
    let restrictions = crate::capabilities::registry()
        .column_restrictions(&mut **tx, table.id)
        .await?;
    let columns_by_name = columns
        .iter()
        .map(|column| (column.display_name.as_str(), column))
        .collect::<HashMap<_, _>>();
    let virtual_columns = crate::catalog::shared::link_paths::virtual_columns(tx, table.id).await?;
    for index in &requested_indexes {
        let column = columns_by_name.get(index.as_str()).ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-25d8b0f138ea",
                &[("v0", format!("{}", index))],
            )
        })?;
        if virtual_columns.contains(&column.physical_name) {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-e1e3319036f6"));
        }
        let manual_index = restrictions
            .get(&column.id)
            .map(|restriction| restriction.manual_index)
            .unwrap_or_default();
        let automatically_indexed = column.is_link
            || !manual_index.allows(stored_indexes.iter().any(|stored| stored == index));
        if automatically_indexed {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-4352cf3889ba",
                &[("v0", format!("{}", index))],
            ));
        }
        if stored_columns.iter().any(|column| column.unique && &column.name == index) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-unique-already-indexed",
                &[("v0", index.clone())],
            ));
        }
    }

    if stored_indexes == requested_indexes {
        return Ok((requested_indexes, table.row_revision));
    }

    let stored = stored_indexes.iter().collect::<HashSet<_>>();
    let requested = requested_indexes.iter().collect::<HashSet<_>>();
    for display_name in requested.difference(&stored) {
        let column = columns_by_name[display_name.as_str()];
        let sql = format!(
            "CREATE INDEX {} ON {}.{} ({})",
            quote_identifier(&column_index_name(
                &resolved.table_name,
                &column.physical_name
            )),
            quote_identifier(&resolved.schema_name),
            quote_identifier(&resolved.table_name),
            quote_identifier(&column.physical_name),
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal_with(
                    format!("Failed to create index for '{display_name}'"),
                    error,
                )
            })?;
    }
    for display_name in stored.difference(&requested) {
        let column = columns_by_name.get(display_name.as_str()).ok_or_else(|| {
            crate::error::internal(format!(
                "Stored index column '{display_name}' has no column mapping"
            ))
        })?;
        let sql = format!(
            "DROP INDEX {}.{}",
            quote_identifier(&resolved.schema_name),
            quote_identifier(&column_index_name(
                &resolved.table_name,
                &column.physical_name
            )),
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal_with(
                    format!("Failed to drop index for '{display_name}'"),
                    error,
                )
            })?;
    }

    let indexes_json = serde_json::to_value(&requested_indexes).map_err(|error| {
        crate::error::internal(format!("Failed to serialize table indexes: {error}"))
    })?;
    let table_revision = sqlx::query_scalar!(
        r#"UPDATE table_definitions
           SET indexes = $1
           WHERE id = $2
           RETURNING row_revision"#,
        sqlx::types::Json(indexes_json) as _,
        table.id,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal_with("Failed to update table indexes", error))?;

    Ok((requested_indexes, table_revision))
}
