use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
use crate::db::DatabaseContext;
use std::collections::{HashMap, HashSet};

use crate::catalog::object_naming::column_index_name;
use crate::table_definition::managed_table::ManagedTableKind;
use crate::table_definition::operations::post_table_definition::{
    is_reserved_schema, validate_column_alias, validate_profile_scope,
    validate_table_identifier,
};
use common::proto::komp_ac::table_definition::{
    SetTableIndexesRequest, SetTableIndexesResponse,
};
use sqlx::FromRow;
use tonic::Status;

#[derive(FromRow)]
struct IndexedTable {
    id: i64,
    row_revision: i64,
    indexes: serde_json::Value,
    table_kind: ManagedTableKind,
}

#[derive(FromRow)]
struct IndexedColumn {
    display_name: String,
    physical_name: String,
    is_link: bool,
    is_account_catalog: bool,
    is_transfer_period: bool,
}

pub async fn set_table_indexes(
    db_pool: &DatabaseContext,
    request: SetTableIndexesRequest,
) -> Result<SetTableIndexesResponse, Status> {
    let profile_name = validate_profile_scope(&request.profile_name)?;
    if is_reserved_schema(&profile_name) {
        return Err(Status::invalid_argument(
            "Profile name is reserved and cannot be used",
        ));
    }
    let table_name = validate_table_identifier(&request.table_name, TableIdentifierKind::UserTable)?;
    if request.expected_row_version < 1 {
        return Err(Status::invalid_argument(
            "Expected table-definition row version must be positive",
        ));
    }

    let mut seen = HashSet::new();
    let mut requested_indexes = Vec::with_capacity(request.indexes.len());
    for index in request.indexes {
        let index = validate_column_alias(&index)?;
        if !seen.insert(index.clone()) {
            return Err(Status::invalid_argument(format!(
                "Duplicate index '{index}'"
            )));
        }
        requested_indexes.push(index);
    }

    let schema_change = crate::catalog::read_plan_cache::begin_schema_change(db_pool).await;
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
    let table = sqlx::query_as::<_, IndexedTable>(
        r#"SELECT id, row_revision, indexes, table_kind
           FROM table_definitions
           WHERE id = $1
           FOR UPDATE"#,
    )
    .bind(resolved.table_definition_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Table lookup failed: {error}")))?
    .ok_or_else(|| Status::not_found("Table not found"))?;

    if table.table_kind != ManagedTableKind::Dynamic {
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

    let stored_indexes = serde_json::from_value::<Vec<String>>(table.indexes).map_err(|error| {
        crate::error::internal(format!("Failed to parse table indexes: {error}"))
    })?;

    let columns = sqlx::query_as::<_, IndexedColumn>(
        r#"SELECT column_definition.display_name,
                  column_definition.physical_name,
                  EXISTS (
                    SELECT 1 FROM table_definition_links link
                    WHERE link.column_id = column_definition.id
                  ) AS is_link,
                  EXISTS (
                    SELECT 1 FROM profile_account_definitions account_definition
                    WHERE account_definition.account_column_id = column_definition.id
                  ) AS is_account_catalog,
                  EXISTS (
                    SELECT 1 FROM table_accounting_transfer_definitions transfer
                    WHERE transfer.table_definition_id = column_definition.table_definition_id
                      AND column_definition.physical_name IN (
                        transfer.source_period_physical_column,
                        transfer.target_period_physical_column
                      )
                  ) AS is_transfer_period
           FROM table_definition_columns column_definition
           WHERE column_definition.table_definition_id = $1"#,
    )
    .bind(table.id)
    .fetch_all(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Column lookup failed: {error}")))?;
    let columns_by_name = columns
        .iter()
        .map(|column| (column.display_name.as_str(), column))
        .collect::<HashMap<_, _>>();
    for index in &requested_indexes {
        let column = columns_by_name.get(index.as_str()).ok_or_else(|| {
            Status::invalid_argument(format!("Index column '{index}' not found"))
        })?;
        let automatically_indexed = column.is_link
            || column.is_account_catalog
            || (column.is_transfer_period && !stored_indexes.iter().any(|stored| stored == index));
        if automatically_indexed {
            return Err(Status::invalid_argument(format!(
                "Column '{index}' is indexed automatically"
            )));
        }
    }

    if stored_indexes == requested_indexes {
        schema_change.commit(tx).await.map_err(|error| {
            crate::error::internal(format!("Failed to commit transaction: {error}"))
        })?;
        return Ok(SetTableIndexesResponse {
            success: true,
            indexes: requested_indexes,
            row_version: table.row_revision,
        });
    }

    let stored = stored_indexes.iter().collect::<HashSet<_>>();
    let requested = requested_indexes.iter().collect::<HashSet<_>>();
    for display_name in requested.difference(&stored) {
        let column = columns_by_name[display_name.as_str()];
        let sql = format!(
            "CREATE INDEX {} ON {}.{} ({})",
            quote_identifier(&column_index_name(&resolved.table_name, &column.physical_name)),
            quote_identifier(&resolved.schema_name),
            quote_identifier(&resolved.table_name),
            quote_identifier(&column.physical_name),
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&mut *tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to create index for '{display_name}': {error}"))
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
            quote_identifier(&column_index_name(&resolved.table_name, &column.physical_name)),
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&mut *tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to drop index for '{display_name}': {error}"))
            })?;
    }

    let indexes_json = serde_json::to_value(&requested_indexes).map_err(|error| {
        crate::error::internal(format!("Failed to serialize table indexes: {error}"))
    })?;
    let row_version = sqlx::query_scalar::<_, i64>(
        r#"UPDATE table_definitions
           SET indexes = $1
           WHERE id = $2
           RETURNING row_revision"#,
    )
    .bind(indexes_json)
    .bind(table.id)
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to update table indexes: {error}")))?;

    schema_change.commit(tx).await.map_err(|error| {
        crate::error::internal(format!("Failed to commit transaction: {error}"))
    })?;

    Ok(SetTableIndexesResponse {
        success: true,
        indexes: requested_indexes,
        row_version,
    })
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}
