use std::collections::{HashMap, HashSet};

use common::proto::komp_ac::table_definition::{
    AddTableColumnsRequest, ColumnDefinition, PutTableDefinitionRequest, PutTableDefinitionResponse,
};
use sqlx::{FromRow, PgPool, Postgres, Transaction};
use tonic::Status;

use crate::catalog::table_data_state::{reject_if_table_has_rows, table_has_rows_in_tx};
use crate::table_definition::operations::add_table_columns::{
    execute_add_columns, prepare_add_columns,
};
use crate::table_definition::operations::post_table_definition::{
    is_reserved_schema, validate_profile_scope, validate_table_identifier,
};

#[derive(FromRow)]
struct StoredTable {
    id: i64,
    row_revision: i64,
    columns: serde_json::Value,
    indexes: serde_json::Value,
    row_display_columns: Vec<String>,
    table_kind: String,
}

#[derive(FromRow)]
struct StoredColumn {
    id: i64,
    physical_name: String,
    display_name: String,
    generated_from_physical_column: Option<String>,
}

#[derive(FromRow)]
struct Projection {
    output_column_id: i64,
    link_column_id: i64,
    source_column_id: i64,
}

enum PreparedPutAdditions {
    Ordinary(super::add_table_columns::PreparedAddColumns),
    WithProjections(AddTableColumnsRequest),
}

/// Atomically removes columns and appends columns to an empty dynamic table.
///
/// Removal is identity-based. In particular, aliases are presentation and are
/// never interpreted as column identity. The physical table is locked before
/// the emptiness check so a concurrent insert cannot race the structural edit.
pub async fn put_table_definition(
    db_pool: &PgPool,
    request: PutTableDefinitionRequest,
) -> Result<PutTableDefinitionResponse, Status> {
    let profile_name = validate_profile_scope(&request.profile_name)?;
    if is_reserved_schema(&profile_name) {
        return Err(Status::invalid_argument(
            "Profile name is reserved and cannot be used",
        ));
    }
    let table_name = validate_table_identifier(&request.table_name, "Table name")?;
    if request.expected_row_version < 1 {
        return Err(Status::invalid_argument(
            "Expected table-definition row version must be positive",
        ));
    }
    if request.remove_column_ids.is_empty() && request.add_columns.is_empty() {
        return Err(Status::invalid_argument(
            "At least one column must be added or removed",
        ));
    }
    if request.add_columns.is_empty()
        && (!request.add_indexes.is_empty() || !request.generated_aliases.is_empty())
    {
        return Err(Status::invalid_argument(
            "New indexes and generated aliases require at least one new column",
        ));
    }

    let prepared_additions =
        if request.add_columns.is_empty() {
            None
        } else {
            let additions = AddTableColumnsRequest {
                profile_name: profile_name.clone(),
                table_name: table_name.clone(),
                columns: request.add_columns,
                indexes: request.add_indexes,
                generated_aliases: request.generated_aliases,
            };
            if additions.columns.iter().any(|column| {
                super::link_column_projection::has_projection_type(&column.field_type)
            }) {
                Some(PreparedPutAdditions::WithProjections(additions))
            } else {
                Some(PreparedPutAdditions::Ordinary(prepare_add_columns(
                    additions,
                )?))
            }
        };

    let mut seen_remove_ids = HashSet::new();
    for id in &request.remove_column_ids {
        if *id <= 0 {
            return Err(Status::invalid_argument(
                "Removed column IDs must be positive",
            ));
        }
        if !seen_remove_ids.insert(*id) {
            return Err(Status::invalid_argument(format!(
                "Column id {id} is listed for removal more than once"
            )));
        }
    }

    let mut tx = db_pool
        .begin()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to start transaction: {error}")))?;
    let response = execute_put(
        &mut tx,
        &profile_name,
        &table_name,
        request.expected_row_version,
        request.remove_column_ids,
        prepared_additions,
    )
    .await?;
    tx.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to commit table-definition update: {error}"))
    })?;
    Ok(response)
}

async fn execute_put(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
    expected_row_version: i64,
    remove_column_ids: Vec<i64>,
    prepared_additions: Option<PreparedPutAdditions>,
) -> Result<PutTableDefinitionResponse, Status> {
    let resolved = crate::catalog::table_resolution::resolve_visible_table(
        &mut **tx,
        profile_name,
        table_name,
    )
    .await?;
    let table = sqlx::query_as::<_, StoredTable>(
        r#"SELECT id, row_revision, columns, indexes, row_display_columns, table_kind
           FROM table_definitions
           WHERE id = $1
           FOR UPDATE"#,
    )
    .bind(resolved.table_definition_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Table lookup failed: {error}")))?
    .ok_or_else(|| Status::not_found("Table not found"))?;

    if table.table_kind != "dynamic" {
        return Err(Status::failed_precondition(
            "System tables can only be modified through their dedicated backend APIs",
        ));
    }
    if table.row_revision != expected_row_version {
        return Err(Status::failed_precondition(format!(
            "Table definition changed after it was loaded (loaded version {}, current version {}). Your changes were not applied.",
            expected_row_version, table.row_revision
        )));
    }

    let lock_sql = format!(
        r#"LOCK TABLE "{}"."{}" IN ACCESS EXCLUSIVE MODE"#,
        resolved.schema_name, table_name
    );
    sqlx::query(sqlx::AssertSqlSafe(lock_sql))
        .execute(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to lock table: {error}")))?;
    reject_if_table_has_rows(
        table_has_rows_in_tx(tx, &resolved.schema_name, table_name).await?,
        "Updating table definitions",
        &resolved.schema_name,
        table_name,
    )?;

    let mut sql_statements = Vec::new();
    if !remove_column_ids.is_empty() {
        sql_statements.push(
            remove_columns(
                tx,
                &table,
                &resolved.schema_name,
                table_name,
                &remove_column_ids,
            )
            .await?,
        );
    }

    if let Some(prepared) = prepared_additions {
        let response = match prepared {
            PreparedPutAdditions::Ordinary(prepared) => execute_add_columns(tx, prepared).await?,
            PreparedPutAdditions::WithProjections(request) => {
                super::link_column_projection::execute_add_table_columns_with_projections(
                    tx, request,
                )
                .await?
            }
        };
        sql_statements.push(response.sql);
    } else {
        crate::search::enqueue_table_search_reindex(tx, &resolved.schema_name, table_name)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to enqueue table search reindex: {error}"))
            })?;
    }

    let row_version =
        sqlx::query_scalar::<_, i64>("SELECT row_revision FROM table_definitions WHERE id = $1")
            .bind(table.id)
            .fetch_one(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to read new row version: {error}"))
            })?;

    Ok(PutTableDefinitionResponse {
        success: true,
        sql: sql_statements.join("\n"),
        row_version,
        removed_column_ids: remove_column_ids,
    })
}

async fn remove_columns(
    tx: &mut Transaction<'_, Postgres>,
    table: &StoredTable,
    schema_name: &str,
    table_name: &str,
    remove_column_ids: &[i64],
) -> Result<String, Status> {
    let columns = sqlx::query_as::<_, StoredColumn>(
        r#"SELECT id, physical_name, display_name, generated_from_physical_column
           FROM table_definition_columns
           WHERE table_definition_id = $1
           ORDER BY ordinal"#,
    )
    .bind(table.id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Column lookup failed: {error}")))?;
    let by_id = columns
        .iter()
        .map(|column| (column.id, column))
        .collect::<HashMap<_, _>>();
    let remove_ids = remove_column_ids.iter().copied().collect::<HashSet<_>>();
    for id in &remove_ids {
        if !by_id.contains_key(id) {
            return Err(Status::invalid_argument(format!(
                "Column id {id} does not belong to table '{table_name}'"
            )));
        }
    }

    let id_by_physical = columns
        .iter()
        .map(|column| (column.physical_name.as_str(), column.id))
        .collect::<HashMap<_, _>>();
    for column in &columns {
        let Some(parent_physical) = column.generated_from_physical_column.as_deref() else {
            continue;
        };
        let parent_id = id_by_physical.get(parent_physical).ok_or_else(|| {
            crate::error::internal(format!(
                "Generated column '{}' has no generating column",
                column.display_name
            ))
        })?;
        if remove_ids.contains(parent_id) != remove_ids.contains(&column.id) {
            return Err(Status::invalid_argument(format!(
                "Generated column '{}' must be removed together with its generating column",
                column.display_name
            )));
        }
    }

    let projections = sqlx::query_as::<_, Projection>(
        r#"SELECT output_column_id, link_column_id, source_column_id
           FROM table_definition_link_projections"#,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Projection lookup failed: {error}")))?;
    for projection in &projections {
        if remove_ids.contains(&projection.link_column_id)
            && !remove_ids.contains(&projection.output_column_id)
        {
            return Err(Status::invalid_argument(
                "A link column must be removed together with all columns projected through it",
            ));
        }
        if remove_ids.contains(&projection.source_column_id)
            && !remove_ids.contains(&projection.output_column_id)
        {
            return Err(Status::failed_precondition(
                "A column projected into another table cannot be removed until the projection is removed",
            ));
        }
    }

    reject_managed_or_scripted_columns(tx, table.id, &remove_ids, &by_id).await?;

    let removed = remove_ids.iter().map(|id| by_id[id]).collect::<Vec<_>>();
    let removed_names = removed
        .iter()
        .map(|column| column.display_name.as_str())
        .collect::<HashSet<_>>();
    let removed_physicals = removed
        .iter()
        .map(|column| column.physical_name.as_str())
        .collect::<HashSet<_>>();

    let link_version_columns = sqlx::query_scalar::<_, String>(
        "SELECT version_column_name FROM table_definition_links WHERE column_id = ANY($1)",
    )
    .bind(remove_column_ids)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Link metadata lookup failed: {error}")))?;

    let definitions = serde_json::from_value::<Vec<ColumnDefinition>>(table.columns.clone())
        .map_err(|error| crate::error::internal(format!("Failed to parse table columns: {error}")))?
        .into_iter()
        .filter(|column| !removed_names.contains(column.name.as_str()))
        .collect::<Vec<_>>();
    let indexes = serde_json::from_value::<Vec<String>>(table.indexes.clone())
        .map_err(|error| crate::error::internal(format!("Failed to parse table indexes: {error}")))?
        .into_iter()
        .filter(|index| !removed_names.contains(index.as_str()))
        .collect::<Vec<_>>();
    let row_display_columns = table
        .row_display_columns
        .iter()
        .filter(|column| !removed_names.contains(column.as_str()))
        .cloned()
        .collect::<Vec<_>>();

    let mut physical_columns = removed_physicals
        .into_iter()
        .map(str::to_string)
        .collect::<Vec<_>>();
    physical_columns.extend(link_version_columns);
    physical_columns.sort();
    physical_columns.dedup();
    let clauses = physical_columns
        .iter()
        .map(|physical| format!(r#"DROP COLUMN "{physical}""#))
        .collect::<Vec<_>>();
    let alter_sql = format!(
        r#"ALTER TABLE "{schema_name}"."{table_name}" {}"#,
        clauses.join(", ")
    );
    sqlx::query(sqlx::AssertSqlSafe(alter_sql.as_str()))
        .execute(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Column removal failed: {error}")))?;

    sqlx::query(
        "DELETE FROM table_validation_rules WHERE table_def_id = $1 AND data_key = ANY($2)",
    )
    .bind(table.id)
    .bind(&physical_columns)
    .execute(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Validation cleanup failed: {error}")))?;
    sqlx::query("DELETE FROM table_definition_columns WHERE id = ANY($1)")
        .bind(remove_column_ids)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Column metadata cleanup failed: {error}"))
        })?;
    sqlx::query(
        r#"UPDATE table_definitions
           SET columns = $1, indexes = $2, row_display_columns = $3
           WHERE id = $4"#,
    )
    .bind(serde_json::to_value(definitions).map_err(|error| {
        crate::error::internal(format!("Failed to serialize table columns: {error}"))
    })?)
    .bind(serde_json::to_value(indexes).map_err(|error| {
        crate::error::internal(format!("Failed to serialize table indexes: {error}"))
    })?)
    .bind(row_display_columns)
    .bind(table.id)
    .execute(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Definition update failed: {error}")))?;

    Ok(alter_sql)
}

async fn reject_managed_or_scripted_columns(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    remove_ids: &HashSet<i64>,
    by_id: &HashMap<i64, &StoredColumn>,
) -> Result<(), Status> {
    let physicals = remove_ids
        .iter()
        .map(|id| by_id[id].physical_name.clone())
        .collect::<Vec<_>>();
    let managed = sqlx::query_scalar::<_, bool>(
        r#"SELECT
            EXISTS (
                SELECT 1 FROM profile_account_definitions
                WHERE account_column_id = ANY($1)
            ) OR EXISTS (
                SELECT 1 FROM table_accounting_definitions
                WHERE table_definition_id = $2
                  AND ARRAY[name_physical_column, account_physical_column,
                            tax_point_date_physical_column, debit_physical_column,
                            credit_physical_column] && $3::text[]
            ) OR EXISTS (
                SELECT 1 FROM table_accounting_transfer_definitions
                WHERE table_definition_id = $2
                  AND ARRAY[source_period_physical_column, source_account_physical_column,
                            source_book_balance_physical_column, source_book_currency_physical_column,
                            source_denomination_quantity_physical_column,
                            source_denomination_currency_physical_column,
                            target_period_physical_column, target_account_physical_column,
                            target_book_balance_physical_column, target_book_currency_physical_column,
                            target_denomination_quantity_physical_column,
                            target_denomination_currency_physical_column] && $3::text[]
            )"#,
    )
    .bind(remove_ids.iter().copied().collect::<Vec<_>>())
    .bind(table_definition_id)
    .bind(&physicals)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Managed-column lookup failed: {error}")))?;
    if managed {
        return Err(Status::failed_precondition(
            "Backend-managed accounting columns cannot be removed through PutTableDefinition",
        ));
    }

    let scripted = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1 FROM table_scripts WHERE table_definitions_id = $1
           ) OR EXISTS (
               SELECT 1 FROM script_dependencies WHERE target_table_id = $1
           )"#,
    )
    .bind(table_definition_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Script dependency lookup failed: {error}")))?;
    if scripted {
        return Err(Status::failed_precondition(
            "Columns cannot be removed while table scripts depend on this table",
        ));
    }
    Ok(())
}
