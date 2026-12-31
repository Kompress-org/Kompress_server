//! How many rows link one row, read from the stored rows. A record is told of
//! a change at its commit, before the index holds it, and nothing tells it when
//! the index has caught up. A count from the index would stay behind.

use common::alias::canonical_alias;
use common::proto::kompress::search::SearchRequest;
use search::ConstraintMode;
use sqlx::{AssertSqlSafe, PgPool};
use tonic::Status;

use super::catalog::{SearchedTable, searched_table};
use super::request::normalize_request;
use crate::catalog::shared::{schema_qualifier::quote_identifier, table_source};
use crate::error::internal;
use crate::tables_data::RetirementView;

/// `None` when the request is anything but one exact row id in a link column.
pub(super) async fn count_linked_rows(
    pool: &PgPool,
    request: &SearchRequest,
) -> Result<Option<u64>, Status> {
    let request = normalize_request(request.clone())?;
    let (Some(table_name), [constraint]) = (request.table_name.as_deref(), request.must.as_slice())
    else {
        return Ok(None);
    };
    if !request.free_query.is_empty()
        || !request.children.is_empty()
        || constraint.mode != ConstraintMode::Exact
    {
        return Ok(None);
    }
    let Ok(id) = constraint.query.parse::<i64>() else {
        return Ok(None);
    };
    let Some(table) = searched_table(pool, &request.profile_name, table_name).await? else {
        return Ok(None);
    };
    let Some(column) = link_by_row_id(pool, &table, &constraint.column).await? else {
        return Ok(None);
    };

    let rows = table.rows_with(pool, &column).await?;
    let source = table_source::load(pool, table.id).await?;
    let mut connection = pool.acquire().await.map_err(internal)?;
    // The index leaves out retired rows too.
    let active = if source.has_retirement_columns() {
        let view = RetirementView::load(&mut connection, table.id, &source).await?;
        format!(
            " AND NOT EXISTS (SELECT 1 FROM {} retired WHERE retired.id = linked.id AND retired.retired_at IS NOT NULL)",
            view.relation,
        )
    } else {
        String::new()
    };
    let count = sqlx::query_scalar::<_, i64>(AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM {rows} linked WHERE linked.{} = $1 AND linked.deleted = FALSE{active}",
        quote_identifier(&column),
    )))
    .bind(id)
    .fetch_one(&mut *connection)
    .await
    .map_err(internal)?;
    u64::try_from(count).map(Some).map_err(internal)
}

/// The physical link column `alias` names, unless it is searched by something
/// other than the row id, as an account link is by its account number.
async fn link_by_row_id(
    pool: &PgPool,
    table: &SearchedTable,
    alias: &str,
) -> Result<Option<String>, Status> {
    let column = sqlx::query_scalar::<_, String>(
        "SELECT col.physical_name FROM table_definition_columns col
         JOIN table_definition_links link ON link.column_id = col.id
         WHERE col.table_definition_id = $1 AND col.canonical_display_name = $2",
    )
    .bind(table.id)
    .bind(canonical_alias(alias))
    .fetch_optional(pool)
    .await
    .map_err(internal)?;
    let Some(column) = column else {
        return Ok(None);
    };
    let bindings = crate::capabilities::registry()
        .load_value_bindings(pool, table.id)
        .await?;
    let bound = bindings
        .import_bindings()
        .iter()
        .any(|binding| binding.physical_name == column);
    Ok((!bound).then_some(column))
}
