//! What full-text search reads from the catalog: which tables a profile sees,
//! where their rows live, and which physical columns a public name means.

use std::collections::HashMap;

use common::alias::{canonical_alias, canonical_table_name};
use common::search::{canonical_exact_search_value, canonical_fuzzy_search_value};
use common::system_column::{is_internal_column, is_system_column};
use search::{ConstraintMode, SearchConstraint, SearchConstraintTarget};
use sqlx::PgPool;
use tonic::Status;

use super::request::{NormalizedColumnConstraint, OrderDirection};
use crate::catalog::repo;
use crate::catalog::shared::column_mapping::load_table_column_mappings;
use crate::catalog::shared::row_data::ColumnNames;
use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::catalog::shared::table_source;

pub(super) async fn profile_exists(pool: &PgPool, profile_name: &str) -> Result<bool, Status> {
    repo::profiles::exists_by_name(pool, profile_name)
        .await
        .map_err(|e| Status::internal(format!("Profile lookup failed: {}", e)))
}

/// Resolve local names before checking permissions, just as a single-table read does.
pub(super) async fn readable_tables(
    pool: &PgPool,
    profile: &str,
    role: &str,
) -> Result<Vec<String>, Status> {
    let tables = sqlx::query_as::<_, (i64, String)>(
        "SELECT DISTINCT ON (d.canonical_table_name) d.id, d.table_name
         FROM active_table_definitions d JOIN schemas owner ON owner.id = d.schema_id
         WHERE owner.name = $1 OR d.is_global
         ORDER BY d.canonical_table_name, d.is_global ASC",
    )
    .bind(profile)
    .fetch_all(pool)
    .await
    .map_err(crate::error::internal)?;
    let ids = tables.iter().map(|(id, _)| *id).collect::<Vec<_>>();
    let readable = crate::auth::rbac::guard::readable_table_definitions(pool, role, &ids).await?;
    Ok(tables.into_iter().filter_map(|(id, name)| readable.contains(&id).then_some(name)).collect())
}

/// A table the profile sees, looked up once per search and passed along.
pub(super) struct SearchedTable {
    pub(super) id: i64,
    pub(super) name: String,
    /// Where its stored rows are read from. Linked values are left out, see
    /// [`rows_with`](Self::rows_with).
    pub(super) rows: String,
}

impl SearchedTable {
    /// Where to read `column` from: the stored rows, unless it holds a linked
    /// value. Working those out costs far more than finding a row, so only
    /// searches that need one pay for it.
    pub(super) async fn rows_with(&self, pool: &PgPool, column: &str) -> Result<String, Status> {
        let linked = sqlx::query_scalar::<_, bool>(
            r#"SELECT EXISTS (SELECT 1 FROM table_definition_link_projections projection
                              JOIN table_definition_columns output ON output.id = projection.output_column_id
                              WHERE output.table_definition_id = $1 AND output.physical_name = $2)"#,
        )
        .bind(self.id)
        .bind(column)
        .fetch_one(pool)
        .await
        .map_err(|error| Status::internal(format!("Linked value lookup failed: {error}")))?;
        if linked {
            Ok(table_source::load(pool, self.id).await?.read_sql())
        } else {
            Ok(self.rows.clone())
        }
    }
}

/// Every table in `table_names` the profile sees, by canonical name.
pub(super) async fn searched_tables(
    pool: &PgPool,
    profile_name: &str,
    table_names: &[&str],
) -> Result<HashMap<String, SearchedTable>, Status> {
    let canonical_names = table_names
        .iter()
        .map(|name| canonical_table_name(name))
        .collect::<Vec<_>>();
    let found = sqlx::query_as::<_, (i64, String, i64, String, Option<serde_json::Value>)>(
        r#"SELECT DISTINCT ON (definition.canonical_table_name)
                  definition.id, definition.table_name, definition.schema_id, owner.name, binding.storage
           FROM table_definitions definition
           JOIN schemas owner ON owner.id = definition.schema_id
           LEFT JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
           WHERE definition.canonical_table_name = ANY($2) AND definition.deleted = FALSE
             AND (owner.name = $1 OR definition.is_global = TRUE)
           ORDER BY definition.canonical_table_name, definition.is_global ASC"#,
    )
    .bind(profile_name)
    .bind(&canonical_names)
    .fetch_all(pool)
    .await
    .map_err(|error| Status::internal(format!("Table lookup failed: {error}")))?;
    found
        .into_iter()
        .map(|(id, name, schema_id, schema, storage)| {
            let rows = table_source::from_metadata(schema_id, schema, name.clone(), storage)?
                .read_sql();
            Ok((canonical_table_name(&name), SearchedTable { id, name, rows }))
        })
        .collect()
}

pub(super) async fn searched_table(
    pool: &PgPool,
    profile_name: &str,
    table_name: &str,
) -> Result<Option<SearchedTable>, Status> {
    let mut found = searched_tables(pool, profile_name, &[table_name]).await?;
    Ok(found.remove(&canonical_table_name(table_name)))
}

/// The physical link column `column` names in `table`, and the table it
/// points at.
pub(super) async fn resolve_link(
    pool: &PgPool,
    profile_name: &str,
    table: &SearchedTable,
    column: &str,
) -> Result<(String, String), Status> {
    sqlx::query_as::<_, (String, String)>(
        r#"SELECT column_def.physical_name, target.table_name
           FROM table_definition_columns column_def
           JOIN table_definition_links link ON link.column_id = column_def.id
           JOIN active_table_definitions target ON target.id = link.linked_table_id
           WHERE column_def.table_definition_id = $1 AND column_def.canonical_display_name = $2
             AND target.id = (
                 SELECT visible.id FROM active_table_definitions visible
                 JOIN schemas owner ON owner.id = visible.schema_id
                 WHERE visible.canonical_table_name = target.canonical_table_name
                   AND (owner.name = $3 OR visible.is_global = TRUE)
                 ORDER BY visible.is_global ASC LIMIT 1
             )"#,
    )
    .bind(table.id)
    .bind(canonical_alias(column))
    .bind(profile_name)
    .fetch_optional(pool)
    .await
    .map_err(|error| Status::internal(format!("Search link lookup failed: {error}")))?
    .ok_or_else(|| {
        Status::invalid_argument(format!(
            "Link column '{column}' was not found in '{}'",
            table.name
        ))
    })
}

fn normalize_constraint_value(
    query: &str,
    field_type: &common::field_type::FieldType,
) -> Result<String, Status> {
    canonical_exact_search_value(query, field_type).map_err(Status::invalid_argument)
}

fn public_search_system_type(column: &str) -> Option<common::field_type::FieldType> {
    match column {
        "id" | "row_revision" => Some(common::field_type::FieldType::BigInt),
        "created_at" => Some(common::field_type::FieldType::Instant(Default::default())),
        _ => None,
    }
}

/// Resolves each public column constraint to the physical columns it may
/// match, with its value in the spelling the index stores.
pub(super) async fn resolve_constraints(
    pool: &PgPool,
    profile_name: &str,
    table_filter: Option<&str>,
    must: &[NormalizedColumnConstraint],
) -> Result<Vec<SearchConstraint>, Status> {
    let mut resolved = Vec::with_capacity(must.len());
    for constraint in must {
        let targets = resolve_constraint_targets(
            pool,
            profile_name,
            table_filter,
            &constraint.column,
            &constraint.query,
            constraint.mode,
        )
        .await?;

        resolved.push(SearchConstraint {
            targets,
            mode: constraint.mode,
        });
    }
    Ok(resolved)
}

async fn resolve_constraint_targets(
    pool: &PgPool,
    profile_name: &str,
    table_filter: Option<&str>,
    column: &str,
    query: &str,
    mode: ConstraintMode,
) -> Result<Vec<SearchConstraintTarget>, Status> {
    let requested_key = canonical_alias(column);
    let rows = sqlx::query_as::<_, (String, String, String)>(
        r#"SELECT visible.table_name, col.physical_name, col.field_type
           FROM (
               SELECT DISTINCT ON (td.canonical_table_name) td.id, td.table_name
               FROM active_table_definitions td
               JOIN schemas owner ON owner.id = td.schema_id
               WHERE (owner.name = $1 OR td.is_global = TRUE)
                 AND ($2::TEXT IS NULL OR td.table_name = $2)
               ORDER BY td.canonical_table_name, td.is_global ASC
           ) visible
           JOIN table_definition_columns col ON col.table_definition_id = visible.id
           WHERE col.canonical_display_name = $3 AND col.child_link_column_id IS NULL"#,
    )
    .bind(profile_name)
    .bind(table_filter)
    .bind(&requested_key)
    .fetch_all(pool)
    .await
    .map_err(|e| Status::internal(format!("Column mapping lookup failed: {e}")))?;

    if rows.is_empty() {
        let Some(field_type) = public_search_system_type(&requested_key) else {
            return Err(Status::invalid_argument(format!(
                "Column alias '{}' was not found{}",
                column,
                table_filter
                    .map(|table_name| format!(" in table '{}'", table_name))
                    .unwrap_or_default()
            )));
        };
        let table_names = if let Some(table_name) = table_filter {
            vec![table_name.to_string()]
        } else {
            sqlx::query_scalar::<_, String>(
                r#"SELECT DISTINCT definition.table_name
                   FROM active_table_definitions definition
                   JOIN schemas owner ON owner.id = definition.schema_id
                   WHERE owner.name = $1 OR definition.is_global = TRUE"#,
            )
            .bind(profile_name)
            .fetch_all(pool)
            .await
            .map_err(|error| {
                Status::internal(format!("System-column search table lookup failed: {error}"))
            })?
        };
        let query = if mode == ConstraintMode::Exact {
            normalize_constraint_value(query, &field_type)?
        } else {
            canonical_fuzzy_search_value(query, &field_type)
        };
        return Ok(table_names
            .into_iter()
            .map(|table_name| SearchConstraintTarget {
                table_name: table_filter.is_none().then_some(table_name),
                column: requested_key.clone(),
                query: query.clone(),
            })
            .collect());
    }

    let mut targets = Vec::with_capacity(rows.len());
    for (table_name, physical_name, field_type) in rows {
        let field_type: common::field_type::FieldType = field_type
            .parse()
            .map_err(|error| Status::internal(format!("Invalid stored field type: {error}")))?;
        let field_type = if matches!(field_type, common::field_type::FieldType::Link(_)) {
            common::field_type::FieldType::Text
        } else {
            field_type
        };
        targets.push(SearchConstraintTarget {
            table_name: table_filter.is_none().then_some(table_name),
            column: physical_name,
            query: if mode == ConstraintMode::Exact {
                normalize_constraint_value(query, &field_type)?
            } else {
                canonical_fuzzy_search_value(query, &field_type)
            },
        });
    }
    Ok(targets)
}

pub(super) enum ResolvedOrderColumn {
    Position,
    Column(String),
}

pub(super) async fn resolve_order_column(
    pool: &PgPool,
    table: &SearchedTable,
    requested_column: &str,
) -> Result<ResolvedOrderColumn, Status> {
    let requested_key = canonical_alias(requested_column);
    if requested_key == "position" {
        return Ok(ResolvedOrderColumn::Position);
    }

    // The first display column is the one callers see first. Fall back to the row id.
    let requested_column = if requested_key == "row_display_columns" {
        sqlx::query_scalar::<_, Vec<String>>(
            "SELECT row_display_columns FROM active_table_definitions WHERE id = $1",
        )
        .bind(table.id)
        .fetch_one(pool)
        .await
        .map_err(crate::error::internal)?
        .into_iter()
        .next()
        .unwrap_or_else(|| "id".to_string())
    } else {
        requested_column.to_string()
    };
    let mappings = load_table_column_mappings(pool, table.id, &[])
        .await
        .map_err(crate::error::internal)?;
    let names = ColumnNames::from_mappings(&mappings)?;
    let key = canonical_alias(&requested_column);
    let physical_column = match names.physical(&requested_column) {
        Ok(name) => name.to_string(),
        Err(_)
            if is_system_column(&key)
                && !is_internal_column(&key)
                && key != common::system_column::ACCOUNT_REFERENCE_COLUMN
                && !mappings.iter().any(|mapping| mapping.physical_name == key) =>
        {
            key
        }
        Err(error) => return Err(error),
    };
    Ok(ResolvedOrderColumn::Column(physical_column))
}

pub(super) fn order_clause(column: &ResolvedOrderColumn, direction: OrderDirection) -> String {
    let direction = direction.sql();
    match column {
        ResolvedOrderColumn::Position => {
            format!("picker_position {}", direction)
        }
        ResolvedOrderColumn::Column(column) => {
            let quoted_column = quote_identifier(column);
            format!("{} {} NULLS LAST, id ASC", quoted_column, direction)
        }
    }
}

pub(super) fn ranked_order_clause(
    column: &ResolvedOrderColumn,
    direction: OrderDirection,
) -> String {
    let direction = direction.sql();
    match column {
        ResolvedOrderColumn::Position => {
            format!(
                "candidate.candidate_group DESC, positioned.picker_position {}",
                direction
            )
        }
        ResolvedOrderColumn::Column(column) => {
            let quoted_column = quote_identifier(column);
            format!(
                "candidate.candidate_group DESC, positioned.{} {} NULLS LAST, positioned.id ASC",
                quoted_column, direction
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn column_order_has_stable_id_tie_breaker() {
        assert_eq!(
            order_clause(
                &ResolvedOrderColumn::Column("1".to_string()),
                OrderDirection::Asc,
            ),
            "\"1\" ASC NULLS LAST, id ASC"
        );
    }

    #[test]
    fn ranked_order_preserves_relevance_before_column_order() {
        assert_eq!(
            ranked_order_clause(
                &ResolvedOrderColumn::Column("created_at".to_string()),
                OrderDirection::Desc,
            ),
            "candidate.candidate_group DESC, positioned.\"created_at\" DESC NULLS LAST, positioned.id ASC"
        );
    }
}
