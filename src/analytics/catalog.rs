use crate::analytics::error::AnalyticsError;
use crate::table_definition::handlers::post_table_definition::validate_exact_identifier;
use sqlx::PgPool;
use std::collections::HashMap;

#[derive(Debug, Clone)]
pub struct AnalyticsColumnMetadata {
    pub(crate) physical_name: String,
    pub display_name: String,
    pub field_type: String,
    pub rounding: String,
}

#[derive(Debug, Clone)]
pub struct AnalyticsLinkMetadata {
    pub linked_table: String,
    pub required: bool,
}

#[derive(Debug, Clone)]
pub struct AnalyticsTableMetadata {
    pub id: i64,
    pub table_name: String,
    pub base_currency: Option<String>,
    pub columns: Vec<AnalyticsColumnMetadata>,
    pub links: Vec<AnalyticsLinkMetadata>,
}

#[derive(sqlx::FromRow)]
struct TableRow {
    id: i64,
    table_name: String,
    base_currency: Option<String>,
}

#[derive(sqlx::FromRow)]
struct ColumnRow {
    table_definition_id: i64,
    physical_name: String,
    display_name: String,
    field_type: String,
    rounding: String,
}

#[derive(sqlx::FromRow)]
struct LinkRow {
    source_table_id: i64,
    linked_table: String,
    is_required: bool,
}

/// Loads the runtime table definitions used to register a profile with
/// DataFusion.
///
/// This is the catalog-discovery primitive used by both the internal runtime
/// and the gRPC adapter. Physical database names remain crate-private so
/// consumers use the stable alias-based SQL surface.
pub async fn load_profile_catalog(
    db_pool: &PgPool,
    profile_name: &str,
) -> Result<Vec<AnalyticsTableMetadata>, AnalyticsError> {
    let profile_name = validate_exact_identifier(profile_name, "Profile name")
        .map_err(|status| AnalyticsError::InvalidArgument(status.message().to_string()))?;
    let schema_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(&profile_name)
        .fetch_optional(db_pool)
        .await
        .map_err(|error| AnalyticsError::Internal(format!("Profile lookup failed: {}", error)))?
        .ok_or_else(|| AnalyticsError::NotFound(format!("Profile '{}' not found", profile_name)))?;

    let table_rows = sqlx::query_as::<_, TableRow>(
        r#"
        SELECT id, table_name, base_currency
        FROM table_definitions
        WHERE schema_id = $1 AND deleted = FALSE
        ORDER BY table_name
        "#,
    )
    .bind(schema_id)
    .fetch_all(db_pool)
    .await
    .map_err(|error| {
        AnalyticsError::Internal(format!("Table catalog lookup failed: {}", error))
    })?;

    let table_ids = table_rows.iter().map(|row| row.id).collect::<Vec<_>>();
    let column_rows = if table_ids.is_empty() {
        Vec::new()
    } else {
        sqlx::query_as::<_, ColumnRow>(
            r#"
            SELECT table_definition_id, physical_name, display_name, field_type, rounding
            FROM table_definition_columns
            WHERE table_definition_id = ANY($1)
            ORDER BY table_definition_id, ordinal
            "#,
        )
        .bind(&table_ids)
        .fetch_all(db_pool)
        .await
        .map_err(|error| {
            AnalyticsError::Internal(format!("Column catalog lookup failed: {}", error))
        })?
    };

    let link_rows = if table_ids.is_empty() {
        Vec::new()
    } else {
        sqlx::query_as::<_, LinkRow>(
            r#"
            SELECT tdl.source_table_id,
                   linked.table_name AS linked_table,
                   tdl.is_required
            FROM table_definition_links tdl
            JOIN table_definitions linked ON linked.id = tdl.linked_table_id
            WHERE tdl.source_table_id = ANY($1)
            ORDER BY tdl.source_table_id, linked.table_name
            "#,
        )
        .bind(&table_ids)
        .fetch_all(db_pool)
        .await
        .map_err(|error| {
            AnalyticsError::Internal(format!("Table link lookup failed: {}", error))
        })?
    };

    let mut columns_by_table = HashMap::<i64, Vec<AnalyticsColumnMetadata>>::new();
    for row in column_rows {
        columns_by_table
            .entry(row.table_definition_id)
            .or_default()
            .push(AnalyticsColumnMetadata {
                physical_name: row.physical_name,
                display_name: row.display_name,
                field_type: row.field_type,
                rounding: row.rounding,
            });
    }

    let mut links_by_table = HashMap::<i64, Vec<AnalyticsLinkMetadata>>::new();
    for row in link_rows {
        links_by_table
            .entry(row.source_table_id)
            .or_default()
            .push(AnalyticsLinkMetadata {
                linked_table: row.linked_table,
                required: row.is_required,
            });
    }

    Ok(table_rows
        .into_iter()
        .map(|row| AnalyticsTableMetadata {
            id: row.id,
            table_name: row.table_name,
            base_currency: row.base_currency,
            columns: columns_by_table.remove(&row.id).unwrap_or_default(),
            links: links_by_table.remove(&row.id).unwrap_or_default(),
        })
        .collect())
}
