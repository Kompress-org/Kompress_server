use crate::analytics::error::AnalyticsError;
use crate::table_definition::operations::post_table_definition::validate_exact_identifier;
use common::money::{MoneyRounding, require_iso_currency_code};
use rusty_money::iso;
use sqlx::PgPool;
use std::collections::HashMap;

#[derive(Debug, Clone)]
pub struct AnalyticsColumnMetadata {
    pub(crate) physical_name: String,
    pub display_name: String,
    pub field_type: common::field_type::FieldType,
    pub rounding: MoneyRounding,
    pub currency: Option<&'static iso::Currency>,
    pub(crate) option_aliases: HashMap<String, String>,
}

#[derive(Debug, Clone)]
pub struct AnalyticsLinkMetadata {
    pub linked_table: String,
    /// The link's SQL column, an ordinal like every other column's.
    pub physical_name: String,
    /// What the link is called to users.
    pub display_name: String,
}

#[derive(Debug, Clone)]
pub struct AnalyticsTableMetadata {
    pub id: i64,
    pub table_name: String,
    pub physical_schema: String,
    pub(crate) source: Option<crate::catalog::shared::table_source::TableSource>,
    pub columns: Vec<AnalyticsColumnMetadata>,
    pub links: Vec<AnalyticsLinkMetadata>,
    /// Aliases of money columns whose currency varies by row. They are not in
    /// `columns`, so queries cannot read them.
    pub excluded_money_columns: Vec<String>,
}

struct TableRow {
    id: i64,
    table_name: String,
    physical_schema: String,
}

struct ColumnRow {
    id: i64,
    table_definition_id: i64,
    physical_name: String,
    display_name: String,
    field_type: String,
    rounding: String,
    currency: Option<String>,
    per_row_money: bool,
}

struct LinkRow {
    source_table_id: i64,
    linked_table: String,
    physical_name: String,
    display_name: String,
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
    let schema_id = crate::catalog::repo::profiles::id_by_name(db_pool, &profile_name)
        .await
        .map_err(|error| AnalyticsError::Internal(format!("Profile lookup failed: {}", error)))?
        .ok_or_else(|| {
            AnalyticsError::NotFound(crate::i18n::text_args(
                "server-template-e927b7623722",
                &[("v0", format!("{}", profile_name))],
            ))
        })?;

    let table_rows = sqlx::query_as!(
        TableRow,
        r#"
        SELECT definition.id, definition.table_name, owner.name AS physical_schema
        FROM table_definitions definition
        JOIN schemas owner ON owner.id = definition.schema_id
        WHERE definition.deleted = FALSE AND (definition.schema_id = $1 OR definition.is_global = TRUE)
        ORDER BY definition.table_name
        "#,
        schema_id,
    )
    .fetch_all(db_pool)
    .await
    .map_err(|error| AnalyticsError::Internal(format!("Table catalog lookup failed: {}", error)))?;

    let table_ids = table_rows.iter().map(|row| row.id).collect::<Vec<_>>();
    let column_rows = if table_ids.is_empty() {
        Vec::new()
    } else {
        sqlx::query_as!(
            ColumnRow,
            r#"
            SELECT id, table_definition_id, physical_name, display_name, field_type, rounding, currency,
                   currency_column IS NOT NULL AS "per_row_money!"
            FROM table_definition_columns
            WHERE table_definition_id = ANY($1::bigint[])
              AND child_link_column_id IS NULL
              AND NOT EXISTS (
                  SELECT 1 FROM table_definition_link_projections p
                  WHERE p.output_column_id = table_definition_columns.id
              )
            ORDER BY table_definition_id, ordinal
            "#,
            table_ids.as_slice(),
        )
        .fetch_all(db_pool)
        .await
        .map_err(|error| {
            AnalyticsError::Internal(format!("Column catalog lookup failed: {}", error))
        })?
    };

    let option_alias_rows = if table_ids.is_empty() {
        Vec::new()
    } else {
        sqlx::query!(
            r#"SELECT alias.column_id, alias.canonical_value, alias.display_alias
               FROM column_option_value_aliases alias
               JOIN table_definition_columns column_definition ON column_definition.id = alias.column_id
               WHERE column_definition.table_definition_id = ANY($1::bigint[])"#,
            table_ids.as_slice(),
        )
        .fetch_all(db_pool)
        .await
        .map_err(|error| AnalyticsError::Internal(format!("Option alias catalog lookup failed: {}", error)))?
    };

    let link_rows = if table_ids.is_empty() {
        Vec::new()
    } else {
        sqlx::query_as!(
            LinkRow,
            r#"
            SELECT tdl.source_table_id,
                   linked.table_name AS linked_table,
                   tdc.physical_name,
                   tdc.display_name
            FROM table_definition_links tdl
            JOIN table_definitions linked ON linked.id = tdl.linked_table_id AND linked.deleted = FALSE
            JOIN table_definition_columns tdc ON tdc.id = tdl.column_id
            WHERE tdl.source_table_id = ANY($1::bigint[])
            ORDER BY tdl.source_table_id, tdc.ordinal
            "#,
            table_ids.as_slice(),
        )
        .fetch_all(db_pool)
        .await
        .map_err(|error| AnalyticsError::Internal(format!("Table link lookup failed: {}", error)))?
    };

    let mut columns_by_table = HashMap::<i64, Vec<AnalyticsColumnMetadata>>::new();
    let mut excluded_money_by_table = HashMap::<i64, Vec<String>>::new();
    let mut option_aliases_by_column = HashMap::<i64, HashMap<String, String>>::new();
    for row in option_alias_rows {
        option_aliases_by_column
            .entry(row.column_id)
            .or_default()
            .insert(row.canonical_value, row.display_alias);
    }
    for row in column_rows {
        let field_type = common::field_type::FieldType::try_from(row.field_type).map_err(|error| {
            AnalyticsError::Internal(format!("Column catalog lookup failed: {}", error))
        })?;
        let rounding = MoneyRounding::try_from(row.rounding).map_err(|error| {
            AnalyticsError::Internal(format!("Column catalog lookup failed: {}", error))
        })?;
        if row.per_row_money {
            excluded_money_by_table
                .entry(row.table_definition_id)
                .or_default()
                .push(row.display_name);
            continue;
        }
        let currency = row
            .currency
            .as_deref()
            .map(require_iso_currency_code)
            .transpose()
            .map_err(|error| {
                AnalyticsError::Internal(format!("Column '{}': {error}", row.display_name))
            })?;
        columns_by_table
            .entry(row.table_definition_id)
            .or_default()
            .push(AnalyticsColumnMetadata {
                physical_name: row.physical_name,
                display_name: row.display_name,
                field_type,
                rounding,
                currency,
                option_aliases: option_aliases_by_column.remove(&row.id).unwrap_or_default(),
            });
    }

    let mut links_by_table = HashMap::<i64, Vec<AnalyticsLinkMetadata>>::new();
    for row in link_rows {
        links_by_table
            .entry(row.source_table_id)
            .or_default()
            .push(AnalyticsLinkMetadata {
                linked_table: row.linked_table,
                physical_name: row.physical_name,
                display_name: row.display_name,
            });
    }

    let mut tables = Vec::with_capacity(table_rows.len());
    for row in table_rows {
        let source = crate::catalog::shared::table_source::load(db_pool, row.id)
            .await
            .map_err(|error| AnalyticsError::Internal(error.to_string()))?;
        tables.push(AnalyticsTableMetadata {
            id: row.id,
            table_name: row.table_name,
            physical_schema: row.physical_schema,
            source: Some(source),
            columns: columns_by_table.remove(&row.id).unwrap_or_default(),
            links: links_by_table.remove(&row.id).unwrap_or_default(),
            excluded_money_columns: excluded_money_by_table.remove(&row.id).unwrap_or_default(),
        });
    }
    Ok(tables)
}
