//! Static reads of `table_definition_columns` and `table_definition_links`.
//!
//! `field_type` is parsed into [`FieldType`] here at the database boundary so
//! callers never compare column type names as strings.

use common::field_type::FieldType;
use sqlx::PgExecutor;
use tonic::Status;

use crate::table_definition::models::parse_field_type;

/// Metadata for one stored column, with its link target when it is a `LINK`.
#[derive(Clone, Debug)]
pub struct StoredColumn {
    pub id: i64,
    pub table_definition_id: i64,
    pub physical_name: String,
    pub display_name: String,
    pub field_type: FieldType,
    pub currency: Option<String>,
    pub currency_column: Option<String>,
    pub currency_fill: Option<String>,
    pub currency_source_link: Option<String>,
    pub currency_source_column: Option<String>,
    pub linked_table_id: Option<i64>,
    pub link_version_column: Option<String>,
}

struct StoredColumnRow {
    id: i64,
    table_definition_id: i64,
    physical_name: String,
    display_name: String,
    field_type: String,
    currency: Option<String>,
    currency_column: Option<String>,
    currency_fill: Option<String>,
    currency_source_link: Option<String>,
    currency_source_column: Option<String>,
    linked_table_id: Option<i64>,
    link_version_column: Option<String>,
}

impl StoredColumnRow {
    fn into_stored(self) -> Result<StoredColumn, Status> {
        Ok(StoredColumn {
            id: self.id,
            table_definition_id: self.table_definition_id,
            physical_name: self.physical_name,
            display_name: self.display_name,
            field_type: parse_field_type(&self.field_type)?,
            currency: self.currency,
            currency_column: self.currency_column,
            currency_fill: self.currency_fill,
            currency_source_link: self.currency_source_link,
            currency_source_column: self.currency_source_column,
            linked_table_id: self.linked_table_id,
            link_version_column: self.link_version_column,
        })
    }
}

pub async fn by_id(executor: impl PgExecutor<'_>, id: i64) -> Result<Option<StoredColumn>, Status> {
    let row = sqlx::query_as!(
        StoredColumnRow,
        r#"SELECT c.id, c.table_definition_id, c.physical_name, c.display_name,
                  c.field_type, c.currency, c.currency_column, c.currency_fill,
                  c.currency_source_link, c.currency_source_column,
                  l.linked_table_id AS "linked_table_id?",
                  l.version_column_name AS "link_version_column?"
           FROM table_definition_columns c
           LEFT JOIN table_definition_links l ON l.column_id = c.id
           WHERE c.id = $1"#,
        id,
    )
    .fetch_optional(executor)
    .await
    .map_err(crate::error::internal)?;
    row.map(StoredColumnRow::into_stored).transpose()
}

/// All physical stored columns of a table (excluding virtual `child_reference` columns).
pub async fn by_table(
    executor: impl PgExecutor<'_>,
    table_definition_id: i64,
) -> Result<Vec<StoredColumn>, Status> {
    let rows = sqlx::query_as!(
        StoredColumnRow,
        r#"SELECT c.id, c.table_definition_id, c.physical_name, c.display_name,
                  c.field_type, c.currency, c.currency_column, c.currency_fill,
                  c.currency_source_link, c.currency_source_column,
                  l.linked_table_id AS "linked_table_id?",
                  l.version_column_name AS "link_version_column?"
           FROM table_definition_columns c
           LEFT JOIN table_definition_links l ON l.column_id = c.id
           WHERE c.table_definition_id = $1
             AND c.child_link_column_id IS NULL
           ORDER BY c.ordinal, c.id"#,
        table_definition_id,
    )
    .fetch_all(executor)
    .await
    .map_err(crate::error::internal)?;
    rows.into_iter().map(StoredColumnRow::into_stored).collect()
}

/// All physical stored columns across a batch of tables (excluding virtual `child_reference` columns).
pub async fn by_tables(
    executor: impl PgExecutor<'_>,
    table_definition_ids: &[i64],
) -> Result<Vec<StoredColumn>, Status> {
    if table_definition_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query_as!(
        StoredColumnRow,
        r#"SELECT c.id, c.table_definition_id, c.physical_name, c.display_name,
                  c.field_type, c.currency, c.currency_column, c.currency_fill,
                  c.currency_source_link, c.currency_source_column,
                  l.linked_table_id AS "linked_table_id?",
                  l.version_column_name AS "link_version_column?"
           FROM table_definition_columns c
           LEFT JOIN table_definition_links l ON l.column_id = c.id
           WHERE c.table_definition_id = ANY($1)
             AND c.child_link_column_id IS NULL
           ORDER BY c.table_definition_id, c.ordinal, c.id"#,
        table_definition_ids,
    )
    .fetch_all(executor)
    .await
    .map_err(crate::error::internal)?;
    rows.into_iter().map(StoredColumnRow::into_stored).collect()
}
