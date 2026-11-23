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
    pub currency_source_link: Option<String>,
    pub currency_source_column: Option<String>,
    pub linked_table_id: Option<i64>,
}

struct StoredColumnRow {
    id: i64,
    table_definition_id: i64,
    physical_name: String,
    display_name: String,
    field_type: String,
    currency: Option<String>,
    currency_column: Option<String>,
    currency_source_link: Option<String>,
    currency_source_column: Option<String>,
    linked_table_id: Option<i64>,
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
            currency_source_link: self.currency_source_link,
            currency_source_column: self.currency_source_column,
            linked_table_id: self.linked_table_id,
        })
    }
}

pub async fn by_id(executor: impl PgExecutor<'_>, id: i64) -> Result<Option<StoredColumn>, Status> {
    let row = sqlx::query_as!(
        StoredColumnRow,
        r#"SELECT c.id, c.table_definition_id, c.physical_name, c.display_name,
                  c.field_type, c.currency, c.currency_column,
                  c.currency_source_link, c.currency_source_column,
                  l.linked_table_id AS "linked_table_id?"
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
                  c.field_type, c.currency, c.currency_column,
                  c.currency_source_link, c.currency_source_column,
                  l.linked_table_id AS "linked_table_id?"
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
