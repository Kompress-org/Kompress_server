// src/table_definition/repo.rs
use common::proto::kompress::table_definition::ColumnDefinition;
use sqlx::PgPool;

pub struct TableDefRow {
    pub id: i64,
    pub table_name: String,
    pub columns: Vec<ColumnDefinition>,
    pub indexes: Vec<String>,
}

pub async fn get_table_definition(db: &PgPool, id: i64) -> Result<TableDefRow, anyhow::Error> {
    let row = sqlx::query!(
        r#"
        SELECT id, table_name, columns, indexes
        FROM table_definitions
        WHERE id = $1 AND deleted = FALSE
        "#,
        id,
    )
    .fetch_one(db)
    .await?;

    Ok(TableDefRow {
        id: row.id,
        table_name: row.table_name,
        columns: serde_json::from_value(row.columns)?,
        indexes: serde_json::from_value(row.indexes)?,
    })
}
