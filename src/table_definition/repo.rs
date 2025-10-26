// src/table_definition/repo.rs
use common::proto::komp_ac::table_definition::ColumnDefinition;
use sqlx::PgPool;

pub struct TableDefRow {
    pub id: i64,
    pub table_name: String,
    pub columns: Vec<ColumnDefinition>,
    pub indexes: Vec<String>,
}

pub async fn get_table_definition(
    db: &PgPool,
    id: i64,
) -> Result<TableDefRow, anyhow::Error> {
    let rec = sqlx::query!(
        r#"
        SELECT id, table_name, columns, indexes
        FROM table_definitions
        WHERE id = $1
        "#,
        id
    )
    .fetch_one(db)
    .await?;

    Ok(TableDefRow {
        id: rec.id,
        table_name: rec.table_name,
        columns: serde_json::from_value(rec.columns)?, // 🔑
        indexes: serde_json::from_value(rec.indexes)?,
    })
}
