// src/table_definition/repo.rs
use common::proto::komp_ac::table_definition::ColumnDefinition;
use sqlx::PgPool;

pub struct TableDefRow {
    pub id: i64,
    pub table_name: String,
    pub columns: Vec<ColumnDefinition>,
    pub indexes: Vec<String>,
}

pub async fn get_table_definition(db: &PgPool, id: i64) -> Result<TableDefRow, anyhow::Error> {
    let (id, table_name, columns, indexes) =
        sqlx::query_as::<_, (i64, String, serde_json::Value, serde_json::Value)>(
            r#"
        SELECT id, table_name, columns, indexes
        FROM active_table_definitions
        WHERE id = $1
        "#,
        )
        .bind(id)
        .fetch_one(db)
        .await?;

    Ok(TableDefRow {
        id,
        table_name,
        columns: serde_json::from_value(columns)?,
        indexes: serde_json::from_value(indexes)?,
    })
}
