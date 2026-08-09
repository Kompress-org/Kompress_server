use common::proto::komp_ac::table_definition::{
    ColumnAliasRenameHistoryEntry, GetColumnAliasRenameHistoryRequest,
    GetColumnAliasRenameHistoryResponse,
};
use sqlx::{FromRow, PgPool};
use tonic::Status;

use crate::table_definition::handlers::post_table_definition::validate_exact_identifier;

#[derive(FromRow)]
struct ColumnAliasRenameHistoryRow {
    id: i64,
    profile_name: String,
    table_definition_id: i64,
    table_name: String,
    old_column_name: String,
    new_column_name: String,
    created_at: jiff_sqlx::Timestamp,
}

pub async fn get_column_alias_rename_history(
    db_pool: &PgPool,
    request: GetColumnAliasRenameHistoryRequest,
) -> Result<GetColumnAliasRenameHistoryResponse, Status> {
    let profile_name = validate_exact_identifier(&request.profile_name, "profile_name")?;

    let records = match request.table_definition_id {
        None => fetch_history_for_profile(db_pool, &profile_name).await?,
        Some(table_definition_id) => {
            if table_definition_id <= 0 {
                return Err(Status::invalid_argument(
                    "table_definition_id must be positive when provided",
                ));
            }

            fetch_history_for_table(db_pool, &profile_name, table_definition_id).await?
        }
    };

    let entries = records
        .into_iter()
        .map(|record| ColumnAliasRenameHistoryEntry {
            id: record.id,
            profile_name: record.profile_name,
            table_definition_id: record.table_definition_id,
            table_name: record.table_name,
            old_column_name: record.old_column_name,
            new_column_name: record.new_column_name,
            created_at: record.created_at.to_jiff().to_string(),
        })
        .collect();

    Ok(GetColumnAliasRenameHistoryResponse {
        profile_name,
        entries,
    })
}

async fn fetch_history_for_profile(
    db_pool: &PgPool,
    profile_name: &str,
) -> Result<Vec<ColumnAliasRenameHistoryRow>, Status> {
    sqlx::query_as(
        r#"
        SELECT id, profile_name, table_definition_id, table_name, old_column_name, new_column_name, created_at
        FROM column_alias_rename_history
        WHERE profile_name = $1
        ORDER BY created_at DESC, id DESC
        "#,
    )
    .bind(profile_name)
    .fetch_all(db_pool)
    .await
    .map_err(|e| crate::shared::error::internal(format!("Failed to fetch column alias rename history: {}", e)))
}

async fn fetch_history_for_table(
    db_pool: &PgPool,
    profile_name: &str,
    table_definition_id: i64,
) -> Result<Vec<ColumnAliasRenameHistoryRow>, Status> {
    sqlx::query_as(
        r#"
        SELECT id, profile_name, table_definition_id, table_name, old_column_name, new_column_name, created_at
        FROM column_alias_rename_history
        WHERE profile_name = $1 AND table_definition_id = $2
        ORDER BY created_at DESC, id DESC
        "#,
    )
    .bind(profile_name)
    .bind(table_definition_id)
    .fetch_all(db_pool)
    .await
    .map_err(|e| crate::shared::error::internal(format!("Failed to fetch column alias rename history: {}", e)))
}
