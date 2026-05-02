use chrono::{DateTime, Utc};
use common::proto::komp_ac::table_definition::{
    ColumnAliasRenameHistoryEntry, GetColumnAliasRenameHistoryRequest,
    GetColumnAliasRenameHistoryResponse,
};
use sqlx::{FromRow, PgPool};
use tonic::{Request, Response, Status};

#[derive(FromRow)]
struct ColumnAliasRenameHistoryRow {
    id: i64,
    profile_name: String,
    table_definition_id: i64,
    table_name: String,
    old_column_name: String,
    new_column_name: String,
    created_at: DateTime<Utc>,
}

pub async fn get_column_alias_rename_history(
    db_pool: &PgPool,
    request: Request<GetColumnAliasRenameHistoryRequest>,
) -> Result<Response<GetColumnAliasRenameHistoryResponse>, Status> {
    let request = request.into_inner();
    let profile_name = request.profile_name.trim().to_string();

    if profile_name.is_empty() {
        return Err(Status::invalid_argument("profile_name is required"));
    }

    if request.table_definition_id < 0 {
        return Err(Status::invalid_argument(
            "table_definition_id cannot be negative",
        ));
    }

    let records: Vec<ColumnAliasRenameHistoryRow> = if request.table_definition_id == 0 {
        sqlx::query_as(
            r#"
            SELECT id, profile_name, table_definition_id, table_name, old_column_name, new_column_name, created_at
            FROM column_alias_rename_history
            WHERE profile_name = $1
            ORDER BY created_at DESC, id DESC
            "#,
        )
        .bind(&profile_name)
        .fetch_all(db_pool)
        .await
    } else {
        sqlx::query_as(
            r#"
            SELECT id, profile_name, table_definition_id, table_name, old_column_name, new_column_name, created_at
            FROM column_alias_rename_history
            WHERE profile_name = $1 AND table_definition_id = $2
            ORDER BY created_at DESC, id DESC
            "#,
        )
        .bind(&profile_name)
        .bind(request.table_definition_id)
        .fetch_all(db_pool)
        .await
    }
    .map_err(|e| Status::internal(format!("Failed to fetch column alias rename history: {}", e)))?;

    let entries = records
        .into_iter()
        .map(|record| ColumnAliasRenameHistoryEntry {
            id: record.id,
            profile_name: record.profile_name,
            table_definition_id: record.table_definition_id,
            table_name: record.table_name,
            old_column_name: record.old_column_name,
            new_column_name: record.new_column_name,
            created_at: record.created_at.to_rfc3339(),
        })
        .collect();

    Ok(Response::new(GetColumnAliasRenameHistoryResponse {
        profile_name,
        entries,
    }))
}
