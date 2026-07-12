// src/table_definition/handlers/get_profile_details.rs
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, GetProfileDetailsRequest, GetProfileDetailsResponse, MoneyColumnOptions,
    MoneyRounding, ScriptInfo, TableDetail,
};
use sqlx::PgPool;
use std::collections::HashMap;
use tonic::{Request, Response, Status};

use crate::table_definition::handlers::post_table_definition::validate_exact_identifier;

#[derive(sqlx::FromRow)]
struct TableRecord {
    id: i64,
    table_name: String,
    columns: serde_json::Value,
    base_currency: Option<String>,
}

#[derive(sqlx::FromRow)]
struct MoneyColumnRecord {
    table_definition_id: i64,
    display_name: String,
    immutable: bool,
    rounding: String,
}

pub async fn get_profile_details(
    db_pool: &PgPool,
    request: Request<GetProfileDetailsRequest>,
) -> Result<Response<GetProfileDetailsResponse>, Status> {
    let request = request.into_inner();
    let profile_name = validate_exact_identifier(&request.profile_name, "profile_name")?;

    let schema = sqlx::query!("SELECT id FROM schemas WHERE name = $1", profile_name)
        .fetch_optional(db_pool)
        .await
        .map_err(|e| Status::internal(format!("Failed to fetch profile: {}", e)))?;

    let schema_id = schema
        .map(|schema| schema.id)
        .ok_or_else(|| Status::not_found(format!("Profile '{}' not found", profile_name)))?;

    let table_records = sqlx::query_as::<_, TableRecord>(
        r#"
        SELECT id, table_name, columns, base_currency
        FROM table_definitions
        WHERE schema_id = $1
        ORDER BY table_name
        "#,
    )
    .bind(schema_id)
    .fetch_all(db_pool)
    .await
    .map_err(|e| Status::internal(format!("Failed to fetch tables: {}", e)))?;

    let script_records = sqlx::query!(
        r#"
        SELECT ts.id, ts.table_definitions_id, ts.target_column, ts.target_column_type, ts.script, ts.description
        FROM table_scripts ts
        JOIN table_definitions td ON ts.table_definitions_id = td.id
        WHERE td.schema_id = $1
        ORDER BY ts.table_definitions_id, ts.target_column
        "#,
        schema_id
    )
    .fetch_all(db_pool)
    .await
    .map_err(|e| Status::internal(format!("Failed to fetch scripts: {}", e)))?;

    let money_column_records = sqlx::query_as::<_, MoneyColumnRecord>(
        r#"
        SELECT tdc.table_definition_id, tdc.display_name, tdc.immutable, tdc.rounding
        FROM table_definition_columns tdc
        JOIN table_definitions td ON td.id = tdc.table_definition_id
        WHERE td.schema_id = $1 AND LOWER(tdc.field_type) = 'money'
        ORDER BY tdc.table_definition_id, tdc.ordinal
        "#,
    )
    .bind(schema_id)
    .fetch_all(db_pool)
    .await
    .map_err(|e| Status::internal(format!("Failed to fetch money columns: {}", e)))?;

    let mut scripts_by_table: HashMap<i64, Vec<ScriptInfo>> = HashMap::new();
    for rec in script_records {
        let script_info = ScriptInfo {
            script_id: rec.id,
            target_column: rec.target_column,
            target_column_type: rec.target_column_type,
            script: rec.script,
            description: rec.description.unwrap_or_default(),
        };
        scripts_by_table
            .entry(rec.table_definitions_id)
            .or_default()
            .push(script_info);
    }

    let mut money_columns_by_table: HashMap<i64, Vec<MoneyColumnOptions>> = HashMap::new();
    for rec in money_column_records {
        let rounding = match rec.rounding.as_str() {
            "none" => MoneyRounding::None,
            "half_up" => MoneyRounding::HalfUp,
            other => {
                return Err(Status::internal(format!(
                    "Stored money rounding policy is invalid: {}",
                    other
                )))
            }
        };
        money_columns_by_table
            .entry(rec.table_definition_id)
            .or_default()
            .push(MoneyColumnOptions {
                column_name: rec.display_name,
                immutable: rec.immutable,
                rounding: rounding.into(),
            });
    }

    let tables = table_records
        .into_iter()
        .map(|rec| -> Result<TableDetail, Status> {
            let table_name = rec.table_name;
            let columns: Vec<ColumnDefinition> =
                serde_json::from_value(rec.columns).map_err(|e| {
                    Status::internal(format!(
                        "Failed to parse columns for table '{}': {}",
                        table_name, e
                    ))
                })?;

            let scripts = scripts_by_table.remove(&rec.id).unwrap_or_default();
            let money_columns = money_columns_by_table.remove(&rec.id).unwrap_or_default();

            Ok(TableDetail {
                name: table_name,
                id: rec.id,
                columns,
                scripts,
                base_currency: rec.base_currency.unwrap_or_default(),
                money_columns,
            })
        })
        .collect::<Result<Vec<_>, _>>()?;

    Ok(Response::new(GetProfileDetailsResponse {
        profile_name,
        tables,
    }))
}
