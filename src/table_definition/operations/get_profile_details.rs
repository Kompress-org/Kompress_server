// src/table_definition/operations/get_profile_details.rs
use crate::script_support::naming::ScriptNaming;
use common::proto::komp_ac::table_definition::{
    ColumnBehavior, ColumnDefinition, GetProfileDetailsRequest, GetProfileDetailsResponse,
    ScriptInfo, TableDetail,
};
use sqlx::PgPool;
use std::collections::HashMap;
use tonic::{Request, Response, Status};

use crate::accounting::ACCOUNTS_TABLE_NAME;
use crate::catalog::system_table::is_user_maintained_system_table;
use crate::catalog::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::table_definition::operations::post_table_definition::validate_exact_identifier;
use crate::table_definition::models::column_behavior;

#[derive(sqlx::FromRow)]
struct TableRecord {
    id: i64,
    table_name: String,
    columns: serde_json::Value,
    row_display_columns: Vec<String>,
    table_kind: String,
    schema_id: i64,
    is_global: bool,
    /// Family root name; equals `table_name` when the table is its own root.
    permission_table: String,
}

pub async fn get_profile_details(
    db_pool: &PgPool,
    request: Request<GetProfileDetailsRequest>,
) -> Result<Response<GetProfileDetailsResponse>, Status> {
    let role = crate::auth::rbac::role_of(db_pool, &request).await?;
    let sees_every_table = crate::auth::rbac::enforce(
        &role,
        crate::auth::rbac::area::TABLE,
        crate::auth::rbac::MANAGE,
    )
    .map_err(|e| crate::error::internal(e.to_string()))?;
    let request = request.into_inner();
    let profile_name = validate_exact_identifier(&request.profile_name, "profile_name")?;

    let schema = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM schemas WHERE name = $1 AND name <> $2",
    )
        .bind(&profile_name)
        .bind(GLOBAL_SCHEMA_NAME)
        .fetch_optional(db_pool)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to fetch profile: {}", e)))?;

    let schema_id = schema
        .ok_or_else(|| Status::not_found(format!("Profile '{}' not found", profile_name)))?;

    let table_records = sqlx::query_as::<_, TableRecord>(
        r#"
        SELECT definition.id, definition.table_name, definition.columns,
               definition.row_display_columns, definition.table_kind,
               definition.schema_id, definition.is_global,
               COALESCE(root.table_name, definition.table_name) AS permission_table
        FROM table_definitions definition
        JOIN schemas owner_schema ON owner_schema.id = definition.schema_id
        LEFT JOIN table_definitions root ON root.id = definition.root_table_definition_id
        WHERE definition.schema_id = $1 OR definition.is_global = TRUE
        ORDER BY definition.table_name
        "#,
    )
    .bind(schema_id)
    .fetch_all(db_pool)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to fetch tables: {}", e)))?;

    // Same rule as the profile tree: a data role sees only what it may read.
    let mut visible_records = Vec::with_capacity(table_records.len());
    for record in table_records {
        let object = crate::auth::rbac::table_object(&profile_name, &record.permission_table);
        if sees_every_table
            || crate::auth::rbac::enforce(
                &role,
                &object,
                crate::auth::rbac::action::READ,
            )
            .map_err(|e| crate::error::internal(e.to_string()))?
        {
            visible_records.push(record);
        }
    }
    // Asking for one named profile and being able to read nothing in it is a
    // permission problem, and is reported as one. Silently returning an empty
    // profile would leave the caller guessing whether the tables are missing or
    // merely out of reach.
    if !sees_every_table && visible_records.is_empty() {
        return Err(Status::permission_denied(format!(
            "Role '{}' may not read any table in profile '{}'",
            role, profile_name
        )));
    }

    let table_records = visible_records;
    let visible_table_ids = table_records.iter().map(|record| record.id).collect::<Vec<_>>();

    let script_records = sqlx::query!(
        r#"
        SELECT ts.id, ts.table_definitions_id,
               target_column.display_name AS target_column,
               ts.target_column_type, ts.script, ts.description
        FROM table_scripts ts
        JOIN table_definitions td ON ts.table_definitions_id = td.id
        JOIN table_definition_columns target_column
          ON target_column.table_definition_id = ts.table_definitions_id
         AND target_column.physical_name = ts.target_column
        WHERE td.id = ANY($1)
        ORDER BY ts.table_definitions_id, target_column.display_name
        "#,
        &visible_table_ids
    )
    .fetch_all(db_pool)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to fetch scripts: {}", e)))?;

    // Scripts are kept in real column names, which mean nothing outside the
    // server, so each is put back into the aliases its columns carry now.
    let mut naming_tx = db_pool
        .begin()
        .await
        .map_err(|e| crate::error::internal(format!("Failed to read column names: {}", e)))?;
    let mut scripts_by_table: HashMap<i64, Vec<ScriptInfo>> = HashMap::new();
    for rec in script_records {
        let owner_schema_id = table_records
            .iter()
            .find(|record| record.id == rec.table_definitions_id)
            .map(|record| record.schema_id)
            .ok_or_else(|| crate::error::internal("Script owner table is missing"))?;
        let naming =
            ScriptNaming::load(&mut naming_tx, owner_schema_id, rec.table_definitions_id).await?;
        let script_info = ScriptInfo {
            script_id: rec.id,
            target_column: rec.target_column,
            target_column_type: rec.target_column_type,
            script: naming.to_alias(&rec.script)?,
            description: rec.description.unwrap_or_default(),
        };
        scripts_by_table
            .entry(rec.table_definitions_id)
            .or_default()
            .push(script_info);
    }
    naming_tx
        .rollback()
        .await
        .map_err(|e| crate::error::internal(format!("Failed to read column names: {}", e)))?;

    let tables = table_records
        .into_iter()
        .map(|rec| -> Result<TableDetail, Status> {
            let table_name = rec.table_name;
            let columns: Vec<ColumnDefinition> =
                serde_json::from_value(rec.columns).map_err(|e| {
                    crate::error::internal(format!(
                        "Failed to parse columns for table '{}': {}",
                        table_name, e
                    ))
                })?;
            let mut column_behaviors: HashMap<String, ColumnBehavior> = columns
                .iter()
                .map(|column| {
                    (
                        column.name.clone(),
                        column_behavior(&column.name, &column.field_type),
                    )
                })
                .collect();
            // A user-maintained system table is filled in by the profile itself, so its
            // columns stay writable even though its structure is backend-owned.
            if rec.table_kind == "system" && !is_user_maintained_system_table(&table_name) {
                for behavior in column_behaviors.values_mut() {
                    behavior.read_only = true;
                }
            } else if table_name == ACCOUNTS_TABLE_NAME {
                for behavior in column_behaviors.values_mut() {
                    behavior.read_only = true;
                }
            }

            let scripts = scripts_by_table.remove(&rec.id).unwrap_or_default();

            Ok(TableDetail {
                name: table_name,
                id: rec.id,
                columns,
                scripts,
                row_display_columns: rec.row_display_columns,
                column_behaviors,
                table_kind: rec.table_kind,
                global: rec.is_global,
            })
        })
        .collect::<Result<Vec<_>, _>>()?;

    Ok(Response::new(GetProfileDetailsResponse {
        profile_name,
        tables,
    }))
}
