// src/table_definition/handlers/get_profile_tree.rs
use common::proto::komp_ac::{
    common::Empty,
    table_definition::{
        ProfileTreeResponse,
        profile_tree_response::{Dependency, Profile, Table},
    },
};
use sqlx::{PgPool, Row};
use tonic::{Request, Response, Status};

pub async fn get_profile_tree(
    db_pool: &PgPool,
    _request: Request<Empty>,
) -> Result<Response<ProfileTreeResponse>, Status> {
    let mut profiles = Vec::new();

    let schema_records = sqlx::query!("SELECT id, name FROM schemas ORDER BY name")
        .fetch_all(db_pool)
        .await
        .map_err(|e| Status::internal(format!("Failed to fetch schemas: {}", e)))?;

    for schema in schema_records {
        let tables = sqlx::query(
            r#"
            SELECT
                td.id as table_id,
                td.table_name,
                td.row_display_columns,
                td.table_kind,
                COALESCE(
                    json_agg(
                        json_build_object(
                            'linked_name', ltd.table_name,
                            'column_name', tdc.display_name
                        )
                    ) FILTER (WHERE ltd.id IS NOT NULL),
                    '[]'::json
                ) as dependencies
            FROM table_definitions td
            LEFT JOIN table_definition_links tdl ON td.id = tdl.source_table_id
            LEFT JOIN table_definitions ltd ON tdl.linked_table_id = ltd.id
            LEFT JOIN table_definition_columns tdc ON tdc.id = tdl.column_id
            WHERE td.schema_id = $1
            GROUP BY td.id, td.table_name, td.row_display_columns, td.table_kind
            ORDER BY td.table_name
            "#,
        )
        .bind(schema.id)
        .fetch_all(db_pool)
        .await
        .map_err(|e| Status::internal(format!("Failed to fetch tables: {}", e)))?;

        let proto_tables = tables
            .into_iter()
            .map(|record| -> Result<Table, Status> {
                let table_name: String = record
                    .try_get("table_name")
                    .map_err(|e| Status::internal(format!("Failed to read table name: {}", e)))?;
                let dependencies = record
                    .try_get::<Option<serde_json::Value>, _>("dependencies")
                    .map_err(|e| Status::internal(format!("Failed to read dependencies: {}", e)))?
                    .map(serde_json::from_value::<Vec<serde_json::Value>>)
                    .transpose()
                    .map_err(|e| {
                        Status::internal(format!(
                            "Failed to parse dependencies for table '{}': {}",
                            table_name, e
                        ))
                    })?
                    .unwrap_or_default();
                Ok(Table {
                    id: record
                        .try_get("table_id")
                        .map_err(|e| Status::internal(format!("Failed to read table id: {}", e)))?,
                    name: table_name,
                    depends_on: dependencies
                        .into_iter()
                        .filter_map(|d| {
                            Some(Dependency {
                                table_name: d["linked_name"].as_str()?.to_string(),
                                column_name: d["column_name"].as_str()?.to_string(),
                            })
                        })
                        .collect(),
                    row_display_columns: record.try_get("row_display_columns").map_err(|e| {
                        Status::internal(format!("Failed to read row display column: {}", e))
                    })?,
                    table_kind: record.try_get("table_kind").map_err(|e| {
                        Status::internal(format!("Failed to read table kind: {}", e))
                    })?,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;

        profiles.push(Profile {
            name: schema.name,
            tables: proto_tables,
        });
    }

    Ok(Response::new(ProfileTreeResponse { profiles }))
}
