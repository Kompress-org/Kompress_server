// src/table_definition/operations/get_profile_tree.rs
use crate::auth::rbac;
use crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::table_definition::operations::get_table_catalog::{CatalogTable, order_tables};
use common::proto::komp_ac::{
    common::Empty,
    table_definition::{
        ProfileTreeResponse,
        profile_tree_response::{Dependency, EnabledModules, Profile},
    },
};
use sqlx::{PgPool, Row};
use std::collections::HashMap;
use tonic::{Request, Response, Status};

async fn enabled_modules_of(db_pool: &PgPool, profile: &str) -> Result<EnabledModules, Status> {
    let selected = crate::capabilities::for_profile(db_pool, profile).await?;
    Ok(EnabledModules {
        module_ids: selected.ids().into_iter().map(str::to_string).collect(),
    })
}

/// The profile tree is the map a client navigates by, so it is filtered rather
/// than refused: a data role sees exactly the tables it may read or bulk
/// transfer, and a structural role sees every table because shaping them is its
/// job. Nothing here keys on a role's *name* -- a role created this morning
/// with one export grant navigates by the same rule as any other.
pub async fn get_profile_tree(
    db_pool: &PgPool,
    request: Request<Empty>,
) -> Result<Response<ProfileTreeResponse>, Status> {
    let role = rbac::role_of(db_pool, &request).await?;
    let sees_every_table = rbac::enforce(&role, rbac::area::TABLE, rbac::MANAGE)
        .map_err(|e| crate::error::internal(e.to_string()))?;
    let mut profiles = Vec::new();
    let mut enabled_modules = HashMap::new();

    let schema_records = sqlx::query_as::<_, (i64, String)>(
        "SELECT id, name FROM schemas WHERE name <> $1 ORDER BY name",
    )
    .bind(GLOBAL_SCHEMA_NAME)
    .fetch_all(db_pool)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to fetch schemas: {}", e)))?;

    for schema in schema_records {
        let tables = sqlx::query(
            r#"
            SELECT
                td.id as table_id,
                td.table_name,
                td.row_display_columns,
                td.table_kind,
                td.is_global,
                owner_schema.name as owner_profile,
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
            JOIN schemas owner_schema ON owner_schema.id = td.schema_id
            LEFT JOIN table_definition_links tdl ON td.id = tdl.source_table_id
            LEFT JOIN table_definitions ltd ON tdl.linked_table_id = ltd.id
            LEFT JOIN table_definition_columns tdc ON tdc.id = tdl.column_id
            WHERE td.schema_id = $1 OR td.is_global = TRUE
            GROUP BY td.id, td.table_name, td.row_display_columns, td.table_kind,
                     td.is_global, owner_schema.name
            "#,
        )
        .bind(schema.0)
        .fetch_all(db_pool)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to fetch tables: {}", e)))?;

        let mut visible_tables = Vec::with_capacity(tables.len());
        for record in tables {
            if sees_every_table {
                visible_tables.push(record);
                continue;
            }
            let table_id: i64 = record
                .try_get("table_id")
                .map_err(|e| crate::error::internal(format!("Failed to read table id: {}", e)))?;
            if rbac::may_see_table_definition(db_pool, &role, table_id).await? {
                visible_tables.push(record);
            }
        }

        // A profile a caller can see nothing in is not part of their map.
        if visible_tables.is_empty() && !sees_every_table {
            continue;
        }

        let mut proto_tables = visible_tables
            .into_iter()
            .map(|record| -> Result<CatalogTable, Status> {
                let table_name: String = record.try_get("table_name").map_err(|e| {
                    crate::error::internal(format!("Failed to read table name: {}", e))
                })?;
                let dependencies = record
                    .try_get::<Option<serde_json::Value>, _>("dependencies")
                    .map_err(|e| {
                        crate::error::internal(format!("Failed to read dependencies: {}", e))
                    })?
                    .map(serde_json::from_value::<Vec<serde_json::Value>>)
                    .transpose()
                    .map_err(|e| {
                        crate::error::internal(format!(
                            "Failed to parse dependencies for table '{}': {}",
                            table_name, e
                        ))
                    })?
                    .unwrap_or_default();
                Ok(CatalogTable {
                    id: record.try_get("table_id").map_err(|e| {
                        crate::error::internal(format!("Failed to read table id: {}", e))
                    })?,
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
                        crate::error::internal(format!("Failed to read row display column: {}", e))
                    })?,
                    table_kind: record.try_get("table_kind").map_err(|e| {
                        crate::error::internal(format!("Failed to read table kind: {}", e))
                    })?,
                    global: record.try_get("is_global").map_err(|e| {
                        crate::error::internal(format!("Failed to read table scope: {}", e))
                    })?,
                    profile_name: record.try_get("owner_profile").map_err(|e| {
                        crate::error::internal(format!("Failed to read owning profile: {}", e))
                    })?,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        super::get_table_catalog::filter_column_visibility(db_pool, &schema.1, &mut proto_tables)
            .await?;
        order_tables(&mut proto_tables);

        enabled_modules.insert(
            schema.1.clone(),
            enabled_modules_of(db_pool, &schema.1).await?,
        );
        profiles.push(Profile {
            name: schema.1,
            tables: proto_tables.into_iter().map(Into::into).collect(),
        });
    }
    enabled_modules.insert(
        GLOBAL_SCHEMA_NAME.to_string(),
        enabled_modules_of(db_pool, GLOBAL_SCHEMA_NAME).await?,
    );

    Ok(Response::new(ProfileTreeResponse {
        profiles,
        shared_profile_name: GLOBAL_SCHEMA_NAME.to_string(),
        enabled_modules,
    }))
}
