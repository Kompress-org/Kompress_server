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

fn enabled_modules_of(selected: &crate::capabilities::CapabilityRegistry) -> EnabledModules {
    EnabledModules {
        module_ids: selected.ids().into_iter().map(str::to_string).collect(),
    }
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
    let schema_ids = schema_records.iter().map(|schema| schema.0).collect::<Vec<_>>();

    // Every table any profile below lists: its own and the global ones.
    let tables = sqlx::query(
        r#"
        SELECT
            td.id as table_id,
            td.schema_id,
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
        WHERE td.deleted = FALSE
          AND (td.schema_id = ANY($1) OR td.is_global = TRUE)
        GROUP BY td.id, td.schema_id, td.table_name, td.row_display_columns, td.table_kind,
                 td.is_global, owner_schema.name
        "#,
    )
    .bind(&schema_ids)
    .fetch_all(db_pool)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to fetch tables: {}", e)))?;

    let visible_ids = if sees_every_table {
        None
    } else {
        let table_ids = tables
            .iter()
            .map(|record| record.try_get::<i64, _>("table_id"))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| crate::error::internal(format!("Failed to read table id: {}", e)))?;
        Some(rbac::visible_table_definitions(db_pool, &role, &table_ids).await?)
    };

    let mut visible_tables = Vec::with_capacity(tables.len());
    for record in tables {
        if let Some(visible_ids) = &visible_ids {
            let table_id: i64 = record
                .try_get("table_id")
                .map_err(|e| crate::error::internal(format!("Failed to read table id: {}", e)))?;
            if !visible_ids.contains(&table_id) {
                continue;
            }
        }
        let schema_id: i64 = record
            .try_get("schema_id")
            .map_err(|e| crate::error::internal(format!("Failed to read table profile: {}", e)))?;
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
        let table = CatalogTable {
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
        };
        visible_tables.push((schema_id, table));
    }

    let mut listed_profiles = Vec::with_capacity(schema_records.len());
    for schema in schema_records {
        let proto_tables = visible_tables
            .iter()
            .filter(|(schema_id, table)| *schema_id == schema.0 || table.global)
            .map(|(_, table)| table.clone())
            .collect::<Vec<_>>();

        // A profile a caller can see nothing in is not part of their map.
        if proto_tables.is_empty() && !sees_every_table {
            continue;
        }
        listed_profiles.push((schema.1, proto_tables));
    }

    let mut profile_names = listed_profiles
        .iter()
        .map(|(name, _)| name.as_str())
        .collect::<Vec<_>>();
    profile_names.push(GLOBAL_SCHEMA_NAME);
    let mut selected_modules = crate::capabilities::for_profiles(db_pool, &profile_names).await?;
    let global_modules = selected_modules
        .pop()
        .ok_or_else(|| crate::error::internal("Shared profile modules are missing"))?;
    let shown_tables = visible_tables
        .into_iter()
        .map(|(_, table)| table)
        .collect::<Vec<_>>();
    let mappings =
        super::get_table_catalog::load_column_mappings(db_pool, &shown_tables).await?;

    for ((profile_name, mut proto_tables), selected) in
        listed_profiles.into_iter().zip(selected_modules)
    {
        super::get_table_catalog::filter_column_visibility(
            &selected,
            &mappings,
            &mut proto_tables,
        )?;
        order_tables(&mut proto_tables);

        enabled_modules.insert(profile_name.clone(), enabled_modules_of(&selected));
        profiles.push(Profile {
            name: profile_name,
            tables: proto_tables.into_iter().map(Into::into).collect(),
        });
    }
    enabled_modules.insert(
        GLOBAL_SCHEMA_NAME.to_string(),
        enabled_modules_of(&global_modules),
    );

    Ok(Response::new(ProfileTreeResponse {
        profiles,
        shared_profile_name: GLOBAL_SCHEMA_NAME.to_string(),
        enabled_modules,
    }))
}
