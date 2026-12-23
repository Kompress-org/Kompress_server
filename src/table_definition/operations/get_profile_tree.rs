// src/table_definition/operations/get_profile_tree.rs
use crate::auth::rbac;
use crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::table_definition::managed_table::ManagedTableKind;
use crate::table_definition::operations::get_table_catalog::{CatalogTable, order_tables};
use crate::table_definition::qr_input_config::{
    TableQrInputConfig, load_table_qr_input_configs_public,
};
use super::table_group;
use common::proto::kompress::{
    common::Empty,
    table_definition::{
        ProfileTreeResponse,
        profile_tree_response::{Dependency, EnabledModules, Profile},
    },
};
use sqlx::PgPool;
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

    let schema_records = crate::catalog::repo::profiles::data_profiles(db_pool)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to fetch schemas: {}", e)))?;
    let schema_ids = schema_records.iter().map(|schema| schema.id).collect::<Vec<_>>();

    // Every table any profile below lists: its own and the global ones.
    let tables = sqlx::query!(
        r#"
        SELECT
            td.id AS table_id,
            td.schema_id,
            td.table_name,
            td.row_display_columns,
            td.table_kind AS "table_kind: ManagedTableKind",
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
            ) AS "dependencies!"
        FROM table_definitions td
        JOIN schemas owner_schema ON owner_schema.id = td.schema_id
        LEFT JOIN table_definition_links tdl ON td.id = tdl.source_table_id
        LEFT JOIN table_definitions ltd ON tdl.linked_table_id = ltd.id AND ltd.deleted = FALSE
        LEFT JOIN table_definition_columns tdc ON tdc.id = tdl.column_id
        WHERE td.deleted = FALSE AND (td.schema_id = ANY($1::bigint[]) OR td.is_global = TRUE)
        GROUP BY td.id, td.schema_id, td.table_name, td.row_display_columns, td.table_kind,
                 td.is_global, owner_schema.name
        "#,
        schema_ids.as_slice(),
    )
    .fetch_all(db_pool)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to fetch tables: {}", e)))?;

    let visible_ids = if sees_every_table {
        None
    } else {
        let table_ids = tables
            .iter()
            .map(|record| record.table_id)
            .collect::<Vec<_>>();
        Some(rbac::visible_table_definitions(db_pool, &role, &table_ids).await?)
    };

    let mut visible_tables = Vec::with_capacity(tables.len());
    for record in tables {
        if let Some(visible_ids) = &visible_ids {
            let table_id: i64 = record.table_id;
            if !visible_ids.contains(&table_id) {
                continue;
            }
        }
        let schema_id: i64 = record.schema_id;
        let table_name: String = record.table_name;
        let dependencies = serde_json::from_value::<Vec<serde_json::Value>>(record.dependencies)
            .map_err(|e| {
                crate::error::internal(format!(
                    "Failed to parse dependencies for table '{}': {}",
                    table_name, e
                ))
            })?;
        let table = CatalogTable {
            id: record.table_id,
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
            row_display_columns: record.row_display_columns,
            table_kind: record.table_kind,
            global: record.is_global,
            profile_name: record.owner_profile,
            qr_input_config: TableQrInputConfig::default(),
            group: None,
        };
        visible_tables.push((schema_id, table));
    }

    let mut listed_profiles = Vec::with_capacity(schema_records.len());
    for schema in schema_records {
        let proto_tables = visible_tables
            .iter()
            .filter(|(schema_id, table)| *schema_id == schema.id || table.global)
            .map(|(_, table)| table.clone())
            .collect::<Vec<_>>();

        // A profile a caller can see nothing in is not part of their map.
        if proto_tables.is_empty() && !sees_every_table {
            continue;
        }
        listed_profiles.push((schema.name, proto_tables));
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
    let shown_table_ids = shown_tables.iter().map(|table| table.id).collect::<Vec<_>>();
    let qr_configs =
        load_table_qr_input_configs_public(db_pool, &shown_table_ids, &mappings).await?;
    let groups = table_group::load(db_pool, &shown_tables).await?;

    for ((profile_name, mut proto_tables), selected) in
        listed_profiles.into_iter().zip(selected_modules)
    {
        for table in &mut proto_tables {
            if let Some(config) = qr_configs.get(&table.id) {
                table.qr_input_config = config.clone();
            }
            table.group = groups.get(&table.id).cloned();
        }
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
