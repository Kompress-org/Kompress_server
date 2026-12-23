use crate::auth::rbac;
use crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::table_definition::managed_table::ManagedTableKind;
use crate::table_definition::qr_input_config::{
    TableQrInputConfig, load_table_qr_input_configs_public,
};
use crate::table_definition::operations::post_table_definition::validate_profile_scope;
use super::table_group;
use common::proto::kompress::table_definition::{
    GetTableCatalogRequest, GetTableCatalogResponse,
    profile_tree_response::{Dependency, Table, table::Group},
};
use crate::catalog::shared::column_mapping::{
    TableColumnMapping, load_table_column_mappings_by_table,
};
use sqlx::PgPool;
use std::collections::HashMap;
use tonic::{Request, Response, Status};

#[derive(Clone)]
pub(super) struct CatalogTable {
    pub id: i64,
    pub name: String,
    pub depends_on: Vec<Dependency>,
    pub row_display_columns: Vec<String>,
    pub table_kind: ManagedTableKind,
    pub global: bool,
    pub profile_name: String,
    pub qr_input_config: TableQrInputConfig,
    pub group: Option<Group>,
}

impl From<CatalogTable> for Table {
    fn from(table: CatalogTable) -> Self {
        let qr_input_config = (!table.qr_input_config.is_default())
            .then(|| table.qr_input_config.to_proto());
        Self {
            id: table.id,
            name: table.name,
            depends_on: table.depends_on,
            row_display_columns: table.row_display_columns,
            table_kind: common::proto::kompress::table_definition::ManagedTableKind::from(
                table.table_kind,
            )
            .into(),
            global: table.global,
            profile_name: table.profile_name,
            qr_input_config,
            group: table.group,
        }
    }
}

pub async fn get_table_catalog(
    db_pool: &PgPool,
    request: Request<GetTableCatalogRequest>,
) -> Result<Response<GetTableCatalogResponse>, Status> {
    let role = rbac::role_of(db_pool, &request).await?;
    // The catalog is a map, so it is filtered rather than refused, on the same
    // rule the profile tree uses: a data role sees the tables it may read or
    // bulk transfer, and a structural role sees every table because shaping
    // them is its job. The two must agree -- a role that navigates by the tree
    // and then asks the catalog for one scope would otherwise be handed an
    // empty list.
    let sees_every_table = rbac::enforce(&role, rbac::area::TABLE, rbac::MANAGE)
        .map_err(|error| crate::error::internal(error.to_string()))?;
    let requested_profile = request
        .into_inner()
        .profile_name
        .map(|profile| validate_profile_scope(&profile))
        .transpose()?;

    let profile_id = if let Some(profile) = requested_profile.as_deref() {
        Some(
            sqlx::query_scalar!(
                "SELECT id FROM schemas WHERE name = $1 AND name <> $2",
                profile,
                GLOBAL_SCHEMA_NAME,
            )
                .fetch_optional(db_pool)
                .await
                .map_err(|error| {
                    crate::error::internal(format!("Failed to fetch profile: {error}"))
                })?
                .ok_or_else(|| {
                    crate::i18n::status_args(
                        tonic::Code::NotFound,
                        "server-template-e927b7623722",
                        &[("v0", format!("{}", profile))],
                    )
                })?,
        )
    } else {
        None
    };

    let records = sqlx::query!(
        r#"
        SELECT
            definition.id AS table_id,
            definition.table_name,
            definition.row_display_columns,
            definition.table_kind AS "table_kind: ManagedTableKind",
            definition.is_global,
            owner_schema.name AS owner_profile,
            COALESCE(
                json_agg(
                    json_build_object(
                        'linked_name', linked.table_name,
                        'column_name', column_definition.display_name
                    )
                ) FILTER (WHERE linked.id IS NOT NULL),
                '[]'::json
            ) AS "dependencies!"
        FROM table_definitions definition
        JOIN schemas owner_schema
          ON owner_schema.id = definition.schema_id
        LEFT JOIN table_definition_links link
          ON definition.id = link.source_table_id
        LEFT JOIN table_definitions linked
          ON link.linked_table_id = linked.id AND linked.deleted = FALSE
        LEFT JOIN table_definition_columns column_definition
          ON column_definition.id = link.column_id
        WHERE definition.deleted = FALSE
          AND (($1::bigint IS NULL AND definition.is_global = TRUE)
               OR ($1::bigint IS NOT NULL AND (definition.schema_id = $1 OR definition.is_global = TRUE)))
        GROUP BY definition.id, definition.table_name, definition.row_display_columns,
                 definition.table_kind, definition.is_global, owner_schema.name
        "#,
        profile_id,
    )
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to fetch table catalog: {error}")))?;

    let table_ids = records
        .iter()
        .map(|record| record.table_id)
        .collect::<Vec<_>>();
    let visible_ids = if sees_every_table {
        None
    } else {
        Some(rbac::visible_table_definitions(db_pool, &role, &table_ids).await?)
    };
    let mut tables = Vec::with_capacity(records.len());
    for (record, table_id) in records.into_iter().zip(table_ids) {
        if visible_ids.as_ref().is_some_and(|ids| !ids.contains(&table_id)) {
            continue;
        }

        let table_name: String = record.table_name;
        let dependencies = serde_json::from_value::<Vec<serde_json::Value>>(record.dependencies)
            .map_err(|error| {
                crate::error::internal(format!(
                    "Failed to parse dependencies for table '{table_name}': {error}"
                ))
            })?;
        tables.push(CatalogTable {
            id: table_id,
            name: table_name,
            depends_on: dependencies
                .into_iter()
                .filter_map(|dependency| {
                    Some(Dependency {
                        table_name: dependency["linked_name"].as_str()?.to_string(),
                        column_name: dependency["column_name"].as_str()?.to_string(),
                    })
                })
                .collect(),
            row_display_columns: record.row_display_columns,
            table_kind: record.table_kind,
            global: record.is_global,
            profile_name: record.owner_profile,
            qr_input_config: TableQrInputConfig::default(),
            group: None,
        });
    }

    let selected = crate::capabilities::for_profile(
        db_pool,
        requested_profile.as_deref().unwrap_or(GLOBAL_SCHEMA_NAME),
    )
    .await?;
    let mappings = load_column_mappings(db_pool, &tables).await?;
    attach_qr_input_configs(db_pool, &mappings, &mut tables).await?;
    let mut groups = table_group::load(db_pool, &tables).await?;
    for table in &mut tables {
        table.group = groups.remove(&table.id);
    }
    filter_column_visibility(&selected, &mappings, &mut tables)?;
    order_tables(&mut tables);

    Ok(Response::new(GetTableCatalogResponse {
        tables: tables.into_iter().map(Into::into).collect(),
    }))
}

/// The column mappings of every table in `tables`, loaded in one query.
pub(super) async fn load_column_mappings(
    pool: &PgPool,
    tables: &[CatalogTable],
) -> Result<HashMap<i64, Vec<TableColumnMapping>>, Status> {
    if tables.is_empty() {
        return Ok(HashMap::new());
    }
    let table_ids = tables.iter().map(|table| table.id).collect::<Vec<_>>();
    load_table_column_mappings_by_table(pool, &table_ids)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to load column visibility: {error}"))
        })
}

pub(super) async fn attach_qr_input_configs(
    pool: &PgPool,
    mappings: &HashMap<i64, Vec<TableColumnMapping>>,
    tables: &mut [CatalogTable],
) -> Result<(), Status> {
    if tables.is_empty() {
        return Ok(());
    }
    let table_ids = tables.iter().map(|table| table.id).collect::<Vec<_>>();
    let configs = load_table_qr_input_configs_public(pool, &table_ids, mappings).await?;
    for table in tables {
        if let Some(config) = configs.get(&table.id) {
            table.qr_input_config = config.clone();
        }
    }
    Ok(())
}

pub(super) fn filter_column_visibility(
    selected: &crate::capabilities::CapabilityRegistry,
    mappings: &HashMap<i64, Vec<TableColumnMapping>>,
    tables: &mut [CatalogTable],
) -> Result<(), Status> {
    for table in tables {
        let visibility = selected.column_visibility(
            &table.name,
            mappings.get(&table.id).map(Vec::as_slice).unwrap_or_default(),
        )?;
        table
            .row_display_columns
            .retain(|name| visibility.is_visible(name));
        table
            .depends_on
            .retain(|dependency| visibility.is_visible(&dependency.column_name));
        table
            .qr_input_config
            .field_mappings
            .retain(|mapping| visibility.is_visible(&mapping.column_name));
    }
    Ok(())
}

pub(super) fn order_tables(tables: &mut [CatalogTable]) {
    tables.sort_by(|left, right| {
        table_order(left)
            .cmp(&table_order(right))
            .then_with(|| left.name.cmp(&right.name))
    });
}

fn table_order(table: &CatalogTable) -> u8 {
    if table.global {
        return 0;
    }

    match table.table_kind {
        ManagedTableKind::Dynamic => 1,
        ManagedTableKind::SystemEditable | ManagedTableKind::SystemLocked => 2,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(name: &str, table_kind: ManagedTableKind, global: bool) -> CatalogTable {
        CatalogTable {
            id: 0,
            name: name.to_string(),
            table_kind,
            global,
            depends_on: Vec::new(),
            row_display_columns: Vec::new(),
            profile_name: String::new(),
            qr_input_config: TableQrInputConfig::default(),
            group: None,
        }
    }

    #[test]
    fn orders_global_then_user_then_system_tables() {
        let mut tables = vec![
            table("system_b", ManagedTableKind::SystemLocked, false),
            table("user_b", ManagedTableKind::Dynamic, false),
            table("global_b", ManagedTableKind::Dynamic, true),
            table("global_a", ManagedTableKind::SystemLocked, true),
            table("system_a", ManagedTableKind::SystemLocked, false),
            table("user_a", ManagedTableKind::Dynamic, false),
        ];

        order_tables(&mut tables);

        assert_eq!(
            tables
                .iter()
                .map(|table| table.name.as_str())
                .collect::<Vec<_>>(),
            vec![
                "global_a", "global_b", "user_a", "user_b", "system_a", "system_b",
            ]
        );
    }
}
