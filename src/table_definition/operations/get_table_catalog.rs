use crate::auth::rbac;
use crate::catalog::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::table_definition::operations::post_table_definition::validate_profile_scope;
use common::proto::komp_ac::table_definition::{
    GetTableCatalogRequest, GetTableCatalogResponse,
    profile_tree_response::{Dependency, Table},
};
use sqlx::{PgPool, Row};
use tonic::{Request, Response, Status};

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
            sqlx::query_scalar::<_, i64>(
                "SELECT id FROM schemas WHERE name = $1 AND name <> $2",
            )
            .bind(profile)
            .bind(GLOBAL_SCHEMA_NAME)
            .fetch_optional(db_pool)
            .await
            .map_err(|error| crate::error::internal(format!("Failed to fetch profile: {error}")))?
            .ok_or_else(|| Status::not_found(format!("Profile '{profile}' not found")))?,
        )
    } else {
        None
    };

    let records = sqlx::query(
        r#"
        SELECT
            definition.id AS table_id,
            definition.table_name,
            definition.row_display_columns,
            definition.table_kind,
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
            ) AS dependencies
        FROM table_definitions definition
        JOIN schemas owner_schema
          ON owner_schema.id = definition.schema_id
        LEFT JOIN table_definition_links link
          ON definition.id = link.source_table_id
        LEFT JOIN table_definitions linked
          ON link.linked_table_id = linked.id
        LEFT JOIN table_definition_columns column_definition
          ON column_definition.id = link.column_id
        WHERE definition.deleted = FALSE
          AND (
            ($1::bigint IS NULL AND definition.is_global = TRUE)
            OR ($1::bigint IS NOT NULL AND (definition.schema_id = $1 OR definition.is_global = TRUE))
          )
        GROUP BY definition.id, definition.table_name, definition.row_display_columns,
                 definition.table_kind, definition.is_global, owner_schema.name
        "#,
    )
    .bind(profile_id)
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to fetch table catalog: {error}")))?;

    let mut tables = Vec::with_capacity(records.len());
    for record in records {
        let table_id: i64 = record
            .try_get("table_id")
            .map_err(|error| crate::error::internal(format!("Failed to read table id: {error}")))?;
        if !sees_every_table && !rbac::may_see_table_definition(db_pool, &role, table_id).await? {
            continue;
        }

        let table_name: String = record
            .try_get("table_name")
            .map_err(|error| crate::error::internal(format!("Failed to read table name: {error}")))?;
        let dependencies = record
            .try_get::<Option<serde_json::Value>, _>("dependencies")
            .map_err(|error| crate::error::internal(format!("Failed to read dependencies: {error}")))?
            .map(serde_json::from_value::<Vec<serde_json::Value>>)
            .transpose()
            .map_err(|error| {
                crate::error::internal(format!(
                    "Failed to parse dependencies for table '{table_name}': {error}"
                ))
            })?
            .unwrap_or_default();
        tables.push(Table {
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
            row_display_columns: record.try_get("row_display_columns").map_err(|error| {
                crate::error::internal(format!("Failed to read row display columns: {error}"))
            })?,
            table_kind: record
                .try_get("table_kind")
                .map_err(|error| crate::error::internal(format!("Failed to read table kind: {error}")))?,
            global: record.try_get("is_global").map_err(|error| {
                crate::error::internal(format!("Failed to read table scope: {error}"))
            })?,
            profile_name: record.try_get("owner_profile").map_err(|error| {
                crate::error::internal(format!("Failed to read owning profile: {error}"))
            })?,
        });
    }

    order_tables(&mut tables);

    Ok(Response::new(GetTableCatalogResponse { tables }))
}

pub(super) fn order_tables(tables: &mut [Table]) {
    tables.sort_by(|left, right| {
        table_order(left)
            .cmp(&table_order(right))
            .then_with(|| left.name.cmp(&right.name))
    });
}

fn table_order(table: &Table) -> u8 {
    if table.global {
        return 0;
    }

    match table.table_kind.as_str() {
        "dynamic" => 1,
        "system" => 2,
        _ => 3,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(name: &str, table_kind: &str, global: bool) -> Table {
        Table {
            name: name.to_string(),
            table_kind: table_kind.to_string(),
            global,
            ..Table::default()
        }
    }

    #[test]
    fn orders_global_then_user_then_system_tables() {
        let mut tables = vec![
            table("system_b", "system", false),
            table("user_b", "dynamic", false),
            table("global_b", "dynamic", true),
            table("global_a", "system", true),
            table("system_a", "system", false),
            table("user_a", "dynamic", false),
        ];

        order_tables(&mut tables);

        assert_eq!(
            tables
                .iter()
                .map(|table| table.name.as_str())
                .collect::<Vec<_>>(),
            vec![
                "global_a",
                "global_b",
                "user_a",
                "user_b",
                "system_a",
                "system_b",
            ]
        );
    }
}
