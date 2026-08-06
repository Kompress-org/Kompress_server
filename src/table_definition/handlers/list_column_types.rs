// src/table_definition/handlers/list_column_types.rs
use common::proto::komp_ac::{
    common::Empty,
    table_definition::{ListColumnTypesResponse, list_column_types_response::ColumnType},
};
use sqlx::PgPool;
use tonic::{Request, Response, Status};

use crate::table_definition::models::{
    ACCOUNTING_FIELD_TYPE, ACCOUNTING_TRANSFER_FIELD_TYPE, PREDEFINED_FIELD_TYPES,
    map_field_type,
};

const ACCOUNTING_TRANSFER_GENERATED_TYPES: &[&str] = &[
    "accounting_transfer_source_period",
    "accounting_transfer_source_account",
    "accounting_transfer_source_number",
    "accounting_transfer_source_currency",
    "accounting_transfer_target_period",
    "accounting_transfer_target_account",
    "accounting_transfer_target_number",
    "accounting_transfer_target_currency",
];

pub async fn list_column_types(
    _db_pool: &PgPool,
    _request: Request<Empty>,
) -> Result<Response<ListColumnTypesResponse>, Status> {
    let mut column_types = PREDEFINED_FIELD_TYPES
        .iter()
        .map(|(name, sql_type)| ColumnType {
            name: name.to_string(),
            sql_type: sql_type.to_string(),
        })
        .collect::<Vec<_>>();

    // The ACCOUNTING and ACCOUNTING_TRANSFER definitions are composite: each
    // expands into several schema-managed companion columns with different SQL
    // types, so they have no single underlying type.
    for name in [ACCOUNTING_FIELD_TYPE, ACCOUNTING_TRANSFER_FIELD_TYPE] {
        column_types.push(ColumnType {
            name: name.to_string(),
            sql_type: String::new(),
        });
    }

    for name in ACCOUNTING_TRANSFER_GENERATED_TYPES.iter().copied() {
        let sql_type = map_field_type(name)
            .map_err(|e| Status::internal(format!("Failed to map field type '{}': {}", name, e)))?;
        column_types.push(ColumnType {
            name: name.to_string(),
            sql_type,
        });
    }

    Ok(Response::new(ListColumnTypesResponse { column_types }))
}

#[cfg(test)]
mod tests {
    use tonic::Request;

    use common::proto::komp_ac::common::Empty;

    use super::list_column_types;

    fn entries() -> Vec<(String, String)> {
        // The handler ignores the pool, so a lazy, never-connected pool is fine.
        let db = sqlx::PgPool::connect_lazy("postgres://localhost/irrelevant").unwrap();
        let response =
            futures::executor::block_on(list_column_types(&db, Request::new(Empty::default())))
            .unwrap()
            .into_inner();
        response
            .column_types
            .iter()
            .map(|entry| (entry.name.clone(), entry.sql_type.clone()))
            .collect()
    }

    #[test]
    fn lists_common_field_types_with_sql_mappings() {
        let entries = entries();
        assert!(entries.contains(&("text".to_string(), "TEXT".to_string())));
        assert!(entries.contains(&("money".to_string(), "NUMERIC".to_string())));
        assert!(entries.contains(&("accounting".to_string(), String::new())));
    }

    #[test]
    fn every_non_compound_type_maps_to_a_sql_type() {
        for (name, sql_type) in entries() {
            if name == "accounting" || name == "accounting_transfer" {
                assert!(sql_type.is_empty(), "compound type '{}' should have no SQL type", name);
            } else {
                assert!(!sql_type.is_empty(), "field type '{}' has no SQL mapping", name);
            }
        }
    }
}
