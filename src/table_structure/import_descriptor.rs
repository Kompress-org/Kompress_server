use common::field_type::{FieldPrecision, FieldType};
use std::collections::{HashMap, HashSet};

use crate::table_definition::models::ColumnDeclaration;
use common::proto::komp_ac::table_structure::{
    GetTableImportDescriptorRequest, GetTableImportDescriptorResponse, GetTableStructureRequest,
    ImportFieldDescriptor, ImportLinkDescriptor, ImportValueKind,
};
use common::system_column::is_system_column;
use sqlx::{PgPool, Row};
use tonic::Status;

use crate::catalog::shared::column_mapping::load_table_column_mappings;

pub async fn get_table_import_descriptor(
    db_pool: &PgPool,
    request: GetTableImportDescriptorRequest,
) -> Result<GetTableImportDescriptorResponse, Status> {
    let requested_profile_name = request.profile_name;
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        db_pool,
        &requested_profile_name,
        &request.table_name,
    )
    .await?;
    let table_name = resolved.table_name.clone();
    let (table_revision, columns_json) = sqlx::query_as::<_, (i64, serde_json::Value)>(
        "SELECT import_revision, columns FROM table_definitions WHERE id = $1",
    )
    .bind(resolved.table_definition_id)
    .fetch_one(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Import table metadata lookup failed: {error}"))
    })?;
    let mut structures = super::query::get_table_structure(
        db_pool,
        GetTableStructureRequest {
            profile_name: requested_profile_name.clone(),
            table_names: vec![table_name.clone()],
        },
    )
    .await?
    .table_structures;
    let structure = structures
        .remove(&table_name)
        .ok_or_else(|| crate::error::internal("Import table structure is missing"))?;

    let stored_columns: Vec<ColumnDeclaration> =
        serde_json::from_value(columns_json).map_err(|error| {
            crate::error::internal(format!("Import column metadata is invalid: {error}"))
        })?;
    let mappings =
        load_table_column_mappings(db_pool, resolved.table_definition_id, &[])
            .await
            .map_err(|error| {
                crate::error::internal(format!("Import column mapping lookup failed: {error}"))
            })?;
    if mappings.is_empty() && !stored_columns.is_empty() {
        return Err(crate::error::internal(sqlx::Error::RowNotFound));
    }
    let mappings_by_name = mappings
        .iter()
        .map(|mapping| (mapping.display_name.as_str(), mapping))
        .collect::<HashMap<_, _>>();
    let required_by_name = stored_columns
        .iter()
        .map(|column| (column.name.as_str(), column.required))
        .collect::<HashMap<_, _>>();
    let script_targets = sqlx::query_scalar::<_, String>(
        r#"SELECT target.display_name
           FROM table_scripts script
           JOIN table_definition_columns target
             ON target.table_definition_id = script.table_definitions_id
            AND target.physical_name = script.target_column
           WHERE script.table_definitions_id = $1"#,
    )
    .bind(resolved.table_definition_id)
    .fetch_all(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Import script requirements lookup failed: {error}"))
    })?
    .into_iter()
    .collect::<HashSet<_>>();
    let mut links = load_links(db_pool, resolved.table_definition_id).await?;
    let bindings = crate::capabilities::registry()
        .load_value_bindings(db_pool, resolved.table_definition_id)
        .await?;
    let imports = bindings.import_bindings();
    for mapping in &mappings {
        if imports
            .iter()
            .any(|binding| binding.physical_name == mapping.physical_name)
        {
            links.remove(&mapping.id);
        }
    }

    let fields = structure
        .columns
        .into_iter()
        .map(|column| {
            let system = is_system_column(&column.name);
            let mapping = mappings_by_name.get(column.name.as_str()).copied();
            let binding = mapping.and_then(|mapping| {
                imports
                    .iter()
                    .find(|binding| binding.physical_name == mapping.physical_name)
            });
            let module_reference = binding.is_some_and(|binding| binding.reference);
            let storage_type = if binding.is_some() {
                "TEXT".to_string()
            } else {
                column.data_type
            };
            let logical_type = mapping
                .map(|mapping| mapping.field_type.clone())
                .or_else(|| system_logical_type(&column.name));
            let writable = !column.is_primary_key
                && !column.read_only
                && (!system || column.name == "deleted");
            let required = writable
                && !system
                && (required_by_name
                    .get(column.name.as_str())
                    .copied()
                    .unwrap_or(false)
                    || script_targets.contains(&column.name));
            let deleted = column.name == "deleted";
            let accepts_null = writable && !required && !deleted;
            let mut accepted_value_kinds = accepted_value_kinds(
                writable,
                accepts_null,
                logical_type.as_ref(),
                &storage_type,
                links.contains_key(&column.column_id),
            );
            if writable && module_reference {
                accepted_value_kinds.push(ImportValueKind::IntegerString as i32);
            }
            ImportFieldDescriptor {
                column_id: column.column_id,
                name: column.name,
                logical_type: logical_type.map_or_else(|| "system".into(), |kind| kind.to_string()),
                storage_type,
                writable,
                required,
                may_omit: writable && (!required || deleted),
                accepts_null,
                system,
                generated: column.generated,
                generated_from: column.generated_from,
                link: links.get(&column.column_id).cloned(),
                accepted_value_kinds,
                module_reference,
            }
        })
        .collect();

    let current_revision = sqlx::query_scalar::<_, i64>(
        "SELECT import_revision FROM table_definitions WHERE id = $1 AND deleted = FALSE",
    )
    .bind(resolved.table_definition_id)
    .fetch_optional(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Import table revision verification failed: {error}"
        ))
    })?
    .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-97f62201ac22"))?;
    if current_revision != table_revision {
        return Err(crate::i18n::status(
            tonic::Code::Aborted,
            "server-97f62201ac22",
        ));
    }

    Ok(GetTableImportDescriptorResponse {
        requested_profile_name,
        storage_profile_name: resolved.schema_name,
        table_name,
        table_id: resolved.table_definition_id,
        table_revision,
        fields,
    })
}

async fn load_links(
    db_pool: &PgPool,
    table_definition_id: i64,
) -> Result<HashMap<i64, ImportLinkDescriptor>, Status> {
    let rows = sqlx::query(
        r#"SELECT link.column_id, target.id AS target_table_id,
                  target_schema.name AS target_profile_name,
                  target.table_name AS target_table_name,
                  target.row_display_columns
           FROM table_definition_links link
           JOIN table_definitions target ON target.id = link.linked_table_id
           JOIN schemas target_schema ON target_schema.id = target.schema_id
           WHERE link.source_table_id = $1"#,
    )
    .bind(table_definition_id)
    .fetch_all(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Import link metadata lookup failed: {error}"))
    })?;
    let mut links: HashMap<i64, ImportLinkDescriptor> = rows
        .into_iter()
        .map(|row| {
            let read =
                |error| crate::error::internal(format!("Import link metadata is invalid: {error}"));
            let column_id: i64 = row.try_get("column_id").map_err(read)?;
            Ok((
                column_id,
                ImportLinkDescriptor {
                    target_table_id: row.try_get("target_table_id").map_err(read)?,
                    target_profile_name: row.try_get("target_profile_name").map_err(read)?,
                    target_table_name: row.try_get("target_table_name").map_err(read)?,
                    target_row_display_columns: row.try_get("row_display_columns").map_err(read)?,
                },
            ))
        })
        .collect::<Result<_, Status>>()?;
    for link in links.values_mut() {
        let visibility = crate::capabilities::for_table(db_pool, link.target_table_id)
            .await?
            .load_column_visibility(db_pool, link.target_table_id, &link.target_table_name)
            .await?;
        link.target_row_display_columns
            .retain(|column| visibility.is_visible(column));
    }
    Ok(links)
}

fn system_logical_type(name: &str) -> Option<FieldType> {
    match name {
        "id" | "row_revision" => Some(FieldType::BigInt),
        "deleted" => Some(FieldType::Boolean),
        "created_at" => Some(FieldType::Instant(FieldPrecision::ZERO)),
        _ => None,
    }
}

fn accepted_value_kinds(
    writable: bool,
    accepts_null: bool,
    logical_type: Option<&FieldType>,
    storage_type: &str,
    link: bool,
) -> Vec<i32> {
    if !writable {
        return Vec::new();
    }
    let mut kinds = Vec::new();
    if accepts_null {
        kinds.push(ImportValueKind::Null as i32);
    }
    if link {
        kinds.extend([
            ImportValueKind::Number as i32,
            ImportValueKind::IntegerString as i32,
            ImportValueKind::LinkDisplay as i32,
        ]);
    } else if storage_type.eq_ignore_ascii_case("TEXT") {
        kinds.push(ImportValueKind::String as i32);
    } else if logical_type == Some(&FieldType::Boolean) {
        kinds.push(ImportValueKind::Boolean as i32);
    } else if storage_type.eq_ignore_ascii_case("BIGINT") {
        kinds.extend([
            ImportValueKind::Number as i32,
            ImportValueKind::IntegerString as i32,
        ]);
    } else if storage_type.eq_ignore_ascii_case("INTEGER") {
        kinds.push(ImportValueKind::Number as i32);
    } else {
        kinds.push(ImportValueKind::String as i32);
    }
    kinds
}
