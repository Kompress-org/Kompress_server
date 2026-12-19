use common::field_type::{FieldPrecision, FieldType};
use std::collections::{HashMap, HashSet};

use crate::table_definition::models::ColumnDeclaration;
use common::proto::kompress::table_structure::{
    GetTableImportDescriptorRequest, GetTableImportDescriptorResponse, GetTableStructureRequest,
    ImportFieldDescriptor, ImportLinkDescriptor,
};
use common::system_column::is_system_column;
use common::proto::kompress::common::CellKind;
use sqlx::PgPool;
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
    let metadata = sqlx::query!(
        r#"SELECT import_revision, columns, lifecycle_policy->>'owner_link_column' AS "owner_link?"
           FROM table_definitions WHERE id = $1 AND deleted = FALSE"#,
        resolved.table_definition_id,
    )
    .fetch_one(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Import table metadata lookup failed: {error}"))
    })?;
    let table_revision = metadata.import_revision;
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
        serde_json::from_value(metadata.columns).map_err(|error| {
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
    let script_targets = sqlx::query_scalar!(
        r#"SELECT target.physical_name
           FROM table_scripts script
           JOIN table_definition_columns target
             ON target.table_definition_id = script.table_definitions_id
            AND target.physical_name = script.target_column
           WHERE script.table_definitions_id = $1"#,
        resolved.table_definition_id,
    )
    .fetch_all(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Import script requirements lookup failed: {error}"))
    })?
    .into_iter()
    .collect::<HashSet<_>>();
    let overridable = crate::tables_data::operations::script_overrides::targets(
        db_pool, resolved.table_definition_id,
    ).await?;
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

    let requirements = crate::table_script::derived::display_requirements(db_pool, &[resolved.table_definition_id]).await?
        .remove(&resolved.table_definition_id).unwrap_or_default();
    // A child reference column holds no value of its own, so nothing imports it.
    let fields = structure
        .columns
        .into_iter()
        .filter(|column| column.child_reference.is_none())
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
            // Imported rows are created live, so no system column is writable.
            let writable = !column.is_primary_key && !column.read_only && !system;
            let calculated = mapping.is_some_and(|mapping| script_targets.contains(&mapping.physical_name));
            let overridable = mapping.is_some_and(|mapping| overridable.contains_key(&mapping.physical_name));
            let required = requirements.contains_key(&column.name)
                || mapping.is_some_and(|mapping| metadata.owner_link.as_ref() == Some(&mapping.physical_name));
            let required_by = requirements.get(&column.name).cloned().unwrap_or_default();
            let (may_omit, accepts_null) = import_presence(writable, required, calculated || overridable, column.generated_role == common::proto::kompress::table_structure::CompanionRole::RateMode as i32);
            let accepted_kinds = accepted_kinds(
                writable,
                CellKind::try_from(column.cell_kind).map_err(crate::error::internal)?,
                links.contains_key(&column.column_id),
                module_reference,
            );
            Ok(ImportFieldDescriptor {
                column_id: column.column_id,
                name: column.name,
                logical_type: logical_type.map_or_else(|| "system".into(), |kind| kind.to_string()),
                storage_type,
                writable,
                required,
                required_by,
                may_omit,
                accepts_null,
                system,
                generated: column.generated,
                generated_from: column.generated_from,
                link: links.get(&column.column_id).cloned(),
                accepted_kinds,
                module_reference,
                calculated,
                overridable,
            })
        })
        .collect::<Result<Vec<_>, Status>>()?;

    let current_revision = sqlx::query_scalar!(
        r#"SELECT import_revision FROM table_definitions WHERE id = $1 AND deleted = FALSE"#,
        resolved.table_definition_id,
    )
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
    let rows = sqlx::query!(
        r#"SELECT link.column_id, target.id AS target_table_id,
                  target_schema.name AS target_profile_name,
                  target.table_name AS target_table_name,
                  target.row_display_columns
           FROM table_definition_links link
           JOIN table_definitions target ON target.id = link.linked_table_id AND target.deleted = FALSE
           JOIN schemas target_schema ON target_schema.id = target.schema_id
           WHERE link.source_table_id = $1"#,
        table_definition_id,
    )
    .fetch_all(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Import link metadata lookup failed: {error}"))
    })?;
    let mut links: HashMap<i64, ImportLinkDescriptor> = rows
        .into_iter()
        .map(|row| {
            (
                row.column_id,
                ImportLinkDescriptor {
                    target_table_id: row.target_table_id,
                    target_profile_name: row.target_profile_name,
                    target_table_name: row.target_table_name,
                    target_row_display_columns: row.row_display_columns,
                    target_match_columns: Vec::new(),
                },
            )
        })
        .collect();
    for link in links.values_mut() {
        let visibility = crate::capabilities::for_table(db_pool, link.target_table_id)
            .await?
            .load_column_visibility(db_pool, link.target_table_id, &link.target_table_name)
            .await?;
        link.target_row_display_columns
            .retain(|column| visibility.is_visible(column));
        link.target_match_columns =
            crate::tables_data::import::link_matching::import_match_columns(
                db_pool,
                link.target_table_id,
                &link.target_table_name,
            )
            .await?
            .into_iter()
            .map(|(public, _)| public)
            .collect();
    }
    Ok(links)
}

fn import_presence(writable: bool, required: bool, calculated: bool, rate_mode: bool) -> (bool, bool) {
    (writable && (!required || calculated || rate_mode), writable && !required)
}

fn system_logical_type(name: &str) -> Option<FieldType> {
    match name {
        "id" | "row_revision" => Some(FieldType::BigInt),
        "deleted" => Some(FieldType::Boolean),
        "created_at" => Some(FieldType::Instant(FieldPrecision::ZERO)),
        _ => None,
    }
}

fn accepted_kinds(writable: bool, kind: CellKind, link: bool, module_reference: bool) -> Vec<i32> {
    if !writable {
        return Vec::new();
    }
    // A module reference is the text the module resolves, a path or an id.
    if module_reference {
        return vec![CellKind::Text as i32];
    }
    let mut kinds = vec![kind as i32];
    if link {
        kinds.push(CellKind::Text as i32);
    }
    kinds
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn effective_import_requirement_preserves_calculated_omission() {
        use crate::table_script::derived::{DerivedColumn, Input, effective_requirements};
        let derived = vec![DerivedColumn { output: "total".into(), inputs: vec![Input::SameRow("amount".into())] }];
        let optional = effective_requirements(&derived, []);
        assert!(!optional.contains_key(&Input::SameRow("total".into())));
        assert_eq!(import_presence(true, false, true, false), (true, true));
        let required = effective_requirements(&derived, ["total".into()]);
        assert!(required.contains_key(&Input::SameRow("total".into())));
        assert_eq!(required[&Input::SameRow("amount".into())].iter().cloned().collect::<Vec<_>>(), vec!["total"]);
        assert_eq!(import_presence(true, true, true, false), (true, false));
        assert_eq!(import_presence(true, true, false, false), (false, false));
    }

    #[test]
    fn import_kinds_describe_typed_values_and_optional_link_labels() {
        for kind in [CellKind::Money, CellKind::Boolean, CellKind::Decimal, CellKind::Temporal] {
            assert_eq!(accepted_kinds(true, kind, false, false), vec![kind as i32]);
        }
        assert_eq!(
            accepted_kinds(true, CellKind::Link, true, false),
            vec![CellKind::Link as i32, CellKind::Text as i32],
        );
    }

    #[test]
    fn module_references_take_text_and_read_only_fields_take_nothing() {
        assert_eq!(accepted_kinds(true, CellKind::Text, false, true), vec![CellKind::Text as i32]);
        assert_eq!(accepted_kinds(true, CellKind::Text, false, false), vec![CellKind::Text as i32]);
        assert!(accepted_kinds(false, CellKind::Unspecified, true, true).is_empty());
    }
}
