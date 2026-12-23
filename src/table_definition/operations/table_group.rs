//! What each table is listed with, so clients can keep related tables together.

use super::get_table_catalog::CatalogTable;
use crate::capabilities::runtime::registry;
use common::proto::kompress::table_definition::profile_tree_response::table::Group;
use sqlx::PgPool;
use std::collections::{HashMap, HashSet};
use tonic::Status;

struct TableOrigin {
    table_id: i64,
    root_table_id: Option<i64>,
    owner_module: Option<String>,
}

/// The group of every table in `tables` that has one, by table id.
pub(super) async fn load(
    pool: &PgPool,
    tables: &[CatalogTable],
) -> Result<HashMap<i64, Group>, Status> {
    if tables.is_empty() {
        return Ok(HashMap::new());
    }
    let table_ids = tables.iter().map(|table| table.id).collect::<Vec<_>>();
    let origins = sqlx::query_as!(
        TableOrigin,
        r#"
        SELECT definition.id AS "table_id!", definition.root_table_definition_id AS root_table_id,
               binding.owner_module AS "owner_module?"
        FROM table_definitions definition
        LEFT JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
        WHERE definition.id = ANY($1)
        "#,
        &table_ids,
    )
    .fetch_all(pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load table groups: {error}")))?;
    Ok(groups(&origins, tables))
}

fn groups(origins: &[TableOrigin], tables: &[CatalogTable]) -> HashMap<i64, Group> {
    let names = tables
        .iter()
        .map(|table| (table.id, table.name.as_str()))
        .collect::<HashMap<_, _>>();
    // A main table is its own root, so only its children tell that it has a family.
    let roots = origins
        .iter()
        .filter_map(|origin| origin.root_table_id)
        .collect::<HashSet<_>>();
    let modules = registry();
    origins
        .iter()
        .filter_map(|origin| {
            let module = origin
                .owner_module
                .as_deref()
                .and_then(|owner| modules.table_group(owner));
            let group = if let Some(module) = module {
                Group::Module(module.to_proto())
            } else {
                let root = origin
                    .root_table_id
                    .or_else(|| roots.get(&origin.table_id).copied())?;
                Group::TemplateRootTable(names.get(&root)?.to_string())
            };
            Some((origin.table_id, group))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::table_definition::managed_table::ManagedTableKind;

    fn table(id: i64, name: &str) -> CatalogTable {
        CatalogTable {
            id,
            name: name.to_string(),
            depends_on: Vec::new(),
            row_display_columns: Vec::new(),
            table_kind: ManagedTableKind::Dynamic,
            global: false,
            profile_name: String::new(),
            qr_input_config: Default::default(),
            group: None,
        }
    }

    fn origin(table_id: i64, root_table_id: Option<i64>, owner: Option<&str>) -> TableOrigin {
        TableOrigin {
            table_id,
            root_table_id,
            owner_module: owner.map(str::to_string),
        }
    }

    #[test]
    fn tables_are_grouped_by_module_or_document_template() {
        let tables = [
            table(1, "Faktura"),
            table(2, "Faktura_polozky"),
            table(3, "xml_mappings"),
            table(4, "adresar"),
            table(5, "quantity_ledger"),
            table(6, "doc_runs"),
            table(7, "poznamky"),
        ];
        let origins = [
            origin(1, None, None),
            origin(2, Some(1), None),
            origin(3, None, Some("xml")),
            origin(4, None, None),
            origin(5, None, Some("core")),
            origin(6, None, Some("documents")),
            origin(7, None, Some("documents_text")),
        ];

        let groups = groups(&origins, &tables);

        let invoice = Group::TemplateRootTable("Faktura".into());
        let module = |table_id: i64| match groups.get(&table_id) {
            Some(Group::Module(module)) => Some((module.id.as_str(), module.title.as_str())),
            _ => None,
        };
        assert_eq!(groups.get(&1), Some(&invoice));
        assert_eq!(groups.get(&2), Some(&invoice));
        assert_eq!(module(3), Some(("xml", "XML")));
        assert_eq!(groups.get(&4), None);
        assert_eq!(groups.get(&5), None);
        assert_eq!(module(6), Some(("documents", "Documents")));
        assert_eq!(module(7), module(6));
    }
}
