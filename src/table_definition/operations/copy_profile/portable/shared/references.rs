use super::*;
use crate::table_script::dependencies::{ColumnAccessOrigin, DependencyType};
use common::carry::CarryDestination;
use common::ui_helper::UiHelperDataMenuItem;
use std::borrow::Cow;

// A yearly file can use the owner's columns and the fields it explicitly
// requested. A field belonging only to another year is not a dependency.
pub(in super::super) fn planning_tables<'a>(
    blueprint: &'a Blueprint,
    operations: &[TableImportOperation],
    actions: &mut Vec<ActionRecord>,
) -> Result<(Cow<'a, [TableDeclaration]>, bool), Status> {
    let mut tables = Cow::Borrowed(blueprint.tables.as_slice());
    let mut additions = HashSet::new();
    for (index, operation) in operations.iter().enumerate() {
        if let TableImportOperation::Shared(existing) = operation {
            if !existing.base.is_empty() {
                tables.to_mut()[index]
                    .columns
                    .extend_from_slice(&existing.base);
                for field in &existing.additions {
                    additions.insert((
                        canonical_table_name(&existing.before.name),
                        canonical_alias(&field.name),
                    ));
                }
            }
        }
    }
    let referenced = matches!(&tables, Cow::Owned(_)) && validate(&tables, &additions, actions)?;
    Ok((tables, referenced))
}

fn validate(
    tables: &[TableDeclaration],
    additions: &HashSet<(String, String)>,
    actions: &mut Vec<ActionRecord>,
) -> Result<bool, Status> {
    let mut referenced = false;
    let mut types = HashMap::new();
    resolve_declared_types(tables, &mut types)?;
    let analyzer = DependencyAnalyzer::new(0);
    for table in tables {
        let Some(own) = types.get(&table_key(table)) else {
            continue;
        };
        // Reserve names before generating a reverse child link which might
        // otherwise claim one of the new aliases.
        for child in implied_children(tables, table) {
            for name in [child.key, child.plain] {
                referenced |= additions
                    .contains(&(canonical_table_name(&table.name), canonical_alias(&name)));
            }
        }
        let mut require = |link: &str, source: &str| {
            let Some(name) = own
                .get(&canonical_alias(link))
                .and_then(FieldType::link_target)
            else {
                return;
            };
            let Some(target) = find_declaration(tables, table.global, name) else {
                return;
            };
            if !target
                .shared
                .as_ref()
                .is_some_and(SharedTable::is_extension)
            {
                return;
            }
            referenced |=
                additions.contains(&(canonical_table_name(name), canonical_alias(source)));
            if !target
                .columns
                .iter()
                .any(|field| canonical_alias(&field.name) == canonical_alias(source))
            {
                let mut missing = action(
                    BlueprintActionKind::Conflict,
                    format!("global/{}/column/{source}", target.name),
                    format!(
                        "'{}.{}' references '{}' outside the shared base and requested columns",
                        table.name, link, source
                    ),
                );
                missing.differences = Some(BlueprintTableDifferences {
                    only_in_blueprint: vec![source.to_owned()],
                    ..Default::default()
                });
                actions.push(missing);
            }
        };
        for item in &table.columns {
            if let Some(linked) = &item.linked_value {
                require(&linked.link_column, &linked.source_column);
            }
            for linked in item.link_conditions.keys() {
                require(&item.name, linked);
            }
            if let Some(
                CurrencyFillDeclaration::DefaultFromSource { source }
                | CurrencyFillDeclaration::LockedToSource { source },
            ) = item.row_currency.as_ref().map(|currency| &currency.fill)
            {
                require(&source.link_column, &source.source_column);
            }
            for posting in &item.ledger_postings {
                require(&posting.link_column, &posting.target_column);
            }
        }
        for item in &table.ui_helper.data_menu {
            if let UiHelperDataMenuItem::LinkedColumn {
                link_column,
                source_column,
                ..
            } = item
            {
                require(link_column, source_column);
            }
        }
        for transfer in &table.carry {
            if let CarryDestination::Parent { link_column } = &transfer.destination {
                for field in transfer.fields.keys() {
                    require(link_column, field);
                }
            }
        }
        for script in &table.scripts {
            for dependency in analyzer
                .analyze_script_dependencies(&script.script)
                .map_err(Status::from)?
            {
                match dependency.dependency_type {
                    DependencyType::ColumnAccess {
                        column,
                        origin: ColumnAccessOrigin::Link,
                    }
                    | DependencyType::LedgerEffect { column, .. } => {
                        require(&dependency.name_in_script, &column)
                    }
                    _ => {}
                }
            }
        }
    }
    Ok(referenced)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn shared_references_resolve_links_projections_and_steel_syntax() {
        let mut tables: Vec<TableDeclaration> = serde_json::from_value(json!([
            {"name":"contacts","global":true,"create":false,
             "shared":{"kind":"extend","contract":"warehouse.contacts.v1"},
             "columns":[{"name":"Name","field_type":"text"},{"name":"KZ","field_type":"text"}]},
            {"name":"orders","columns":[
                {"name":"Contact","field_type":"link(contacts)"},
                {"name":"Customer","linked_value":{"link_column":"Contact","source_column":"name"}},
                {"name":"Note","field_type":"text"}],
             "scripts":[{"column":"Note","script":r#"(if #true "(steel_get_column \"Contact\" \"not_a_column\")" (steel_get_column "Contact" "KZ"))"#}]}
        ])).unwrap();
        let mut actions = Vec::new();
        let added = HashSet::from([("contacts".to_owned(), canonical_alias("KZ"))]);
        assert!(validate(&tables, &added, &mut actions).unwrap());
        tables[1].scripts.clear();
        assert!(!validate(&tables, &added, &mut actions).unwrap());
        tables[1].columns[1]
            .linked_value
            .as_mut()
            .unwrap()
            .source_column = "KZ".into();
        assert!(validate(&tables, &added, &mut actions).unwrap());
        assert!(actions.is_empty());
        tables[1].columns[1]
            .linked_value
            .as_mut()
            .unwrap()
            .source_column = "Missing".into();
        tables[1].scripts.push(
            serde_json::from_value(
                json!({"column":"Note","script":r#"(steel_get_column "Contact" "Unrequested")"#}),
            )
            .unwrap(),
        );
        validate(&tables, &added, &mut actions).unwrap();
        assert_eq!(actions.len(), 2);
        assert!(
            actions
                .iter()
                .all(|item| item.action == BlueprintActionKind::Conflict)
        );
    }
}
