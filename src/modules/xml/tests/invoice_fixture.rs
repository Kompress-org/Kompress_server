//! Exercise the real template compiler and XML writer on synthetic invoice
//! rows without a database. Assign physical columns in declaration order.
use super::*;
use crate::modules::xml::blueprint::PortableMapping;
use serde_json::Value;

pub(crate) fn render_rows(blueprint: &Value, data: &Value) -> String {
    render_with_mapping(blueprint, data).0
}

pub(crate) fn render_with_mapping(blueprint: &Value, data: &Value) -> (String, super::super::write::RenderedMapping) {
    let portable: PortableMapping =
        serde_json::from_value(blueprint["profile"]["xml_mappings"][0].clone()).unwrap();
    let tables = blueprint["tables"].as_array().unwrap();
    let lookup = |name: &str| {
        table(
            1 + tables.iter().position(|t| t["name"] == name).unwrap() as i64,
            name,
        )
    };
    let resolve = |owner: &TableRef, name: &str| {
        let columns = tables[owner.id as usize - 1]["columns"].as_array().unwrap();
        let index = columns
            .iter()
            .position(|c| c["name"] == name)
            .expect("fixture references an unknown column");
        let mut field = column(owner.id, &(index + 1).to_string(), name);
        // Linked values inherit their scalar type from the source column.
        field.links_to = columns[index]["field_type"].as_str()
            .and_then(|kind| kind.strip_prefix("link("))
            .and_then(|s| s.strip_suffix(')'))
            .map(&lookup);
        field
    };
    let mut mapping = Mapping {
        name: portable.name,
        table: lookup(&portable.table),
        root: Name::parse(&portable.root).unwrap(),
        namespaces: portable
            .namespaces
            .into_iter()
            .map(|n| (n.prefix, n.uri))
            .collect(),
        nodes: vec![],
    };
    for n in &portable.nodes {
        let owner = portable
            .nodes
            .iter()
            .find(|p| !p.repeat_table.is_empty() && n.path.starts_with(&format!("{}/", p.path)))
            .map(|p| lookup(&p.repeat_table))
            .unwrap_or_else(|| mapping.table.clone());
        let default = (!n.value.is_empty()).then(|| n.value.clone());
        let source = if !n.repeat_table.is_empty() {
            let table = lookup(&n.repeat_table);
            Source::Repeat {
                via: None,
                link: resolve(&table, &n.column),
                table,
            }
        } else if n.row_number {
            Source::RowNumber
        } else if !n.via_column.is_empty() {
            let via = resolve(&owner, &n.via_column);
            Source::Linked {
                column: resolve(via.links_to.as_ref().unwrap(), &n.column),
                via,
                default,
            }
        } else if !n.column.is_empty() {
            Source::Column {
                column: resolve(&owner, &n.column),
                default,
            }
        } else {
            Source::Constant(n.value.clone())
        };
        mapping.nodes.push(Node {
            direction: n.direction,
            ..node(&n.path, source)
        });
    }
    let template = Template::compile(&mapping).unwrap();
    let mut records: Vec<Vec<Record>> = vec![vec![]; template.scopes.len()];
    for (index, scope) in template.scopes.iter().enumerate().rev() {
        let owner = lookup(&scope.table_name);
        let rows = data[&scope.table_name].as_array().unwrap();
        for row in rows {
            let mut record = Record::default();
            for (name, value) in row.as_object().unwrap() {
                let col = resolve(&owner, name);
                if let Some(target) = col.links_to {
                    record.linked.insert(
                        col.physical,
                        value
                            .as_object()
                            .unwrap()
                            .iter()
                            .map(|(key, value)| {
                                (
                                    resolve(&target, key).physical,
                                    value.as_str().unwrap().to_owned(),
                                )
                            })
                            .collect(),
                    );
                } else {
                    record
                        .values
                        .insert(col.physical, value.as_str().unwrap().to_owned());
                }
            }
            for (child_index, _) in template
                .scopes
                .iter()
                .enumerate()
                .filter(|(_, s)| s.parent == Some(index))
            {
                record
                    .children
                    .insert(child_index, records[child_index].clone());
            }
            records[index].push(record);
        }
    }
    super::super::write::RenderedMapping::render(&template, &records[0][0], mapping).unwrap()
}
