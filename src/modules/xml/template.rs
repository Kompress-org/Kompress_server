//! A mapping compiled into the element tree both directions walk.
//!
//! Nodes are inserted in mapping order, so the first node that reaches an
//! element fixes its position among its siblings. A scope is the table rows
//! are read from: the mapping's table at the root, and a child table below
//! each repeating element.

use std::collections::HashMap;

use tonic::Status;

use super::invalid_mapping;
use super::mapping::{Mapping, Source};
use super::path::{Name, Namespaces, Step};

#[derive(Clone, Debug)]
pub(crate) struct Scope {
    pub table_id: i64,
    pub table_name: String,
    /// Physical column of this scope's table that links to the parent row.
    pub link: Option<String>,
    pub parent: Option<usize>,
    /// Link columns of this table whose target rows are read for export,
    /// as (physical link column, target table id).
    pub linked: Vec<(String, i64)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Value {
    Column {
        physical: String,
        default: Option<String>,
    },
    Linked {
        via: String,
        physical: String,
        default: Option<String>,
    },
    Constant(String),
}

/// What one text or attribute place exports and imports.
#[derive(Clone, Debug, Default)]
pub(crate) struct Slot {
    pub export: Option<Value>,
    /// Physical column of the scope table the imported value is written to.
    pub import: Option<String>,
}

impl Slot {
    fn is_empty(&self) -> bool {
        self.export.is_none() && self.import.is_none()
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Attribute {
    pub name: Name,
    pub namespace: Option<String>,
    pub slot: Slot,
}

#[derive(Clone, Debug)]
pub(crate) struct Element {
    pub name: Name,
    pub namespace: Option<String>,
    pub index: usize,
    pub text: Slot,
    pub attributes: Vec<Attribute>,
    pub children: Vec<Element>,
    /// The scope whose rows this element repeats for.
    pub repeat: Option<usize>,
}

impl Element {
    fn new(name: Name, namespace: Option<String>, index: usize) -> Self {
        Self {
            name,
            namespace,
            index,
            text: Slot::default(),
            attributes: Vec::new(),
            children: Vec::new(),
            repeat: None,
        }
    }

    pub(crate) fn matches(&self, namespace: Option<&str>, local: &str) -> bool {
        self.namespace.as_deref() == namespace && self.name.local == local
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Template {
    pub root: Element,
    pub scopes: Vec<Scope>,
    pub namespaces: Vec<(String, String)>,
}

impl Template {
    pub(crate) fn compile(mapping: &Mapping) -> Result<Self, Status> {
        let namespaces = Namespaces::new(&mapping.namespaces).map_err(invalid_mapping)?;
        let root_namespace = namespaces.element(&mapping.root).map_err(invalid_mapping)?;
        let mut scopes = vec![Scope {
            table_id: mapping.table.id,
            table_name: mapping.table.name.clone(),
            link: None,
            parent: None,
            linked: Vec::new(),
        }];

        // Scopes first, shortest path first, so a repeat inside a repeat
        // finds its parent scope already in place.
        let mut repeats = mapping
            .nodes
            .iter()
            .filter_map(|node| match &node.source {
                Source::Repeat { table, link } => Some((node, table, link)),
                _ => None,
            })
            .collect::<Vec<_>>();
        repeats.sort_by_key(|(node, _, _)| node.path.elements.len());
        let mut scope_by_path: HashMap<Vec<Step>, usize> = HashMap::new();
        for (node, table, link) in repeats {
            if node.path.attribute.is_some() || node.path.elements.is_empty() {
                return Err(invalid_mapping(format!(
                    "'{}': only an element can repeat",
                    node.path
                )));
            }
            if scope_by_path.contains_key(&node.path.elements) {
                return Err(invalid_mapping(format!(
                    "'{}' repeats twice",
                    node.path
                )));
            }
            let parent = enclosing_scope(&scope_by_path, &node.path.elements[..node.path.elements.len() - 1]);
            if link.table_id != table.id {
                return Err(invalid_mapping(format!(
                    "'{}': column '{}' is not in table '{}'",
                    node.path, link.name, table.name
                )));
            }
            if link.links_to.as_ref().map(|target| target.id) != Some(scopes[parent].table_id) {
                return Err(invalid_mapping(format!(
                    "'{}': column '{}' must link to table '{}'",
                    node.path, link.name, scopes[parent].table_name
                )));
            }
            scope_by_path.insert(node.path.elements.clone(), scopes.len());
            scopes.push(Scope {
                table_id: table.id,
                table_name: table.name.clone(),
                link: Some(link.physical.clone()),
                parent: Some(parent),
                linked: Vec::new(),
            });
        }

        let mut root = Element::new(mapping.root.clone(), root_namespace, 1);
        for node in &mapping.nodes {
            let mut element = &mut root;
            for (depth, step) in node.path.elements.iter().enumerate() {
                let position = match element
                    .children
                    .iter()
                    .position(|child| child.name == step.name && child.index == step.index)
                {
                    Some(position) => position,
                    None => {
                        let namespace = namespaces.element(&step.name).map_err(invalid_mapping)?;
                        element
                            .children
                            .push(Element::new(step.name.clone(), namespace, step.index));
                        element.children.len() - 1
                    }
                };
                element = &mut element.children[position];
                if let Some(scope) = scope_by_path.get(&node.path.elements[..=depth]) {
                    element.repeat = Some(*scope);
                }
            }
            if matches!(node.source, Source::Repeat { .. }) {
                continue;
            }
            let scope = enclosing_scope(&scope_by_path, &node.path.elements);
            let slot = match &node.path.attribute {
                None if node.path.elements.is_empty() => {
                    return Err(invalid_mapping("a node path is empty"));
                }
                None => &mut element.text,
                Some(name) => {
                    let position = match element
                        .attributes
                        .iter()
                        .position(|attribute| attribute.name == *name)
                    {
                        Some(position) => position,
                        None => {
                            let namespace =
                                namespaces.attribute(name).map_err(invalid_mapping)?;
                            element.attributes.push(Attribute {
                                name: name.clone(),
                                namespace,
                                slot: Slot::default(),
                            });
                            element.attributes.len() - 1
                        }
                    };
                    &mut element.attributes[position].slot
                }
            };
            let scope_table = &scopes[scope];
            let (export, import) = match &node.source {
                Source::Column { column, default } => {
                    if column.table_id != scope_table.table_id {
                        return Err(invalid_mapping(format!(
                            "'{}': column '{}' is not in table '{}'",
                            node.path, column.name, scope_table.table_name
                        )));
                    }
                    (
                        Value::Column {
                            physical: column.physical.clone(),
                            default: default.clone(),
                        },
                        Some(column.physical.clone()),
                    )
                }
                Source::Linked {
                    via,
                    column,
                    default,
                } => {
                    if via.table_id != scope_table.table_id {
                        return Err(invalid_mapping(format!(
                            "'{}': link '{}' is not in table '{}'",
                            node.path, via.name, scope_table.table_name
                        )));
                    }
                    let Some(target) = &via.links_to else {
                        return Err(invalid_mapping(format!(
                            "'{}': column '{}' is not a link",
                            node.path, via.name
                        )));
                    };
                    if column.table_id != target.id {
                        return Err(invalid_mapping(format!(
                            "'{}': column '{}' is not in table '{}'",
                            node.path, column.name, target.name
                        )));
                    }
                    let linked = (via.physical.clone(), target.id);
                    if !scopes[scope].linked.contains(&linked) {
                        scopes[scope].linked.push(linked);
                    }
                    (
                        Value::Linked {
                            via: via.physical.clone(),
                            physical: column.physical.clone(),
                            default: default.clone(),
                        },
                        None,
                    )
                }
                Source::Constant(value) => (Value::Constant(value.clone()), None),
                Source::Repeat { .. } => unreachable!("repeats are skipped above"),
            };
            if node.direction.exports() {
                if slot.export.is_some() {
                    return Err(invalid_mapping(format!(
                        "'{}' is exported twice",
                        node.path
                    )));
                }
                slot.export = Some(export);
            }
            if node.direction.imports() && let Some(import) = import {
                if slot.import.is_some() {
                    return Err(invalid_mapping(format!(
                        "'{}' is imported twice",
                        node.path
                    )));
                }
                slot.import = Some(import);
            }
            if slot.is_empty() {
                return Err(invalid_mapping(format!(
                    "'{}' neither exports nor imports anything",
                    node.path
                )));
            }
        }
        Ok(Self {
            root,
            scopes,
            namespaces: mapping.namespaces.clone(),
        })
    }
}

/// The innermost repeating element at or above `elements`.
fn enclosing_scope(scope_by_path: &HashMap<Vec<Step>, usize>, elements: &[Step]) -> usize {
    (0..=elements.len())
        .rev()
        .find_map(|length| scope_by_path.get(&elements[..length]).copied())
        .unwrap_or(0)
}
