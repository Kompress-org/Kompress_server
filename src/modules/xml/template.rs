//! A mapping compiled into the element tree both directions walk.
//!
//! Nodes are inserted in mapping order, so the first node that reaches an
//! element fixes its position among its siblings. A scope is the table rows
//! are read from: the mapping's table at the root, and a child table below
//! each repeating element.

use std::collections::{BTreeSet, HashMap};

use tonic::Status;

use super::invalid_mapping;
use super::mapping::{ColumnRef, Direction, Mapping, Source, TableRef};
use super::path::{Name, Namespaces, Path, Step};

#[derive(Clone, Debug)]
pub(crate) struct Scope {
    pub table_id: i64,
    pub table_name: String,
    /// Physical link column on the repeating table.
    pub link: Option<String>,
    /// Optional physical link on the parent that selects the same target.
    pub via: Option<String>,
    pub parent: Option<usize>,
    /// Which ways rows of this scope travel. A repeat inside another repeat
    /// keeps only what the outer one allows.
    pub direction: Direction,
    /// Link columns of this table whose target rows are read for export,
    /// as (physical link column, target table).
    pub linked: Vec<(String, TableRef)>,
    /// Indexes into the mapping for values exported in this scope.
    pub export_nodes: Vec<usize>,
}

impl Scope {
    fn linked_table<'a>(&mut self, via: &'a ColumnRef, path: &Path) -> Result<&'a TableRef, Status> {
        if via.table_id != self.table_id {
            return Err(invalid_mapping(format!(
                "'{path}': link '{}' is not in table '{}'", via.name, self.table_name
            )));
        }
        let target = via.links_to.as_ref().ok_or_else(|| {
            invalid_mapping(format!("'{path}': column '{}' is not a link", via.name))
        })?;
        let linked = (via.physical.clone(), target.clone());
        if !self.linked.contains(&linked) {
            self.linked.push(linked);
        }
        Ok(target)
    }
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
    pub parent_value: bool,
    pub attributes: Vec<Attribute>,
    pub children: Vec<Element>,
    /// The scope whose rows this element repeats for.
    pub repeat: Option<Repeat>,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Repeat {
    pub scope: usize,
    pub exports: bool,
    /// False also when nothing inside the element is imported, so an import
    /// never creates empty rows.
    pub imports: bool,
}

impl Element {
    fn new(name: Name, namespace: Option<String>, index: usize) -> Self {
        Self {
            name,
            namespace,
            index,
            text: Slot::default(),
            parent_value: false,
            attributes: Vec::new(),
            children: Vec::new(),
            repeat: None,
        }
    }

    /// Fixed alternatives before an imported repeat are identified by a constant child.
    pub(super) fn discriminator(&self) -> Option<(&Element, &str)> {
        self.children.iter().find_map(|field| match &field.text.export {
            Some(Value::Constant(value)) if !value.is_empty() => Some((field, value.trim())),
            _ => None,
        })
    }

    pub(crate) fn matches(&self, namespace: Option<&str>, local: &str) -> bool {
        self.namespace.as_deref() == namespace && self.name.local == local
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Template {
    /// The mapping's name.
    pub name: String,
    pub root: Element,
    pub(super) rules: Vec<super::links::Rule>,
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
            via: None,
            parent: None,
            direction: Direction::Both,
            linked: Vec::new(),
            export_nodes: Vec::new(),
        }];

        // Scopes first, shortest path first, so a repeat inside a repeat
        // finds its parent scope already in place.
        let mut repeats = mapping
            .nodes
            .iter()
            .filter_map(|node| match &node.source {
                Source::Repeat { table, link, via } => Some((node, table, link, via)),
                _ => None,
            })
            .collect::<Vec<_>>();
        repeats.sort_by_key(|(node, ..)| node.path.elements.len());
        let mut scope_by_path: HashMap<Vec<Step>, usize> = HashMap::new();
        for (node, table, link, via) in repeats {
            if node.path.parent || node.path.attribute.is_some() || node.path.elements.is_empty() {
                return Err(invalid_mapping(format!(
                    "'{}': only an element can repeat",
                    node.path
                )));
            }
            if scope_by_path.contains_key(&node.path.elements) {
                return Err(invalid_mapping(format!("'{}' repeats twice", node.path)));
            }
            let parent = enclosing_scope(
                &scope_by_path,
                &node.path.elements[..node.path.elements.len() - 1],
            );
            if link.table_id != table.id {
                return Err(invalid_mapping(format!(
                    "'{}': column '{}' is not in table '{}'",
                    node.path, link.name, table.name
                )));
            }
            let (target_id, target_name) = if let Some(via) = via {
                let target = scopes[parent].linked_table(via, &node.path)?;
                (target.id, target.name.as_str())
            } else {
                (scopes[parent].table_id, scopes[parent].table_name.as_str())
            };
            if link.links_to.as_ref().map(|target| target.id) != Some(target_id) {
                return Err(invalid_mapping(format!(
                    "'{}': column '{}' must link to table '{}'",
                    node.path, link.name, target_name
                )));
            }
            let direction = node
                .direction
                .within(scopes[parent].direction)
                .ok_or_else(|| {
                    invalid_mapping(format!(
                        "'{}': its direction conflicts with the repeat around it",
                        node.path
                    ))
                })?;
            let direction = if via.is_some() {
                direction.within(Direction::Export).ok_or_else(|| {
                    invalid_mapping(format!("'{}': a linked repeat is export only", node.path))
                })?
            } else {
                direction
            };
            scope_by_path.insert(node.path.elements.clone(), scopes.len());
            scopes.push(Scope {
                table_id: table.id,
                table_name: table.name.clone(),
                link: Some(link.physical.clone()),
                via: via.as_ref().map(|column| column.physical.clone()),
                parent: Some(parent),
                direction,
                linked: Vec::new(),
                export_nodes: Vec::new(),
            });
        }

        let mut root = Element::new(mapping.root.clone(), root_namespace, 1);
        let mut imported = BTreeSet::new();
        for (ordinal, node) in mapping.nodes.iter().enumerate() {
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
                        element.children.push(Element::new(
                            step.name.clone(),
                            namespace,
                            step.index,
                        ));
                        element.children.len() - 1
                    }
                };
                element = &mut element.children[position];
                if let Some(&scope) = scope_by_path.get(&node.path.elements[..=depth]) {
                    let direction = scopes[scope].direction;
                    element.repeat = Some(Repeat {
                        scope,
                        exports: direction.exports(),
                        imports: direction.imports(),
                    });
                }
            }
            if matches!(node.source, Source::Repeat { .. }) {
                continue;
            }
            let scope = enclosing_scope(&scope_by_path, &node.path.elements);
            if !element.text.is_empty() && element.parent_value != node.path.parent {
                return Err(invalid_mapping("a field cannot belong to both the repeat and its parent"));
            }
            let owner = if node.path.parent {
                let steps = &node.path.elements;
                if steps.len() < 2 || !scope_by_path.contains_key(&steps[..steps.len() - 1])
                    || node.path.attribute.is_some() || element.repeat.is_some()
                    || !matches!(node.source, Source::Column { default: None, .. })
                {
                    return Err(invalid_mapping("parent:: needs a direct column below a repeat"));
                }
                element.parent_value = true;
                scopes[scope].parent.ok_or_else(|| invalid_mapping("missing parent scope"))?
            } else {
                scope
            };
            let direction = node
                .direction
                .within(scopes[scope].direction)
                .ok_or_else(|| {
                    invalid_mapping(format!(
                        "'{}': its direction conflicts with the repeat around it",
                        node.path
                    ))
                })?;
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
                            let namespace = namespaces.attribute(name).map_err(invalid_mapping)?;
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
            let scope_table = &scopes[owner];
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
                    let target = scopes[scope].linked_table(via, &node.path)?;
                    if column.table_id != target.id {
                        return Err(invalid_mapping(format!(
                            "'{}': column '{}' is not in table '{}'",
                            node.path, column.name, target.name
                        )));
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
            if direction.exports() {
                scopes[owner].export_nodes.push(ordinal);
                if slot.export.is_some() {
                    return Err(invalid_mapping(format!(
                        "'{}' is exported twice",
                        node.path
                    )));
                }
                slot.export = Some(export);
            }
            if direction.imports()
                && let Some(import) = import
            {
                if slot.import.is_some() {
                    return Err(invalid_mapping(format!(
                        "'{}' is imported twice",
                        node.path
                    )));
                }
                imported.insert((owner, import.clone()));
                slot.import = Some(import);
            }
            if slot.is_empty() {
                return Err(invalid_mapping(format!(
                    "'{}' neither exports nor imports anything",
                    node.path
                )));
            }
        }
        settle(&mut root)?;
        for rule in &mapping.rules {
            rule.validate(&scopes, &imported)?;
        }
        Ok(Self {
            name: mapping.name.clone(),
            root,
            scopes,
            rules: mapping.rules.clone(),
            namespaces: mapping.namespaces.clone(),
        })
    }

    pub(crate) async fn authorize_link_targets(
        &self,
        db: &crate::db::DatabaseContext,
        role: &str,
    ) -> Result<(), Status> {
        if self.rules.is_empty() {
            return Ok(());
        }
        let mut connection = db.acquire().await.map_err(crate::error::internal)?;
        super::links::authorize(&mut connection, role, &self.rules).await
    }

    /// Every table an export reads: the scopes and the rows they link to.
    pub(crate) fn read_tables(&self) -> BTreeSet<&str> {
        self.scopes
            .iter()
            .flat_map(|scope| {
                std::iter::once(scope.table_name.as_str())
                    .chain(scope.linked.iter().map(|(_, target)| target.name.as_str()))
            })
            .collect()
    }

    /// Every table an import writes rows to.
    pub(crate) fn write_tables(&self) -> BTreeSet<&str> {
        self.scopes
            .iter()
            .map(|scope| scope.table_name.as_str())
            .collect()
    }
}

/// A repeat can follow fixed siblings only when exporting. For example,
/// the first billing reference may live on a header and the remaining
/// references on child rows. Reject overlapping positions and missing
/// predecessors. Stops repeats with nothing to import from importing.
fn settle(element: &mut Element) -> Result<bool, Status> {
    let mut imports = element.text.import.is_some()
        || element
            .attributes
            .iter()
            .any(|attribute| attribute.slot.import.is_some());
    for child in element.children.iter().filter(|child| child.repeat.is_some()) {
        let siblings = element.children.iter()
            .filter(|sibling| sibling.matches(child.namespace.as_deref(), &child.name.local))
            .map(|sibling| (sibling.index, sibling.repeat.is_some()));
        let expected = (1..=child.index).map(|index| (index, index == child.index));
        if child.index > 1 && child.repeat.is_some_and(|repeat| repeat.imports) {
            let mut keys = BTreeSet::new();
            let mut key = None;
            for fixed in element.children.iter().filter(|field| {
                field.repeat.is_none() && field.matches(child.namespace.as_deref(), &child.name.local)
            }) {
                let Some((field, value)) = fixed.discriminator() else {
                    return Err(invalid_mapping("a fixed alternative needs a constant child before an imported repeat"));
                };
                let name = (&field.namespace, &field.name.local);
                if key.replace(name).is_some_and(|previous| previous != name) || !keys.insert(value) {
                    return Err(invalid_mapping("fixed alternatives need distinct values of the same child"));
                }
            }
        }
        if !siblings.eq(expected) {
            return Err(invalid_mapping(format!(
                "'{}': a repeat must follow all fixed occurrences in order",
                child.name
            )));
        }
    }
    for child in &mut element.children {
        if child.parent_value && (!child.children.is_empty() || !child.attributes.is_empty()) {
            return Err(invalid_mapping("parent:: needs a plain text element"));
        }
        let child_imports = settle(child)?;
        match &mut child.repeat {
            Some(repeat) => {
                repeat.imports &= child_imports;
                imports |= repeat.imports;
            }
            None => imports |= child_imports && !child.parent_value,
        }
    }
    Ok(imports)
}

/// The innermost repeating element at or above `elements`.
fn enclosing_scope(scope_by_path: &HashMap<Vec<Step>, usize>, elements: &[Step]) -> usize {
    (0..=elements.len())
        .rev()
        .find_map(|length| scope_by_path.get(&elements[..length]).copied())
        .unwrap_or(0)
}
