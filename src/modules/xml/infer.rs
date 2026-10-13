//! Tables shaped like a sample document.
//!
//! Every leaf element and every attribute becomes a text column. An element
//! that occurs more than once among its siblings, or whose path the caller
//! names, repeats: it gets its own table linked to the enclosing one. Column
//! names are the shortest tail of the path that is unique in the table, so
//! `cac:PartyName/cbc:Name` becomes `Name` until a second `Name` needs more.

use std::collections::{HashMap, HashSet};

use common::alias::canonical_alias;
use tonic::Status;

use super::invalid_document;
use super::path::{Name, Path, Step};
use super::read::{XmlElement, XmlName};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct InferredTable {
    pub name: String,
    pub parent: Option<usize>,
    /// Name of the column linking to the parent table.
    pub link_column: Option<String>,
    pub columns: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct InferredNode {
    pub path: Path,
    pub table: usize,
    /// The column for a field, or the link column for a repeat.
    pub column: String,
    pub repeat: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct Inferred {
    pub root: Name,
    pub namespaces: Vec<(String, String)>,
    pub tables: Vec<InferredTable>,
    pub nodes: Vec<InferredNode>,
}

/// Names the server gives every table; a column may not take them.
const RESERVED: &[&str] = &[
    "id",
    "deleted",
    "row_revision",
    "created_at",
    "version",
    "account",
    "account_id",
    "closed_by_user_id",
];

struct Scope {
    path: Vec<Step>,
    table: usize,
}

/// A field before it has a column name.
struct Field {
    path: Path,
    scope: usize,
    repeat: bool,
}

struct Inference {
    prefixes: HashMap<Option<String>, String>,
    namespaces: Vec<(String, String)>,
    scopes: Vec<Scope>,
    fields: Vec<Field>,
    cursor: usize,
    forced: HashSet<Path>,
}

impl Inference {
    fn name(&mut self, name: &XmlName, attribute: bool) -> Result<Name, Status> {
        if attribute && name.namespace.is_none() {
            return Ok(Name::new("", &name.local));
        }
        if let Some(prefix) = self.prefixes.get(&name.namespace) {
            return Ok(Name::new(prefix, &name.local));
        }
        let Some(uri) = name.namespace.clone() else {
            // An element outside any namespace is written without a prefix,
            // which only means "no namespace" while no default is declared.
            if self.namespaces.iter().any(|(prefix, _)| prefix.is_empty()) {
                return Err(invalid_document(format!(
                    "'{}' has no namespace inside a document with a default namespace",
                    name.local
                )));
            }
            self.prefixes.insert(None, String::new());
            return Ok(Name::new("", &name.local));
        };
        let taken = |prefix: &str, namespaces: &[(String, String)]| {
            namespaces.iter().any(|(taken, _)| taken == prefix)
                || (prefix.is_empty() && self.prefixes.contains_key(&None))
        };
        let mut prefix = if attribute && name.prefix.is_empty() {
            "ns".to_string()
        } else {
            name.prefix.clone()
        };
        if taken(&prefix, &self.namespaces) {
            let base = if prefix.is_empty() { "ns" } else { prefix.as_str() }.to_string();
            prefix = (1..)
                .map(|counter| format!("{base}{counter}"))
                .find(|candidate| !taken(candidate, &self.namespaces))
                .expect("an unbounded counter finds a free prefix");
        }
        self.prefixes.insert(Some(uri.clone()), prefix.clone());
        self.namespaces.push((prefix.clone(), uri));
        Ok(Name::new(&prefix, &name.local))
    }

    /// Records a field at the cursor, or moves the cursor past the one
    /// already there, so fields that only later occurrences carry still land
    /// between their neighbours.
    fn field(&mut self, path: Path, scope: usize, repeat: bool) {
        // A repeating leaf has two fields on one path: the repeat and its text.
        match self
            .fields
            .iter()
            .position(|field| field.path == path && field.repeat == repeat)
        {
            Some(position) => self.cursor = position + 1,
            None => {
                self.fields.insert(
                    self.cursor,
                    Field {
                        path,
                        scope,
                        repeat,
                    },
                );
                self.cursor += 1;
            }
        }
    }

    fn walk(&mut self, element: &XmlElement, steps: &[Step], scope: usize) -> Result<(), Status> {
        for (name, _) in &element.attributes {
            let attribute = self.name(name, true)?;
            self.field(
                Path {
                    elements: steps.to_vec(),
                    attribute: Some(attribute),
                },
                scope,
                false,
            );
        }
        if !element.has_element_children() && !steps.is_empty() {
            self.field(
                Path {
                    elements: steps.to_vec(),
                    attribute: None,
                },
                scope,
                false,
            );
        }
        let mut groups: Vec<(Name, Vec<&XmlElement>)> = Vec::new();
        for child in &element.children {
            let name = self.name(&child.name, false)?;
            match groups.iter_mut().find(|(existing, _)| *existing == name) {
                Some((_, occurrences)) => occurrences.push(child),
                None => groups.push((name, vec![child])),
            }
        }
        for (name, occurrences) in groups {
            let mut child_steps = steps.to_vec();
            child_steps.push(Step { name, index: 1 });
            let path = Path {
                elements: child_steps.clone(),
                attribute: None,
            };
            let existing = self.scopes.iter().position(|s| s.path == child_steps);
            // Consumed even when the sample repeats anyway.
            let forced = self.forced.remove(&path);
            if occurrences.len() > 1 || forced {
                let child_scope = match existing {
                    Some(existing) => existing,
                    None => {
                        self.scopes.push(Scope {
                            path: child_steps.clone(),
                            table: self.scopes.len(),
                        });
                        self.scopes.len() - 1
                    }
                };
                self.field(path, child_scope, true);
                let cursor = self.cursor;
                for occurrence in occurrences {
                    self.cursor = cursor;
                    self.walk(occurrence, &child_steps, child_scope)?;
                }
            } else if let Some(child_scope) = existing {
                // Repeated in another occurrence of the parent.
                self.field(path, child_scope, true);
                self.walk(occurrences[0], &child_steps, child_scope)?;
            } else {
                self.walk(occurrences[0], &child_steps, scope)?;
            }
        }
        Ok(())
    }
}

fn snake(value: &str) -> String {
    let mut snake = String::new();
    let mut previous_lower = false;
    for character in value.chars() {
        if character.is_ascii_uppercase() {
            if previous_lower {
                snake.push('_');
            }
            snake.push(character.to_ascii_lowercase());
            previous_lower = false;
        } else if character.is_ascii_alphanumeric() {
            snake.push(character);
            previous_lower = true;
        } else {
            if !snake.ends_with('_') {
                snake.push('_');
            }
            previous_lower = false;
        }
    }
    snake.trim_matches('_').to_string()
}

fn table_name(parent: &str, local: &str, taken: &[InferredTable]) -> String {
    let limit = crate::catalog::shared::object_naming::MAX_TABLE_NAME_LENGTH;
    let base = format!("{parent}_{}", snake(local));
    let fit = |name: String, suffix: &str| {
        let mut name = name;
        name.truncate(limit - suffix.len());
        format!("{}{suffix}", name.trim_end_matches('_'))
    };
    let mut candidate = fit(base.clone(), "");
    let mut counter = 2;
    while taken.iter().any(|table| table.name == candidate) {
        candidate = fit(base.clone(), &format!("_{counter}"));
        counter += 1;
    }
    candidate
}

/// Shortest tail of each relative path that no other path in the table
/// shares, joined with `_`.
fn column_names(relative: &[Vec<String>], scope_local: &str, link: Option<&str>) -> Vec<String> {
    let mut taken: HashSet<String> = RESERVED.iter().map(|name| canonical_alias(name)).collect();
    if let Some(link) = link {
        taken.insert(canonical_alias(link));
    }
    let mut names = Vec::with_capacity(relative.len());
    for (position, parts) in relative.iter().enumerate() {
        // A repeating leaf's own text is named after the element.
        let parts = if parts.is_empty() {
            vec![scope_local.to_string()]
        } else {
            parts.clone()
        };
        let shared = |length: usize| {
            relative.iter().enumerate().any(|(other, other_parts)| {
                other != position
                    && other_parts.len() >= length
                    && other_parts[other_parts.len() - length..] == parts[parts.len() - length..]
            })
        };
        let length = (1..=parts.len())
            .find(|length| !shared(*length))
            .unwrap_or(parts.len());
        let mut name = parts[parts.len() - length..].join("_");
        if taken.contains(&canonical_alias(&name)) {
            name = format!("{scope_local}_{name}");
        }
        let base = name.clone();
        let mut counter = 2;
        while taken.contains(&canonical_alias(&name)) {
            name = format!("{base}_{counter}");
            counter += 1;
        }
        taken.insert(canonical_alias(&name));
        names.push(name);
    }
    names
}

pub(crate) fn infer(
    document: &XmlElement,
    table: &str,
    repeat_paths: &[Path],
) -> Result<Inferred, Status> {
    let mut inference = Inference {
        prefixes: HashMap::new(),
        namespaces: Vec::new(),
        scopes: vec![Scope {
            path: Vec::new(),
            table: 0,
        }],
        fields: Vec::new(),
        cursor: 0,
        forced: repeat_paths.iter().cloned().collect(),
    };
    let root = inference.name(&document.name, false)?;
    inference.walk(document, &[], 0)?;
    if let Some(path) = inference.forced.iter().next() {
        return Err(invalid_document(format!(
            "repeat path '{path}' is not in the document"
        )));
    }

    let mut tables: Vec<InferredTable> = Vec::with_capacity(inference.scopes.len());
    for scope in &inference.scopes {
        let parent = inference
            .fields
            .iter()
            .find(|field| field.repeat && field.scope == scope.table)
            .map(|field| {
                // The enclosing scope of a repeat is the innermost scope at
                // or above its parent element.
                let parent_steps = &field.path.elements[..field.path.elements.len() - 1];
                inference
                    .scopes
                    .iter()
                    .filter(|candidate| parent_steps.starts_with(&candidate.path))
                    .max_by_key(|candidate| candidate.path.len())
                    .map(|candidate| candidate.table)
                    .unwrap_or(0)
            });
        let name = match (parent, scope.path.last()) {
            (Some(parent), Some(step)) => table_name(&tables[parent].name, &step.name.local, &tables),
            _ => table.to_string(),
        };
        tables.push(InferredTable {
            name,
            parent,
            link_column: None,
            columns: Vec::new(),
        });
    }
    for position in 0..tables.len() {
        if let Some(parent) = tables[position].parent {
            tables[position].link_column = Some(tables[parent].name.clone());
        }
    }

    let mut nodes = Vec::with_capacity(inference.fields.len());
    let mut names_by_field = HashMap::new();
    for (table_index, scope) in inference.scopes.iter().enumerate() {
        let fields = inference
            .fields
            .iter()
            .enumerate()
            .filter(|(_, field)| !field.repeat && field.scope == table_index)
            .collect::<Vec<_>>();
        let relative = fields
            .iter()
            .map(|(_, field)| {
                field.path.elements[scope.path.len()..]
                    .iter()
                    .map(|step| step.name.local.clone())
                    .chain(field.path.attribute.iter().map(|name| name.local.clone()))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let scope_local = scope
            .path
            .last()
            .map(|step| step.name.local.clone())
            .unwrap_or_else(|| root.local.clone());
        let names = column_names(&relative, &scope_local, tables[table_index].link_column.as_deref());
        for ((position, _), name) in fields.iter().zip(names) {
            names_by_field.insert(*position, name);
        }
    }
    for (position, field) in inference.fields.iter().enumerate() {
        let column = if field.repeat {
            tables[field.scope].link_column.clone().unwrap_or_default()
        } else {
            let name = names_by_field[&position].clone();
            tables[field.scope].columns.push(name.clone());
            name
        };
        nodes.push(InferredNode {
            path: field.path.clone(),
            table: field.scope,
            column,
            repeat: field.repeat,
        });
    }
    Ok(Inferred {
        root,
        namespaces: inference.namespaces,
        tables,
        nodes,
    })
}
