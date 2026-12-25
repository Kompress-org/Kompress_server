//! Reads values out of a parsed document by path, for checks on documents
//! (required places, allowed values). Unlike a mapping path, a step without
//! `[n]` here matches every sibling of its name.

use super::path::{Namespaces, Written};
use super::read::XmlElement;

#[derive(Clone, Debug)]
struct Step {
    namespace: Option<String>,
    local: String,
    index: Option<usize>,
}

/// What the last step of a query reads.
#[derive(Clone, Debug)]
enum Target {
    Element(Step),
    Attribute {
        namespace: Option<String>,
        local: String,
    },
}

#[derive(Clone, Debug)]
pub(crate) struct Query {
    parents: Vec<Step>,
    target: Target,
    condition: Option<(usize, Box<Query>, String)>,
}

/// One place the query's parent steps reach, with the values found there.
pub(crate) struct Found {
    pub values: Vec<String>,
    /// Some match has a value or, for an element, child elements.
    pub present: bool,
}

impl Query {
    pub(crate) fn parse(value: &str, namespaces: &Namespaces) -> Result<Self, String> {
        // A single relative equality predicate filters the selected parent,
        // e.g. Party[Address/Country='SK']/Endpoint/@scheme.
        let mut condition = None;
        let plain;
        let value = if let Some((before, rest)) = value.split_once("='") {
            let (prefix, path) = before.rsplit_once('[').ok_or("missing predicate start")?;
            let (expected, suffix) = rest.split_once("']").ok_or("missing predicate end")?;
            if !suffix.starts_with('/') || path.contains('[') || suffix.contains("='") {
                return Err("expected one equality predicate on a parent element".into());
            }
            let depth = prefix.split('/').count();
            condition = Some((depth, Box::new(Self::parse(path, namespaces)?), expected.to_owned()));
            plain = format!("{prefix}{suffix}");
            &plain
        } else {
            value
        };
        let written = Written::parse(value)?;
        let mut parents = written
            .elements
            .iter()
            .map(|(name, index)| {
                Ok(Step {
                    namespace: namespaces.element(name)?,
                    local: name.local.clone(),
                    index: *index,
                })
            })
            .collect::<Result<Vec<_>, String>>()?;
        let target = match &written.attribute {
            Some(name) => Target::Attribute {
                namespace: namespaces.attribute(name)?,
                local: name.local.clone(),
            },
            None => Target::Element(parents.pop().ok_or("path is empty")?),
        };
        Ok(Self { parents, target, condition })
    }

    /// For every element the path's parent reaches, the trimmed values at the
    /// last step. A path of one element step has the root as its only parent.
    pub(crate) fn find(&self, root: &XmlElement) -> Vec<Found> {
        let mut reached = vec![root];
        for (index, step) in self.parents.iter().enumerate() {
            reached = reached
                .into_iter()
                .flat_map(|element| matching(element, step))
                .collect();
            if let Some((depth, query, expected)) = &self.condition && *depth == index + 1 {
                reached.retain(|element| query.values(element).contains(expected));
            }
        }
        reached
            .into_iter()
            .map(|parent| match &self.target {
                Target::Element(step) => {
                    let elements = matching(parent, step).collect::<Vec<_>>();
                    let values = elements
                        .iter()
                        .map(|element| element.text.trim().to_string())
                        .collect::<Vec<_>>();
                    Found {
                        present: elements
                            .iter()
                            .any(|element| element.has_element_children())
                            || values.iter().any(|value| !value.is_empty()),
                        values,
                    }
                }
                Target::Attribute { namespace, local } => {
                    let values = parent
                        .attributes
                        .iter()
                        .filter(|(name, _)| name.namespace == *namespace && name.local == *local)
                        .map(|(_, value)| value.trim().to_string())
                        .collect::<Vec<_>>();
                    Found {
                        present: values.iter().any(|value| !value.is_empty()),
                        values,
                    }
                }
            })
            .collect()
    }

    /// Every value the path reaches, in document order.
    pub(crate) fn values(&self, root: &XmlElement) -> Vec<String> {
        self.find(root)
            .into_iter()
            .flat_map(|found| found.values)
            .collect()
    }
}

fn matching<'a>(element: &'a XmlElement, step: &Step) -> impl Iterator<Item = &'a XmlElement> {
    element
        .children
        .iter()
        .filter(|child| child.name.namespace == step.namespace && child.name.local == step.local)
        .enumerate()
        .filter(|(position, _)| step.index.is_none_or(|index| index == position + 1))
        .map(|(_, child)| child)
}
