//! Reads values out of a parsed document by path, for checks on documents
//! (required places, allowed values). Unlike a mapping path, a step without
//! `[n]` here matches every sibling of its name.

use super::path::{Name, Namespaces, Path};
use super::read::XmlElement;

#[derive(Clone, Debug)]
struct Step {
    namespace: Option<String>,
    local: String,
    index: Option<usize>,
}

#[derive(Clone, Debug)]
pub(crate) struct Query {
    steps: Vec<Step>,
    attribute: Option<(Option<String>, String)>,
}

/// One place the query's parent steps reach, with the values found there.
pub(crate) struct Found {
    pub values: Vec<String>,
    /// Some match has a value or, for an element, child elements.
    pub present: bool,
}

impl Query {
    pub(crate) fn parse(value: &str, namespaces: &Namespaces) -> Result<Self, String> {
        let path = Path::parse(value)?;
        let explicit = value
            .trim()
            .split('/')
            .filter(|segment| !segment.starts_with('@'))
            .map(|segment| segment.ends_with(']'))
            .collect::<Vec<_>>();
        let steps = path
            .elements
            .iter()
            .zip(explicit)
            .map(|(step, explicit)| {
                Ok(Step {
                    namespace: namespaces.element(&step.name)?,
                    local: step.name.local.clone(),
                    index: explicit.then_some(step.index),
                })
            })
            .collect::<Result<Vec<_>, String>>()?;
        let attribute = path
            .attribute
            .as_ref()
            .map(|name: &Name| Ok::<_, String>((namespaces.attribute(name)?, name.local.clone())))
            .transpose()?;
        Ok(Self { steps, attribute })
    }

    /// For every element the path's parent reaches, the trimmed values at the
    /// last step. A path of one element step has the root as its only parent.
    pub(crate) fn find(&self, root: &XmlElement) -> Vec<Found> {
        let (parents, last) = match &self.attribute {
            Some(_) => (&self.steps[..], None),
            None => {
                let (last, parents) = self
                    .steps
                    .split_last()
                    .expect("a parsed path has an element or an attribute");
                (parents, Some(last))
            }
        };
        let mut reached = vec![root];
        for step in parents {
            reached = reached
                .into_iter()
                .flat_map(|element| matching(element, step))
                .collect();
        }
        reached
            .into_iter()
            .map(|parent| match (last, &self.attribute) {
                (Some(step), _) => {
                    let elements = matching(parent, step).collect::<Vec<_>>();
                    let values = elements
                        .iter()
                        .map(|element| element.text.trim().to_string())
                        .collect::<Vec<_>>();
                    Found {
                        present: elements.iter().any(|element| element.has_element_children())
                            || values.iter().any(|value| !value.is_empty()),
                        values,
                    }
                }
                (None, Some((namespace, local))) => {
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
                (None, None) => Found {
                    values: Vec::new(),
                    present: false,
                },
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

fn matching<'a>(element: &'a XmlElement, step: &'a Step) -> impl Iterator<Item = &'a XmlElement> {
    element
        .children
        .iter()
        .filter(|child| child.name.namespace == step.namespace && child.name.local == step.local)
        .enumerate()
        .filter(|(position, _)| step.index.is_none_or(|index| index == position + 1))
        .map(|(_, child)| child)
}
