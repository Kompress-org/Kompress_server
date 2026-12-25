//! Places in an XML document, written the way a person reads them:
//! `cac:InvoiceLine/cbc:InvoicedQuantity/@unitCode`.

use std::collections::HashMap;
use std::fmt;

/// A prefixed name as written in a mapping. The prefix is resolved against
/// the mapping's namespaces; an empty prefix means the default namespace for
/// elements and no namespace for attributes, as in XML itself.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Name {
    pub prefix: String,
    pub local: String,
}

impl Name {
    pub(crate) fn parse(value: &str) -> Result<Self, String> {
        let (prefix, local) = match value.split_once(':') {
            Some((prefix, local)) => (prefix, local),
            None => ("", value),
        };
        if !prefix.is_empty() && !is_ncname(prefix) {
            return Err(format!("'{value}' has an invalid prefix"));
        }
        if !is_ncname(local) {
            return Err(format!("'{value}' is not a valid XML name"));
        }
        Ok(Self {
            prefix: prefix.into(),
            local: local.into(),
        })
    }

    pub(crate) fn new(prefix: &str, local: &str) -> Self {
        Self {
            prefix: prefix.into(),
            local: local.into(),
        }
    }
}

impl fmt::Display for Name {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.prefix.is_empty() {
            formatter.write_str(&self.local)
        } else {
            write!(formatter, "{}:{}", self.prefix, self.local)
        }
    }
}

fn is_ncname(value: &str) -> bool {
    let mut chars = value.chars();
    chars
        .next()
        .is_some_and(|first| first.is_alphabetic() || first == '_')
        && chars.all(|next| next.is_alphanumeric() || matches!(next, '_' | '-' | '.'))
}

/// One element step; `index` picks the n-th sibling of that name, from 1.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Step {
    pub name: Name,
    pub index: usize,
}

impl fmt::Display for Step {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.index == 1 {
            write!(formatter, "{}", self.name)
        } else {
            write!(formatter, "{}[{}]", self.name, self.index)
        }
    }
}

/// Element steps below the root, optionally ending at an attribute.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Path {
    /// A parent column carried once inside a repeating group.
    pub parent: bool,
    pub elements: Vec<Step>,
    pub attribute: Option<Name>,
}

impl Path {
    pub(crate) fn parse(value: &str) -> Result<Self, String> {
        let parent = value.trim().strip_prefix("parent::");
        let written = Written::parse(parent.unwrap_or(value))?;
        Ok(Self {
            parent: parent.is_some(),
            elements: written
                .elements
                .into_iter()
                .map(|(name, index)| Step {
                    name,
                    index: index.unwrap_or(1),
                })
                .collect(),
            attribute: written.attribute,
        })
    }
}

/// A path as written: an element step has an index only when it says `[n]`.
pub(crate) struct Written {
    pub elements: Vec<(Name, Option<usize>)>,
    pub attribute: Option<Name>,
}

impl Written {
    pub(crate) fn parse(value: &str) -> Result<Self, String> {
        let value = value.trim();
        if value.is_empty() {
            return Err("path is empty".into());
        }
        let mut elements = Vec::new();
        let mut attribute = None;
        let segments = value.split('/').collect::<Vec<_>>();
        for (position, segment) in segments.iter().enumerate() {
            if let Some(name) = segment.strip_prefix('@') {
                if position + 1 != segments.len() {
                    return Err(format!("'{value}': an attribute must be the last step"));
                }
                attribute = Some(Name::parse(name).map_err(|error| format!("'{value}': {error}"))?);
                continue;
            }
            let (name, index) = match segment.strip_suffix(']').and_then(|s| s.split_once('[')) {
                Some((name, index)) => {
                    let index = index
                        .parse::<usize>()
                        .ok()
                        .filter(|index| *index > 0)
                        .ok_or_else(|| format!("'{value}': index must be a positive number"))?;
                    (name, Some(index))
                }
                None => (*segment, None),
            };
            elements.push((
                Name::parse(name).map_err(|error| format!("'{value}': {error}"))?,
                index,
            ));
        }
        Ok(Self {
            elements,
            attribute,
        })
    }
}

impl fmt::Display for Path {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.parent {
            formatter.write_str("parent::")?;
        }
        let mut first = true;
        for step in &self.elements {
            if !first {
                formatter.write_str("/")?;
            }
            write!(formatter, "{step}")?;
            first = false;
        }
        if let Some(attribute) = &self.attribute {
            if !first {
                formatter.write_str("/")?;
            }
            write!(formatter, "@{attribute}")?;
        }
        Ok(())
    }
}

/// The namespace XML binds `xml:` to in every document, declared or not.
const XML_NAMESPACE: &str = "http://www.w3.org/XML/1998/namespace";
const XMLNS_NAMESPACE: &str = "http://www.w3.org/2000/xmlns/";

/// Prefix to namespace URI, as declared by a mapping.
#[derive(Clone, Debug, Default)]
pub(crate) struct Namespaces(HashMap<String, String>);

impl Namespaces {
    pub(crate) fn new(declared: &[(String, String)]) -> Result<Self, String> {
        let mut namespaces = HashMap::new();
        for (prefix, uri) in declared {
            if !prefix.is_empty() && !is_ncname(prefix) {
                return Err(format!(
                    "namespace prefix '{prefix}' is not a valid XML name"
                ));
            }
            if uri.trim().is_empty() {
                return Err(format!("namespace '{prefix}' has no URI"));
            }
            // XML fixes these: `xml:` has its one namespace and `xmlns:`
            // declares namespaces.
            if prefix == "xmlns" || uri == XMLNS_NAMESPACE {
                return Err(format!("namespace prefix '{prefix}' is reserved by XML"));
            }
            if (prefix == "xml") != (uri == XML_NAMESPACE) {
                return Err(format!(
                    "the prefix 'xml' is bound to {XML_NAMESPACE} and to nothing else"
                ));
            }
            if namespaces.insert(prefix.clone(), uri.clone()).is_some() {
                return Err(format!("namespace prefix '{prefix}' is declared twice"));
            }
        }
        Ok(Self(namespaces))
    }

    pub(crate) fn element(&self, name: &Name) -> Result<Option<String>, String> {
        self.resolve(name, true)
    }

    pub(crate) fn attribute(&self, name: &Name) -> Result<Option<String>, String> {
        self.resolve(name, false)
    }

    fn resolve(&self, name: &Name, element: bool) -> Result<Option<String>, String> {
        if name.prefix.is_empty() {
            return Ok(if element {
                self.0.get("").cloned()
            } else {
                None
            });
        }
        if name.prefix == "xml" {
            return Ok(Some(XML_NAMESPACE.to_string()));
        }
        self.0
            .get(&name.prefix)
            .cloned()
            .map(Some)
            .ok_or_else(|| format!("namespace prefix '{}' is not declared", name.prefix))
    }
}
