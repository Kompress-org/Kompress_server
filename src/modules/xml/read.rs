//! Parses XML into a small namespace-resolved tree and extracts records from
//! it through a template.

use quick_xml::NsReader;
use quick_xml::escape::resolve_xml_entity;
use quick_xml::events::{BytesStart, Event};
use quick_xml::name::ResolveResult;
use tonic::Status;

use super::invalid_document;
use super::template::{Element, Slot, Template};
use super::write::Record;

pub(crate) const MAX_DOCUMENT_BYTES: usize = 32 * 1024 * 1024;
const MAX_DEPTH: usize = 128;
const MAX_ELEMENTS: usize = 500_000;

#[derive(Clone, Debug, Default)]
pub(crate) struct XmlName {
    pub namespace: Option<String>,
    pub prefix: String,
    pub local: String,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct XmlElement {
    pub name: XmlName,
    pub attributes: Vec<(XmlName, String)>,
    pub text: String,
    pub children: Vec<XmlElement>,
}

impl XmlElement {
    pub(crate) fn has_element_children(&self) -> bool {
        !self.children.is_empty()
    }

    fn children_matching(&self, template: &Element) -> impl Iterator<Item = &XmlElement> {
        self.children.iter().filter(move |child| {
            template.matches(child.name.namespace.as_deref(), &child.name.local)
        })
    }
}

fn utf8(bytes: &[u8]) -> Result<String, Status> {
    std::str::from_utf8(bytes)
        .map(str::to_owned)
        .map_err(|_| invalid_document("a name is not UTF-8"))
}

fn namespace(resolved: ResolveResult<'_>) -> Result<Option<String>, Status> {
    match resolved {
        ResolveResult::Unbound => Ok(None),
        ResolveResult::Bound(namespace) => utf8(namespace.as_ref()).map(Some),
        ResolveResult::Unknown(prefix) => Err(invalid_document(format!(
            "namespace prefix '{}' is not declared",
            String::from_utf8_lossy(&prefix)
        ))),
    }
}

fn start(
    reader: &NsReader<&[u8]>,
    element_namespace: Option<String>,
    tag: &BytesStart<'_>,
) -> Result<XmlElement, Status> {
    let prefix = tag
        .name()
        .prefix()
        .map(|prefix| utf8(prefix.as_ref()))
        .transpose()?
        .unwrap_or_default();
    let mut element = XmlElement {
        name: XmlName {
            namespace: element_namespace,
            prefix,
            local: utf8(tag.local_name().as_ref())?,
        },
        ..Default::default()
    };
    for attribute in tag.attributes() {
        let attribute = attribute.map_err(|error| invalid_document(error.to_string()))?;
        let key = attribute.key;
        if key.as_namespace_binding().is_some() {
            continue;
        }
        let (resolved, local) = reader.resolver().resolve_attribute(key);
        let value = attribute
            .unescape_value()
            .map_err(|error| invalid_document(error.to_string()))?;
        element.attributes.push((
            XmlName {
                namespace: namespace(resolved)?,
                prefix: key
                    .prefix()
                    .map(|prefix| utf8(prefix.as_ref()))
                    .transpose()?
                    .unwrap_or_default(),
                local: utf8(local.as_ref())?,
            },
            value.into_owned(),
        ));
    }
    Ok(element)
}

pub(crate) fn parse(input: &str) -> Result<XmlElement, Status> {
    if input.trim().is_empty() || input.len() > MAX_DOCUMENT_BYTES {
        return Err(invalid_document("the document is empty or too large"));
    }
    let mut reader = NsReader::from_str(input);
    let mut stack: Vec<XmlElement> = Vec::new();
    let mut root = None;
    let mut count = 0;
    loop {
        let (resolved, event) = reader
            .read_resolved_event()
            .map_err(|error| invalid_document(error.to_string()))?;
        let element_namespace = match event {
            Event::Start(_) | Event::Empty(_) => namespace(resolved)?,
            _ => None,
        };
        match event {
            Event::Start(ref tag) | Event::Empty(ref tag) => {
                count += 1;
                if stack.len() >= MAX_DEPTH || count > MAX_ELEMENTS {
                    return Err(invalid_document("the document is nested too deeply or too large"));
                }
                let element = start(&reader, element_namespace, tag)?;
                if matches!(event, Event::Empty(_)) {
                    append(&mut stack, &mut root, element)?;
                } else {
                    stack.push(element);
                }
            }
            Event::End(_) => {
                let element = stack
                    .pop()
                    .ok_or_else(|| invalid_document("an end tag has no start"))?;
                append(&mut stack, &mut root, element)?;
            }
            Event::Text(text) => {
                let value = text
                    .xml_content()
                    .map_err(|error| invalid_document(error.to_string()))?;
                match stack.last_mut() {
                    Some(element) => element.text.push_str(&value),
                    None if value.trim().is_empty() => {}
                    None => return Err(invalid_document("text outside the root element")),
                }
            }
            Event::CData(text) => {
                let element = stack
                    .last_mut()
                    .ok_or_else(|| invalid_document("CDATA outside the root element"))?;
                element.text.push_str(
                    &text
                        .xml_content()
                        .map_err(|error| invalid_document(error.to_string()))?,
                );
            }
            Event::GeneralRef(reference) => {
                let element = stack
                    .last_mut()
                    .ok_or_else(|| invalid_document("a reference outside the root element"))?;
                if let Some(character) = reference
                    .resolve_char_ref()
                    .map_err(|error| invalid_document(error.to_string()))?
                {
                    element.text.push(character);
                } else {
                    let name = reference
                        .decode()
                        .map_err(|error| invalid_document(error.to_string()))?;
                    element.text.push_str(
                        resolve_xml_entity(&name)
                            .ok_or_else(|| invalid_document(format!("unknown entity '{name}'")))?,
                    );
                }
            }
            // Entity declarations are how XML bombs are built.
            Event::DocType(_) => return Err(invalid_document("DOCTYPE is not accepted")),
            Event::Decl(declaration) => {
                if let Some(encoding) = declaration.encoding() {
                    let encoding =
                        encoding.map_err(|error| invalid_document(error.to_string()))?;
                    if !encoding.eq_ignore_ascii_case(b"UTF-8") {
                        return Err(invalid_document("only UTF-8 documents are accepted"));
                    }
                }
            }
            Event::Comment(_) | Event::PI(_) => {}
            Event::Eof => break,
        }
    }
    if !stack.is_empty() {
        return Err(invalid_document("the document ends inside an element"));
    }
    root.ok_or_else(|| invalid_document("the document has no root element"))
}

fn append(
    stack: &mut [XmlElement],
    root: &mut Option<XmlElement>,
    element: XmlElement,
) -> Result<(), Status> {
    match stack.last_mut() {
        Some(parent) => parent.children.push(element),
        None if root.is_none() => *root = Some(element),
        None => return Err(invalid_document("the document has two root elements")),
    }
    Ok(())
}

/// The record a document holds, read through the template's import places.
pub(crate) fn extract(template: &Template, document: &XmlElement) -> Result<Record, Status> {
    if !template
        .root
        .matches(document.name.namespace.as_deref(), &document.name.local)
    {
        return Err(invalid_document(format!(
            "expected root element '{}' in namespace '{}', found '{}' in '{}'",
            template.root.name,
            template.root.namespace.as_deref().unwrap_or(""),
            document.name.local,
            document.name.namespace.as_deref().unwrap_or("")
        )));
    }
    let mut record = Record::default();
    fill(&template.root, document, &mut record);
    Ok(record)
}

fn take(slot: &Slot, value: &str, record: &mut Record) {
    let value = value.trim();
    if let Some(column) = &slot.import
        && !value.is_empty()
    {
        record.values.insert(column.clone(), value.to_string());
    }
}

fn fill(template: &Element, element: &XmlElement, record: &mut Record) {
    take(&template.text, &element.text, record);
    for attribute in &template.attributes {
        if let Some((_, value)) = element.attributes.iter().find(|(name, _)| {
            name.namespace == attribute.namespace && name.local == attribute.name.local
        }) {
            take(&attribute.slot, value, record);
        }
    }
    for child in &template.children {
        match child.repeat {
            Some(repeat) if repeat.imports => {
                for occurrence in element.children_matching(child) {
                    let mut row = Record::default();
                    fill(child, occurrence, &mut row);
                    record.children.entry(repeat.scope).or_default().push(row);
                }
            }
            Some(_) => {}
            None => {
                if let Some(occurrence) = element.children_matching(child).nth(child.index - 1) {
                    fill(child, occurrence, record);
                }
            }
        }
    }
}
