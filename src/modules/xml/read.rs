//! Parses XML into a small namespace-resolved tree and extracts records from
//! it through a template, noting every value the template has no place for.

use std::collections::HashMap;

use quick_xml::NsReader;
use quick_xml::escape::{resolve_xml_entity, unescape};
use quick_xml::events::{BytesStart, Event};
use quick_xml::name::ResolveResult;
use tonic::Status;

use super::invalid_document;
use super::template::{Element, Slot, Template, Value};
use super::write::Record;

pub(crate) const MAX_DOCUMENT_BYTES: usize = 100 * 1024 * 1024;
const MAX_DEPTH: usize = 128;
const MAX_ELEMENTS: usize = 500_000;
/// Misfits listed one by one; the rest are only counted.
const MAX_LISTED: usize = 200;
const MAX_VALUE_CHARS: usize = 200;
/// `xsi:schemaLocation` and the like describe the document, not its data.
const XSI: &str = "http://www.w3.org/2001/XMLSchema-instance";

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

    /// Each child with its path below `path`, indexed when its name occurs
    /// more than once, and its position among the siblings of that name.
    fn children_at(&self, path: &str) -> impl Iterator<Item = (&XmlElement, String, usize)> {
        let mut counts = HashMap::new();
        for child in &self.children {
            *counts.entry(child.name.key()).or_insert(0) += 1;
        }
        let mut seen = HashMap::new();
        self.children.iter().map(move |child| {
            let index = seen.entry(child.name.key()).or_insert(0);
            *index += 1;
            let step = match counts[&child.name.key()] {
                1 => child.name.written(),
                _ => format!("{}[{index}]", child.name.written()),
            };
            (child, join(path, &step), *index)
        })
    }
}

impl XmlName {
    /// What tells siblings apart: the namespace and the local name.
    fn key(&self) -> (Option<&str>, &str) {
        (self.namespace.as_deref(), &self.local)
    }

    fn written(&self) -> String {
        if self.prefix.is_empty() {
            self.local.clone()
        } else {
            format!("{}:{}", self.prefix, self.local)
        }
    }
}

/// Whether XML 1.0 can carry the character at all, written or referenced.
fn is_xml_char(character: char) -> bool {
    matches!(
        character,
        '\t' | '\n' | '\r' | '\u{20}'..='\u{FFFD}' | '\u{10000}'..='\u{10FFFF}'
    )
}

pub(super) fn forbidden(value: &str) -> Option<char> {
    value.chars().find(|character| !is_xml_char(*character))
}

/// Refuses a value with a character XML cannot carry, naming where it is.
pub(super) fn carried(value: &str, place: &str) -> Result<(), Status> {
    match forbidden(value) {
        None => Ok(()),
        Some(character) => Err(invalid_document(format!(
            "{place} holds the character U+{:04X}, which XML cannot carry",
            u32::from(character)
        ))),
    }
}

fn join(path: &str, step: &str) -> String {
    if path.is_empty() {
        step.to_string()
    } else {
        format!("{path}/{step}")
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
        let value = std::str::from_utf8(&attribute.value)
            .map_err(|error| invalid_document(error.to_string()))?;
        let value = unescape(value).map_err(|error| invalid_document(error.to_string()))?;
        carried(&value, "an attribute")?;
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
    carried(input, "the document")?;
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
                    return Err(invalid_document(
                        "the document is nested too deeply or too large",
                    ));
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
                    .xml11_content()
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
                        .xml11_content()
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
                    carried(character.encode_utf8(&mut [0; 4]), "a character reference")?;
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
                    let encoding = encoding.map_err(|error| invalid_document(error.to_string()))?;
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

/// A value of the document that the import does not keep.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Misfit {
    /// Where it is as the document writes it, relative to the root:
    /// `cac:PaymentMeans[2]/cbc:PaymentID`.
    pub path: String,
    /// The value, shortened when long.
    pub value: String,
    #[serde(flatten)]
    pub kind: MisfitKind,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum MisfitKind {
    /// No column takes it.
    Unmapped,
    /// The mapping has a fixed value here, or another place already filled
    /// the same column, and the document has another value.
    Differs { expected: String },
}

/// What a document leaves out of its record: the first misfits, and how
/// many there are in all.
#[derive(Debug, Default)]
pub(crate) struct Misfits {
    pub listed: Vec<Misfit>,
    pub total: usize,
}

impl Misfits {
    pub(crate) fn is_empty(&self) -> bool {
        self.total == 0
    }

    fn push(&mut self, path: &str, value: &str, kind: MisfitKind) {
        self.total += 1;
        if self.listed.len() < MAX_LISTED {
            let mut value = value.chars().take(MAX_VALUE_CHARS + 1).collect::<String>();
            if value.chars().count() > MAX_VALUE_CHARS {
                value = value.chars().take(MAX_VALUE_CHARS).collect::<String>() + "…";
            }
            self.listed.push(Misfit {
                path: path.to_string(),
                value,
                kind,
            });
        }
    }
}

/// The record a document holds, and the values it has no place for.
#[derive(Debug)]
pub(crate) struct Extracted {
    pub record: Record,
    pub misfits: Misfits,
}

/// The record a document holds, read through the template's import places.
/// Fails only when the document is not the template's kind of document.
pub(crate) fn extract(template: &Template, document: &XmlElement) -> Result<Extracted, Status> {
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
    let mut extracted = Extracted {
        record: Record::default(),
        misfits: Misfits::default(),
    };
    fill(
        &template.root,
        document,
        "",
        &mut extracted.record,
        None,
        &mut extracted.misfits,
    );
    Ok(extracted)
}

/// Keeps a value in its column, or notes that it has none. A fixed value the
/// document repeats as the mapping expects it needs no column, and a column
/// filled from several places keeps the first value when the others agree.
fn take(slot: &Slot, value: &str, path: &str, record: &mut Record, misfits: &mut Misfits) {
    let value = value.trim();
    if value.is_empty() {
        return;
    }
    if let Some(column) = &slot.import {
        match record.values.get(column) {
            Some(kept) if kept != value => misfits.push(
                path,
                value,
                MisfitKind::Differs {
                    expected: kept.clone(),
                },
            ),
            Some(_) => {}
            None => {
                record.values.insert(column.clone(), value.to_string());
            }
        }
        return;
    }
    match &slot.export {
        Some(Value::Constant(expected)) if expected.trim() == value => {}
        Some(Value::Constant(expected)) => misfits.push(
            path,
            value,
            MisfitKind::Differs {
                expected: expected.clone(),
            },
        ),
        _ => misfits.push(path, value, MisfitKind::Unmapped),
    }
}

/// Reads `element` through `template`, element by element of the document,
/// so whatever the template has no place for is noted.
fn fill(
    template: &Element,
    element: &XmlElement,
    path: &str,
    record: &mut Record,
    mut parent: Option<&mut Record>,
    misfits: &mut Misfits,
) {
    let text_path = if path.is_empty() { "." } else { path };
    take(&template.text, &element.text, text_path, record, misfits);
    for (name, value) in &element.attributes {
        if name.namespace.as_deref() == Some(XSI) {
            continue;
        }
        let at = join(path, &format!("@{}", name.written()));
        match template.attributes.iter().find(|attribute| {
            name.namespace == attribute.namespace && name.local == attribute.name.local
        }) {
            Some(attribute) if name.namespace.is_none() && name.local == "currencyID"
                && attribute.slot.import.is_none()
                && matches!(attribute.slot.export, Some(Value::Column { .. } | Value::Linked { .. }))
                && template.text.import.is_some() => {
                record.currencies.push((template.text.import.clone().unwrap(), value.trim().to_owned()));
            }
            Some(attribute) => take(&attribute.slot, value, &at, record, misfits),
            None => take(&Slot::default(), value, &at, record, misfits),
        }
    }
    for (child, child_path, index) in element.children_at(path) {
        let mut places = template.children.iter().filter(|place| {
            place.matches(child.name.namespace.as_deref(), &child.name.local)
        });
        let place = if let Some(repeat) = places.clone().find(|place| {
            place.index > 1 && place.repeat.is_some_and(|repeat| repeat.imports)
        }) {
            places.find(|place| place.repeat.is_none() && place.discriminator().is_some_and(|(key, value)| {
                child.children.iter().any(|field| {
                    key.matches(field.name.namespace.as_deref(), &field.name.local) && field.text.trim() == value
                })
            })).or(Some(repeat))
        } else {
            places.find(|place| place.index == index || (place.repeat.is_some() && index > place.index))
        };
        match place {
            Some(place) => match place.repeat {
                Some(repeat) => {
                    let mut row = Record::default();
                    fill(place, child, &child_path, &mut row, Some(record), misfits);
                    if repeat.imports {
                        record.children.entry(repeat.scope).or_default().push(row);
                    }
                }
                None if place.parent_value => {
                    let owner = parent.as_deref_mut().expect("parent column inside a repeat");
                    fill(place, child, &child_path, owner, None, misfits);
                }
                None => fill(place, child, &child_path, record, None, misfits),
            },
            None => unmapped(child, &child_path, misfits),
        }
    }
}

/// Notes every value of an element the template has no place for.
fn unmapped(element: &XmlElement, path: &str, misfits: &mut Misfits) {
    let nowhere = Slot::default();
    let mut ignored = Record::default();
    take(&nowhere, &element.text, path, &mut ignored, misfits);
    for (name, value) in &element.attributes {
        if name.namespace.as_deref() != Some(XSI) {
            let at = join(path, &format!("@{}", name.written()));
            take(&nowhere, value, &at, &mut ignored, misfits);
        }
    }
    for (child, child_path, _) in element.children_at(path) {
        unmapped(child, &child_path, misfits);
    }
}
