//! Renders a record tree through a template.
//!
//! An element is written when it carries a non-empty value from the data, or
//! when nothing in it comes from the data and it has a constant to say. An
//! invoice without a buyer reference therefore loses the whole
//! `BuyerReference` element, while `CustomizationID` with its fixed value is
//! always present. A column's default stands in for an empty value: as
//! element text it counts as data, as an attribute it only completes an
//! element written for other reasons (`unitCode="C62"` on a quantity).

use std::collections::HashMap;

use quick_xml::Writer;
use quick_xml::events::{BytesDecl, BytesEnd, BytesStart, BytesText, Event};
use tonic::Status;

use super::read::{carried, forbidden};
use super::template::{Element, Slot, Template, Value};

/// One row with what export and import need of its surroundings.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Record {
    /// Physical column to canonical text.
    pub values: HashMap<String, String>,
    /// Each currencyID supplied beside an imported amount, by physical column.
    pub currencies: Vec<(String, String)>,
    /// Physical link column to the linked row's values.
    pub linked: HashMap<String, HashMap<String, String>>,
    /// Child rows by scope, in row order.
    pub children: HashMap<usize, Vec<Record>>,
}

struct Rendered {
    name: String,
    attributes: Vec<(String, String)>,
    text: Option<String>,
    children: Vec<Rendered>,
}

#[derive(Default)]
struct Weight {
    data: bool,
    data_backed: bool,
    constant: bool,
}

impl Weight {
    fn add(&mut self, other: &Weight) {
        self.data |= other.data;
        self.data_backed |= other.data_backed;
        self.constant |= other.constant;
    }

    fn emits(&self) -> bool {
        self.data || (!self.data_backed && self.constant)
    }
}

pub(crate) fn render(template: &Template, record: &Record) -> Result<String, Status> {
    let (mut root, _) = element(&template.root, record, None);
    let root = root.get_or_insert_with(|| Rendered {
        name: template.root.name.to_string(),
        attributes: Vec::new(),
        text: None,
        children: Vec::new(),
    });
    // `xml:` needs no declaration.
    let declarations = template
        .namespaces
        .iter()
        .filter(|(prefix, _)| prefix != "xml")
        .map(|(prefix, uri)| {
            let name = if prefix.is_empty() {
                "xmlns".to_string()
            } else {
                format!("xmlns:{prefix}")
            };
            (name, uri.clone())
        });
    root.attributes = declarations
        .chain(std::mem::take(&mut root.attributes))
        .collect();

    let mut writer = Writer::new_with_indent(Vec::new(), b' ', 2);
    writer
        .write_event(Event::Decl(BytesDecl::new("1.0", Some("UTF-8"), None)))
        .map_err(crate::error::internal)?;
    write(&mut writer, root)?;
    String::from_utf8(writer.into_inner()).map_err(crate::error::internal)
}

fn value(slot: &Slot, record: &Record, weight: &mut Weight, text: bool) -> Option<String> {
    let non_empty = |value: Option<&String>| value.filter(|value| !value.is_empty()).cloned();
    let (data, default) = match slot.export.as_ref()? {
        Value::Constant(value) => {
            weight.constant |= !value.is_empty();
            return non_empty(Some(value));
        }
        Value::Column { physical, default } => (non_empty(record.values.get(physical)), default),
        Value::Linked {
            via,
            physical,
            default,
        } => (
            non_empty(record.linked.get(via).and_then(|row| row.get(physical))),
            default,
        ),
    };
    weight.data_backed = true;
    if data.is_some() {
        weight.data = true;
        return data;
    }
    let default = non_empty(default.as_ref());
    if text {
        weight.data |= default.is_some();
    } else {
        weight.constant |= default.is_some();
    }
    default
}

fn element(template: &Element, record: &Record, parent: Option<&Record>) -> (Option<Rendered>, Weight) {
    let mut weight = Weight::default();
    let text = value(&template.text, record, &mut weight, true);
    // A currency attribute qualifies an amount. It cannot supply the amount.
    if text.is_none() && template.text.export.is_some()
        && template.attributes.iter().any(|attribute| attribute.namespace.is_none() && attribute.name.local == "currencyID")
    {
        return (None, weight);
    }
    let attributes = template
        .attributes
        .iter()
        .filter_map(|attribute| {
            value(&attribute.slot, record, &mut weight, false)
                .map(|value| (attribute.name.to_string(), value))
        })
        .collect();
    let mut children = Vec::new();
    for child in &template.children {
        match child.repeat {
            Some(repeat) if repeat.exports => {
                weight.data_backed = true;
                let rows = record.children.get(&repeat.scope).map_or(&[][..], Vec::as_slice);
                // A parent value can be the sole reason to write one group.
                let empty = Record::default();
                let standalone = rows.is_empty() && child.children.iter().any(|field| {
                    field.parent_value && value(&field.text, record, &mut Weight::default(), true).is_some()
                });
                for (index, row) in rows.iter().chain(standalone.then_some(&empty)).enumerate() {
                    let (rendered, child_weight) = element(child, row, (index == 0).then_some(record));
                    if let Some(rendered) = rendered {
                        weight.data |= child_weight.data || child_weight.constant;
                        children.push(rendered);
                    }
                }
            }
            Some(_) => {}
            None => {
                let source = if child.parent_value {
                    let Some(parent) = parent else { continue };
                    parent
                } else {
                    record
                };
                let (rendered, child_weight) = element(child, source, None);
                weight.add(&child_weight);
                children.extend(rendered);
            }
        }
    }
    let rendered = weight.emits().then(|| Rendered {
        name: template.name.to_string(),
        attributes,
        text,
        children,
    });
    (rendered, weight)
}

pub(super) fn invalid_character(column: &str, character: char) -> Status {
    crate::i18n::status_args(tonic::Code::InvalidArgument, "server-xml-character", &[
        ("column", column.to_owned()),
        ("character", format!("U+{:04X}", u32::from(character))),
    ])
}

/// The first exported value XML cannot carry: its table, its physical column
/// and the character. A person knows the column, not the element it becomes.
pub(super) fn unwritable<'t>(template: &'t Template, record: &Record) -> Option<(i64, &'t str, char)> {
    type Row<'r> = (usize, &'r Record);
    fn find<'t>(template: &'t Template, element: &'t Element, row: Row<'_>, parent: Option<Row<'_>>) -> Option<(i64, &'t str, char)> {
        let (scope, record) = row;
        let scope = &template.scopes[scope];
        let slots = std::iter::once(&element.text).chain(element.attributes.iter().map(|attribute| &attribute.slot));
        slots.filter_map(|slot| slot.export.as_ref()).find_map(|value| {
            let (table, physical, text) = match value {
                Value::Constant(_) => return None,
                Value::Column { physical, .. } => (scope.table_id, physical, record.values.get(physical)),
                Value::Linked { via, physical, .. } => (
                    scope.linked.iter().find(|(link, _)| link == via)?.1.id,
                    physical,
                    record.linked.get(via).and_then(|row| row.get(physical)),
                ),
            };
            Some((table, physical.as_str(), forbidden(text?)?))
        }).or_else(|| element.children.iter().find_map(|child| match child.repeat {
            Some(repeat) if repeat.exports => record.children.get(&repeat.scope)?.iter()
                .find_map(|line| find(template, child, (repeat.scope, line), Some(row))),
            Some(_) => None,
            None => find(template, child, if child.parent_value { parent? } else { row }, None),
        }))
    }
    find(template, &template.root, (0, record), None)
}

fn write(writer: &mut Writer<Vec<u8>>, element: &Rendered) -> Result<(), Status> {
    let mut start = BytesStart::new(element.name.as_str());
    for (name, value) in &element.attributes {
        carried(value, &format!("'{}/@{name}'", element.name))?;
        start.push_attribute((name.as_str(), value.as_str()));
    }
    if element.text.is_none() && element.children.is_empty() {
        return writer
            .write_event(Event::Empty(start))
            .map_err(crate::error::internal);
    }
    writer
        .write_event(Event::Start(start))
        .map_err(crate::error::internal)?;
    if let Some(text) = &element.text {
        carried(text, &format!("'{}'", element.name))?;
        writer
            .write_event(Event::Text(BytesText::new(text)))
            .map_err(crate::error::internal)?;
    }
    for child in &element.children {
        write(writer, child)?;
    }
    writer
        .write_event(Event::End(BytesEnd::new(element.name.as_str())))
        .map_err(crate::error::internal)
}
