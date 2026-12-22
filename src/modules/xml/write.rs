//! Renders a record tree through a template.
//!
//! An element is written when it carries a non-empty value from the data, or
//! when nothing in it comes from the data and it has a constant to say. An
//! invoice without a buyer reference therefore loses the whole
//! `BuyerReference` element, while `CustomizationID` with its fixed value is
//! always present. A column's default stands in for an empty value: as
//! element text it counts as data, as an attribute it only completes an
//! element written for other reasons (`unitCode="C62"` on a quantity). An
//! attribute from the data writes its element even without text, except when
//! the template marks it as a qualifier of the missing text.

use std::collections::HashMap;

use quick_xml::Writer;
use quick_xml::events::{BytesDecl, BytesEnd, BytesStart, BytesText, Event};
use tonic::Status;

use super::mapping::Mapping;
use super::path::Step;
use super::read::carried;
use super::template::{Element, Slot, Template, Value};

/// One row with what export and import need of its surroundings.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Record {
    /// Physical column to canonical text.
    pub values: HashMap<String, String>,
    /// Physical link column to the linked row's values.
    pub linked: HashMap<String, HashMap<String, String>>,
    /// Child rows by scope, in row order.
    pub children: HashMap<usize, Vec<Record>>,
}

struct Rendered<'a> {
    template: &'a Element,
    attributes: Vec<(String, String)>,
    text: Option<String>,
    children: Vec<Rendered<'a>>,
}

#[derive(Default)]
struct Weight {
    data: bool,
    data_backed: bool,
    constant: bool,
    row_number: bool,
}

impl Weight {
    fn add(&mut self, other: &Weight) {
        self.data |= other.data;
        self.data_backed |= other.data_backed;
        self.constant |= other.constant;
        self.row_number |= other.row_number;
    }

    fn emits(&self, repeat: bool) -> bool {
        // A number can supply its own element, but cannot create the row it numbers.
        self.data || (!self.data_backed && (self.constant || (self.row_number && !repeat)))
    }
}

pub(crate) fn render(template: &Template, record: &Record) -> Result<String, Status> {
    serialize(template, element(&template.root, record, None).0)
}

/// An omitted sibling can change the position a validator reports. Keep only
/// displaced paths with the mapping, including the row index of any repeat.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct RenderedMapping {
    #[serde(flatten)]
    pub mapping: Mapping,
    pub positions: Vec<(Vec<Step>, usize)>,
}

impl RenderedMapping {
    pub(crate) fn render(template: &Template, record: &Record, mapping: Mapping) -> Result<(String, Self), Status> {
        let (root, _) = element(&template.root, record, None);
        let mut export = Self { mapping, positions: Vec::new() };
        if let Some(root) = &root {
            export.collect(root, &mut Vec::new());
        }
        Ok((serialize(template, root)?, export))
    }

    fn collect(&mut self, parent: &Rendered<'_>, path: &mut Vec<Step>) {
        let mut counts = HashMap::new();
        for child in &parent.children {
            let element = child.template;
            let index = counts.entry(&element.name).or_insert(0);
            *index += 1;
            path.push(Step { name: element.name.clone(), index: *index });
            if element.repeat.is_none() && element.index != *index {
                self.positions.push((path.clone(), element.index));
            }
            self.collect(child, path);
            path.pop();
        }
    }
}

fn serialize<'a>(template: &'a Template, mut root: Option<Rendered<'a>>) -> Result<String, Status> {
    let root = root.get_or_insert_with(|| Rendered {
        template: &template.root,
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

impl Slot {
    /// Resolve an attribute exactly as it will appear on the exported element.
    pub(crate) fn attribute_value(&self, record: &Record) -> Option<String> {
        value(self, record, None, &mut Weight::default(), false)
    }
}

fn value(slot: &Slot, record: &Record, row_number: Option<usize>, weight: &mut Weight, text: bool) -> Option<String> {
    let non_empty = |value: Option<&String>| value.filter(|value| !value.is_empty()).cloned();
    let (data, default) = match slot.export.as_ref()? {
        Value::RowNumber => {
            weight.row_number = true;
            return row_number.map(|number| number.to_string());
        }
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

fn element<'a>(template: &'a Element, record: &Record, row_number: Option<usize>) -> (Option<Rendered<'a>>, Weight) {
    let mut weight = Weight::default();
    let text = value(&template.text, record, row_number, &mut weight, true);
    let unstated = text.is_none() && template.text.export.is_some() && template.attributes_require_text;
    let mut ignored = Weight::default();
    let counted = if unstated { &mut ignored } else { &mut weight };
    let attributes = template
        .attributes
        .iter()
        .filter_map(|attribute| {
            value(&attribute.slot, record, row_number, counted, false)
                .map(|value| (attribute.name.to_string(), value))
        })
        .collect();
    let mut children = Vec::new();
    for child in &template.children {
        match child.repeat {
            Some(repeat) if repeat.exports => {
                weight.data_backed = true;
                let mut next = 1;
                for row in record.children.get(&repeat.scope).into_iter().flatten() {
                    let (rendered, child_weight) = element(child, row, Some(next));
                    if let Some(rendered) = rendered {
                        weight.data |= child_weight.data || child_weight.constant;
                        children.push(rendered);
                        next += 1;
                    }
                }
            }
            Some(_) => {}
            None => {
                let (rendered, child_weight) = element(child, record, row_number);
                weight.add(&child_weight);
                children.extend(rendered);
            }
        }
    }
    let rendered = weight.emits(template.repeat.is_some()).then(|| Rendered {
        template,
        attributes,
        text,
        children,
    });
    (rendered, weight)
}

fn write(writer: &mut Writer<Vec<u8>>, element: &Rendered<'_>) -> Result<(), Status> {
    let name = element.template.name.to_string();
    let mut start = BytesStart::new(name.as_str());
    for (name, value) in &element.attributes {
        carried(value, &format!("'{}/@{name}'", element.template.name))?;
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
        carried(text, &format!("'{}'", element.template.name))?;
        writer
            .write_event(Event::Text(BytesText::new(text)))
            .map_err(crate::error::internal)?;
    }
    for child in &element.children {
        write(writer, child)?;
    }
    writer
        .write_event(Event::End(BytesEnd::new(name.as_str())))
        .map_err(crate::error::internal)
}
