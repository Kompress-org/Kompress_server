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
//! it only qualifies the missing text of a UBL amount, quantity or identifier.

use std::collections::HashMap;

use quick_xml::Writer;
use quick_xml::events::{BytesDecl, BytesEnd, BytesStart, BytesText, Event};
use tonic::Status;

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

struct Rendered {
    name: String,
    attributes: Vec<(String, String)>,
    text: Option<String>,
    children: Vec<Rendered>,
}

pub(super) const UBL_BASIC: &str =
    "urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2";

/// UBL names a basic component after its data type. The attribute of these
/// types says nothing on its own: a currency without an amount is no amount.
enum Qualified {
    Amount,
    Quantity,
    Identifier,
}

impl Qualified {
    fn of(element: &Element) -> Option<Self> {
        if element.namespace.as_deref() != Some(UBL_BASIC) {
            return None;
        }
        match element.name.local.as_str() {
            name if name.ends_with("Amount") => Some(Self::Amount),
            name if name.ends_with("Quantity") => Some(Self::Quantity),
            name if name.ends_with("ID") => Some(Self::Identifier),
            _ => None,
        }
    }

    fn qualifier(&self) -> &'static str {
        match self {
            Self::Amount => "currencyID",
            Self::Quantity => "unitCode",
            Self::Identifier => "schemeID",
        }
    }
}

fn only_qualified(element: &Element) -> bool {
    matches!(element.attributes.as_slice(), [attribute] if attribute.namespace.is_none()
        && Qualified::of(element).is_some_and(|kind| kind.qualifier() == attribute.name.local))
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
    let (mut root, _) = element(&template.root, record);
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

impl Slot {
    /// Resolve an attribute exactly as it will appear on the exported element.
    pub(crate) fn attribute_value(&self, record: &Record) -> Option<String> {
        value(self, record, &mut Weight::default(), false)
    }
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

fn element(template: &Element, record: &Record) -> (Option<Rendered>, Weight) {
    let mut weight = Weight::default();
    let text = value(&template.text, record, &mut weight, true);
    let unstated = text.is_none() && template.text.export.is_some() && only_qualified(template);
    let mut ignored = Weight::default();
    let counted = if unstated { &mut ignored } else { &mut weight };
    let attributes = template
        .attributes
        .iter()
        .filter_map(|attribute| {
            value(&attribute.slot, record, counted, false)
                .map(|value| (attribute.name.to_string(), value))
        })
        .collect();
    let mut children = Vec::new();
    for child in &template.children {
        match child.repeat {
            Some(repeat) if repeat.exports => {
                weight.data_backed = true;
                for row in record.children.get(&repeat.scope).into_iter().flatten() {
                    let (rendered, child_weight) = element(child, row);
                    if let Some(rendered) = rendered {
                        weight.data |= child_weight.data || child_weight.constant;
                        children.push(rendered);
                    }
                }
            }
            Some(_) => {}
            None => {
                let (rendered, child_weight) = element(child, record);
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
