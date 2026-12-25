//! Export-only instructions carried by the correction mapping. All rows
//! come through the normal XML scopes, permissions and lifecycle locks.
use std::collections::{BTreeMap, BTreeSet};

use super::{CAC, CBC, Status, xml};
use crate::modules::einvoicing::received::INVOICE;
use xml::service::{Element, Record, Template, Value, render};

const FIX: &str = "urn:kompress:einvoicing:correction:1";

fn invalid() -> Status {
    xml::invalid_mapping("The linked correction mapping is incomplete or ambiguous.")
}

fn child<'a>(
    parent: &'a Element,
    namespace: &str,
    name: &str,
    index: usize,
) -> Result<&'a Element, Status> {
    let mut children = parent
        .children
        .iter()
        .filter(|e| e.matches(Some(namespace), name) && e.index == index);
    let first = children.next().ok_or_else(invalid)?;
    if children.next().is_some() {
        return Err(invalid());
    }
    Ok(first)
}

fn column(element: &Element) -> Result<&str, Status> {
    match &element.text.export {
        Some(Value::Column {
            physical,
            default: None,
        }) if element.repeat.is_none()
            && element.children.is_empty()
            && element.attributes.is_empty() =>
        {
            Ok(physical)
        }
        _ => Err(invalid()),
    }
}

fn scope(element: &Element) -> Result<usize, Status> {
    element
        .repeat
        .filter(|r| r.exports && !r.imports)
        .map(|r| r.scope)
        .ok_or_else(invalid)
}

fn field<'a>(row: &'a Record, key: &str) -> &'a str {
    row.values.get(key).map(|v| v.trim()).unwrap_or_default()
}

fn rows(record: &Record, scope: usize) -> &[Record] {
    record
        .children
        .get(&scope)
        .map(Vec::as_slice)
        .unwrap_or_default()
}

fn controls(element: &Element) -> bool {
    element.namespace.as_deref() == Some(FIX)
        || element
            .attributes
            .iter()
            .any(|a| a.namespace.as_deref() == Some(FIX))
        || element.children.iter().any(controls)
}

// Accept only a direct, unshared item name. Editing the projected value
// must never affect a second mapped output, such as a quantity or price.
fn occurrences(element: &Element, key: &str) -> usize {
    let same = |value: &Option<Value>| matches!(value, Some(Value::Column { physical, .. }) if physical == key);
    usize::from(same(&element.text.export))
        + element
            .attributes
            .iter()
            .filter(|a| same(&a.slot.export))
            .count()
        + element
            .children
            .iter()
            .filter(|e| e.repeat.is_none())
            .map(|e| occurrences(e, key))
            .sum::<usize>()
}

fn rename(line: &Element, edits: &Element, record: &mut Record) -> Result<(), Status> {
    let id = column(child(edits, FIX, "LineID", 1)?)?;
    let name = column(child(edits, FIX, "Name", 1)?)?;
    let line_id = column(child(line, CBC, "ID", 1)?)?;
    let item = column(child(child(line, CAC, "Item", 1)?, CBC, "Name", 1)?)?;
    if id == name || occurrences(line, item) != 1 {
        return Err(invalid());
    }
    let mut replacements = BTreeMap::new();
    for row in rows(record, scope(edits)?) {
        let target = field(row, id);
        let value = field(row, name);
        if target.is_empty()
            || value.is_empty()
            || replacements
                .insert(target.to_owned(), value.to_owned())
                .is_some()
        {
            return Err(xml::invalid_document(
                "Enter a line ID and a corrected item name once per line.",
            ));
        }
    }
    if replacements.is_empty() {
        return Ok(());
    }
    let mut seen = BTreeSet::new();
    for row in record.children.entry(scope(line)?).or_default() {
        let key = field(row, line_id);
        if let Some(value) = replacements.get(key) {
            if !seen.insert(key.to_owned()) {
                return Err(xml::invalid_document(
                    "The original invoice has more than one line with the selected ID.",
                ));
            }
            row.values.insert(item.into(), value.clone());
        }
    }
    if seen.len() != replacements.len() {
        return Err(xml::invalid_document(
            "The selected line ID does not belong to the original invoice.",
        ));
    }
    Ok(())
}

fn account_id(account: &Element) -> Result<&str, Status> {
    column(child(
        child(account, CAC, "PayeeFinancialAccount", 1)?,
        CBC,
        "ID",
        1,
    )?)
}

fn iban(value: &str) -> String {
    value
        .split_whitespace()
        .collect::<String>()
        .to_ascii_uppercase()
}

fn accounts(root: &Element, record: &mut Record) -> Result<(), Status> {
    let primary = child(root, CAC, "PaymentMeans", 1)?;
    let issued = child(child(root, FIX, "Accounts", 1)?, CAC, "PaymentMeans", 1)?;
    let added = child(root, CAC, "PaymentMeans", 2)?;
    let replaces = column(child(added, FIX, "ReplacesIBAN", 1)?)?;
    let previous = account_id(issued)?;
    let number = account_id(added)?;
    let mut remove = BTreeSet::new();
    let mut used = BTreeSet::new();
    used.insert(iban(field(record, account_id(primary)?)));
    for row in rows(record, scope(added)?) {
        let target = iban(field(row, replaces));
        let new = iban(field(row, number));
        if !target.is_empty() && (new.is_empty() || !remove.insert(target)) {
            return Err(xml::invalid_document(
                "Give each replacement account an IBAN and replace each original account only once.",
            ));
        }
        if !new.is_empty() && !used.insert(new) {
            return Err(xml::invalid_document(
                "The same account appears twice on the correction.",
            ));
        }
    }
    let mut matched = BTreeSet::new();
    let originals = record.children.entry(scope(issued)?).or_default();
    for row in originals.iter() {
        let id = iban(field(row, previous));
        if remove.contains(&id) {
            if !matched.insert(id) {
                return Err(xml::invalid_document(
                    "The original account to replace is ambiguous.",
                ));
            }
        } else if !id.is_empty() && used.contains(&id) {
            return Err(xml::invalid_document(
                "This IBAN already appears on the invoice. Identify the additional account to replace.",
            ));
        }
    }
    if matched != remove {
        return Err(xml::invalid_document(
            "The account to replace must be an additional account on the original invoice.",
        ));
    }
    originals.retain(|row| !remove.contains(&iban(field(row, previous))));
    Ok(())
}

fn attachments(root: &Element, record: &Record) -> Result<(), Status> {
    let prior = child(
        child(root, FIX, "Attachments", 1)?,
        CAC,
        "AdditionalDocumentReference",
        1,
    )?;
    let added = child(root, CAC, "AdditionalDocumentReference", 1)?;
    let mut ids = BTreeSet::new();
    for (group, addition) in [(prior, false), (added, true)] {
        let key = column(child(group, CBC, "ID", 1)?)?;
        for row in rows(record, scope(group)?) {
            let id = field(row, key);
            if !id.is_empty() && !ids.insert(id) && addition {
                return Err(xml::invalid_document(
                    "The supporting document already appears on this correction.",
                ));
            }
        }
    }
    Ok(())
}

pub(crate) fn correction_export(
    template: &Template,
    record: &mut Record,
) -> Result<Option<(String, Option<String>)>, Status> {
    if !template.namespaces.iter().any(|(_, uri)| uri == FIX) {
        return Ok(None);
    }
    let root = &template.root;
    let line = child(root, CAC, "InvoiceLine", 1)?;
    let edits = child(root, FIX, "Item", 1)?;
    let original = template
        .scopes
        .get(scope(line)?)
        .and_then(|s| s.via.as_ref())
        .ok_or_else(invalid)?;
    let accounts_source = child(child(root, FIX, "Accounts", 1)?, CAC, "PaymentMeans", 1)?;
    let attachments_source = child(
        child(root, FIX, "Attachments", 1)?,
        CAC,
        "AdditionalDocumentReference",
        1,
    )?;
    let references = child(root, CAC, "BillingReference", 3)?;
    let vat = child(child(root, CAC, "TaxTotal", 1)?, CAC, "TaxSubtotal", 1)?;
    for group in [accounts_source, attachments_source, references, vat] {
        if template
            .scopes
            .get(scope(group)?)
            .and_then(|s| s.via.as_ref())
            != Some(original)
        {
            return Err(invalid());
        }
    }
    for group in [
        edits,
        child(root, CAC, "PaymentMeans", 2)?,
        child(root, CAC, "AdditionalDocumentReference", 1)?,
    ] {
        if template
            .scopes
            .get(scope(group)?)
            .ok_or_else(invalid)?
            .via
            .is_some()
        {
            return Err(invalid());
        }
    }
    if !root.matches(Some(INVOICE), "Invoice")
        || !matches!(&child(root, CBC, "InvoiceTypeCode", 1)?.text.export, Some(Value::Constant(code)) if code == "384")
        || edits.children.len() != 2
        || edits.text.export.is_some()
        || !edits.attributes.is_empty()
    {
        return Err(invalid());
    }

    // Flatten only the explicitly marked groups. The private namespace and
    // edit instructions must never appear in the XML handed to a provider.
    let mut output = template.clone();
    output.namespaces.retain(|(_, uri)| uri != FIX);
    let mut children = Vec::new();
    for mut element in std::mem::take(&mut output.root.children) {
        if element.matches(Some(FIX), "Item") && element.index == 1 {
            continue;
        }
        if element.matches(Some(FIX), "Accounts") || element.matches(Some(FIX), "Attachments") {
            if element.index != 1
                || element.children.len() != 1
                || element.repeat.is_some()
                || element.text.export.is_some()
                || !element.attributes.is_empty()
            {
                return Err(invalid());
            }
            children.append(&mut element.children);
        } else {
            if element.matches(Some(CAC), "PaymentMeans") && element.index == 2 {
                element
                    .children
                    .retain(|e| !e.matches(Some(FIX), "ReplacesIBAN") || e.index != 1);
            }
            children.push(element);
        }
    }
    output.root.children = children;
    if controls(&output.root) {
        return Err(invalid());
    }
    attachments(root, record)?;
    let unmodified = if !rows(record, scope(edits)?).is_empty()
        || !rows(record, scope(child(root, CAC, "PaymentMeans", 2)?)?).is_empty()
    {
        Some(render(&output, record)?)
    } else {
        None
    };
    rename(line, edits, record)?;
    accounts(root, record)?;
    Ok(Some((render(&output, record)?, unmodified)))
}
