//! What search indexes for a record.

use serde_json::Value;

use crate::modules::xml::XmlElement;

/// Text and XML content is searchable by its words; other content (PDF,
/// images) only by what the caller supplies.
pub(crate) fn searchable(media_type: &str, content: &[u8]) -> String {
    let essence = media_type
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    let xml = essence.ends_with("/xml") || essence.ends_with("+xml");
    if !xml && !essence.starts_with("text/") {
        return String::new();
    }
    let Ok(text) = std::str::from_utf8(content) else {
        return String::new();
    };
    if !xml {
        return text.to_string();
    }
    match crate::modules::xml::parse(text) {
        Ok(document) => {
            let mut words = Vec::new();
            collect(&document, &mut words);
            words.join(" ")
        }
        Err(_) => String::new(),
    }
}

fn collect(element: &XmlElement, words: &mut Vec<String>) {
    let text = element.text.trim();
    if !text.is_empty() {
        words.push(text.to_string());
    }
    for (_, value) in &element.attributes {
        let value = value.trim();
        if !value.is_empty() {
            words.push(value.to_string());
        }
    }
    for child in &element.children {
        collect(child, words);
    }
}

/// The words of a JSON value: every string, number and boolean, keys in
/// sorted order, with whitespace collapsed to single spaces.
pub(crate) fn json_searchable(value: &Value) -> String {
    let mut words = Vec::new();
    collect_json(value, &mut words);
    words.join(" ")
}

fn collect_json(value: &Value, words: &mut Vec<String>) {
    match value {
        Value::Null => {}
        Value::Bool(value) => words.push(value.to_string()),
        Value::Number(value) => words.push(value.to_string()),
        Value::String(value) => words.extend(value.split_whitespace().map(str::to_string)),
        Value::Array(values) => {
            for value in values {
                collect_json(value, words);
            }
        }
        Value::Object(fields) => {
            let mut keys: Vec<&String> = fields.keys().collect();
            keys.sort();
            for key in keys {
                collect_json(&fields[key], words);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::json_searchable;

    #[test]
    fn json_searchable_collects_nested_invoice_values() {
        let invoice = json!({
            "invoice": {
                "number": "  INV-7 ",
                "paid": false,
                "note": null,
                "customer": {"name": "ACME\n  s.r.o.", "vat_id": ""},
                "lines": [
                    {"item": "Bolt", "quantity": 3, "price": "10.50"},
                    {"item": "Nut", "quantity": 1.5, "discount": null}
                ]
            }
        });
        assert_eq!(
            json_searchable(&invoice),
            "ACME s.r.o. Bolt 10.50 3 Nut 1.5 INV-7 false"
        );
    }

    #[test]
    fn json_searchable_of_empty_values_is_empty() {
        assert_eq!(json_searchable(&json!(null)), "");
        assert_eq!(json_searchable(&json!({"a": "  ", "b": [], "c": {}})), "");
        assert_eq!(json_searchable(&json!("A-1")), "A-1");
    }
}
