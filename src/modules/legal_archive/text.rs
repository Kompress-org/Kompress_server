//! What search indexes for a record.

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
