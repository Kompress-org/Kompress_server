//! The setup of the books as its history keeps it. Each change is saved as a
//! JSON snapshot next to who made it, and a module table shows it to people. A
//! retired entry has always been saved as `archived`.

use common::proto::kompress::single_entry_accounting as api;
use serde::Serialize;

#[derive(Serialize)]
pub(super) struct StoredCategory<'a> {
    id: &'a str,
    name: &'a str,
    kind: i32,
    line_id: &'a str,
    #[serde(rename = "archived")]
    retired: bool,
    revision: &'a str,
}

impl<'a> From<&'a api::Category> for StoredCategory<'a> {
    fn from(value: &'a api::Category) -> Self {
        let api::Category { id, name, kind, line_id, retired, revision } = value;
        Self { id, name, kind: *kind, line_id, retired: *retired, revision }
    }
}

#[derive(Serialize)]
pub(super) struct StoredBookClass<'a> {
    id: &'a str,
    name: &'a str,
    book: i32,
    line_id: &'a str,
    #[serde(rename = "archived")]
    retired: bool,
    revision: &'a str,
}

impl<'a> From<&'a api::BookClass> for StoredBookClass<'a> {
    fn from(value: &'a api::BookClass) -> Self {
        let api::BookClass { id, name, book, line_id, retired, revision } = value;
        Self { id, name, book: *book, line_id, retired: *retired, revision }
    }
}

#[derive(Serialize)]
pub(super) struct StoredFormLine<'a> {
    id: &'a str,
    revision: &'a str,
    statement: i32,
    form_row: i32,
    label: &'a str,
    section: i32,
    parts: Vec<StoredPart<'a>>,
    #[serde(rename = "archived")]
    retired: bool,
}

#[derive(Serialize)]
struct StoredPart<'a> {
    line_id: &'a str,
    subtract: bool,
}

impl<'a> From<&'a api::FormLine> for StoredFormLine<'a> {
    fn from(value: &'a api::FormLine) -> Self {
        let api::FormLine { id, revision, statement, form_row, label, section, parts, retired } = value;
        Self {
            id,
            revision,
            statement: *statement,
            form_row: *form_row,
            label,
            section: *section,
            parts: parts
                .iter()
                .map(|part| StoredPart { line_id: &part.line_id, subtract: part.subtract })
                .collect(),
            retired: *retired,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// The snapshots the released server saved.
    #[test]
    fn the_history_of_the_setup_keeps_its_keys() {
        let category = api::Category {
            id: "3".into(), name: "Services".into(), kind: 1, line_id: "7".into(), retired: true, revision: "2".into(),
        };
        assert_eq!(json!(StoredCategory::from(&category)), json!({
            "id": "3", "name": "Services", "kind": 1, "line_id": "7", "archived": true, "revision": "2"
        }));
        let class = api::BookClass {
            id: "4".into(), name: "Goods".into(), book: 2, line_id: "7".into(), retired: false, revision: "1".into(),
        };
        assert_eq!(json!(StoredBookClass::from(&class)), json!({
            "id": "4", "name": "Goods", "book": 2, "line_id": "7", "archived": false, "revision": "1"
        }));
        let line = api::FormLine {
            id: "9".into(), revision: "5".into(), statement: 1, form_row: 12, label: "Total".into(), section: 2,
            parts: vec![api::FormLinePart { line_id: "7".into(), subtract: true }], retired: true,
        };
        assert_eq!(json!(StoredFormLine::from(&line)), json!({
            "id": "9", "revision": "5", "statement": 1, "form_row": 12, "label": "Total", "section": 2,
            "parts": [{"line_id": "7", "subtract": true}], "archived": true
        }));
    }
}
