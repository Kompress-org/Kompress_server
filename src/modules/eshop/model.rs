use std::collections::BTreeMap;
use serde::{Deserialize, Serialize};
use tonic::Status;

pub(super) type Fields = BTreeMap<String, Option<String>>;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum FieldKind { Text, Integer, Boolean, Timestamp }
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Field {
    pub name: String, pub kind: FieldKind, pub nullable: bool, pub required_on_create: bool,
    pub writable: bool, pub reference: Option<String>,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Resource {
    pub name: String, pub fields: Vec<Field>, pub keys: Vec<String>, pub create: bool, pub delete: bool,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Manifest { pub protocol: u32, pub instance_id: String, pub revision: String, pub resources: Vec<Resource> }
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Change {
    pub revision: String, pub resource: String, pub key: String, pub data: Option<Fields>,
    pub previous: Option<Fields>, pub origin: Origin,
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum Origin { Bootstrap, Shop, Erp }
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Changes { pub instance_id: String, pub cursor: String, pub head: String, pub has_more: bool, pub changes: Vec<Change> }
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "operation", rename_all = "snake_case")]
pub(super) enum Command {
    Create { resource: String, data: Fields },
    Update { resource: String, key: String, expected_revision: String, data: Fields },
    Delete { resource: String, key: String, expected_revision: String },
}
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Request { pub request_id: uuid::Uuid, pub instance_id: String, pub command: Command }
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum Outcome { Applied, Conflict }
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct CommandResult {
    pub outcome: Outcome, pub resource: String, pub key: String,
    pub revision: Option<String>, pub data: Option<Fields>,
}

pub(super) fn number(value: &str) -> Result<i64, Status> {
    value.parse::<i64>().ok().filter(|n| *n >= 0).ok_or_else(|| Status::invalid_argument("Invalid eshop identifier or revision"))
}

// A three-way merge keeps independent ERP edits. Conflicting edits remain for
// explicit resolution instead of choosing an arbitrary last writer.
pub(super) fn merge(base: &Fields, erp: &Fields, shop: &Fields) -> Result<Fields, Vec<String>> {
    let mut result = erp.clone();
    let mut conflicts = Vec::new();
    for (field, incoming) in shop {
        if base.get(field) == Some(incoming) { continue; }
        if field == "stock" && erp.get(field) != base.get(field) {
            // These are absolute quantities. Concurrent sales and inventory
            // counts cannot be distinguished from snapshots alone.
            conflicts.push(field.clone());
            continue;
        }
        if erp.get(field) == Some(incoming) { continue; }
        if erp.get(field) == base.get(field) {
            result.insert(field.clone(), incoming.clone());
        } else {
            conflicts.push(field.clone());
        }
    }
    if conflicts.is_empty() { Ok(result) } else { Err(conflicts) }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fields(name: &str, price: &str) -> Fields {
        Fields::from([("name".into(), Some(name.into())), ("price_cents".into(), Some(price.into()))])
    }
    #[test]
    fn merges_independent_edits_and_rejects_competing_edits() {
        assert_eq!(merge(&fields("A", "10"), &fields("B", "10"), &fields("A", "20")).unwrap(), fields("B", "20"));
        assert_eq!(merge(&fields("A", "10"), &fields("B", "10"), &fields("C", "10")).unwrap_err(), vec!["name"]);
        assert_eq!(merge(&fields("A", "10"), &fields("B", "10"), &fields("B", "10")).unwrap(), fields("B", "10"));
    }
    #[test]
    fn competing_stock_snapshots_require_review_even_when_quantities_match() {
        let stock = |n: &str| Fields::from([("stock".into(), Some(n.into()))]);
        assert!(merge(&stock("10"), &stock("12"), &stock("8")).is_err());
        assert!(merge(&stock("10"), &stock("8"), &stock("8")).is_err());
        assert_eq!(merge(&stock("10"), &stock("10"), &stock("8")).unwrap(), stock("8"));
        assert!(merge(&stock("10"), &stock("1"), &stock("8")).is_err());
    }
    #[test]
    fn null_and_empty_are_distinct_and_identifiers_are_exact() {
        let base = Fields::from([("description".into(), None)]);
        let shop = Fields::from([("description".into(), Some(String::new()))]);
        assert_eq!(merge(&base, &base, &shop).unwrap(), shop);
        assert_eq!(number("9007199254740993").unwrap(), 9007199254740993);
        assert!(number("-1").is_err());
    }
}
