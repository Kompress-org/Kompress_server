use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use tonic::Status;

pub(super) type Fields = BTreeMap<String, Option<String>>;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum FieldKind {
    Text,
    Integer,
    Boolean,
    Timestamp,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Field {
    pub name: String,
    pub kind: FieldKind,
    pub nullable: bool,
    pub required_on_create: bool,
    pub writable: bool,
    pub reference: Option<String>,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Resource {
    pub name: String,
    pub fields: Vec<Field>,
    pub keys: Vec<String>,
    pub create: bool,
    pub delete: bool,
    /// A relationship record: a shop deletion removes the ERP copy without review.
    #[serde(default)]
    pub link: bool,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Manifest {
    pub protocol: u32,
    pub instance_id: String,
    pub resources: Vec<Resource>,
}

/// How a shop field value becomes an ERP column value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Conversion {
    Direct,
    EurCents,
    RecordLink,
}

impl Conversion {
    pub const VALUES: &'static [&'static str] = &["direct", "eur_cents", "record_link"];

    pub fn parse(value: &str) -> Result<Self, Status> {
        match value {
            "direct" => Ok(Self::Direct),
            "eur_cents" => Ok(Self::EurCents),
            "record_link" => Ok(Self::RecordLink),
            _ => Err(Status::invalid_argument(
                "Choose a field conversion: direct, eur_cents or record_link",
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::EurCents => "eur_cents",
            Self::RecordLink => "record_link",
        }
    }
}

/// One `eshop_binding_fields` row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct FieldBinding {
    pub field: String,
    pub column_id: i64,
    pub conversion: Conversion,
}

/// One `eshop_bindings` row with its live field rows.
#[derive(Clone, Debug)]
pub(super) struct Binding {
    pub id: i64,
    pub resource: String,
    pub table_id: i64,
    pub enabled: bool,
    pub fields: Vec<FieldBinding>,
}

/// A shop record as the shop holds it now.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Record {
    pub resource: String,
    pub key: String,
    pub version: String,
    pub data: Fields,
}

/// One feed entry: the record's current state, or `None` when it was deleted.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Change {
    pub resource: String,
    pub key: String,
    pub version: Option<String>,
    pub data: Option<Fields>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Page {
    pub cursor: String,
    pub has_more: bool,
    pub changes: Vec<Change>,
}

/// The shop's answer to a 409: the record as it is now (`None` if deleted).
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Stale {
    pub current: Option<Record>,
}

pub(super) fn number(value: &str) -> Result<i64, Status> {
    value
        .parse::<i64>()
        .ok()
        .filter(|n| *n >= 0)
        .ok_or_else(|| Status::invalid_argument("Invalid eshop identifier or revision"))
}

/// The outcome of a three-way merge: every field changed on one side only is
/// taken from that side; a field both sides changed keeps the ERP value in
/// `fields` and is listed in `conflicts` for a person to decide.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Merged {
    pub fields: Fields,
    pub conflicts: Vec<String>,
}

// A three-way merge keeps independent ERP edits. Conflicting edits remain for
// explicit resolution instead of choosing an arbitrary last writer.
pub(super) fn merge(base: &Fields, erp: &Fields, shop: &Fields) -> Merged {
    let mut fields = erp.clone();
    let mut conflicts = Vec::new();
    for (field, incoming) in shop {
        if base.get(field) == Some(incoming) {
            continue;
        }
        if field == "stock" && erp.get(field) != base.get(field) {
            // These are absolute quantities. Concurrent sales and inventory
            // counts cannot be distinguished from snapshots alone.
            conflicts.push(field.clone());
            continue;
        }
        if erp.get(field) == Some(incoming) {
            continue;
        }
        if erp.get(field) == base.get(field) {
            fields.insert(field.clone(), incoming.clone());
        } else {
            conflicts.push(field.clone());
        }
    }
    Merged { fields, conflicts }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fields(name: &str, price: &str) -> Fields {
        Fields::from([
            ("name".into(), Some(name.into())),
            ("price_cents".into(), Some(price.into())),
        ])
    }
    #[test]
    fn merges_independent_edits_and_rejects_competing_edits() {
        let clean = |fields| Merged {
            fields,
            conflicts: Vec::new(),
        };
        assert_eq!(
            merge(&fields("A", "10"), &fields("B", "10"), &fields("A", "20")),
            clean(fields("B", "20"))
        );
        assert_eq!(
            merge(&fields("A", "10"), &fields("B", "10"), &fields("B", "10")),
            clean(fields("B", "10"))
        );
        // The competing name waits with the ERP value; the shop's price change still applies.
        assert_eq!(
            merge(&fields("A", "10"), &fields("B", "10"), &fields("C", "20")),
            Merged {
                fields: fields("B", "20"),
                conflicts: vec!["name".into()]
            }
        );
    }
    #[test]
    fn competing_stock_snapshots_require_review_even_when_quantities_match() {
        let stock = |n: &str| Fields::from([("stock".into(), Some(n.into()))]);
        assert!(
            !merge(&stock("10"), &stock("12"), &stock("8"))
                .conflicts
                .is_empty()
        );
        assert!(
            !merge(&stock("10"), &stock("8"), &stock("8"))
                .conflicts
                .is_empty()
        );
        assert_eq!(
            merge(&stock("10"), &stock("10"), &stock("8")).fields,
            stock("8")
        );
        assert!(
            !merge(&stock("10"), &stock("1"), &stock("8"))
                .conflicts
                .is_empty()
        );
    }
    #[test]
    fn null_and_empty_are_distinct_and_identifiers_are_exact() {
        let base = Fields::from([("description".into(), None)]);
        let shop = Fields::from([("description".into(), Some(String::new()))]);
        assert_eq!(merge(&base, &base, &shop).fields, shop);
        assert_eq!(number("9007199254740993").unwrap(), 9007199254740993);
        assert!(number("-1").is_err());
    }
}
