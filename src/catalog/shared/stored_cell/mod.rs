//! How a row value is saved as JSON and counted into a saved digest.
//!
//! Every key here is storage. Record states are immutable and found again by
//! the digest of their content, and a retried request is recognised by the
//! hash of its values. Renaming or moving a field of the contract must leave
//! these names as they are, so nothing here derives from a generated type.

#[cfg(test)]
mod tests;

use common::money::MoneyRounding;
use common::proto::kompress::common::{
    CellValue, CellWrite, Empty, LinkValue, Money, cell_value::Kind, cell_write::Operation,
};
use common::proto::kompress::tables_data::ValueOverride;
use prost::Message;
use serde::{Deserialize, Serialize};
use tonic::Status;

use super::cell::Cell;

/// One saved value. An unknown key is refused, never ignored: a value that
/// lost its accepted revision would read as an ordinary link.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StoredCell {
    kind: Option<StoredKind>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum StoredKind {
    Empty(StoredEmpty),
    Text(String),
    Boolean(bool),
    Integer(i64),
    Decimal(String),
    Money(StoredMoney),
    Temporal(String),
    Link(StoredLink),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredEmpty {}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredMoney {
    amount: String,
    currency: String,
}

/// The revision of the linked record somebody reviewed and accepted, when the
/// value was written as an acceptance. It has always been saved as `version`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredLink {
    id: i64,
    #[serde(rename = "version", default)]
    reviewed_revision: Option<i64>,
}

impl StoredCell {
    fn link(id: i64, reviewed_revision: Option<i64>) -> Self {
        Self {
            kind: Some(StoredKind::Link(StoredLink {
                id,
                reviewed_revision,
            })),
        }
    }

    /// The value a client reads. A link names only its record there.
    pub(crate) fn to_proto(&self) -> CellValue {
        CellValue {
            kind: self.kind.as_ref().map(|kind| match kind {
                StoredKind::Empty(_) => Kind::Empty(Empty {}),
                StoredKind::Text(text) => Kind::Text(text.clone()),
                StoredKind::Boolean(value) => Kind::Boolean(*value),
                StoredKind::Integer(value) => Kind::Integer(*value),
                StoredKind::Decimal(text) => Kind::Decimal(text.clone()),
                StoredKind::Money(money) => Kind::Money(Money {
                    amount: money.amount.clone(),
                    currency: money.currency.clone(),
                }),
                StoredKind::Temporal(text) => Kind::Temporal(text.clone()),
                StoredKind::Link(link) => Kind::Link(LinkValue { id: link.id }),
            }),
        }
    }

    /// The saved value as the server handles it. `column` names it in errors.
    pub(crate) fn read(&self, column: &str) -> Result<Cell, Status> {
        match &self.kind {
            Some(StoredKind::Link(link)) => Cell::link(link.id, link.reviewed_revision, column),
            _ => Cell::from_request(self.to_proto(), column),
        }
    }

    pub(crate) fn link_id(&self) -> Option<i64> {
        match &self.kind {
            Some(StoredKind::Link(link)) => Some(link.id),
            _ => None,
        }
    }

    pub(crate) fn link_id_mut(&mut self) -> Option<&mut i64> {
        match &mut self.kind {
            Some(StoredKind::Link(link)) => Some(&mut link.id),
            _ => None,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        matches!(self.kind, Some(StoredKind::Empty(_)))
    }

    /// The currency of a saved amount.
    pub(crate) fn currency(&self) -> Option<&str> {
        match &self.kind {
            Some(StoredKind::Money(money)) => Some(&money.currency),
            _ => None,
        }
    }
}

impl From<&CellValue> for StoredCell {
    fn from(value: &CellValue) -> Self {
        Self {
            kind: value.kind.as_ref().map(|kind| match kind {
                Kind::Empty(_) => StoredKind::Empty(StoredEmpty {}),
                Kind::Text(text) => StoredKind::Text(text.clone()),
                Kind::Boolean(value) => StoredKind::Boolean(*value),
                Kind::Integer(value) => StoredKind::Integer(*value),
                Kind::Decimal(text) => StoredKind::Decimal(text.clone()),
                Kind::Money(money) => StoredKind::Money(StoredMoney {
                    amount: money.amount.clone(),
                    currency: money.currency.clone(),
                }),
                Kind::Temporal(text) => StoredKind::Temporal(text.clone()),
                Kind::Link(link) => StoredKind::Link(StoredLink {
                    id: link.id,
                    reviewed_revision: None,
                }),
            }),
        }
    }
}

impl From<&Cell> for StoredCell {
    fn from(cell: &Cell) -> Self {
        match cell {
            Cell::Link { id, revision } => Self::link(*id, *revision),
            _ => Self::from(&cell.to_proto()),
        }
    }
}

/// One requested write as its hash counts it. Accepting a reviewed link was
/// requested as a value carrying that revision, or as a manual one where the
/// column can be overridden, and still hashes as what it was.
#[derive(Debug, PartialEq, Serialize)]
pub(crate) struct StoredWrite {
    operation: Option<StoredOperation>,
}

#[derive(Debug, PartialEq, Serialize)]
enum StoredOperation {
    Value(StoredCell),
    Manual(StoredCell),
    Automatic(StoredEmpty),
}

impl StoredWrite {
    /// `overridable` says whether the column has an automatic value of its own.
    pub(crate) fn new(write: &CellWrite, overridable: bool) -> Self {
        Self {
            operation: write.operation.as_ref().map(|operation| match operation {
                Operation::Value(value) => StoredOperation::Value(value.into()),
                Operation::Manual(value) => StoredOperation::Manual(value.into()),
                Operation::Automatic(_) => StoredOperation::Automatic(StoredEmpty {}),
                Operation::AcceptLink(link) => {
                    let link = StoredCell::link(link.id, Some(link.reviewed_revision));
                    if overridable { StoredOperation::Manual(link) } else { StoredOperation::Value(link) }
                }
            }),
        }
    }
}

/// The bytes one write adds to the saved hash of an insert. Those are its
/// protobuf encoding, which a rename leaves alone. Only an accepted link has
/// moved since, so it is written out in the fields it used to have.
pub(crate) fn insert_hash_bytes(write: &CellWrite, overridable: bool) -> Vec<u8> {
    #[derive(Clone, PartialEq, Message)]
    struct HashedWrite {
        #[prost(message, optional, tag = "13")]
        value: Option<HashedValue>,
        #[prost(message, optional, tag = "14")]
        manual: Option<HashedValue>,
    }
    #[derive(Clone, PartialEq, Message)]
    struct HashedValue {
        #[prost(message, optional, tag = "8")]
        link: Option<HashedLink>,
    }
    #[derive(Clone, PartialEq, Message)]
    struct HashedLink {
        #[prost(int64, tag = "1")]
        id: i64,
        #[prost(int64, optional, tag = "2")]
        reviewed_revision: Option<i64>,
    }
    match &write.operation {
        Some(Operation::AcceptLink(link)) => {
            let link = HashedValue {
                link: Some(HashedLink {
                    id: link.id,
                    reviewed_revision: Some(link.reviewed_revision),
                }),
            };
            let (value, manual) = if overridable { (None, Some(link)) } else { (Some(link), None) };
            HashedWrite { value, manual }.encode_to_vec()
        }
        _ => write.encode_to_vec(),
    }
}

/// How the amounts of a captured column were rounded.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum StoredRounding {
    None,
    HalfUp,
}

impl From<MoneyRounding> for StoredRounding {
    fn from(rounding: MoneyRounding) -> Self {
        match rounding {
            MoneyRounding::None => Self::None,
            MoneyRounding::HalfUp => Self::HalfUp,
        }
    }
}

impl From<StoredRounding> for MoneyRounding {
    fn from(rounding: StoredRounding) -> Self {
        match rounding {
            StoredRounding::None => Self::None,
            StoredRounding::HalfUp => Self::HalfUp,
        }
    }
}

/// A manual value and the automatic one it replaced, saved inside the record
/// state it belongs to. `source` keeps the number of its contract enum.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StoredOverride {
    column: String,
    expected_value: String,
    actual_value: String,
    overridden_at: String,
    source: i32,
    #[serde(default)]
    overridden_by: Option<String>,
}

impl From<ValueOverride> for StoredOverride {
    fn from(value: ValueOverride) -> Self {
        let ValueOverride {
            column,
            expected_value,
            actual_value,
            overridden_at,
            source,
            overridden_by,
        } = value;
        Self {
            column,
            expected_value,
            actual_value,
            overridden_at,
            source,
            overridden_by,
        }
    }
}

impl From<StoredOverride> for ValueOverride {
    fn from(value: StoredOverride) -> Self {
        let StoredOverride {
            column,
            expected_value,
            actual_value,
            overridden_at,
            source,
            overridden_by,
        } = value;
        Self {
            column,
            expected_value,
            actual_value,
            overridden_at,
            source,
            overridden_by,
        }
    }
}
