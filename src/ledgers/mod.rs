use crate::catalog::shared::cell::Cell;
use std::collections::BTreeSet;

pub(crate) mod boolean;
pub(crate) mod enumeration;
pub mod numeric;
pub(crate) mod posting;
#[cfg(test)]
mod posting_tests;

/// A posting target, including corrections that left its balance unchanged.
pub(crate) type TouchedTarget = (i64, i64);

#[derive(Default)]
pub(crate) struct TouchedTargets {
    pub pass: Option<std::sync::Arc<crate::tables_data::protection::Pass>>,
    pub rows: BTreeSet<TouchedTarget>,
    pub changes: Vec<(TouchedTarget, String, Cell, Cell)>,
}

impl TouchedTargets {
    pub fn extend(&mut self, other: Self) {
        self.rows.extend(other.rows);
        self.changes.extend(other.changes);
    }
}

/// Who posts a row's contributions to a ledger. A row keeps one set of
/// contributions per poster, and each set is reconciled on its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ContributionOrigin {
    /// A script of the row's table, by its id.
    Script(i64),
    /// A column's ledger posting, by the source column's id.
    Posting(i64),
}

impl ContributionOrigin {
    pub(crate) fn script_id(self) -> Option<i64> {
        match self {
            Self::Script(id) => Some(id),
            Self::Posting(_) => None,
        }
    }

    pub(crate) fn posting_column_id(self) -> Option<i64> {
        match self {
            Self::Script(_) => None,
            Self::Posting(id) => Some(id),
        }
    }
}
