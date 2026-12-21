pub(crate) mod boolean;
pub(crate) mod enumeration;
pub mod numeric;
pub(crate) mod posting;
pub(crate) mod refresh;
#[cfg(test)]
mod posting_tests;

/// A `(target_table_definition_id, target_row_id)` pair whose ledger column
/// changed during a write, used to recompute derived columns on that row.
pub(crate) type TouchedTarget = (i64, i64);

/// Who posts a row's contributions to a ledger. A row keeps one set of
/// contributions per poster, and each set is reconciled on its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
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
