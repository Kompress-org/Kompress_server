pub(crate) mod boolean;
pub(crate) mod enumeration;
pub mod numeric;
pub(crate) mod posting;
#[cfg(test)]
mod posting_tests;

/// A posting target, including corrections that left its balance unchanged.
pub(crate) type TouchedTarget = (i64, i64);

/// Review every contribution, but wake readers only if the projection moved.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Balance {
    pub(crate) target: TouchedTarget,
    pub(crate) changed: Option<String>,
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
