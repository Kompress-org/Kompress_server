pub(crate) mod boolean;
pub(crate) mod enumeration;
pub mod numeric;
pub(crate) mod posting;
pub(crate) mod refresh;
#[cfg(test)]
mod posting_tests;

use std::collections::BTreeSet;

use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::steel::builtins::functions::ScriptLedgerEffects;

/// A `(target_table_definition_id, target_row_id)` pair whose ledger column
/// changed during a write, used to recompute derived columns on that row.
pub(crate) type TouchedTarget = (i64, i64);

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

/// Posts what a stored row and its scripts say now. What it posted before is replaced,
/// so an unchanged value changes nothing. `effects` names every script of the row.
pub(crate) async fn reconcile_row(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    table: i64,
    id: i64,
    revision: i64,
    row: &PhysicalRow<Cell>,
    effects: &[(i64, ScriptLedgerEffects)],
    postings: &[posting::LedgerPosting],
    touched: &mut BTreeSet<TouchedTarget>,
) -> Result<(), Status> {
    for (script, effects) in effects {
        let origin = ContributionOrigin::Script(*script);
        numeric::reconcile_effects(tx, profile, table, id, revision, origin, row, &effects.quantity, touched).await?;
        boolean::reconcile_effects(tx, profile, table, id, origin, row, &effects.boolean, touched).await?;
        enumeration::reconcile_effects(tx, profile, table, id, origin, row, &effects.enumeration, touched).await?;
    }
    posting::reconcile(tx, profile, table, id, revision, row, postings, touched).await
}
