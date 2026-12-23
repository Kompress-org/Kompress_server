mod calculation;
mod capability;
mod engine;
mod settings;
mod selection;
mod preview;
mod copy;

pub use copy::copy_closing_rules;

pub(crate) use capability::CarryAccountsCapability;
pub use engine::list_carry_accounts;
pub(crate) use engine::{ensure_not_generated, post_close, reverse_on_reopen, touches_source};

use crate::capabilities::contracts::TableGroup;
use sqlx::{Postgres, Transaction};
use tonic::Status;

/// The ways to carry a year forward replace one another.
pub(crate) const TABLE_GROUP: TableGroup = TableGroup::new(
    "carry_accounts",
    "Carry forward",
    &[("sk", "Prenos zostatkov"), ("cs", "Přenos zůstatků"), ("hu", "Átvitel")],
);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mode {
    Basic,
    Exact,
}

pub(crate) async fn mode(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
) -> Result<Option<Mode>, Status> {
    let selected = crate::capabilities::for_schema_on(&mut **tx, schema).await?;
    Ok(if selected.contains("carry_basic") {
        Some(Mode::Basic)
    } else if selected.contains("carry_exact") {
        Some(Mode::Exact)
    } else {
        None
    })
}

/// SQL fragments are included only while a successor selects this implementation.
pub(crate) async fn closing_predicate(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
) -> Result<String, Status> {
    Ok(if touches_source(tx, schema).await? {
        "NOT EXISTS (SELECT 1 FROM carry_account_rows row JOIN carry_account_runs run ON run.id = row.run_id WHERE run.source_schema_id = journal.schema_id AND (row.closing_journal_id = journal.id OR row.closing_reversal_id = journal.id))".into()
    } else {
        "TRUE".into()
    })
}

pub(crate) async fn has_dependents(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    period: i64,
) -> Result<bool, Status> {
    if mode(tx, schema).await?.is_none() && !touches_source(tx, schema).await? {
        return Ok(false);
    }
    sqlx::query_scalar!(r#"SELECT EXISTS (SELECT 1 FROM carry_account_runs WHERE source_period_id = $1 OR target_period_id = $1) AS "exists!""#, period).fetch_one(&mut **tx).await.map_err(crate::error::internal)
}
