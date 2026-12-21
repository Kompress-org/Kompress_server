//! A schema change can re-post a whole column outside a record save.
//! Use the ordinary dependency scheduler for all its balance changes.
use std::collections::BTreeSet;

use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::TouchedTarget;
use crate::tables_data::operations::dependents::Pending;

pub(crate) async fn recompute_targets(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    touched: &BTreeSet<TouchedTarget>,
) -> Result<(), Status> {
    let mut pending = Pending::default();
    pending.balances(touched.clone());
    Box::pin(pending.finish(tx, profile_name, None, None)).await?;
    Ok(())
}
