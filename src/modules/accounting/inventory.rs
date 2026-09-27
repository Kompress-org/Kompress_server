use sqlx::{Postgres, Transaction};
use tonic::Status;

pub(crate) use super::inventory_posting::{
    InventoryAccountPair, InventoryPeriodPolicy, InventoryPosting, InventoryRecognition,
    post_inventory_changes, resolve_inventory_recognition,
};

pub(crate) async fn valuation_currency(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<String, Status> {
    let relations =
        super::relations::resolve_accounting_relations_for_schema_id(tx, schema_id).await?;
    super::relations::accounting_currency(tx, &relations).await
}

pub(crate) async fn lock_inventory_periods(tx: &mut Transaction<'_, Postgres>, schema_id: i64) -> Result<(), Status> {
    super::periods::lifecycle::lock_schema_periods_shared(tx, schema_id).await
}

pub(crate) async fn coordinate_inventory_accounting(tx: &mut Transaction<'_, Postgres>, schema_id: i64) -> Result<(), Status> {
    lock_inventory_periods(tx, schema_id).await?;
    // A serializable close can establish its snapshot before waiting for the
    // exclusive period lock. Touch the period tuples without changing their
    // contents so its subsequent FOR UPDATE cannot accept that stale snapshot.
    let affected = sqlx::query("UPDATE accounting_periods SET updated_at = updated_at WHERE schema_id = $1")
        .bind(schema_id).execute(&mut **tx).await.map_err(crate::error::internal)?.rows_affected();
    if affected == 0 { return Err(Status::failed_precondition("Configure accounting periods before accepting inventory accounting obligations")); }
    Ok(())
}

pub(crate) async fn validate_inventory_account_pair(
    tx: &mut Transaction<'_, Postgres>, schema_id: i64, pair: InventoryAccountPair, currency: &str,
) -> Result<(), Status> {
    if pair.asset <= 0 || pair.offset <= 0 || pair.asset == pair.offset {
        return Err(Status::invalid_argument("Choose distinct inventory asset and offset accounts"));
    }
    let relations = super::relations::resolve_accounting_relations_for_schema_id(tx, schema_id).await?;
    if super::relations::accounting_currency(tx, &relations).await? != currency {
        return Err(Status::failed_precondition("Inventory and accounting currencies differ"));
    }
    let accounts = super::accounts::tracking::resolve_account_tracking_relation(&mut **tx, relations.profile_name()).await?;
    for id in [pair.asset, pair.offset] {
        let path: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT full_path FROM {} WHERE schema_id = $1 AND id = $2 AND deleted = FALSE AND denomination_currency = $3", accounts.storage(),
        ))).bind(schema_id).bind(id).bind(currency).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
        let path = super::accounts::AccountPath::parse(&path.ok_or_else(|| Status::invalid_argument("Inventory account is not available in this profile and currency"))?)
            .map_err(Status::invalid_argument)?;
        if super::accounts::tracking::resolve_account_path_id(tx, &relations, &path, currency).await? != id {
            return Err(Status::failed_precondition("Inventory account has an ambiguous or inactive source identity"));
        }
    }
    Ok(())
}
