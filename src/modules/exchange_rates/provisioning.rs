use sqlx::{Postgres, Transaction};
use tonic::Status;

pub(super) async fn ensure(tx: &mut Transaction<'_, Postgres>) -> Result<(), Status> {
    if installed(tx).await? {
        return Ok(());
    }
    sqlx::query("LOCK TABLE table_definitions IN SHARE ROW EXCLUSIVE MODE")
        .execute(&mut **tx)
        .await
        .map_err(db)?;
    if installed(tx).await? {
        return Ok(());
    }
    sqlx::raw_sql(include_str!("../../../migrations/modules/exchange_rates/profile_sources.sql"))
        .execute(&mut **tx)
        .await
        .map_err(db)?;
    sqlx::raw_sql(include_str!("../../../migrations/modules/exchange_rates/reference_rates.sql"))
        .execute(&mut **tx)
        .await
        .map_err(db)?;
    Ok(())
}

pub(super) async fn installed(tx: &mut Transaction<'_, Postgres>) -> Result<bool, Status> {
    sqlx::query_scalar("SELECT to_regclass('exchange_rate_import_batches') IS NOT NULL")
        .fetch_one(&mut **tx)
        .await
        .map_err(db)
}

fn db(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Exchange-rate module provisioning failed: {error}"))
}
