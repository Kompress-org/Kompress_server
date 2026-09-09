use sqlx::{Postgres, Transaction};
use tonic::Status;

pub async fn provision_accounts_system_table(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile_name: &str,
) -> Result<(), Status> {
    crate::modules::accounting::tables::register(tx, schema_id, profile_name).await?;
    crate::modules::accounting::periods::revaluation_setup::provision(tx, schema_id, profile_name).await
}
