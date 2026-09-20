use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::catalog::module_tables::exposure::ExposedTable;

use super::relations::QUANTITY_LEDGER_TABLE_NAME;

pub async fn provision_quantity_ledger_system_table(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile_name: &str,
) -> Result<(), Status> {
    crate::catalog::module_tables::registration::register_exposed(
        tx,
        "core",
        schema_id,
        profile_name,
        &ExposedTable::shared(QUANTITY_LEDGER_TABLE_NAME)
            .columns(["name", "type", "unit", "sub", "add", "balance"])
            .display_by("name"),
    ).await?;
    Ok(())
}
