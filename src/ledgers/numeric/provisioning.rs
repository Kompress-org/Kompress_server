use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::catalog::module_tables::exposure::ExposedTable;

use super::relations::QUANTITY_LEDGER_TABLE_NAME;

pub(crate) fn quantity_ledger_declaration() -> ExposedTable {
    ExposedTable::shared(QUANTITY_LEDGER_TABLE_NAME)
        .columns([
            "name",
            "quantity_type",
            "unit",
            "subtracted_amount",
            "added_amount",
            "balance",
        ])
        .display_by("name")
}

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
        &quantity_ledger_declaration(),
    )
    .await?;
    Ok(())
}
