mod contribution;
pub(crate) mod ledger;
mod model;
mod provisioning;
mod relations;

pub(crate) use contribution::{reconcile_script_effects, reverse_row_effects, Reconciliation};
pub use ledger::{get_current_quantity, post_quantity_entry};
pub use model::{PostQuantityEntry, QuantityChange, QuantityLedgerEntry, QuantityType};
pub use provisioning::provision_quantity_ledger_system_table;
pub use relations::QUANTITY_LEDGER_TABLE_NAME;


pub(crate) async fn has_source_contribution(
    connection: &mut sqlx::PgConnection, table: i64, row: i64, header: Option<(i64, i64)>,
) -> Result<bool, tonic::Status> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM quantity_ledger_script_contributions
         WHERE signed_amount <> 0 AND ((source_table_definition_id = $1 AND source_row_id = $2)
            OR (source_table_definition_id = $3 AND source_row_id = $4)))",
    ).bind(table).bind(row).bind(header.map(|value| value.0)).bind(header.map(|value| value.1))
        .fetch_one(connection).await.map_err(crate::error::internal)
}


pub(crate) async fn read_column_quantity(
    connection: &mut sqlx::PgConnection, table: i64, row: i64, physical: &str,
) -> Result<rust_decimal::Decimal, tonic::Status> {
    let source = crate::tables_data::read_source_record(connection, table, row,
        &[(physical.to_owned(), crate::tables_data::SourceFieldKind::Text)]).await?;
    if source.deleted { return Err(tonic::Status::failed_precondition("ERP quantity record is deleted")); }
    match source.fields.get(physical).and_then(|value| value.as_ref()) {
        Some(crate::tables_data::SourceFieldValue::Text(value)) => value.parse::<rust_decimal::Decimal>()
            .map_err(|_| tonic::Status::data_loss("ERP quantity column is not an exact decimal")),
        _ => Err(tonic::Status::failed_precondition("ERP quantity column has no quantity")),
    }
}
