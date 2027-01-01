mod contribution;
#[cfg(test)]
mod legacy_oracle;
pub(crate) mod ledger;
mod model;
mod provisioning;
mod relations;

pub(crate) use contribution::{reconcile_effects, reverse_row_effects};
pub use ledger::{
    ColumnLedgerEntry, get_column_ledger_entry, get_current_money, get_current_quantity,
    post_money_entry, post_quantity_entry,
};
pub use model::{
    LedgerSource, MoneyChange, MoneyEntry, MoneyLedgerEntry, QuantityChange, QuantityEntry, QuantityKind,
    QuantityLedgerEntry,
};
pub use provisioning::provision_quantity_ledger_system_table;
pub(crate) use provisioning::quantity_ledger_declaration;
pub use relations::QUANTITY_LEDGER_TABLE_NAME;
pub(crate) use relations::resolve_quantity_ledger_relation_in_transaction;

/// Validate a combined operation before publishing its result. The deferred
/// trigger also covers callers that commit without an explicit validation.
pub(crate) async fn require_final_balances(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<(), tonic::Status> {
    sqlx::query("SET CONSTRAINTS quantity_ledger_nonnegative IMMEDIATE")
        .execute(&mut **tx)
        .await
        .map_err(crate::error::database)?;
    sqlx::query("SET CONSTRAINTS quantity_ledger_nonnegative DEFERRED")
        .execute(&mut **tx)
        .await
        .map_err(crate::error::database)?;
    Ok(())
}

pub(crate) fn column_ledger_name(table_id: i64, row_id: i64, physical: &str) -> String {
    format!("column:{table_id}:{row_id}:{physical}")
}

pub(crate) async fn has_source_contribution(
    connection: &mut sqlx::PgConnection,
    table: i64,
    row: i64,
    header: Option<(i64, i64)>,
) -> Result<bool, tonic::Status> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM quantity_ledger_contributions
         WHERE signed_amount <> 0 AND ((source_table_definition_id = $1 AND source_row_id = $2)
            OR (source_table_definition_id = $3 AND source_row_id = $4)))",
    )
    .bind(table)
    .bind(row)
    .bind(header.map(|value| value.0))
    .bind(header.map(|value| value.1))
    .fetch_one(connection)
    .await
    .map_err(crate::error::internal)
}

pub(crate) async fn read_column_quantity(
    connection: &mut sqlx::PgConnection,
    table: i64,
    row: i64,
    physical: &str,
) -> Result<rust_decimal::Decimal, tonic::Status> {
    let source = crate::tables_data::read_source_record(
        connection,
        table,
        row,
        &[(
            physical.to_owned(),
            crate::tables_data::SourceFieldKind::Text,
        )],
    )
    .await?;
    if source.deleted {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-9fd825e876b5",
        ));
    }
    match source.fields.get(physical).and_then(|value| value.as_ref()) {
        Some(crate::tables_data::SourceFieldValue::Text(value)) => {
            crate::column_types::money::parse_decimal_exact(value)
                .map_err(|_| crate::i18n::status(tonic::Code::DataLoss, "server-186d41addc8e"))
        }
        _ => Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-6a051de8e9ba",
        )),
    }
}
