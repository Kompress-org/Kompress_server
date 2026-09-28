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

pub(crate) async fn source_posting(
    tx: &mut Transaction<'_, Postgres>, schema_id: i64, table: i64, row: i64,
) -> Result<Option<(i64, i64, jiff::civil::Date, crate::column_types::money::IsoMoney)>, Status> {
    use sqlx::Row;
    let date_column: Option<String> = sqlx::query_scalar(
        "SELECT tax_point_date_physical_column FROM table_accounting_definitions WHERE schema_id = $1 AND table_definition_id = $2",
    ).bind(schema_id).bind(table).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    let Some(date_column) = date_column else { return Ok(None); };
    let relations = super::relations::resolve_accounting_relations_for_schema_id(tx, schema_id).await?;
    let source = crate::catalog::shared::table_source::load(&mut **tx, table).await?;
    let posting = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT line.id, line.account_ref, line.side, line.amount, source.{date} AS business_date FROM {lines} line
         JOIN {source} source ON source.id = line.source_record_id
         WHERE line.source_table_definition_id = $1 AND line.source_record_id = $2 AND line.deleted = FALSE",
        date = crate::catalog::shared::table_source::quote(&date_column), lines = relations.journal_lines(), source = source.read_sql(),
    ))).bind(table).bind(row).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    let Some(posting) = posting else { return Ok(None); };
    let currency = super::relations::accounting_currency(tx, &relations).await?;
    let amount = crate::column_types::stored_decimal::read(&posting, "amount").map_err(crate::error::internal)?;
    let side: super::posting::AccountSide = posting.try_get::<String, _>("side").map_err(crate::error::internal)?.parse().map_err(Status::data_loss)?;
    let amount = match side { super::posting::AccountSide::Debit => amount, super::posting::AccountSide::Credit => -amount };
    Ok(Some((posting.try_get("id").map_err(crate::error::internal)?, posting.try_get("account_ref").map_err(crate::error::internal)?,
        posting.try_get::<jiff_sqlx::Date, _>("business_date").map_err(crate::error::internal)?.to_jiff(),
        crate::column_types::money::money_from_decimal(amount, &currency).map_err(Status::data_loss)?)))
}
