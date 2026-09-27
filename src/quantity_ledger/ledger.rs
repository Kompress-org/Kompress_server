use rust_decimal::Decimal;
use crate::column_types::money_calculation::ExactDecimalArithmetic;
use crate::column_types::stored_money::{read_money, read_optional_money};
use sqlx::{PgPool, Postgres, Row, Transaction};
use tonic::Status;

use super::model::{
    PostQuantityEntry, QuantityChange, QuantityLedgerEntry, QuantityType, validate_entry,
};
use super::relations::{
    resolve_quantity_ledger_relation, resolve_quantity_ledger_relation_in_transaction,
};

pub async fn post_quantity_entry(
    pool: &PgPool,
    entry: PostQuantityEntry,
) -> Result<QuantityLedgerEntry, Status> {
    let mut tx = pool.begin().await.map_err(|error| {
        crate::error::internal(format!("Failed to start quantity transaction: {error}"))
    })?;
    let posted = post_quantity_entry_in_transaction(&mut tx, entry).await?;

    tx.commit()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to commit quantity entry: {error}")))?;
    Ok(posted)
}

pub(crate) async fn post_quantity_entry_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    entry: PostQuantityEntry,
) -> Result<QuantityLedgerEntry, Status> {
    post_with_inventory_permit(tx, entry, None).await
}

pub(crate) async fn post_inventory_quantity_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    entry: PostQuantityEntry,
    permit: &crate::modules::inventory_valuation::LedgerPermit,
) -> Result<QuantityLedgerEntry, Status> {
    post_with_inventory_permit(tx, entry, Some(permit)).await
}

async fn post_with_inventory_permit(
    tx: &mut Transaction<'_, Postgres>,
    entry: PostQuantityEntry,
    permit: Option<&crate::modules::inventory_valuation::LedgerPermit>,
) -> Result<QuantityLedgerEntry, Status> {
    let entry = validate_entry(entry)?;
    let relation = resolve_quantity_ledger_relation_in_transaction(tx, &entry.profile_name).await?;

    let lock_name = format!("{}\u{1f}{}", relation.profile_name(), entry.name);
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(lock_name)
        .execute(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to lock quantity ledger: {error}")))?;

    let previous = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT quantity_type::SMALLINT AS quantity_type, unit, balance
           FROM {}
           WHERE name = $1
           ORDER BY id DESC
           LIMIT 1"#,
        relation.table()
    )))
    .bind(&entry.name)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load current quantity: {error}")))?;

    let previous_balance = if let Some(previous) = previous {
        let previous_type_code: i16 = previous
            .try_get("quantity_type")
            .map_err(|error| crate::error::internal(format!("Failed to read quantity type: {error}")))?;
        let previous_type = QuantityType::from_code(previous_type_code)?;
        let previous_unit: String = previous
            .try_get("unit")
            .map_err(|error| crate::error::internal(format!("Failed to read quantity unit: {error}")))?;
        if previous_type != entry.quantity_type || previous_unit != entry.unit {
            return Err(Status::failed_precondition(format!(
                "Quantity '{}' already uses type '{:?}' and unit '{}'",
                entry.name, previous_type, previous_unit
            )));
        }
        read_quantity_amount(&previous, "balance", previous_type, &previous_unit)?
    } else {
        Decimal::ZERO
    };

    crate::modules::inventory_valuation::authorize_ledger_change(
        tx, relation.schema_id(), &entry, previous_balance, permit,
    ).await?;

    let (subtract, add) = match entry.change {
        QuantityChange::Add(amount) => (None, Some(amount)),
        QuantityChange::Subtract(amount) => (Some(amount), None),
    };
    let balance = calculate_balance(previous_balance, &entry)?;

    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO {} (name, quantity_type, unit, subtracted_amount, added_amount, balance, schema_id)
           VALUES ($1, $2, $3, $4, $5, $6, $7)
           RETURNING id, name, quantity_type::SMALLINT AS quantity_type, unit, subtracted_amount, added_amount, balance, created_at"#,
        relation.storage()
    )))
    .bind(&entry.name)
    .bind(i32::from(entry.quantity_type.code()))
    .bind(&entry.unit)
    .bind(subtract)
    .bind(add)
    .bind(balance)
    .bind(relation.schema_id())
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to post quantity entry: {error}")))?;
    entry_from_row(relation.profile_name(), &row)
}

fn calculate_balance(previous: Decimal, entry: &PostQuantityEntry) -> Result<Decimal, Status> {
    if entry.quantity_type == QuantityType::Money {
        let previous = crate::column_types::money::money_from_decimal(previous, &entry.unit).map_err(Status::invalid_argument)?;
        let amount = crate::column_types::money::money_from_decimal(entry.change.amount(), &entry.unit).map_err(Status::invalid_argument)?;
        let next = match entry.change {
            QuantityChange::Add(_) => crate::column_types::money::add_money(previous, amount),
            QuantityChange::Subtract(_) => crate::column_types::money::subtract_money(previous, amount),
        }.map_err(Status::out_of_range)?;
        return Ok(*next.amount());
    }
    match entry.change {
        QuantityChange::Add(amount) => previous.exact_add(amount),
        QuantityChange::Subtract(amount) => previous.exact_sub(amount),
    }.ok_or_else(|| Status::out_of_range("Quantity balance cannot be represented exactly"))
}

pub(crate) async fn lock_current_quantity_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    name: &str,
) -> Result<Option<QuantityLedgerEntry>, Status> {
    let relation = resolve_quantity_ledger_relation_in_transaction(tx, profile_name).await?;
    let lock_name = format!("{}\u{1f}{}", relation.profile_name(), name);
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(lock_name).execute(&mut **tx).await.map_err(crate::error::internal)?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT id, name, quantity_type::SMALLINT AS quantity_type, unit, subtracted_amount, added_amount, balance, created_at
         FROM {} WHERE name = $1 ORDER BY id DESC LIMIT 1", relation.table()
    )))
    .bind(name).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    row.as_ref().map(|row| entry_from_row(relation.profile_name(), row)).transpose()
}

pub async fn get_current_quantity(
    pool: &PgPool,
    profile_name: &str,
    name: &str,
) -> Result<QuantityLedgerEntry, Status> {
    if name.is_empty() || name != name.trim() {
        return Err(Status::invalid_argument(
            "Quantity name must be non-empty and cannot have surrounding whitespace",
        ));
    }
    let relation = resolve_quantity_ledger_relation(pool, profile_name).await?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT id, name, quantity_type::SMALLINT AS quantity_type, unit, subtracted_amount, added_amount, balance, created_at
           FROM {}
           WHERE name = $1
           ORDER BY id DESC
           LIMIT 1"#,
        relation.table()
    )))
    .bind(name)
    .fetch_optional(pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load current quantity: {error}")))?
    .ok_or_else(|| Status::not_found(format!("Quantity '{name}' was not found")))?;
    entry_from_row(relation.profile_name(), &row)
}

fn entry_from_row(
    profile_name: &str,
    row: &sqlx::postgres::PgRow,
) -> Result<QuantityLedgerEntry, Status> {
    let stored_type: i16 = row
        .try_get("quantity_type")
        .map_err(|error| crate::error::internal(format!("Failed to read quantity type: {error}")))?;
    let quantity_type = QuantityType::from_code(stored_type)?;
    let unit: String = row.try_get("unit")
        .map_err(|error| crate::error::internal(format!("Failed to read quantity unit: {error}")))?;
    let subtract = read_optional_quantity_amount(row, "subtracted_amount", quantity_type, &unit)?;
    let add = read_optional_quantity_amount(row, "added_amount", quantity_type, &unit)?;
    let balance = read_quantity_amount(row, "balance", quantity_type, &unit)?;
    let entry = QuantityLedgerEntry {
        id: row
            .try_get("id")
            .map_err(|error| crate::error::internal(format!("Failed to read quantity id: {error}")))?,
        profile_name: profile_name.to_string(),
        name: row
            .try_get("name")
            .map_err(|error| crate::error::internal(format!("Failed to read quantity name: {error}")))?,
        quantity_type,
        unit,
        subtract,
        add,
        balance,
        created_at: row
            .try_get::<jiff_sqlx::Timestamp, _>("created_at")
            .map_err(|error| {
                crate::error::internal(format!("Failed to read quantity creation time: {error}"))
            })?
            .to_jiff()
            .to_string(),
    };
    Ok(entry)
}

pub(super) fn read_quantity_amount(row: &sqlx::postgres::PgRow, column: &str, quantity_type: QuantityType, unit: &str) -> Result<Decimal, Status> {
    if quantity_type == QuantityType::Money {
        return read_money(row, column, unit).map(|money| *money.amount());
    }
    crate::column_types::stored_decimal::read(row, column)
        .map_err(|error| crate::error::internal(format!("Failed to read quantity amount: {error}")))
}

fn read_optional_quantity_amount(row: &sqlx::postgres::PgRow, column: &str, quantity_type: QuantityType, unit: &str) -> Result<Option<Decimal>, Status> {
    if quantity_type == QuantityType::Money {
        return read_optional_money(row, column, unit).map(|money| money.map(|money| *money.amount()));
    }
    crate::column_types::stored_decimal::read_optional(row, column)
        .map_err(|error| crate::error::internal(format!("Failed to read optional quantity amount: {error}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[sqlx::test(migrations = false)]
    async fn quantity_storage_validates_money_units_including_null_changes(pool: sqlx::PgPool) {
        let row = sqlx::query("SELECT 1.25::numeric AS balance, NULL::numeric AS change")
            .fetch_one(&pool).await.unwrap();
        assert!(read_quantity_amount(&row, "balance", QuantityType::Money, "kg").is_err());
        assert!(read_optional_quantity_amount(&row, "change", QuantityType::Money, "kg").is_err());
        assert_eq!(read_quantity_amount(&row, "balance", QuantityType::Decimal, "kg").unwrap(), Decimal::new(125, 2));
        assert_eq!(read_quantity_amount(&row, "balance", QuantityType::Money, "EUR").unwrap(), Decimal::new(125, 2));
    }
}
