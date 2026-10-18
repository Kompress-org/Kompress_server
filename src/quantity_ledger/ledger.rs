use crate::column_types::stored_money::{read_money, read_optional_money};
use rust_decimal::Decimal;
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

    tx.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to commit quantity entry: {error}"))
    })?;
    Ok(posted)
}

pub(crate) async fn post_quantity_entry_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    entry: PostQuantityEntry,
) -> Result<QuantityLedgerEntry, Status> {
    let entry = validate_entry(entry)?;
    let relation = resolve_quantity_ledger_relation_in_transaction(tx, &entry.profile_name).await?;

    let lock_name = format!("{}\u{1f}{}", relation.profile_name(), entry.name);
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(lock_name)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to lock quantity ledger: {error}"))
        })?;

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
        let previous_type_code: i16 = previous.try_get("quantity_type").map_err(|error| {
            crate::error::internal(format!("Failed to read quantity type: {error}"))
        })?;
        let previous_type = QuantityType::from_code(previous_type_code)?;
        let previous_unit: String = previous.try_get("unit").map_err(|error| {
            crate::error::internal(format!("Failed to read quantity unit: {error}"))
        })?;
        if previous_type != entry.quantity_type || previous_unit != entry.unit {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-7791802b094e",
                &[
                    ("v0", format!("{}", entry.name)),
                    ("v1", format!("{:?}", previous_type)),
                    ("v2", format!("{}", previous_unit)),
                ],
            ));
        }
        read_quantity_amount(&previous, "balance", previous_type, &previous_unit)?
    } else {
        Decimal::ZERO
    };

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
        let previous = crate::column_types::money::money_from_decimal(previous, &entry.unit)
            .map_err(Status::invalid_argument)?;
        let amount =
            crate::column_types::money::money_from_decimal(entry.change.amount(), &entry.unit)
                .map_err(Status::invalid_argument)?;
        let next = match entry.change {
            QuantityChange::Add(_) => previous.add(amount),
            QuantityChange::Subtract(_) => {
                previous.sub(amount)
            }
        }
        .map_err(crate::error::money)?;
        return Ok(*next.amount());
    }
    match entry.change {
        QuantityChange::Add(amount) => exact_quantity_add(previous, amount),
        QuantityChange::Subtract(amount) => exact_quantity_add(previous, -amount),
    }
    .ok_or_else(|| crate::i18n::status(tonic::Code::OutOfRange, "server-75167732b564"))
}

pub(crate) fn exact_quantity_add(left: Decimal, right: Decimal) -> Option<Decimal> {
    use num_bigint::BigInt;

    let result = left.checked_add(right)?;
    let scale = left.scale().max(right.scale()).max(result.scale());
    let coefficient = |value: Decimal| {
        BigInt::from(value.mantissa()) * BigInt::from(10).pow(scale - value.scale())
    };
    (coefficient(left) + coefficient(right) == coefficient(result)).then_some(result)
}

pub(crate) async fn read_current_quantity_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    name: &str,
) -> Result<Option<QuantityLedgerEntry>, Status> {
    let relation = resolve_quantity_ledger_relation_in_transaction(tx, profile_name).await?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT id, name, quantity_type::SMALLINT AS quantity_type, unit, subtracted_amount, added_amount, balance, created_at
         FROM {} WHERE name = $1 ORDER BY id DESC LIMIT 1", relation.table()
    )))
    .bind(name).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    row.as_ref()
        .map(|row| entry_from_row(relation.profile_name(), row))
        .transpose()
}

pub async fn get_current_quantity(
    pool: &PgPool,
    profile_name: &str,
    name: &str,
) -> Result<QuantityLedgerEntry, Status> {
    if name.is_empty() || name != name.trim() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d8ca2d39e605",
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
    .ok_or_else(|| crate::i18n::status_args(tonic::Code::NotFound, "server-template-b59b6fb95861", &[("v0", format!("{}", name))]))?;
    entry_from_row(relation.profile_name(), &row)
}

fn entry_from_row(
    profile_name: &str,
    row: &sqlx::postgres::PgRow,
) -> Result<QuantityLedgerEntry, Status> {
    let stored_type: i16 = row.try_get("quantity_type").map_err(|error| {
        crate::error::internal(format!("Failed to read quantity type: {error}"))
    })?;
    let quantity_type = QuantityType::from_code(stored_type)?;
    let unit: String = row.try_get("unit").map_err(|error| {
        crate::error::internal(format!("Failed to read quantity unit: {error}"))
    })?;
    let subtract = read_optional_quantity_amount(row, "subtracted_amount", quantity_type, &unit)?;
    let add = read_optional_quantity_amount(row, "added_amount", quantity_type, &unit)?;
    let balance = read_quantity_amount(row, "balance", quantity_type, &unit)?;
    let entry = QuantityLedgerEntry {
        id: row.try_get("id").map_err(|error| {
            crate::error::internal(format!("Failed to read quantity id: {error}"))
        })?,
        profile_name: profile_name.to_string(),
        name: row.try_get("name").map_err(|error| {
            crate::error::internal(format!("Failed to read quantity name: {error}"))
        })?,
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

pub(super) fn read_quantity_amount(
    row: &sqlx::postgres::PgRow,
    column: &str,
    quantity_type: QuantityType,
    unit: &str,
) -> Result<Decimal, Status> {
    if quantity_type == QuantityType::Money {
        return read_money(row, column, unit).map(|money| *money.amount());
    }
    crate::column_types::stored_decimal::read(row, column)
        .map_err(|error| crate::error::internal(format!("Failed to read quantity amount: {error}")))
}

fn read_optional_quantity_amount(
    row: &sqlx::postgres::PgRow,
    column: &str,
    quantity_type: QuantityType,
    unit: &str,
) -> Result<Option<Decimal>, Status> {
    if quantity_type == QuantityType::Money {
        return read_optional_money(row, column, unit)
            .map(|money| money.map(|money| *money.amount()));
    }
    crate::column_types::stored_decimal::read_optional(row, column).map_err(|error| {
        crate::error::internal(format!("Failed to read optional quantity amount: {error}"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quantity_addition_rejects_silent_decimal_rounding() {
        use rust_decimal_macros::dec;

        let large = dec!(792281625142643375935439503.35);
        let small = dec!(0.01);
        assert!(exact_quantity_add(large, small).is_none());
        assert!(exact_quantity_add(small, large).is_none());
        assert!(exact_quantity_add(-large, -small).is_none());
        assert_eq!(exact_quantity_add(large, -large), Some(Decimal::ZERO));
        assert_eq!(exact_quantity_add(dec!(0.125), dec!(-0.025)), Some(dec!(0.100)));
        assert_eq!(exact_quantity_add(Decimal::MAX, Decimal::ONE), None);
    }

    #[sqlx::test(migrations = false)]
    async fn quantity_storage_validates_money_units_including_null_changes(pool: sqlx::PgPool) {
        let row = sqlx::query("SELECT 1.25::numeric AS balance, NULL::numeric AS change")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(read_quantity_amount(&row, "balance", QuantityType::Money, "kg").is_err());
        assert!(read_optional_quantity_amount(&row, "change", QuantityType::Money, "kg").is_err());
        assert_eq!(
            read_quantity_amount(&row, "balance", QuantityType::Decimal, "kg").unwrap(),
            Decimal::new(125, 2)
        );
        assert_eq!(
            read_quantity_amount(&row, "balance", QuantityType::Money, "EUR").unwrap(),
            Decimal::new(125, 2)
        );
    }
}

pub(crate) async fn contains_record_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    id: i64,
) -> Result<bool, Status> {
    let relation = resolve_quantity_ledger_relation_in_transaction(tx, profile_name).await?;
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM {} WHERE id = $1)",
        relation.table()
    )))
    .bind(id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)
}
