use crate::tables_data::write_transaction;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::column_types::money::IsoMoney;
use crate::column_types::stored_money::{read_money, read_optional_money};
use rust_decimal::Decimal;
use sqlx::{PgPool, Postgres, Row, Transaction};
use tonic::Status;

use super::model::{
    LedgerSource, MoneyChange, MoneyEntry, MoneyLedgerEntry, QuantityChange, QuantityEntry,
    QuantityLedgerEntry, QuantityType, validate_money, validate_names, validate_quantity,
};
use super::relations::{
    resolve_quantity_ledger_relation, resolve_quantity_ledger_relation_in_transaction,
};

trait LedgerValue: Copy {
    fn storage_amount(self) -> Decimal;
    fn zero(self) -> Self;
    fn plus(self, other: Self) -> Result<Self, Status>;
    fn minus(self, other: Self) -> Result<Self, Status>;
    /// Whether rows of this stored type belong to this ledger.
    fn accepts(quantity_type: QuantityType) -> bool;
    fn read(row: &sqlx::postgres::PgRow, column: &str, unit: &str) -> Result<Self, Status>;
    fn read_optional(
        row: &sqlx::postgres::PgRow,
        column: &str,
        unit: &str,
    ) -> Result<Option<Self>, Status>;
}

impl LedgerValue for Decimal {
    fn storage_amount(self) -> Decimal {
        self
    }

    fn zero(self) -> Self {
        Decimal::ZERO
    }

    fn plus(self, other: Self) -> Result<Self, Status> {
        exact_quantity_add(self, other).ok_or_else(|| {
            crate::i18n::status(tonic::Code::OutOfRange, "server-75167732b564")
        })
    }

    fn minus(self, other: Self) -> Result<Self, Status> {
        self.plus(-other)
    }

    fn accepts(quantity_type: QuantityType) -> bool {
        quantity_type.kind().is_some()
    }

    fn read(row: &sqlx::postgres::PgRow, column: &str, _unit: &str) -> Result<Self, Status> {
        crate::column_types::stored_decimal::read(row, column).map_err(crate::error::internal)
    }

    fn read_optional(
        row: &sqlx::postgres::PgRow,
        column: &str,
        _unit: &str,
    ) -> Result<Option<Self>, Status> {
        crate::column_types::stored_decimal::read_optional(row, column)
            .map_err(crate::error::internal)
    }
}

impl LedgerValue for IsoMoney {
    fn storage_amount(self) -> Decimal {
        *self.amount()
    }

    fn zero(self) -> Self {
        IsoMoney::from_decimal(Decimal::ZERO, self.currency())
    }

    fn plus(self, other: Self) -> Result<Self, Status> {
        self.add(other).map_err(crate::error::money)
    }

    fn minus(self, other: Self) -> Result<Self, Status> {
        self.sub(other).map_err(crate::error::money)
    }

    fn accepts(quantity_type: QuantityType) -> bool {
        quantity_type == QuantityType::Money
    }

    fn read(row: &sqlx::postgres::PgRow, column: &str, unit: &str) -> Result<Self, Status> {
        read_money(row, column, unit)
    }

    fn read_optional(
        row: &sqlx::postgres::PgRow,
        column: &str,
        unit: &str,
    ) -> Result<Option<Self>, Status> {
        read_optional_money(row, column, unit)
    }
}

#[derive(Clone, Copy)]
enum LedgerChange<A> {
    Add(A),
    Subtract(A),
}

impl<A: Copy> LedgerChange<A> {
    fn amount(self) -> A {
        match self {
            Self::Add(amount) | Self::Subtract(amount) => amount,
        }
    }
}

#[derive(Clone)]
struct LedgerPost<A> {
    corrects_entry_id: Option<i64>,
    source: Option<LedgerSource>,
    profile_name: String,
    name: String,
    quantity_type: QuantityType,
    unit: String,
    change: LedgerChange<A>,
}

struct LedgerRow<A> {
    corrects_entry_id: Option<i64>,
    source: Option<LedgerSource>,
    id: i64,
    profile_name: String,
    name: String,
    quantity_type: QuantityType,
    unit: String,
    subtract: Option<A>,
    add: Option<A>,
    balance: A,
    created_at: jiff::Timestamp,
}

impl TryFrom<LedgerRow<Decimal>> for QuantityLedgerEntry {
    type Error = Status;

    fn try_from(row: LedgerRow<Decimal>) -> Result<Self, Status> {
        Ok(Self {
            corrects_entry_id: row.corrects_entry_id,
            source: row.source,
            id: row.id,
            profile_name: row.profile_name,
            name: row.name,
            kind: row.quantity_type.kind().ok_or_else(|| {
                crate::error::internal("A money ledger row was read as a quantity")
            })?,
            unit: row.unit,
            subtract: row.subtract,
            add: row.add,
            balance: row.balance,
            created_at: row.created_at,
        })
    }
}

impl From<LedgerRow<IsoMoney>> for MoneyLedgerEntry {
    fn from(row: LedgerRow<IsoMoney>) -> Self {
        Self {
            corrects_entry_id: row.corrects_entry_id,
            source: row.source,
            id: row.id,
            profile_name: row.profile_name,
            name: row.name,
            subtract: row.subtract,
            add: row.add,
            balance: row.balance,
            created_at: row.created_at,
        }
    }
}

fn quantity_post(entry: QuantityEntry) -> Result<LedgerPost<Decimal>, Status> {
    validate_names(&entry.profile_name, &entry.name, &entry.unit)?;
    validate_quantity(entry.change.amount(), entry.kind)?;
    Ok(LedgerPost {
        corrects_entry_id: entry.corrects_entry_id,
        source: entry.source,
        profile_name: entry.profile_name,
        name: entry.name,
        quantity_type: QuantityType::from_code(entry.kind.code())?,
        unit: entry.unit,
        change: match entry.change {
            QuantityChange::Add(amount) => LedgerChange::Add(amount),
            QuantityChange::Subtract(amount) => LedgerChange::Subtract(amount),
        },
    })
}

fn money_post(entry: MoneyEntry) -> Result<LedgerPost<IsoMoney>, Status> {
    let amount = entry.change.amount();
    let unit = amount.currency().iso_alpha_code.to_string();
    validate_names(&entry.profile_name, &entry.name, &unit)?;
    validate_money(amount)?;
    Ok(LedgerPost {
        corrects_entry_id: entry.corrects_entry_id,
        source: entry.source,
        profile_name: entry.profile_name,
        name: entry.name,
        quantity_type: QuantityType::Money,
        unit,
        change: match entry.change {
            MoneyChange::Add(amount) => LedgerChange::Add(amount),
            MoneyChange::Subtract(amount) => LedgerChange::Subtract(amount),
        },
    })
}

pub async fn post_quantity_entry(
    pool: &PgPool,
    entry: QuantityEntry,
) -> Result<QuantityLedgerEntry, Status> {
    post(pool, quantity_post(entry)?).await?.try_into()
}

pub async fn post_money_entry(
    pool: &PgPool,
    entry: MoneyEntry,
) -> Result<MoneyLedgerEntry, Status> {
    Ok(post(pool, money_post(entry)?).await?.into())
}

pub(crate) async fn post_quantity_entry_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    entry: QuantityEntry,
) -> Result<QuantityLedgerEntry, Status> {
    post_in_transaction(tx, quantity_post(entry)?).await?.try_into()
}

pub(crate) async fn post_money_entry_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    entry: MoneyEntry,
) -> Result<MoneyLedgerEntry, Status> {
    Ok(post_in_transaction(tx, money_post(entry)?).await?.into())
}

async fn post<A: LedgerValue>(
    pool: &PgPool,
    entry: LedgerPost<A>,
) -> Result<LedgerRow<A>, Status> {
    write_transaction::retry(|| async {
        let mut tx = write_transaction::begin(pool).await?;
        let posted = post_in_transaction(&mut tx, entry.clone()).await?;
        write_transaction::commit(tx, None).await?;
        Ok(posted)
    }).await
}

async fn post_in_transaction<A: LedgerValue>(
    tx: &mut Transaction<'_, Postgres>,
    entry: LedgerPost<A>,
) -> Result<LedgerRow<A>, Status> {
    let relation = resolve_quantity_ledger_relation_in_transaction(tx, &entry.profile_name).await?;

    let lock_name = format!("{}\u{1f}{}", relation.profile_name(), entry.name);
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(lock_name)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to lock quantity ledger: {error}"))
        })?;

    if let Some(id) = entry.corrects_entry_id {
        let valid: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM {} WHERE id = $1 AND name = $2 AND corrects_entry_id IS NULL)",
            relation.table()
        )))
        .bind(id)
        .bind(&entry.name)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if !valid {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-quantity-ledger-invalid-correction",
            ));
        }
    }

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
        A::read(&previous, "balance", &previous_unit)?
    } else {
        entry.change.amount().zero()
    };

    let (subtract, add, balance) = apply_change(previous_balance, entry.change)?;

    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO {} (name, quantity_type, unit, subtracted_amount, added_amount, balance, schema_id, corrects_entry_id,
            source_table_definition_id, source_row_id, source_row_revision, source_script_id, source_effect_index)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
           RETURNING id, corrects_entry_id, source_table_definition_id, source_row_id, source_row_revision, source_script_id, source_effect_index,
                name, quantity_type::SMALLINT AS quantity_type, unit, subtracted_amount, added_amount, balance, created_at"#,
        relation.storage()
    )))
    .bind(&entry.name)
    .bind(i32::from(entry.quantity_type.code()))
    .bind(&entry.unit)
    .bind(subtract.map(A::storage_amount))
    .bind(add.map(A::storage_amount))
    .bind(balance.storage_amount())
    .bind(relation.schema_id())
    .bind(entry.corrects_entry_id)
    .bind(entry.source.as_ref().map(|source| source.table_definition_id))
    .bind(entry.source.as_ref().map(|source| source.row_id))
    .bind(entry.source.as_ref().map(|source| source.row_revision))
    .bind(entry.source.as_ref().and_then(|source| source.script_id))
    .bind(entry.source.as_ref().and_then(|source| source.effect_index))
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::database_with("Failed to post quantity entry"))?;
    entry_from_row::<A>(relation.profile_name(), &row)
}

/// What a posting writes: the subtracted amount, the added amount and the new
/// balance.
fn apply_change<A: LedgerValue>(
    previous: A,
    change: LedgerChange<A>,
) -> Result<(Option<A>, Option<A>, A), Status> {
    match change {
        LedgerChange::Add(amount) => Ok((None, Some(amount), previous.plus(amount)?)),
        LedgerChange::Subtract(amount) => Ok((Some(amount), None, previous.minus(amount)?)),
    }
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
    read_current_in_transaction::<Decimal>(tx, profile_name, name)
        .await?
        .map(TryInto::try_into)
        .transpose()
}

pub(crate) async fn read_current_money_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    name: &str,
) -> Result<Option<MoneyLedgerEntry>, Status> {
    Ok(read_current_in_transaction::<IsoMoney>(tx, profile_name, name)
        .await?
        .map(Into::into))
}

pub async fn get_current_quantity(
    pool: &PgPool,
    profile_name: &str,
    name: &str,
) -> Result<QuantityLedgerEntry, Status> {
    get_current::<Decimal>(pool, profile_name, name)
        .await?
        .try_into()
}

pub async fn get_current_money(
    pool: &PgPool,
    profile_name: &str,
    name: &str,
) -> Result<MoneyLedgerEntry, Status> {
    Ok(get_current::<IsoMoney>(pool, profile_name, name)
        .await?
        .into())
}

/// The caller holds the saved row FOR UPDATE. Column postings lock that same
/// row before appending and projecting, so a separate statement after the lock
/// sees the movements included in the projection even at READ COMMITTED.
pub(crate) async fn column_entry_ids(
    conn: &mut sqlx::PgConnection,
    schema_id: i64,
    table_id: i64,
    row_id: i64,
    balances: &PhysicalRow<Cell>,
) -> Result<std::collections::BTreeMap<String, Option<i64>>, Status> {
    let columns = balances.iter().collect::<Vec<_>>();
    let names = columns
        .iter()
        .map(|(physical, _)| super::column_ledger_name(table_id, row_id, physical))
        .collect::<Vec<_>>();
    // Take the last entry first, then verify its balance. Earlier entries
    // with an equal balance and the original entries of corrections are stale.
    let heads = sqlx::query(
        "SELECT latest.id, latest.quantity_type::SMALLINT AS quantity_type, latest.unit, latest.balance,
                decision.manual_amount, decision.currency
         FROM UNNEST($2::TEXT[], $3::TEXT[]) WITH ORDINALITY AS stream(name, physical, pos)
         LEFT JOIN table_row_value_overrides choice ON choice.table_definition_id = $4
            AND choice.row_id = $5 AND choice.target_column = stream.physical
         LEFT JOIN table_row_ledger_decisions decision ON decision.id = choice.ledger_decision_id
         LEFT JOIN LATERAL (
             SELECT id, quantity_type, unit, balance FROM quantity_ledger entry
             WHERE entry.schema_id = $1 AND entry.name = stream.name ORDER BY id DESC LIMIT 1
         ) latest ON TRUE
         ORDER BY stream.pos",
    )
    .bind(schema_id)
    .bind(names)
    .bind(columns.iter().map(|(physical, _)| physical.as_str()).collect::<Vec<_>>())
    .bind(table_id).bind(row_id)
    .fetch_all(conn)
    .await
    .map_err(crate::error::internal)?;
    let mut ids = std::collections::BTreeMap::new();
    for ((physical, value), head) in columns.into_iter().zip(heads) {
        let id: Option<i64> = head.try_get("id").map_err(crate::error::internal)?;
        let matches = match value {
            Cell::Money(money) if head.try_get::<Option<String>, _>("currency").map_err(crate::error::internal)?.is_some() => {
                let code = money.currency().iso_alpha_code;
                let manual = crate::column_types::stored_money::read_money_in_currency(
                    &head, "manual_amount", "currency", code,
                )?;
                let automatic = match id {
                    Some(_) => read_money(&head, "balance", code)?,
                    None => manual.zero(),
                };
                manual == *money && matches_projection(&head, QuantityType::Money, code, automatic)?
            }
            Cell::Money(money) => matches_projection(
                &head, QuantityType::Money, money.currency().iso_alpha_code, *money,
            )?,
            Cell::Integer(count) => {
                matches_projection(&head, QuantityType::Integer, "unit", Decimal::from(*count))?
            }
            Cell::Decimal(amount) => matches_projection(&head, QuantityType::Decimal, "unit", *amount)?,
            _ => false,
        };
        if !matches {
            return Err(crate::error::data_loss(format!(
                "Ledger balance disagrees with saved column {table_id}/{row_id}/{physical}"
            )));
        }
        ids.insert(physical.clone(), id);
    }
    Ok(ids)
}

fn matches_projection<A: LedgerValue + PartialEq>(
    head: &sqlx::postgres::PgRow,
    kind: QuantityType,
    unit: &str,
    projected: A,
) -> Result<bool, Status> {
    let code: Option<i16> = head.try_get("quantity_type").map_err(crate::error::internal)?;
    let Some(code) = code else {
        return Ok(projected == projected.zero());
    };
    Ok(QuantityType::from_code(code)? == kind
        && head.try_get::<&str, _>("unit").map_err(crate::error::internal)? == unit
        && A::read(head, "balance", unit)? == projected)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ColumnLedgerEntry {
    Quantity(QuantityLedgerEntry),
    Money(MoneyLedgerEntry),
}

/// Resolve an exact saved movement, scoped to its owner and column stream.
pub async fn get_column_ledger_entry(
    conn: &mut sqlx::PgConnection,
    schema_id: i64,
    table_id: i64,
    row_id: i64,
    physical: &str,
    entry_id: i64,
) -> Result<ColumnLedgerEntry, Status> {
    let row = sqlx::query(
        "SELECT profile.name AS profile_name, entry.id, entry.corrects_entry_id,
                entry.source_table_definition_id, entry.source_row_id, entry.source_row_revision,
                entry.source_script_id, entry.source_effect_index, entry.name,
                entry.quantity_type::SMALLINT AS quantity_type, entry.unit,
                entry.subtracted_amount, entry.added_amount, entry.balance, entry.created_at
         FROM quantity_ledger entry
         JOIN schemas profile ON profile.id = entry.schema_id
         JOIN active_table_definitions owner ON owner.schema_id = entry.schema_id AND owner.id = $2
         WHERE entry.schema_id = $1 AND entry.name = $3 AND entry.id = $4",
    )
    .bind(schema_id)
    .bind(table_id)
    .bind(super::column_ledger_name(table_id, row_id, physical))
    .bind(entry_id)
    .fetch_optional(conn)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-60de363f3674"))?;
    let profile: &str = row.try_get("profile_name").map_err(crate::error::internal)?;
    let code = row.try_get("quantity_type").map_err(crate::error::internal)?;
    Ok(match QuantityType::from_code(code)? {
        QuantityType::Money => ColumnLedgerEntry::Money(entry_from_row::<IsoMoney>(profile, &row)?.into()),
        QuantityType::Integer | QuantityType::Decimal => {
            ColumnLedgerEntry::Quantity(entry_from_row::<Decimal>(profile, &row)?.try_into()?)
        }
    })
}

async fn read_current_in_transaction<A: LedgerValue>(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    name: &str,
) -> Result<Option<LedgerRow<A>>, Status> {
    let relation = resolve_quantity_ledger_relation_in_transaction(tx, profile_name).await?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT id, corrects_entry_id, source_table_definition_id, source_row_id, source_row_revision, source_script_id, source_effect_index,
                name, quantity_type::SMALLINT AS quantity_type, unit, subtracted_amount, added_amount, balance, created_at
         FROM {} WHERE name = $1 ORDER BY id DESC LIMIT 1", relation.table()
    )))
    .bind(name).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    row.as_ref()
        .map(|row| entry_from_row::<A>(relation.profile_name(), row))
        .transpose()
}

async fn get_current<A: LedgerValue>(
    pool: &PgPool,
    profile_name: &str,
    name: &str,
) -> Result<LedgerRow<A>, Status> {
    if name.is_empty() || name != name.trim() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d8ca2d39e605",
        ));
    }
    let relation = resolve_quantity_ledger_relation(pool, profile_name).await?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT id, corrects_entry_id, source_table_definition_id, source_row_id, source_row_revision, source_script_id, source_effect_index,
                name, quantity_type::SMALLINT AS quantity_type, unit, subtracted_amount, added_amount, balance, created_at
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
    entry_from_row::<A>(relation.profile_name(), &row)
}

fn entry_from_row<A: LedgerValue>(
    profile_name: &str,
    row: &sqlx::postgres::PgRow,
) -> Result<LedgerRow<A>, Status> {
    let stored_type: i16 = row.try_get("quantity_type").map_err(|error| {
        crate::error::internal(format!("Failed to read quantity type: {error}"))
    })?;
    let quantity_type = QuantityType::from_code(stored_type)?;
    let unit: String = row.try_get("unit").map_err(|error| {
        crate::error::internal(format!("Failed to read quantity unit: {error}"))
    })?;
    let name: String = row.try_get("name").map_err(|error| {
        crate::error::internal(format!("Failed to read quantity name: {error}"))
    })?;
    if !A::accepts(quantity_type) {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-7791802b094e",
            &[
                ("v0", name),
                ("v1", format!("{:?}", quantity_type)),
                ("v2", unit),
            ],
        ));
    }
    let subtract = A::read_optional(row, "subtracted_amount", &unit)?;
    let add = A::read_optional(row, "added_amount", &unit)?;
    let balance = A::read(row, "balance", &unit)?;
    let source = match row.try_get::<Option<i64>, _>("source_table_definition_id")
        .map_err(crate::error::internal)?
    {
        Some(table_definition_id) => Some(LedgerSource {
            table_definition_id,
            row_id: row.try_get("source_row_id").map_err(crate::error::internal)?,
            row_revision: row.try_get("source_row_revision").map_err(crate::error::internal)?,
            script_id: row.try_get("source_script_id").map_err(crate::error::internal)?,
            effect_index: row.try_get("source_effect_index").map_err(crate::error::internal)?,
        }),
        None => None,
    };
    let entry = LedgerRow {
        source,
        corrects_entry_id: row.try_get("corrects_entry_id").map_err(crate::error::internal)?,
        id: row.try_get("id").map_err(|error| {
            crate::error::internal(format!("Failed to read quantity id: {error}"))
        })?,
        profile_name: profile_name.to_string(),
        name,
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
            .to_jiff(),
    };
    Ok(entry)
}

#[cfg(test)]
#[path = "ledger_parity_tests.rs"]
mod parity_tests;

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
    async fn typed_storage_rejects_wrong_ledger_and_invalid_currency(pool: sqlx::PgPool) {
        let row = sqlx::query("SELECT 1.25::numeric AS balance, NULL::numeric AS change")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(IsoMoney::read(&row, "balance", "kg").is_err());
        assert!(IsoMoney::read_optional(&row, "change", "kg").is_err());
        assert!(!IsoMoney::accepts(QuantityType::Decimal));
        assert!(!Decimal::accepts(QuantityType::Money));
        assert!(Decimal::accepts(QuantityType::Integer));
        assert!(IsoMoney::accepts(QuantityType::Money));
        assert_eq!(Decimal::read(&row, "balance", "kg").unwrap(), Decimal::new(125, 2));
        assert_eq!(
            IsoMoney::read(&row, "balance", "EUR").unwrap(),
            crate::column_types::money::money_from_decimal(Decimal::new(125, 2), "EUR")
                .unwrap()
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
