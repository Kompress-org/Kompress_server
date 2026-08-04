//! Rust-level construction of frozen accounting-period balance snapshots.

use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use sqlx::{Postgres, QueryBuilder, Transaction};
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use tonic::Status;

use super::relations::AccountingRelations;
use crate::shared::money::{IsoMoney, add_money, money_from_decimal, subtract_money};

type BalanceKey = (Vec<String>, String);

struct SnapshotAmounts {
    opening: IsoMoney,
    debit: IsoMoney,
    credit: IsoMoney,
}

struct SnapshotRow {
    account_segments: Vec<String>,
    currency: String,
    opening: IsoMoney,
    debit: IsoMoney,
    credit: IsoMoney,
    closing: IsoMoney,
}

pub(super) async fn create_period_balance_snapshot(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    period_id: i64,
    schema_id: i64,
    period_start: Date,
    period_end: Date,
    previous_period_id: Option<i64>,
    currency: &str,
) -> Result<(), Status> {
    let accounts = super::account_tracking::resolve_account_tracking_relation(
        &mut **tx,
        relations.profile_name(),
    )
    .await?;
    let account_paths = super::account_tracking::load_account_paths(&mut **tx, &accounts).await?;
    let known_paths: BTreeSet<&Vec<String>> = account_paths.values().collect();
    let mut balances = BTreeMap::<BalanceKey, SnapshotAmounts>::new();

    for (account_id, debit, credit) in load_activity(
        tx,
        relations,
        ActivityRange::Period {
            start: period_start,
            end: period_end,
        },
        currency,
    )
    .await?
    {
        let path = account_paths.get(&account_id).ok_or_else(|| {
            Status::internal(format!(
                "Account {account_id} from period activity is missing from the account hierarchy"
            ))
        })?;
        add_activity_to_ancestors(&mut balances, path, debit, credit)?;
    }

    match previous_period_id {
        Some(previous_period_id) => {
            let previous_schema_id = sqlx::query_scalar::<_, i64>(
                "SELECT schema_id FROM accounting_periods WHERE id = $1",
            )
            .bind(previous_period_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(|error| {
                Status::internal(format!("Failed to load previous period profile: {error}"))
            })?
            .ok_or_else(|| {
                Status::failed_precondition(format!(
                    "Previous period {previous_period_id} was not found"
                ))
            })?;
            let by_mapping = super::opening_balances::uses_explicit_mappings(
                tx,
                period_id,
                schema_id,
                previous_schema_id,
            )
            .await?;
            if by_mapping {
                load_mapped_openings(
                    tx,
                    period_id,
                    previous_period_id,
                    &known_paths,
                    &mut balances,
                )
                .await?;
            } else {
                load_same_profile_openings(tx, previous_period_id, &mut balances).await?;
            }
        }
        None => {
            for (account_id, debit, credit) in
                load_activity(tx, relations, ActivityRange::Before(period_start), currency).await?
            {
                let path = account_paths.get(&account_id).ok_or_else(|| {
                    Status::internal(format!(
                        "Account {account_id} from opening activity is missing from the account hierarchy"
                    ))
                })?;
                let opening = subtract_money(debit, credit).map_err(money_calculation_error)?;
                add_opening_to_ancestors(&mut balances, path, opening)?;
            }
        }
    }

    let mut rows = Vec::with_capacity(balances.len());
    for ((account_segments, currency), amounts) in balances {
        let closing = subtract_money(
            add_money(amounts.opening, amounts.debit).map_err(money_calculation_error)?,
            amounts.credit,
        )
        .map_err(money_calculation_error)?;
        rows.push(SnapshotRow {
            account_segments,
            currency,
            opening: amounts.opening,
            debit: amounts.debit,
            credit: amounts.credit,
            closing,
        });
    }
    insert_snapshot_rows(tx, period_id, &rows).await
}

/// Which journal entries an activity aggregation covers.
#[derive(Clone, Copy)]
enum ActivityRange {
    /// Entries dated inside the period, inclusive on both ends.
    Period { start: Date, end: Date },
    /// Entries dated strictly before the period, used to derive an opening balance
    /// when there is no previous period to carry forward from.
    Before(Date),
}

impl ActivityRange {
    fn predicate(&self) -> &'static str {
        match self {
            Self::Period { .. } => "BETWEEN $1 AND $2",
            Self::Before(_) => "< $1",
        }
    }

    fn context(&self) -> &'static str {
        match self {
            Self::Period { .. } => "period activity",
            Self::Before(_) => "opening activity",
        }
    }
}

async fn load_activity(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    range: ActivityRange,
    currency: &str,
) -> Result<Vec<(i64, IsoMoney, IsoMoney)>, Status> {
    let predicate = range.predicate();
    let query = sqlx::query_as::<_, (i64, Decimal, Decimal)>(sqlx::AssertSqlSafe(format!(
        r#"SELECT line.account_id,
                  COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'debit'), 0),
                  COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'credit'), 0)
           FROM {} line
           JOIN {} journal ON journal.id = line.journal_entry_id
           WHERE journal.accounting_date {predicate}
             AND line.deleted = FALSE
           GROUP BY line.account_id"#,
        relations.journal_lines(),
        relations.general_ledger(),
    )));
    let query = match range {
        ActivityRange::Period { start, end } => query.bind(start.to_sqlx()).bind(end.to_sqlx()),
        ActivityRange::Before(start) => query.bind(start.to_sqlx()),
    };
    let rows = query.fetch_all(&mut **tx).await.map_err(|error| {
        Status::internal(format!("Failed to aggregate {}: {error}", range.context()))
    })?;
    rows.into_iter()
        .map(|(account_id, debit, credit)| {
            Ok((
                account_id,
                money_from_decimal(debit, currency).map_err(money_read_error)?,
                money_from_decimal(credit, currency).map_err(money_read_error)?,
            ))
        })
        .collect()
}

async fn load_same_profile_openings(
    tx: &mut Transaction<'_, Postgres>,
    previous_period_id: i64,
    balances: &mut BTreeMap<BalanceKey, SnapshotAmounts>,
) -> Result<(), Status> {
    let rows = sqlx::query_as::<_, (Vec<String>, String, Decimal)>(
        r#"SELECT account_segments, currency, closing_balance
           FROM accounting_period_balances
           WHERE period_id = $1"#,
    )
    .bind(previous_period_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to load previous balances: {error}")))?;
    for (account_segments, currency, opening) in rows {
        let opening = money_from_decimal(opening, &currency).map_err(money_read_error)?;
        add_opening_at_path(balances, &account_segments, opening)?;
    }
    Ok(())
}

async fn load_mapped_openings(
    tx: &mut Transaction<'_, Postgres>,
    target_period_id: i64,
    previous_period_id: i64,
    known_target_paths: &BTreeSet<&Vec<String>>,
    balances: &mut BTreeMap<BalanceKey, SnapshotAmounts>,
) -> Result<(), Status> {
    let previous_rows = sqlx::query_as::<_, (Vec<String>, String, Decimal)>(
        r#"SELECT account_segments, currency, closing_balance
           FROM accounting_period_balances
           WHERE period_id = $1"#,
    )
    .bind(previous_period_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        Status::internal(format!(
            "Failed to load mapped predecessor balances: {error}"
        ))
    })?;
    let mut previous_balances = BTreeMap::<Vec<String>, Vec<IsoMoney>>::new();
    for (segments, currency, closing) in previous_rows {
        previous_balances
            .entry(segments)
            .or_default()
            .push(money_from_decimal(closing, &currency).map_err(money_read_error)?);
    }
    let mappings = sqlx::query_as::<_, (Vec<String>, Vec<String>)>(
        r#"SELECT source_account_segments, target_account_segments
           FROM accounting_period_account_mappings
           WHERE target_period_id = $1
           ORDER BY target_account_segments"#,
    )
    .bind(target_period_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to load account mappings: {error}")))?;

    for (source_segments, target_segments) in mappings {
        if !known_target_paths.contains(&target_segments) {
            return Err(Status::failed_precondition(format!(
                "Mapped target account {:?} no longer exists",
                target_segments
            )));
        }
        if let Some(source_balances) = previous_balances.get(&source_segments) {
            for closing in source_balances {
                add_opening_to_ancestors(balances, &target_segments, *closing)?;
            }
        }
    }
    Ok(())
}

fn add_activity_to_ancestors(
    balances: &mut BTreeMap<BalanceKey, SnapshotAmounts>,
    account_path: &[String],
    debit: IsoMoney,
    credit: IsoMoney,
) -> Result<(), Status> {
    ensure_same_currency(&debit, &credit)?;
    for depth in 1..=account_path.len() {
        let amounts = amounts_for(
            balances,
            &account_path[..depth],
            debit.currency().iso_alpha_code,
        )?;
        amounts.debit = add_money(amounts.debit, debit).map_err(money_calculation_error)?;
        amounts.credit = add_money(amounts.credit, credit).map_err(money_calculation_error)?;
    }
    Ok(())
}

fn add_opening_to_ancestors(
    balances: &mut BTreeMap<BalanceKey, SnapshotAmounts>,
    account_path: &[String],
    opening: IsoMoney,
) -> Result<(), Status> {
    for depth in 1..=account_path.len() {
        add_opening_at_path(balances, &account_path[..depth], opening)?;
    }
    Ok(())
}

fn add_opening_at_path(
    balances: &mut BTreeMap<BalanceKey, SnapshotAmounts>,
    account_path: &[String],
    opening: IsoMoney,
) -> Result<(), Status> {
    let amounts = amounts_for(balances, account_path, opening.currency().iso_alpha_code)?;
    amounts.opening = add_money(amounts.opening, opening).map_err(money_calculation_error)?;
    Ok(())
}

fn amounts_for<'a>(
    balances: &'a mut BTreeMap<BalanceKey, SnapshotAmounts>,
    account_path: &[String],
    currency: &str,
) -> Result<&'a mut SnapshotAmounts, Status> {
    match balances.entry((account_path.to_vec(), currency.to_string())) {
        Entry::Occupied(entry) => Ok(entry.into_mut()),
        Entry::Vacant(entry) => Ok(entry.insert(zero_amounts(currency)?)),
    }
}

fn zero_amounts(currency: &str) -> Result<SnapshotAmounts, Status> {
    let zero = money_from_decimal(Decimal::ZERO, currency).map_err(money_read_error)?;
    Ok(SnapshotAmounts {
        opening: zero,
        debit: zero,
        credit: zero,
    })
}

fn ensure_same_currency(left: &IsoMoney, right: &IsoMoney) -> Result<(), Status> {
    if left.currency() == right.currency() {
        Ok(())
    } else {
        Err(Status::internal(format!(
            "Account activity mixes {} and {}",
            left.currency().iso_alpha_code,
            right.currency().iso_alpha_code
        )))
    }
}

async fn insert_snapshot_rows(
    tx: &mut Transaction<'_, Postgres>,
    period_id: i64,
    rows: &[SnapshotRow],
) -> Result<(), Status> {
    for chunk in rows.chunks(1_000) {
        let mut query = QueryBuilder::<Postgres>::new(
            r#"INSERT INTO accounting_period_balances (
                   period_id, account_segments, currency,
                   opening_balance, period_debit, period_credit, closing_balance
               ) "#,
        );
        query.push_values(chunk, |mut values, row| {
            values
                .push_bind(period_id)
                .push_bind(&row.account_segments)
                .push_bind(&row.currency)
                .push_bind(*row.opening.amount())
                .push_bind(*row.debit.amount())
                .push_bind(*row.credit.amount())
                .push_bind(*row.closing.amount());
        });
        query.build().execute(&mut **tx).await.map_err(|error| {
            Status::internal(format!("Failed to insert period balance snapshot: {error}"))
        })?;
    }
    Ok(())
}

fn money_read_error(error: String) -> Status {
    Status::internal(format!("Failed to read stored money: {error}"))
}

fn money_calculation_error(error: String) -> Status {
    Status::internal(format!("Failed to calculate period money: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mapped_opening_rolls_up_target_ancestors_once() {
        let mut balances = BTreeMap::new();
        let expected = money_from_decimal(Decimal::new(10_000, 0), "EUR").unwrap();
        add_opening_to_ancestors(
            &mut balances,
            &["721".to_string(), "10".to_string()],
            expected,
        )
        .unwrap();

        assert_eq!(
            &balances[&(vec!["721".to_string()], "EUR".to_string())].opening,
            &expected,
        );
        assert_eq!(
            &balances[&(vec!["721".to_string(), "10".to_string()], "EUR".to_string())].opening,
            &expected,
        );
        assert_eq!(balances.len(), 2);
    }
}
