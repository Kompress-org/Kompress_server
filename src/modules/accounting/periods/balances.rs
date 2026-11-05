//! Shared accounting-period balance calculation and frozen snapshot persistence.

use crate::modules::accounting::AccountNumber;
use crate::column_types::stored_money::{read_money_in_currency, read_money_pair};
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use sqlx::{Postgres, QueryBuilder, Row, Transaction};
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use tonic::Status;

use crate::column_types::money::{IsoMoney, money_from_decimal};
use crate::modules::accounting::relations::AccountingRelations;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum JournalScope {
    Posted,
    IncludeOpen,
}

impl JournalScope {
    fn predicate(self) -> &'static str {
        match self {
            Self::Posted => "journal.closed_at IS NOT NULL",
            Self::IncludeOpen => "TRUE",
        }
    }
}

type BalanceKey = (AccountNumber, String);
type DenominationKey = (AccountNumber, String);

struct SnapshotAmounts {
    opening: IsoMoney,
    debit: IsoMoney,
    credit: IsoMoney,
}

pub(crate) struct CalculatedAccountBalance {
    pub(crate) account_number: AccountNumber,
    pub(crate) opening: IsoMoney,
    pub(crate) debit: IsoMoney,
    pub(crate) credit: IsoMoney,
    pub(crate) closing: IsoMoney,
}

struct DenominationSnapshotAmounts {
    opening: IsoMoney,
    debit: IsoMoney,
    credit: IsoMoney,
}

pub(crate) struct CalculatedDenominationBalance {
    pub(crate) account_number: AccountNumber,
    denomination_currency: String,
    opening: IsoMoney,
    debit: IsoMoney,
    credit: IsoMoney,
    pub(crate) closing: IsoMoney,
}

pub(crate) struct CalculatedPeriodBalances {
    pub(crate) balances: Vec<CalculatedAccountBalance>,
    pub(crate) denomination_balances: Vec<CalculatedDenominationBalance>,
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
    let calculated = calculate_period_balances(
        tx,
        relations,
        period_id,
        schema_id,
        period_start,
        period_end,
        previous_period_id,
        currency,
        JournalScope::Posted,
    )
    .await?;
    insert_snapshot_rows(tx, schema_id, period_id, &calculated.balances).await?;
    insert_denomination_snapshot_rows(tx, schema_id, period_id, &calculated.denomination_balances)
        .await
}

/// Calculates the same balances used by period closing without persisting them.
/// Period closing uses posted journals; working previews may also include open
/// journals inside the period. Opening balances always use posted sources.
pub(crate) async fn calculate_period_balances(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    period_id: i64,
    schema_id: i64,
    period_start: Date,
    period_end: Date,
    previous_period_id: Option<i64>,
    currency: &str,
    journal_scope: JournalScope,
) -> Result<CalculatedPeriodBalances, Status> {
    let accounts =
        crate::modules::accounting::accounts::tracking::resolve_account_tracking_relation(
            &mut **tx,
            relations.profile_name(),
        )
        .await?;
    let account_paths =
        crate::modules::accounting::accounts::tracking::load_account_numbers(&mut **tx, &accounts)
            .await?;
    let account_currencies = load_account_currencies(tx, accounts.table()).await?;
    let known_paths: BTreeSet<AccountNumber> = account_paths.values().cloned().collect();
    let mut balances = BTreeMap::<BalanceKey, SnapshotAmounts>::new();
    for number in &known_paths {
        balances.insert((number.clone(), currency.to_string()), zero_amounts(currency)?);
    }
    let mut denomination_balances = BTreeMap::<DenominationKey, DenominationSnapshotAmounts>::new();

    for (account_id, debit, credit) in load_activity(
        tx,
        relations,
        ActivityRange::Period {
            start: period_start,
            end: period_end,
        },
        currency,
        journal_scope,
    )
    .await?
    {
        let path = account_paths.get(&account_id).ok_or_else(|| {
            crate::error::internal(format!(
                "Account {account_id} from period activity is missing from the account hierarchy"
            ))
        })?;
        add_activity(&mut balances, path, debit, credit)?;
    }

    for (account_id, debit, credit) in load_denomination_activity(
        tx,
        relations,
        ActivityRange::Period {
            start: period_start,
            end: period_end,
        },
        journal_scope,
    )
    .await?
    {
        let path = account_paths.get(&account_id).ok_or_else(|| {
            crate::error::internal(format!(
                "Account {account_id} from denomination activity is missing from the account hierarchy"
            ))
        })?;
        let denomination_currency = debit.currency().iso_alpha_code;
        ensure_account_denomination(account_id, denomination_currency, &account_currencies)?;
        if denomination_currency != currency {
            add_denomination_activity(
                &mut denomination_balances,
                path,
                denomination_currency,
                debit,
                credit,
            )?;
        }
    }

    for (account_id, debit, credit) in load_activity(
        tx, relations, ActivityRange::CarryForward { start: period_start, end: period_end },
        currency, JournalScope::Posted,
    ).await? {
        let path = account_paths.get(&account_id).ok_or_else(|| crate::error::internal("Opening account is missing"))?;
        add_opening_at_path(&mut balances, path, debit.sub(credit).map_err(crate::error::money)?)?;
    }
    for (account_id, debit, credit) in load_denomination_activity(
        tx, relations, ActivityRange::CarryForward { start: period_start, end: period_end },
        JournalScope::Posted,
    ).await? {
        let path = account_paths.get(&account_id).ok_or_else(|| crate::error::internal("Opening denomination account is missing"))?;
        if crate::modules::carry_accounts::mode(tx, schema_id).await?.is_none() {
            ensure_account_denomination(account_id, debit.currency().iso_alpha_code, &account_currencies)?;
        }
        if debit.currency().iso_alpha_code != currency {
            add_denomination_opening(&mut denomination_balances, path, debit.sub(credit).map_err(crate::error::money)?)?;
        }
    }

    match previous_period_id {
        Some(previous_period_id) => {
            let openings = super::balance_carry_forward::period_opening_balances(
                tx,
                period_id,
                schema_id,
                previous_period_id,
                &known_paths,
            )
            .await?;
            for opening in openings {
                add_opening_at_path(&mut balances, &opening.account_number, opening.balance)?;
            }
            for opening in super::balance_carry_forward::period_opening_denomination_balances(
                tx,
                period_id,
                schema_id,
                previous_period_id,
            )
            .await?
            {
                add_denomination_opening(
                    &mut denomination_balances,
                    &opening.account_number,
                    opening.balance,
                )?;
            }
        }
        None => {
            if let Some(initial) =
                super::balance_carry_forward::initial_openings(tx, period_id, &known_paths).await?
            {
                for opening in initial.book {
                    add_opening_at_path(&mut balances, &opening.account_number, opening.balance)?;
                }
                for opening in initial.denomination {
                    add_denomination_opening(
                        &mut denomination_balances,
                        &opening.account_number,
                        opening.balance,
                    )?;
                }
            } else {
                for (account_id, debit, credit) in load_activity(
                    tx,
                    relations,
                    ActivityRange::Before(period_start),
                    currency,
                    JournalScope::Posted,
                )
                .await?
                {
                    let path = account_paths.get(&account_id).ok_or_else(|| {
                        crate::error::internal(format!(
                            "Account {account_id} from opening activity is missing from the account hierarchy"
                        ))
                    })?;
                    let opening = debit.sub(credit).map_err(crate::error::money)?;
                    add_opening_at_path(&mut balances, path, opening)?;
                }
                for (account_id, debit, credit) in load_denomination_activity(
                    tx,
                    relations,
                    ActivityRange::Before(period_start),
                    JournalScope::Posted,
                )
                .await?
                {
                    let path = account_paths.get(&account_id).ok_or_else(|| {
                        crate::error::internal(format!(
                            "Account {account_id} from opening denomination activity is missing from the account hierarchy"
                        ))
                    })?;
                    let denomination_currency = debit.currency().iso_alpha_code;
                    ensure_account_denomination(
                        account_id,
                        denomination_currency,
                        &account_currencies,
                    )?;
                    if denomination_currency != currency {
                        add_denomination_opening(
                            &mut denomination_balances,
                            path,
                            debit.sub(credit).map_err(crate::error::money)?,
                        )?;
                    }
                }
            }
        }
    }

    let mut rows = Vec::with_capacity(balances.len());
    for ((account_number, currency), amounts) in balances {
        if [&amounts.opening, &amounts.debit, &amounts.credit]
            .iter()
            .any(|amount| amount.currency().iso_alpha_code != currency.as_str())
        {
            return Err(crate::error::internal(format!(
                "Calculated account {:?} mixes book currencies",
                account_number
            )));
        }
        let closing = amounts
            .opening
            .add(amounts.debit)
            .map_err(crate::error::money)?
            .sub(amounts.credit)
            .map_err(crate::error::money)?;
        rows.push(CalculatedAccountBalance {
            account_number,
            opening: amounts.opening,
            debit: amounts.debit,
            credit: amounts.credit,
            closing,
        });
    }
    let mut denomination_rows = Vec::with_capacity(denomination_balances.len());
    for ((account_number, denomination_currency), amounts) in denomination_balances {
        let closing = amounts
            .opening
            .add(amounts.debit)
            .map_err(crate::error::money)?
            .sub(amounts.credit)
            .map_err(crate::error::money)?;
        denomination_rows.push(CalculatedDenominationBalance {
            account_number,
            denomination_currency,
            opening: amounts.opening,
            debit: amounts.debit,
            credit: amounts.credit,
            closing,
        });
    }
    Ok(CalculatedPeriodBalances {
        balances: rows,
        denomination_balances: denomination_rows,
    })
}

/// Which journal entries an activity aggregation covers.
#[derive(Clone, Copy)]
enum ActivityRange {
    /// Entries dated inside the period, inclusive on both ends.
    Period { start: Date, end: Date },
    CarryForward { start: Date, end: Date },
    /// Entries dated strictly before the period, used to derive an opening balance
    /// when there is no previous period to carry forward from.
    Before(Date),
}

impl ActivityRange {
    fn predicate(&self, carry_manual: bool) -> &'static str {
        if !carry_manual {
            return match self {
                Self::Period { .. } => "journal.period_start >= $1 AND journal.period_end <= $2",
                Self::CarryForward { .. } => "FALSE AND journal.period_start >= $1 AND journal.period_end <= $2",
                Self::Before(_) => "journal.period_end < $1",
            };
        }
        match self {
            Self::Period { .. } => "journal.period_start >= $1 AND journal.period_end <= $2
                AND NOT EXISTS (SELECT 1 FROM carryover_postings posting WHERE posting.schema_id = journal.schema_id AND (posting.journal_id = journal.id OR posting.reversal_journal_id = journal.id))",
            Self::CarryForward { .. } => "journal.period_start >= $1 AND journal.period_end <= $2
                AND EXISTS (SELECT 1 FROM carryover_postings posting WHERE posting.schema_id = journal.schema_id AND (posting.journal_id = journal.id OR posting.reversal_journal_id = journal.id))",
            Self::Before(_) => "journal.period_end < $1",
        }
    }

    fn context(&self) -> &'static str {
        match self {
            Self::Period { .. } => "period activity",
            Self::CarryForward { .. } => "carry-forward opening",
            Self::Before(_) => "opening activity",
        }
    }
}

async fn load_activity(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    range: ActivityRange,
    currency: &str,
    journal_scope: JournalScope,
) -> Result<Vec<(i64, IsoMoney, IsoMoney)>, Status> {
    let carry_manual = crate::modules::carry_manual::enabled(tx, relations.schema_id()).await?;
    let predicate = range.predicate(carry_manual);
    let carry_accounts = crate::modules::carry_accounts::mode(tx, relations.schema_id()).await?.is_some();
    let closing_accounts = crate::modules::carry_accounts::touches_source(tx, relations.schema_id()).await?;
    let predicate = if carry_accounts {
        let opening = "EXISTS (SELECT 1 FROM carry_account_rows row JOIN carry_account_runs run ON run.id = row.run_id WHERE run.schema_id = journal.schema_id AND (row.opening_journal_id = journal.id OR row.opening_reversal_id = journal.id))";
        match range {
            ActivityRange::Period { .. } => format!("({predicate}) AND NOT {opening}"),
            ActivityRange::CarryForward { .. } => format!("journal.period_start >= $1 AND journal.period_end <= $2 AND {opening}"),
            ActivityRange::Before(_) => predicate.to_string(),
        }
    } else { predicate.to_string() };
    let predicate = if closing_accounts {
        format!("({predicate}) AND NOT EXISTS (SELECT 1 FROM carry_account_rows row JOIN carry_account_runs run ON run.id = row.run_id WHERE run.source_schema_id = journal.schema_id AND (row.closing_journal_id = journal.id OR row.closing_reversal_id = journal.id))")
    } else { predicate };

    let journal_predicate = journal_scope.predicate();
    let query = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT line.account_ref AS account_id, journal.currency,
                  COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'debit'), 0) AS debit,
                  COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'credit'), 0) AS credit
           FROM {} line
           JOIN {} journal ON journal.id = line.journal_book_id
           WHERE {predicate}
             AND {journal_predicate}
             AND line.deleted = FALSE
           GROUP BY line.account_ref, journal.currency"#,
        relations.journal_lines(),
        relations.journal_books(),
    )));
    let query = match range {
        ActivityRange::Period { start, end } | ActivityRange::CarryForward { start, end } => query.bind(start.to_sqlx()).bind(end.to_sqlx()),
        ActivityRange::Before(start) => query.bind(start.to_sqlx()),
    };
    let rows = query.fetch_all(&mut **tx).await.map_err(|error| {
        crate::error::internal(format!("Failed to aggregate {}: {error}", range.context()))
    })?;
    rows.into_iter()
        .map(|row| {
            let account_id: i64 = row.try_get("account_id").map_err(balance_row_error)?;
            Ok((
                account_id,
                read_money_in_currency(&row, "debit", "currency", currency)?,
                read_money_in_currency(&row, "credit", "currency", currency)?,
            ))
        })
        .collect()
}

async fn load_account_currencies(
    tx: &mut Transaction<'_, Postgres>,
    accounts_table: &str,
) -> Result<BTreeMap<i64, String>, Status> {
    sqlx::query_as::<_, (i64, String)>(sqlx::AssertSqlSafe(format!(
        "SELECT id, denomination_currency FROM {accounts_table} WHERE deleted = FALSE"
    )))
    .fetch_all(&mut **tx)
    .await
    .map(|rows| rows.into_iter().collect())
    .map_err(|error| crate::error::internal(format!("Failed to load account currencies: {error}")))
}

async fn load_denomination_activity(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    range: ActivityRange,
    journal_scope: JournalScope,
) -> Result<Vec<(i64, IsoMoney, IsoMoney)>, Status> {
    let carry_manual = crate::modules::carry_manual::enabled(tx, relations.schema_id()).await?;
    let predicate = range.predicate(carry_manual);
    let carry_accounts = crate::modules::carry_accounts::mode(tx, relations.schema_id()).await?.is_some();
    let closing_accounts = crate::modules::carry_accounts::touches_source(tx, relations.schema_id()).await?;
    let predicate = if carry_accounts {
        let opening = "EXISTS (SELECT 1 FROM carry_account_rows row JOIN carry_account_runs run ON run.id = row.run_id WHERE run.schema_id = journal.schema_id AND (row.opening_journal_id = journal.id OR row.opening_reversal_id = journal.id))";
        match range {
            ActivityRange::Period { .. } => format!("({predicate}) AND NOT {opening}"),
            ActivityRange::CarryForward { .. } => format!("journal.period_start >= $1 AND journal.period_end <= $2 AND {opening}"),
            ActivityRange::Before(_) => predicate.to_string(),
        }
    } else { predicate.to_string() };
    let predicate = if closing_accounts {
        format!("({predicate}) AND NOT EXISTS (SELECT 1 FROM carry_account_rows row JOIN carry_account_runs run ON run.id = row.run_id WHERE run.source_schema_id = journal.schema_id AND (row.closing_journal_id = journal.id OR row.closing_reversal_id = journal.id))")
    } else { predicate };

    let journal_predicate = journal_scope.predicate();
    let query = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT line.account_ref AS account_id,
                  COALESCE(line.original_currency, journal.currency) AS currency,
                  COALESCE(SUM(COALESCE(line.original_amount, line.amount))
                      FILTER (WHERE line.side = 'debit'), 0) AS debit,
                  COALESCE(SUM(COALESCE(line.original_amount, line.amount))
                      FILTER (WHERE line.side = 'credit'), 0) AS credit
           FROM {} line
           JOIN {} journal ON journal.id = line.journal_book_id
           WHERE {predicate}
             AND {journal_predicate}
             AND line.deleted = FALSE
           GROUP BY line.account_ref,
                    COALESCE(line.original_currency, journal.currency)"#,
        relations.journal_lines(),
        relations.journal_books(),
    )));
    let query = match range {
        ActivityRange::Period { start, end } | ActivityRange::CarryForward { start, end } => query.bind(start.to_sqlx()).bind(end.to_sqlx()),
        ActivityRange::Before(start) => query.bind(start.to_sqlx()),
    };
    let rows = query.fetch_all(&mut **tx).await.map_err(|error| {
        crate::error::internal(format!(
            "Failed to aggregate {} denomination quantities: {error}",
            range.context()
        ))
    })?;
    rows.into_iter()
        .map(|row| {
            let account_id: i64 = row.try_get("account_id").map_err(balance_row_error)?;
            let debit = read_money_pair(&row, "debit", "currency")?;
            let credit = read_money_pair(&row, "credit", "currency")?;
            Ok((account_id, debit, credit))
        })
        .collect()
}

fn balance_row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Failed to read period balance activity: {error}"))
}

fn ensure_account_denomination(
    account_id: i64,
    activity_currency: &str,
    account_currencies: &BTreeMap<i64, String>,
) -> Result<(), Status> {
    let account_currency = account_currencies.get(&account_id).ok_or_else(|| {
        crate::error::internal(format!(
            "Account {account_id} is missing its denomination currency"
        ))
    })?;
    if account_currency == activity_currency {
        Ok(())
    } else {
        Err(crate::error::data_loss(format!(
            "Account {account_id} is denominated in {account_currency}, but contains journal activity in {activity_currency}"
        )))
    }
}

fn add_denomination_activity(
    balances: &mut BTreeMap<DenominationKey, DenominationSnapshotAmounts>,
    account_path: &AccountNumber,
    currency: &str,
    debit: IsoMoney,
    credit: IsoMoney,
) -> Result<(), Status> {
    let expected = money_from_decimal(Decimal::ZERO, currency).map_err(money_read_error)?;
    ensure_same_currency(&expected, &debit)?;
    ensure_same_currency(&expected, &credit)?;
    let zero = IsoMoney::from_decimal(Decimal::ZERO, debit.currency());
    let amounts = balances
        .entry((account_path.clone(), currency.to_string()))
        .or_insert(DenominationSnapshotAmounts {
            opening: zero,
            debit: zero,
            credit: zero,
        });
    amounts.debit = amounts.debit.add(debit).map_err(crate::error::money)?;
    amounts.credit = amounts.credit.add(credit).map_err(crate::error::money)?;
    Ok(())
}

fn add_denomination_opening(
    balances: &mut BTreeMap<DenominationKey, DenominationSnapshotAmounts>,
    account_path: &AccountNumber,
    opening: IsoMoney,
) -> Result<(), Status> {
    let currency = opening.currency().iso_alpha_code;
    let zero = IsoMoney::from_decimal(Decimal::ZERO, opening.currency());
    let amounts = balances
        .entry((account_path.clone(), currency.to_string()))
        .or_insert(DenominationSnapshotAmounts {
            opening: zero,
            debit: zero,
            credit: zero,
        });
    amounts.opening = amounts.opening.add(opening).map_err(crate::error::money)?;
    Ok(())
}

fn add_activity(
    balances: &mut BTreeMap<BalanceKey, SnapshotAmounts>,
    account_path: &AccountNumber,
    debit: IsoMoney,
    credit: IsoMoney,
) -> Result<(), Status> {
    ensure_same_currency(&debit, &credit)?;
    let amounts = amounts_for(balances, account_path, debit.currency().iso_alpha_code)?;
    amounts.debit = amounts.debit.add(debit).map_err(crate::error::money)?;
    amounts.credit = amounts.credit.add(credit).map_err(crate::error::money)?;
    Ok(())
}

fn add_opening_at_path(
    balances: &mut BTreeMap<BalanceKey, SnapshotAmounts>,
    account_path: &AccountNumber,
    opening: IsoMoney,
) -> Result<(), Status> {
    let amounts = amounts_for(balances, account_path, opening.currency().iso_alpha_code)?;
    amounts.opening = amounts.opening.add(opening).map_err(crate::error::money)?;
    Ok(())
}

fn amounts_for<'a>(
    balances: &'a mut BTreeMap<BalanceKey, SnapshotAmounts>,
    account_path: &AccountNumber,
    currency: &str,
) -> Result<&'a mut SnapshotAmounts, Status> {
    match balances.entry((account_path.clone(), currency.to_string())) {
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
        Err(crate::error::internal(format!(
            "Account activity mixes {} and {}",
            left.currency().iso_alpha_code,
            right.currency().iso_alpha_code
        )))
    }
}

async fn insert_snapshot_rows(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    period_id: i64,
    rows: &[CalculatedAccountBalance],
) -> Result<(), Status> {
    for chunk in rows.chunks(1_000) {
        let mut query = QueryBuilder::<Postgres>::new(
            r#"INSERT INTO period_balances (
                   schema_id, period_id, account_number, currency,
                   opening_balance, period_debit, period_credit, closing_balance
               ) "#,
        );
        query.push_values(chunk, |mut values, row| {
            values
                .push_bind(schema_id)
                .push_bind(period_id)
                .push_bind(&row.account_number)
                .push_bind(row.opening.currency().iso_alpha_code)
                .push_bind(*row.opening.amount())
                .push_bind(*row.debit.amount())
                .push_bind(*row.credit.amount())
                .push_bind(*row.closing.amount());
        });
        query.build().execute(&mut **tx).await.map_err(|error| {
            crate::error::internal(format!("Failed to insert period balance snapshot: {error}"))
        })?;
    }
    Ok(())
}

async fn insert_denomination_snapshot_rows(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    period_id: i64,
    rows: &[CalculatedDenominationBalance],
) -> Result<(), Status> {
    for chunk in rows.chunks(1_000) {
        let mut query = QueryBuilder::<Postgres>::new(
            r#"INSERT INTO denomination_balances (
                   schema_id, period_id, account_number, denomination_currency,
                   opening_quantity, period_debit_quantity,
                   period_credit_quantity, closing_quantity
               ) "#,
        );
        query.push_values(chunk, |mut values, row| {
            values
                .push_bind(schema_id)
                .push_bind(period_id)
                .push_bind(&row.account_number)
                .push_bind(&row.denomination_currency)
                .push_bind(*row.opening.amount())
                .push_bind(*row.debit.amount())
                .push_bind(*row.credit.amount())
                .push_bind(*row.closing.amount());
        });
        query.build().execute(&mut **tx).await.map_err(|error| {
            crate::error::internal(format!(
                "Failed to insert period denomination snapshot: {error}"
            ))
        })?;
    }
    Ok(())
}

fn money_read_error(error: String) -> Status {
    crate::error::internal(format!("Failed to read stored money: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn opening_is_stored_only_on_the_defined_account() {
        let mut balances = BTreeMap::new();
        let number = AccountNumber::parse("72110").unwrap();
        let expected = money_from_decimal(Decimal::new(10_000, 0), "EUR").unwrap();
        add_opening_at_path(&mut balances, &number, expected).unwrap();

        assert_eq!(balances[&(number, "EUR".to_string())].opening, expected);
        assert_eq!(balances.len(), 1);
    }
}
