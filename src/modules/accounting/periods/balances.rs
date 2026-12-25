//! Shared accounting-period balance calculation and frozen snapshot persistence.

use crate::modules::accounting::AccountNumber;
use crate::column_types::stored_decimal::StoredDecimal;
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use sqlx::{Postgres, QueryBuilder, Transaction};
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use tonic::Status;

use crate::column_types::money::{IsoMoney, money_from_decimal, require_iso_currency_code};
use crate::modules::accounting::relations::AccountingRelations;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum JournalScope {
    Posted,
    IncludeOpen,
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
    let (account_paths, account_currencies) = load_account_metadata(tx, accounts.table()).await?;
    let carry = CarryActivityContext::load(tx, schema_id).await?;
    let known_paths: BTreeSet<AccountNumber> = account_paths.values().cloned().collect();
    let mut balances = BTreeMap::<BalanceKey, SnapshotAmounts>::new();
    for number in &known_paths {
        balances.insert((number.clone(), currency.to_string()), zero_amounts(currency)?);
    }
    let mut denomination_balances = BTreeMap::<DenominationKey, DenominationSnapshotAmounts>::new();

    for (account_id, debit, credit) in load_activity(
        tx,
        relations,
        &carry,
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
        &carry,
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
        tx, relations, &carry, ActivityRange::CarryForward { start: period_start, end: period_end },
        currency, JournalScope::Posted,
    ).await? {
        let path = account_paths.get(&account_id).ok_or_else(|| crate::error::internal("Opening account is missing"))?;
        add_opening_at_path(&mut balances, path, debit.sub(credit).map_err(crate::error::money)?)?;
    }
    for (account_id, debit, credit) in load_denomination_activity(
        tx, relations, &carry, ActivityRange::CarryForward { start: period_start, end: period_end },
        JournalScope::Posted,
    ).await? {
        let path = account_paths.get(&account_id).ok_or_else(|| crate::error::internal("Opening denomination account is missing"))?;
        if !carry.carry_accounts {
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
                    &carry,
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
                    &carry,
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
    fn context(&self) -> &'static str {
        match self {
            Self::Period { .. } => "period activity",
            Self::CarryForward { .. } => "carry-forward opening",
            Self::Before(_) => "opening activity",
        }
    }
}

struct CarryActivityContext {
    carry_manual: bool,
    carry_accounts: bool,
    closing_accounts: bool,
    manual_ids: Vec<i64>,
    account_opening_ids: Vec<i64>,
    closing_ids: Vec<i64>,
}

impl CarryActivityContext {
    async fn load(tx: &mut Transaction<'_, Postgres>, schema_id: i64) -> Result<Self, Status> {
        let carry_manual = crate::modules::carry_manual::enabled(tx, schema_id).await?;
        let carry_accounts = crate::modules::carry_accounts::mode(tx, schema_id)
            .await?
            .is_some();
        let closing_accounts =
            crate::modules::carry_accounts::touches_source(tx, schema_id).await?;
        let manual_ids = if carry_manual {
            load_manual_carry_journal_ids(tx, schema_id).await?
        } else {
            Vec::new()
        };
        let account_opening_ids = if carry_accounts {
            load_account_opening_journal_ids(tx, schema_id).await?
        } else {
            Vec::new()
        };
        let closing_ids = if closing_accounts {
            load_carry_closing_journal_ids(tx, schema_id).await?
        } else {
            Vec::new()
        };
        Ok(Self {
            carry_manual,
            carry_accounts,
            closing_accounts,
            manual_ids,
            account_opening_ids,
            closing_ids,
        })
    }
}

async fn load_activity(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    carry: &CarryActivityContext,
    range: ActivityRange,
    currency: &str,
    journal_scope: JournalScope,
) -> Result<Vec<(i64, IsoMoney, IsoMoney)>, Status> {
    load_journal_activity(tx, relations, carry, range, Some(currency), journal_scope).await
}

async fn load_account_metadata(
    tx: &mut Transaction<'_, Postgres>,
    accounts_table: &str,
) -> Result<(BTreeMap<i64, AccountNumber>, BTreeMap<i64, String>), Status> {
    let rows = sqlx::query_as::<_, (i64, AccountNumber, String)>(sqlx::AssertSqlSafe(format!(
        "SELECT id, number, denomination_currency FROM {accounts_table} WHERE deleted = FALSE"
    )))
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load account metadata: {error}")))?;
    let mut paths = BTreeMap::new();
    let mut currencies = BTreeMap::new();
    for (id, number, currency) in rows {
        paths.insert(id, number);
        currencies.insert(id, currency);
    }
    Ok((paths, currencies))
}

async fn load_denomination_activity(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    carry: &CarryActivityContext,
    range: ActivityRange,
    journal_scope: JournalScope,
) -> Result<Vec<(i64, IsoMoney, IsoMoney)>, Status> {
    load_journal_activity(tx, relations, carry, range, None, journal_scope).await
}

async fn load_journal_activity(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    carry: &CarryActivityContext,
    range: ActivityRange,
    expected_currency: Option<&str>,
    journal_scope: JournalScope,
) -> Result<Vec<(i64, IsoMoney, IsoMoney)>, Status> {
    let (start, end, manual_opening, account_opening) = match range {
        ActivityRange::Period { start, end } => (
            start,
            Some(end.to_sqlx()),
            carry.carry_manual.then_some(false),
            carry.carry_accounts.then_some(false),
        ),
        ActivityRange::CarryForward { start, end } if carry.carry_accounts => {
            (start, Some(end.to_sqlx()), None, Some(true))
        }
        ActivityRange::CarryForward { start, end } if carry.carry_manual => {
            (start, Some(end.to_sqlx()), Some(true), None)
        }
        ActivityRange::CarryForward { .. } => return Ok(Vec::new()),
        ActivityRange::Before(start) => (start, None, None, None),
    };
    let denomination = expected_currency.is_none();
    let empty: &[i64] = &[];
    let manual_ids = if manual_opening.is_some() {
        carry.manual_ids.as_slice()
    } else {
        empty
    };
    let account_opening_ids = if account_opening.is_some() {
        carry.account_opening_ids.as_slice()
    } else {
        empty
    };
    let closing_accounts = carry.closing_accounts;
    let closing_ids = carry.closing_ids.as_slice();
    let rows = sqlx::query!(
        r#"SELECT line.account_ref AS account_id,
                  COALESCE(CASE WHEN $4 THEN line.original_currency END, journal.currency) AS "currency!",
                  COALESCE(SUM(COALESCE(CASE WHEN $4 THEN line.original_amount END, line.amount))
                      FILTER (WHERE line.side = 'debit'), 0) AS "debit!: StoredDecimal",
                  COALESCE(SUM(COALESCE(CASE WHEN $4 THEN line.original_amount END, line.amount))
                      FILTER (WHERE line.side = 'credit'), 0) AS "credit!: StoredDecimal"
           FROM journal_lines line
           JOIN journal_books journal ON journal.id = line.journal_book_id AND journal.schema_id = $1
           JOIN periods period ON period.id = journal.accounting_period_id AND period.schema_id = journal.schema_id
           WHERE line.schema_id = $1 AND line.deleted = FALSE
             AND (NOT $5 OR journal.closed_at IS NOT NULL)
             AND (
                 ($3::DATE IS NULL AND period.period_end < $2)
                 OR (period.period_start >= $2 AND period.period_end <= $3)
             )
             AND ($6::BOOLEAN IS NULL OR $6 = (journal.id = ANY($9::BIGINT[])))
             AND ($7::BOOLEAN IS NULL OR $7 = (journal.id = ANY($10::BIGINT[])))
             AND (NOT $8 OR NOT (journal.id = ANY($11::BIGINT[])))
           GROUP BY line.account_ref, COALESCE(CASE WHEN $4 THEN line.original_currency END, journal.currency)"#,
        relations.schema_id(),
        start.to_sqlx() as _,
        end as _,
        denomination,
        journal_scope == JournalScope::Posted,
        manual_opening,
        account_opening,
        closing_accounts,
        manual_ids,
        account_opening_ids,
        closing_ids,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        let suffix = if denomination { " denomination quantities" } else { "" };
        crate::error::internal(format!("Failed to aggregate {}{suffix}: {error}", range.context()))
    })?;
    rows.into_iter()
        .map(|row| {
            let debit = money_from_decimal(row.debit.0, &row.currency).map_err(crate::error::internal)?;
            if let Some(currency) = expected_currency {
                ensure_stored_currency(&debit, currency)?;
            }
            let credit = money_from_decimal(row.credit.0, &row.currency).map_err(crate::error::internal)?;
            Ok((row.account_id, debit, credit))
        })
        .collect()
}

async fn load_manual_carry_journal_ids(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<Vec<i64>, Status> {
    sqlx::query_scalar!(
        r#"SELECT id AS "id!" FROM (
               SELECT journal_id AS id FROM carryover_postings WHERE schema_id = $1
               UNION
               SELECT reversal_journal_id AS id FROM carryover_postings
               WHERE schema_id = $1 AND reversal_journal_id IS NOT NULL
           ) ids"#,
        schema_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load carry-forward postings: {error}")))
}

async fn load_account_opening_journal_ids(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<Vec<i64>, Status> {
    sqlx::query_scalar!(
        r#"SELECT id AS "id!" FROM (
               SELECT row.opening_journal_id AS id
               FROM carry_account_rows row
               JOIN carry_account_runs run ON run.id = row.run_id
               WHERE run.schema_id = $1 AND row.opening_journal_id IS NOT NULL
               UNION
               SELECT row.opening_reversal_id AS id
               FROM carry_account_rows row
               JOIN carry_account_runs run ON run.id = row.run_id
               WHERE run.schema_id = $1 AND row.opening_reversal_id IS NOT NULL
           ) ids"#,
        schema_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load carry-account openings: {error}")))
}

pub(super) async fn load_carry_closing_journal_ids(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<Vec<i64>, Status> {
    sqlx::query_scalar!(
        r#"SELECT id AS "id!" FROM (
               SELECT row.closing_journal_id AS id
               FROM carry_account_rows row
               JOIN carry_account_runs run ON run.id = row.run_id
               WHERE run.source_schema_id = $1 AND row.closing_journal_id IS NOT NULL
               UNION
               SELECT row.closing_reversal_id AS id
               FROM carry_account_rows row
               JOIN carry_account_runs run ON run.id = row.run_id
               WHERE run.source_schema_id = $1 AND row.closing_reversal_id IS NOT NULL
           ) ids"#,
        schema_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load carry-account closings: {error}")))
}

pub(super) fn ensure_stored_currency(money: &IsoMoney, expected_currency: &str) -> Result<(), Status> {
    let expected = require_iso_currency_code(expected_currency).map_err(crate::error::internal)?;
    if money.currency() != expected {
        return Err(crate::error::data_loss(format!(
            "Stored money uses {}, but expected {}",
            money.currency().iso_alpha_code,
            expected.iso_alpha_code
        )));
    }
    Ok(())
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
