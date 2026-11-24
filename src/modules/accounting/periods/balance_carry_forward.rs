//! Carry closing account balances from one accounting period into the next.
//!
//! Consecutive periods in one profile carry by identical account path. A new
//! financial year opens only from its carry-forward tables; an account without
//! a destination opens at zero. A first year may open from manual values.
//! Preview and period closing share the same calculations.

use crate::modules::carry_manual::rules as carry_forward_rules;

pub(super) use carry_forward_rules::clear_after_reopen as clear_carry_forward_after_reopen;
pub use carry_forward_rules::list_carry_forward;
pub(crate) use carry_forward_rules::ensure_not_generated;
pub(super) use carry_forward_rules::store_after_close as store_carry_forward_after_close;

use super::PeriodStatus;
use super::balances::ensure_stored_currency;
use crate::column_types::money::{IsoMoney, money_from_decimal};
use crate::column_types::stored_decimal::StoredDecimal;
use carry_forward_rules::YearOpenings;
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use sqlx::{Postgres, Transaction};
use std::collections::{BTreeMap, BTreeSet};
use tonic::Status;

use crate::column_types::money::require_iso_currency_code;
use crate::modules::accounting::AccountNumber;
use crate::modules::accounting::relations::resolve_accounting_relations_for_schema_id;

#[derive(Clone)]
pub(crate) struct PeriodContext {
    pub(crate) id: i64,
    pub(crate) schema_id: i64,
    pub(crate) start: Date,
    pub(crate) end: Date,
    pub(crate) status: PeriodStatus,
    pub(crate) previous_period_id: Option<i64>,
    pub(crate) profile_name: String,
    pub(crate) currency: String,
    pub(crate) denomination_balances_frozen: bool,
}

enum OpeningCarry {
    None,
    SamePath,
    Year(YearOpenings),
}

#[derive(Clone, Debug)]
pub(super) struct ClosedBalanceRow {
    pub(super) account_number: AccountNumber,
    pub(super) balance: IsoMoney,
}

pub(crate) type DenominationBalanceKey = (AccountNumber, String);
#[derive(Clone, Debug)]
pub(super) struct ClosedDenominationBalanceRow {
    pub(super) account_number: AccountNumber,
    pub(super) balance: IsoMoney,
}

/// Opening rows a first year receives from its manual carry-forward values.
pub(super) struct InitialOpenings {
    pub(super) book: Vec<ClosedBalanceRow>,
    pub(super) denomination: Vec<ClosedDenominationBalanceRow>,
}

/// Direct closing balance for every defined account.
/// Open periods use grouped activity queries and exact-account openings.
pub(crate) async fn account_balances(
    tx: &mut Transaction<'_, Postgres>,
    period: PeriodContext,
) -> Result<BTreeMap<AccountNumber, IsoMoney>, Status> {
    let mut cursor = period;
    let mut open_periods = Vec::new();
    let mut visited = BTreeSet::new();
    let mut aggregate_balances = BTreeMap::new();

    loop {
        if !visited.insert(cursor.id) {
            return Err(crate::error::internal(format!(
                "Accounting period chain contains a cycle at period {}",
                cursor.id
            )));
        }
        if cursor.status == PeriodStatus::Closed {
            aggregate_balances = load_closed_balances(tx, &cursor).await?;
            break;
        }

        let Some(previous_period_id) = cursor.previous_period_id else {
            let carry = root_carry(tx, &cursor).await?;
            open_periods.push((cursor, carry));
            break;
        };
        let previous = load_period_context(tx, previous_period_id).await?;
        if opens_new_year(&cursor, &previous) {
            let openings = year_carry(tx, &cursor).await?;
            open_periods.push((cursor, openings));
            break;
        }
        if previous.currency != cursor.currency {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-c3a60a15ca82",
                &[
                    ("v0", format!("{}", previous.currency)),
                    ("v1", format!("{}", cursor.currency)),
                ],
            ));
        }
        open_periods.push((cursor, OpeningCarry::SamePath));
        cursor = previous;
    }

    for (period, carry) in open_periods.into_iter().rev() {
        aggregate_balances =
            calculate_open_period_balances(tx, &period, carry, &aggregate_balances).await?;
    }
    Ok(aggregate_balances)
}

/// Exact-account foreign-currency quantities. These never roll up into parent
/// accounts because a hierarchy may contain several denomination currencies.
pub(crate) async fn account_denomination_balances(
    tx: &mut Transaction<'_, Postgres>,
    period: PeriodContext,
) -> Result<BTreeMap<DenominationBalanceKey, IsoMoney>, Status> {
    let mut cursor = period;
    let mut open_periods = Vec::new();
    let mut visited = BTreeSet::new();
    let mut balances = BTreeMap::new();

    loop {
        if !visited.insert(cursor.id) {
            return Err(crate::error::internal(format!(
                "Accounting period chain contains a cycle at period {}",
                cursor.id
            )));
        }
        if cursor.status == PeriodStatus::Closed {
            balances = load_closed_denomination_balance_rows(tx, &cursor)
                .await?
                .into_iter()
                .map(|row| {
                    (
                        (
                            row.account_number,
                            row.balance.currency().iso_alpha_code.to_string(),
                        ),
                        row.balance,
                    )
                })
                .collect();
            break;
        }

        let Some(previous_period_id) = cursor.previous_period_id else {
            let carry = root_carry(tx, &cursor).await?;
            open_periods.push((cursor, carry));
            break;
        };
        let previous = load_period_context(tx, previous_period_id).await?;
        if opens_new_year(&cursor, &previous) {
            let openings = year_carry(tx, &cursor).await?;
            open_periods.push((cursor, openings));
            break;
        }
        open_periods.push((cursor, OpeningCarry::SamePath));
        cursor = previous;
    }

    for (period, carry) in open_periods.into_iter().rev() {
        balances =
            calculate_open_period_denomination_balances(tx, &period, carry, &balances).await?;
    }
    Ok(balances)
}

async fn calculate_open_period_denomination_balances(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
    carry: OpeningCarry,
    previous_balances: &BTreeMap<DenominationBalanceKey, IsoMoney>,
) -> Result<BTreeMap<DenominationBalanceKey, IsoMoney>, Status> {
    let relations = resolve_accounting_relations_for_schema_id(tx, period.schema_id).await?;
    let accounts =
        crate::modules::accounting::accounts::tracking::resolve_account_tracking_relation(
            &mut **tx,
            &period.profile_name,
        )
        .await?;
    let account_paths =
        crate::modules::accounting::accounts::tracking::load_account_numbers(&mut **tx, &accounts)
            .await?;
    let account_currencies = sqlx::query_as::<_, (i64, String)>(sqlx::AssertSqlSafe(format!(
        "SELECT id, denomination_currency FROM {} WHERE deleted = FALSE",
        accounts.table()
    )))
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load account currencies: {error}")))?
    .into_iter()
    .collect::<BTreeMap<_, _>>();
    let paths_to_currencies = account_paths
        .iter()
        .map(|(id, path)| {
            let currency = account_currencies.get(id).ok_or_else(|| {
                crate::error::internal(format!("Account {id} is missing its denomination currency"))
            })?;
            Ok((path.clone(), currency.clone()))
        })
        .collect::<Result<BTreeMap<_, _>, Status>>()?;
    let mut balances = BTreeMap::new();
    let root_period = matches!(&carry, OpeningCarry::None);
    let carry_accounts = crate::modules::carry_accounts::mode(tx, period.schema_id).await?.is_some();

    match carry {
        OpeningCarry::None => {}
        OpeningCarry::SamePath => {
            for ((segments, currency), balance) in previous_balances {
                if !carry_accounts {
                    ensure_target_denomination(segments, currency, &paths_to_currencies)?;
                }
                add_denomination_balance(
                    &mut balances,
                    &(segments.clone(), currency.clone()),
                    *balance,
                )?;
            }
        }
        OpeningCarry::Year(openings) => {
            for ((segments, currency), quantity) in openings.quantities {
                if !carry_accounts {
                    ensure_target_denomination(&segments, &currency, &paths_to_currencies)?;
                }
                add_denomination_balance(&mut balances, &(segments, currency), quantity)?;
            }
        }
    }

    let closing_accounts = crate::modules::carry_accounts::touches_source(tx, period.schema_id).await?;
    let rows = sqlx::query!(
        r#"SELECT line.account_ref AS account_id,
                  COALESCE(line.original_currency, journal.currency) AS "currency!",
                  COALESCE(SUM(CASE line.side
                      WHEN 'debit' THEN COALESCE(line.original_amount, line.amount)
                      WHEN 'credit' THEN -COALESCE(line.original_amount, line.amount)
                  END), 0) AS "balance!: StoredDecimal"
           FROM journal_lines line
           JOIN journal_books journal ON journal.id = line.journal_book_id AND journal.schema_id = $1
           JOIN periods period ON period.id = journal.accounting_period_id AND period.schema_id = journal.schema_id
           WHERE line.schema_id = $1 AND period.period_start >= $2 AND period.period_end <= $3
             AND journal.closed_at IS NOT NULL
             AND (NOT $4 OR NOT EXISTS (
                 SELECT 1 FROM carry_account_rows row
                 JOIN carry_account_runs run ON run.id = row.run_id
                 WHERE run.source_schema_id = journal.schema_id
                   AND (row.closing_journal_id = journal.id OR row.closing_reversal_id = journal.id)
             ))
             AND line.deleted = FALSE
           GROUP BY line.account_ref,
                    COALESCE(line.original_currency, journal.currency)"#,
        relations.schema_id(),
        period.start.to_sqlx() as _,
        period.end.to_sqlx() as _,
        closing_accounts,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to aggregate source denomination activity: {error}"
        ))
    })?;
    for row in rows {
        let account_id = row.account_id;
        let balance = money_from_decimal(row.balance.0, &row.currency).map_err(crate::error::internal)?;
        let currency = balance.currency().iso_alpha_code.to_string();
        if currency == period.currency {
            continue;
        }
        let segments = account_paths.get(&account_id).ok_or_else(|| {
            crate::error::internal(format!(
                "Account {account_id} from denomination activity is missing from the account hierarchy"
            ))
        })?;
        if !carry_accounts {
            ensure_target_denomination(segments, &currency, &paths_to_currencies)?;
        }
        add_denomination_balance(&mut balances, &(segments.clone(), currency), balance)?;
    }
    if root_period {
        let rows = sqlx::query!(
            r#"SELECT line.account_ref AS account_id,
                      COALESCE(line.original_currency, journal.currency) AS "currency!",
                      COALESCE(SUM(CASE line.side
                          WHEN 'debit' THEN COALESCE(line.original_amount, line.amount)
                          WHEN 'credit' THEN -COALESCE(line.original_amount, line.amount)
                      END), 0) AS "balance!: StoredDecimal"
               FROM journal_lines line
               JOIN journal_books journal ON journal.id = line.journal_book_id AND journal.schema_id = $1
               JOIN periods period ON period.id = journal.accounting_period_id AND period.schema_id = journal.schema_id
               WHERE line.schema_id = $1 AND period.period_end < $2
                 AND journal.closed_at IS NOT NULL
                 AND (NOT $3 OR NOT EXISTS (
                     SELECT 1 FROM carry_account_rows row
                     JOIN carry_account_runs run ON run.id = row.run_id
                     WHERE run.source_schema_id = journal.schema_id
                       AND (row.closing_journal_id = journal.id OR row.closing_reversal_id = journal.id)
                 ))
                 AND line.deleted = FALSE
               GROUP BY line.account_ref,
                        COALESCE(line.original_currency, journal.currency)"#,
            relations.schema_id(),
            period.start.to_sqlx() as _,
            closing_accounts,
        )
        .fetch_all(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to aggregate source opening denomination activity: {error}"
            ))
        })?;
        for row in rows {
            let account_id = row.account_id;
            let balance = money_from_decimal(row.balance.0, &row.currency).map_err(crate::error::internal)?;
            let currency = balance.currency().iso_alpha_code.to_string();
            if currency == period.currency {
                continue;
            }
            let segments = account_paths.get(&account_id).ok_or_else(|| {
                crate::error::internal(format!(
                    "Account {account_id} from opening denomination activity is missing from the account hierarchy"
                ))
            })?;
            if !carry_accounts {
                ensure_target_denomination(segments, &currency, &paths_to_currencies)?;
            }
            add_denomination_balance(&mut balances, &(segments.clone(), currency), balance)?;
        }
    }
    Ok(balances)
}

fn add_denomination_balance(
    balances: &mut BTreeMap<DenominationBalanceKey, IsoMoney>,
    key: &DenominationBalanceKey,
    amount: IsoMoney,
) -> Result<(), Status> {
    require_iso_currency_code(&key.1).map_err(crate::error::internal)?;
    if amount.currency().iso_alpha_code != key.1 {
        return Err(crate::error::data_loss(
            "Denomination key does not match money currency",
        ));
    }
    let current = balances
        .entry(key.clone())
        .or_insert(IsoMoney::from_decimal(Decimal::ZERO, amount.currency()));
    *current = current.add(amount).map_err(crate::error::money)?;
    Ok(())
}

fn ensure_target_denomination(
    target_segments: &AccountNumber,
    expected_currency: &str,
    paths_to_currencies: &BTreeMap<AccountNumber, String>,
) -> Result<(), Status> {
    let target_currency = paths_to_currencies.get(target_segments).ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-b2ba04a65374",
            &[("v0", format!("{:?}", target_segments))],
        )
    })?;
    ensure_matching_denomination_currency(
        target_segments,
        expected_currency,
        target_segments,
        target_currency,
    )
}

async fn load_closed_balances(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
) -> Result<BTreeMap<AccountNumber, IsoMoney>, Status> {
    Ok(load_closed_balance_rows(tx, period)
        .await?
        .into_iter()
        .map(|row| (row.account_number, row.balance))
        .collect())
}

async fn load_closed_balance_rows(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
) -> Result<Vec<ClosedBalanceRow>, Status> {
    let rows = sqlx::query!(
        r#"SELECT account_number AS "account_number: AccountNumber", currency,
                  closing_balance AS "closing_balance: StoredDecimal"
           FROM period_balances
           WHERE period_id = $1
           ORDER BY currency, account_number"#,
        period.id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load source account balances: {error}"))
    })?;
    let rows = rows
        .into_iter()
        .map(|row| {
            read_closed_book_balance(
                row.account_number,
                &row.currency,
                row.closing_balance,
                &period.currency,
            )
        })
        .collect::<Result<Vec<_>, Status>>()?;
    ensure_closed_balance_currency(period.id, &period.currency, &rows)?;
    Ok(rows)
}

async fn load_effective_balance_rows(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
) -> Result<Vec<ClosedBalanceRow>, Status> {
    match period.status {
        PeriodStatus::Closed => load_closed_balance_rows(tx, period).await,
        PeriodStatus::Open => Ok(account_balances(tx, period.clone())
            .await?
            .into_iter()
            .filter(|(_, balance)| !balance.is_zero())
            .map(|(account_number, balance)| ClosedBalanceRow {
                account_number,
                balance,
            })
            .collect()),
    }
}

async fn load_closed_denomination_balance_rows(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
) -> Result<Vec<ClosedDenominationBalanceRow>, Status> {
    if !period.denomination_balances_frozen {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-4453e2d8d73e",
            &[("v0", format!("{}", period.id))],
        ));
    }
    let rows = sqlx::query!(
        r#"SELECT account_number AS "account_number: AccountNumber", denomination_currency,
                  closing_quantity AS "closing_quantity: StoredDecimal"
           FROM denomination_balances
           WHERE period_id = $1
           ORDER BY denomination_currency, account_number"#,
        period.id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to load source denomination balances: {error}"
        ))
    })?;
    rows.into_iter()
        .map(|row| {
            read_closed_denomination_balance(
                row.account_number,
                &row.denomination_currency,
                row.closing_quantity,
            )
        })
        .collect()
}

/// Uses the stored currency and rejects a mismatch with the expected currency.
fn read_closed_book_balance(
    account_number: AccountNumber,
    stored_currency: &str,
    closing_balance: StoredDecimal,
    currency: &str,
) -> Result<ClosedBalanceRow, Status> {
    let balance =
        money_from_decimal(closing_balance.0, stored_currency).map_err(crate::error::internal)?;
    let expected = crate::column_types::money::require_iso_currency_code(currency)
        .map_err(crate::error::internal)?;
    if balance.currency() != expected {
        return Err(crate::error::data_loss(format!(
            "Stored money uses {}, but expected {}",
            balance.currency().iso_alpha_code,
            expected.iso_alpha_code
        )));
    }
    Ok(ClosedBalanceRow {
        account_number,
        balance,
    })
}

fn read_closed_denomination_balance(
    account_number: AccountNumber,
    denomination_currency: &str,
    closing_quantity: StoredDecimal,
) -> Result<ClosedDenominationBalanceRow, Status> {
    Ok(ClosedDenominationBalanceRow {
        account_number,
        balance: money_from_decimal(closing_quantity.0, denomination_currency)
            .map_err(crate::error::internal)?,
    })
}

async fn load_effective_denomination_balance_rows(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
) -> Result<Vec<ClosedDenominationBalanceRow>, Status> {
    match period.status {
        PeriodStatus::Closed => load_closed_denomination_balance_rows(tx, period).await,
        PeriodStatus::Open => Ok(account_denomination_balances(tx, period.clone())
            .await?
            .into_iter()
            .filter(|(_, balance)| !balance.is_zero())
            .map(
                |((account_number, _), balance)| ClosedDenominationBalanceRow {
                    account_number,
                    balance,
                },
            )
            .collect()),
    }
}

fn ensure_closed_balance_currency(
    period_id: i64,
    expected_currency: &str,
    rows: &[ClosedBalanceRow],
) -> Result<(), Status> {
    let expected = require_iso_currency_code(expected_currency).map_err(crate::error::internal)?;
    if let Some(row) = rows.iter().find(|row| row.balance.currency() != expected) {
        let segments = &row.account_number;
        let stored_currency = row.balance.currency().iso_alpha_code;
        return Err(crate::error::data_loss(format!(
            "Accounting period {period_id} contains balance {:?} in {stored_currency}, but its profile book currency is {expected_currency}",
            segments
        )));
    }
    Ok(())
}

async fn calculate_open_period_balances(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
    carry: OpeningCarry,
    previous_aggregates: &BTreeMap<AccountNumber, IsoMoney>,
) -> Result<BTreeMap<AccountNumber, IsoMoney>, Status> {
    let relations = resolve_accounting_relations_for_schema_id(tx, period.schema_id).await?;
    let accounts =
        crate::modules::accounting::accounts::tracking::resolve_account_tracking_relation(
            &mut **tx,
            &period.profile_name,
        )
        .await?;
    let account_paths =
        crate::modules::accounting::accounts::tracking::load_account_numbers(&mut **tx, &accounts)
            .await?;
    let zero = zero_money(&period.currency)?;
    let mut direct_balances = account_paths
        .values()
        .cloned()
        .map(|segments| (segments, zero))
        .collect::<BTreeMap<_, _>>();
    let root_period = matches!(&carry, OpeningCarry::None);

    let closing_accounts = crate::modules::carry_accounts::touches_source(tx, period.schema_id).await?;
    let rows = sqlx::query!(
        r#"SELECT line.account_ref AS account_id, journal.currency,
                  COALESCE(
                      COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'debit'), 0)
                      - COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'credit'), 0),
                      0
                  ) AS "balance!: StoredDecimal"
           FROM journal_lines line
           JOIN journal_books journal ON journal.id = line.journal_book_id AND journal.schema_id = $1
           JOIN periods period ON period.id = journal.accounting_period_id AND period.schema_id = journal.schema_id
           WHERE line.schema_id = $1 AND period.period_start >= $2 AND period.period_end <= $3
             AND journal.closed_at IS NOT NULL
             AND (NOT $4 OR NOT EXISTS (
                 SELECT 1 FROM carry_account_rows row
                 JOIN carry_account_runs run ON run.id = row.run_id
                 WHERE run.source_schema_id = journal.schema_id
                   AND (row.closing_journal_id = journal.id OR row.closing_reversal_id = journal.id)
             ))
             AND line.deleted = FALSE
           GROUP BY line.account_ref, journal.currency"#,
        relations.schema_id(),
        period.start.to_sqlx() as _,
        period.end.to_sqlx() as _,
        closing_accounts,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to aggregate source period activity: {error}"
        ))
    })?;
    for row in rows {
        let account_id = row.account_id;
        let balance = money_from_decimal(row.balance.0, &row.currency).map_err(crate::error::internal)?;
        ensure_stored_currency(&balance, &period.currency)?;
        let segments = account_paths.get(&account_id).ok_or_else(|| {
            crate::error::internal(format!(
                "Account {account_id} from source period activity is missing from the account hierarchy"
            ))
        })?;
        add_money_balance(&mut direct_balances, segments, balance)?;
    }
    if root_period {
        let rows = sqlx::query!(
            r#"SELECT line.account_ref AS account_id, journal.currency,
                      COALESCE(
                          COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'debit'), 0)
                          - COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'credit'), 0),
                          0
                      ) AS "balance!: StoredDecimal"
               FROM journal_lines line
               JOIN journal_books journal ON journal.id = line.journal_book_id AND journal.schema_id = $1
               JOIN periods period ON period.id = journal.accounting_period_id AND period.schema_id = journal.schema_id
               WHERE line.schema_id = $1 AND period.period_end < $2
                 AND journal.closed_at IS NOT NULL
                 AND (NOT $3 OR NOT EXISTS (
                     SELECT 1 FROM carry_account_rows row
                     JOIN carry_account_runs run ON run.id = row.run_id
                     WHERE run.source_schema_id = journal.schema_id
                       AND (row.closing_journal_id = journal.id OR row.closing_reversal_id = journal.id)
                 ))
                 AND line.deleted = FALSE
               GROUP BY line.account_ref, journal.currency"#,
            relations.schema_id(),
            period.start.to_sqlx() as _,
            closing_accounts,
        )
        .fetch_all(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to aggregate source opening activity: {error}"
            ))
        })?;
        for row in rows {
            let account_id = row.account_id;
            let balance = money_from_decimal(row.balance.0, &row.currency).map_err(crate::error::internal)?;
            ensure_stored_currency(&balance, &period.currency)?;
            let segments = account_paths.get(&account_id).ok_or_else(|| {
                crate::error::internal(format!(
                    "Account {account_id} from opening activity is missing from the account hierarchy"
                ))
            })?;
            add_money_balance(&mut direct_balances, segments, balance)?;
        }
    }

    match carry {
        OpeningCarry::None => {}
        OpeningCarry::SamePath => {
            for (segments, opening) in previous_aggregates.clone() {
                add_money_balance(&mut direct_balances, &segments, opening)?;
            }
        }
        OpeningCarry::Year(openings) => {
            for (segments, opening) in openings.book {
                if !direct_balances.contains_key(&segments) {
                    return Err(carry_forward_rules::missing_target(&segments));
                }
                add_money_balance(&mut direct_balances, &segments, opening)?;
            }
        }
    }

    Ok(direct_balances)
}

fn add_money_balance(
    balances: &mut BTreeMap<AccountNumber, IsoMoney>,
    segments: &AccountNumber,
    amount: IsoMoney,
) -> Result<(), Status> {
    let balance = balances.get_mut(segments).ok_or_else(|| {
        crate::error::internal(format!(
            "Account {:?} is missing from the account hierarchy",
            segments
        ))
    })?;
    *balance = balance.add(amount).map_err(crate::error::money)?;
    Ok(())
}

async fn ensure_no_legacy_opening_activity(
    tx: &mut Transaction<'_, Postgres>,
    target: &PeriodContext,
) -> Result<(), Status> {
    let relations = resolve_accounting_relations_for_schema_id(tx, target.schema_id).await?;
    let exists = sqlx::query_scalar!(
        r#"SELECT EXISTS (
               SELECT 1 FROM journal_books journal
               JOIN journal_lines line ON line.journal_book_id = journal.id AND line.schema_id = $1
               JOIN periods period ON period.id = journal.accounting_period_id AND period.schema_id = journal.schema_id
               WHERE journal.schema_id = $1 AND period.period_end < $2 AND line.deleted = FALSE
           ) AS "exists!""#,
        relations.schema_id(),
        target.start.to_sqlx() as _,
    ).fetch_one(&mut **tx).await.map_err(row_error)?;
    if exists {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-551cf0a98c03",
        ));
    }
    Ok(())
}

/// Whether `target` begins a new financial year after `previous`: a year
/// follows a year of another profile, with its own account tree. Periods inside
/// one profile continue by account path.
fn opens_new_year(target: &PeriodContext, previous: &PeriodContext) -> bool {
    target.schema_id != previous.schema_id
}

/// Openings of a new financial year from its carry-forward tables; without
/// any, every account opens at zero.
async fn year_carry(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
) -> Result<OpeningCarry, Status> {
    let openings = carry_forward_rules::year_openings(tx, period).await?;
    Ok(OpeningCarry::Year(openings.unwrap_or_default()))
}

/// How a period without a predecessor opens: from its carry-forward tables
/// when it has them, otherwise from journals dated before it.
async fn root_carry(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
) -> Result<OpeningCarry, Status> {
    let Some(openings) = carry_forward_rules::year_openings(tx, period).await? else {
        return Ok(OpeningCarry::None);
    };
    ensure_no_legacy_opening_activity(tx, period).await?;
    Ok(OpeningCarry::Year(openings))
}

/// Openings of a first year from its manual carry-forward values. `None` when
/// it has none and opens from journals dated before it instead.
pub(super) async fn initial_openings(
    tx: &mut Transaction<'_, Postgres>,
    period_id: i64,
    known_paths: &BTreeSet<AccountNumber>,
) -> Result<Option<InitialOpenings>, Status> {
    let period_id = super::closing::opening_period_id(tx, period_id).await?;
    let target = load_period_context(tx, period_id).await?;
    let Some(openings) = carry_forward_rules::year_openings(tx, &target).await? else {
        return Ok(None);
    };
    ensure_no_legacy_opening_activity(tx, &target).await?;
    Ok(Some(InitialOpenings {
        book: direct_opening_rows(openings.book, known_paths, &target.currency)?,
        denomination: denomination_rows(openings.quantities),
    }))
}

/// Keeps openings on their exact defined target accounts.
fn direct_opening_rows(
    openings: BTreeMap<AccountNumber, IsoMoney>,
    known_paths: &BTreeSet<AccountNumber>,
    currency: &str,
) -> Result<Vec<ClosedBalanceRow>, Status> {
    let zero = zero_money(currency)?;
    let mut direct = known_paths
        .iter()
        .cloned()
        .map(|segments| (segments, zero))
        .collect::<BTreeMap<_, _>>();
    for (segments, opening) in openings {
        if !direct.contains_key(&segments) {
            return Err(carry_forward_rules::missing_target(&segments));
        }
        add_money_balance(&mut direct, &segments, opening)?;
    }
    Ok(direct
        .into_iter()
        .filter(|(_, balance)| !balance.is_zero())
        .map(|(account_number, balance)| ClosedBalanceRow {
            account_number,
            balance,
        })
        .collect())
}

fn denomination_rows(
    quantities: BTreeMap<DenominationBalanceKey, IsoMoney>,
) -> Vec<ClosedDenominationBalanceRow> {
    quantities
        .into_iter()
        .map(
            |((account_number, _), balance)| ClosedDenominationBalanceRow {
                account_number,
                balance,
            },
        )
        .collect()
}

pub(crate) async fn load_account_denomination_currencies(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
) -> Result<BTreeMap<AccountNumber, String>, Status> {
    let relations = resolve_accounting_relations_for_schema_id(tx, period.schema_id).await?;
    let table = accounts_table(tx, relations.profile_name()).await?;
    sqlx::query_as::<_, (AccountNumber, String)>(sqlx::AssertSqlSafe(format!(
        r#"SELECT number, denomination_currency
           FROM {table}
           WHERE deleted = FALSE"#,
    )))
    .fetch_all(&mut **tx)
    .await
    .map(|rows| rows.into_iter().collect())
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to load target account denomination currencies: {error}"
        ))
    })
}

/// Produces the complete opening-balance rows a period calculation receives
/// from its predecessor: by account path inside one profile, from the
/// carry-forward tables when a new financial year begins.
pub(super) async fn period_opening_balances(
    tx: &mut Transaction<'_, Postgres>,
    target_period_id: i64,
    target_schema_id: i64,
    previous_period_id: i64,
    known_target_paths: &BTreeSet<AccountNumber>,
) -> Result<Vec<ClosedBalanceRow>, Status> {
    let target_period_id = super::closing::opening_period_id(tx, target_period_id).await?;
    let target = load_period_context(tx, target_period_id).await?;
    if target.schema_id != target_schema_id {
        return Err(crate::error::internal(format!(
            "Target period {target_period_id} changed profile while carrying balances forward"
        )));
    }
    let previous = load_period_context(tx, previous_period_id).await?;
    if opens_new_year(&target, &previous) {
        let openings = carry_forward_rules::year_openings(tx, &target)
            .await?
            .unwrap_or_default();
        return direct_opening_rows(openings.book, known_target_paths, &target.currency);
    }
    if previous.currency != target.currency {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-c3a60a15ca82",
            &[
                ("v0", format!("{}", previous.currency)),
                ("v1", format!("{}", target.currency)),
            ],
        ));
    }
    load_effective_balance_rows(tx, &previous).await
}

/// Produces exact-account foreign-currency opening quantities for a period
/// calculation. Values are copied unchanged; carry-forward never converts them.
pub(super) async fn period_opening_denomination_balances(
    tx: &mut Transaction<'_, Postgres>,
    target_period_id: i64,
    target_schema_id: i64,
    previous_period_id: i64,
) -> Result<Vec<ClosedDenominationBalanceRow>, Status> {
    let target_period_id = super::closing::opening_period_id(tx, target_period_id).await?;
    let target = load_period_context(tx, target_period_id).await?;
    if target.schema_id != target_schema_id {
        return Err(crate::error::internal(format!(
            "Target period {target_period_id} changed profile while carrying denomination balances forward"
        )));
    }
    let previous = load_period_context(tx, previous_period_id).await?;
    if opens_new_year(&target, &previous) {
        let openings = carry_forward_rules::year_openings(tx, &target)
            .await?
            .unwrap_or_default();
        return Ok(denomination_rows(openings.quantities));
    }
    let previous_rows = load_effective_denomination_balance_rows(tx, &previous).await?;
    if crate::modules::carry_accounts::mode(tx, target.schema_id).await?.is_none() {
        for row in &previous_rows {
            ensure_known_target_denomination(
                tx,
                &target,
                &row.account_number,
                row.balance.currency().iso_alpha_code,
            )
            .await?;
        }
    }
    Ok(previous_rows)
}

async fn ensure_known_target_denomination(
    tx: &mut Transaction<'_, Postgres>,
    target: &PeriodContext,
    segments: &AccountNumber,
    expected_currency: &str,
) -> Result<(), Status> {
    let target_currency = account_denomination_currency(tx, target, segments).await?;
    ensure_matching_denomination_currency(segments, expected_currency, segments, &target_currency)
}

async fn account_denomination_currency(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
    segments: &AccountNumber,
) -> Result<String, Status> {
    let relations = resolve_accounting_relations_for_schema_id(tx, period.schema_id).await?;
    let table = accounts_table(tx, relations.profile_name()).await?;
    sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
        r#"SELECT denomination_currency
           FROM {table}
           WHERE number = $1 AND deleted = FALSE"#,
    )))
    .bind(segments.as_str())
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to locate account currency: {error}")))?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-7894e98db4af",
            &[
                ("v0", format!("{:?}", segments)),
                ("v1", format!("{}", relations.profile_name())),
            ],
        )
    })
}

fn ensure_matching_denomination_currency(
    source_segments: &AccountNumber,
    source_currency: &str,
    target_segments: &AccountNumber,
    target_currency: &str,
) -> Result<(), Status> {
    require_iso_currency_code(source_currency).map_err(crate::error::internal)?;
    require_iso_currency_code(target_currency).map_err(crate::error::internal)?;
    if source_currency == target_currency {
        return Ok(());
    }
    Err(crate::i18n::status_args(
        tonic::Code::FailedPrecondition,
        "server-template-42010a96b7da",
        &[
            ("v0", format!("{:?}", source_segments)),
            ("v1", format!("{}", source_currency)),
            ("v2", format!("{:?}", target_segments)),
            ("v3", format!("{}", target_currency)),
        ],
    ))
}

pub(crate) async fn load_period_context(
    tx: &mut Transaction<'_, Postgres>,
    period_id: i64,
) -> Result<PeriodContext, Status> {
    let row = sqlx::query!(
        r#"SELECT period.id, period.schema_id, period.period_start AS "period_start: jiff_sqlx::Date",
                  period.period_end AS "period_end: jiff_sqlx::Date",
                  period.status AS "status: PeriodStatus", period.previous_period_id, schema_meta.name AS profile_name,
                  schema_meta.accounting_currency,
                  period.denomination_balances_frozen
           FROM periods period
           JOIN schemas schema_meta ON schema_meta.id = period.schema_id
           WHERE period.id = $1"#,
        period_id,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load accounting period: {error}")))?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-c29b65925082",
            &[("v0", format!("{}", period_id))],
        )
    })?;
    let currency = row
        .accounting_currency
        .ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-eb7e445f716e")
        })?;
    require_iso_currency_code(&currency).map_err(crate::error::internal)?;
    let profile_name = row.profile_name;
    crate::capabilities::runtime::selection::require_enabled_on(
        &mut **tx,
        &profile_name,
        "accounting",
    )
    .await?;
    Ok(PeriodContext {
        id: row.id,
        schema_id: row.schema_id,
        start: row.period_start.to_jiff(),
        end: row.period_end.to_jiff(),
        status: row.status,
        previous_period_id: row.previous_period_id,
        profile_name,
        currency,
        denomination_balances_frozen: row.denomination_balances_frozen,
    })
}

pub(crate) fn ensure_target_is_mutable(target: &PeriodContext) -> Result<(), Status> {
    if target.status == PeriodStatus::Open {
        Ok(())
    } else {
        Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-650c1a31dbc1",
            &[("v0", format!("{}", target.id))],
        ))
    }
}

pub(crate) async fn lock_carry_forward_rules(
    tx: &mut Transaction<'_, Postgres>,
    target_period_id: i64,
) -> Result<(), Status> {
    let period = load_period_context(tx, target_period_id).await?;
    if !crate::modules::carry_manual::enabled(tx, period.schema_id).await? { return Ok(()); }
    let lock_name = format!("carry-forward-rules:{target_period_id}");
    sqlx::query!("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", lock_name)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to lock carry-forward rules: {error}"))
        })?;
    Ok(())
}

pub(crate) fn parsed_number(account: &str, field: &str) -> Result<AccountNumber, Status> {
    AccountNumber::parse(account)
        .map_err(|error| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-extra-a20d6afb7c2e",
                &[
                    ("v0", format!("{}", field)),
                    ("detail1", format!("{}", error)),
                ],
            )
        })
}

pub(crate) fn external_account(segments: AccountNumber) -> Result<String, Status> {
    Ok(segments.to_string())
}

pub(crate) fn validate_period_id(period_id: i64) -> Result<(), Status> {
    if period_id > 0 {
        Ok(())
    } else {
        Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-557d463c59d2",
        ))
    }
}

async fn accounts_table(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
) -> Result<String, Status> {
    let accounts =
        crate::modules::accounting::accounts::tracking::resolve_account_tracking_relation(
            &mut **tx,
            profile_name,
        )
        .await?;
    let (source_table, source_column) = crate::modules::accounting::account_source_for_profile(
        &mut **tx,
        profile_name,
    )
    .await?
    .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-0e4b405d09a8"))?;
    let quote = crate::catalog::shared::schema_qualifier::quote_identifier;
    Ok(format!(
        "(SELECT account.* FROM {} account JOIN {}.{} source ON source.{} = account.id AND source.deleted = FALSE)",
        accounts.table(), quote(profile_name), quote(&source_table), quote(&source_column),
    ))
}

pub(crate) fn zero_money(currency: &str) -> Result<IsoMoney, Status> {
    money_from_decimal(Decimal::ZERO, currency).map_err(crate::error::internal)
}

pub(crate) fn row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Failed to read opening balance data: {error}"))
}

pub(crate) fn internal_start(error: sqlx::Error) -> Status {
    crate::error::internal(format!(
        "Failed to start opening balance transaction: {error}"
    ))
}

pub(crate) fn internal_commit(error: sqlx::Error) -> Status {
    crate::error::internal(format!(
        "Failed to commit opening balance transaction: {error}"
    ))
}

#[cfg(test)]
mod tests;
