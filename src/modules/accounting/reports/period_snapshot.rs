//! Consistent access to live and frozen balances shared by financial reports.

use crate::column_types::money::IsoMoney;
use crate::column_types::stored_money::read_money;
use common::proto::komp_ac::accounting::{AccountingPeriod, AccountingPeriodStatus};
use sqlx::{PgPool, Row};
use tonic::Status;

use crate::modules::accounting::periods::lifecycle::{load_period, parse_accounting_date};
use crate::modules::accounting::periods::{
    CalculatedAccountBalance, JournalScope, calculate_period_balances,
};
use crate::modules::accounting::relations::resolve_accounting_relations_in_transaction;

#[derive(Clone)]
pub(crate) struct AccountBalance {
    pub(crate) account_segments: Vec<String>,
    pub(crate) currency: String,
    pub(crate) opening_balance: IsoMoney,
    pub(crate) period_debit: IsoMoney,
    pub(crate) period_credit: IsoMoney,
    pub(crate) closing_balance: IsoMoney,
}

impl From<CalculatedAccountBalance> for AccountBalance {
    fn from(balance: CalculatedAccountBalance) -> Self {
        Self {
            account_segments: balance.account_segments,
            currency: balance.opening.currency().iso_alpha_code.to_string(),
            opening_balance: balance.opening,
            period_debit: balance.debit,
            period_credit: balance.credit,
            closing_balance: balance.closing,
        }
    }
}

#[derive(Clone)]
pub(crate) struct PeriodSnapshot {
    pub(crate) period: AccountingPeriod,
    pub(crate) currency: String,
    pub(crate) balances: Vec<AccountBalance>,
}

/// Closed periods read their immutable snapshot. Open periods calculate a
/// repeatable-read preview from closed journals without persisting it.
pub(crate) async fn load_period_snapshot(
    db_pool: &PgPool,
    requester: crate::capabilities::runtime::Module,
    period_id: i64,
) -> Result<PeriodSnapshot, Status> {
    if period_id <= 0 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-ad97f158d62c",
        ));
    }

    let mut tx = db_pool.begin().await.map_err(|error| {
        crate::error::internal(format!("Failed to start accounting report read: {error}"))
    })?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to isolate accounting report read: {error}"))
        })?;

    let snapshot =
        load_period_snapshot_on(&mut tx, requester, period_id, JournalScope::Posted).await?;
    tx.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to finish accounting report read: {error}"))
    })?;
    Ok(snapshot)
}

pub(crate) async fn load_period_snapshot_on(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    requester: crate::capabilities::runtime::Module,
    period_id: i64,
    journal_scope: JournalScope,
) -> Result<PeriodSnapshot, Status> {
    if period_id <= 0 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-ad97f158d62c",
        ));
    }
    let period = load_period(&mut **tx, period_id).await?;
    crate::capabilities::runtime::data_access::require_on(
        tx,
        requester,
        &period.profile_name,
        super::super::data_exports::PERIOD_BALANCES.id(),
    )
    .await?;
    let status = AccountingPeriodStatus::try_from(period.status).map_err(|_| {
        crate::error::internal(format!(
            "Accounting period {period_id} has an invalid status"
        ))
    })?;
    let currency = sqlx::query_scalar::<_, Option<String>>(
        r#"SELECT schema_meta.accounting_currency
           FROM accounting_periods period
           JOIN schemas schema_meta ON schema_meta.id = period.schema_id
           WHERE period.id = $1"#,
    )
    .bind(period_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to load accounting report currency: {error}"
        ))
    })?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-54e354650759",
            &[("v0", format!("{}", period_id))],
        )
    })?;

    let balances = match status {
        AccountingPeriodStatus::Closed => load_frozen_balances(tx, period_id).await?,
        AccountingPeriodStatus::Open => {
            let relations =
                resolve_accounting_relations_in_transaction(tx, &period.profile_name).await?;
            let period_start = parse_accounting_date(&period.period_start, "period_start")?;
            let period_end = parse_accounting_date(&period.period_end, "period_end")?;
            let calculated = calculate_period_balances(
                tx,
                &relations,
                period.id,
                relations.schema_id(),
                period_start,
                period_end,
                (period.previous_period_id > 0).then_some(period.previous_period_id),
                &currency,
                journal_scope,
            )
            .await?;
            calculated.balances.into_iter().map(Into::into).collect()
        }
        AccountingPeriodStatus::Unspecified => {
            return Err(crate::error::internal(format!(
                "Accounting period {period_id} has an invalid status"
            )));
        }
    };

    Ok(PeriodSnapshot {
        period,
        currency,
        balances,
    })
}

async fn load_frozen_balances(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    period_id: i64,
) -> Result<Vec<AccountBalance>, Status> {
    let rows = sqlx::query(
        r#"SELECT account_segments, currency, opening_balance,
                  period_debit, period_credit, closing_balance
           FROM accounting_period_balances
           WHERE period_id = $1
           ORDER BY account_segments, currency"#,
    )
    .bind(period_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load frozen account balances: {error}"))
    })?;
    rows.into_iter()
        .map(|row| {
            let currency: String = row.try_get("currency").map_err(|error| {
                crate::error::internal(format!("Failed to read frozen balance currency: {error}"))
            })?;
            Ok(AccountBalance {
                account_segments: row.try_get("account_segments").map_err(|error| {
                    crate::error::internal(format!(
                        "Failed to read frozen balance account: {error}"
                    ))
                })?,
                opening_balance: read_money(&row, "opening_balance", &currency)?,
                period_debit: read_money(&row, "period_debit", &currency)?,
                period_credit: read_money(&row, "period_credit", &currency)?,
                closing_balance: read_money(&row, "closing_balance", &currency)?,
                currency,
            })
        })
        .collect()
}

pub(crate) async fn load_period_range_on(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    requester: crate::capabilities::runtime::Module,
    profile: &str,
    first_id: i64,
    last_id: i64,
    journal_scope: JournalScope,
) -> Result<(PeriodSnapshot, Vec<AccountingPeriod>), Status> {
    let first_id = if first_id == 0 { last_id } else { first_id };
    let ids: Vec<i64> = sqlx::query_scalar(
        r#"SELECT period.id FROM accounting_periods period
           JOIN schemas profile ON profile.id = period.schema_id
           JOIN accounting_periods first ON first.id = $2 AND first.schema_id = profile.id
           JOIN accounting_periods last ON last.id = $3 AND last.schema_id = profile.id
           WHERE profile.name = $1 AND period.period_start >= first.period_start
             AND period.period_end <= last.period_end
             AND first.financial_year_id IS NOT DISTINCT FROM last.financial_year_id
             AND period.financial_year_id IS NOT DISTINCT FROM first.financial_year_id
           ORDER BY period.period_start"#,
    )
    .bind(profile)
    .bind(first_id)
    .bind(last_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if ids.first() != Some(&first_id) || ids.last() != Some(&last_id) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-029e1a975b09",
        ));
    }
    let mut snapshots = Vec::new();
    for id in ids {
        snapshots.push(load_period_snapshot_on(tx, requester, id, journal_scope).await?);
    }
    merge_period_snapshots(snapshots, journal_scope)
}

fn merge_period_snapshots(
    snapshots: Vec<PeriodSnapshot>,
    journal_scope: JournalScope,
) -> Result<(PeriodSnapshot, Vec<AccountingPeriod>), Status> {
    use crate::column_types::money::{add_money, money_from_decimal, subtract_money};
    use std::collections::{BTreeMap, BTreeSet};
    for (index, snapshot) in snapshots.iter().enumerate() {
        let zero = money_from_decimal(rust_decimal::Decimal::ZERO, &snapshot.currency)
            .map_err(crate::error::internal)?;
        let mut paths = BTreeSet::new();
        for balance in &snapshot.balances {
            let amounts = [
                balance.opening_balance,
                balance.period_debit,
                balance.period_credit,
                balance.closing_balance,
            ];
            if !paths.insert(balance.account_segments.clone())
                || balance.currency != snapshot.currency
                || amounts.iter().any(|m| m.currency() != zero.currency())
            {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-de30244b6d48",
                ));
            }
            let closing = subtract_money(
                add_money(balance.opening_balance, balance.period_debit)
                    .map_err(crate::error::internal)?,
                balance.period_credit,
            )
            .map_err(crate::error::internal)?;
            if closing != balance.closing_balance {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-5593dc13d7b1",
                ));
            }
        }
        for path in &paths {
            if path.is_empty() || (path.len() > 1 && !paths.contains(&path[..path.len() - 1])) {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-b305e0fefff6",
                ));
            }
        }
        if snapshots.len() > 1 {
            let mut opening = zero;
            let mut closing = zero;
            for row in snapshot
                .balances
                .iter()
                .filter(|r| r.account_segments.len() == 1)
            {
                opening =
                    add_money(opening, row.opening_balance).map_err(crate::error::internal)?;
                closing =
                    add_money(closing, row.closing_balance).map_err(crate::error::internal)?;
            }
            let draft_tail = journal_scope == JournalScope::IncludeOpen
                && index + 1 == snapshots.len()
                && snapshot.period.status == i32::from(AccountingPeriodStatus::Open);
            if !opening.is_zero() || (!closing.is_zero() && !draft_tail) {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-0cbee169b14f",
                ));
            }
        }
    }
    let periods: Vec<_> = snapshots.iter().map(|s| s.period.clone()).collect();
    let mut iter = snapshots.into_iter();
    let mut result = iter
        .next()
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-4c9d0ba0ed4b"))?;
    let zero = money_from_decimal(rust_decimal::Decimal::ZERO, &result.currency)
        .map_err(crate::error::internal)?;
    let mut previous = result.period.clone();
    let mut all_closed = previous.status == i32::from(AccountingPeriodStatus::Closed);
    let mut balances: BTreeMap<_, _> = result
        .balances
        .into_iter()
        .map(|b| (b.account_segments.clone(), b))
        .collect();
    for snapshot in iter {
        let period = &snapshot.period;
        if period.profile_name != previous.profile_name
            || snapshot.currency != result.currency
            || period.previous_period_id != previous.id
            || parse_accounting_date(&previous.period_end, "period_end")?
                .tomorrow()
                .map_err(crate::error::internal)?
                != parse_accounting_date(&period.period_start, "period_start")?
        {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-2ce4f2e731c4",
            ));
        }
        let next: BTreeMap<_, _> = snapshot
            .balances
            .into_iter()
            .map(|b| (b.account_segments.clone(), b))
            .collect();
        let paths: BTreeSet<_> = balances.keys().chain(next.keys()).cloned().collect();
        for path in paths {
            let old_closing = balances
                .get(&path)
                .map(|b| b.closing_balance)
                .unwrap_or(zero);
            let opening = next.get(&path).map(|b| b.opening_balance).unwrap_or(zero);
            if old_closing != opening {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-9b5dc153f5b6",
                ));
            }
            let row = balances
                .entry(path.clone())
                .or_insert_with(|| AccountBalance {
                    account_segments: path,
                    currency: result.currency.clone(),
                    opening_balance: zero,
                    period_debit: zero,
                    period_credit: zero,
                    closing_balance: zero,
                });
            if let Some(next) = next.get(&row.account_segments) {
                row.period_debit = add_money(row.period_debit, next.period_debit)
                    .map_err(crate::error::internal)?;
                row.period_credit = add_money(row.period_credit, next.period_credit)
                    .map_err(crate::error::internal)?;
                row.closing_balance = next.closing_balance;
            } else {
                row.closing_balance = zero;
            }
        }
        all_closed &= period.status == i32::from(AccountingPeriodStatus::Closed);
        previous = period.clone();
    }
    let start = result.period.period_start.clone();
    let predecessor = result.period.previous_period_id;
    result.period = previous;
    result.period.period_start = start;
    result.period.previous_period_id = predecessor;
    if periods.len() > 1 {
        result.period.period_type =
            common::proto::komp_ac::accounting::AccountingPeriodType::Partial.into();
    }
    if !all_closed {
        result.period.status = AccountingPeriodStatus::Open.into();
        result.period.closed_at.clear();
        result.period.closed_by_user_id.clear();
    }
    result.balances = balances.into_values().collect();
    Ok((result, periods))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::column_types::money::money_from_decimal;
    use common::proto::komp_ac::accounting::AccountingPeriodType;
    use rust_decimal::Decimal;

    fn month(index: i32) -> PeriodSnapshot {
        let start = jiff::civil::Date::new(2026, index as i8, 1).unwrap();
        let end = if index == 12 {
            jiff::civil::Date::new(2027, 1, 1).unwrap()
        } else {
            jiff::civil::Date::new(2026, index as i8 + 1, 1).unwrap()
        }
        .yesterday()
        .unwrap();
        let money = |value: i32| money_from_decimal(Decimal::from(value), "EUR").unwrap();
        PeriodSnapshot {
            period: AccountingPeriod {
                id: i64::from(index),
                profile_name: "test".into(),
                period_start: start.to_string(),
                period_end: end.to_string(),
                previous_period_id: i64::from(index - 1),
                status: AccountingPeriodStatus::Closed.into(),
                closed_at: "2027-01-02T00:00:00Z".into(),
                period_type: AccountingPeriodType::Month.into(),
                ..Default::default()
            },
            currency: "EUR".into(),
            balances: vec![
                AccountBalance {
                    account_segments: vec!["cash".into()],
                    currency: "EUR".into(),
                    opening_balance: money((index - 1) * 100),
                    period_debit: money(100),
                    period_credit: money(0),
                    closing_balance: money(index * 100),
                },
                AccountBalance {
                    account_segments: vec!["sales".into()],
                    currency: "EUR".into(),
                    opening_balance: money(-(index - 1) * 100),
                    period_debit: money(0),
                    period_credit: money(100),
                    closing_balance: money(-index * 100),
                },
            ],
        }
    }

    #[test]
    fn full_year_sums_twelve_months_without_summing_their_opening_balances() {
        let (year, periods) =
            merge_period_snapshots((1..=12).map(month).collect(), JournalScope::Posted).unwrap();
        assert_eq!(periods.len(), 12);
        assert_eq!(year.period.period_start, "2026-01-01");
        assert_eq!(year.period.period_end, "2026-12-31");
        let row = &year.balances[0];
        assert!(row.opening_balance.is_zero());
        assert_eq!(*row.period_debit.amount(), Decimal::from(1200));
        assert_eq!(row.closing_balance, row.period_debit);
    }

    #[test]
    fn any_open_period_keeps_combined_report_provisional() {
        let mut second = month(2);
        second.period.status = AccountingPeriodStatus::Open.into();
        let (range, _) =
            merge_period_snapshots(vec![month(1), second], JournalScope::Posted).unwrap();
        assert_eq!(range.period.status, i32::from(AccountingPeriodStatus::Open));
        assert!(range.period.closed_at.is_empty());
    }

    #[test]
    fn gaps_wrong_links_currencies_and_inconsistent_carry_forward_are_rejected() {
        assert!(merge_period_snapshots(vec![month(1), month(3)], JournalScope::Posted).is_err());
        let mut second = month(2);
        second.period.previous_period_id = 99;
        assert!(merge_period_snapshots(vec![month(1), second], JournalScope::Posted).is_err());
        let mut second = month(2);
        second.currency = "USD".into();
        assert!(merge_period_snapshots(vec![month(1), second], JournalScope::Posted).is_err());
        let mut second = month(2);
        second.balances[0].opening_balance = money_from_decimal(Decimal::ZERO, "EUR").unwrap();
        assert!(merge_period_snapshots(vec![month(1), second], JournalScope::Posted).is_err());
    }

    #[test]
    fn arbitrary_reporting_range_preserves_its_first_opening() {
        let (range, _) =
            merge_period_snapshots((4..=9).map(month).collect(), JournalScope::Posted).unwrap();
        assert_eq!(range.period.period_start, "2026-04-01");
        assert_eq!(range.period.period_end, "2026-09-30");
        assert_eq!(
            *range.balances[0].opening_balance.amount(),
            Decimal::from(300)
        );
        assert_eq!(*range.balances[0].period_debit.amount(), Decimal::from(600));
        assert_eq!(
            *range.balances[0].closing_balance.amount(),
            Decimal::from(900)
        );
    }
    #[test]
    fn aggregation_cannot_hide_unbalanced_intermediate_periods() {
        let money = |value| money_from_decimal(Decimal::from(value), "EUR").unwrap();
        let mut first = month(1);
        first.balances[0].period_debit = money(110);
        first.balances[0].closing_balance = money(110);
        let mut second = month(2);
        second.balances[0].opening_balance = money(110);
        second.balances[0].period_credit = money(10);
        assert!(merge_period_snapshots(vec![first, second], JournalScope::Posted).is_err());
    }

    #[test]
    fn open_journal_range_keeps_an_unbalanced_final_period_visible() {
        let mut second = month(2);
        second.period.status = AccountingPeriodStatus::Open.into();
        second.period.closed_at.clear();
        second.balances[0].period_debit = money_from_decimal(Decimal::from(125), "EUR").unwrap();
        second.balances[0].closing_balance = money_from_decimal(Decimal::from(225), "EUR").unwrap();
        assert!(
            merge_period_snapshots(vec![month(1), second.clone()], JournalScope::Posted).is_err()
        );
        let (range, _) =
            merge_period_snapshots(vec![month(1), second], JournalScope::IncludeOpen).unwrap();
        assert_eq!(*range.balances[0].period_debit.amount(), Decimal::from(225));
        assert_eq!(
            *range.balances[1].period_credit.amount(),
            Decimal::from(200)
        );
        assert_eq!(range.period.status, i32::from(AccountingPeriodStatus::Open));
    }
}
