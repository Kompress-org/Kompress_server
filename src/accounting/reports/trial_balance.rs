//! Predvaha (trial balance) presentation.

use std::collections::BTreeSet;

use common::proto::komp_ac::accounting::{
    GetTrialBalanceRequest, GetTrialBalanceResponse, TrialBalanceRow, TrialBalanceTotals,
};
use rust_decimal::Decimal;
use sqlx::PgPool;
use tonic::Status;

use super::period_snapshot::{PeriodSnapshot, load_period_snapshot};
use crate::accounting::AccountPath;

#[derive(Default)]
struct TrialBalanceAmounts {
    opening_debit: Decimal,
    opening_credit: Decimal,
    period_debit: Decimal,
    period_credit: Decimal,
    closing_debit: Decimal,
    closing_credit: Decimal,
}

pub async fn get_trial_balance(
    db_pool: &PgPool,
    request: GetTrialBalanceRequest,
) -> Result<GetTrialBalanceResponse, Status> {
    let snapshot = load_period_snapshot(db_pool, request.period_id).await?;
    build_trial_balance(snapshot)
}

fn build_trial_balance(
    mut snapshot: PeriodSnapshot,
) -> Result<GetTrialBalanceResponse, Status> {
    snapshot.balances.sort_by(|left, right| {
        left.account_segments
            .cmp(&right.account_segments)
            .then_with(|| left.currency.cmp(&right.currency))
    });
    let summary_accounts = snapshot
        .balances
        .iter()
        .flat_map(|balance| {
            (1..balance.account_segments.len())
                .map(|length| balance.account_segments[..length].to_vec())
        })
        .collect::<BTreeSet<_>>();
    let mut totals = TrialBalanceAmounts::default();
    let mut rows = Vec::with_capacity(snapshot.balances.len());

    for balance in snapshot.balances {
        if balance.currency != snapshot.currency {
            return Err(crate::error::internal(format!(
                "Trial balance row uses {}, but the profile accounting currency is {}",
                balance.currency, snapshot.currency
            )));
        }
        let path = AccountPath::from_segments(balance.account_segments.clone())
            .map_err(crate::error::internal)?;
        let expected_closing = balance
            .opening_balance
            .checked_add(balance.period_debit)
            .and_then(|amount| amount.checked_sub(balance.period_credit))
            .ok_or_else(|| crate::error::internal("Trial balance amount overflow"))?;
        if expected_closing != balance.closing_balance {
            return Err(crate::error::internal(format!(
                "Trial balance row '{}' has an inconsistent closing balance",
                path.as_external()
            )));
        }
        let (opening_debit, opening_credit) = split_signed_balance(balance.opening_balance)?;
        let (closing_debit, closing_credit) = split_signed_balance(balance.closing_balance)?;

        if balance.account_segments.len() == 1 {
            add_amount(&mut totals.opening_debit, opening_debit)?;
            add_amount(&mut totals.opening_credit, opening_credit)?;
            add_amount(&mut totals.period_debit, balance.period_debit)?;
            add_amount(&mut totals.period_credit, balance.period_credit)?;
            add_amount(&mut totals.closing_debit, closing_debit)?;
            add_amount(&mut totals.closing_credit, closing_credit)?;
        }

        rows.push(TrialBalanceRow {
            account: path.as_external(),
            depth: balance.account_segments.len() as u32,
            is_summary: summary_accounts.contains(&balance.account_segments),
            currency: balance.currency,
            opening_debit: decimal_text(opening_debit),
            opening_credit: decimal_text(opening_credit),
            period_debit: decimal_text(balance.period_debit),
            period_credit: decimal_text(balance.period_credit),
            closing_debit: decimal_text(closing_debit),
            closing_credit: decimal_text(closing_credit),
        });
    }

    Ok(GetTrialBalanceResponse {
        period: Some(snapshot.period),
        currency: snapshot.currency,
        rows,
        totals: Some(TrialBalanceTotals {
            opening_debit: decimal_text(totals.opening_debit),
            opening_credit: decimal_text(totals.opening_credit),
            period_debit: decimal_text(totals.period_debit),
            period_credit: decimal_text(totals.period_credit),
            closing_debit: decimal_text(totals.closing_debit),
            closing_credit: decimal_text(totals.closing_credit),
        }),
    })
}

fn split_signed_balance(amount: Decimal) -> Result<(Decimal, Decimal), Status> {
    if amount < Decimal::ZERO {
        let credit = Decimal::ZERO
            .checked_sub(amount)
            .ok_or_else(|| crate::error::internal("Trial balance amount overflow"))?;
        Ok((Decimal::ZERO, credit))
    } else {
        Ok((amount, Decimal::ZERO))
    }
}

fn add_amount(total: &mut Decimal, amount: Decimal) -> Result<(), Status> {
    *total = (*total)
        .checked_add(amount)
        .ok_or_else(|| crate::error::internal("Trial balance total overflow"))?;
    Ok(())
}

fn decimal_text(amount: Decimal) -> String {
    amount.normalize().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::period_snapshot::AccountBalance;
    use common::proto::komp_ac::accounting::{
        AccountingPeriod, AccountingPeriodStatus, AccountingPeriodType,
    };

    fn period(status: AccountingPeriodStatus) -> AccountingPeriod {
        AccountingPeriod {
            id: 7,
            profile_name: "acme".to_string(),
            period_start: "2026-01-01".to_string(),
            period_end: "2026-12-31".to_string(),
            status: status.into(),
            previous_period_id: 0,
            closed_at: "2027-01-10T12:00:00Z".to_string(),
            closed_by_user_id: "00000000-0000-0000-0000-000000000001".to_string(),
            period_type: AccountingPeriodType::Year.into(),
        }
    }

    fn balance(
        account_segments: &[&str],
        opening_balance: i64,
        period_debit: i64,
        period_credit: i64,
        closing_balance: i64,
    ) -> AccountBalance {
        AccountBalance {
            account_segments: account_segments
                .iter()
                .map(|segment| (*segment).to_string())
                .collect(),
            currency: "EUR".to_string(),
            opening_balance: Decimal::from(opening_balance),
            period_debit: Decimal::from(period_debit),
            period_credit: Decimal::from(period_credit),
            closing_balance: Decimal::from(closing_balance),
        }
    }

    fn snapshot(
        status: AccountingPeriodStatus,
        balances: Vec<AccountBalance>,
    ) -> PeriodSnapshot {
        PeriodSnapshot {
            period: period(status),
            currency: "EUR".to_string(),
            balances,
        }
    }

    #[test]
    fn builds_hierarchical_trial_balance_and_root_totals() {
        let report = build_trial_balance(snapshot(
            AccountingPeriodStatus::Closed,
            vec![
                balance(&["200"], -50, 5, 20, -65),
                balance(&["100", "1"], 50, 20, 5, 65),
                balance(&["100"], 50, 20, 5, 65),
            ],
        ))
        .unwrap();

        assert_eq!(report.rows.len(), 3);
        assert_eq!(report.rows[0].account, "100");
        assert!(report.rows[0].is_summary);
        assert_eq!(report.rows[1].account, "100/1");
        assert!(!report.rows[1].is_summary);
        assert_eq!(report.rows[2].opening_credit, "50");
        assert_eq!(report.rows[2].closing_credit, "65");

        let totals = report.totals.unwrap();
        assert_eq!(totals.opening_debit, "50");
        assert_eq!(totals.opening_credit, "50");
        assert_eq!(totals.period_debit, "25");
        assert_eq!(totals.period_credit, "25");
        assert_eq!(totals.closing_debit, "65");
        assert_eq!(totals.closing_credit, "65");
    }

    #[test]
    fn presents_open_periods_as_live_trial_balances() {
        let report = build_trial_balance(snapshot(
            AccountingPeriodStatus::Open,
            vec![balance(&["100"], 0, 10, 0, 10)],
        ))
        .unwrap();

        assert_eq!(report.period.unwrap().status, AccountingPeriodStatus::Open as i32);
        assert_eq!(report.rows[0].closing_debit, "10");
    }

    #[test]
    fn rejects_inconsistent_frozen_balance() {
        let error = build_trial_balance(snapshot(
            AccountingPeriodStatus::Closed,
            vec![balance(&["100"], 0, 10, 0, 9)],
        ))
        .unwrap_err();

        assert_eq!(error.code(), tonic::Code::Internal);
    }
}
