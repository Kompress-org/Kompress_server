//! Predvaha (trial balance) presentation.

use std::collections::BTreeSet;

use crate::column_types::money::{
    IsoMoney, money_from_decimal, money_to_proto,
};
use common::proto::komp_ac::accounting::{
    GetTrialBalanceRequest, GetTrialBalanceResponse, TrialBalanceRow, TrialBalanceTotals,
};
use rust_decimal::Decimal;
use sqlx::PgPool;
use tonic::Status;

use crate::modules::accounting::AccountPath;
use crate::modules::accounting::reports::{PeriodSnapshot, load_period_snapshot};

struct TrialBalanceAmounts {
    opening_debit: IsoMoney,
    opening_credit: IsoMoney,
    period_debit: IsoMoney,
    period_credit: IsoMoney,
    closing_debit: IsoMoney,
    closing_credit: IsoMoney,
}

pub async fn get_trial_balance(
    db_pool: &PgPool,
    request: GetTrialBalanceRequest,
) -> Result<GetTrialBalanceResponse, Status> {
    let snapshot = load_period_snapshot(
        db_pool,
        crate::capabilities::runtime::Module::FinancialReports(super::ReportsCapability),
        request.period_id,
    )
    .await?;
    build_trial_balance(snapshot)
}

pub(super) fn build_trial_balance(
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
    let zero =
        money_from_decimal(Decimal::ZERO, &snapshot.currency).map_err(crate::error::internal)?;
    let mut totals = TrialBalanceAmounts {
        opening_debit: zero,
        opening_credit: zero,
        period_debit: zero,
        period_credit: zero,
        closing_debit: zero,
        closing_credit: zero,
    };
    let mut rows = Vec::with_capacity(snapshot.balances.len());

    for balance in super::statements::direct_balances(&snapshot.balances)?.values() {
        let (opening_debit, opening_credit) = split_signed_balance(balance.opening_balance)?;
        let (closing_debit, closing_credit) = split_signed_balance(balance.closing_balance)?;
        add_amount(&mut totals.opening_debit, opening_debit)?;
        add_amount(&mut totals.opening_credit, opening_credit)?;
        add_amount(&mut totals.period_debit, balance.period_debit)?;
        add_amount(&mut totals.period_credit, balance.period_credit)?;
        add_amount(&mut totals.closing_debit, closing_debit)?;
        add_amount(&mut totals.closing_credit, closing_credit)?;
    }
    for balance in snapshot.balances {
        if balance.currency != snapshot.currency {
            return Err(crate::error::internal(format!(
                "Trial balance row uses {}, but the profile accounting currency is {}",
                balance.currency, snapshot.currency
            )));
        }
        let path = AccountPath::from_segments(balance.account_segments.clone())
            .map_err(crate::error::internal)?;
        let opening = balance.opening_balance;
        let debit = balance.period_debit;
        let credit = balance.period_credit;
        let closing = balance.closing_balance;
        if [opening, debit, credit, closing]
            .iter()
            .any(|money| money.currency() != zero.currency())
        {
            return Err(crate::error::internal(
                "Trial balance amount uses a different book currency",
            ));
        }
        let expected_closing = opening
            .add(debit)
            .map_err(crate::error::money)?
            .sub(credit)
            .map_err(crate::error::money)?;
        if expected_closing != closing {
            return Err(crate::error::internal(format!(
                "Trial balance row '{}' has an inconsistent closing balance",
                path.as_external()
            )));
        }
        let (opening_debit, opening_credit) = split_signed_balance(opening)?;
        let (closing_debit, closing_credit) = split_signed_balance(closing)?;

        rows.push(TrialBalanceRow {
            account: path.as_external(),
            depth: balance.account_segments.len() as u32,
            is_summary: summary_accounts.contains(&balance.account_segments),
            currency: balance.currency,
            opening_debit: Some(money_to_proto(&opening_debit)),
            opening_credit: Some(money_to_proto(&opening_credit)),
            period_debit: Some(money_to_proto(&debit)),
            period_credit: Some(money_to_proto(&credit)),
            closing_debit: Some(money_to_proto(&closing_debit)),
            closing_credit: Some(money_to_proto(&closing_credit)),
        });
    }

    Ok(GetTrialBalanceResponse {
        period: Some(snapshot.period),
        currency: snapshot.currency,
        rows,
        totals: Some(TrialBalanceTotals {
            opening_debit: Some(money_to_proto(&totals.opening_debit)),
            opening_credit: Some(money_to_proto(&totals.opening_credit)),
            period_debit: Some(money_to_proto(&totals.period_debit)),
            period_credit: Some(money_to_proto(&totals.period_credit)),
            closing_debit: Some(money_to_proto(&totals.closing_debit)),
            closing_credit: Some(money_to_proto(&totals.closing_credit)),
        }),
    })
}

fn split_signed_balance(amount: IsoMoney) -> Result<(IsoMoney, IsoMoney), Status> {
    let zero = IsoMoney::from_decimal(Decimal::ZERO, amount.currency());
    if amount.is_negative() {
        Ok((zero, -amount))
    } else {
        Ok((amount, zero))
    }
}

fn add_amount(total: &mut IsoMoney, amount: IsoMoney) -> Result<(), Status> {
    *total = (*total).add(amount).map_err(crate::error::money)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::modules::accounting::reports::AccountBalance;
    use common::proto::komp_ac::accounting::{
        AccountingPeriod, AccountingPeriodStatus, AccountingPeriodType,
    };

    fn text(value: &Option<common::proto::komp_ac::common::Money>) -> &str {
        &value.as_ref().unwrap().amount
    }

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
            opening_balance: money_from_decimal(Decimal::from(opening_balance), "EUR").unwrap(),
            period_debit: money_from_decimal(Decimal::from(period_debit), "EUR").unwrap(),
            period_credit: money_from_decimal(Decimal::from(period_credit), "EUR").unwrap(),
            closing_balance: money_from_decimal(Decimal::from(closing_balance), "EUR").unwrap(),
        }
    }

    fn snapshot(status: AccountingPeriodStatus, balances: Vec<AccountBalance>) -> PeriodSnapshot {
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
        assert_eq!(text(&report.rows[2].opening_credit), "50.00");
        assert_eq!(text(&report.rows[2].closing_credit), "65.00");

        let totals = report.totals.unwrap();
        assert_eq!(text(&totals.opening_debit), "50.00");
        assert_eq!(text(&totals.opening_credit), "50.00");
        assert_eq!(text(&totals.period_debit), "25.00");
        assert_eq!(text(&totals.period_credit), "25.00");
        assert_eq!(text(&totals.closing_debit), "65.00");
        assert_eq!(text(&totals.closing_credit), "65.00");
    }

    #[test]
    fn presents_open_periods_as_live_trial_balances() {
        let report = build_trial_balance(snapshot(
            AccountingPeriodStatus::Open,
            vec![balance(&["100"], 0, 10, 0, 10)],
        ))
        .unwrap();

        assert_eq!(
            report.period.unwrap().status,
            AccountingPeriodStatus::Open as i32
        );
        assert_eq!(text(&report.rows[0].closing_debit), "10.00");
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

    #[test]
    fn rejects_foreign_currency_in_a_leaf_balance() {
        let mut row = balance(&["100", "1"], 0, 10, 0, 10);
        row.period_debit = money_from_decimal(Decimal::from(10), "USD").unwrap();
        let error =
            build_trial_balance(snapshot(AccountingPeriodStatus::Closed, vec![row])).unwrap_err();
        assert_eq!(error.code(), tonic::Code::Internal);
    }
    #[test]
    fn opposing_child_balances_are_not_netted_out_of_totals() {
        let report = build_trial_balance(snapshot(
            AccountingPeriodStatus::Closed,
            vec![
                balance(&["accounts"], 0, 100, 100, 0),
                balance(&["accounts", "debit"], 0, 100, 0, 100),
                balance(&["accounts", "credit"], 0, 0, 100, -100),
            ],
        ))
        .unwrap();
        let totals = report.totals.unwrap();
        assert_eq!(text(&totals.closing_debit), "100.00");
        assert_eq!(text(&totals.closing_credit), "100.00");
        assert_eq!(text(&totals.period_debit), "100.00");
        assert_eq!(text(&totals.period_credit), "100.00");
        assert_eq!(text(&report.rows[0].closing_debit), "0.00");
    }
}
