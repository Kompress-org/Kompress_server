//! Account-level financial statements. No account-group or national account-code
//! conventions belong in these calculations.

use std::collections::{BTreeMap, BTreeSet};

use common::proto::komp_ac::accounting::*;
use rust_decimal::Decimal;
use tonic::Status;

use crate::column_types::money::{IsoMoney, add_money, money_from_decimal, subtract_money};
use crate::modules::accounting::AccountPath;
use crate::modules::accounting::account_values::{AccountBalanceSide, StatementClass};
use crate::modules::accounting::reports::{AccountBalance, AccountMetadata, ClosingJournal, ReportingInput};

pub(super) const CALCULATION_VERSION: u32 = 3;

#[derive(Clone, Debug)]
pub(super) enum ActivitySelection {
    Posted,
    IncludeOpen,
    BeforeClosing(Vec<ClosingJournal>),
}

impl ActivitySelection {
    pub(super) fn parse(request: &FinancialReportRequest) -> Result<Self, Status> {
        if request.profile_name.trim().is_empty() || request.period_id <= 0 || request.first_period_id < 0 {
            return Err(Status::invalid_argument(
                "A profile and positive period_id are required",
            ));
        }
        match FinancialReportBasis::try_from(request.basis) {
            Ok(FinancialReportBasis::Posted) if request.closing_journals.is_empty() => {
                Ok(Self::Posted)
            }
            Ok(FinancialReportBasis::IncludeOpenJournals) if request.closing_journals.is_empty() => Ok(Self::IncludeOpen),
            Ok(FinancialReportBasis::BeforeTechnicalClosing) => {
                let mut journals = request.closing_journals.iter().map(ClosingJournal::parse)
                    .collect::<Result<Vec<_>, _>>()?;
                if journals.is_empty() || journals.iter().map(|j| j.id).collect::<BTreeSet<_>>().len() != journals.len() {
                    return Err(Status::invalid_argument("Select unique technical closing journals"));
                }
                journals.sort_by_key(|j| j.id);
                Ok(Self::BeforeClosing(journals))
            }
            _ => Err(Status::invalid_argument(
                "Choose a report basis; technical closing journals require BeforeTechnicalClosing",
            )),
        }
    }

    pub(super) fn journals(&self) -> &[ClosingJournal] {
        match self {
            Self::Posted | Self::IncludeOpen => &[],
            Self::BeforeClosing(journals) => journals,
        }
    }

    pub(super) fn journal_scope(&self) -> crate::modules::accounting::periods::JournalScope {
        use crate::modules::accounting::periods::JournalScope;
        match self {
            Self::IncludeOpen => JournalScope::IncludeOpen,
            _ => JournalScope::Posted,
        }
    }

    fn to_proto(&self) -> FinancialReportBasis {
        match self {
            Self::Posted => FinancialReportBasis::Posted,
            Self::IncludeOpen => FinancialReportBasis::IncludeOpenJournals,
            Self::BeforeClosing(_) => FinancialReportBasis::BeforeTechnicalClosing,
        }
    }
}

pub(super) fn calculate(
    mut input: ReportingInput,
    selection: &ActivitySelection,
) -> Result<FinancialReportBundle, Status> {
    let zero = money_from_decimal(Decimal::ZERO, &input.snapshot.currency)
        .map_err(crate::error::internal)?;
    input
        .snapshot
        .balances
        .sort_by(|a, b| a.account_segments.cmp(&b.account_segments));
    let raw_direct = direct_balances(&input.snapshot.balances)?;
    let mut adjusted = input.snapshot.clone();
    let mut journals = selection.journals().to_vec();
    for journal in &input.generated_closing_journals {
        if !journals.iter().any(|selected| selected.id == journal.id) { journals.push(journal.clone()); }
    }
    let controls: BTreeSet<_> = journals.iter().map(|j| j.account.clone()).collect();
    for (path, (debit, credit)) in &input.closing_activity {
        let raw = raw_direct.get(path).ok_or_else(|| Status::failed_precondition("Closing account is absent from period balances"))?;
        if debit.amount() > raw.period_debit.amount() || credit.amount() > raw.period_credit.amount() {
            return Err(Status::failed_precondition("Closing exclusions exceed recorded account movements"));
        }
        if !controls.contains(path) && !raw.closing_balance.is_zero() {
            return Err(Status::failed_precondition("Technical closing must leave each transferred account at zero; select the complete closing process"));
        }
    }
    if matches!(selection, ActivitySelection::Posted | ActivitySelection::IncludeOpen) && !input.closing_activity.is_empty() {
        return Err(crate::error::internal("Posted activity cannot contain manual closing exclusions"));
    }
    for (path, (debit, credit)) in input.generated_closing_activity {
        let entry = input.closing_activity.entry(path).or_insert((zero, zero));
        entry.0 = add(entry.0, debit)?;
        entry.1 = add(entry.1, credit)?;
    }
    for (path, &(debit, credit)) in &input.closing_activity {
        if !raw_direct.contains_key(path) { return Err(Status::failed_precondition("Closing account is absent from period balances")); }
        if debit.currency() != zero.currency() || credit.currency() != zero.currency() {
            return Err(Status::failed_precondition("Closing exclusions use a different bookkeeping currency"));
        }
        if debit.amount().is_sign_negative() || credit.amount().is_sign_negative() {
            return Err(Status::failed_precondition("Closing exclusions exceed recorded account movements"));
        }
        for aggregate in adjusted.balances.iter_mut().filter(|b| path.starts_with(&b.account_segments)) {
            aggregate.period_debit = sub(aggregate.period_debit, debit)?;
            aggregate.period_credit = sub(aggregate.period_credit, credit)?;
            aggregate.closing_balance = sub(aggregate.closing_balance, sub(debit, credit)?)?;
        }
    }
    let trial_balance = super::trial_balance::build_trial_balance(adjusted.clone())?;
    let direct = direct_balances(&adjusted.balances)?;
    if input
        .closing_activity
        .keys()
        .any(|path| !direct.contains_key(path))
    {
        return Err(Status::failed_precondition(
            "Selected closing activity is absent from the period balances",
        ));
    }
    let mut assets = zero;
    let mut liabilities = zero;
    let mut untransferred = zero;
    let mut expenses = zero;
    let mut revenue = zero;
    let mut opening = zero;
    let mut movement = zero;
    let mut closing = zero;
    let mut balance_rows = Vec::new();
    let mut profit_rows = Vec::new();
    let mut source_rows = Vec::new();
    let mut issues = Vec::new();
    if input.snapshot.period.status == i32::from(AccountingPeriodStatus::Open) {
        issues.push(FinancialReportIssue {
            kind: FinancialReportIssueKind::UnadjustedOpenPeriod.into(), account: String::new(),
            message: if matches!(selection, ActivitySelection::IncludeOpen) {
                "Working preview includes open journals in the selected period; draft entries and pending closing adjustments may change these figures"
            } else {
                "Open-period preview includes posted journals only; pending closing adjustments, including currency revaluation, may change these figures"
            }.into(),
        });
    }

    for aggregate in &input.snapshot.balances {
        let path = &aggregate.account_segments;
        let balance = direct
            .get(path)
            .ok_or_else(|| crate::error::internal("Missing direct account balance"))?;
        let account = AccountPath::from_segments(path.clone())
            .map_err(crate::error::internal)?
            .as_external();
        let metadata: Option<&AccountMetadata> = input.metadata.get(path);
        let class = metadata.and_then(|value| value.statement_class);
        let side = metadata.and_then(|value| value.balance_side);
        let (excluded_debit, excluded_credit) = input
            .closing_activity
            .get(path)
            .copied()
            .unwrap_or((zero, zero));
        if [excluded_debit, excluded_credit]
            .iter()
            .any(|amount| amount.currency() != zero.currency())
        {
            return Err(Status::failed_precondition(
                "Closing exclusions use a different bookkeeping currency",
            ));
        }
        let net = sub(balance.period_debit, balance.period_credit)?;
        let profit_movement = net;
        let active = [
            balance.opening_balance,
            balance.period_debit,
            balance.period_credit,
            balance.closing_balance,
        ]
        .iter()
        .any(|amount| !amount.is_zero());
        if active && class.is_none() {
            return Err(Status::failed_precondition(format!(
                "Account '{account}' has direct balances or movements but no account_statement_class; set A, P, N, or V in the account catalogue"
            )));
        }
        if let Some(metadata) = metadata {
            crate::column_types::money::require_iso_currency_code(&metadata.denomination_currency)
                .map_err(crate::error::internal)?;
        }
        let unexpected = match side {
            Some(AccountBalanceSide::Debit) => balance.closing_balance.amount() < &Decimal::ZERO,
            Some(AccountBalanceSide::Credit) => balance.closing_balance.amount() > &Decimal::ZERO,
            Some(AccountBalanceSide::Either) | None => false,
        };
        if unexpected {
            issues.push(FinancialReportIssue {
                kind: FinancialReportIssueKind::UnexpectedBalanceSide.into(),
                account: account.clone(),
                message: "Closing balance is on the opposite side from account_balance_side; its signed amount is preserved".into(),
            });
        }
        opening = add(opening, balance.opening_balance)?;
        movement = add(movement, net)?;
        closing = add(closing, balance.closing_balance)?;
        if active {
            match class {
                Some(StatementClass::Assets) => {
                    assets = add(assets, balance.closing_balance)?;
                    balance_rows.push(statement_row(
                        &account,
                        ReportStatementClass::Assets,
                        balance.closing_balance,
                    ));
                }
                Some(StatementClass::EquityAndLiabilities) => {
                    let value = balance.closing_balance.negated();
                    liabilities = add(liabilities, value)?;
                    balance_rows.push(statement_row(
                        &account,
                        ReportStatementClass::EquityAndLiabilities,
                        value,
                    ));
                }
                Some(StatementClass::Expenses) => {
                    untransferred = sub(untransferred, balance.closing_balance)?;
                    expenses = add(expenses, profit_movement)?;
                    profit_rows.push(statement_row(
                        &account,
                        ReportStatementClass::Expenses,
                        profit_movement,
                    ));
                }
                Some(StatementClass::Revenue) => {
                    untransferred = sub(untransferred, balance.closing_balance)?;
                    let value = profit_movement.negated();
                    revenue = add(revenue, value)?;
                    profit_rows.push(statement_row(
                        &account,
                        ReportStatementClass::Revenue,
                        value,
                    ));
                }
                None => unreachable!("Active accounts were validated above"),
            }
        }
        source_rows.push(FinancialReportSourceRow {
            account_segments: path.clone(),
            denomination_currency: metadata
                .map(|value| value.denomination_currency.clone())
                .unwrap_or_default(),
            statement_class: proto_class(class).into(),
            balance_side: proto_side(side).into(),
            opening_balance: text(aggregate.opening_balance),
            period_debit: text(aggregate.period_debit),
            period_credit: text(aggregate.period_credit),
            closing_balance: text(aggregate.closing_balance),
            excluded_debit: text(excluded_debit),
            excluded_credit: text(excluded_credit),
        });
    }
    for (kind, amount, label) in [
        (
            FinancialReportIssueKind::UnbalancedOpening,
            opening,
            "Opening balances",
        ),
        (
            FinancialReportIssueKind::UnbalancedMovement,
            movement,
            "Period movements",
        ),
        (
            FinancialReportIssueKind::UnbalancedClosing,
            closing,
            "Closing balances",
        ),
    ] {
        if !amount.is_zero() {
            issues.push(FinancialReportIssue {
                kind: kind.into(),
                account: String::new(),
                message: format!(
                    "{label} do not reconcile: debit-minus-credit difference {} {}",
                    text(amount),
                    input.snapshot.currency
                ),
            });
        }
    }
    Ok(FinancialReportBundle {
        calculation_version: CALCULATION_VERSION,
        source: Some(FinancialReportSource {
            period: Some(input.snapshot.period),
            currency: input.snapshot.currency,
            account_catalogue: input.catalogue_name,
            account_catalogue_id: input.catalogue_id,
            basis: selection.to_proto().into(),
            closing_journals: journals.iter().map(ClosingJournal::to_proto).collect(),
            periods: input.periods,
            rows: source_rows,
        }),
        trial_balance: Some(trial_balance),
        balance_sheet: Some(BalanceSheet {
            rows: balance_rows,
            assets: text(assets),
            equity_and_liabilities: text(liabilities),
            untransferred_result: text(untransferred),
            difference: text(sub(sub(assets, liabilities)?, untransferred)?),
        }),
        profit_and_loss: Some(ProfitAndLoss {
            rows: profit_rows,
            expenses: text(expenses),
            revenue: text(revenue),
            result: text(sub(revenue, expenses)?),
        }),
        issues,
    })
}

pub(super) fn require_finalizable(report: &FinancialReportBundle) -> Result<(), Status> {
    let source = report.source.as_ref().ok_or_else(|| crate::error::internal("Report has no source"))?;
    if source.basis == i32::from(FinancialReportBasis::IncludeOpenJournals) {
        return Err(Status::failed_precondition("Reports including open journals are preview-only; select posted journals to finalize"));
    }
    let period = source.period.as_ref().ok_or_else(|| crate::error::internal("Report has no source period"))?;
    if source.periods.is_empty() || source.periods.iter().any(|p|
        p.status != i32::from(AccountingPeriodStatus::Closed) || p.closed_at.is_empty())
        || period.status != i32::from(AccountingPeriodStatus::Closed) || period.closed_at.is_empty() {
        return Err(Status::failed_precondition(
            "Only closed periods can produce finalized reports",
        ));
    }
    for issue in &report.issues {
        match FinancialReportIssueKind::try_from(issue.kind) {
            Ok(FinancialReportIssueKind::UnexpectedBalanceSide) => {}
            _ => {
                return Err(Status::failed_precondition(
                    "Resolve report reconciliation issues before finalizing",
                ));
            }
        }
    }
    Ok(())
}

pub(super) fn direct_balances(
    aggregates: &[AccountBalance],
) -> Result<BTreeMap<Vec<String>, AccountBalance>, Status> {
    let mut direct = BTreeMap::new();
    for balance in aggregates {
        if direct
            .insert(balance.account_segments.clone(), balance.clone())
            .is_some()
        {
            return Err(crate::error::internal(
                "Duplicate account in period balances",
            ));
        }
    }
    for child in aggregates {
        let path = &child.account_segments;
        if path.len() <= 1 {
            continue;
        }
        let parent = direct.get_mut(&path[..path.len() - 1]).ok_or_else(|| {
            crate::error::internal("Period balances are missing an account ancestor")
        })?;
        parent.opening_balance = sub(parent.opening_balance, child.opening_balance)?;
        parent.period_debit = sub(parent.period_debit, child.period_debit)?;
        parent.period_credit = sub(parent.period_credit, child.period_credit)?;
        parent.closing_balance = sub(parent.closing_balance, child.closing_balance)?;
    }
    Ok(direct)
}

fn statement_row(
    account: &str,
    class: ReportStatementClass,
    amount: IsoMoney,
) -> FinancialStatementRow {
    FinancialStatementRow {
        account: account.into(),
        statement_class: class.into(),
        amount: text(amount),
    }
}

fn proto_class(class: Option<StatementClass>) -> ReportStatementClass {
    match class {
        None => ReportStatementClass::Unspecified,
        Some(StatementClass::Assets) => ReportStatementClass::Assets,
        Some(StatementClass::EquityAndLiabilities) => ReportStatementClass::EquityAndLiabilities,
        Some(StatementClass::Expenses) => ReportStatementClass::Expenses,
        Some(StatementClass::Revenue) => ReportStatementClass::Revenue,
    }
}

fn proto_side(side: Option<AccountBalanceSide>) -> ReportBalanceSide {
    match side {
        None => ReportBalanceSide::Unspecified,
        Some(AccountBalanceSide::Debit) => ReportBalanceSide::Debit,
        Some(AccountBalanceSide::Credit) => ReportBalanceSide::Credit,
        Some(AccountBalanceSide::Either) => ReportBalanceSide::Either,
    }
}

fn text(amount: IsoMoney) -> String {
    amount.amount().normalize().to_string()
}
fn add(a: IsoMoney, b: IsoMoney) -> Result<IsoMoney, Status> {
    add_money(a, b).map_err(crate::error::internal)
}
fn sub(a: IsoMoney, b: IsoMoney) -> Result<IsoMoney, Status> {
    subtract_money(a, b).map_err(crate::error::internal)
}

#[cfg(test)]
#[path = "statements_tests.rs"]
mod tests;
