//! Account-level financial statements. No account-group or national account-code
//! conventions belong in these calculations.

use std::collections::{BTreeMap, BTreeSet};

use common::proto::komp_ac::accounting::*;
use rust_decimal::Decimal;
use tonic::Status;

use crate::column_types::money::{
    IsoMoney, add_money, format_decimal, money_from_decimal, subtract_money,
};
use crate::modules::accounting::AccountPath;
use crate::modules::accounting::account_values::{AccountBalanceSide, StatementClass};
use crate::modules::accounting::reports::{
    AccountBalance, AccountMetadata, ClosingJournal, ReportingInput,
};

pub(super) const CALCULATION_VERSION: u32 = 3;

#[derive(Clone, Debug)]
pub(super) enum ActivitySelection {
    Posted,
    IncludeOpen,
    BeforeClosing(Vec<ClosingJournal>),
}

impl ActivitySelection {
    pub(super) fn parse(request: &FinancialReportRequest) -> Result<Self, Status> {
        if request.profile_name.trim().is_empty()
            || request.period_id <= 0
            || request.first_period_id < 0
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-6b9415d6484b",
            ));
        }
        match FinancialReportBasis::try_from(request.basis) {
            Ok(FinancialReportBasis::Posted) if request.closing_journals.is_empty() => {
                Ok(Self::Posted)
            }
            Ok(FinancialReportBasis::IncludeOpenJournals)
                if request.closing_journals.is_empty() =>
            {
                Ok(Self::IncludeOpen)
            }
            Ok(FinancialReportBasis::BeforeTechnicalClosing) => {
                let mut journals = request
                    .closing_journals
                    .iter()
                    .map(ClosingJournal::parse)
                    .collect::<Result<Vec<_>, _>>()?;
                if journals.is_empty()
                    || journals.iter().map(|j| j.id).collect::<BTreeSet<_>>().len()
                        != journals.len()
                {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-a7de7147cd24",
                    ));
                }
                journals.sort_by_key(|j| j.id);
                Ok(Self::BeforeClosing(journals))
            }
            _ => Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-2897e81a2bfb",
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
        if !journals.iter().any(|selected| selected.id == journal.id) {
            journals.push(journal.clone());
        }
    }
    let controls: BTreeSet<_> = journals.iter().map(|j| j.account.clone()).collect();
    for (path, (debit, credit)) in &input.closing_activity {
        let raw = raw_direct.get(path).ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-2f1cea6a9919")
        })?;
        if debit
            .gt(&raw.period_debit)
            .map_err(crate::error::internal)?
            || credit
                .gt(&raw.period_credit)
                .map_err(crate::error::internal)?
        {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-b9d044784756",
            ));
        }
        if !controls.contains(path) && !raw.closing_balance.is_zero() {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-ce37e0921969",
            ));
        }
    }
    if matches!(
        selection,
        ActivitySelection::Posted | ActivitySelection::IncludeOpen
    ) && !input.closing_activity.is_empty()
    {
        return Err(crate::error::internal(
            "Posted activity cannot contain manual closing exclusions",
        ));
    }
    for (path, (debit, credit)) in input.generated_closing_activity {
        let entry = input.closing_activity.entry(path).or_insert((zero, zero));
        entry.0 = add(entry.0, debit)?;
        entry.1 = add(entry.1, credit)?;
    }
    for (path, &(debit, credit)) in &input.closing_activity {
        if !raw_direct.contains_key(path) {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-2f1cea6a9919",
            ));
        }
        if debit.currency() != zero.currency() || credit.currency() != zero.currency() {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-9c520fb28579",
            ));
        }
        if debit.is_negative() || credit.is_negative() {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-b9d044784756",
            ));
        }
        for aggregate in adjusted
            .balances
            .iter_mut()
            .filter(|b| path.starts_with(&b.account_segments))
        {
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
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-69e7c4a7682e",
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
            kind: FinancialReportIssueKind::UnadjustedOpenPeriod.into(),
            account: String::new(),
            message: if matches!(selection, ActivitySelection::IncludeOpen) {
                crate::i18n::text("server-report-open-drafts")
            } else {
                crate::i18n::text("server-report-open-posted")
            }
            .into(),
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
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-9c520fb28579",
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
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-82994fc18903",
                &[("v0", format!("{}", account))],
            ));
        }
        if let Some(metadata) = metadata {
            crate::column_types::money::require_iso_currency_code(&metadata.denomination_currency)
                .map_err(crate::error::internal)?;
        }
        let unexpected = match side {
            Some(AccountBalanceSide::Debit) => balance.closing_balance.is_negative(),
            Some(AccountBalanceSide::Credit) => balance.closing_balance.is_positive(),
            Some(AccountBalanceSide::Either) | None => false,
        };
        if unexpected {
            issues.push(FinancialReportIssue {
                kind: FinancialReportIssueKind::UnexpectedBalanceSide.into(),
                account: account.clone(),
                message: crate::i18n::text("server-report-balance-side").into(),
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
            opening_balance: format_decimal(aggregate.opening_balance.amount()),
            period_debit: format_decimal(aggregate.period_debit.amount()),
            period_credit: format_decimal(aggregate.period_credit.amount()),
            closing_balance: format_decimal(aggregate.closing_balance.amount()),
            excluded_debit: format_decimal(excluded_debit.amount()),
            excluded_credit: format_decimal(excluded_credit.amount()),
        });
    }
    for (kind, amount, message_key) in [
        (
            FinancialReportIssueKind::UnbalancedOpening,
            opening,
            "server-report-opening-unbalanced",
        ),
        (
            FinancialReportIssueKind::UnbalancedMovement,
            movement,
            "server-report-movement-unbalanced",
        ),
        (
            FinancialReportIssueKind::UnbalancedClosing,
            closing,
            "server-report-closing-unbalanced",
        ),
    ] {
        if !amount.is_zero() {
            issues.push(FinancialReportIssue {
                kind: kind.into(),
                account: String::new(),
                message: crate::i18n::text_args(
                    message_key,
                    &[
                        ("amount", format_decimal(amount.amount())),
                        ("currency", input.snapshot.currency.clone()),
                    ],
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
            assets: format_decimal(assets.amount()),
            equity_and_liabilities: format_decimal(liabilities.amount()),
            untransferred_result: format_decimal(untransferred.amount()),
            difference: format_decimal(sub(sub(assets, liabilities)?, untransferred)?.amount()),
        }),
        profit_and_loss: Some(ProfitAndLoss {
            rows: profit_rows,
            expenses: format_decimal(expenses.amount()),
            revenue: format_decimal(revenue.amount()),
            result: format_decimal(sub(revenue, expenses)?.amount()),
        }),
        issues,
    })
}

pub(super) fn require_finalizable(report: &FinancialReportBundle) -> Result<(), Status> {
    let source = report
        .source
        .as_ref()
        .ok_or_else(|| crate::error::internal("Report has no source"))?;
    if source.basis == i32::from(FinancialReportBasis::IncludeOpenJournals) {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-390bfe799186",
        ));
    }
    let period = source
        .period
        .as_ref()
        .ok_or_else(|| crate::error::internal("Report has no source period"))?;
    if source.periods.is_empty()
        || source.periods.iter().any(|p| {
            p.status != i32::from(AccountingPeriodStatus::Closed) || p.closed_at.is_empty()
        })
        || period.status != i32::from(AccountingPeriodStatus::Closed)
        || period.closed_at.is_empty()
    {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-1d994745cb2a",
        ));
    }
    for issue in &report.issues {
        match FinancialReportIssueKind::try_from(issue.kind) {
            Ok(FinancialReportIssueKind::UnexpectedBalanceSide) => {}
            _ => {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-12866d224cfc",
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
        amount: format_decimal(amount.amount()),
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

fn add(a: IsoMoney, b: IsoMoney) -> Result<IsoMoney, Status> {
    add_money(a, b).map_err(crate::error::internal)
}
fn sub(a: IsoMoney, b: IsoMoney) -> Result<IsoMoney, Status> {
    subtract_money(a, b).map_err(crate::error::internal)
}

#[cfg(test)]
#[path = "statements_tests.rs"]
mod tests;
