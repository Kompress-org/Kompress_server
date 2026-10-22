use super::*;
use crate::modules::accounting::reports::PeriodSnapshot;
use prost::Message;

fn money(value: i64) -> IsoMoney {
    money_from_decimal(Decimal::from(value), "EUR").unwrap()
}

fn eur(amount: &str) -> Option<common::proto::komp_ac::common::Money> {
    Some(common::proto::komp_ac::common::Money {
        amount: amount.into(),
        currency: "EUR".into(),
    })
}

fn padded(value: IsoMoney) -> Option<common::proto::komp_ac::common::Money> {
    Some(money_to_proto(&value))
}

fn input(rows: &[(&str, StatementClass, i64, i64, i64)]) -> ReportingInput {
    let mut balances: BTreeMap<Vec<String>, AccountBalance> = BTreeMap::new();
    let mut metadata = BTreeMap::new();
    for (name, class, opening, debit, credit) in rows {
        let path = AccountPath::parse(name).unwrap().segments().to_vec();
        metadata.insert(
            path.clone(),
            AccountMetadata {
                denomination_currency: "EUR".into(),
                statement_class: Some(*class),
                balance_side: Some(AccountBalanceSide::Either),
            },
        );
        for length in 1..=path.len() {
            let key = path[..length].to_vec();
            let row = balances
                .entry(key.clone())
                .or_insert_with(|| AccountBalance {
                    account_segments: key,
                    currency: "EUR".into(),
                    opening_balance: money(0),
                    period_debit: money(0),
                    period_credit: money(0),
                    closing_balance: money(0),
                });
            row.opening_balance = add(row.opening_balance, money(*opening)).unwrap();
            row.period_debit = add(row.period_debit, money(*debit)).unwrap();
            row.period_credit = add(row.period_credit, money(*credit)).unwrap();
            row.closing_balance =
                add(row.closing_balance, money(opening + debit - credit)).unwrap();
        }
    }
    let mut result = ReportingInput {
        periods: Vec::new(),
        snapshot: PeriodSnapshot {
            period: AccountingPeriod {
                id: 1,
                profile_name: "test".into(),
                period_start: "2027-01-01".into(),
                period_end: "2027-01-31".into(),
                status: AccountingPeriodStatus::Closed.into(),
                closed_at: "2027-02-01T00:00:00Z".into(),
                ..Default::default()
            },
            currency: "EUR".into(),
            balances: balances.into_values().collect(),
        },
        catalogue_id: 3,
        catalogue_name: "our_chart".into(),
        metadata,
        closing_activity: BTreeMap::new(),
        generated_closing_activity: BTreeMap::new(),
        generated_closing_journals: Vec::new(),
    };
    result.periods.push(result.snapshot.period.clone());
    result
}

#[test]
fn direct_parent_postings_are_counted_once_even_with_multiple_descendant_levels() {
    let report = calculate(
        input(&[
            ("cash", StatementClass::Assets, 0, 100, 0),
            ("cash/bank/current", StatementClass::Assets, 0, 50, 0),
            ("sales", StatementClass::Revenue, 0, 0, 150),
        ]),
        &ActivitySelection::Posted,
    )
    .unwrap();
    let sheet = report.balance_sheet.as_ref().unwrap();
    assert_eq!(sheet.assets, eur("150.00"));
    assert_eq!(
        sheet
            .rows
            .iter()
            .map(|row| (row.account.as_str(), row.amount.clone()))
            .collect::<Vec<_>>(),
        vec![("cash", eur("100.00")), ("cash/bank/current", eur("50.00"))]
    );
    assert_eq!(sheet.untransferred_result, eur("150.00"));
    assert_eq!(sheet.difference, eur("0.00"));
    assert_eq!(
        report
            .trial_balance
            .as_ref()
            .unwrap()
            .totals
            .as_ref()
            .unwrap()
            .period_debit,
        eur("150.00")
    );
    assert!(report.issues.is_empty());
    require_finalizable(&report).unwrap();
}

#[test]
fn monthly_profit_excludes_opening_balances_but_balance_sheet_includes_accumulated_profit() {
    let report = calculate(
        input(&[
            ("asset", StatementClass::Assets, 100, 80, 30),
            ("capital", StatementClass::EquityAndLiabilities, -70, 0, 0),
            ("expense", StatementClass::Expenses, 10, 30, 0),
            ("sales", StatementClass::Revenue, -40, 0, 80),
        ]),
        &ActivitySelection::Posted,
    )
    .unwrap();
    let profit = report.profit_and_loss.unwrap();
    assert_eq!(
        (
            profit.expenses.clone(),
            profit.revenue.clone(),
            profit.result.clone()
        ),
        (eur("30.00"), eur("80.00"), eur("50.00"))
    );
    let sheet = report.balance_sheet.unwrap();
    assert_eq!(
        (
            sheet.assets.clone(),
            sheet.equity_and_liabilities.clone(),
            sheet.untransferred_result.clone(),
            sheet.difference.clone()
        ),
        (eur("150.00"), eur("70.00"), eur("80.00"), eur("0.00"))
    );
}

#[test]
fn selected_closing_journals_restore_profit_without_double_counting_transferred_result() {
    let closed = || {
        input(&[
            ("asset", StatementClass::Assets, 0, 200, 80),
            ("capital", StatementClass::EquityAndLiabilities, 0, 0, 120),
            ("expense", StatementClass::Expenses, 0, 80, 80),
            ("sales", StatementClass::Revenue, 0, 200, 200),
        ])
    };
    let posted = calculate(closed(), &ActivitySelection::Posted).unwrap();
    assert_eq!(posted.profit_and_loss.as_ref().unwrap().result, eur("0.00"));
    let mut before = closed();
    before
        .closing_activity
        .insert(vec!["expense".into()], (money(0), money(80)));
    before
        .closing_activity
        .insert(vec!["sales".into()], (money(200), money(0)));
    before
        .closing_activity
        .insert(vec!["capital".into()], (money(0), money(120)));
    let report = calculate(
        before,
        &ActivitySelection::BeforeClosing(vec![closing(
            9,
            TechnicalClosingKind::IncomeTransfer,
            "capital",
        )]),
    )
    .unwrap();
    assert_eq!(report.profit_and_loss.as_ref().unwrap().result, eur("120.00"));
    assert_eq!(report.balance_sheet.as_ref().unwrap().assets, eur("120.00"));
    assert_eq!(
        report
            .trial_balance
            .as_ref()
            .unwrap()
            .totals
            .as_ref()
            .unwrap()
            .period_debit,
        eur("280.00")
    );
    let sheet = report.balance_sheet.as_ref().unwrap();
    assert_eq!(
        (
            sheet.equity_and_liabilities.clone(),
            sheet.untransferred_result.clone()
        ),
        (eur("0.00"), eur("120.00"))
    );
    assert_eq!(
        report.source.as_ref().unwrap().closing_journals[0].journal_id,
        9
    );
    require_finalizable(&report).unwrap();
}

#[test]
fn contra_amounts_stay_signed_and_balance_side_is_only_a_warning() {
    let mut source = input(&[
        ("asset", StatementClass::Assets, 0, -20, 0),
        ("capital", StatementClass::EquityAndLiabilities, 0, 0, -20),
    ]);
    source
        .metadata
        .get_mut(&vec!["asset".into()])
        .unwrap()
        .balance_side = Some(AccountBalanceSide::Debit);
    source
        .metadata
        .get_mut(&vec!["capital".into()])
        .unwrap()
        .balance_side = Some(AccountBalanceSide::Credit);
    let report = calculate(source, &ActivitySelection::Posted).unwrap();
    assert_eq!(report.balance_sheet.as_ref().unwrap().assets, eur("-20.00"));
    assert_eq!(
        report
            .balance_sheet
            .as_ref()
            .unwrap()
            .equity_and_liabilities,
        eur("-20.00")
    );
    assert_eq!(report.issues.len(), 2);
    assert!(
        report
            .issues
            .iter()
            .all(|issue| issue.kind == i32::from(FinancialReportIssueKind::UnexpectedBalanceSide))
    );
    require_finalizable(&report).unwrap();
}

#[test]
fn negative_expense_movements_and_foreign_denomination_do_not_trigger_reconversion() {
    let mut source = input(&[
        ("asset", StatementClass::Assets, 0, 5, 0),
        ("expense", StatementClass::Expenses, 0, -5, 0),
    ]);
    source
        .metadata
        .get_mut(&vec!["asset".into()])
        .unwrap()
        .denomination_currency = "USD".into();
    let report = calculate(source, &ActivitySelection::Posted).unwrap();
    assert_eq!(report.profit_and_loss.as_ref().unwrap().expenses, eur("-5.00"));
    assert_eq!(report.profit_and_loss.as_ref().unwrap().result, eur("5.00"));
    assert_eq!(report.balance_sheet.as_ref().unwrap().assets, eur("5.00"));
    assert_eq!(
        report.source.as_ref().unwrap().rows[0].denomination_currency,
        "USD"
    );
    assert_eq!(report.source.as_ref().unwrap().currency, "EUR");
}

#[test]
fn missing_classification_cannot_silently_drop_direct_parent_postings() {
    let mut source = input(&[
        ("parent", StatementClass::Assets, 0, 10, 0),
        ("parent/child", StatementClass::Assets, 0, 5, 0),
    ]);
    source.metadata.remove(&vec!["parent".into()]);
    let error = calculate(source, &ActivitySelection::Posted).unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().contains("parent"));
}

#[test]
fn corrupt_or_duplicate_balances_are_rejected() {
    let base = || input(&[("parent/child", StatementClass::Assets, 0, 10, 0)]);
    let mut missing = base();
    missing.snapshot.balances.remove(0);
    assert!(calculate(missing, &ActivitySelection::Posted).is_err());
    let mut duplicate = base();
    duplicate
        .snapshot
        .balances
        .push(duplicate.snapshot.balances[0].clone());
    assert!(calculate(duplicate, &ActivitySelection::Posted).is_err());
    let mut currency = base();
    currency.snapshot.balances[0].currency = "USD".into();
    assert!(calculate(currency, &ActivitySelection::Posted).is_err());
    let mut closing = base();
    closing.snapshot.balances[0].closing_balance = money(9);
    assert!(calculate(closing, &ActivitySelection::Posted).is_err());
    let mut amount_currency = base();
    amount_currency.snapshot.balances[0].period_debit =
        money_from_decimal(Decimal::TEN, "USD").unwrap();
    assert!(calculate(amount_currency, &ActivitySelection::Posted).is_err());
}

#[test]
fn unbalanced_or_open_reports_can_be_previewed_but_not_finalized() {
    let report = calculate(
        input(&[("asset", StatementClass::Assets, 10, 5, 0)]),
        &ActivitySelection::Posted,
    )
    .unwrap();
    assert_eq!(report.issues.len(), 3);
    assert!(require_finalizable(&report).is_err());
    let mut source = input(&[]);
    source.snapshot.period.status = AccountingPeriodStatus::Open.into();
    source.snapshot.period.closed_at.clear();
    let report = calculate(source, &ActivitySelection::Posted).unwrap();
    assert_eq!(report.issues.len(), 1);
    assert_eq!(
        report.issues[0].kind,
        i32::from(FinancialReportIssueKind::UnadjustedOpenPeriod)
    );
    assert!(require_finalizable(&report).is_err());
}

#[test]
fn report_source_and_outputs_survive_the_storage_wire_format_exactly() {
    let report = calculate(
        input(&[
            ("asset", StatementClass::Assets, 0, 25, 0),
            ("capital", StatementClass::EquityAndLiabilities, 0, 0, 25),
        ]),
        &ActivitySelection::Posted,
    )
    .unwrap();
    let stored = report.encode_to_vec();
    let read = FinancialReportBundle::decode(stored.as_slice()).unwrap();
    assert_eq!(read, report);
    assert_eq!(read.calculation_version, CALCULATION_VERSION);
    assert_eq!(read.source.as_ref().unwrap().account_catalogue_id, 3);
}

#[test]
fn closing_basis_is_explicit_and_rejects_unknown_or_contradictory_input() {
    let mut request = FinancialReportRequest {
        profile_name: "test".into(),
        period_id: 1,
        ..Default::default()
    };
    assert!(ActivitySelection::parse(&request).is_err());
    request.basis = 999;
    assert!(ActivitySelection::parse(&request).is_err());
    request.basis = FinancialReportBasis::Posted.into();
    assert!(ActivitySelection::parse(&request).is_ok());
    request.closing_journals =
        vec![closing(2, TechnicalClosingKind::IncomeTransfer, "capital").to_proto()];
    assert!(ActivitySelection::parse(&request).is_err());
    request.basis = FinancialReportBasis::BeforeTechnicalClosing.into();
    assert_eq!(
        ActivitySelection::parse(&request).unwrap().journals()[0].id,
        2
    );
    for ids in [vec![], vec![0], vec![-1], vec![2, 2]] {
        request.closing_journals = ids
            .into_iter()
            .map(|id| closing(id, TechnicalClosingKind::IncomeTransfer, "capital").to_proto())
            .collect();
        assert!(ActivitySelection::parse(&request).is_err());
    }
}

fn closing(id: i64, kind: TechnicalClosingKind, account: &str) -> ClosingJournal {
    ClosingJournal {
        id,
        kind,
        account: AccountPath::parse(account).unwrap().segments().to_vec(),
    }
}

#[test]
fn complete_year_end_closing_restores_all_three_reports_and_keeps_currency_gain() {
    let mut source = input(&[
        ("receivable", StatementClass::Assets, 0, 900, 900),
        ("fx_adjustment", StatementClass::Assets, 0, 50, 50),
        ("sales", StatementClass::Revenue, 0, 900, 900),
        ("fx_gain", StatementClass::Revenue, 0, 50, 50),
        (
            "income_close",
            StatementClass::EquityAndLiabilities,
            0,
            950,
            950,
        ),
        (
            "balance_close",
            StatementClass::EquityAndLiabilities,
            0,
            950,
            950,
        ),
    ]);
    for control in ["income_close", "balance_close"] {
        source
            .metadata
            .get_mut(&vec![control.into()])
            .unwrap()
            .statement_class = None;
    }
    for (account, debit, credit) in [
        ("receivable", 0, 900),
        ("fx_adjustment", 0, 50),
        ("sales", 900, 0),
        ("fx_gain", 50, 0),
        ("income_close", 950, 950),
        ("balance_close", 950, 950),
    ] {
        source
            .closing_activity
            .insert(vec![account.into()], (money(debit), money(credit)));
    }
    let report = calculate(
        source,
        &ActivitySelection::BeforeClosing(vec![
            closing(1, TechnicalClosingKind::IncomeTransfer, "income_close"),
            closing(2, TechnicalClosingKind::BalanceTransfer, "balance_close"),
        ]),
    )
    .unwrap();
    assert_eq!(report.balance_sheet.as_ref().unwrap().assets, eur("950.00"));
    assert_eq!(
        report.balance_sheet.as_ref().unwrap().untransferred_result,
        eur("950.00")
    );
    assert_eq!(report.balance_sheet.as_ref().unwrap().difference, eur("0.00"));
    assert_eq!(report.profit_and_loss.as_ref().unwrap().result, eur("950.00"));
    assert!(
        report
            .profit_and_loss
            .as_ref()
            .unwrap()
            .rows
            .iter()
            .any(|r| r.account == "fx_gain" && r.amount == eur("50.00"))
    );
    let totals = report
        .trial_balance
        .as_ref()
        .unwrap()
        .totals
        .as_ref()
        .unwrap();
    assert_eq!(
        (&totals.period_debit, &totals.period_credit),
        (&eur("950.00"), &eur("950.00"))
    );
    require_finalizable(&report).unwrap();
}

#[test]
fn incomplete_or_excessive_closing_exclusions_are_rejected() {
    let mut source = input(&[
        ("cash", StatementClass::Assets, 0, 100, 0),
        ("sales", StatementClass::Revenue, 0, 50, 150),
    ]);
    source
        .closing_activity
        .insert(vec!["sales".into()], (money(50), money(0)));
    assert!(
        calculate(
            source,
            &ActivitySelection::BeforeClosing(vec![closing(
                1,
                TechnicalClosingKind::IncomeTransfer,
                "capital"
            )])
        )
        .is_err()
    );
    let mut source = input(&[("sales", StatementClass::Revenue, 0, 100, 100)]);
    source
        .closing_activity
        .insert(vec!["sales".into()], (money(101), money(0)));
    assert!(
        calculate(
            source,
            &ActivitySelection::BeforeClosing(vec![closing(
                1,
                TechnicalClosingKind::IncomeTransfer,
                "capital"
            )])
        )
        .is_err()
    );
}

#[test]
fn closing_kinds_and_account_identities_are_validated_at_the_boundary() {
    let mut request = FinancialReportRequest {
        profile_name: "test".into(),
        period_id: 1,
        basis: FinancialReportBasis::BeforeTechnicalClosing.into(),
        closing_journals: vec![TechnicalClosingJournal {
            journal_id: 1,
            kind: 999,
            closing_account: "capital".into(),
        }],
        ..Default::default()
    };
    assert!(ActivitySelection::parse(&request).is_err());
    request.closing_journals[0].kind = TechnicalClosingKind::IncomeTransfer.into();
    request.closing_journals[0].closing_account.clear();
    assert!(ActivitySelection::parse(&request).is_err());
}

#[test]
fn finalization_checks_every_period_and_open_previews_disclose_pending_adjustments() {
    let mut source = input(&[
        ("cash", StatementClass::Assets, 0, 100, 0),
        ("sales", StatementClass::Revenue, 0, 0, 100),
    ]);
    source.snapshot.period.status = AccountingPeriodStatus::Open.into();
    let report = calculate(source, &ActivitySelection::Posted).unwrap();
    assert!(
        report
            .issues
            .iter()
            .any(|issue| issue.kind == i32::from(FinancialReportIssueKind::UnadjustedOpenPeriod))
    );
    assert!(require_finalizable(&report).is_err());
    let mut source = input(&[]);
    source.periods[0].status = AccountingPeriodStatus::Open.into();
    let report = calculate(source, &ActivitySelection::Posted).unwrap();
    assert!(require_finalizable(&report).is_err());
}

#[test]
fn open_journal_basis_is_explicit_preview_only_even_when_balanced_and_closed() {
    let mut request = FinancialReportRequest {
        profile_name: "test".into(),
        period_id: 1,
        basis: FinancialReportBasis::IncludeOpenJournals.into(),
        ..Default::default()
    };
    let selection = ActivitySelection::parse(&request).unwrap();
    assert_eq!(
        selection.journal_scope(),
        crate::modules::accounting::periods::JournalScope::IncludeOpen
    );
    let report = calculate(
        input(&[
            ("cash", StatementClass::Assets, 0, 125, 0),
            ("sales", StatementClass::Revenue, 0, 0, 125),
        ]),
        &selection,
    )
    .unwrap();
    assert_eq!(report.source.as_ref().unwrap().basis, request.basis);
    assert_eq!(report.balance_sheet.as_ref().unwrap().assets, eur("125.00"));
    assert_eq!(report.profit_and_loss.as_ref().unwrap().result, eur("125.00"));
    assert_eq!(
        require_finalizable(&report).unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    request.closing_journals.push(TechnicalClosingJournal {
        journal_id: 1,
        kind: TechnicalClosingKind::IncomeTransfer.into(),
        closing_account: "capital".into(),
    });
    assert!(ActivitySelection::parse(&request).is_err());
}

#[test]
fn open_journal_preview_keeps_unbalanced_figures_and_reconciliation_issues() {
    let mut source = input(&[
        ("cash", StatementClass::Assets, 0, 150, 0),
        ("sales", StatementClass::Revenue, 0, 0, 120),
    ]);
    source.snapshot.period.status = AccountingPeriodStatus::Open.into();
    source.snapshot.period.closed_at.clear();
    source.periods = vec![source.snapshot.period.clone()];
    let report = calculate(source, &ActivitySelection::IncludeOpen).unwrap();
    assert_eq!(report.balance_sheet.as_ref().unwrap().difference, eur("30.00"));
    assert_eq!(report.profit_and_loss.as_ref().unwrap().result, eur("120.00"));
    let totals = report
        .trial_balance
        .as_ref()
        .unwrap()
        .totals
        .as_ref()
        .unwrap();
    assert_eq!(totals.period_debit, eur("150.00"));
    assert_eq!(totals.period_credit, eur("120.00"));
    assert!(report.issues.iter().any(|issue| issue.kind
        == i32::from(FinancialReportIssueKind::UnadjustedOpenPeriod)
        && issue.message.contains("includes open journals")));
    assert!(require_finalizable(&report).is_err());
}

#[test]
fn generated_transfers_and_reversals_preserve_reports_across_corrections() {
    for (expense, revenue) in [(70, 100), (130, 100), (100, 100), (-20, 100)] {
        let mut source = input(&[
            ("cash", StatementClass::Assets, 0, revenue, expense),
            ("expense", StatementClass::Expenses, 0, expense + 70, 70),
            ("revenue", StatementClass::Revenue, 0, 100, revenue + 100),
            ("result", StatementClass::EquityAndLiabilities, 0, 170, 170),
        ]);
        source.generated_closing_journals = vec![
            closing(10, TechnicalClosingKind::IncomeTransfer, "result"),
            closing(11, TechnicalClosingKind::IncomeTransfer, "result"),
        ];
        source.generated_closing_activity = BTreeMap::from([
            (vec!["expense".into()], (money(70), money(70))),
            (vec!["revenue".into()], (money(100), money(100))),
            (vec!["result".into()], (money(170), money(170))),
        ]);
        let report = calculate(source, &ActivitySelection::IncludeOpen).unwrap();
        let profit = report.profit_and_loss.as_ref().unwrap();
        assert_eq!(profit.expenses, padded(money(expense)));
        assert_eq!(profit.revenue, padded(money(revenue)));
        assert_eq!(profit.result, padded(money(revenue - expense)));
        assert_eq!(report.source.as_ref().unwrap().closing_journals.len(), 2);
        assert_eq!(
            report.source.as_ref().unwrap().basis,
            i32::from(FinancialReportBasis::IncludeOpenJournals)
        );
        assert!(require_finalizable(&report).is_err());
    }
}

#[test]
fn generated_transfer_exclusion_handles_negative_ordinary_debit_activity() {
    let mut source = input(&[
        ("cash", StatementClass::Assets, 0, 0, -20),
        ("expense", StatementClass::Expenses, 0, 0, 0),
        ("result", StatementClass::EquityAndLiabilities, 0, 0, 20),
    ]);
    source.generated_closing_journals =
        vec![closing(10, TechnicalClosingKind::IncomeTransfer, "result")];
    source.generated_closing_activity = BTreeMap::from([
        (vec!["expense".into()], (money(20), money(0))),
        (vec!["result".into()], (money(0), money(20))),
    ]);
    let report = calculate(source, &ActivitySelection::Posted).unwrap();
    assert_eq!(report.profit_and_loss.as_ref().unwrap().expenses, eur("-20.00"));
    assert_eq!(report.profit_and_loss.as_ref().unwrap().result, eur("20.00"));
    assert_eq!(report.balance_sheet.as_ref().unwrap().difference, eur("0.00"));
}
