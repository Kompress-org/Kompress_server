use super::{
    calculation::{self, AccountBalance, RootBalance},
    selection,
    settings::Settings,
};
use crate::column_types::money::{IsoMoney, money_from_decimal, money_to_proto};
use crate::modules::accounting::{
    accounts::tracking::{load_account_numbers, resolve_account_tracking_relation},
    periods::{balance_carry_forward::PeriodContext, profit_loss},
    transfer_policy,
};
use common::proto::kompress::accounting::*;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction};
use std::collections::BTreeMap;
use tonic::Status;

/// Saved with each run in `preview_snapshot`, so its keys stay as they are.
#[derive(Serialize, Deserialize)]
pub(super) struct Preview {
    accounts: Vec<CarryAccountsSelection>,
    partial_roots: Vec<CarryAccountsPartialRoot>,
    #[serde(rename = "issues")]
    problems: Vec<CarryAccountsProblem>,
    count: u32,
    #[serde(with = "common::iso_money::serde")]
    uncovered: IsoMoney,
    #[serde(with = "common::iso_money::serde")]
    closing: IsoMoney,
}
fn add(target: &mut IsoMoney, value: IsoMoney) -> Result<(), Status> {
    *target = target.add(value).map_err(crate::error::money)?;
    Ok(())
}
fn problem(
    kind: CarryAccountsProblemKind,
    root: &str,
    account: &str,
    amount: Option<&IsoMoney>,
) -> CarryAccountsProblem {
    CarryAccountsProblem {
        kind: kind.into(),
        root: root.into(),
        account: account.into(),
        amount: amount.map(money_to_proto),
    }
}

pub(super) async fn calculate(
    tx: &mut Transaction<'_, Postgres>,
    source: &PeriodContext,
    settings: &Settings,
) -> Result<(Preview, Vec<RootBalance>), Status> {
    let zero =
        money_from_decimal(Decimal::ZERO, &source.currency).map_err(Status::invalid_argument)?;
    let mut balances = super::engine::source_balances(tx, source).await?;
    let input: Vec<_> = balances
        .iter()
        .map(|b| (b.account_id, b.amount, b.quantity))
        .collect();
    let projection = profit_loss::carry_projection(tx, source, &input).await?;
    let tracking = resolve_account_tracking_relation(&mut **tx, &source.profile_name).await?;
    let paths = load_account_numbers(&mut **tx, &tracking).await?;
    let catalogue = profit_loss::catalogue_accounts(tx, &source.profile_name).await?;
    let mut types = BTreeMap::new();
    for (id, class) in catalogue {
        if let (Some(number), Some(class)) =
            (paths.get(&id), transfer_policy::class(class.as_deref())?)
        {
            types.insert(number.to_string(), class);
        }
    }
    let mut pl = Vec::new();
    for (id, amount, quantity) in &projection.sources {
        let number = paths
            .get(id)
            .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-10d4ae9a1f6f"))?
            .to_string();
        pl.push(AccountBalance {
            account_id: *id,
            account: number,
            amount: *amount,
            quantity: *quantity,
        });
        if !projection.posted {
            if let Some(balance) = balances
                .iter_mut()
                .find(|b| b.account_id == *id && b.quantity.currency() == quantity.currency())
            {
                balance.amount = zero;
                balance.quantity =
                    money_from_decimal(Decimal::ZERO, quantity.currency().iso_alpha_code)
                        .map_err(Status::invalid_argument)?;
            }
            if let Some(destination) = projection.destination {
                if let Some(balance) = balances.iter_mut().find(|b| b.account_id == destination) {
                    add(&mut balance.amount, *amount)?;
                }
            }
        }
    }
    let mut preview = Preview {
        accounts: Vec::new(),
        partial_roots: Vec::new(),
        problems: Vec::new(),
        count: 0,
        uncovered: zero,
        closing: zero,
    };
    if settings.closing_rules.is_empty() {
        preview
            .problems
            .push(problem(CarryAccountsProblemKind::NoRules, "", "", None));
    }
    let mut selected = Vec::new();
    let mut direct = Vec::new();
    let mut roots = BTreeMap::<String, (IsoMoney, IsoMoney, bool, bool)>::new();
    let mut rows =
        BTreeMap::<String, (IsoMoney, Vec<IsoMoney>, CarryAccountsSelectionStatus, i64)>::new();
    for balance in balances {
        if balance.amount.is_zero() && balance.quantity.is_zero() {
            continue;
        }
        let (mut status, rule) = selection::decide(
            &balance.account,
            settings.level,
            settings.allow_partial_roots,
            &types,
            &settings.closing_rules,
        );
        if balance.account_id == settings.closing {
            add(&mut preview.closing, balance.amount)?;
            if matches!(
                status,
                CarryAccountsSelectionStatus::Closed | CarryAccountsSelectionStatus::CarriedDirectly
            ) {
                status = CarryAccountsSelectionStatus::LeftOut;
            }
        }
        let root = balance.account[..balance.account.len().min(settings.level)].to_owned();
        let totals = roots.entry(root).or_insert((zero, zero, false, false));
        if status == CarryAccountsSelectionStatus::Closed {
            add(&mut preview.closing, balance.amount)?;
            add(&mut totals.0, balance.amount)?;
            totals.2 = true;
            selected.push(balance.clone());
        } else if status == CarryAccountsSelectionStatus::CarriedDirectly {
            // Carried, but outside the control accounts, so not part of their balance.
            add(&mut totals.0, balance.amount)?;
            totals.2 = true;
            direct.push(balance.clone());
        } else {
            add(&mut totals.1, balance.amount)?;
            totals.3 = true;
        }
        let row = rows
            .entry(balance.account)
            .or_insert((zero, Vec::new(), status, rule));
        add(&mut row.0, balance.amount)?;
        if !balance.quantity.is_zero() {
            row.1.push(balance.quantity);
        }
    }
    for balance in pl {
        let row = rows.entry(balance.account).or_insert((
            zero,
            Vec::new(),
            CarryAccountsSelectionStatus::ProfitLoss,
            0,
        ));
        add(&mut row.0, balance.amount)?;
        if !balance.quantity.is_zero() {
            row.1.push(balance.quantity);
        }
    }
    for (account, (balance, quantities, status, rule)) in rows {
        let root = &account[..account.len().min(settings.level)];
        if status == CarryAccountsSelectionStatus::NotCovered {
            preview.count += 1;
            add(&mut preview.uncovered, balance)?;
            preview.problems.push(problem(
                CarryAccountsProblemKind::NotCovered,
                root,
                &account,
                Some(&balance),
            ));
        } else if status == CarryAccountsSelectionStatus::Conflict {
            preview.problems.push(problem(
                CarryAccountsProblemKind::Conflict,
                root,
                &account,
                Some(&balance),
            ));
        }
        preview.accounts.push(CarryAccountsSelection {
            root: root.into(),
            account,
            balance: Some(money_to_proto(&balance)),
            foreign_quantities: quantities.iter().map(money_to_proto).collect(),
            status: status.into(),
            deciding_rule_id: rule,
        });
    }
    for (root, (closed, kept, has_closed, has_kept)) in roots {
        if has_closed && has_kept {
            preview.problems.push(problem(
                CarryAccountsProblemKind::PartialRoot,
                &root,
                "",
                Some(&kept),
            ));
            preview.partial_roots.push(CarryAccountsPartialRoot {
                root,
                closed: Some(money_to_proto(&closed)),
                kept: Some(money_to_proto(&kept)),
            });
        }
    }
    if !preview.closing.is_zero() {
        preview.problems.push(problem(
            CarryAccountsProblemKind::ClosingAccountBalance,
            "",
            &settings.closing_number,
            Some(&preview.closing),
        ));
    }
    let mut groups = calculation::group(selected, settings.level)?;
    direct.retain(|balance| balance.account.len() >= settings.level);
    if !direct.is_empty() {
        let mut total = zero;
        for balance in &direct {
            add(&mut total, balance.amount)?;
        }
        if total.is_zero() {
            groups.push(RootBalance {
                root: String::new(),
                accounts: direct,
                direct: true,
            });
        } else {
            preview.problems.push(problem(
                CarryAccountsProblemKind::DirectUnbalanced,
                "",
                "",
                Some(&total),
            ));
        }
    }
    Ok((preview, groups))
}

pub(super) fn apply(report: &mut ListCarryAccountsResponse, preview: Preview) {
    report.accounts = preview.accounts;
    report.partial_roots = preview.partial_roots;
    report.problems.extend(preview.problems);
    report.not_covered_count = preview.count;
    report.not_covered_total = Some(money_to_proto(&preview.uncovered));
    report.closing_account_balance = Some(money_to_proto(&preview.closing));
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// A run is read back from this text when its year is opened again.
    #[test]
    fn a_saved_preview_keeps_its_keys() {
        let money = |amount: &str| json!({"amount": amount, "currency": "EUR"});
        let stored = json!({
            "accounts": [{
                "account": "311001", "root": "311", "balance": money("10.00"), "foreign_quantities": [],
                "status": 1, "deciding_rule_id": 4,
            }],
            "partial_roots": [{"root": "311", "closed": money("4.00"), "kept": money("6.00")}],
            "issues": [{"kind": 7, "root": "311", "account": "311001", "amount": money("10.00")}],
            "count": 1,
            "uncovered": money("0.00"),
            "closing": money("10.00"),
        });
        let preview: Preview = serde_json::from_value(stored.clone()).unwrap();
        assert_eq!(preview.problems[0].kind(), CarryAccountsProblemKind::NotCovered);
        assert_eq!(serde_json::to_value(preview).unwrap(), stored);
    }
}
