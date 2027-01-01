use super::Mode;
use crate::column_types::money::IsoMoney;
use crate::modules::accounting::AccountNumber;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use tonic::Status;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct AccountBalance {
    pub account_id: i64,
    pub account: String,
    #[serde(with = "common::iso_money::serde")]
    pub amount: IsoMoney,
    #[serde(with = "common::iso_money::serde")]
    pub quantity: IsoMoney,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct RootBalance {
    /// Empty for the direct group, which spans roots; `direct` says which it is.
    pub root: String,
    pub accounts: Vec<AccountBalance>,
    /// Closed and opened without the control accounts.
    pub direct: bool,
}

pub(super) fn root(account: &str, level: usize) -> Result<String, Status> {
    AccountNumber::parse(account).map_err(Status::invalid_argument)?;
    if level == 0 || level > 32 || account.len() < level {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d4565958751c",
        ));
    }
    Ok(account[..level].to_owned())
}

pub(super) fn renumber(account: &str, source: &str, target: &str) -> Result<String, Status> {
    let suffix = account
        .strip_prefix(source)
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-c47ef8d217d2"))?;
    let number = format!("{target}{suffix}");
    AccountNumber::parse(&number).map_err(Status::invalid_argument)?;
    Ok(number)
}

/// The new-year account a source account opens on. The longest matching rule
/// decides: exact keeps the digits after the rule's prefix, basic merges onto
/// the rule's target. Without a rule, exact keeps the number and basic merges
/// onto the root.
pub(super) fn target(
    account: &str,
    root: &str,
    rules: &BTreeMap<String, String>,
    mode: Mode,
) -> Result<String, Status> {
    let rule = (1..=account.len())
        .rev()
        .find_map(|length| rules.get_key_value(&account[..length]));
    match (mode, rule) {
        (Mode::Exact, Some((source, target))) => renumber(account, source, target),
        (Mode::Exact, None) => Ok(account.to_owned()),
        (Mode::Basic, Some((_, target))) => Ok(target.clone()),
        (Mode::Basic, None) => Ok(root.to_owned()),
    }
}

pub(super) fn group(
    accounts: Vec<AccountBalance>,
    level: usize,
) -> Result<Vec<RootBalance>, Status> {
    let mut groups = BTreeMap::<String, Vec<AccountBalance>>::new();
    for account in accounts {
        if (account.amount.is_zero() && account.quantity.is_zero()) || account.account.len() < level
        {
            continue;
        }
        groups
            .entry(root(&account.account, level)?)
            .or_default()
            .push(account);
    }
    Ok(groups
        .into_iter()
        .map(|(root, accounts)| RootBalance {
            root,
            accounts,
            direct: false,
        })
        .collect())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, strum::IntoStaticStr)]
pub(super) enum Side {
    #[strum(serialize = "debit")]
    Debit,
    #[strum(serialize = "credit")]
    Credit,
}
impl Side {
    pub fn for_balance(amount: Decimal, quantity: Decimal) -> Self {
        if (!amount.is_zero() && amount.is_sign_negative())
            || (amount.is_zero() && quantity.is_sign_negative())
        {
            Self::Credit
        } else {
            Self::Debit
        }
    }
    pub fn opposite(self) -> Self {
        match self {
            Self::Debit => Self::Credit,
            Self::Credit => Self::Debit,
        }
    }
    pub fn code(self) -> &'static str {
        self.into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::column_types::money::money_from_decimal;
    #[test]
    fn carry_accounts_groups_direct_balances_and_preserves_root_own_balance() {
        let rows = [
            ("123", 1000),
            ("311", 50),
            ("311101", 200),
            ("311102", 300),
            ("321", -1500),
        ]
        .into_iter()
        .map(|(account, amount)| AccountBalance {
            account_id: 1,
            account: account.into(),
            amount: money_from_decimal(Decimal::from(amount), "EUR").unwrap(),
            quantity: money_from_decimal(Decimal::ZERO, "EUR").unwrap(),
        })
        .collect();
        let roots = group(rows, 3).unwrap();
        assert_eq!(roots.len(), 3);
        assert_eq!(
            roots[1]
                .accounts
                .iter()
                .map(|a| *a.amount.amount())
                .sum::<Decimal>(),
            Decimal::from(550)
        );
        assert_eq!(roots[1].accounts.len(), 3);
        assert!(root("31", 3).is_err());
        assert!(root("311", 0).is_err());
        assert!(root("31x", 3).is_err());
    }
    #[test]
    fn carry_accounts_renumber_replaces_only_root_prefix() {
        assert_eq!(renumber("311101", "311", "315").unwrap(), "315101");
        assert_eq!(renumber("311", "311", "315").unwrap(), "315");
        assert_eq!(renumber("001101", "001", "002").unwrap(), "002101");
        assert!(renumber("321101", "311", "315").is_err());
    }
    #[test]
    fn carry_accounts_most_specific_rule_picks_target() {
        let rules = BTreeMap::from([
            ("311".to_owned(), "315".to_owned()),
            ("311001".to_owned(), "378005".to_owned()),
        ]);
        let exact = |account| target(account, "311", &rules, Mode::Exact).unwrap();
        assert_eq!(exact("311001"), "378005");
        assert_eq!(exact("311002"), "315002");
        assert_eq!(exact("311"), "315");
        assert_eq!(target("321001", "321", &rules, Mode::Exact).unwrap(), "321001");
        let basic = |account| target(account, "311", &rules, Mode::Basic).unwrap();
        assert_eq!(basic("311001"), "378005");
        assert_eq!(basic("311002"), "315");
        assert_eq!(target("321001", "321", &rules, Mode::Basic).unwrap(), "321");
    }
    #[test]
    fn carry_accounts_closing_and_opening_sides_mirror() {
        for amount in [1500, -1500] {
            let balance = Decimal::from(amount);
            let opening = Side::for_balance(balance, Decimal::ZERO);
            let closing = opening.opposite();
            let signed = |side| {
                if side == Side::Debit {
                    balance.abs()
                } else {
                    -balance.abs()
                }
            };
            assert_eq!(balance + signed(closing), Decimal::ZERO);
            assert_eq!(signed(opening) + signed(closing), Decimal::ZERO);
        }
        assert_eq!(
            Side::for_balance(Decimal::ZERO, -Decimal::ONE),
            Side::Credit
        );
    }
}

#[cfg(test)]
mod capability_tests {
    #[test]
    fn carry_accounts_role_is_exclusive_and_migrations_are_shared() {
        let installed = crate::capabilities::registry();
        installed.validate().unwrap();
        for id in ["carry_basic", "carry_exact"] {
            let selected = installed
                .selected(&["accounting".into(), id.into()])
                .unwrap();
            assert!(selected.contains(id));
            assert_eq!(
                selected
                    .migrations()
                    .filter(|(id, _)| *id == "carry_accounts")
                    .count(),
                1
            );
        }
        for ids in [
            ["carry_basic", "carry_exact"],
            ["carry_basic", "carry_manual"],
            ["carry_exact", "carry_manual"],
        ] {
            assert!(
                installed
                    .selected(&["accounting".into(), ids[0].into(), ids[1].into()])
                    .is_err()
            );
        }
    }
}
