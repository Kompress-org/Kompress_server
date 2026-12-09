use crate::modules::accounting::{AccountNumber, account_values::StatementClass};
use common::proto::kompress::accounting::{
    CarryAccountsAccountType, CarryAccountsClosingRule, CarryAccountsSelectionAction,
    CarryAccountsSelectionStatus as SelectionStatus, carry_accounts_closing_rule::What,
};
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction};
use std::collections::BTreeMap;
use tonic::Status;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum WhatAccount {
    Number(String),
    Type(StatementClass),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Action {
    Include,
    LeaveOut,
    /// Closed and opened without 702/701; the selected accounts balance each other.
    CarryDirect,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Rule {
    pub id: i64,
    pub what: WhatAccount,
    pub action: Action,
}
impl Rule {
    pub fn proto(&self) -> CarryAccountsClosingRule {
        CarryAccountsClosingRule {
            id: self.id,
            what: Some(match &self.what {
                WhatAccount::Number(number) => What::AccountNumber(number.clone()),
                WhatAccount::Type(class) => What::AccountType(
                    match class {
                        StatementClass::Assets => CarryAccountsAccountType::A,
                        StatementClass::EquityAndLiabilities => CarryAccountsAccountType::P,
                        StatementClass::Expenses => CarryAccountsAccountType::N,
                        StatementClass::Revenue => CarryAccountsAccountType::V,
                    }
                    .into(),
                ),
            }),
            action: match self.action {
                Action::Include => CarryAccountsSelectionAction::Include,
                Action::LeaveOut => CarryAccountsSelectionAction::LeaveOut,
                Action::CarryDirect => CarryAccountsSelectionAction::CarryDirect,
            }
            .into(),
        }
    }
}

pub(super) async fn load(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    settings: i64,
    level: usize,
    partial: bool,
) -> Result<Vec<Rule>, Status> {
    let rows = sqlx::query!(
        "SELECT id, settings_id, account_number, account_type, action FROM carry_account_closing_rules WHERE schema_id = $1 AND NOT deleted ORDER BY id",
        schema,
    ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    rows.into_iter()
        .map(|row| {
            if row.settings_id != settings {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-f880362a9113",
                ));
            }
            let what = match (
                row.account_number.filter(|n| !n.is_empty()),
                row.account_type.filter(|c| !c.is_empty()),
            ) {
                (Some(number), None) => {
                    AccountNumber::parse(&number).map_err(Status::invalid_argument)?;
                    if !partial && number.len() > level {
                        return Err(crate::i18n::status(
                            tonic::Code::FailedPrecondition,
                            "server-39858309a560",
                        ));
                    }
                    WhatAccount::Number(number)
                }
                (None, Some(class)) => {
                    WhatAccount::Type(StatementClass::parse(&class).ok_or_else(|| {
                        crate::i18n::status(tonic::Code::InvalidArgument, "server-8585d27f0407")
                    })?)
                }
                _ => {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-534346ab4a0c",
                    ));
                }
            };
            let action = match row.action.as_str() {
                "include" => Action::Include,
                "leave_out" => Action::LeaveOut,
                "carry_direct" => Action::CarryDirect,
                _ => {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-295e01f0b85f",
                    ));
                }
            };
            Ok(Rule { id: row.id, what, action })
        })
        .collect()
}

pub(super) fn inherited_type(
    number: &str,
    types: &BTreeMap<String, StatementClass>,
) -> Option<StatementClass> {
    (1..=number.len())
        .rev()
        .find_map(|length| types.get(&number[..length]).copied())
}

pub(super) fn decide(
    number: &str,
    level: usize,
    partial: bool,
    types: &BTreeMap<String, StatementClass>,
    rules: &[Rule],
) -> (SelectionStatus, i64) {
    let number = if partial {
        number
    } else {
        &number[..number.len().min(level)]
    };
    let class = inherited_type(number, types);
    let matching: Vec<_> = rules
        .iter()
        .filter_map(|rule| {
            let precision = match &rule.what {
                WhatAccount::Number(prefix) if number.starts_with(prefix) => prefix.len() + 1,
                WhatAccount::Type(value) if Some(*value) == class => 1,
                _ => return None,
            };
            Some((precision, rule))
        })
        .collect();
    let Some(precision) = matching.iter().map(|(precision, _)| *precision).max() else {
        return (SelectionStatus::NotCovered, 0);
    };
    let mut include = None;
    let mut exclude = None;
    let mut direct = None;
    for (_, rule) in matching.into_iter().filter(|(p, _)| *p == precision) {
        match rule.action {
            Action::Include => include.get_or_insert(rule.id),
            Action::LeaveOut => exclude.get_or_insert(rule.id),
            Action::CarryDirect => direct.get_or_insert(rule.id),
        };
    }
    if [include, exclude, direct].iter().flatten().count() > 1 {
        let id = exclude.or(direct).expect("a conflict has a non-include rule");
        return (SelectionStatus::Conflict, id);
    }
    match (include, exclude, direct) {
        (_, Some(id), _) => (SelectionStatus::LeftOut, id),
        (_, _, Some(id)) => (SelectionStatus::CarriedDirectly, id),
        (Some(id), _, _) => (SelectionStatus::Closed, id),
        _ => unreachable!(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn carry_accounts_selection_duplicate_includes_are_not_conflicts() {
        let types = BTreeMap::from([("31".into(), StatementClass::Revenue), ("311".into(), StatementClass::Assets)]);
        assert_eq!(inherited_type("311101", &types), Some(StatementClass::Assets));
        assert_eq!(inherited_type("312101", &types), Some(StatementClass::Revenue));
        assert_eq!(inherited_type("321", &types), None);
        let rules = vec![
            Rule { id: 1, what: WhatAccount::Type(StatementClass::Assets), action: Action::Include },
            Rule { id: 2, what: WhatAccount::Number("311".into()), action: Action::Include },
            Rule { id: 3, what: WhatAccount::Number("311".into()), action: Action::Include },
        ];
        assert_eq!(decide("311101", 3, true, &types, &rules), (SelectionStatus::Closed, 2));
        assert_eq!(decide("311101", 3, false, &types, &rules), (SelectionStatus::Closed, 2));
    }

    #[test]
    fn carry_accounts_selection_carry_direct_and_its_conflicts() {
        let types = BTreeMap::new();
        let mut rules = vec![Rule { id: 1, what: WhatAccount::Number("75".into()), action: Action::CarryDirect }];
        assert_eq!(decide("751001", 3, false, &types, &rules), (SelectionStatus::CarriedDirectly, 1));
        rules.push(Rule { id: 2, what: WhatAccount::Number("75".into()), action: Action::Include });
        assert_eq!(decide("751001", 3, false, &types, &rules), (SelectionStatus::Conflict, 1));
        rules.push(Rule { id: 3, what: WhatAccount::Number("751".into()), action: Action::CarryDirect });
        assert_eq!(decide("751001", 3, false, &types, &rules), (SelectionStatus::CarriedDirectly, 3));
    }

    #[test]
    fn carry_accounts_selection_type_conflict_is_overridden_by_number() {
        let types = BTreeMap::from([("311".into(), StatementClass::Assets)]);
        let mut rules = vec![
            Rule { id: 1, what: WhatAccount::Type(StatementClass::Assets), action: Action::Include },
            Rule { id: 2, what: WhatAccount::Type(StatementClass::Assets), action: Action::LeaveOut },
        ];
        assert_eq!(decide("311101", 3, true, &types, &rules), (SelectionStatus::Conflict, 2));
        rules.push(Rule { id: 3, what: WhatAccount::Number("31".into()), action: Action::Include });
        assert_eq!(decide("311101", 3, true, &types, &rules), (SelectionStatus::Closed, 3));
        assert_eq!(decide("311101", 3, true, &types, &[]), (SelectionStatus::NotCovered, 0));
    }

    #[test]
    fn carry_accounts_selection_precision_inheritance_and_flag() {
        let types = BTreeMap::from([
            ("311".into(), StatementClass::Assets),
            ("311102".into(), StatementClass::Revenue),
        ]);
        assert_eq!(
            inherited_type("311101", &types),
            Some(StatementClass::Assets)
        );
        assert_eq!(
            inherited_type("311102", &types),
            Some(StatementClass::Revenue)
        );
        let mut rules = vec![Rule {
            id: 1,
            what: WhatAccount::Type(StatementClass::Assets),
            action: Action::Include,
        }];
        assert_eq!(
            decide("311101", 3, false, &types, &rules),
            (SelectionStatus::Closed, 1)
        );
        rules.push(Rule {
            id: 2,
            what: WhatAccount::Number("311102".into()),
            action: Action::LeaveOut,
        });
        assert_eq!(
            decide("311102", 3, false, &types, &rules),
            (SelectionStatus::Closed, 1)
        );
        assert_eq!(
            decide("311102", 3, true, &types, &rules),
            (SelectionStatus::LeftOut, 2)
        );
        rules.push(Rule {
            id: 3,
            what: WhatAccount::Number("311102".into()),
            action: Action::Include,
        });
        assert_eq!(
            decide("311102", 3, true, &types, &rules),
            (SelectionStatus::Conflict, 2)
        );
        assert_eq!(
            decide("395", 3, true, &types, &rules),
            (SelectionStatus::NotCovered, 0)
        );
        rules.push(Rule {
            id: 4,
            what: WhatAccount::Number("31".into()),
            action: Action::LeaveOut,
        });
        rules.push(Rule {
            id: 5,
            what: WhatAccount::Number("311".into()),
            action: Action::Include,
        });
        assert_eq!(
            decide("311101", 3, true, &types, &rules),
            (SelectionStatus::Closed, 5)
        );
    }
}
