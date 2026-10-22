use common::field_type::{AccountingField, FieldType};
use prost_types::{Value, value::Kind};
use std::collections::HashMap;
use tonic::Status;


#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AccountBalanceSide {
    Debit,
    Credit,
    Either,
}

impl AccountBalanceSide {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Debit => "debit",
            Self::Credit => "credit",
            Self::Either => "either",
        }
    }

    pub(crate) fn parse(value: &str) -> Option<Self> {
        match value {
            "debit" => Some(Self::Debit),
            "credit" => Some(Self::Credit),
            "either" => Some(Self::Either),
            _ => None,
        }
    }
}

pub const ACCOUNT_BALANCE_SIDES: [&str; 3] = [
    AccountBalanceSide::Debit.as_str(),
    AccountBalanceSide::Credit.as_str(),
    AccountBalanceSide::Either.as_str(),
];

pub(crate) fn apply_account_balance_side_defaults(
    data: &mut HashMap<String, Value>,
    logical_types: &HashMap<String, FieldType>,
) {
    let deleted = data
        .get("deleted")
        .and_then(|value| value.kind.as_ref())
        .is_some_and(|kind| matches!(kind, Kind::BoolValue(true)));
    if deleted {
        return;
    }

    for (column_name, field_type) in logical_types {
        if *field_type != FieldType::Accounting(AccountingField::BalanceSide) {
            continue;
        }
        let missing_or_empty =
            data.get(column_name)
                .is_none_or(|value| match value.kind.as_ref() {
                    None | Some(Kind::NullValue(_)) => true,
                    Some(Kind::StringValue(value)) => value.trim().is_empty(),
                    _ => false,
                });
        if missing_or_empty {
            data.insert(
                column_name.clone(),
                string_value(AccountBalanceSide::Either.as_str()),
            );
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StatementClass {
    Assets,
    EquityAndLiabilities,
    Expenses,
    Revenue,
}

impl StatementClass {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Assets => "A",
            Self::EquityAndLiabilities => "P",
            Self::Expenses => "N",
            Self::Revenue => "V",
        }
    }

    pub(crate) fn parse(value: &str) -> Option<Self> {
        match value {
            "A" => Some(Self::Assets),
            "P" => Some(Self::EquityAndLiabilities),
            "N" => Some(Self::Expenses),
            "V" => Some(Self::Revenue),
            _ => None,
        }
    }
}

pub const STATEMENT_CLASSES: [&str; 4] = [
    StatementClass::Assets.as_str(),
    StatementClass::EquityAndLiabilities.as_str(),
    StatementClass::Expenses.as_str(),
    StatementClass::Revenue.as_str(),
];

/// Validates and normalizes the logical account-classification column types.
///
/// Group keys are deliberately user-defined and language-neutral to the
/// backend. Balance sides and statement classes are semantic machine values
/// and therefore use closed vocabularies.
pub fn validate_account_group_values(
    data: &mut HashMap<String, Value>,
    logical_types: &HashMap<String, FieldType>,
) -> Result<(), Status> {
    for (column_name, field_type) in logical_types {
        if *field_type == FieldType::Accounting(AccountingField::AccountGroup) {
            normalize_group(column_name, data)?;
        } else if *field_type == FieldType::Accounting(AccountingField::BalanceSide) {
            normalize_side(column_name, data)?;
        } else if *field_type == FieldType::Accounting(AccountingField::StatementClass) {
            normalize_statement_class(column_name, data)?;
        }
    }
    Ok(())
}

fn normalize_statement_class(
    column_name: &str,
    data: &mut HashMap<String, Value>,
) -> Result<(), Status> {
    let Some(kind) = data.get(column_name).and_then(|value| value.kind.clone()) else {
        return Ok(());
    };
    match kind {
        Kind::StringValue(class) => {
            let normalized = class.trim().to_ascii_uppercase();
            if normalized.is_empty() {
                data.insert(column_name.to_string(), null_value());
                return Ok(());
            }
            let class = StatementClass::parse(&normalized).ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-7977cf237f4d",
                    &[("v0", format!("{}", column_name))],
                )
            })?;
            data.insert(column_name.to_string(), string_value(class.as_str()));
            Ok(())
        }
        Kind::NullValue(_) => Ok(()),
        _ => Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-ca52d752e39a",
            &[("v0", format!("{}", column_name))],
        )),
    }
}

fn normalize_group(column_name: &str, data: &mut HashMap<String, Value>) -> Result<(), Status> {
    let Some(kind) = data.get(column_name).and_then(|value| value.kind.clone()) else {
        return Ok(());
    };
    match kind {
        Kind::StringValue(group) => {
            let normalized = group.trim();
            if normalized.is_empty() {
                data.insert(column_name.to_string(), null_value());
            } else if normalized != group {
                data.insert(column_name.to_string(), string_value(normalized));
            }
            Ok(())
        }
        Kind::NullValue(_) => Ok(()),
        _ => Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-c69b65ec54e5",
            &[("v0", format!("{}", column_name))],
        )),
    }
}

fn normalize_side(column_name: &str, data: &mut HashMap<String, Value>) -> Result<(), Status> {
    let Some(kind) = data.get(column_name).and_then(|value| value.kind.clone()) else {
        return Ok(());
    };
    match kind {
        Kind::StringValue(side) => {
            let normalized = side.trim().to_ascii_lowercase();
            if normalized.is_empty() {
                data.insert(column_name.to_string(), null_value());
                return Ok(());
            }
            let side = AccountBalanceSide::parse(&normalized).ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-2f19efaea676",
                    &[("v0", format!("{}", column_name))],
                )
            })?;
            data.insert(column_name.to_string(), string_value(side.as_str()));
            Ok(())
        }
        Kind::NullValue(_) => Ok(()),
        _ => Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-588bc7b1317b",
            &[("v0", format!("{}", column_name))],
        )),
    }
}

fn string_value(value: &str) -> Value {
    Value {
        kind: Some(Kind::StringValue(value.to_string())),
    }
}

fn null_value() -> Value {
    Value {
        kind: Some(Kind::NullValue(0)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn value(value: &str) -> Value {
        string_value(value)
    }

    #[test]
    fn account_groups_are_arbitrary_trimmed_text() {
        let mut data = HashMap::from([(
            "group".to_string(),
            value("  Obe\u{017e}n\u{00fd} majetok  "),
        )]);
        let types = HashMap::from([("group".to_string(), FieldType::Accounting(AccountingField::AccountGroup))]);

        validate_account_group_values(&mut data, &types).unwrap();

        assert_eq!(
            data["group"].kind,
            Some(Kind::StringValue(
                "Obe\u{017e}n\u{00fd} majetok".to_string()
            ))
        );
    }

    #[test]
    fn balance_sides_are_normalized_to_canonical_values() {
        let mut data = HashMap::from([("side".to_string(), value(" CREDIT "))]);
        let types = HashMap::from([(
            "side".to_string(),
            FieldType::Accounting(AccountingField::BalanceSide),
        )]);

        validate_account_group_values(&mut data, &types).unwrap();

        assert_eq!(
            data["side"].kind,
            Some(Kind::StringValue("credit".to_string()))
        );
    }

    #[test]
    fn balance_sides_reject_unknown_values() {
        let mut data = HashMap::from([("side".to_string(), value("asset"))]);
        let types = HashMap::from([(
            "side".to_string(),
            FieldType::Accounting(AccountingField::BalanceSide),
        )]);

        let error = validate_account_group_values(&mut data, &types).unwrap_err();

        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn missing_and_empty_balance_sides_default_to_either() {
        let mut data = HashMap::from([
            ("empty".to_string(), value("  ")),
            ("null".to_string(), null_value()),
        ]);
        let types = HashMap::from([
            (
                "missing".to_string(),
                FieldType::Accounting(AccountingField::BalanceSide),
            ),
            (
                "empty".to_string(),
                FieldType::Accounting(AccountingField::BalanceSide),
            ),
            (
                "null".to_string(),
                FieldType::Accounting(AccountingField::BalanceSide),
            ),
        ]);

        apply_account_balance_side_defaults(&mut data, &types);

        for column in ["missing", "empty", "null"] {
            assert_eq!(
                data[column].kind,
                Some(Kind::StringValue("either".to_string()))
            );
        }
    }

    #[test]
    fn balance_side_defaults_do_not_change_supplied_or_deleted_values() {
        let mut supplied = HashMap::from([("side".to_string(), value("invalid"))]);
        let types = HashMap::from([(
            "side".to_string(),
            FieldType::Accounting(AccountingField::BalanceSide),
        )]);

        apply_account_balance_side_defaults(&mut supplied, &types);
        assert_eq!(
            supplied["side"].kind,
            Some(Kind::StringValue("invalid".to_string()))
        );

        let mut deleted = HashMap::from([(
            "deleted".to_string(),
            Value {
                kind: Some(Kind::BoolValue(true)),
            },
        )]);
        apply_account_balance_side_defaults(&mut deleted, &types);
        assert!(!deleted.contains_key("side"));
    }

    #[test]
    fn statement_classes_are_normalized_to_canonical_values() {
        let mut data = HashMap::from([("class".to_string(), value(" v "))]);
        let types = HashMap::from([(
            "class".to_string(),
            FieldType::Accounting(AccountingField::StatementClass),
        )]);

        validate_account_group_values(&mut data, &types).unwrap();

        assert_eq!(data["class"].kind, Some(Kind::StringValue("V".to_string())));
    }

    #[test]
    fn statement_classes_reject_unknown_values() {
        let mut data = HashMap::from([("class".to_string(), value("X"))]);
        let types = HashMap::from([(
            "class".to_string(),
            FieldType::Accounting(AccountingField::StatementClass),
        )]);

        let error = validate_account_group_values(&mut data, &types).unwrap_err();

        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn empty_values_become_null_for_required_validation_to_handle() {
        let mut data = HashMap::from([
            ("group".to_string(), value("  ")),
            ("side".to_string(), value("")),
            ("class".to_string(), value(" \t")),
        ]);
        let types = HashMap::from([
            ("group".to_string(), FieldType::Accounting(AccountingField::AccountGroup)),
            (
                "side".to_string(),
                FieldType::Accounting(AccountingField::BalanceSide),
            ),
            (
                "class".to_string(),
                FieldType::Accounting(AccountingField::StatementClass),
            ),
        ]);

        validate_account_group_values(&mut data, &types).unwrap();

        assert_eq!(data["group"].kind, Some(Kind::NullValue(0)));
        assert_eq!(data["side"].kind, Some(Kind::NullValue(0)));
        assert_eq!(data["class"].kind, Some(Kind::NullValue(0)));
    }
}
