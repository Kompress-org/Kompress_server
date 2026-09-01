use prost_types::{Value, value::Kind};
use std::collections::HashMap;
use tonic::Status;

use crate::table_definition::models::{
    ACCOUNT_BALANCE_SIDE_FIELD_TYPE, ACCOUNT_GROUP_FIELD_TYPE,
};

pub const ACCOUNT_BALANCE_SIDES: [&str; 3] = ["debit", "credit", "either"];

/// Validates and normalizes the two logical account-grouping column types.
///
/// Group keys are deliberately user-defined and language-neutral to the
/// backend. Balance sides are semantic machine values and therefore use a
/// closed vocabulary.
pub fn validate_account_group_values(
    data: &mut HashMap<String, Value>,
    logical_types: &HashMap<String, String>,
) -> Result<(), Status> {
    for (column_name, field_type) in logical_types {
        if field_type.eq_ignore_ascii_case(ACCOUNT_GROUP_FIELD_TYPE) {
            normalize_group(column_name, data)?;
        } else if field_type.eq_ignore_ascii_case(ACCOUNT_BALANCE_SIDE_FIELD_TYPE) {
            normalize_side(column_name, data)?;
        }
    }
    Ok(())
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
        _ => Err(Status::invalid_argument(format!(
            "Expected a string for account-group column '{}'",
            column_name
        ))),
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
            if !ACCOUNT_BALANCE_SIDES.contains(&normalized.as_str()) {
                return Err(Status::invalid_argument(format!(
                    "Invalid account balance side for '{}': expected debit, credit, or either",
                    column_name
                )));
            }
            data.insert(column_name.to_string(), string_value(&normalized));
            Ok(())
        }
        Kind::NullValue(_) => Ok(()),
        _ => Err(Status::invalid_argument(format!(
            "Expected a string for account-balance-side column '{}'",
            column_name
        ))),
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
        let types = HashMap::from([(
            "group".to_string(),
            ACCOUNT_GROUP_FIELD_TYPE.to_string(),
        )]);

        validate_account_group_values(&mut data, &types).unwrap();

        assert_eq!(
            data["group"].kind,
            Some(Kind::StringValue("Obe\u{017e}n\u{00fd} majetok".to_string()))
        );
    }

    #[test]
    fn balance_sides_are_normalized_to_canonical_values() {
        let mut data = HashMap::from([("side".to_string(), value(" CREDIT "))]);
        let types = HashMap::from([(
            "side".to_string(),
            ACCOUNT_BALANCE_SIDE_FIELD_TYPE.to_string(),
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
            ACCOUNT_BALANCE_SIDE_FIELD_TYPE.to_string(),
        )]);

        let error = validate_account_group_values(&mut data, &types).unwrap_err();

        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn empty_values_become_null_for_required_validation_to_handle() {
        let mut data = HashMap::from([
            ("group".to_string(), value("  ")),
            ("side".to_string(), value("")),
        ]);
        let types = HashMap::from([
            ("group".to_string(), ACCOUNT_GROUP_FIELD_TYPE.to_string()),
            (
                "side".to_string(),
                ACCOUNT_BALANCE_SIDE_FIELD_TYPE.to_string(),
            ),
        ]);

        validate_account_group_values(&mut data, &types).unwrap();

        assert_eq!(data["group"].kind, Some(Kind::NullValue(0)));
        assert_eq!(data["side"].kind, Some(Kind::NullValue(0)));
    }
}
