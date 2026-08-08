//! Runtime enforcement of stored table-validation rules.
//!
//! This module applies the canonical field-validation config from
//! `table_validation_rules` to incoming table-data writes. Validation is
//! performed on the backend's raw canonical value, not on any masked display
//! representation used by clients.

use crate::table_validation::config::deserialize_field_validation;
use crate::table_validation::config::has_meaningful_validation;
use crate::table_validation::post::repo;
use common::proto::komp_ac::table_validation::{
    CharacterConstraintKind, CountMode, FieldValidation, PatternPositionKind,
};
use prost_types::Value;
use prost_types::value::Kind;
use regex::Regex;
use sqlx::PgPool;
use std::collections::{HashMap, HashSet};
use tonic::Status;
use validation_core::{CountMode as CoreCountMode, count_text as count_core_text};

#[derive(Debug)]
struct CompiledMask {
    raw_slot_count: usize,
    literal_chars: HashSet<char>,
}

pub async fn load_runtime_validations(
    db_pool: &PgPool,
    table_def_id: i64,
) -> Result<HashMap<String, FieldValidation>, Status> {
    let rules = repo::get_validations(db_pool, table_def_id)
        .await
        .map_err(|e| Status::internal(format!("Failed to fetch validation rules: {}", e)))?;

    let mut validations = HashMap::with_capacity(rules.len());
    for rule in rules {
        let display_name = rule.display_name.ok_or_else(|| {
            Status::failed_precondition("A stored validation column has no public alias mapping")
        })?;
        let validation =
            deserialize_field_validation(display_name.clone(), rule.config).map_err(|e| {
                Status::internal(format!(
                    "Stored validation config for column '{}' is invalid: {}",
                    rule.data_key, e
                ))
            })?;

        if has_meaningful_validation(&validation) {
            validations.insert(display_name, validation);
        }
    }

    Ok(validations)
}

pub fn validate_post_input(
    validations: &HashMap<String, FieldValidation>,
    column_types: &HashMap<String, String>,
    request_data: &HashMap<String, Value>,
) -> Result<(), Status> {
    for (field_name, validation) in validations {
        let sql_type = column_types.get(field_name).ok_or_else(|| {
            Status::internal(format!(
                "Validation config references unknown column '{}'",
                field_name
            ))
        })?;

        if validation.required && !request_data.contains_key(field_name) {
            return Err(Status::invalid_argument(format!(
                "Validation failed for column '{}': value is required",
                field_name
            )));
        }

        if let Some(value) = request_data.get(field_name) {
            validate_field_value(field_name, sql_type, value, validation)?;
        }
    }

    Ok(())
}

pub fn validate_put_input(
    validations: &HashMap<String, FieldValidation>,
    column_types: &HashMap<String, String>,
    request_data: &HashMap<String, Value>,
) -> Result<(), Status> {
    for (field_name, value) in request_data {
        let Some(validation) = validations.get(field_name) else {
            continue;
        };

        let sql_type = column_types.get(field_name).ok_or_else(|| {
            Status::internal(format!(
                "Validation config references unknown column '{}'",
                field_name
            ))
        })?;

        validate_field_value(field_name, sql_type, value, validation)?;
    }

    Ok(())
}

fn validate_field_value(
    field_name: &str,
    sql_type: &str,
    value: &Value,
    validation: &FieldValidation,
) -> Result<(), Status> {
    if let Some(kind) = &value.kind {
        if matches!(kind, Kind::NullValue(_)) {
            return validate_empty_value(field_name, validation);
        }
    } else {
        return validate_empty_value(field_name, validation);
    }

    if sql_type != "TEXT" {
        return Ok(());
    }

    let Some(Kind::StringValue(raw_value)) = value.kind.as_ref() else {
        return Ok(());
    };

    if raw_value.is_empty() {
        return validate_empty_value(field_name, validation);
    }

    if let Some(mask) = &validation.mask {
        let compiled_mask = compile_mask(mask)?;
        validate_masked_raw_value(field_name, raw_value, &compiled_mask)?;
    }

    if let Some(limits) = &validation.limits {
        let count = count_text(raw_value, limits.count_mode)?;

        if limits.min > 0 && count < limits.min as usize {
            return Err(Status::invalid_argument(format!(
                "Validation failed for column '{}': value is shorter than the minimum length {}",
                field_name, limits.min
            )));
        }

        if limits.max > 0 && count > limits.max as usize {
            return Err(Status::invalid_argument(format!(
                "Validation failed for column '{}': value exceeds the maximum length {}",
                field_name, limits.max
            )));
        }
    }

    if let Some(pattern_rules) = &validation.pattern {
        validate_pattern_rules(field_name, raw_value, pattern_rules)?;
    }

    if let Some(allowed_values) = &validation.allowed_values {
        let matches = if allowed_values.case_insensitive {
            allowed_values
                .values
                .iter()
                .any(|allowed| allowed.eq_ignore_ascii_case(raw_value))
        } else {
            allowed_values
                .values
                .iter()
                .any(|allowed| allowed == raw_value)
        };

        if !matches {
            return Err(Status::invalid_argument(format!(
                "Validation failed for column '{}': value is not one of the allowed options",
                field_name
            )));
        }
    }

    Ok(())
}

fn validate_empty_value(field_name: &str, validation: &FieldValidation) -> Result<(), Status> {
    if validation.required {
        return Err(Status::invalid_argument(format!(
            "Validation failed for column '{}': value is required",
            field_name
        )));
    }

    if let Some(allowed_values) = &validation.allowed_values {
        if !allowed_values.allow_empty {
            return Err(Status::invalid_argument(format!(
                "Validation failed for column '{}': empty value is not allowed",
                field_name
            )));
        }
    }

    Ok(())
}

fn count_text(text: &str, count_mode: i32) -> Result<usize, Status> {
    let count_mode = CountMode::try_from(count_mode)
        .map_err(|_| Status::invalid_argument("Invalid validation count mode"))?;

    let core_mode = match count_mode {
        CountMode::Unspecified | CountMode::Chars => CoreCountMode::Characters,
        CountMode::Bytes => CoreCountMode::Bytes,
        CountMode::DisplayWidth => CoreCountMode::DisplayWidth,
    };

    Ok(count_core_text(text, core_mode))
}

fn compile_mask(
    mask: &common::proto::komp_ac::table_validation::DisplayMask,
) -> Result<CompiledMask, Status> {
    let input_char = single_character(&mask.input_char).ok_or_else(|| {
        Status::internal("Stored validation mask has invalid input_char".to_string())
    })?;

    let mut raw_slot_count = 0_usize;
    let mut literal_chars = HashSet::new();

    for ch in mask.pattern.chars() {
        if ch == input_char {
            raw_slot_count += 1;
        } else {
            literal_chars.insert(ch);
        }
    }

    Ok(CompiledMask {
        raw_slot_count,
        literal_chars,
    })
}

fn validate_masked_raw_value(
    field_name: &str,
    raw_value: &str,
    compiled_mask: &CompiledMask,
) -> Result<(), Status> {
    if raw_value.chars().count() > compiled_mask.raw_slot_count {
        return Err(Status::invalid_argument(format!(
            "Validation failed for column '{}': value exceeds mask capacity of {} raw characters",
            field_name, compiled_mask.raw_slot_count
        )));
    }

    if let Some(literal) = raw_value
        .chars()
        .find(|ch| compiled_mask.literal_chars.contains(ch))
    {
        return Err(Status::invalid_argument(format!(
            "Validation failed for column '{}': value contains mask literal '{}'; submit the raw value without display separators",
            field_name, literal
        )));
    }

    Ok(())
}

fn validate_pattern_rules(
    field_name: &str,
    raw_value: &str,
    pattern_rules: &common::proto::komp_ac::table_validation::PatternRules,
) -> Result<(), Status> {
    let raw_chars: Vec<char> = raw_value.chars().collect();

    for rule in &pattern_rules.rules {
        let Some(position) = &rule.position else {
            return Err(Status::internal(format!(
                "Stored validation pattern for column '{}' is missing a position",
                field_name
            )));
        };
        let Some(constraint) = &rule.constraint else {
            return Err(Status::internal(format!(
                "Stored validation pattern for column '{}' is missing a constraint",
                field_name
            )));
        };

        for (index, ch) in raw_chars.iter().copied().enumerate() {
            if !position_matches(index, position)? {
                continue;
            }

            if !constraint_accepts(ch, constraint)? {
                return Err(Status::invalid_argument(format!(
                    "Validation failed for column '{}': character '{}' at raw position {} does not satisfy the configured constraint",
                    field_name, ch, index
                )));
            }
        }
    }

    Ok(())
}

fn position_matches(
    index: usize,
    position: &common::proto::komp_ac::table_validation::PatternPosition,
) -> Result<bool, Status> {
    Ok(
        match PatternPositionKind::try_from(position.kind)
            .map_err(|_| Status::internal("Stored validation pattern has invalid position kind"))?
        {
            PatternPositionKind::Unspecified => {
                return Err(Status::internal(
                    "Stored validation pattern has unspecified position kind".to_string(),
                ));
            }
            PatternPositionKind::PatternPositionSingle => index == position.single as usize,
            PatternPositionKind::PatternPositionRange => {
                index >= position.start as usize && index <= position.end as usize
            }
            PatternPositionKind::PatternPositionFrom => index >= position.start as usize,
            PatternPositionKind::PatternPositionMultiple => {
                position.positions.iter().any(|pos| *pos as usize == index)
            }
        },
    )
}

fn constraint_accepts(
    ch: char,
    constraint: &common::proto::komp_ac::table_validation::CharacterConstraint,
) -> Result<bool, Status> {
    Ok(
        match CharacterConstraintKind::try_from(constraint.kind).map_err(|_| {
            Status::internal("Stored validation pattern has invalid character constraint")
        })? {
            CharacterConstraintKind::Unspecified => {
                return Err(Status::internal(
                    "Stored validation pattern has unspecified character constraint".to_string(),
                ));
            }
            CharacterConstraintKind::CharacterConstraintAlphabetic => ch.is_alphabetic(),
            CharacterConstraintKind::CharacterConstraintNumeric => ch.is_ascii_digit(),
            CharacterConstraintKind::CharacterConstraintAlphanumeric => {
                ch.is_alphabetic() || ch.is_ascii_digit()
            }
            CharacterConstraintKind::CharacterConstraintExact => {
                let expected = single_character(constraint.exact.as_deref().unwrap_or_default())
                    .ok_or_else(|| {
                        Status::internal(
                            "Stored validation pattern exact constraint is invalid".to_string(),
                        )
                    })?;
                ch == expected
            }
            CharacterConstraintKind::CharacterConstraintOneOf => {
                let allowed = constraint
                    .one_of
                    .iter()
                    .map(|value| {
                        single_character(value).ok_or_else(|| {
                            Status::internal(
                                "Stored validation pattern oneOf constraint is invalid".to_string(),
                            )
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                allowed.contains(&ch)
            }
            CharacterConstraintKind::CharacterConstraintRegex => {
                let regex =
                    Regex::new(constraint.regex.as_deref().unwrap_or_default()).map_err(|e| {
                        Status::internal(format!(
                            "Stored validation pattern regex constraint is invalid: {}",
                            e
                        ))
                    })?;
                regex.is_match(&ch.to_string())
            }
        },
    )
}

fn single_character(value: &str) -> Option<char> {
    let mut chars = value.chars();
    let first = chars.next()?;
    if chars.next().is_some() {
        return None;
    }
    Some(first)
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::proto::komp_ac::table_validation::DisplayMask;

    #[test]
    fn masked_raw_values_may_be_partial() {
        let mask = DisplayMask {
            pattern: "n-n-n".to_string(),
            input_char: "n".to_string(),
            template_char: None,
        };
        let compiled_mask = compile_mask(&mask).expect("compiled mask");

        assert!(validate_masked_raw_value("code", "12", &compiled_mask).is_ok());
        assert!(validate_masked_raw_value("code", "123", &compiled_mask).is_ok());
        assert!(validate_masked_raw_value("code", "1234", &compiled_mask).is_err());
        assert!(validate_masked_raw_value("code", "1-2", &compiled_mask).is_err());
    }
}
