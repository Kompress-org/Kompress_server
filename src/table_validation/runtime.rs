//! Runtime enforcement of stored table-validation rules.
//!
//! This module applies the canonical field-validation config from
//! `table_validation_rules` to incoming table-data writes. Validation is
//! performed on the raw user input. Formatted mask values are strictly parsed
//! back to raw input before validation.

use crate::table_validation::calculated::Reason;
use crate::table_validation::config::has_meaningful_validation;
use crate::table_validation::repo;
use common::proto::kompress::table_validation::{
    CharacterConstraintKind, CountMode, FieldValidation, MaskStorageMode, PatternPositionKind,
};
use crate::catalog::shared::cell::Cell;
use crate::column_types::storage::Storage;
use regex::Regex;
use std::collections::{HashMap, HashSet};
use tonic::Status;
use validation_core::{
    CountMode as CoreCountMode, DisplayMask as CoreDisplayMask,
    MaskStorageMode as CoreMaskStorageMode, count_text as count_core_text,
};

#[derive(Debug)]
struct CompiledMask {
    raw_slot_count: usize,
    literal_chars: HashSet<char>,
    display_mask: CoreDisplayMask,
    storage_mode: CoreMaskStorageMode,
}

pub async fn load_runtime_validations(
    db_pool: impl sqlx::PgExecutor<'_>,
    table_def_id: i64,
) -> Result<HashMap<String, FieldValidation>, Status> {
    let rules = repo::get_validations(db_pool, table_def_id)
        .await
        .map_err(|e| crate::error::from_error(e.context("Failed to fetch validation rules").as_ref()))?;

    let mut validations = HashMap::with_capacity(rules.len());
    for rule in rules {
        let physical_name = rule.data_key.clone();
        let validation = rule.validation().map_err(|e| {
            crate::error::internal(format!(
                "Stored validation config for column '{}' is invalid: {}",
                physical_name, e
            ))
        })?;

        if has_meaningful_validation(&validation) {
            validations.insert(physical_name, validation);
        }
    }

    Ok(validations)
}

struct Violation {
    reason: Option<Reason>,
    status: Status,
}

impl Violation {
    fn rule(reason: Reason, status: Status) -> Self {
        Self { reason: Some(reason), status }
    }
}

impl From<Status> for Violation {
    fn from(status: Status) -> Self {
        Self { reason: None, status }
    }
}

pub(crate) struct FieldFailure<'a> {
    pub column: &'a str,
    pub reason: Option<Reason>,
    pub status: Status,
}

pub(crate) fn validate_post_input<'a>(
    validations: &'a HashMap<String, FieldValidation>,
    column_types: &HashMap<String, Storage>,
    request_data: &HashMap<String, Cell>,
) -> Result<(), FieldFailure<'a>> {
    for (field_name, validation) in validations {
        let failure = |Violation { reason, status }| FieldFailure { column: field_name, reason, status };
        let storage = *column_types.get(field_name).ok_or_else(|| {
            failure(crate::error::internal(format!(
                "Validation config references unknown column '{}'",
                field_name
            )).into())
        })?;

        if validation.required && !request_data.contains_key(field_name) {
            return Err(failure(Violation::rule(Reason::Required, validation_problem(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-63eac22b0b25",
                &[("v0", format!("{}", validation.data_key))],
            ), "server-import-value-required", &validation.data_key, None, String::new()))));
        }

        if let Some(value) = request_data.get(field_name) {
            validate_field_value(&validation.data_key, storage, value, validation).map_err(failure)?;
        }
    }

    Ok(())
}

fn validate_field_value(
    field_name: &str,
    storage: Storage,
    value: &Cell,
    validation: &FieldValidation,
) -> Result<(), Violation> {
    if matches!(value, Cell::Empty) {
        return validate_empty_value(field_name, validation);
    }

    if storage != Storage::Text {
        return Ok(());
    }

    let Cell::Text(stored_value) = value else {
        return Ok(());
    };

    if stored_value.is_empty() {
        return validate_empty_value(field_name, validation);
    }

    let raw_value = if let Some(mask) = &validation.mask {
        let compiled_mask = compile_mask(mask)?;
        validate_masked_value(field_name, stored_value, &compiled_mask).map_err(|status| {
            if let Some(mut problem) = common::grpc_error::import_row_problem(&status) {
                problem.database = crate::i18n::text_args("server-import-rule-mask", &[("column", field_name.to_owned()), ("mask", mask.pattern.clone())]);
                return common::grpc_error::with_import_row_problem(status, &problem);
            }
            status
        }).map_err(|status| Violation::rule(Reason::Mask, status))?
    } else {
        stored_value.clone()
    };

    if let Some(limits) = &validation.limits {
        let mode = CountMode::try_from(limits.count_mode)
            .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-1d5ecc6f3f16"))?;
        let count = count_text(&raw_value, mode);

        if limits.min > 0 && count < limits.min as usize {
            return Err(Violation::rule(Reason::TooShort(limits.min, mode), validation_problem(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-f68f607ac40f",
                &[
                    ("v0", format!("{}", field_name)),
                    ("v1", format!("{}", limits.min)),
                ],
            ), "server-import-value-short", field_name, Some(stored_value.to_owned()), length_rule("server-import-rule-min", field_name, limits.min, limits.count_mode))));
        }

        if limits.max > 0 && count > limits.max as usize {
            return Err(Violation::rule(Reason::TooLong(limits.max, mode), validation_problem(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-327eda8768b4",
                &[
                    ("v0", format!("{}", field_name)),
                    ("v1", format!("{}", limits.max)),
                ],
            ), "server-import-value-long", field_name, Some(stored_value.to_owned()), length_rule("server-import-rule-max", field_name, limits.max, limits.count_mode))));
        }
    }

    if let Some(pattern_rules) = &validation.pattern {
        validate_pattern_rules(field_name, &raw_value, pattern_rules).map_err(|status| {
            if let Some(mut problem) = common::grpc_error::import_row_problem(&status) {
                problem.received = Some(stored_value.clone());
                return common::grpc_error::with_import_row_problem(status, &problem);
            }
            status
        }).map_err(|status| Violation::rule(Reason::Pattern, status))?;
    }

    if let Some(allowed_values) = &validation.allowed_values {
        let matches = if allowed_values.case_insensitive {
            allowed_values
                .values
                .iter()
                .any(|allowed| allowed.eq_ignore_ascii_case(&raw_value))
        } else {
            allowed_values
                .values
                .iter()
                .any(|allowed| allowed == &raw_value)
        };

        if !matches {
            return Err(Violation::rule(Reason::Allowed, validation_problem(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-bd763efeaab0",
                &[("v0", field_name.to_owned()), ("value", stored_value.chars().take(120).collect())],
            ), "server-import-value-option", field_name, Some(stored_value.to_owned()), crate::i18n::text_args("server-import-rule-options", &[("column", field_name.to_owned()), ("values", allowed_values.values.join(", "))]))));
        }
    }

    Ok(())
}

fn validate_empty_value(field_name: &str, validation: &FieldValidation) -> Result<(), Violation> {
    if validation.required {
        return Err(Violation::rule(Reason::Required, validation_problem(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-63eac22b0b25",
            &[("v0", format!("{}", field_name))],
        ), "server-import-value-required", field_name, Some(String::new()), String::new())));
    }

    if let Some(allowed_values) = &validation.allowed_values {
        if !allowed_values.allow_empty {
            return Err(Violation::rule(Reason::Empty, validation_problem(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-ed5b348e1899",
                &[("v0", format!("{}", field_name))],
            ), "server-import-value-empty", field_name, Some(String::new()), String::new())));
        }
    }

    Ok(())
}

fn length_rule(key: &str, column: &str, limit: u32, mode: i32) -> String {
    let unit = match CountMode::try_from(mode) {
        Ok(CountMode::Bytes) => "server-import-unit-bytes",
        Ok(CountMode::DisplayWidth) => "server-import-unit-width",
        _ => "server-import-unit-characters",
    };
    crate::i18n::text_args(key, &[("column", column.to_owned()), ("limit", limit.to_string()), ("unit", crate::i18n::text_args(unit, &[]))])
}

pub(crate) fn validation_problem(status: Status, title: &str, column: &str, received: Option<String>, database: String) -> Status {
    common::grpc_error::with_import_row_problem(status, &common::proto::kompress::tables_data::ImportRowProblem {
        title: crate::i18n::text_args(title, &[]),
        column: column.to_owned(),
        received,
        database,
        help: String::new(),
        ..Default::default()
    })
}

fn count_text(text: &str, count_mode: CountMode) -> usize {
    let core_mode = match count_mode {
        CountMode::Unspecified | CountMode::Chars => CoreCountMode::Characters,
        CountMode::Bytes => CoreCountMode::Bytes,
        CountMode::DisplayWidth => CoreCountMode::DisplayWidth,
    };

    count_core_text(text, core_mode)
}

fn compile_mask(
    mask: &common::proto::kompress::table_validation::DisplayMask,
) -> Result<CompiledMask, Status> {
    let input_char = single_character(&mask.input_char).ok_or_else(|| {
        crate::error::internal("Stored validation mask has invalid input_char".to_string())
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

    let storage_mode = mask
        .storage_mode
        .map(MaskStorageMode::try_from)
        .transpose()
        .map_err(|_| crate::error::internal("Stored validation mask has invalid storage_mode"))?
        .unwrap_or(MaskStorageMode::Raw);
    let storage_mode = match storage_mode {
        MaskStorageMode::Raw => CoreMaskStorageMode::Raw,
        MaskStorageMode::Formatted => CoreMaskStorageMode::Formatted,
    };
    let display_mask =
        CoreDisplayMask::new(mask.pattern.clone(), input_char).with_storage_mode(storage_mode);

    Ok(CompiledMask {
        raw_slot_count,
        literal_chars,
        display_mask,
        storage_mode,
    })
}

fn validate_masked_value(
    field_name: &str,
    stored_value: &str,
    compiled_mask: &CompiledMask,
) -> Result<String, Status> {
    let raw_value = match compiled_mask.storage_mode {
        CoreMaskStorageMode::Raw => stored_value.to_string(),
        CoreMaskStorageMode::Formatted => compiled_mask
            .display_mask
            .parse_stored(stored_value)
            .map_err(|error| {
                validation_problem(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-77f0c6c06fdf",
                    &[
                        ("v0", format!("{}", field_name)),
                        ("detail1", format!("{}", error)),
                    ],
                ), "server-import-value-mask", field_name, Some(stored_value.to_owned()), String::new())
            })?,
    };

    if raw_value.chars().count() > compiled_mask.raw_slot_count {
        return Err(validation_problem(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-d3a9ecaee1d6",
            &[
                ("v0", format!("{}", field_name)),
                ("v1", format!("{}", compiled_mask.raw_slot_count)),
            ],
        ), "server-import-value-mask", field_name, Some(stored_value.to_owned()), String::new()));
    }

    if compiled_mask.storage_mode == CoreMaskStorageMode::Raw
        && let Some(literal) = raw_value
            .chars()
            .find(|ch| compiled_mask.literal_chars.contains(ch))
    {
        return Err(validation_problem(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-6cc9552122f8",
            &[
                ("v0", format!("{}", field_name)),
                ("v1", format!("{}", literal)),
            ],
        ), "server-import-value-mask", field_name, Some(stored_value.to_owned()), String::new()));
    }

    Ok(raw_value)
}

fn validate_pattern_rules(
    field_name: &str,
    raw_value: &str,
    pattern_rules: &common::proto::kompress::table_validation::PatternRules,
) -> Result<(), Status> {
    for rule in &pattern_rules.rules {
        let Some(position) = &rule.position else {
            return Err(crate::error::internal(format!(
                "Stored validation pattern for column '{}' is missing a position",
                field_name
            )));
        };
        let Some(constraint) = &rule.constraint else {
            return Err(crate::error::internal(format!(
                "Stored validation pattern for column '{}' is missing a constraint",
                field_name
            )));
        };

        let mut compiled_regex = None;
        for (index, ch) in raw_value.chars().enumerate() {
            if !position_matches(index, position)? {
                continue;
            }

            if !constraint_accepts(ch, constraint, &mut compiled_regex)? {
                return Err(validation_problem(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-23fffe63afce",
                    &[
                        ("v0", format!("{}", field_name)),
                        ("v1", format!("{}", ch)),
                        ("v2", format!("{}", index)),
                    ],
                ), "server-import-value-pattern", field_name, Some(raw_value.to_owned()), String::new()));
            }
        }
    }

    Ok(())
}

fn position_matches(
    index: usize,
    position: &common::proto::kompress::table_validation::PatternPosition,
) -> Result<bool, Status> {
    Ok(
        match PatternPositionKind::try_from(position.kind).map_err(|_| {
            crate::error::internal("Stored validation pattern has invalid position kind")
        })? {
            PatternPositionKind::Unspecified => {
                return Err(crate::error::internal(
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
    constraint: &common::proto::kompress::table_validation::CharacterConstraint,
    compiled_regex: &mut Option<Regex>,
) -> Result<bool, Status> {
    Ok(
        match CharacterConstraintKind::try_from(constraint.kind).map_err(|_| {
            crate::error::internal("Stored validation pattern has invalid character constraint")
        })? {
            CharacterConstraintKind::Unspecified => {
                return Err(crate::error::internal(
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
                        crate::error::internal(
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
                            crate::error::internal(
                                "Stored validation pattern oneOf constraint is invalid".to_string(),
                            )
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                allowed.contains(&ch)
            }
            CharacterConstraintKind::CharacterConstraintRegex => {
                let regex = match compiled_regex {
                    Some(regex) => regex,
                    None => compiled_regex.insert(
                        Regex::new(constraint.regex.as_deref().unwrap_or_default()).map_err(
                            |e| {
                                crate::error::internal(format!(
                                    "Stored validation pattern regex constraint is invalid: {}",
                                    e
                                ))
                            },
                        )?,
                    ),
                };
                let mut encoded = [0; 4];
                regex.is_match(ch.encode_utf8(&mut encoded))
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
    use common::proto::kompress::table_validation::DisplayMask;

    fn regex_rule(
        start: u32,
        end: u32,
        regex: &str,
    ) -> common::proto::kompress::table_validation::PatternRule {
        use common::proto::kompress::table_validation::{
            CharacterConstraint, PatternPosition, PatternRule,
        };

        PatternRule {
            position: Some(PatternPosition {
                kind: PatternPositionKind::PatternPositionRange as i32,
                start,
                end,
                ..Default::default()
            }),
            constraint: Some(CharacterConstraint {
                kind: CharacterConstraintKind::CharacterConstraintRegex as i32,
                regex: Some(regex.to_string()),
                ..Default::default()
            }),
        }
    }

    #[test]
    fn length_rules_describe_the_stored_count_mode() {
        for (mode, unit) in [(CountMode::Chars, "characters"), (CountMode::Bytes, "bytes"), (CountMode::DisplayWidth, "display units")] {
            let rule = length_rule("server-import-rule-max", "Name", 40, mode as i32);
            assert_eq!(rule, format!("Name allows at most 40 {unit}"));
        }
    }

    #[test]
    fn validation_problem_preserves_empty_and_missing_values() {
        for received in [None, Some(String::new()), Some(" text ".to_owned())] {
            let status = validation_problem(Status::invalid_argument("full sentence"), "server-import-value-required", "Name", received.clone(), String::new());
            let problem = common::grpc_error::import_row_problem(&status).unwrap();
            assert_eq!(problem.column, "Name");
            assert_eq!(problem.received, received);
            assert_eq!(status.message(), "full sentence");
        }
    }

    #[test]
    fn regex_rules_keep_separate_patterns_and_unicode_positions() {
        let rules = common::proto::kompress::table_validation::PatternRules {
            rules: vec![regex_rule(0, 1, "^\\p{L}$"), regex_rule(2, 3, "^[0-9]$")],
            ..Default::default()
        };

        assert!(validate_pattern_rules("code", "éŽ12", &rules).is_ok());
        let error = validate_pattern_rules("code", "éŽ1x", &rules).unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(error.message().contains("raw position 3"));
    }

    #[test]
    fn regex_constraints_are_only_compiled_for_selected_characters() {
        let rules = common::proto::kompress::table_validation::PatternRules {
            rules: vec![regex_rule(2, 3, "[")],
            ..Default::default()
        };

        assert!(validate_pattern_rules("code", "", &rules).is_ok());
        assert!(validate_pattern_rules("code", "éŽ", &rules).is_ok());
        assert_eq!(
            validate_pattern_rules("code", "éŽ1", &rules)
                .unwrap_err()
                .code(),
            tonic::Code::Internal,
        );
    }

    #[test]
    fn regex_constraints_match_four_byte_characters() {
        let rules = common::proto::kompress::table_validation::PatternRules {
            rules: vec![regex_rule(0, 1, "^😀$")],
            ..Default::default()
        };

        assert!(validate_pattern_rules("code", "😀😀", &rules).is_ok());
        assert!(validate_pattern_rules("code", "😀x", &rules).is_err());
    }

    #[test]
    fn a_guide_without_rules_leaves_only_the_allowed_values_to_check() {
        use common::proto::kompress::table_validation::{AllowedValues, PatternRules};
        let mut validation = crate::table_validation::config::empty_field_validation("unit".to_string());
        validation.allowed_values = Some(AllowedValues {
            values: vec!["H87".to_string()], allow_empty: true, case_insensitive: false,
        });
        validation.pattern = Some(PatternRules { rules: Vec::new(), description: Some("H87 je kus.".to_string()) });
        let accepts = |value: &str| {
            validate_field_value("unit", Storage::Text, &Cell::Text(value.to_string()), &validation).is_ok()
        };
        assert!(accepts("H87"));
        assert!(!accepts("ks"));
    }

    #[test]
    fn masked_raw_values_may_be_partial() {
        let mask = DisplayMask {
            pattern: "n-n-n".to_string(),
            input_char: "n".to_string(),
            template_char: None,
            storage_mode: None,
        };
        let compiled_mask = compile_mask(&mask).expect("compiled mask");

        assert!(validate_masked_value("code", "12", &compiled_mask).is_ok());
        assert!(validate_masked_value("code", "123", &compiled_mask).is_ok());
        assert!(validate_masked_value("code", "1234", &compiled_mask).is_err());
        assert!(validate_masked_value("code", "1-2", &compiled_mask).is_err());
    }

    #[test]
    fn formatted_mask_values_are_strictly_parsed_before_validation() {
        let mask = DisplayMask {
            pattern: "nnn/nn/nn".to_string(),
            input_char: "n".to_string(),
            template_char: Some("_".to_string()),
            storage_mode: Some(MaskStorageMode::Formatted as i32),
        };
        let compiled_mask = compile_mask(&mask).expect("compiled mask");

        assert_eq!(
            validate_masked_value("code", "ab", &compiled_mask).unwrap(),
            "ab"
        );
        assert_eq!(
            validate_masked_value("code", "abc/", &compiled_mask).unwrap(),
            "abc"
        );
        assert_eq!(
            validate_masked_value("code", "abc/de/fg", &compiled_mask).unwrap(),
            "abcdefg"
        );
        assert!(validate_masked_value("code", "abc", &compiled_mask).is_err());
        assert!(validate_masked_value("code", "abc-de-fg", &compiled_mask).is_err());
    }
}
