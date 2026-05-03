//! Canonical server-side validation-config helpers.
//!
//! This module defines the rules for:
//! - creating an empty field-validation document
//! - deserializing stored JSONB into the typed `FieldValidation` model
//! - normalizing incoming configs before persistence
//! - validating that the config is structurally sound
//!
//! Why this exists:
//! - `table_validation_rules.config` is stored as JSONB, but it is not meant to
//!   be arbitrary JSON. It must round-trip through the shared protobuf-backed
//!   `FieldValidation` schema.
//! - Clients such as canvas need one server-owned definition of what a field's
//!   validation and presentation metadata are.
//! - The server must reject malformed configs early, rather than storing
//!   ambiguous shapes and forcing clients to guess.

use common::proto::komp_ac::table_definition::ColumnDefinition;
use common::proto::komp_ac::table_validation::{
    CharacterConstraintKind, CountMode, FieldValidation, PatternPositionKind,
};
use regex::Regex;
use sqlx::PgPool;
use std::collections::HashSet;
use tonic::Status;

pub fn empty_field_validation(data_key: String) -> FieldValidation {
    FieldValidation {
        data_key,
        limits: None,
        pattern: None,
        allowed_values: None,
        external_validation_enabled: false,
        formatter: None,
        server_script: None,
        mask: None,
        required: false,
    }
}

/// Deserialize the stored JSONB config into the canonical typed model.
///
/// No legacy fallback is performed here. Stored config must match the current
/// `FieldValidation` schema exactly.
pub fn deserialize_field_validation(
    data_key: String,
    config: serde_json::Value,
) -> Result<FieldValidation, serde_json::Error> {
    let mut validation = serde_json::from_value::<FieldValidation>(config)?;
    validation.data_key = data_key;
    Ok(validation)
}

/// Decide whether a field-validation document contains any meaningful config
/// that should be returned to clients.
pub fn has_meaningful_validation(validation: &FieldValidation) -> bool {
    validation.required
        || validation.external_validation_enabled
        || validation
            .limits
            .as_ref()
            .is_some_and(|limits| limits.min > 0 || limits.max > 0 || limits.warn_at.is_some())
        || validation
            .pattern
            .as_ref()
            .is_some_and(|pattern| !pattern.rules.is_empty())
        || validation
            .mask
            .as_ref()
            .is_some_and(|mask| !mask.pattern.is_empty())
        || validation
            .allowed_values
            .as_ref()
            .is_some_and(|allowed| !allowed.values.is_empty())
        || validation
            .formatter
            .as_ref()
            .is_some_and(|formatter| !formatter.r#type.trim().is_empty())
        || validation
            .server_script
            .as_ref()
            .is_some_and(|script| !script.script.trim().is_empty())
}

/// Validate a field-validation document against the table definition and
/// normalize it into canonical storage form.
pub async fn validate_and_normalize_field_validation(
    db_pool: &PgPool,
    table_def_id: i64,
    data_key: &str,
    validation: FieldValidation,
) -> Result<FieldValidation, Status> {
    validate_data_key_exists(db_pool, table_def_id, data_key).await?;

    let mut validation = validation;
    validation.data_key = data_key.to_string();

    normalize_field_validation(&mut validation);
    validate_field_validation(&validation)?;

    Ok(validation)
}

/// Validate that all field keys in a batch exist as user-defined columns on the table.
pub async fn validate_field_keys_exist(
    db_pool: &PgPool,
    table_def_id: i64,
    data_keys: impl IntoIterator<Item = String>,
) -> Result<(), Status> {
    let valid_columns = load_table_column_names(db_pool, table_def_id).await?;

    for data_key in data_keys {
        if !valid_columns.contains(&data_key) {
            return Err(Status::invalid_argument(format!(
                "Validation can only target user-defined columns. Column '{}' was not found in the table definition",
                data_key
            )));
        }
    }

    Ok(())
}

/// Serialize a validated canonical field-validation document for JSONB storage.
pub fn serialize_field_validation(
    validation: &FieldValidation,
) -> Result<serde_json::Value, Status> {
    serde_json::to_value(validation)
        .map_err(|e| Status::internal(format!("Failed to serialize validation config: {}", e)))
}

/// Normalize optional sections so the stored JSON shape stays canonical.
///
/// Examples:
/// - empty descriptions become `None`
/// - zero-value limits become `None`
/// - empty allowed-values lists become `None`
/// - blank formatter types remove the formatter block
fn normalize_field_validation(validation: &mut FieldValidation) {
    if let Some(limits) = validation.limits.as_mut() {
        if limits.count_mode == CountMode::Unspecified as i32 {
            limits.count_mode = CountMode::Chars as i32;
        }

        if limits.min == 0 && limits.max == 0 && limits.warn_at.is_none() {
            validation.limits = None;
        }
    }

    if let Some(pattern) = validation.pattern.as_mut() {
        if pattern
            .description
            .as_ref()
            .is_some_and(|description| description.trim().is_empty())
        {
            pattern.description = None;
        }

        if pattern.rules.is_empty() {
            validation.pattern = None;
        }
    }

    if let Some(mask) = validation.mask.as_mut() {
        mask.pattern = mask.pattern.trim().to_string();
        mask.input_char = mask.input_char.trim().to_string();

        if let Some(template_char) = mask.template_char.as_mut() {
            *template_char = template_char.trim().to_string();
            if template_char.is_empty() {
                mask.template_char = None;
            }
        }

        if mask.pattern.is_empty() {
            validation.mask = None;
        }
    }

    if let Some(allowed) = validation.allowed_values.as_mut() {
        allowed.values = allowed
            .values
            .iter()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .collect();

        if allowed.values.is_empty() {
            validation.allowed_values = None;
        }
    }

    if let Some(formatter) = validation.formatter.as_mut() {
        formatter.r#type = formatter.r#type.trim().to_string();
        formatter.options.retain(|option| !option.key.trim().is_empty());

        if let Some(description) = formatter.description.as_mut() {
            *description = description.trim().to_string();
            if description.is_empty() {
                formatter.description = None;
            }
        }

        if formatter.r#type.is_empty() {
            validation.formatter = None;
        }
    }

    if let Some(server_script) = validation.server_script.as_mut() {
        server_script.script = server_script.script.trim().to_string();

        if let Some(description) = server_script.description.as_mut() {
            *description = description.trim().to_string();
            if description.is_empty() {
                server_script.description = None;
            }
        }

        if let Some(error_message) = server_script.error_message.as_mut() {
            *error_message = error_message.trim().to_string();
            if error_message.is_empty() {
                server_script.error_message = None;
            }
        }

        if server_script.script.is_empty() {
            validation.server_script = None;
        }
    }
}

/// Structural validation of the canonical field-validation document.
fn validate_field_validation(validation: &FieldValidation) -> Result<(), Status> {
    if validation.data_key.trim().is_empty() {
        return Err(Status::invalid_argument(
            "FieldValidation.dataKey cannot be empty",
        ));
    }

    if let Some(limits) = &validation.limits {
        validate_character_limits(limits)?;
    }

    if let Some(pattern) = &validation.pattern {
        validate_pattern_rules(pattern)?;
    }

    if let Some(mask) = &validation.mask {
        validate_mask(mask)?;
    }

    if let Some(allowed_values) = &validation.allowed_values {
        validate_allowed_values(allowed_values)?;
    }

    if let Some(formatter) = &validation.formatter {
        validate_formatter(formatter)?;
    }

    if let Some(server_script) = &validation.server_script {
        validate_server_script(server_script)?;
    }

    Ok(())
}

fn validate_character_limits(
    limits: &common::proto::komp_ac::table_validation::CharacterLimits,
) -> Result<(), Status> {
    if limits.max > 0 && limits.min > limits.max {
        return Err(Status::invalid_argument(
            "Character limits min cannot be greater than max",
        ));
    }

    if let Some(warn_at) = limits.warn_at {
        if limits.max > 0 && warn_at > limits.max {
            return Err(Status::invalid_argument(
                "Character limits warnAt cannot be greater than max",
            ));
        }
    }

    let count_mode =
        CountMode::try_from(limits.count_mode).map_err(|_| Status::invalid_argument(
            "Character limits countMode is invalid",
        ))?;
    if count_mode == CountMode::Unspecified {
        return Ok(());
    }

    Ok(())
}

fn validate_pattern_rules(
    pattern: &common::proto::komp_ac::table_validation::PatternRules,
) -> Result<(), Status> {
    if pattern.rules.is_empty() {
        return Err(Status::invalid_argument(
            "Pattern rules must contain at least one rule",
        ));
    }

    for rule in &pattern.rules {
        validate_pattern_position(rule.position.as_ref().ok_or_else(|| {
            Status::invalid_argument("Pattern rule is missing position definition")
        })?)?;
        validate_character_constraint(rule.constraint.as_ref().ok_or_else(|| {
            Status::invalid_argument("Pattern rule is missing character constraint")
        })?)?;
    }

    Ok(())
}

fn validate_pattern_position(
    position: &common::proto::komp_ac::table_validation::PatternPosition,
) -> Result<(), Status> {
    match PatternPositionKind::try_from(position.kind).map_err(|_| {
        Status::invalid_argument("Pattern position kind is invalid")
    })? {
        PatternPositionKind::Unspecified => Err(Status::invalid_argument(
            "Pattern position kind must be specified",
        )),
        PatternPositionKind::PatternPositionSingle => Ok(()),
        PatternPositionKind::PatternPositionRange => {
            if position.start > position.end {
                return Err(Status::invalid_argument(
                    "Pattern range start cannot be greater than end",
                ));
            }
            Ok(())
        }
        PatternPositionKind::PatternPositionFrom => Ok(()),
        PatternPositionKind::PatternPositionMultiple => {
            if position.positions.is_empty() {
                return Err(Status::invalid_argument(
                    "Pattern multiple positions cannot be empty",
                ));
            }
            Ok(())
        }
    }
}

fn validate_character_constraint(
    constraint: &common::proto::komp_ac::table_validation::CharacterConstraint,
) -> Result<(), Status> {
    match CharacterConstraintKind::try_from(constraint.kind).map_err(|_| {
        Status::invalid_argument("Character constraint kind is invalid")
    })? {
        CharacterConstraintKind::Unspecified => Err(Status::invalid_argument(
            "Character constraint kind must be specified",
        )),
        CharacterConstraintKind::CharacterConstraintAlphabetic
        | CharacterConstraintKind::CharacterConstraintNumeric
        | CharacterConstraintKind::CharacterConstraintAlphanumeric => Ok(()),
        CharacterConstraintKind::CharacterConstraintExact => validate_single_character(
            constraint.exact.as_deref(),
            "Character constraint exact must contain exactly one character",
        ),
        CharacterConstraintKind::CharacterConstraintOneOf => {
            if constraint.one_of.is_empty() {
                return Err(Status::invalid_argument(
                    "Character constraint oneOf must contain at least one value",
                ));
            }

            for value in &constraint.one_of {
                validate_single_character(
                    Some(value),
                    "Character constraint oneOf values must each contain exactly one character",
                )?;
            }

            Ok(())
        }
        CharacterConstraintKind::CharacterConstraintRegex => {
            let pattern = constraint.regex.as_deref().ok_or_else(|| {
                Status::invalid_argument(
                    "Character constraint regex must provide a regex pattern",
                )
            })?;

            if pattern.trim().is_empty() {
                return Err(Status::invalid_argument(
                    "Character constraint regex cannot be empty",
                ));
            }

            Regex::new(pattern).map_err(|e| {
                Status::invalid_argument(format!(
                    "Character constraint regex is invalid: {}",
                    e
                ))
            })?;

            Ok(())
        }
    }
}

fn validate_mask(
    mask: &common::proto::komp_ac::table_validation::DisplayMask,
) -> Result<(), Status> {
    let input_char = single_character(&mask.input_char).ok_or_else(|| {
        Status::invalid_argument("Display mask input_char must contain exactly one character")
    })?;

    if !mask.pattern.contains(input_char) {
        return Err(Status::invalid_argument(
            "Display mask pattern must contain the input_char placeholder",
        ));
    }

    if let Some(template_char) = mask.template_char.as_deref() {
        validate_single_character(
            Some(template_char),
            "Display mask template_char must contain exactly one character",
        )?;
    }

    Ok(())
}

fn validate_allowed_values(
    allowed_values: &common::proto::komp_ac::table_validation::AllowedValues,
) -> Result<(), Status> {
    if allowed_values.values.is_empty() {
        return Err(Status::invalid_argument(
            "AllowedValues must contain at least one value",
        ));
    }

    Ok(())
}

fn validate_formatter(
    formatter: &common::proto::komp_ac::table_validation::CustomFormatter,
) -> Result<(), Status> {
    if formatter.r#type.trim().is_empty() {
        return Err(Status::invalid_argument(
            "CustomFormatter.type cannot be empty",
        ));
    }

    for option in &formatter.options {
        if option.key.trim().is_empty() {
            return Err(Status::invalid_argument(
                "CustomFormatter option key cannot be empty",
            ));
        }
    }

    Ok(())
}

fn validate_server_script(
    server_script: &common::proto::komp_ac::table_validation::ServerValidationScript,
) -> Result<(), Status> {
    if server_script.script.trim().is_empty() {
        return Err(Status::invalid_argument(
            "Server validation script cannot be empty",
        ));
    }

    if !server_script.script.trim_start().starts_with('(') {
        return Err(Status::invalid_argument(
            "Server validation script must start with '('",
        ));
    }

    Ok(())
}

fn validate_single_character(value: Option<&str>, error_message: &str) -> Result<(), Status> {
    if single_character(value.unwrap_or_default()).is_some() {
        Ok(())
    } else {
        Err(Status::invalid_argument(error_message))
    }
}

fn single_character(value: &str) -> Option<char> {
    let mut chars = value.chars();
    let first = chars.next()?;
    if chars.next().is_some() {
        return None;
    }
    Some(first)
}

async fn validate_data_key_exists(
    db_pool: &PgPool,
    table_def_id: i64,
    data_key: &str,
) -> Result<(), Status> {
    let valid_columns = load_table_column_names(db_pool, table_def_id).await?;

    if valid_columns.contains(data_key) {
        return Ok(());
    }

    Err(Status::invalid_argument(format!(
        "Validation can only target user-defined columns. Column '{}' was not found in the table definition",
        data_key
    )))
}

async fn load_table_column_names(db_pool: &PgPool, table_def_id: i64) -> Result<HashSet<String>, Status> {
    let table_def = sqlx::query!(
        "SELECT columns FROM table_definitions WHERE id = $1",
        table_def_id
    )
    .fetch_optional(db_pool)
    .await
    .map_err(|e| Status::internal(format!("Failed to load table definition: {}", e)))?
    .ok_or_else(|| Status::not_found("Table definition not found"))?;

    let columns: Vec<ColumnDefinition> = serde_json::from_value(table_def.columns)
        .map_err(|e| Status::internal(format!("Failed to parse table columns: {}", e)))?;

    Ok(columns.into_iter().map(|column| column.name).collect())
}
