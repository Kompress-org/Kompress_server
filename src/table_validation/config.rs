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

use common::field_type::FieldType;
use crate::table_definition::models::ColumnDeclaration;
use common::proto::kompress::table_validation as pb;
use common::proto::kompress::table_validation::{
    CharacterConstraintKind, CountMode, FieldValidation, MaskStorageMode, PatternPositionKind,
};
use regex::Regex;
use std::collections::HashSet;
use tonic::Status;
use validation_core::{
    AllowedValues as CoreAllowedValues, CharacterFilterSettings,
    CharacterLimits as CoreCharacterLimits, CountMode as CoreCountMode,
    DisplayMask as CoreDisplayMask, MaskStorageMode as CoreMaskStorageMode, PatternSettings,
    PositionFilterSettings, PositionRange, ValidationSettings,
};

pub fn empty_field_validation(data_key: String) -> FieldValidation {
    FieldValidation {
        data_key,
        limits: None,
        pattern: None,
        allowed_values: None,
        external_validation_enabled: false,
        mask: None,
        required: false,
        locked: false,
        required_by: Vec::new(),
    }
}

/// Applies the top-level paths selected by an UpdateFieldValidation field mask.
/// An absent message value clears that property. Scalar values are copied from
/// the patch. Paths not selected remain unchanged.
pub fn apply_field_validation_patch(
    mut current: FieldValidation,
    patch: FieldValidation,
    paths: &[String],
) -> Result<FieldValidation, Status> {
    let mut seen = HashSet::new();
    for path in paths {
        if !seen.insert(path.as_str()) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-6ff3135c60f8",
                &[("v0", format!("{}", path))],
            ));
        }
        match path.as_str() {
            "limits" => current.limits = patch.limits.clone(),
            "pattern" => current.pattern = patch.pattern.clone(),
            "allowed_values" | "allowedValues" => {
                current.allowed_values = patch.allowed_values.clone()
            }
            "external_validation_enabled" | "externalValidationEnabled" => {
                current.external_validation_enabled = patch.external_validation_enabled
            }
            "mask" => current.mask = patch.mask.clone(),
            "required" => current.required = patch.required,
            "locked" => current.locked = patch.locked,
            "data_key" | "dataKey" => {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-774f49d5d32c",
                ));
            }
            _ => {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-ed539c36e5b2",
                    &[("v0", format!("{}", path))],
                ));
            }
        }
    }
    Ok(current)
}

/// Builds the validation contract intrinsic to a logical column type.
pub fn default_field_validation(
    data_key: String,
    field_type: &FieldType,
    required: bool,
) -> FieldValidation {
    let mut validation = empty_field_validation(data_key);
    validation.required = required;
    let intrinsic_options = crate::capabilities::registry().intrinsic_options(field_type);
    if let Some(options) = intrinsic_options {
        validation.allowed_values = Some(pb::AllowedValues {
            values: options.values.iter().copied().map(str::to_string).collect(),
            allow_empty: !required,
            case_insensitive: options.case_insensitive,
        });
    }
    validation
}

/// Apply the current choices even if an old rule contains a different list
/// or the table has no validation row for this column.
pub(crate) fn apply_program_options(field_type: &FieldType, validation: &mut FieldValidation) {
    if let Some(options) = crate::column_types::registry::program_options(field_type) {
        validation.allowed_values = Some(pb::AllowedValues {
            values: options.iter().map(|&(value, _)| value.to_owned()).collect(),
            allow_empty: !validation.required,
            case_insensitive: false,
        });
    }
}

pub(crate) fn omit_program_options(field_type: &FieldType, validation: &mut FieldValidation) {
    if crate::column_types::registry::program_options(field_type).is_some() {
        validation.allowed_values = None;
    }
}

/// Deserialize the stored JSONB config into the canonical typed model.
///
/// Stored config must match the current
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
        || validation.locked
        || validation.external_validation_enabled
        || validation
            .limits
            .as_ref()
            .is_some_and(|limits| limits.min > 0 || limits.max > 0 || limits.warn_at.is_some())
        || validation
            .pattern
            .as_ref()
            .is_some_and(|pattern| !pattern.rules.is_empty() || pattern.description.is_some())
        || validation
            .mask
            .as_ref()
            .is_some_and(|mask| !mask.pattern.is_empty())
        || validation
            .allowed_values
            .as_ref()
            .is_some_and(|allowed| !allowed.values.is_empty())
}

/// Validate a field-validation document against the table definition and
/// normalize it into canonical storage form.
pub async fn validate_and_normalize_field_validation(
    db_pool: impl sqlx::PgExecutor<'_>,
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

pub(crate) async fn validate_and_normalize_stored_field_validation(
    connection: impl sqlx::PgExecutor<'_>,
    table_id: i64,
    physical: &str,
    mut validation: FieldValidation,
) -> Result<FieldValidation, Status> {
    let kind = sqlx::query_scalar!(
        "SELECT field_type FROM table_definition_columns WHERE table_definition_id = $1 AND physical_name = $2",
        table_id,
        physical,
    ).fetch_optional(connection).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-c95d1633f233"))?;
    let field_type = crate::table_definition::models::decode_field_type(&kind, "field_type")
        .map_err(crate::error::internal)?;
    omit_program_options(&field_type, &mut validation);
    validation.data_key = physical.to_owned();
    normalize_field_validation(&mut validation);
    validate_field_validation(&validation)?;
    Ok(validation)
}

/// Validate that all field keys in a batch exist as user-defined columns on the table.
pub async fn validate_field_keys_exist(
    db_pool: impl sqlx::PgExecutor<'_>,
    table_def_id: i64,
    data_keys: impl IntoIterator<Item = String>,
) -> Result<(), Status> {
    let valid_columns = load_table_column_names(db_pool, table_def_id).await?;

    for data_key in data_keys {
        if !valid_columns.contains(&data_key) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-464e7c043501",
                &[("v0", format!("{}", data_key))],
            ));
        }
    }

    Ok(())
}

pub fn validate_and_normalize_reusable_validation(
    validation: FieldValidation,
) -> Result<FieldValidation, Status> {
    let mut validation = validation;
    validation.data_key.clear();

    normalize_field_validation(&mut validation);

    let mut validation_for_check = validation.clone();
    validation_for_check.data_key = "__validation_rule__".to_string();
    validate_field_validation(&validation_for_check)?;

    Ok(validation)
}

pub fn merge_reusable_validations(
    data_key: &str,
    validations: Vec<FieldValidation>,
) -> Result<FieldValidation, Status> {
    let settings = validations
        .iter()
        .map(field_validation_to_settings)
        .collect::<Result<Vec<_>, _>>()?;

    let merged = ValidationSettings::merge_rules(settings.iter()).map_err(|e| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-b61f90b1fbeb",
            &[("detail0", format!("{}", e))],
        )
    })?;

    let validation_data_key = if data_key.trim().is_empty() {
        "__validation_set__"
    } else {
        data_key
    };

    let mut validation = settings_to_field_validation(validation_data_key.to_string(), merged)?;
    normalize_field_validation(&mut validation);
    validate_field_validation(&validation)?;
    if data_key.trim().is_empty() {
        validation.data_key.clear();
    }

    Ok(validation)
}

/// Serialize a validated canonical field-validation document for JSONB storage.
pub fn serialize_field_validation(
    validation: &FieldValidation,
) -> Result<serde_json::Value, Status> {
    serde_json::to_value(validation).map_err(|e| {
        crate::error::internal(format!("Failed to serialize validation config: {}", e))
    })
}

/// The top-level fields of `stored` that differ from `base`, leaving out the
/// column key and the lock, which are kept apart from the document's content.
pub fn field_validation_changes(
    field_type: &FieldType,
    base: &FieldValidation,
    stored: &FieldValidation,
) -> Result<serde_json::Map<String, serde_json::Value>, Status> {
    let managed = crate::column_types::registry::program_options(field_type).is_some();
    let serde_json::Value::Object(base) = serialize_field_validation(base)? else {
        return Err(crate::error::internal("Validation config is not an object"));
    };
    let serde_json::Value::Object(stored) = serialize_field_validation(stored)? else {
        return Err(crate::error::internal("Validation config is not an object"));
    };
    Ok(stored
        .into_iter()
        .filter(|(key, value)| {
            key != "data_key" && key != "locked" && base.get(key) != Some(value)
                && !(managed && key == "allowed_values")
        })
        .collect())
}

/// `base` with `changes` laid over its top-level fields.
pub fn apply_field_validation_changes(
    base: &FieldValidation,
    changes: &serde_json::Map<String, serde_json::Value>,
) -> Result<serde_json::Value, Status> {
    let serde_json::Value::Object(mut config) = serialize_field_validation(base)? else {
        return Err(crate::error::internal("Validation config is not an object"));
    };
    for (key, value) in changes {
        if key == "data_key" || key == "locked" || !config.contains_key(key) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-7d0b2b63e80c",
                &[("v0", "Validation field".to_owned()), ("v1", key.clone())],
            ));
        }
        config.insert(key.clone(), value.clone());
    }
    Ok(serde_json::Value::Object(config))
}

fn field_validation_to_settings(
    validation: &FieldValidation,
) -> Result<ValidationSettings, Status> {
    Ok(ValidationSettings {
        required: validation.required,
        character_limits: validation
            .limits
            .as_ref()
            .map(proto_limits_to_core)
            .transpose()?,
        pattern: validation
            .pattern
            .as_ref()
            .map(proto_pattern_to_core)
            .transpose()?,
        allowed_values: validation.allowed_values.as_ref().map(|allowed| {
            CoreAllowedValues::new(allowed.values.clone())
                .allow_empty(allowed.allow_empty)
                .case_insensitive(allowed.case_insensitive)
        }),
        display_mask: validation
            .mask
            .as_ref()
            .map(proto_mask_to_core)
            .transpose()?,
        external_validation_enabled: validation.external_validation_enabled,
    })
}

fn settings_to_field_validation(
    data_key: String,
    settings: ValidationSettings,
) -> Result<FieldValidation, Status> {
    Ok(FieldValidation {
        data_key,
        limits: settings.character_limits.map(core_limits_to_proto),
        pattern: settings.pattern.map(core_pattern_to_proto).transpose()?,
        allowed_values: settings.allowed_values.map(|allowed| pb::AllowedValues {
            values: allowed.values,
            allow_empty: allowed.allow_empty,
            case_insensitive: allowed.case_insensitive,
        }),
        external_validation_enabled: settings.external_validation_enabled,
        mask: settings.display_mask.map(core_mask_to_proto),
        required: settings.required,
        locked: false,
        required_by: Vec::new(),
    })
}

fn proto_limits_to_core(limits: &pb::CharacterLimits) -> Result<CoreCharacterLimits, Status> {
    let mut core = match (limits.min, limits.max, limits.warn_at) {
        (0, 0, Some(warn_at)) => CoreCharacterLimits::new_warning(warn_at as usize),
        (0, 0, None) => CoreCharacterLimits::new(0),
        (0, max, _) => CoreCharacterLimits::new(max as usize),
        (min, 0, _) => CoreCharacterLimits::new_min(min as usize),
        (min, max, _) => CoreCharacterLimits::new_range(min as usize, max as usize),
    };

    if let Some(warn_at) = limits.warn_at {
        core = core.with_warning_threshold(warn_at as usize);
    }

    core = core.with_count_mode(
        match CountMode::try_from(limits.count_mode)
            .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-98f94a89f6ac"))?
        {
            CountMode::Unspecified | CountMode::Chars => CoreCountMode::Characters,
            CountMode::Bytes => CoreCountMode::Bytes,
            CountMode::DisplayWidth => CoreCountMode::DisplayWidth,
        },
    );

    Ok(core)
}

fn core_limits_to_proto(limits: CoreCharacterLimits) -> pb::CharacterLimits {
    pb::CharacterLimits {
        min: limits.min_length().unwrap_or_default() as u32,
        max: limits.max_length().unwrap_or_default() as u32,
        warn_at: limits.warning_threshold().map(|warn_at| warn_at as u32),
        count_mode: match limits.count_mode() {
            CoreCountMode::Characters => CountMode::Chars as i32,
            CoreCountMode::DisplayWidth => CountMode::DisplayWidth as i32,
            CoreCountMode::Bytes => CountMode::Bytes as i32,
        },
    }
}

fn proto_pattern_to_core(pattern: &pb::PatternRules) -> Result<PatternSettings, Status> {
    let mut filters = Vec::with_capacity(pattern.rules.len());

    for rule in &pattern.rules {
        filters.push(PositionFilterSettings {
            positions: proto_position_to_core(rule.position.as_ref().ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-8ef7d73e212f")
            })?)?,
            filter: proto_constraint_to_core(rule.constraint.as_ref().ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-b428a25027d8")
            })?)?,
        });
    }

    Ok(PatternSettings {
        filters,
        description: pattern.description.clone(),
    })
}

fn core_pattern_to_proto(pattern: PatternSettings) -> Result<pb::PatternRules, Status> {
    Ok(pb::PatternRules {
        rules: pattern
            .filters
            .into_iter()
            .map(|filter| {
                Ok(pb::PatternRule {
                    position: Some(core_position_to_proto(filter.positions)?),
                    constraint: Some(core_constraint_to_proto(filter.filter)?),
                })
            })
            .collect::<Result<Vec<_>, Status>>()?,
        description: pattern.description,
    })
}

fn proto_position_to_core(position: &pb::PatternPosition) -> Result<PositionRange, Status> {
    Ok(
        match PatternPositionKind::try_from(position.kind)
            .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-75ac8137e818"))?
        {
            PatternPositionKind::Unspecified => {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-cd7830cbf9fc",
                ));
            }
            PatternPositionKind::PatternPositionSingle => {
                PositionRange::Single(position.single as usize)
            }
            PatternPositionKind::PatternPositionRange => {
                PositionRange::Range(position.start as usize, position.end as usize)
            }
            PatternPositionKind::PatternPositionFrom => {
                PositionRange::From(position.start as usize)
            }
            PatternPositionKind::PatternPositionMultiple => PositionRange::Multiple(
                position
                    .positions
                    .iter()
                    .map(|position| *position as usize)
                    .collect(),
            ),
        },
    )
}

fn core_position_to_proto(position: PositionRange) -> Result<pb::PatternPosition, Status> {
    Ok(match position {
        PositionRange::Single(single) => pb::PatternPosition {
            kind: PatternPositionKind::PatternPositionSingle as i32,
            single: single as u32,
            start: 0,
            end: 0,
            positions: Vec::new(),
        },
        PositionRange::Range(start, end) => pb::PatternPosition {
            kind: PatternPositionKind::PatternPositionRange as i32,
            single: 0,
            start: start as u32,
            end: end as u32,
            positions: Vec::new(),
        },
        PositionRange::From(start) => pb::PatternPosition {
            kind: PatternPositionKind::PatternPositionFrom as i32,
            single: 0,
            start: start as u32,
            end: 0,
            positions: Vec::new(),
        },
        PositionRange::Multiple(positions) => pb::PatternPosition {
            kind: PatternPositionKind::PatternPositionMultiple as i32,
            single: 0,
            start: 0,
            end: 0,
            positions: positions
                .into_iter()
                .map(|position| position as u32)
                .collect(),
        },
    })
}

fn proto_constraint_to_core(
    constraint: &pb::CharacterConstraint,
) -> Result<CharacterFilterSettings, Status> {
    Ok(
        match CharacterConstraintKind::try_from(constraint.kind)
            .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-0d4e926db2e8"))?
        {
            CharacterConstraintKind::Unspecified => {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-047db7d5db74",
                ));
            }
            CharacterConstraintKind::CharacterConstraintAlphabetic => {
                CharacterFilterSettings::Alphabetic
            }
            CharacterConstraintKind::CharacterConstraintNumeric => CharacterFilterSettings::Numeric,
            CharacterConstraintKind::CharacterConstraintAlphanumeric => {
                CharacterFilterSettings::Alphanumeric
            }
            CharacterConstraintKind::CharacterConstraintExact => CharacterFilterSettings::Exact(
                single_character(constraint.exact.as_deref().unwrap_or_default()).ok_or_else(
                    || crate::i18n::status(tonic::Code::InvalidArgument, "server-49a5d44dc135"),
                )?,
            ),
            CharacterConstraintKind::CharacterConstraintOneOf => CharacterFilterSettings::OneOf(
                constraint
                    .one_of
                    .iter()
                    .map(|value| {
                        single_character(value).ok_or_else(|| {
                            crate::i18n::status(tonic::Code::InvalidArgument, "server-0270c002f7a0")
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()?,
            ),
            CharacterConstraintKind::CharacterConstraintRegex => {
                CharacterFilterSettings::Regex(constraint.regex.clone().unwrap_or_default())
            }
        },
    )
}

fn core_constraint_to_proto(
    filter: CharacterFilterSettings,
) -> Result<pb::CharacterConstraint, Status> {
    Ok(match filter {
        CharacterFilterSettings::Alphabetic => pb::CharacterConstraint {
            kind: CharacterConstraintKind::CharacterConstraintAlphabetic as i32,
            exact: None,
            one_of: Vec::new(),
            regex: None,
        },
        CharacterFilterSettings::Numeric => pb::CharacterConstraint {
            kind: CharacterConstraintKind::CharacterConstraintNumeric as i32,
            exact: None,
            one_of: Vec::new(),
            regex: None,
        },
        CharacterFilterSettings::Alphanumeric => pb::CharacterConstraint {
            kind: CharacterConstraintKind::CharacterConstraintAlphanumeric as i32,
            exact: None,
            one_of: Vec::new(),
            regex: None,
        },
        CharacterFilterSettings::Exact(ch) => pb::CharacterConstraint {
            kind: CharacterConstraintKind::CharacterConstraintExact as i32,
            exact: Some(ch.to_string()),
            one_of: Vec::new(),
            regex: None,
        },
        CharacterFilterSettings::OneOf(chars) => pb::CharacterConstraint {
            kind: CharacterConstraintKind::CharacterConstraintOneOf as i32,
            exact: None,
            one_of: chars.into_iter().map(|ch| ch.to_string()).collect(),
            regex: None,
        },
        CharacterFilterSettings::Regex(regex) => pb::CharacterConstraint {
            kind: CharacterConstraintKind::CharacterConstraintRegex as i32,
            exact: None,
            one_of: Vec::new(),
            regex: Some(regex),
        },
    })
}

fn proto_mask_to_core(mask: &pb::DisplayMask) -> Result<CoreDisplayMask, Status> {
    let input_char = single_character(&mask.input_char)
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-e5cd41afe890"))?;

    let storage_mode = mask
        .storage_mode
        .map(MaskStorageMode::try_from)
        .transpose()
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-b0553d42a280"))?
        .unwrap_or(MaskStorageMode::Raw);
    let core_storage_mode = match storage_mode {
        MaskStorageMode::Raw => CoreMaskStorageMode::Raw,
        MaskStorageMode::Formatted => CoreMaskStorageMode::Formatted,
    };
    let mut core =
        CoreDisplayMask::new(mask.pattern.clone(), input_char).with_storage_mode(core_storage_mode);

    if let Some(template_char) = mask.template_char.as_deref() {
        core = core.with_template(single_character(template_char).ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-0d5ddbbfdf60")
        })?);
    }

    Ok(core)
}

fn core_mask_to_proto(mask: CoreDisplayMask) -> pb::DisplayMask {
    let template_char = match mask.display_mode() {
        validation_core::MaskDisplayMode::Dynamic => None,
        validation_core::MaskDisplayMode::Template { placeholder } => Some(placeholder.to_string()),
    };

    pb::DisplayMask {
        pattern: mask.pattern().to_string(),
        input_char: mask.input_char().to_string(),
        template_char,
        storage_mode: Some(match mask.storage_mode() {
            CoreMaskStorageMode::Raw => MaskStorageMode::Raw as i32,
            CoreMaskStorageMode::Formatted => MaskStorageMode::Formatted as i32,
        }),
    }
}

/// Normalize optional sections so the stored JSON shape stays canonical.
///
/// Examples:
/// - empty descriptions become `None`
/// - a pattern without rules stays only when its description guides the reader
/// - zero-value limits become `None`
/// - empty allowed-values lists become `None`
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

        if pattern.rules.is_empty() && pattern.description.is_none() {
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
}

/// Structural validation of the canonical field-validation document.
fn validate_field_validation(validation: &FieldValidation) -> Result<(), Status> {
    if validation.data_key.trim().is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-f1aa9a7d6318",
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

    Ok(())
}

fn validate_character_limits(
    limits: &common::proto::kompress::table_validation::CharacterLimits,
) -> Result<(), Status> {
    if limits.max > 0 && limits.min > limits.max {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-cb0b2c388718",
        ));
    }

    if let Some(warn_at) = limits.warn_at {
        if limits.max > 0 && warn_at > limits.max {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-6e643ce11870",
            ));
        }
    }

    let count_mode = CountMode::try_from(limits.count_mode)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-98f94a89f6ac"))?;
    if count_mode == CountMode::Unspecified {
        return Ok(());
    }

    Ok(())
}

fn validate_pattern_rules(
    pattern: &common::proto::kompress::table_validation::PatternRules,
) -> Result<(), Status> {
    if pattern.rules.is_empty() && pattern.description.is_none() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-ea0a91b4dcc3",
        ));
    }

    for rule in &pattern.rules {
        validate_pattern_position(rule.position.as_ref().ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-8ef7d73e212f")
        })?)?;
        validate_character_constraint(rule.constraint.as_ref().ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-b428a25027d8")
        })?)?;
    }

    Ok(())
}

fn validate_pattern_position(
    position: &common::proto::kompress::table_validation::PatternPosition,
) -> Result<(), Status> {
    match PatternPositionKind::try_from(position.kind)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-75ac8137e818"))?
    {
        PatternPositionKind::Unspecified => Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-cd7830cbf9fc",
        )),
        PatternPositionKind::PatternPositionSingle => Ok(()),
        PatternPositionKind::PatternPositionRange => {
            if position.start > position.end {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-8cca913feaaf",
                ));
            }
            Ok(())
        }
        PatternPositionKind::PatternPositionFrom => Ok(()),
        PatternPositionKind::PatternPositionMultiple => {
            if position.positions.is_empty() {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-a79eb9272866",
                ));
            }
            Ok(())
        }
    }
}

fn validate_character_constraint(
    constraint: &common::proto::kompress::table_validation::CharacterConstraint,
) -> Result<(), Status> {
    match CharacterConstraintKind::try_from(constraint.kind)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-0d4e926db2e8"))?
    {
        CharacterConstraintKind::Unspecified => Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-047db7d5db74",
        )),
        CharacterConstraintKind::CharacterConstraintAlphabetic
        | CharacterConstraintKind::CharacterConstraintNumeric
        | CharacterConstraintKind::CharacterConstraintAlphanumeric => Ok(()),
        CharacterConstraintKind::CharacterConstraintExact => validate_single_character(
            constraint.exact.as_deref(),
            "server-49a5d44dc135",
        ),
        CharacterConstraintKind::CharacterConstraintOneOf => {
            if constraint.one_of.is_empty() {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-eed59e619d80",
                ));
            }

            for value in &constraint.one_of {
                validate_single_character(
                    Some(value),
                    "server-0270c002f7a0",
                )?;
            }

            Ok(())
        }
        CharacterConstraintKind::CharacterConstraintRegex => {
            let pattern = constraint.regex.as_deref().ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-2ea8559bd586")
            })?;

            if pattern.trim().is_empty() {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-676f32936a01",
                ));
            }

            Regex::new(pattern).map_err(|e| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-b6a63f117709",
                    &[("detail0", format!("{}", e))],
                )
            })?;

            Ok(())
        }
    }
}

fn validate_mask(
    mask: &common::proto::kompress::table_validation::DisplayMask,
) -> Result<(), Status> {
    let input_char = single_character(&mask.input_char)
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-e5cd41afe890"))?;

    if !mask.pattern.contains(input_char) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-470ad25b96ed",
        ));
    }

    if let Some(template_char) = mask.template_char.as_deref() {
        validate_single_character(
            Some(template_char),
            "server-0d5ddbbfdf60",
        )?;
    }

    if let Some(storage_mode) = mask.storage_mode {
        MaskStorageMode::try_from(storage_mode).map_err(|_| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-b0553d42a280")
        })?;
    }

    Ok(())
}

fn validate_allowed_values(
    allowed_values: &common::proto::kompress::table_validation::AllowedValues,
) -> Result<(), Status> {
    if allowed_values.values.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-c74240b1e16e",
        ));
    }

    Ok(())
}

fn validate_single_character(
    value: Option<&str>,
    error_key: &'static str,
) -> Result<(), Status> {
    if single_character(value.unwrap_or_default()).is_some() {
        Ok(())
    } else {
        Err(crate::i18n::status(tonic::Code::InvalidArgument, error_key))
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
    db_pool: impl sqlx::PgExecutor<'_>,
    table_def_id: i64,
    data_key: &str,
) -> Result<(), Status> {
    let valid_columns = load_table_column_names(db_pool, table_def_id).await?;

    if valid_columns.contains(data_key) {
        return Ok(());
    }

    Err(crate::i18n::status_args(
        tonic::Code::InvalidArgument,
        "server-template-464e7c043501",
        &[("v0", format!("{}", data_key))],
    ))
}

async fn load_table_column_names(
    db_pool: impl sqlx::PgExecutor<'_>,
    table_def_id: i64,
) -> Result<HashSet<String>, Status> {
    let table_columns = crate::catalog::repo::tables::columns_by_id(db_pool, table_def_id)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to load table definition: {}", e)))?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-93b52574669c"))?;

    let columns: Vec<ColumnDeclaration> = serde_json::from_value(table_columns)
        .map_err(|e| crate::error::internal(format!("Failed to parse table columns: {}", e)))?;

    Ok(columns.into_iter().map(|column| column.name).collect())
}

#[cfg(test)]
mod tests {
    use common::field_type::FieldType;
    use super::{
        apply_field_validation_changes, apply_field_validation_patch, default_field_validation, deserialize_field_validation,
        empty_field_validation, field_validation_changes, has_meaningful_validation, merge_reusable_validations, pb,
        validate_and_normalize_reusable_validation,
    };

    /// What a blueprint declares for a column whose codes need explaining.
    fn explained_codes() -> serde_json::Map<String, serde_json::Value> {
        let changes = serde_json::json!({
            "allowed_values": { "values": ["H87", "KGM"], "allow_empty": true, "case_insensitive": false },
            "pattern": { "description": "H87 je kus.\nKGM je kilogram.", "rules": [] }
        });
        changes.as_object().unwrap().clone()
    }

    #[test]
    fn a_guide_stays_beside_the_allowed_values_without_pattern_rules() {
        let base = empty_field_validation(String::new());
        let config = apply_field_validation_changes(&base, &explained_codes()).unwrap();
        let declared = deserialize_field_validation(String::new(), config).unwrap();
        let stored = validate_and_normalize_reusable_validation(declared).unwrap();
        // The export repeats the blueprint, so importing it again finds no difference.
        assert_eq!(field_validation_changes(&FieldType::Text, &base, &stored).unwrap(), explained_codes());
        // A set of rules keeps it as well.
        let merged = merge_reusable_validations("", vec![stored.clone()]).unwrap();
        assert_eq!(merged.pattern, stored.pattern);
        assert_eq!(merged.allowed_values, stored.allowed_values);
    }

    #[test]
    fn a_description_alone_is_kept_and_a_blank_one_is_not() {
        for (description, kept) in [("Kód jednotky.", true), (" \n", false)] {
            let mut validation = empty_field_validation(String::new());
            validation.pattern = Some(pb::PatternRules { rules: Vec::new(), description: Some(description.into()) });
            let stored = validate_and_normalize_reusable_validation(validation).unwrap();
            assert_eq!(stored.pattern.is_some(), kept);
            assert_eq!(has_meaningful_validation(&stored), kept);
        }
    }

    #[test]
    fn account_balance_side_gets_its_intrinsic_options() {
        let validation = default_field_validation(
            "side".to_string(),
            &FieldType::Accounting(common::field_type::AccountingField::BalanceSide),
            true,
        );
        let allowed = validation.allowed_values.unwrap();

        assert_eq!(allowed.values, ["debit", "credit", "either"]);
        assert!(!allowed.allow_empty);
        assert!(allowed.case_insensitive);
        assert!(validation.required);
    }

    #[test]
    fn statement_class_gets_its_intrinsic_options() {
        let validation = default_field_validation(
            "class".to_string(),
            &FieldType::Accounting(common::field_type::AccountingField::StatementClass),
            false,
        );
        let allowed = validation.allowed_values.unwrap();

        assert_eq!(allowed.values, ["A", "P", "N", "V"]);
        assert!(allowed.allow_empty);
        assert!(allowed.case_insensitive);
        assert!(!validation.required);
    }

    #[test]
    fn required_patch_preserves_allowed_values() {
        let mut current = empty_field_validation("status".to_string());
        current.allowed_values = Some(common::proto::kompress::table_validation::AllowedValues {
            values: vec!["draft".to_string(), "posted".to_string()],
            allow_empty: true,
            case_insensitive: false,
        });
        let mut patch = empty_field_validation("ignored".to_string());
        patch.required = true;

        let updated =
            apply_field_validation_patch(current, patch, &["required".to_string()]).unwrap();

        assert!(updated.required);
        assert_eq!(updated.allowed_values.unwrap().values, ["draft", "posted"]);
    }

    #[test]
    fn selected_absent_allowed_values_removes_them() {
        let mut current = empty_field_validation("status".to_string());
        current.allowed_values = Some(common::proto::kompress::table_validation::AllowedValues {
            values: vec!["draft".to_string(), "posted".to_string()],
            allow_empty: true,
            case_insensitive: false,
        });

        let updated = apply_field_validation_patch(
            current,
            empty_field_validation("ignored".to_string()),
            &["allowed_values".to_string()],
        )
        .unwrap();

        assert!(updated.allowed_values.is_none());
    }
}
