use common::alias::canonical_alias;
use common::proto::komp_ac::table_definition::OptionValueAlias;
use common::proto::komp_ac::table_validation::FieldValidation;
use prost_types::{Value, value::Kind};
use sqlx::{PgPool, Row};
use std::collections::HashMap;
use tonic::Status;

pub(crate) struct OptionVocabulary {
    pub values: Vec<String>,
    pub case_insensitive: bool,
}

pub(crate) type OutputAliases = HashMap<String, HashMap<String, String>>;

/// Loads only actual option renames, keyed by the public column name. Canonical
/// option values stay server-side and are replaced before row data is returned.
pub(crate) async fn load_output_aliases(
    db_pool: &PgPool,
    table_definition_id: i64,
) -> Result<OutputAliases, Status> {
    let rows = sqlx::query(
        r#"SELECT column_definition.display_name, alias.canonical_value, alias.display_alias
           FROM column_option_value_aliases alias
           JOIN table_definition_columns column_definition ON column_definition.id = alias.column_id
           WHERE column_definition.table_definition_id = $1"#,
    )
    .bind(table_definition_id)
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load output option aliases: {error}")))?;

    let mut aliases = OutputAliases::new();
    for row in rows {
        let column: String = row
            .try_get("display_name")
            .map_err(|error| crate::error::internal(format!("Invalid option alias column: {error}")))?;
        let value: String = row
            .try_get("canonical_value")
            .map_err(|error| crate::error::internal(format!("Invalid option alias value: {error}")))?;
        let alias: String = row
            .try_get("display_alias")
            .map_err(|error| crate::error::internal(format!("Invalid option alias: {error}")))?;
        aliases.entry(column).or_default().insert(value, alias);
    }
    Ok(aliases)
}

pub(crate) fn expose_output_aliases(
    data: &mut HashMap<String, String>,
    aliases: &OutputAliases,
) {
    for (column, values) in aliases {
        if let Some(value) = data.get_mut(column)
            && let Some(alias) = values.get(value)
        {
            *value = alias.clone();
        }
    }
}

pub(crate) fn expose_json_output_aliases(
    data: &mut serde_json::Map<String, serde_json::Value>,
    aliases: &OutputAliases,
) {
    for (column, values) in aliases {
        let Some(serde_json::Value::String(value)) = data.get_mut(column) else {
            continue;
        };
        if let Some(alias) = values.get(value) {
            *value = alias.clone();
        }
    }
}

pub(crate) fn expose_validation_aliases(
    validation: &mut FieldValidation,
    aliases: &OutputAliases,
) {
    let Some(allowed_values) = validation.allowed_values.as_mut() else {
        return;
    };
    let canonical_column = canonical_alias(&validation.data_key);
    let Some((_, column_aliases)) = aliases
        .iter()
        .find(|(name, _)| canonical_alias(name) == canonical_column)
    else {
        return;
    };
    for value in &mut allowed_values.values {
        if let Some(alias) = column_aliases.get(value) {
            *value = alias.clone();
        }
    }
}

pub(crate) fn resolve_public_output_alias(
    column: &str,
    input: &str,
    aliases: &OutputAliases,
) -> Result<String, Status> {
    let canonical_column = canonical_alias(column);
    let Some((_, column_aliases)) = aliases
        .iter()
        .find(|(name, _)| canonical_alias(name) == canonical_column)
    else {
        return Ok(input.to_string());
    };
    let canonical_input = canonical_alias(input);
    if let Some((value, _)) = column_aliases
        .iter()
        .find(|(_, alias)| canonical_alias(alias) == canonical_input)
    {
        return Ok(value.clone());
    }
    if let Some((_, alias)) = column_aliases
        .iter()
        .find(|(value, _)| value.as_str() == input)
    {
        return Err(Status::invalid_argument(format!(
            "Option value '{}' for column '{}' is currently named '{}'; use its alias",
            input, column, alias
        )));
    }
    Ok(input.to_string())
}

pub(crate) fn resolve_validation_alias_inputs(
    validation: &mut FieldValidation,
    aliases: &OutputAliases,
) -> Result<(), Status> {
    let data_key = validation.data_key.clone();
    let Some(allowed_values) = validation.allowed_values.as_mut() else {
        return Ok(());
    };
    for value in &mut allowed_values.values {
        *value = resolve_public_output_alias(&data_key, value, aliases)?;
    }
    Ok(())
}

/// Returns the effective option vocabulary for a column. Stored validation is
/// authoritative, while the type default covers columns whose validation row
/// has not been materialized yet.
pub(crate) fn option_vocabulary(
    field_type: &str,
    data_key: &str,
    config: Option<serde_json::Value>,
) -> Result<Option<OptionVocabulary>, Status> {
    if field_type.eq_ignore_ascii_case(
        crate::table_definition::models::ACCOUNT_BALANCE_SIDE_FIELD_TYPE,
    ) {
        return Ok(Some(OptionVocabulary {
            values: crate::column_types::account_group::ACCOUNT_BALANCE_SIDES
                .into_iter()
                .map(str::to_string)
                .collect(),
            case_insensitive: true,
        }));
    }
    if field_type.eq_ignore_ascii_case(
        crate::table_definition::models::ACCOUNT_STATEMENT_CLASS_FIELD_TYPE,
    ) {
        return Ok(Some(OptionVocabulary {
            values: crate::column_types::account_group::STATEMENT_CLASSES
                .into_iter()
                .map(str::to_string)
                .collect(),
            case_insensitive: true,
        }));
    }

    let validation = match config {
        Some(config) => serde_json::from_value::<FieldValidation>(config).map_err(|error| {
            crate::error::internal(format!("Invalid validation for option column: {error}"))
        })?,
        None => crate::table_validation::config::default_field_validation(
            data_key.to_string(),
            field_type,
            false,
        ),
    };

    Ok(validation.allowed_values.map(|allowed| OptionVocabulary {
        values: allowed.values,
        case_insensitive: allowed.case_insensitive,
    }))
}

/// Produces the complete internal mapping used for change history. Missing
/// stored rows are identities, so the database contains only actual overrides.
pub(crate) fn effective_aliases(
    values: &[String],
    overrides: &HashMap<String, String>,
) -> Vec<OptionValueAlias> {
    values
        .iter()
        .map(|value| OptionValueAlias {
            value: value.clone(),
            alias: overrides
                .get(value)
                .cloned()
                .unwrap_or_else(|| value.clone()),
        })
        .collect()
}

/// Produces the option list for public APIs. When an option is renamed, both
/// fields contain its public name so the stored spelling is not disclosed.
pub(crate) fn public_aliases(
    values: &[String],
    overrides: &HashMap<String, String>,
) -> Vec<OptionValueAlias> {
    effective_aliases(values, overrides)
        .into_iter()
        .map(|option| OptionValueAlias {
            value: option.alias.clone(),
            alias: option.alias,
        })
        .collect()
}

/// Resolves current public option aliases to stable stored values. A canonical
/// value is valid public input only while its effective alias is unchanged.
pub(crate) async fn resolve_option_alias_inputs(
    db_pool: &PgPool,
    table_definition_id: i64,
    data: &mut HashMap<String, Value>,
) -> Result<(), Status> {
    let rows = sqlx::query(
        r#"SELECT column_definition.physical_name, alias.canonical_value,
                  alias.display_alias, alias.canonical_display_alias, column_definition.field_type,
                  column_definition.physical_name, validation.config
           FROM column_option_value_aliases alias
           JOIN table_definition_columns column_definition ON column_definition.id = alias.column_id
           LEFT JOIN table_validation_rules validation
             ON validation.table_def_id = column_definition.table_definition_id
            AND validation.data_key = column_definition.physical_name
           WHERE column_definition.table_definition_id = $1"#,
    )
    .bind(table_definition_id)
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load option aliases: {error}")))?;

    let mut aliases = HashMap::<(String, String), String>::with_capacity(rows.len());
    let mut overrides = HashMap::<(String, String), String>::with_capacity(rows.len());
    let mut vocabularies = HashMap::<String, OptionVocabulary>::new();
    for row in rows {
        let column: String = row
            .try_get("physical_name")
            .map_err(|error| crate::error::internal(format!("Invalid option alias column: {error}")))?;
        let value: String = row
            .try_get("canonical_value")
            .map_err(|error| crate::error::internal(format!("Invalid option alias value: {error}")))?;
        let alias: String = row
            .try_get("canonical_display_alias")
            .map_err(|error| crate::error::internal(format!("Invalid option alias key: {error}")))?;
        let display_alias: String = row
            .try_get("display_alias")
            .map_err(|error| crate::error::internal(format!("Invalid option alias: {error}")))?;
        let field_type: String = row
            .try_get("field_type")
            .map_err(|error| crate::error::internal(format!("Invalid option field type: {error}")))?;
        let physical_name: String = row
            .try_get("physical_name")
            .map_err(|error| crate::error::internal(format!("Invalid option data key: {error}")))?;
        let config: Option<serde_json::Value> = row
            .try_get("config")
            .map_err(|error| crate::error::internal(format!("Invalid option validation: {error}")))?;
        let vocabulary = option_vocabulary(&field_type, &physical_name, config)?;
        if vocabulary.as_ref().is_some_and(|vocabulary| {
            vocabulary.values.iter().any(|option| option == &value)
        }) {
            aliases.insert((column.clone(), alias), value.clone());
            overrides.insert((column.clone(), value), display_alias);
        }
        if let Some(vocabulary) = vocabulary {
            vocabularies.insert(column, vocabulary);
        }
    }

    for (column, proto_value) in data.iter_mut() {
        let Some(Kind::StringValue(input)) = proto_value.kind.as_ref() else {
            continue;
        };
        let key = (column.clone(), canonical_alias(input));
        if let Some(canonical_value) = aliases.get(&key) {
            proto_value.kind = Some(Kind::StringValue(canonical_value.clone()));
            continue;
        }
        let canonical_input = vocabularies.get(column).and_then(|vocabulary| {
            vocabulary.values.iter().find(|value| {
                if vocabulary.case_insensitive {
                    value.eq_ignore_ascii_case(input)
                } else {
                    value.as_str() == input.as_str()
                }
            })
        });
        if let Some(canonical_value) = canonical_input
            && let Some(current_alias) = overrides.get(&(column.clone(), canonical_value.clone()))
        {
            return Err(Status::invalid_argument(format!(
                "Option value '{}' for column '{}' is currently named '{}'; use its alias",
                input, column, current_alias
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{effective_aliases, expose_json_output_aliases, expose_output_aliases, option_vocabulary, public_aliases, resolve_public_output_alias};
    use std::collections::HashMap;

    #[test]
    fn options_without_overrides_have_identity_aliases() {
        let aliases = effective_aliases(
            &["draft".to_string(), "posted".to_string()],
            &HashMap::new(),
        );

        assert_eq!(aliases[0].value, "draft");
        assert_eq!(aliases[0].alias, "draft");
        assert_eq!(aliases[1].value, "posted");
        assert_eq!(aliases[1].alias, "posted");
    }

    #[test]
    fn stored_aliases_override_only_their_option() {
        let aliases = effective_aliases(
            &["debit".to_string(), "credit".to_string()],
            &HashMap::from([("debit".to_string(), "Má dať".to_string())]),
        );

        assert_eq!(aliases[0].alias, "Má dať");
        assert_eq!(aliases[1].alias, "credit");
    }

    #[test]
    fn public_alias_list_does_not_expose_renamed_values() {
        let aliases = public_aliases(
            &["debit".to_string(), "credit".to_string()],
            &HashMap::from([("debit".to_string(), "Má dať".to_string())]),
        );

        assert_eq!(aliases[0].value, "Má dať");
        assert_eq!(aliases[0].alias, "Má dať");
        assert_eq!(aliases[1].value, "credit");
    }

    #[test]
    fn public_alias_is_the_only_accepted_boundary_value() {
        let aliases = HashMap::from([(
            "status".to_string(),
            HashMap::from([("draft".to_string(), "Rozpracované".to_string())]),
        )]);

        assert_eq!(
            resolve_public_output_alias("status", "Rozpracované", &aliases).unwrap(),
            "draft"
        );
        assert!(resolve_public_output_alias("status", "draft", &aliases).is_err());
    }

    #[test]
    fn intrinsic_options_survive_validation_without_allowed_values() {
        let config = serde_json::to_value(
            crate::table_validation::config::empty_field_validation("side".to_string()),
        )
        .unwrap();

        let vocabulary = option_vocabulary(
            crate::table_definition::models::ACCOUNT_BALANCE_SIDE_FIELD_TYPE,
            "side",
            Some(config),
        )
        .unwrap()
        .unwrap();

        assert_eq!(vocabulary.values, ["debit", "credit", "either"]);
    }

    #[test]
    fn statement_class_has_intrinsic_option_vocabulary() {
        let vocabulary = option_vocabulary(
            crate::table_definition::models::ACCOUNT_STATEMENT_CLASS_FIELD_TYPE,
            "class",
            None,
        )
        .unwrap()
        .unwrap();

        assert_eq!(vocabulary.values, ["A", "P", "N", "V"]);
        assert!(vocabulary.case_insensitive);
    }

    #[test]
    fn output_aliases_replace_canonical_values() {
        let aliases = HashMap::from([(
            "status".to_string(),
            HashMap::from([("draft".to_string(), "Rozpracované".to_string())]),
        )]);
        let mut data = HashMap::from([
            ("status".to_string(), "draft".to_string()),
            ("note".to_string(), "draft".to_string()),
        ]);
        expose_output_aliases(&mut data, &aliases);

        assert_eq!(data["status"], "Rozpracované");
        assert_eq!(data["note"], "draft");
    }

    #[test]
    fn json_output_aliases_replace_canonical_values() {
        let aliases = HashMap::from([(
            "status".to_string(),
            HashMap::from([("draft".to_string(), "Rozpracované".to_string())]),
        )]);
        let mut data = serde_json::Map::from_iter([
            ("status".to_string(), serde_json::Value::String("draft".to_string())),
            ("count".to_string(), serde_json::Value::Number(1.into())),
        ]);
        expose_json_output_aliases(&mut data, &aliases);

        assert_eq!(data["status"], "Rozpracované");
        assert_eq!(data["count"], 1);
    }
}
