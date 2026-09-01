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

/// Produces the complete client-facing mapping. Missing stored rows are
/// identity aliases, so the database only needs to contain actual overrides.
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

/// Resolves current public option aliases to stable stored values. A canonical
/// value is valid public input only while its effective alias is unchanged.
pub(crate) async fn resolve_option_alias_inputs(
    db_pool: &PgPool,
    table_definition_id: i64,
    data: &mut HashMap<String, Value>,
) -> Result<(), Status> {
    let rows = sqlx::query(
        r#"SELECT column_definition.display_name, alias.canonical_value,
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
            .try_get("display_name")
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
    use super::{effective_aliases, option_vocabulary};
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
}
