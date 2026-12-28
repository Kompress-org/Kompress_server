use crate::column_types::registry::{ProgramOptions, program_options};
use common::alias::canonical_alias;
use common::field_type::FieldType;
use common::proto::kompress::table_definition::OptionValueAlias;
use common::proto::kompress::table_validation::FieldValidation;
use std::collections::HashMap;
use tonic::Status;

use super::cell::Cell;

pub(crate) struct OptionVocabulary {
    pub values: Vec<String>,
    pub case_insensitive: bool,
}

pub(crate) type OutputAliases = HashMap<String, HashMap<String, String>>;

pub(crate) struct ColumnAliases {
    pub display_name: String,
    pub aliases: HashMap<String, String>,
}

pub(crate) fn program_label(field_type: &FieldType, value: &str) -> Option<&'static str> {
    program_options(field_type)?.iter().find_map(|&(stored, label)| (stored == value).then_some(label))
}

pub(crate) fn public_program_cell<'a>(field_type: &FieldType, cell: &'a Cell) -> std::borrow::Cow<'a, Cell> {
    if let Cell::Text(value) = cell
        && let Some(label) = program_label(field_type, value)
    {
        return std::borrow::Cow::Owned(Cell::Text(label.to_owned()));
    }
    std::borrow::Cow::Borrowed(cell)
}

pub(crate) fn resolve_program_cell(field_type: &FieldType, cell: &mut Cell) {
    if let Cell::Text(input) = cell
        && let Some(options) = program_options(field_type)
    {
        let key = canonical_alias(input);
        if let Some(&(value, _)) = options.iter().find(|(_, label)| canonical_alias(label) == key) {
            *input = value.to_owned();
        }
    }
}

pub(crate) fn require_editable_options(field_type: &FieldType, table: &str, column: &str) -> Result<(), Status> {
    refuse_program_options(field_type, table, column, "server-program-options")
}

/// The same refusal for a blueprint, naming what to take out of the file.
pub(crate) fn require_declarable_options(field_type: &FieldType, table: &str, column: &str) -> Result<(), Status> {
    refuse_program_options(field_type, table, column, "server-blueprint-program-options")
}

fn refuse_program_options(field_type: &FieldType, table: &str, column: &str, message: &'static str) -> Result<(), Status> {
    if program_options(field_type).is_some() {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            message,
            &[("table", table.to_owned()), ("column", column.to_owned())],
        ));
    }
    Ok(())
}

pub(crate) async fn load_column_aliases(
    db_pool: impl sqlx::PgExecutor<'_>,
    table_ids: &[i64],
) -> Result<HashMap<i64, ColumnAliases>, Status> {
    let rows = sqlx::query!(
        r#"SELECT c.id AS "id!", c.display_name AS "display_name!", c.field_type AS "field_type!",
                  a.canonical_value AS "value?", a.display_alias AS "alias?"
           FROM table_definition_columns c
           LEFT JOIN column_option_value_aliases a ON a.column_id = c.id
           WHERE c.table_definition_id = ANY($1)"#,
        table_ids,
    )
    .fetch_all(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load output option aliases: {error}"))
    })?;

    let mut columns = HashMap::<i64, ColumnAliases>::new();
    for row in rows {
        let field_type = crate::table_definition::models::decode_field_type(&row.field_type, "field_type")
            .map_err(crate::error::internal)?;
        if let Some(options) = program_options(&field_type) {
            columns.entry(row.id).or_insert_with(|| ColumnAliases {
                display_name: row.display_name,
                aliases: options.iter().map(|&(value, label)| (value.to_owned(), label.to_owned())).collect(),
            });
        } else if let (Some(value), Some(alias)) = (row.value, row.alias) {
            columns.entry(row.id).or_insert_with(|| ColumnAliases {
                display_name: row.display_name,
                aliases: HashMap::new(),
            }).aliases.insert(value, alias);
        }
    }
    Ok(columns)
}

pub(crate) async fn load_output_aliases(
    db_pool: impl sqlx::PgExecutor<'_>,
    table_definition_id: i64,
) -> Result<OutputAliases, Status> {
    Ok(load_column_aliases(db_pool, &[table_definition_id]).await?
        .into_values().map(|column| (column.display_name, column.aliases)).collect())
}

pub(crate) fn expose_output_aliases(data: &mut HashMap<String, String>, aliases: &OutputAliases) {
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

pub(crate) fn expose_validation_aliases(validation: &mut FieldValidation, aliases: &OutputAliases) {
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
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-d532c642638f",
            &[
                ("v0", format!("{}", input)),
                ("v1", format!("{}", column)),
                ("v2", format!("{}", alias)),
            ],
        ));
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

fn program_vocabulary(options: ProgramOptions) -> OptionVocabulary {
    OptionVocabulary {
        values: options.iter().map(|&(value, _)| value.to_owned()).collect(),
        case_insensitive: false,
    }
}

pub(crate) fn option_vocabulary(
    field_type: &common::field_type::FieldType,
    data_key: &str,
    config: Option<serde_json::Value>,
) -> Result<Option<OptionVocabulary>, Status> {
    if let Some(options) = program_options(field_type) {
        return Ok(Some(program_vocabulary(options)));
    }
    if let Some(options) = crate::capabilities::registry().intrinsic_options(field_type) {
        return Ok(Some(OptionVocabulary {
            values: options.values.iter().copied().map(str::to_string).collect(),
            case_insensitive: options.case_insensitive,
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
    db_pool: impl sqlx::PgExecutor<'_>,
    table_definition_id: i64,
    logical_types: &HashMap<String, FieldType>,
    data: &mut HashMap<String, Cell>,
) -> Result<(), Status> {
    let rows = sqlx::query!(
        r#"SELECT column_definition.physical_name, alias.canonical_value,
                  alias.display_alias, alias.canonical_display_alias, column_definition.field_type,
                  validation.config AS "config?"
           FROM column_option_value_aliases alias
           JOIN table_definition_columns column_definition ON column_definition.id = alias.column_id
           LEFT JOIN table_validation_rules validation
             ON validation.table_def_id = column_definition.table_definition_id
            AND validation.data_key = column_definition.physical_name
           WHERE column_definition.table_definition_id = $1"#,
        table_definition_id,
    )
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load option aliases: {error}")))?;

    let mut aliases = HashMap::<(String, String), String>::with_capacity(rows.len());
    let mut overrides = HashMap::<(String, String), String>::with_capacity(rows.len());
    let mut vocabularies = HashMap::<String, OptionVocabulary>::new();
    for row in rows {
        let column = row.physical_name;
        let value = row.canonical_value;
        let alias = row.canonical_display_alias;
        let display_alias = row.display_alias;
        let field_type = crate::table_definition::models::decode_field_type(&row.field_type, "field_type").map_err(|error| {
            crate::error::internal(format!("Invalid option field type: {error}"))
        })?;
        if program_options(&field_type).is_some() {
            continue;
        }
        let vocabulary = option_vocabulary(&field_type, &column, row.config)?;
        if vocabulary
            .as_ref()
            .is_some_and(|vocabulary| vocabulary.values.iter().any(|option| option == &value))
        {
            aliases.insert((column.clone(), alias), value.clone());
            overrides.insert((column.clone(), value), display_alias);
        }
        if let Some(vocabulary) = vocabulary {
            vocabularies.insert(column, vocabulary);
        }
    }

    for column in data.keys() {
        if let Some(options) = logical_types.get(column).and_then(program_options) {
            for &(value, label) in options {
                aliases.insert((column.clone(), canonical_alias(label)), value.to_owned());
                overrides.insert((column.clone(), value.to_owned()), label.to_owned());
            }
            vocabularies.insert(column.clone(), program_vocabulary(options));
        }
    }

    for (column, value) in data.iter_mut() {
        let Cell::Text(input) = value else {
            continue;
        };
        let key = (column.clone(), canonical_alias(input));
        if let Some(canonical_value) = aliases.get(&key) {
            *input = canonical_value.clone();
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
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-d532c642638f",
                &[
                    ("v0", format!("{}", input)),
                    ("v1", format!("{}", column)),
                    ("v2", format!("{}", current_alias)),
                ],
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        effective_aliases, expose_json_output_aliases, expose_output_aliases, option_vocabulary,
        public_aliases, resolve_public_output_alias,
    };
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
    fn accounting_balance_side_keeps_editable_names() {
        let kind = common::field_type::FieldType::Accounting(common::field_type::AccountingField::BalanceSide);
        super::require_editable_options(&kind, "Uc_Osnova", "Strana").unwrap();
        let vocabulary = option_vocabulary(&kind, "1", None).unwrap().unwrap();
        let names = HashMap::from([("debit".to_owned(), "Má dať".to_owned())]);
        let public = public_aliases(&vocabulary.values, &names);
        assert_eq!(public[0].value, "Má dať");
        assert_eq!(public[1].value, "credit");
        let aliases = HashMap::from([("Strana".to_owned(), names)]);
        assert_eq!(resolve_public_output_alias("Strana", "Má dať", &aliases).unwrap(), "debit");
    }

    #[test]
    fn intrinsic_options_survive_validation_without_allowed_values() {
        let config = serde_json::to_value(crate::table_validation::config::empty_field_validation(
            "side".to_string(),
        ))
        .unwrap();

        let vocabulary = option_vocabulary(
            &common::field_type::FieldType::Accounting(common::field_type::AccountingField::BalanceSide),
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
            &common::field_type::FieldType::Accounting(common::field_type::AccountingField::StatementClass),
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
            (
                "status".to_string(),
                serde_json::Value::String("draft".to_string()),
            ),
            ("count".to_string(), serde_json::Value::Number(1.into())),
        ]);
        expose_json_output_aliases(&mut data, &aliases);

        assert_eq!(data["status"], "Rozpracované");
        assert_eq!(data["count"], 1);
    }
}
