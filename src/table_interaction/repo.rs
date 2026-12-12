// src/table_interaction/repo.rs

use std::collections::HashMap;

use common::field_type::FieldType;
use common::interaction::{ColumnEvalMeta, TableInteractionRule};
use sqlx::types::Json;
use sqlx::{PgExecutor, Postgres, Transaction};
use tonic::{Code, Status};

/// Puts rules in the order they are checked: by position, then by name.
///
/// The database orders names by its collation, so rules are always sorted
/// here too, to compare equal however they were read.
pub(crate) fn sort_rules(rules: &mut [TableInteractionRule]) {
    rules.sort_by(|left, right| (left.position, &left.name).cmp(&(right.position, &right.name)));
}

/// The table's interaction rules, in the order they are checked.
pub(crate) async fn load_for_table(
    executor: impl PgExecutor<'_>,
    table_definition_id: i64,
) -> Result<Vec<TableInteractionRule>, Status> {
    let rows = sqlx::query_scalar::<_, Json<TableInteractionRule>>(
        "SELECT config FROM table_interactions WHERE table_definition_id = $1 ORDER BY position, name",
    )
    .bind(table_definition_id)
    .fetch_all(executor)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to read interaction rules: {error}")))?;
    let mut rules = rows.into_iter().map(|Json(rule)| rule).collect::<Vec<_>>();
    sort_rules(&mut rules);
    Ok(rules)
}

/// Replaces every interaction rule of the table. Returns whether anything
/// changed: rules equal to the stored ones are left as they are.
pub(crate) async fn replace_for_table(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    rules: &[TableInteractionRule],
) -> Result<bool, Status> {
    let mut rules = rules.to_vec();
    sort_rules(&mut rules);
    if load_for_table(&mut **tx, table_definition_id).await? == rules {
        return Ok(false);
    }

    sqlx::query("DELETE FROM table_interactions WHERE table_definition_id = $1")
        .bind(table_definition_id)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    for rule in &rules {
        sqlx::query(
            "INSERT INTO table_interactions (table_definition_id, name, position, config)
             VALUES ($1, $2, $3, $4)",
        )
        .bind(table_definition_id)
        .bind(&rule.name)
        .bind(rule.position)
        .bind(Json(rule))
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    }
    Ok(true)
}

/// Copies the rules of one table to another with the same columns, as they
/// are stored.
pub(crate) async fn copy_for_table(
    executor: impl PgExecutor<'_>,
    source_table_definition_id: i64,
    target_table_definition_id: i64,
) -> Result<(), Status> {
    sqlx::query(
        "INSERT INTO table_interactions (table_definition_id, name, position, config)
         SELECT $2, name, position, config FROM table_interactions WHERE table_definition_id = $1",
    )
    .bind(source_table_definition_id)
    .bind(target_table_definition_id)
    .execute(executor)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to copy interaction rules: {error}")))?;
    Ok(())
}

/// The table's columns by display name, as rules read them: their type and,
/// for a money column kept in one currency, that currency. Child reference
/// columns hold no value of their own on a form, so rules cannot name them.
pub(crate) async fn load_table_column_metas(
    executor: impl PgExecutor<'_>,
    table_definition_id: i64,
) -> Result<HashMap<String, ColumnEvalMeta>, Status> {
    let rows = sqlx::query_as::<_, (String, String, Option<String>)>(
        "SELECT display_name, field_type, currency FROM table_definition_columns
         WHERE table_definition_id = $1 AND child_link_column_id IS NULL",
    )
    .bind(table_definition_id)
    .fetch_all(executor)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to read table columns: {error}")))?;

    rows.into_iter()
        .map(|(display_name, field_type, currency)| {
            let field_type = FieldType::parse(&field_type).map_err(crate::error::internal)?;
            Ok((display_name, column_meta(field_type, currency)))
        })
        .collect()
}

fn column_meta(field_type: FieldType, currency: Option<String>) -> ColumnEvalMeta {
    let currency = currency
        .filter(|_| field_type.is_money())
        .map(|code| code.trim().to_owned())
        .filter(|code| !code.is_empty());
    ColumnEvalMeta::new(field_type, currency)
}

/// Checks rules before they are stored: their shape, the columns they name
/// against the table's columns, and every Steel script they run.
pub(crate) async fn validate_rules_for_table(
    executor: impl PgExecutor<'_>,
    table_definition_id: i64,
    table_name: &str,
    rules: &[TableInteractionRule],
) -> Result<(), Status> {
    common::interaction::validate_table_interactions(rules).map_err(invalid_rules)?;
    if rules.is_empty() {
        return Ok(());
    }
    let columns = load_table_column_metas(executor, table_definition_id).await?;
    validate_rules_against_columns(table_name, rules, &columns)
}

fn validate_rules_against_columns(
    table_name: &str,
    rules: &[TableInteractionRule],
    columns: &HashMap<String, ColumnEvalMeta>,
) -> Result<(), Status> {
    for rule in rules {
        common::interaction::validate_rule_against_columns(table_name, rule, columns)
            .map_err(|detail| invalid_rule(&rule.name, detail))?;
        for script in rule.steel_scripts() {
            common::interaction_eval::validate_interaction_steel_script(script, table_name)
                .map_err(|detail| invalid_script(&rule.name, detail))?;
        }
    }
    Ok(())
}

pub(crate) fn invalid_rules(detail: String) -> Status {
    crate::i18n::status_args(
        Code::InvalidArgument,
        "server-interaction-invalid-rules",
        &[("detail", detail)],
    )
}

fn invalid_rule(rule: &str, detail: String) -> Status {
    crate::i18n::status_args(
        Code::InvalidArgument,
        "server-interaction-invalid-rule",
        &[("rule", rule.to_owned()), ("detail", detail)],
    )
}

fn invalid_script(rule: &str, detail: String) -> Status {
    crate::i18n::status_args(
        Code::InvalidArgument,
        "server-interaction-invalid-script",
        &[("rule", rule.to_owned()), ("detail", detail)],
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::interaction::{
        ConditionClause, ConditionCombinator, ConditionGroup, ConditionNode, ConditionOperand,
        ConditionOperator, InteractionCondition,
    };

    fn rule(name: &str, position: i32, condition: InteractionCondition) -> TableInteractionRule {
        serde_json::from_value(serde_json::json!({
            "name": name,
            "position": position,
            "event": "before_save",
            "condition": { "kind": "simple", "combinator": "all", "items": [] },
            "dialog": {
                "id": format!("{name}-dialog"),
                "title": "Check",
                "buttons": [{ "id": "ok", "label": "OK", "continuation": { "kind": "proceed" } }],
            },
        }))
        .map(|mut rule: TableInteractionRule| {
            rule.condition = condition;
            rule
        })
        .unwrap()
    }

    fn price_is(value: &str) -> InteractionCondition {
        InteractionCondition::Simple(ConditionGroup {
            combinator: ConditionCombinator::All,
            items: vec![ConditionNode::Leaf(ConditionClause {
                column: "Price".into(),
                operator: ConditionOperator::Equals,
                rhs: Some(ConditionOperand::Literal { value: value.into() }),
            })],
        })
    }

    fn columns() -> HashMap<String, ColumnEvalMeta> {
        HashMap::from([
            ("Price".to_string(), ColumnEvalMeta::new(FieldType::Money, Some("EUR".into()))),
            ("Note".to_string(), ColumnEvalMeta::new(FieldType::Text, None)),
        ])
    }

    #[test]
    fn rules_sort_by_position_then_name() {
        let mut rules = vec![
            rule("b", 1, price_is("0")),
            rule("a", 1, price_is("0")),
            rule("z", 0, price_is("0")),
        ];
        sort_rules(&mut rules);
        let names = rules.iter().map(|rule| rule.name.as_str()).collect::<Vec<_>>();
        assert_eq!(names, ["z", "a", "b"]);
    }

    #[test]
    fn stored_config_round_trips() {
        let rule = rule("zero price", 3, price_is("0"));
        let stored = serde_json::to_value(&rule).unwrap();
        let read: TableInteractionRule = serde_json::from_value(stored).unwrap();
        assert_eq!(read, rule);
    }

    #[test]
    fn only_money_columns_keep_a_currency() {
        assert_eq!(
            column_meta(FieldType::Money, Some(" EUR ".into())).currency.as_deref(),
            Some("EUR")
        );
        assert_eq!(column_meta(FieldType::Money, Some(String::new())).currency, None);
        assert_eq!(column_meta(FieldType::Text, Some("EUR".into())).currency, None);
    }

    #[test]
    fn rules_are_checked_against_the_table_columns() {
        let columns = columns();
        assert!(validate_rules_against_columns("orders", &[rule("ok", 0, price_is("0"))], &columns).is_ok());

        let mut unknown = rule("unknown", 0, price_is("0"));
        if let InteractionCondition::Simple(group) = &mut unknown.condition {
            if let ConditionNode::Leaf(clause) = &mut group.items[0] {
                clause.column = "Missing".into();
            }
        }
        let error = validate_rules_against_columns("orders", &[unknown], &columns).unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument);

        let not_an_amount = rule("not an amount", 0, price_is("abc"));
        let error = validate_rules_against_columns("orders", &[not_an_amount], &columns).unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument);
    }
}
