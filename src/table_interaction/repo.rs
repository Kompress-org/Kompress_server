// src/table_interaction/repo.rs

use std::collections::{HashMap, HashSet};

use common::field_type::FieldType;
use common::interaction::{ButtonContinuation, ColumnEvalMeta, TableInteractionRule};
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

/// The table's columns by display name, as rules read them: their type,
/// fixed money currency (when any), and whether they are read-only on forms
/// (strict scripted columns, non-overridable lookup projections, or derived
/// companions). Child reference columns hold no value of their own on a form,
/// so rules cannot name them.
pub(crate) async fn load_table_column_metas(
    executor: impl PgExecutor<'_>,
    table_definition_id: i64,
) -> Result<HashMap<String, ColumnEvalMeta>, Status> {
    let rows = sqlx::query_as::<_, (String, String, Option<String>, Option<String>, bool)>(
        "SELECT tdc.display_name,
                tdc.field_type,
                tdc.currency,
                tdc.generated_from_physical_column,
                (EXISTS (SELECT 1 FROM table_scripts ts WHERE ts.table_definitions_id = tdc.table_definition_id AND ts.target_column = tdc.physical_name AND ts.enforcement = 'strict')
                 OR EXISTS (SELECT 1 FROM table_definition_link_projections p WHERE p.output_column_id = tdc.id AND NOT p.overridable)) AS is_computed
         FROM table_definition_columns tdc
         WHERE tdc.table_definition_id = $1 AND tdc.child_link_column_id IS NULL",
    )
    .bind(table_definition_id)
    .fetch_all(executor)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to read table columns: {error}")))?;

    rows.into_iter()
        .map(
            |(display_name, field_type, currency, generated_from, is_computed)| {
                let field_type = FieldType::parse(&field_type).map_err(crate::error::internal)?;
                let read_only = is_computed
                    || crate::table_definition::models::column_semantics(
                        &field_type,
                        generated_from.as_deref(),
                    )
                    .read_only;
                Ok((display_name, column_meta(field_type, currency, read_only)))
            },
        )
        .collect()
}

fn column_meta(field_type: FieldType, currency: Option<String>, read_only: bool) -> ColumnEvalMeta {
    let currency = currency
        .filter(|_| field_type.is_money())
        .map(|code| code.trim().to_owned())
        .filter(|code| !code.is_empty());
    ColumnEvalMeta::new(field_type, currency).with_read_only(read_only)
}

/// Checks whether removing `removed_display_names` affects any interaction rule
/// of the table. By default, a referencing rule blocks the removal; when
/// `cascade_delete` is true, referencing rules (and any remaining rule whose
/// `OpenDialog` targets a dialog owned by a removed rule) are deleted instead.
pub(crate) async fn guard_or_cascade_column_removal(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    table_name: &str,
    removed_display_names: &HashSet<&str>,
    cascade_delete: bool,
) -> Result<(), Status> {
    if removed_display_names.is_empty() {
        return Ok(());
    }
    let rules = load_for_table(&mut **tx, table_definition_id).await?;
    if rules.is_empty() {
        return Ok(());
    }
    if !cascade_delete {
        if let Some((column, rule_name)) =
            first_column_usage(&rules, table_name, removed_display_names)
        {
            return Err(crate::i18n::status_args(
                Code::FailedPrecondition,
                "server-column-interaction-used",
                &[("column", column), ("rule", rule_name)],
            ));
        }
        return Ok(());
    }
    let kept = prune_for_removed_columns(rules, table_name, removed_display_names);
    replace_for_table(tx, table_definition_id, &kept).await?;
    Ok(())
}

/// Rejects renaming `old_table_name` when an interaction rule's Steel script
/// explicitly hardcodes that table name.
pub(crate) async fn guard_table_rename(
    executor: impl PgExecutor<'_>,
    table_definition_id: i64,
    old_table_name: &str,
) -> Result<(), Status> {
    let rules = load_for_table(executor, table_definition_id).await?;
    if let Some(rule) = rules
        .iter()
        .find(|rule| common::interaction_eval::rule_explicitly_names_table(rule, old_table_name))
    {
        return Err(crate::i18n::status_args(
            Code::FailedPrecondition,
            "server-table-rename-interaction-used",
            &[
                ("table", old_table_name.to_owned()),
                ("rule", rule.name.clone()),
            ],
        ));
    }
    Ok(())
}

fn first_column_usage(
    rules: &[TableInteractionRule],
    table_name: &str,
    removed_display_names: &HashSet<&str>,
) -> Option<(String, String)> {
    for rule in rules {
        let referenced = common::interaction_eval::all_referenced_columns(rule, table_name);
        if let Some(column) = referenced
            .into_iter()
            .find(|column| removed_display_names.contains(column.as_str()))
        {
            return Some((column, rule.name.clone()));
        }
    }
    None
}

fn prune_for_removed_columns(
    rules: Vec<TableInteractionRule>,
    table_name: &str,
    removed_display_names: &HashSet<&str>,
) -> Vec<TableInteractionRule> {
    let mut kept: Vec<TableInteractionRule> = rules
        .into_iter()
        .filter(|rule| {
            !common::interaction_eval::all_referenced_columns(rule, table_name)
                .iter()
                .any(|column| removed_display_names.contains(column.as_str()))
        })
        .collect();
    // Cascade-deleting a rule may remove a dialog opened by another rule; keep
    // pruning until every surviving OpenDialog target still exists.
    loop {
        let dialog_ids: HashSet<String> = kept
            .iter()
            .flat_map(|rule| rule.dialogs().map(|dialog| dialog.id.clone()))
            .collect();
        let before = kept.len();
        kept.retain(|rule| {
            rule.dialogs().all(|dialog| {
                dialog.buttons.iter().all(|button| match &button.continuation {
                    ButtonContinuation::OpenDialog { dialog_id } => dialog_ids.contains(dialog_id),
                    _ => true,
                })
            })
        });
        if kept.len() == before {
            break;
        }
    }
    kept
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
            column_meta(FieldType::Money, Some(" EUR ".into()), false).currency.as_deref(),
            Some("EUR")
        );
        assert_eq!(column_meta(FieldType::Money, Some(String::new()), false).currency, None);
        assert_eq!(column_meta(FieldType::Text, Some("EUR".into()), true).currency, None);
        assert!(column_meta(FieldType::Text, None, true).read_only);
    }

    #[test]
    fn pruning_removed_columns_cascades_dependent_open_dialog_rules() {
        let mut owner = rule("owner", 0, price_is("0"));
        owner.dialog.id = "owner-dialog".into();

        let mut dependent = rule(
            "dependent",
            1,
            InteractionCondition::Simple(ConditionGroup {
                combinator: ConditionCombinator::All,
                items: vec![ConditionNode::Leaf(ConditionClause {
                    column: "Note".into(),
                    operator: ConditionOperator::IsEmpty,
                    rhs: None,
                })],
            }),
        );
        dependent.dialog.id = "dep-dialog".into();
        dependent.dialog.buttons[0].continuation = ButtonContinuation::OpenDialog {
            dialog_id: "owner-dialog".into(),
        };

        let independent = rule(
            "independent",
            2,
            InteractionCondition::Simple(ConditionGroup {
                combinator: ConditionCombinator::All,
                items: vec![ConditionNode::Leaf(ConditionClause {
                    column: "Note".into(),
                    operator: ConditionOperator::IsEmpty,
                    rhs: None,
                })],
            }),
        );

        let removed = HashSet::from(["Price"]);
        assert_eq!(
            first_column_usage(&[owner.clone(), dependent.clone(), independent.clone()], "orders", &removed),
            Some(("Price".into(), "owner".into()))
        );
        let kept = prune_for_removed_columns(vec![owner, dependent, independent], "orders", &removed);
        let names: Vec<&str> = kept.iter().map(|rule| rule.name.as_str()).collect();
        assert_eq!(names, ["independent"]);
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
