use common::alias::canonical_alias;
use common::carry::{self, CarryDestination, CarryRuleKind, CarryTransfer, MyCarryRules};
use common::field_type::FieldType;
use sqlx::{PgExecutor, Postgres, Row, Transaction};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::Hash;
use tonic::{Code, Status};
use uuid::Uuid;

use crate::catalog::shared::table_resolution::resolve_visible_table;
use crate::table_definition::models::read_field_type;

pub(crate) async fn load(
    executor: impl PgExecutor<'_>,
    table_ids: &[i64],
    visible_destinations: Option<&[i64]>,
) -> Result<HashMap<i64, Vec<CarryTransfer>>, Status> {
    let rows = sqlx::query_as::<_, (i64, String, String, Option<String>, String, String, Option<String>)>(
        r#"SELECT carry.table_definition_id, carry.destination, target_table.table_name,
                  link_column.display_name, target.display_name, carry.rule, source.display_name
           FROM table_definition_carry_rules carry
           JOIN table_definition_columns target ON target.id = carry.target_column_id
           JOIN table_definitions target_table ON target_table.id = target.table_definition_id
           LEFT JOIN table_definition_columns link_column ON link_column.id = carry.link_column_id
           LEFT JOIN table_definition_columns source ON source.id = carry.source_column_id
           WHERE carry.table_definition_id = ANY($1)
             AND ($2::bigint[] IS NULL OR target.table_definition_id = ANY($2))"#,
    )
    .bind(table_ids)
    .bind(visible_destinations)
    .fetch_all(executor)
    .await
    .map_err(crate::error::internal)?;

    group_transfers(rows.into_iter().map(
        |(table_id, destination, table, link_column, target, rule, source)| {
            (table_id, (destination, table, link_column, target, rule, source))
        },
    ))
}

pub(crate) async fn load_mine(
    executor: impl PgExecutor<'_>,
    user_id: Uuid,
    table_ids: &[i64],
    visible_destinations: Option<&[i64]>,
) -> Result<HashMap<i64, MyCarryRules>, Status> {
    let rows = sqlx::query_as::<_, (
        i64, Option<bool>, Option<String>, Option<String>, Option<String>, Option<String>,
        Option<String>, Option<String>,
    )>(
        r#"SELECT sets.table_definition_id, carry.seen_default, carry.destination, target_table.table_name,
                  link_column.display_name, target.display_name, carry.rule, source.display_name
           FROM user_carry_rule_sets sets
           LEFT JOIN (
               user_carry_rules carry
               JOIN table_definition_columns target ON target.id = carry.target_column_id
               JOIN table_definitions target_table ON target_table.id = target.table_definition_id
               LEFT JOIN table_definition_columns link_column ON link_column.id = carry.link_column_id
               LEFT JOIN table_definition_columns source ON source.id = carry.source_column_id
           ) ON carry.set_id = sets.id
             AND ($3::bigint[] IS NULL OR target.table_definition_id = ANY($3))
           WHERE sets.user_id = $1 AND sets.table_definition_id = ANY($2)"#,
    )
    .bind(user_id)
    .bind(table_ids)
    .bind(visible_destinations)
    .fetch_all(executor)
    .await
    .map_err(crate::error::internal)?;

    let mut mine_by_table = HashMap::<_, MyCarryRules>::new();
    let mut fields = Vec::new();
    for (table_id, seen_default, destination, table, link_column, target, rule, source) in rows {
        mine_by_table.entry(table_id).or_default();
        let Some(seen_default) = seen_default else {
            continue;
        };
        let (Some(destination), Some(table), Some(target), Some(rule)) =
            (destination, table, target, rule)
        else {
            return Err(crate::error::internal("Incomplete stored carry rule"));
        };
        fields.push((
            (table_id, seen_default),
            (destination, table, link_column, target, rule, source),
        ));
    }
    for ((table_id, seen_default), transfers) in group_transfers(fields)? {
        let mine = mine_by_table.entry(table_id).or_default();
        if seen_default {
            mine.seen_defaults = transfers;
        } else {
            mine.transfers = transfers;
        }
    }
    Ok(mine_by_table)
}

type LoadedField = (String, String, Option<String>, String, String, Option<String>);

fn group_transfers<K: Eq + Hash>(
    rows: impl IntoIterator<Item = (K, LoadedField)>,
) -> Result<HashMap<K, Vec<CarryTransfer>>, Status> {
    let mut fields_by_destination = HashMap::<_, BTreeMap<_, _>>::new();
    for (key, (destination, table, link_column, target, rule, source)) in rows {
        let destination = match (destination.as_str(), link_column) {
            ("this", None) => CarryDestination::This,
            ("child", Some(link_column)) => CarryDestination::Child { table, link_column },
            ("parent", Some(link_column)) => CarryDestination::Parent { link_column },
            _ => return Err(crate::error::internal("Invalid stored carry destination")),
        };
        let kind = CarryRuleKind::parse(&rule)
            .filter(|kind| kind.needs_source() == source.is_some())
            .ok_or_else(|| crate::error::internal("Invalid stored carry rule"))?;
        fields_by_destination
            .entry((key, destination))
            .or_default()
            .insert(target, kind.rule(source.unwrap_or_default()));
    }

    let mut transfers_by_key = HashMap::<K, Vec<CarryTransfer>>::new();
    for ((key, destination), fields) in fields_by_destination {
        transfers_by_key
            .entry(key)
            .or_default()
            .push(CarryTransfer { destination, fields });
    }
    for transfers in transfers_by_key.values_mut() {
        carry::sort(transfers);
    }
    Ok(transfers_by_key)
}

#[derive(sqlx::FromRow, PartialEq, Eq, Hash)]
struct StoredRule {
    destination: String,
    link_column_id: Option<i64>,
    target_column_id: i64,
    rule: String,
    source_column_id: Option<i64>,
}

struct CarryColumn {
    id: i64,
    field_type: FieldType,
    form_writable: bool,
    linked_table_id: Option<i64>,
}

type CarryColumns = HashMap<String, CarryColumn>;

async fn load_columns(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<CarryColumns, Status> {
    let rows = sqlx::query(
        r#"SELECT col.canonical_display_name, col.id, col.field_type, link.linked_table_id,
                  col.generated_from_physical_column IS NULL
                      AND projection.output_column_id IS NULL AS form_writable
           FROM table_definition_columns col
           LEFT JOIN table_definition_links link ON link.column_id = col.id
           LEFT JOIN table_definition_link_projections projection ON projection.output_column_id = col.id
           WHERE col.table_definition_id = $1 AND col.child_link_column_id IS NULL"#,
    )
    .bind(table_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;

    rows.iter()
        .map(|row| {
            Ok((
                row.try_get("canonical_display_name")?,
                CarryColumn {
                    id: row.try_get("id")?,
                    field_type: read_field_type(row, "field_type")?,
                    form_writable: row.try_get("form_writable")?,
                    linked_table_id: row.try_get("linked_table_id")?,
                },
            ))
        })
        .collect::<Result<_, sqlx::Error>>()
        .map_err(crate::error::internal)
}

fn column<'a>(columns: &'a CarryColumns, name: &str) -> Result<&'a CarryColumn, Status> {
    columns.get(&canonical_alias(name)).ok_or_else(|| {
        crate::i18n::status_args(
            Code::InvalidArgument,
            "server-carry-unknown-column",
            &[("column", name.to_owned())],
        )
    })
}

fn invalid_link(name: &str) -> Status {
    crate::i18n::status_args(
        Code::InvalidArgument,
        "server-carry-invalid-link",
        &[("column", name.to_owned())],
    )
}

pub(crate) fn invalid_rules(detail: String) -> Status {
    crate::i18n::status_args(
        Code::InvalidArgument,
        "server-carry-invalid-rules",
        &[("detail", detail)],
    )
}

async fn resolve_rules(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    profile_name: &str,
    transfers: &[CarryTransfer],
) -> Result<HashSet<StoredRule>, Status> {
    carry::validate(transfers).map_err(invalid_rules)?;

    let mut rules = HashSet::new();
    if !transfers.is_empty() {
        let current_columns = load_columns(tx, table_id).await?;
        let mut destinations = HashSet::new();
        for transfer in transfers {
            let destination_columns;
            let (destination, link_id, target_columns) = match &transfer.destination {
                CarryDestination::This => ("this", None, &current_columns),
                CarryDestination::Child { table, link_column } => {
                    let child = resolve_visible_table(&mut **tx, profile_name, table)
                        .await
                        .map_err(|status| {
                            if status.code() == Code::NotFound {
                                crate::i18n::status_args(
                                    Code::InvalidArgument,
                                    "server-carry-unknown-table",
                                    &[("table", table.clone())],
                                )
                            } else {
                                status
                            }
                        })?;
                    destination_columns = load_columns(tx, child.table_definition_id).await?;
                    let link = column(&destination_columns, link_column)?;
                    if link.linked_table_id != Some(table_id) {
                        return Err(invalid_link(link_column));
                    }
                    ("child", Some(link.id), &destination_columns)
                }
                CarryDestination::Parent { link_column } => {
                    let link = column(&current_columns, link_column)?;
                    let parent_id = link.linked_table_id.ok_or_else(|| invalid_link(link_column))?;
                    destination_columns = load_columns(tx, parent_id).await?;
                    ("parent", Some(link.id), &destination_columns)
                }
            };
            if !destinations.insert((destination, link_id)) {
                return Err(crate::i18n::status(
                    Code::InvalidArgument,
                    "server-carry-duplicate-destination",
                ));
            }
            let mut targets = HashSet::new();
            for (name, rule) in &transfer.fields {
                let target = column(target_columns, name)?;
                let kind = rule.kind();
                if !targets.insert(target.id) || !target.form_writable || !kind.fits(&target.field_type) {
                    return Err(crate::i18n::status_args(
                        Code::InvalidArgument,
                        "server-carry-invalid-target",
                        &[("column", name.clone()), ("rule", kind.as_str().to_owned())],
                    ));
                }
                let source = rule
                    .source()
                    .map(|name| column(&current_columns, name).map(|column| column.id))
                    .transpose()?;
                rules.insert(StoredRule {
                    destination: destination.to_owned(),
                    link_column_id: link_id,
                    target_column_id: target.id,
                    rule: kind.as_str().to_owned(),
                    source_column_id: source,
                });
            }
        }
    }
    Ok(rules)
}

pub(crate) async fn replace(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    profile_name: &str,
    transfers: &[CarryTransfer],
) -> Result<bool, Status> {
    let rules = resolve_rules(tx, table_id, profile_name, transfers).await?;
    let old_rules = sqlx::query_as::<_, StoredRule>(
        r#"SELECT destination, link_column_id, target_column_id, rule, source_column_id
           FROM table_definition_carry_rules WHERE table_definition_id = $1"#,
    )
    .bind(table_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if old_rules.len() == rules.len() && old_rules.iter().all(|rule| rules.contains(rule)) {
        return Ok(false);
    }

    sqlx::query("DELETE FROM table_definition_carry_rules WHERE table_definition_id = $1")
        .bind(table_id)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    for rule in rules {
        sqlx::query(
            r#"INSERT INTO table_definition_carry_rules
                   (table_definition_id, destination, link_column_id, target_column_id, rule, source_column_id)
               VALUES ($1, $2, $3, $4, $5, $6)"#,
        )
        .bind(table_id)
        .bind(rule.destination)
        .bind(rule.link_column_id)
        .bind(rule.target_column_id)
        .bind(rule.rule)
        .bind(rule.source_column_id)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    }
    Ok(true)
}

pub(crate) async fn replace_mine(
    tx: &mut Transaction<'_, Postgres>,
    user_id: Uuid,
    table_id: i64,
    profile_name: &str,
    transfers: &[CarryTransfer],
) -> Result<(), Status> {
    let rules = resolve_rules(tx, table_id, profile_name, transfers).await?;
    let set_id: i64 = sqlx::query_scalar(
        r#"INSERT INTO user_carry_rule_sets (user_id, table_definition_id) VALUES ($1, $2)
           ON CONFLICT (user_id, table_definition_id) DO UPDATE SET user_id = EXCLUDED.user_id
           RETURNING id"#,
    )
    .bind(user_id)
    .bind(table_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    sqlx::query("DELETE FROM user_carry_rules WHERE set_id = $1")
        .bind(set_id)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    for rule in rules {
        sqlx::query(
            r#"INSERT INTO user_carry_rules
                   (set_id, seen_default, destination, link_column_id, target_column_id, rule, source_column_id)
               VALUES ($1, FALSE, $2, $3, $4, $5, $6)"#,
        )
        .bind(set_id)
        .bind(rule.destination)
        .bind(rule.link_column_id)
        .bind(rule.target_column_id)
        .bind(rule.rule)
        .bind(rule.source_column_id)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    }
    sqlx::query(
        r#"INSERT INTO user_carry_rules
               (set_id, seen_default, destination, link_column_id, target_column_id, rule, source_column_id)
           SELECT $1, TRUE, destination, link_column_id, target_column_id, rule, source_column_id
           FROM table_definition_carry_rules WHERE table_definition_id = $2"#,
    )
    .bind(set_id)
    .bind(table_id)
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}

pub(crate) async fn reset_mine(
    executor: impl PgExecutor<'_>,
    user_id: Uuid,
    table_id: i64,
) -> Result<(), Status> {
    sqlx::query("DELETE FROM user_carry_rule_sets WHERE user_id = $1 AND table_definition_id = $2")
        .bind(user_id)
        .bind(table_id)
        .execute(executor)
        .await
        .map_err(crate::error::internal)?;
    Ok(())
}
