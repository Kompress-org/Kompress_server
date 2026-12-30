//! Per-table client-side UI helper configuration (Data Menu items).
//!
//! Stored in `table_definitions.ui_helper`; `{}` is empty. Column references
//! are stored by physical column name so column renames keep items valid, and
//! translated to/from public display aliases at API and blueprint boundaries.

use std::collections::{HashMap, HashSet};

use common::alias::canonical_alias;
pub use common::ui_helper::{TableUiHelperConfig, UiHelperDataMenuItem};
use sqlx::{PgConnection, PgExecutor, Postgres, Transaction};
use tonic::Status;

use crate::catalog::shared::column_mapping::load_table_column_mappings;

fn read_ui_helper(value: serde_json::Value) -> Result<TableUiHelperConfig, Status> {
    serde_json::from_value(value).map_err(|error| {
        crate::error::internal(format!("Failed to parse table UI helper config: {error}"))
    })
}

pub async fn load_table_ui_helper_raw(
    executor: impl PgExecutor<'_>,
    table_definition_id: i64,
) -> Result<TableUiHelperConfig, Status> {
    let value: serde_json::Value =
        sqlx::query_scalar("SELECT ui_helper FROM table_definitions WHERE id = $1")
            .bind(table_definition_id)
            .fetch_optional(executor)
            .await
            .map_err(crate::error::internal)?
            .unwrap_or_else(|| serde_json::json!({}));
    read_ui_helper(value)
}

async fn load_link_targets(
    executor: impl PgExecutor<'_>,
    table_ids: &[i64],
) -> Result<HashMap<(i64, String), i64>, Status> {
    if table_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows: Vec<(i64, String, i64)> = sqlx::query_as(
        "SELECT link.source_table_id, col.physical_name, link.linked_table_id
         FROM table_definition_links link
         JOIN table_definition_columns col ON col.id = link.column_id
         WHERE link.source_table_id = ANY($1::bigint[])",
    )
    .bind(table_ids)
    .fetch_all(executor)
    .await
    .map_err(crate::error::internal)?;
    Ok(rows
        .into_iter()
        .map(|(source_id, physical, target_id)| ((source_id, physical), target_id))
        .collect())
}

async fn load_physical_to_display(
    executor: impl PgExecutor<'_>,
    table_ids: &[i64],
) -> Result<HashMap<(i64, String), String>, Status> {
    if table_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows: Vec<(i64, String, String)> = sqlx::query_as(
        "SELECT table_definition_id, physical_name, display_name
         FROM table_definition_columns
         WHERE table_definition_id = ANY($1::bigint[]) AND child_link_column_id IS NULL",
    )
    .bind(table_ids)
    .fetch_all(executor)
    .await
    .map_err(crate::error::internal)?;
    Ok(rows
        .into_iter()
        .map(|(table_id, physical, display)| ((table_id, physical), display))
        .collect())
}

fn resolve_public_items(
    table_id: i64,
    physical: TableUiHelperConfig,
    link_targets: &HashMap<(i64, String), i64>,
    names: &HashMap<(i64, String), String>,
) -> TableUiHelperConfig {
    let data_menu = physical
        .data_menu
        .into_iter()
        .filter_map(|item| match item {
            UiHelperDataMenuItem::LinkedColumn {
                link_column,
                source_column,
                label,
            } => {
                let target_id = *link_targets.get(&(table_id, link_column.clone()))?;
                let link_display = names.get(&(table_id, link_column))?;
                let source_display = names.get(&(target_id, source_column))?;
                Some(UiHelperDataMenuItem::LinkedColumn {
                    link_column: link_display.clone(),
                    source_column: source_display.clone(),
                    label,
                })
            }
            UiHelperDataMenuItem::Column { column, label } => {
                let col_display = names.get(&(table_id, column))?;
                Some(UiHelperDataMenuItem::Column {
                    column: col_display.clone(),
                    label,
                })
            }
        })
        .collect();
    TableUiHelperConfig { data_menu }.normalized()
}

async fn load_table_ui_helpers_public_conn(
    conn: &mut PgConnection,
    table_ids: &[i64],
) -> Result<HashMap<i64, TableUiHelperConfig>, Status> {
    if table_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows: Vec<(i64, serde_json::Value)> = sqlx::query_as(
        "SELECT id, ui_helper
         FROM table_definitions
         WHERE id = ANY($1::bigint[]) AND deleted = FALSE AND ui_helper <> '{}'::JSONB",
    )
    .bind(table_ids)
    .fetch_all(&mut *conn)
    .await
    .map_err(crate::error::internal)?;
    if rows.is_empty() {
        return Ok(HashMap::new());
    }

    let mut parsed = Vec::with_capacity(rows.len());
    let mut configured_ids = Vec::with_capacity(rows.len());
    for (table_id, raw) in rows {
        let config = read_ui_helper(raw)?;
        if !config.is_default() {
            configured_ids.push(table_id);
            parsed.push((table_id, config));
        }
    }
    if configured_ids.is_empty() {
        return Ok(HashMap::new());
    }

    let link_targets = load_link_targets(&mut *conn, &configured_ids).await?;
    let mut all_table_ids: HashSet<i64> = configured_ids.iter().copied().collect();
    all_table_ids.extend(link_targets.values().copied());
    let all_ids: Vec<i64> = all_table_ids.into_iter().collect();
    let names = load_physical_to_display(&mut *conn, &all_ids).await?;

    let mut out = HashMap::with_capacity(parsed.len());
    for (table_id, physical) in parsed {
        let public = resolve_public_items(table_id, physical, &link_targets, &names);
        if !public.is_default() {
            out.insert(table_id, public);
        }
    }
    Ok(out)
}

/// Batch-loads non-default UI helper configs for `table_ids` and translates
/// their physical column references into public display aliases.
pub(crate) async fn load_table_ui_helpers_public(
    pool: &sqlx::PgPool,
    table_ids: &[i64],
) -> Result<HashMap<i64, TableUiHelperConfig>, Status> {
    if table_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let mut conn = pool.acquire().await.map_err(crate::error::internal)?;
    load_table_ui_helpers_public_conn(&mut conn, table_ids).await
}

/// Loads one table's UI helper inside a transaction and translates it to public display aliases.
pub(crate) async fn load_table_ui_helper_public_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
) -> Result<TableUiHelperConfig, Status> {
    Ok(load_table_ui_helpers_public_conn(tx, &[table_definition_id])
        .await?
        .remove(&table_definition_id)
        .unwrap_or_default())
}

async fn store_ui_helper(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    config: &TableUiHelperConfig,
) -> Result<(), Status> {
    if load_table_ui_helper_raw(&mut **tx, table_definition_id).await? == *config {
        return Ok(());
    }
    let json = serde_json::to_value(config).map_err(|error| {
        crate::error::internal(format!("Failed to serialize table UI helper config: {error}"))
    })?;
    sqlx::query("UPDATE table_definitions SET ui_helper = $2 WHERE id = $1")
        .bind(table_definition_id)
        .bind(json)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    Ok(())
}

/// Validates and stores a public-alias UI helper config during blueprint import.
pub(crate) async fn restore_ui_helper_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    config: &TableUiHelperConfig,
) -> Result<(), Status> {
    config
        .validate_invariants()
        .map_err(Status::invalid_argument)?;
    if config.is_default() {
        return Ok(());
    }

    let own_mappings = load_table_column_mappings(&mut **tx, table_definition_id, &[])
        .await
        .map_err(crate::error::internal)?;
    let own_by_canonical: HashMap<String, String> = own_mappings
        .iter()
        .map(|col| (canonical_alias(&col.display_name), col.physical_name.clone()))
        .collect();
    let link_targets = load_link_targets(&mut **tx, &[table_definition_id]).await?;
    let mut target_columns_cache: HashMap<i64, HashMap<String, String>> = HashMap::new();

    let mut physical_items = Vec::with_capacity(config.data_menu.len());
    for item in &config.data_menu {
        match item {
            UiHelperDataMenuItem::LinkedColumn {
                link_column,
                source_column,
                label,
            } => {
                let link_physical = own_by_canonical
                    .get(&canonical_alias(link_column))
                    .cloned()
                    .ok_or_else(|| {
                        Status::invalid_argument(format!(
                            "Unknown ui_helper link_column '{link_column}'"
                        ))
                    })?;
                let target_id = *link_targets
                    .get(&(table_definition_id, link_physical.clone()))
                    .ok_or_else(|| {
                        Status::invalid_argument(format!(
                            "ui_helper link_column '{link_column}' is not a link column"
                        ))
                    })?;
                if !target_columns_cache.contains_key(&target_id) {
                    let cols = load_table_column_mappings(&mut **tx, target_id, &[])
                        .await
                        .map_err(crate::error::internal)?;
                    target_columns_cache.insert(
                        target_id,
                        cols.into_iter()
                            .map(|col| (canonical_alias(&col.display_name), col.physical_name))
                            .collect(),
                    );
                }
                let source_physical = target_columns_cache[&target_id]
                    .get(&canonical_alias(source_column))
                    .cloned()
                    .ok_or_else(|| {
                        Status::invalid_argument(format!(
                            "Unknown ui_helper source_column '{source_column}' on link '{link_column}'"
                        ))
                    })?;
                physical_items.push(UiHelperDataMenuItem::LinkedColumn {
                    link_column: link_physical,
                    source_column: source_physical,
                    label: label.clone(),
                });
            }
            UiHelperDataMenuItem::Column { column, label } => {
                let col_physical = own_by_canonical
                    .get(&canonical_alias(column))
                    .cloned()
                    .ok_or_else(|| {
                        Status::invalid_argument(format!("Unknown ui_helper column '{column}'"))
                    })?;
                physical_items.push(UiHelperDataMenuItem::Column {
                    column: col_physical,
                    label: label.clone(),
                });
            }
        }
    }

    let stored = TableUiHelperConfig {
        data_menu: physical_items,
    }
    .normalized();
    store_ui_helper(tx, table_definition_id, &stored).await
}

pub(crate) async fn copy_ui_helpers(
    tx: &mut Transaction<'_, Postgres>,
    table_id_map: &HashMap<i64, i64>,
) -> Result<(), Status> {
    if table_id_map.is_empty() {
        return Ok(());
    }
    let (source_ids, target_ids): (Vec<i64>, Vec<i64>) =
        table_id_map.iter().map(|(&s, &t)| (s, t)).unzip();
    sqlx::query(
        "UPDATE table_definitions AS dst
         SET ui_helper = src.ui_helper
         FROM unnest($1::bigint[], $2::bigint[]) AS mapping(source_id, target_id)
         JOIN table_definitions AS src ON src.id = mapping.source_id
         WHERE dst.id = mapping.target_id
           AND src.ui_helper <> '{}'::JSONB
           AND dst.ui_helper IS DISTINCT FROM src.ui_helper",
    )
    .bind(&source_ids)
    .bind(&target_ids)
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}

fn retain_without_target_columns(
    config: &mut TableUiHelperConfig,
    link_columns_to_target: &HashSet<String>,
    removed_target_columns: &HashSet<&str>,
) -> bool {
    let before = config.data_menu.len();
    config.data_menu.retain(|item| match item {
        UiHelperDataMenuItem::LinkedColumn {
            link_column,
            source_column,
            ..
        } => {
            !(link_columns_to_target.contains(link_column)
                && removed_target_columns.contains(source_column.as_str()))
        }
        UiHelperDataMenuItem::Column { .. } => true,
    });
    config.data_menu.len() != before
}

pub(crate) async fn column_in_use(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    physical: &str,
) -> Result<bool, Status> {
    let own = load_table_ui_helper_raw(&mut **tx, table).await?;
    if own.data_menu.iter().any(|item| match item {
        UiHelperDataMenuItem::LinkedColumn { link_column, .. } => link_column == physical,
        UiHelperDataMenuItem::Column { column, .. } => column == physical,
    }) {
        return Ok(true);
    }
    let incoming = sqlx::query_as::<_, (String, serde_json::Value)>(
        "SELECT col.physical_name, source.ui_helper FROM table_definition_links link
         JOIN table_definition_columns col ON col.id = link.column_id
         JOIN table_definitions source ON source.id = link.source_table_id
         WHERE link.linked_table_id = $1 AND source.ui_helper <> '{}'::jsonb",
    ).bind(table).fetch_all(&mut **tx).await.map_err(crate::error::database)?;
    for (link, raw) in incoming {
        if retain_without_target_columns(&mut read_ui_helper(raw)?, &HashSet::from([link]), &HashSet::from([physical])) {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) async fn prune_removed_columns(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    removed_physical: &[String],
) -> Result<(), Status> {
    if removed_physical.is_empty() {
        return Ok(());
    }
    let removed: HashSet<&str> = removed_physical.iter().map(String::as_str).collect();
    let mut config = load_table_ui_helper_raw(&mut **tx, table_definition_id).await?;
    let before = config.data_menu.len();
    config.data_menu.retain(|item| match item {
        UiHelperDataMenuItem::LinkedColumn { link_column, .. } => {
            !removed.contains(link_column.as_str())
        }
        UiHelperDataMenuItem::Column { column, .. } => !removed.contains(column.as_str()),
    });
    if config.data_menu.len() != before {
        store_ui_helper(tx, table_definition_id, &config).await?;
    }

    let incoming: Vec<(i64, String, serde_json::Value)> = sqlx::query_as(
        "SELECT link.source_table_id, col.physical_name, td.ui_helper
         FROM table_definition_links link
         JOIN table_definition_columns col ON col.id = link.column_id
         JOIN table_definitions td ON td.id = link.source_table_id
         WHERE link.linked_table_id = $1
           AND td.deleted = FALSE
           AND td.ui_helper <> '{}'::JSONB",
    )
    .bind(table_definition_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;

    let mut by_source: HashMap<i64, (HashSet<String>, serde_json::Value)> = HashMap::new();
    for (source_table_id, link_physical, raw_ui_helper) in incoming {
        by_source
            .entry(source_table_id)
            .or_insert_with(|| (HashSet::new(), raw_ui_helper))
            .0
            .insert(link_physical);
    }
    for (source_table_id, (link_cols, raw_ui_helper)) in by_source {
        let mut source_config = read_ui_helper(raw_ui_helper)?;
        if retain_without_target_columns(&mut source_config, &link_cols, &removed) {
            store_ui_helper(tx, source_table_id, &source_config).await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_physical_names_to_public_aliases_and_skips_missing() {
        let physical = TableUiHelperConfig {
            data_menu: vec![
                UiHelperDataMenuItem::LinkedColumn {
                    link_column: "col_2".into(),
                    source_column: "col_0".into(),
                    label: Some("Dátum karty".into()),
                },
                UiHelperDataMenuItem::LinkedColumn {
                    link_column: "col_2".into(),
                    source_column: "col_99".into(),
                    label: None,
                },
                UiHelperDataMenuItem::Column {
                    column: "col_5".into(),
                    label: None,
                },
            ],
        };
        let link_targets = HashMap::from([((10, "col_2".to_owned()), 20)]);
        let names = HashMap::from([
            ((10, "col_2".to_owned()), "C.Karty".to_owned()),
            ((10, "col_5".to_owned()), "Stav".to_owned()),
            ((20, "col_0".to_owned()), "Datum".to_owned()),
        ]);
        let public = resolve_public_items(10, physical, &link_targets, &names);
        assert_eq!(
            public.data_menu,
            vec![
                UiHelperDataMenuItem::LinkedColumn {
                    link_column: "C.Karty".into(),
                    source_column: "Datum".into(),
                    label: Some("Dátum karty".into()),
                },
                UiHelperDataMenuItem::Column {
                    column: "Stav".into(),
                    label: None,
                },
            ]
        );
    }

    #[test]
    fn prunes_removed_source_columns_for_matching_incoming_links() {
        let mut config = TableUiHelperConfig {
            data_menu: vec![
                UiHelperDataMenuItem::LinkedColumn {
                    link_column: "col_2".into(),
                    source_column: "col_0".into(),
                    label: Some("Dátum karty".into()),
                },
                UiHelperDataMenuItem::LinkedColumn {
                    link_column: "col_2".into(),
                    source_column: "col_1".into(),
                    label: Some("Na sklade".into()),
                },
                UiHelperDataMenuItem::LinkedColumn {
                    link_column: "col_9".into(),
                    source_column: "col_0".into(),
                    label: None,
                },
            ],
        };
        let links_to_target = HashSet::from(["col_2".to_owned()]);
        let removed = HashSet::from(["col_0"]);
        assert!(retain_without_target_columns(&mut config, &links_to_target, &removed));
        assert_eq!(config.data_menu.len(), 2);
        assert!(matches!(
            &config.data_menu[0],
            UiHelperDataMenuItem::LinkedColumn { link_column, source_column, .. }
            if link_column == "col_2" && source_column == "col_1"
        ));
        assert!(matches!(
            &config.data_menu[1],
            UiHelperDataMenuItem::LinkedColumn { link_column, source_column, .. }
            if link_column == "col_9" && source_column == "col_0"
        ));
    }
}
