//! Recomputes script-derived columns on rows whose ledger columns changed.
//!
//! Ledger postings and script ledger effects update target rows' ledger columns
//! directly. Any `table_scripts` on a target table that read those ledger
//! columns are evaluated once per touched target row after all ledger postings
//! of the source write finish, inside the same transaction.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use common::blueprint::ScriptEnforcement;
use common::field_type::FieldType;
use common::steel::presence::DerivationDecision;
use sqlx::{Arguments, Postgres, Transaction, postgres::PgArguments};
use tonic::Status;

use super::TouchedTarget;
use crate::tables_data::operations::owned_history;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::column_mapping::load_table_column_mappings;
use crate::catalog::shared::row_data::{RowReader, read_stored_row, stored_row_select};
use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::catalog::shared::table_source;
use crate::column_types::storage::Storage;
use crate::steel::builtins::functions::ScriptLedgerEffects;
use crate::steel::execution;
use crate::steel::snapshot::{LinkedInputs, prepare_script_context};
use crate::table_script::derived::DerivedModel;
use crate::tables_data::operations::cell_binding::{BoundColumn, bind_cell};
use crate::tables_data::operations::computed_value::{
    ComparedValueSource, request_value, values_match,
};
use crate::tables_data::operations::value_overrides;

struct TargetScript {
    id: i64,
    target_column: String,
    script: String,
    enforcement: ScriptEnforcement,
}

/// Re-evaluates all script-computed columns on every target row in `touched`.
/// Tables with no `table_scripts` are skipped in a single check.
pub(crate) async fn recompute_targets(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    touched: &BTreeSet<TouchedTarget>,
) -> Result<(), Status> {
    if touched.is_empty() {
        return Ok(());
    }
    recompute(tx, profile_name, touched, ScriptSource::Stored).await?;
    for table in touched.iter().map(|&(table, _)| table).collect::<BTreeSet<_>>() {
        let source = table_source::load(&mut **tx, table).await?;
        for &(_, id) in touched.range((table, i64::MIN)..=(table, i64::MAX)) {
            crate::tables_data::operations::after_refresh(tx, &source, table, id, None).await?;
        }
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq)]
enum ScriptSource {
    Stored,
    Projected,
}

#[derive(Default)]
struct Recomputed {
    changed: BTreeSet<TouchedTarget>,
    /// What each script of a row asks its ledgers for, in projected mode only.
    effects: BTreeMap<TouchedTarget, Vec<(i64, ScriptLedgerEffects)>>,
}

/// Also reads linked values as they are now, and posts to ledgers like a save of these
/// rows would. Returns the rows that changed.
pub(crate) async fn recompute_scripts(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    touched: &BTreeSet<TouchedTarget>,
) -> Result<BTreeSet<TouchedTarget>, Status> {
    let Recomputed { changed, effects } =
        recompute(tx, profile_name, touched, ScriptSource::Projected).await?;
    let mut targets = BTreeSet::new();
    for table_id in effects.keys().map(|(table_id, _)| *table_id).collect::<BTreeSet<_>>() {
        let postings = super::posting::load(&mut **tx, table_id).await?;
        let scripts_post: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM table_scripts s JOIN script_dependencies d ON d.script_id = s.id
                            WHERE s.table_definitions_id = $1 AND d.dependency_type = 'quantity_effect')",
        )
        .bind(table_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if postings.is_empty() && !scripts_post {
            continue;
        }
        let source = table_source::load(&mut **tx, table_id).await?;
        let reader = RowReader::new(tx, &source, table_id).await?;
        for (target, effects) in effects.range((table_id, i64::MIN)..=(table_id, i64::MAX)) {
            // A script can post something else while its own result stays the same.
            if !scripts_post && !changed.contains(target) {
                continue;
            }
            let (row, revision) = reader.read(tx, target.1).await?;
            super::reconcile_row(
                tx, profile_name, table_id, target.1, revision, &row, effects, &postings, &mut targets,
            )
            .await?;
        }
    }
    recompute_targets(tx, profile_name, &targets).await?;
    Ok(changed)
}

async fn recompute(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    touched: &BTreeSet<TouchedTarget>,
    input: ScriptSource,
) -> Result<Recomputed, Status> {
    let mut result = Recomputed::default();
    let mut by_table = BTreeMap::<i64, Vec<i64>>::new();
    for &(table_id, row_id) in touched {
        by_table.entry(table_id).or_default().push(row_id);
    }
    for (table_id, row_ids) in by_table {
        recompute_table_rows(tx, profile_name, table_id, &row_ids, input, &mut result).await?;
    }
    Ok(result)
}

async fn recompute_table_rows(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_id: i64,
    row_ids: &[i64],
    input: ScriptSource,
    result: &mut Recomputed,
) -> Result<(), Status> {
    let scripts = sqlx::query!(
        r#"SELECT script.id, target_column.physical_name AS target_column, script.script,
                  script.enforcement
           FROM table_scripts script
           JOIN table_definition_columns target_column
             ON target_column.table_definition_id = script.table_definitions_id
            AND target_column.physical_name = script.target_column
           WHERE script.table_definitions_id = $1"#,
        table_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to fetch target scripts: {error}")))?;
    let mut scripts = scripts.into_iter().map(|row| {
        Ok(TargetScript {
            id: row.id,
            target_column: row.target_column,
            script: row.script,
            enforcement: ScriptEnforcement::try_from(row.enforcement).map_err(crate::error::internal)?,
        })
    }).collect::<Result<Vec<_>, Status>>()?;
    if scripts.is_empty() {
        return Ok(());
    }

    let crate::catalog::repo::tables::QualifiedName {
        table_name,
        schema_name: storage_schema_name,
    } = crate::catalog::repo::tables::qualified_name_by_id(&mut **tx, table_id)
        .await
        .and_then(crate::catalog::repo::required)
        .map_err(|error| {
            crate::error::internal(format!("Failed to load target table metadata: {error}"))
        })?;
    let source = table_source::load(&mut **tx, table_id).await?;
    let mut column_mappings = load_table_column_mappings(&mut **tx, table_id, &[])
        .await
        .map_err(crate::error::internal)?;

    if input == ScriptSource::Stored {
        let virtual_columns = crate::catalog::shared::link_paths::virtual_columns(tx, table_id).await?;
        column_mappings.retain(|column| !virtual_columns.contains(&column.physical_name));
    }
    let derived_model = DerivedModel::load(tx, table_id).await?;
    let order = derived_model.ordered_outputs()?;
    scripts.sort_by_key(|script| {
        order
            .iter()
            .position(|output| output == &script.target_column)
    });

    let logical_types: HashMap<String, FieldType> = column_mappings
        .iter()
        .map(|column| (column.physical_name.clone(), column.field_type.clone()))
        .collect();
    // A ledger refresh writes directly, without the row writer's move guards.
    let owner = if scripts.iter().any(|script| {
        logical_types.get(&script.target_column).is_some_and(|ty| ty.link_target().is_some())
    }) {
        crate::catalog::repo::tables::lock_for_share(&mut **tx, table_id)
            .await
            .map_err(crate::error::internal)?;
        crate::table_definition::lifecycle_policy::load_table_lifecycle_policy(&mut **tx, table_id)
            .await?
            .owner_link_column
    } else {
        None
    };
    let storage_types: HashMap<String, Storage> = column_mappings
        .iter()
        .filter_map(|column| {
            Storage::of(&column.field_type)
                .map(|storage| (column.physical_name.clone(), storage))
        })
        .collect();
    let mappings_by_physical: HashMap<String, _> = column_mappings
        .iter()
        .map(|column| (column.physical_name.clone(), column))
        .collect();

    let mut required_columns: HashSet<String> = HashSet::from(["id".to_owned()]);
    for column in derived_model.row_columns() {
        if logical_types.contains_key(column) {
            required_columns.insert(column.to_owned());
        }
    }
    for script in &scripts {
        if logical_types.contains_key(&script.target_column) {
            required_columns.insert(script.target_column.clone());
        }
    }

    let (columns_clause, _) = stored_row_select(
        &mut **tx,
        table_id,
        &required_columns,
        &logical_types,
        &column_mappings,
        "current_source.",
    )
    .await?;
    let qualified_table = source.physical_relation();
    let scope = source.scope_predicate();
    let read_table = if input == ScriptSource::Projected && source.storage.is_none() {
        source.read_sql()
    } else {
        qualified_table.clone()
    };
    // A projected source can contain outer joins. Only lock the writable base row.
    let projected = read_table != qualified_table;
    let lock = if projected { "" } else { " FOR NO KEY UPDATE" };
    let select_sql = format!(
        "SELECT {columns_clause} FROM {read_table} current_source
         WHERE id = $1 AND deleted = FALSE AND {scope}{lock}",
    );

    let mut linked_inputs = LinkedInputs::default();
    let _ = profile_name;
    let has_overridable = scripts
        .iter()
        .any(|script| script.enforcement == ScriptEnforcement::Overridable);

    for &row_id in row_ids {
        if projected {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT id FROM {qualified_table} WHERE id = $1 AND NOT deleted FOR NO KEY UPDATE"
            )))
            .bind(row_id)
            .execute(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
        }
        let Some(stored_row) = sqlx::query(sqlx::AssertSqlSafe(select_sql.clone()))
            .bind(row_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to load ledger target row: {error}"))
            })?
        else {
            continue;
        };

        let mut row = read_stored_row(
            &stored_row,
            &required_columns,
            &logical_types,
            &column_mappings,
        )?;
        let mut updates = Vec::<(String, Cell)>::new();
        let mut changed_targets = Vec::<String>::new();
        let mut posted = Vec::with_capacity(scripts.len());
        let overridden = if has_overridable {
            value_overrides::overridden_columns(&mut **tx, table_id, row_id).await?
        } else {
            Vec::new()
        };

        for script in &scripts {
            let target_column = &script.target_column;
            let Some(&target_storage) = storage_types.get(target_column) else {
                continue;
            };
            let Some(&target_mapping) = mappings_by_physical.get(target_column) else {
                continue;
            };
            let decision = derived_model
                .decision(tx, table_id, target_column, &row, &mut linked_inputs)
                .await?;
            let computed = if decision == DerivationDecision::Empty {
                posted.push((script.id, ScriptLedgerEffects::default()));
                Cell::Empty
            } else {
                let script_context = prepare_script_context(
                    tx,
                    script.id,
                    &storage_schema_name,
                    &table_name,
                    Some(row_id),
                    &row,
                    &mut linked_inputs,
                )
                .await?;
                let script_result = execution::execute_script_with_reused_engine(
                    script.script.clone(),
                    script_context,
                )
                .await
                .map_err(|error| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-bd3109af328e",
                        &[
                            ("v0", target_mapping.display_name.clone()),
                            ("detail1", error.to_string()),
                        ],
                    )
                })?;
                let (mut script_output, effects) = script_result.into_values_and_ledger_effects();
                posted.push((script.id, effects));
                request_value(
                    target_storage,
                    target_mapping,
                    script_output
                        .pop()
                        .ok_or_else(|| crate::error::internal("Script returned no values"))?,
                )?
            };
            // An overridden value stays; only what the script expects changes.
            if script.enforcement == ScriptEnforcement::Overridable
                && overridden.contains(target_column)
            {
                let entry = value_overrides::ManualOverride::script(&computed).retained();
                value_overrides::persist(
                    &mut **tx, table_id, row_id, &[(target_column.clone(), Some(entry))], None,
                ).await?;
                continue;
            }
            let unchanged = match row.get(target_column) {
                Some(current) => values_match(
                    current,
                    &computed,
                    target_mapping,
                    ComparedValueSource::StoredRow,
                )?,
                None => false,
            };
            if !unchanged {
                changed_targets.push(target_column.clone());
            }
            row.insert(target_column.clone(), computed.clone());
            updates.push((target_column.clone(), computed));
        }

        if input == ScriptSource::Projected {
            result.effects.insert((table_id, row_id), posted);
        }

        // A recompute that changes nothing is not written, so a frozen row
        // only refuses derived values that really move.
        if updates.is_empty() || changed_targets.is_empty() {
            continue;
        }
        if owner.as_ref().is_some_and(|column| changed_targets.contains(column)) {
            return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-owner-refresh"));
        }
        crate::tables_data::row_locks::guard_row_mutation(
            tx,
            source.schema_id,
            table_id,
            row_id,
            &changed_targets,
            crate::tables_data::row_locks::RowMutationKind::Update,
        )
        .await?;

        owned_history::guard_projection(tx, table_id, row_id).await?;
        let mut params = PgArguments::default();
        let mut set_clauses = Vec::with_capacity(updates.len());
        for (index, (physical_column, cell)) in updates.into_iter().enumerate() {
            let target_storage = storage_types[&physical_column];
            let target_mapping = mappings_by_physical[&physical_column];
            let bound = BoundColumn {
                label: &target_mapping.display_name,
                storage: target_storage,
                mapping: Some(target_mapping),
            };
            bind_cell(&mut params, cell, &bound, "UTC")?;
            set_clauses.push(format!(
                "{} = ${}",
                quote_identifier(&physical_column),
                index + 1
            ));
        }
        let id_placeholder = set_clauses.len() + 1;
        params
            .add(row_id)
            .map_err(|error| crate::error::internal(format!("Failed to bind row id: {error}")))?;
        let update_sql = format!(
            "UPDATE {qualified_table} SET {} WHERE id = ${id_placeholder} AND {scope}",
            set_clauses.join(", "),
        );
        sqlx::query_with(sqlx::AssertSqlSafe(update_sql), params)
            .execute(&mut **tx)
            .await
            .map_err(|error| {
                crate::tables_data::row_locks::immutability_status(&error).unwrap_or_else(|| {
                    crate::error::internal(format!(
                        "Failed to update derived columns on ledger target row: {error}"
                    ))
                })
            })?;
        result.changed.insert((table_id, row_id));
    }

    Ok(())
}
