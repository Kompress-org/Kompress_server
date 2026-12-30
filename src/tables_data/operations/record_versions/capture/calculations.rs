//! Keep the formula, its settled output and the members providing its inputs.
//! The history reader does not rerun Steel or consult the script catalogue.
use std::collections::{BTreeSet, HashMap};

use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use super::{Row, Table, Traversal, wire};
use crate::capabilities::ColumnVisibility;
use crate::catalog::shared::{
    column_mapping::TableColumnMapping,
    table_resolution::{ResolvedTable, resolve_visible_table},
    table_source,
};
use crate::error::{data_loss, database};
use crate::script_support::naming::ScriptNaming;
use crate::table_script::{
    dependencies::{DependencyKind, ScriptDependencyContext},
    derived::decode_dependency,
};

enum Input {
    Local,
    Linked(i64),
    Related {
        table: i64,
        query: String,
        required: BTreeSet<i64>,
    },
}

pub(super) struct Calculation {
    key: i64,
    column: String,
    formula: String,
    inputs: Vec<Input>,
}

impl Calculation {
    pub async fn load(
        tx: &mut Transaction<'_, Postgres>,
        table: &ResolvedTable,
        columns: &[TableColumnMapping],
        visibility: &ColumnVisibility,
        exclusions: &BTreeSet<i64>,
    ) -> Result<Vec<Self>, Status> {
        let id = table.table_definition_id;
        let scripts = sqlx::query_as::<_, (i64, String, String)>(
            "SELECT id, target_column, script FROM table_scripts WHERE table_definitions_id = $1 ORDER BY id",
        )
        .bind(id)
        .fetch_all(&mut **tx)
        .await
        .map_err(database)?;
        if scripts.is_empty() {
            return Ok(Vec::new());
        }
        let naming = ScriptNaming::load(tx, table.schema_id, id).await?;
        let mut result = Vec::new();
        for (script, output, formula) in scripts {
            let column = columns
                .iter()
                .find(|c| c.physical_name == output)
                .ok_or_else(|| data_loss("Missing calculation output column"))?;
            if !visibility.is_visible(&column.display_name) {
                continue;
            }
            let dependencies = sqlx::query_as::<_, (DependencyKind, serde_json::Value, Option<i64>, i64, String)>(
                "SELECT d.dependency_type, d.context_info, d.link_column_id, d.target_table_id, t.table_name
                 FROM script_dependencies d JOIN active_table_definitions t ON t.id = d.target_table_id
                 WHERE d.script_id = $1 ORDER BY d.id",
            )
            .bind(script)
            .fetch_all(&mut **tx)
            .await
            .map_err(database)?;
            let mut inputs = Vec::new();
            for (kind, context, link, target, name) in dependencies {
                if exclusions.contains(&target) {
                    continue;
                }
                match decode_dependency(kind, context)? {
                    ScriptDependencyContext::ColumnAccess { .. } => {
                        inputs.push(link.map(Input::Linked).unwrap_or(Input::Local));
                    }
                    // Ledger effects are edges to the rows actually posted to,
                    // not values read by the script. See Table::postings.
                    ScriptDependencyContext::LedgerEffect { .. } => {}
                    ScriptDependencyContext::RelatedAggregate { path, .. } => {
                        let mut sources = HashMap::new();
                        let mut table_ids = HashMap::new();
                        let mut excluded = false;
                        for table_name in std::iter::once(&table.table_name)
                            .chain(path.iter().map(|hop| &hop.to_table))
                        {
                            if sources.contains_key(table_name) {
                                continue;
                            }
                            let resolved =
                                resolve_visible_table(&mut **tx, &table.schema_name, table_name)
                                    .await?;
                            if exclusions.contains(&resolved.table_definition_id) {
                                excluded = true;
                                break;
                            }
                            if table_name == &name && resolved.table_definition_id != target {
                                return Err(data_loss("Aggregate target table has changed"));
                            }
                            let source =
                                table_source::load(&mut **tx, resolved.table_definition_id).await?;
                            table_ids.insert(table_name.clone(), resolved.table_definition_id);
                            sources.insert(table_name.clone(), source.read_sql());
                        }
                        if excluded {
                            continue;
                        }
                        // Request ids from Steel's own DISTINCT join, including
                        // rows with null amounts that can make a sum incomplete.
                        let sql = crate::steel::snapshot::reachable_rows_sql(
                            &table.schema_name,
                            &table.table_name,
                            &name,
                            &path,
                            None,
                            None,
                            &sources,
                        )?;
                        inputs.push(Input::Related {
                            table: target,
                            query: format!("{sql} ORDER BY 1"),
                            required: table_ids.into_values().collect(),
                        });
                    }
                }
            }
            result.push(Self {
                key: column.id,
                column: column.display_name.clone(),
                formula: naming.to_alias(&formula)?,
                inputs,
            });
        }
        Ok(result)
    }
}

impl Table {
    pub fn calculations(
        &self,
        index: u32,
        links: &HashMap<i64, u32>,
    ) -> Vec<wire::VersionCalculation> {
        self.scripts.iter().map(|script| {
            let contributors = script.inputs.iter().filter_map(|input| match input {
                Input::Local => Some(index),
                Input::Linked(column) => links.get(column).copied(),
                Input::Related { .. } => None,
            }).collect::<BTreeSet<_>>();
            wire::VersionCalculation {
                key: Some(script.key),
                column: script.column.clone(),
                formula: script.formula.clone(),
                contributor_indices: contributors.into_iter().collect(),
            }
        }).collect()
    }

    // Only after discovery do we know whether the entire path belongs to
    // this snapshot. Never add a table just to explain an aggregate.
    pub async fn related(
        &self,
        conn: &mut PgConnection,
        traversal: &mut Traversal,
        included: &BTreeSet<i64>,
        index: u32,
        member: &wire::VersionMember,
    ) -> Result<(), Status> {
        for (script, calculation) in self.scripts.iter().zip(&member.calculations) {
            let mut contributors = BTreeSet::new();
            for input in &script.inputs {
                let Input::Related { table, query, required } = input else { continue };
                if !required.is_subset(included) { continue }
                let ids = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(query.as_str()))
                    .bind(member.row_id).fetch_all(&mut *conn).await.map_err(database)?;
                for id in ids {
                    let row = Row { table: *table, id };
                    let ordinal = traversal.indices.get(&(row, None))
                        .ok_or_else(|| data_loss("Missing historical aggregate contributor"))?;
                    if !calculation.contributor_indices.contains(ordinal) {
                        contributors.insert(*ordinal);
                    }
                }
            }
            if !contributors.is_empty() {
                traversal.supplements.entry(index).or_default().calculations.push(wire::VersionCalculation {
                    key: calculation.key,
                    contributor_indices: contributors.into_iter().collect(),
                    ..Default::default()
                });
            }
        }
        Ok(())
    }
}
