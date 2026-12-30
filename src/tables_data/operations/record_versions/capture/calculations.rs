//! Keep the formula, its settled output and the members providing its inputs.
//! The history reader does not rerun Steel or consult the script catalogue.
use std::collections::{BTreeSet, HashMap};

use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use super::{MAX_MEMBERS, Membership, Table, Traversal, wire};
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
        reverse_from: Vec<i64>,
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
                        let mut sql = crate::steel::snapshot::reachable_rows_sql(
                            &table.schema_name,
                            &table.table_name,
                            &name,
                            &path,
                            None,
                            None,
                            &sources,
                        )?;
                        // A formula can cross a reference and then walk
                        // backwards to other customers' orders. Restrict
                        // every reverse hop to members of this main group.
                        let mut reverse_from = Vec::new();
                        for (index, hop) in path.iter().enumerate() {
                            if hop.fk_source_table != hop.from_table {
                                let id = table_ids
                                    .get(&hop.from_table)
                                    .ok_or_else(|| data_loss("Unknown aggregate origin"))?;
                                reverse_from.push(*id);
                                let arg = reverse_from.len() + 2;
                                sql.push_str(&format!(" AND t{index}.id = ANY(${arg}::bigint[])"));
                            }
                        }
                        inputs.push(Input::Related {
                            table: target,
                            query: format!("{sql} ORDER BY 1 LIMIT $2"),
                            reverse_from,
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
    pub async fn calculations(
        &self,
        conn: &mut PgConnection,
        traversal: &mut Traversal,
        index: u32,
        row: i64,
        links: &HashMap<i64, u32>,
        membership: Membership,
    ) -> Result<Vec<wire::VersionCalculation>, Status> {
        let mut results = Vec::new();
        for script in &self.scripts {
            let mut contributors = BTreeSet::new();
            for input in &script.inputs {
                match input {
                    Input::Local => {
                        contributors.insert(index);
                    }
                    Input::Linked(column) => {
                        if let Some(&member) = links.get(column) {
                            contributors.insert(member);
                        }
                    }
                    Input::Related {
                        table,
                        query,
                        reverse_from,
                    } => {
                        if membership != Membership::Main {
                            continue;
                        }
                        let mut statement =
                            sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(query.as_str()))
                                .bind(row)
                                .bind(MAX_MEMBERS as i64 + 1);
                        for origin in reverse_from {
                            let permitted = traversal
                                .main
                                .iter()
                                .filter(|item| item.table == *origin)
                                .map(|item| item.id)
                                .collect::<Vec<_>>();
                            statement = statement.bind(permitted);
                        }
                        let ids = statement.fetch_all(&mut *conn).await.map_err(database)?;
                        for id in ids {
                            contributors.insert(traversal.live(*table, id)?);
                        }
                    }
                }
            }
            results.push(wire::VersionCalculation {
                key: Some(script.key),
                column: script.column.clone(),
                formula: script.formula.clone(),
                contributor_indices: contributors.into_iter().collect(),
            });
        }
        Ok(results)
    }
}
