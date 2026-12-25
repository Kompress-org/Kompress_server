use std::collections::{BTreeMap, BTreeSet, HashMap};

use common::proto::kompress::table_definition::LinkMode;
use common::proto::kompress::table_validation::FieldValidation;
use common::steel::presence::{DerivationDecision, derivation_decision};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::dependencies::{DependencyKind, ScriptDependencyContext};
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::steel::snapshot::LinkedInputs;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Input {
    SameRow(String),
    // A presence test follows its input but must also run when it is empty.
    Presence(String),
    LinkedRow { link_column: String, column: String },
}

#[derive(Clone, Debug)]
pub struct DerivedColumn {
    pub output: String,
    pub inputs: Vec<Input>,
}

#[derive(Clone)]
pub(crate) struct Column {
    pub(crate) id: i64,
    pub(crate) table_definition_id: i64,
    pub(crate) physical_name: String,
    pub(crate) display_name: String,
}

#[derive(Clone)]
struct Link {
    column_id: i64,
    linked_table_id: i64,
}

#[derive(Clone)]
pub struct DerivedModel {
    pub columns: Vec<DerivedColumn>,
    metadata: Vec<Column>,
    links: Vec<Link>,
    projection_outputs: BTreeSet<String>,
}

/// Includes direct requirements; each set identifies the derived outputs needing that input.
/// Traversing only SameRow edges keeps requirements local to the row being written.
pub fn effective_requirements(
    columns: &[DerivedColumn],
    required: impl IntoIterator<Item = String>,
) -> BTreeMap<Input, BTreeSet<String>> {
    let mut requirements = BTreeMap::<Input, BTreeSet<String>>::new();
    for column in required {
        requirements.entry(Input::SameRow(column)).or_default();
    }
    loop {
        let mut changed = false;
        for derived in columns {
            let Some(mut outputs) = requirements
                .get(&Input::SameRow(derived.output.clone()))
                .cloned()
            else {
                continue;
            };
            outputs.insert(derived.output.clone());
            for input in &derived.inputs {
                if matches!(input, Input::Presence(_)) || *input == Input::SameRow(derived.output.clone()) {
                    continue;
                }
                let was_present = requirements.contains_key(input);
                let needed_by = requirements.entry(input.clone()).or_default();
                let before = needed_by.len();
                needed_by.extend(outputs.iter().cloned());
                changed |= !was_present || needed_by.len() != before;
            }
        }
        if !changed {
            return requirements;
        }
    }
}

/// Script results that can change while their row keeps its version.
/// Every cross-table read is either live at the first LOOKUP or aggregate
/// (even when it reads another formula), or stops at a COPIED edge. Only
/// same-row inputs and the choice of link then need transitive propagation.
pub(crate) async fn followed_script_outputs(
    conn: &mut sqlx::PgConnection,
    table: i64,
    ledger_columns: &[String],
) -> Result<BTreeSet<String>, Status> {
    use crate::error::internal;
    use crate::table_definition::models::parse_link_mode;

    let projections: Vec<(String, String, i16)> = sqlx::query_as(
        "SELECT output.physical_name, link.physical_name, p.mode
         FROM table_definition_link_projections p
         JOIN table_definition_columns output ON output.id = p.output_column_id
         JOIN table_definition_columns link ON link.id = p.link_column_id
         WHERE output.table_definition_id = $1",
    ).bind(table).fetch_all(&mut *conn).await.map_err(internal)?;
    let mut live = ledger_columns.iter().cloned().collect::<BTreeSet<_>>();
    let mut readers = BTreeMap::<String, Vec<String>>::new();
    for (output, link, mode) in projections {
        if parse_link_mode(mode)? == LinkMode::Lookup {
            live.insert(output);
        } else {
            readers.entry(link).or_default().push(output);
        }
    }
    let dependencies = sqlx::query!(
        r#"SELECT s.target_column, d.dependency_type AS "kind: DependencyKind", d.context_info,
                  link.mode AS "mode?", col.physical_name AS "link?"
           FROM table_scripts s
           JOIN script_dependencies d ON d.script_id = s.id
           LEFT JOIN table_definition_links link ON link.column_id = d.link_column_id
           LEFT JOIN table_definition_columns col ON col.id = d.link_column_id
           WHERE s.table_definitions_id = $1"#,
        table,
    ).fetch_all(conn).await.map_err(internal)?;
    let mut scripts = BTreeSet::new();
    for dependency in dependencies {
        let output = dependency.target_column;
        scripts.insert(output.clone());
        let context = dependency.context_info.ok_or_else(|| internal("Missing script dependency context"))?;
        match decode_dependency(dependency.kind, context)? {
            ScriptDependencyContext::RelatedAggregate { .. } => {
                live.insert(output);
            }
            ScriptDependencyContext::ColumnAccess { column, .. } => {
                if dependency.mode.map(parse_link_mode).transpose()? == Some(LinkMode::Lookup) {
                    live.insert(output);
                } else {
                    readers.entry(dependency.link.unwrap_or(column)).or_default().push(output);
                }
            }
            ScriptDependencyContext::LedgerEffect { .. } => {}
        }
    }
    let mut pending = live.iter().cloned().collect::<Vec<_>>();
    while let Some(input) = pending.pop() {
        for output in readers.remove(&input).unwrap_or_default() {
            if live.insert(output.clone()) {
                pending.push(output);
            }
        }
    }
    live.retain(|name| scripts.contains(name));
    Ok(live)
}

fn script_inputs(
    output: &str,
    context: ScriptDependencyContext,
    link: Option<String>,
    own_table: bool,
) -> Result<Vec<Input>, Status> {
    let ScriptDependencyContext::ColumnAccess { column, presence_only, .. } = context else {
        return Ok(Vec::new());
    };
    match link {
        Some(link_column) => Ok(vec![
            Input::SameRow(link_column.clone()),
            Input::LinkedRow {
                link_column,
                column,
            },
        ]),
        None if own_table && column == output => Ok(Vec::new()),
        None if own_table && presence_only => Ok(vec![Input::Presence(column)]),
        None if own_table => Ok(vec![Input::SameRow(column)]),
        None => Err(crate::error::internal("Linked input has no link column")),
    }
}

impl DerivedModel {
    pub async fn load(tx: &mut Transaction<'_, Postgres>, table_id: i64) -> Result<Self, Status> {
        let graph = DependencyGraph::load(tx, &[table_id], GraphScope::Owned).await?;
        graph.model(table_id)
    }
}

/// Owned: derived columns of the given tables. UsedBy: everything that uses them.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum GraphScope {
    Owned,
    UsedBy,
}

pub(crate) struct GraphTable {
    pub(crate) id: i64,
    pub(crate) schema_id: i64,
    pub(crate) table_name: String,
    pub(crate) profile: String,
}

pub(crate) struct GraphScript {
    pub(crate) id: i64,
    pub(crate) table_id: i64,
    pub(crate) schema_id: i64,
    pub(crate) target_column: String,
}

pub(crate) struct GraphDependency {
    pub(crate) script_id: i64,
    pub(crate) context: ScriptDependencyContext,
    pub(crate) link_column_id: Option<i64>,
    pub(crate) target_table_id: i64,
}

pub(crate) struct GraphProjection {
    pub(crate) output_column_id: i64,
    pub(crate) link_column_id: i64,
    pub(crate) source_column_id: i64,
}

struct GraphRule {
    table_def_id: i64,
    data_key: String,
    config: serde_json::Value,
}

pub(crate) struct DependencyGraph {
    pub(crate) tables: Vec<GraphTable>,
    pub(crate) scripts: Vec<GraphScript>,
    pub(crate) dependencies: Vec<GraphDependency>,
    pub(crate) projections: Vec<GraphProjection>,
    pub(crate) metadata: Vec<Column>,
    links: Vec<Link>,
    rules: Vec<GraphRule>,
}

impl DependencyGraph {
    pub(crate) async fn load(
        tx: &mut Transaction<'_, Postgres>,
        table_ids: &[i64],
        scope: GraphScope,
    ) -> Result<Self, Status> {
        let scripts = match scope {
            GraphScope::Owned => sqlx::query_as!(
                GraphScript,
                "SELECT id, table_definitions_id AS table_id, schema_id, target_column FROM table_scripts WHERE table_definitions_id = ANY($1) ORDER BY id",
                table_ids,
            ).fetch_all(&mut **tx).await,
            GraphScope::UsedBy => sqlx::query_as!(
                GraphScript,
                "SELECT script.id, script.table_definitions_id AS table_id, script.schema_id, script.target_column
             FROM table_scripts script
             WHERE script.schema_id IN (SELECT schema_id FROM table_definitions WHERE deleted = FALSE AND id = ANY($1))
                OR EXISTS (SELECT 1 FROM script_dependencies dependency WHERE dependency.script_id = script.id AND dependency.target_table_id = ANY($1))
                OR EXISTS (SELECT 1 FROM script_dependencies dependency JOIN table_definition_columns link ON link.id = dependency.link_column_id WHERE dependency.script_id = script.id AND link.table_definition_id = ANY($1))
             ORDER BY script.id",
                table_ids,
            ).fetch_all(&mut **tx).await,
        }.map_err(crate::error::internal)?;
        let script_ids = scripts.iter().map(|script| script.id).collect::<Vec<_>>();
        let raw_dependencies = if script_ids.is_empty() {
            Vec::new()
        } else {
            sqlx::query!(
                r#"SELECT script_id, dependency_type AS "dependency_type: DependencyKind", context_info, link_column_id, target_table_id FROM script_dependencies WHERE script_id = ANY($1) ORDER BY script_id, id"#,
                script_ids.as_slice(),
            ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?
        };
        let dependencies = raw_dependencies.into_iter().map(|row| {
            let context = row.context_info.ok_or_else(|| crate::error::internal("Script dependency is missing its context"))?;
            Ok(GraphDependency {
                script_id: row.script_id,
                context: decode_dependency(row.dependency_type, context)?,
                link_column_id: row.link_column_id,
                target_table_id: row.target_table_id,
            })
        }).collect::<Result<Vec<_>, Status>>()?;
        let projections = match scope {
            GraphScope::Owned => sqlx::query_as!(
                GraphProjection,
                "SELECT projection.output_column_id, projection.link_column_id, projection.source_column_id FROM table_definition_link_projections projection JOIN table_definition_columns output ON output.id = projection.output_column_id WHERE output.table_definition_id = ANY($1)",
                table_ids,
            ).fetch_all(&mut **tx).await,
            GraphScope::UsedBy => sqlx::query_as!(
                GraphProjection,
                "SELECT projection.output_column_id, projection.link_column_id, projection.source_column_id
             FROM table_definition_link_projections projection
             JOIN table_definition_columns output ON output.id = projection.output_column_id
             JOIN table_definition_columns link ON link.id = projection.link_column_id
             JOIN table_definition_columns source ON source.id = projection.source_column_id
             WHERE output.table_definition_id = ANY($1) OR link.table_definition_id = ANY($1) OR source.table_definition_id = ANY($1)",
                table_ids,
            ).fetch_all(&mut **tx).await,
        }.map_err(crate::error::internal)?;
        let mut owners = table_ids.to_vec();
        owners.extend(scripts.iter().map(|script| script.table_id));
        owners.extend(dependencies.iter().map(|dependency| dependency.target_table_id));
        let links = sqlx::query_as!(
            Link,
            "SELECT column_id, linked_table_id FROM table_definition_links WHERE source_table_id = ANY($1)",
            owners.as_slice(),
        ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
        owners.extend(links.iter().map(|link| link.linked_table_id));
        let projection_ids = projections.iter()
            .flat_map(|projection| [projection.output_column_id, projection.link_column_id, projection.source_column_id])
            .collect::<Vec<_>>();
        let metadata = sqlx::query_as!(
            Column,
            "SELECT id, table_definition_id, physical_name, display_name FROM table_definition_columns WHERE (table_definition_id = ANY($1) AND child_link_column_id IS NULL) OR id = ANY($2)",
            owners.as_slice(),
            projection_ids.as_slice(),
        ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
        owners.extend(metadata.iter().map(|column| column.table_definition_id));
        let tables = sqlx::query_as!(
            GraphTable,
            "SELECT t.id, t.schema_id, t.table_name, s.name AS profile FROM table_definitions t JOIN schemas s ON s.id = t.schema_id WHERE t.id = ANY($1)",
            owners.as_slice(),
        ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
        let rules = sqlx::query_as!(
            GraphRule,
            "SELECT table_def_id, data_key, config FROM table_validation_rules WHERE table_def_id = ANY($1)",
            table_ids,
        ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
        Ok(Self { tables, scripts, dependencies, projections, metadata, links, rules })
    }

    /// Loads only the parts of an owned graph needed to derive a single table's
    /// write model and readers, reusing already-fetched scripts and mappings.
    pub(crate) async fn load_owned_for_write(
        tx: &mut Transaction<'_, Postgres>,
        table_id: i64,
        scripts: Vec<GraphScript>,
        mappings: &[crate::catalog::shared::column_mapping::TableColumnMapping],
        has_projections: bool,
    ) -> Result<Self, Status> {
        let script_ids = scripts.iter().map(|script| script.id).collect::<Vec<_>>();
        let dependencies = if script_ids.is_empty() {
            Vec::new()
        } else {
            let rows = sqlx::query_as::<
                _,
                (i64, DependencyKind, Option<serde_json::Value>, Option<i64>, i64),
            >(
                "SELECT script_id, dependency_type, context_info, link_column_id, target_table_id
                 FROM script_dependencies
                 WHERE script_id = ANY($1)
                 ORDER BY script_id, id",
            )
            .bind(&script_ids)
            .fetch_all(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
            rows.into_iter()
                .map(|(script_id, dependency_type, context_info, link_column_id, target_table_id)| {
                    let context = context_info.ok_or_else(|| {
                        crate::error::internal("Script dependency is missing its context")
                    })?;
                    Ok(GraphDependency {
                        script_id,
                        context: decode_dependency(dependency_type, context)?,
                        link_column_id,
                        target_table_id,
                    })
                })
                .collect::<Result<Vec<_>, Status>>()?
        };
        let projections = if has_projections {
            sqlx::query_as::<_, (i64, i64, i64)>(
                "SELECT projection.output_column_id, projection.link_column_id, projection.source_column_id
                 FROM table_definition_link_projections projection
                 JOIN table_definition_columns output ON output.id = projection.output_column_id
                 WHERE output.table_definition_id = $1",
            )
            .bind(table_id)
            .fetch_all(&mut **tx)
            .await
            .map_err(crate::error::internal)?
            .into_iter()
            .map(|(output_column_id, link_column_id, source_column_id)| GraphProjection {
                output_column_id,
                link_column_id,
                source_column_id,
            })
            .collect()
        } else {
            Vec::new()
        };
        let mut owners = vec![table_id];
        owners.extend(dependencies.iter().map(|dependency| dependency.target_table_id));
        let links: Vec<Link> = sqlx::query_as::<_, (i64, i64)>(
            "SELECT column_id, linked_table_id
             FROM table_definition_links
             WHERE source_table_id = ANY($1)",
        )
        .bind(&owners)
        .fetch_all(&mut **tx)
        .await
        .map_err(crate::error::internal)?
        .into_iter()
        .map(|(column_id, linked_table_id)| Link {
            column_id,
            linked_table_id,
        })
        .collect();
        owners.extend(links.iter().map(|link| link.linked_table_id));
        let projection_ids = projections
            .iter()
            .flat_map(|projection| {
                [
                    projection.output_column_id,
                    projection.link_column_id,
                    projection.source_column_id,
                ]
            })
            .collect::<Vec<_>>();
        let needs_remote_columns =
            owners.iter().any(|&owner| owner != table_id) || !projection_ids.is_empty();
        let metadata = if needs_remote_columns {
            sqlx::query_as::<_, (i64, i64, String, String)>(
                "SELECT id, table_definition_id, physical_name, display_name
                 FROM table_definition_columns
                 WHERE (table_definition_id = ANY($1) AND child_link_column_id IS NULL)
                    OR id = ANY($2)",
            )
            .bind(&owners)
            .bind(&projection_ids)
            .fetch_all(&mut **tx)
            .await
            .map_err(crate::error::internal)?
            .into_iter()
            .map(|(id, table_definition_id, physical_name, display_name)| Column {
                id,
                table_definition_id,
                physical_name,
                display_name,
            })
            .collect()
        } else {
            mappings
                .iter()
                .map(|mapping| Column {
                    id: mapping.id,
                    table_definition_id: table_id,
                    physical_name: mapping.physical_name.clone(),
                    display_name: mapping.display_name.clone(),
                })
                .collect()
        };
        Ok(Self {
            tables: Vec::new(),
            scripts,
            dependencies,
            projections,
            metadata,
            links,
            rules: Vec::new(),
        })
    }

    pub(crate) fn link_column_ids(&self) -> std::collections::HashSet<i64> {
        self.links.iter().map(|link| link.column_id).collect()
    }

    pub(crate) fn model(&self, table_id: i64) -> Result<DerivedModel, Status> {
        let metadata = self.metadata.clone();
        let links = self.links.clone();
        let name = |id| {
            metadata
                .iter()
                .find(|column| column.id == id)
                .map(|column| column.physical_name.clone())
                .ok_or_else(|| crate::error::internal("Derived input column is missing"))
        };
        let mut columns = Vec::new();
        for script in self.scripts.iter().filter(|script| script.table_id == table_id) {
            let output = &script.target_column;
            let mut inputs = BTreeSet::new();
            for dependency in self.dependencies.iter().filter(|dependency| dependency.script_id == script.id) {
                inputs.extend(script_inputs(
                    output,
                    dependency.context.clone(),
                    dependency.link_column_id.map(&name).transpose()?,
                    dependency.target_table_id == table_id,
                )?);
            }
            inputs.remove(&Input::SameRow(output.clone()));
            columns.push(DerivedColumn {
                output: output.clone(),
                inputs: inputs.into_iter().collect(),
            });
        }
        let mut projection_outputs = BTreeSet::new();
        for projection in &self.projections {
            let output = projection.output_column_id;
            if !metadata.iter().any(|column| column.id == output && column.table_definition_id == table_id) { continue; }
            projection_outputs.insert(name(output)?);
            let link_column = name(projection.link_column_id)?;
            columns.push(DerivedColumn {
                output: name(output)?,
                inputs: vec![
                    Input::SameRow(link_column.clone()),
                    Input::LinkedRow {
                        link_column,
                        column: name(projection.source_column_id)?,
                    },
                ],
            });
        }
        Ok(DerivedModel {
            columns,
            metadata,
            links,
            projection_outputs,
        })
    }
}

impl DerivedModel {
    pub fn ordered_outputs(&self, table_id: i64) -> Result<Vec<String>, Status> {
        let mut pending = self.columns.iter().collect::<Vec<_>>();
        let mut ordered = Vec::new();
        while !pending.is_empty() {
            let dependency = |column: &DerivedColumn| {
                column.inputs.iter().find_map(|input| {
                    let name = match input {
                        Input::SameRow(name) | Input::Presence(name) => name,
                        Input::LinkedRow { link_column, .. } => link_column,
                    };
                    pending.iter().copied().find(|other| name != &column.output && &other.output == name)
                })
            };
            let Some(index) = pending.iter().position(|column| dependency(column).is_none()) else {
                // A reader may be blocked by a cycle without being part of it.
                let mut path = Vec::<&str>::new();
                let mut column = pending[0];
                loop {
                    if let Some(start) = path.iter().position(|name| *name == column.output.as_str()) {
                        let names = path[start..].iter().map(|name| self.display(table_id, name))
                            .collect::<Result<Vec<_>, _>>()?;
                        return Err(crate::i18n::status_args(
                            tonic::Code::FailedPrecondition, "server-script-cycle",
                            &[("columns", names.join(", "))],
                        ));
                    }
                    path.push(column.output.as_str());
                    column = dependency(column).expect("every pending output has a dependency");
                }
            };
            ordered.push(pending.remove(index).output.clone());
        }
        Ok(ordered)
    }

    pub fn projection_outputs(&self) -> &BTreeSet<String> {
        &self.projection_outputs
    }

    pub fn is_calculated_link(&self, table_id: i64, output: &str) -> bool {
        !self.projection_outputs.contains(output)
            && self.metadata.iter().any(|column| {
                column.table_definition_id == table_id
                    && column.physical_name == output
                    && self.links.iter().any(|link| link.column_id == column.id)
            })
    }

    pub fn row_columns(&self) -> impl Iterator<Item = &str> {
        self.columns.iter().flat_map(|column| {
            std::iter::once(column.output.as_str()).chain(column.inputs.iter().map(|input| {
                match input {
                    Input::SameRow(column) | Input::Presence(column) => column.as_str(),
                    Input::LinkedRow { link_column, .. } => link_column.as_str(),
                }
            }))
        })
    }

    /// Physical columns on the same row that `output` reads (directly or as a link).
    pub fn own_row_inputs(&self, output: &str) -> Vec<&str> {
        self.columns
            .iter()
            .find(|column| column.output == output)
            .map(|column| {
                column
                    .inputs
                    .iter()
                    .map(|input| match input {
                        Input::SameRow(column) | Input::Presence(column) => column.as_str(),
                        Input::LinkedRow { link_column, .. } => link_column.as_str(),
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    fn display(&self, table_id: i64, column: &str) -> Result<&str, Status> {
        self.metadata
            .iter()
            .find(|meta| meta.table_definition_id == table_id && meta.physical_name == column)
            .map(|meta| meta.display_name.as_str())
            .ok_or_else(|| crate::error::internal("Derived column has no display name"))
    }

    /// The link column's id and the table it links to.
    fn linked_table(&self, table_id: i64, link_column: &str) -> Result<(i64, i64), Status> {
        let column = self
            .metadata
            .iter()
            .find(|meta| meta.table_definition_id == table_id && meta.physical_name == link_column)
            .ok_or_else(|| crate::error::internal("Derived link column is missing"))?;
        self.links
            .iter()
            .find(|link| link.column_id == column.id)
            .map(|link| (column.id, link.linked_table_id))
            .ok_or_else(|| crate::error::internal("Derived link metadata is missing"))
    }

    async fn input_present(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table_id: i64,
        input: &Input,
        row: &PhysicalRow<Cell>,
        linked: &mut LinkedInputs,
    ) -> Result<bool, Status> {
        match input {
            Input::Presence(_) => Ok(true),
            Input::SameRow(column) => Ok(row.get(column).is_some_and(|value| !value.is_empty())),
            Input::LinkedRow {
                link_column,
                column,
            } => {
                let Some(id) = row.get(link_column).and_then(Cell::link_id) else {
                    return Ok(false);
                };
                let (link_column_id, target) = self.linked_table(table_id, link_column)?;
                Ok(
                    !linked.get(tx, target, column, id, link_column_id, row, None)
                        .await?
                        .is_empty(),
                )
            }
        }
    }

    pub async fn decision(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table_id: i64,
        output: &str,
        row: &PhysicalRow<Cell>,
        linked: &mut LinkedInputs,
    ) -> Result<DerivationDecision, Status> {
        let derived = self
            .columns
            .iter()
            .find(|column| column.output == output)
            .ok_or_else(|| crate::error::internal("Derived output is missing from model"))?;
        let mut present = Vec::new();
        for input in &derived.inputs {
            present.push(self.input_present(tx, table_id, input, row, linked).await?);
        }
        Ok(derivation_decision(present))
    }

    pub async fn check_presence(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table_id: i64,
        validations: &HashMap<String, FieldValidation>,
        row: &PhysicalRow<Cell>,
        linked: &mut LinkedInputs,
    ) -> Result<(), Status> {
        let requirements = effective_requirements(
            &self.columns,
            validations
                .iter()
                .filter(|(_, validation)| validation.required)
                .map(|(name, _)| name.clone()),
        );
        for (input, outputs) in requirements {
            if let Input::SameRow(column) = &input {
                // A derived column, or one with its own required rule, is checked by the
                // validation rules after derivation.
                if self.columns.iter().any(|derived| derived.output == *column)
                    || validations.get(column).is_some_and(|validation| validation.required)
                {
                    continue;
                }
            }
            if self.input_present(tx, table_id, &input, row, linked).await? {
                continue;
            }
            let (label, key, args) = match &input {
                Input::Presence(_) => continue,
                Input::SameRow(column) => {
                    let label = self.display(table_id, column)?.to_owned();
                    let output = outputs.iter().next().ok_or_else(|| {
                        crate::error::internal("Inherited requirement has no output")
                    })?;
                    (
                        label.clone(),
                        "server-derived-input-required",
                        vec![
                            ("input", label),
                            ("output", self.display(table_id, output)?.to_owned()),
                        ],
                    )
                }
                Input::LinkedRow {
                    link_column,
                    column,
                } => {
                    let (_, target) = self.linked_table(table_id, link_column)?;
                    let table: String = crate::catalog::repo::tables::name_by_id(&mut **tx, target)
                        .await
                        .and_then(crate::catalog::repo::required)
                        .map_err(crate::error::internal)?;
                    let label = self.display(table_id, link_column)?.to_owned();
                    let output = outputs.iter().next().ok_or_else(|| {
                        crate::error::internal("Inherited requirement has no output")
                    })?;
                    (
                        label.clone(),
                        "server-derived-linked-input-required",
                        vec![
                            ("link", label),
                            ("table", table),
                            (
                                "id",
                                row.get(link_column)
                                    .and_then(Cell::link_id)
                                    .map(|id| id.to_string())
                                    .unwrap_or_default(),
                            ),
                            ("column", self.display(target, column)?.to_owned()),
                            ("output", self.display(table_id, output)?.to_owned()),
                        ],
                    )
                }
            };
            let message = crate::i18n::text_args(key, &args);
            return Err(crate::table_validation::runtime::validation_problem(
                crate::i18n::status_args(tonic::Code::InvalidArgument, key, &args),
                "server-import-value-required",
                &label,
                Some(String::new()),
                message,
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn derived(output: &str, inputs: &[&str]) -> DerivedColumn {
        DerivedColumn {
            output: output.into(),
            inputs: inputs
                .iter()
                .map(|input| Input::SameRow((*input).into()))
                .collect(),
        }
    }

    #[test]
    fn derived_presence_graph_builds_each_table_from_typed_edges() {
        let graph = DependencyGraph {
            tables: vec![],
            scripts: vec![
                GraphScript { id: 1, table_id: 10, schema_id: 1, target_column: "total".into() },
                GraphScript { id: 2, table_id: 20, schema_id: 1, target_column: "other".into() },
            ],
            dependencies: vec![GraphDependency {
                script_id: 1,
                context: ScriptDependencyContext::ColumnAccess {
                    column: "amount".into(), name_in_script: "orders".into(), presence_only: false,
                },
                link_column_id: None,
                target_table_id: 10,
            }],
            projections: vec![GraphProjection { output_column_id: 3, link_column_id: 2, source_column_id: 4 }],
            metadata: vec![
                Column { id: 1, table_definition_id: 10, physical_name: "total".into(), display_name: "Total".into() },
                Column { id: 2, table_definition_id: 10, physical_name: "link".into(), display_name: "Customer".into() },
                Column { id: 3, table_definition_id: 10, physical_name: "copied".into(), display_name: "Name".into() },
                Column { id: 4, table_definition_id: 20, physical_name: "name".into(), display_name: "Name".into() },
            ],
            links: vec![Link { column_id: 2, linked_table_id: 20 }],
            rules: vec![],
        };
        let model = graph.model(10).unwrap();
        assert_eq!(model.columns.len(), 2);
        assert_eq!(model.columns[0].inputs, vec![Input::SameRow("amount".into())]);
        assert_eq!(model.columns[1].inputs, vec![
            Input::SameRow("link".into()),
            Input::LinkedRow { link_column: "link".into(), column: "name".into() },
        ]);
        assert_eq!(graph.model(20).unwrap().columns.len(), 1);
    }

    #[test]
    fn derived_presence_calculated_link_is_a_script_target_link_column() {
        let model = DerivedModel {
            columns: vec![],
            metadata: vec![
                Column { id: 1, table_definition_id: 10, physical_name: "customer".into(), display_name: "Customer".into() },
                Column { id: 2, table_definition_id: 10, physical_name: "copied".into(), display_name: "Copied".into() },
                Column { id: 3, table_definition_id: 10, physical_name: "amount".into(), display_name: "Amount".into() },
            ],
            links: vec![
                Link { column_id: 1, linked_table_id: 20 },
                Link { column_id: 2, linked_table_id: 20 },
            ],
            projection_outputs: BTreeSet::from(["copied".into()]),
        };
        assert!(model.is_calculated_link(10, "customer"));
        assert!(!model.is_calculated_link(10, "copied"));
        assert!(!model.is_calculated_link(10, "amount"));
        assert!(!model.is_calculated_link(20, "customer"));
    }

    #[test]
    fn derived_presence_closure_chains_and_no_required() {
        let columns = vec![
            derived("total", &["subtotal"]),
            derived("subtotal", &["amount"]),
        ];
        assert!(effective_requirements(&columns, []).is_empty());
        let requirements = effective_requirements(&columns, ["total".into()]);
        assert_eq!(
            requirements[&Input::SameRow("amount".into())],
            BTreeSet::from(["total".into(), "subtotal".into()])
        );
    }

    #[test]
    fn derived_presence_closure_keeps_linked_inputs_local_and_ignores_own_target() {
        let linked = Input::LinkedRow {
            link_column: "supplier".into(),
            column: "name".into(),
        };
        let columns = vec![DerivedColumn {
            output: "label".into(),
            inputs: vec![
                Input::SameRow("supplier".into()),
                linked.clone(),
                Input::SameRow("label".into()),
            ],
        }];
        let requirements = effective_requirements(&columns, ["label".into()]);
        assert_eq!(requirements[&linked], BTreeSet::from(["label".into()]));
        assert!(requirements[&Input::SameRow("label".into())].is_empty());
        assert!(!requirements.contains_key(&Input::SameRow("name".into())));
    }
    #[test]
    fn derived_presence_aggregates_effects_and_own_target_are_not_inputs() {
        use super::super::dependencies::{AggregateOperation, LedgerEffectOperation};
        for context in [
            ScriptDependencyContext::RelatedAggregate {
                operation: AggregateOperation::Sum,
                column: Some("amount".into()),
                via_table: "orders".into(),
                path: vec![],
            },
            ScriptDependencyContext::LedgerEffect {
                operation: LedgerEffectOperation::Add,
                column: "stock".into(),
                name_in_script: "product".into(),
            },
            ScriptDependencyContext::ColumnAccess {
                column: "total".into(),
                name_in_script: "orders".into(),
                presence_only: false,
            },
        ] {
            assert!(
                script_inputs("total", context, None, true)
                    .unwrap()
                    .is_empty()
            );
        }
        let linked = script_inputs(
            "total",
            ScriptDependencyContext::ColumnAccess {
                column: "total".into(),
                name_in_script: "parent".into(),
                presence_only: false,
            },
            Some("parent".into()),
            true,
        )
        .unwrap();
        assert_eq!(
            linked,
            vec![
                Input::SameRow("parent".into()),
                Input::LinkedRow {
                    link_column: "parent".into(),
                    column: "total".into()
                }
            ]
        );
    }

    #[test]
    fn derived_presence_orders_chains_and_rejects_cycles() {
        let mut model = DerivedModel {
            columns: vec![
                derived("total", &["subtotal"]),
                derived("subtotal", &["amount"]),
            ],
            metadata: vec![
                Column { id: 1, table_definition_id: 1, physical_name: "subtotal".into(), display_name: "Subtotal".into() },
                Column { id: 2, table_definition_id: 1, physical_name: "amount".into(), display_name: "Amount".into() },
            ],
            links: vec![],
            projection_outputs: BTreeSet::new(),
        };
        assert_eq!(model.ordered_outputs(1).unwrap(), vec!["subtotal", "total"]);
        model.columns.push(derived("amount", &["subtotal"]));
        let error = model.ordered_outputs(1).unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(error.message().contains("Subtotal, Amount"));
    }
}

pub(crate) fn decode_dependency(
    kind: DependencyKind,
    context: serde_json::Value,
) -> Result<ScriptDependencyContext, Status> {
    let context: ScriptDependencyContext =
        serde_json::from_value(context).map_err(crate::error::internal)?;
    if context.kind() != kind {
        return Err(crate::error::internal("Dependency kind does not match context"));
    }
    Ok(context)
}


/// Read-side requirements keyed by public column names. Never persist inherited rules.
pub async fn display_requirements(
    pool: &sqlx::PgPool,
    table_ids: &[i64],
) -> Result<HashMap<i64, HashMap<String, Vec<String>>>, Status> {
    let mut tx = pool.begin().await.map_err(crate::error::internal)?;
    display_requirements_on(&mut tx, table_ids).await
}

pub async fn display_requirements_on(
    tx: &mut Transaction<'_, Postgres>,
    table_ids: &[i64],
) -> Result<HashMap<i64, HashMap<String, Vec<String>>>, Status> {
    let graph = DependencyGraph::load(tx, table_ids, GraphScope::Owned).await?;
    let mut result = HashMap::new();
    for &table_id in table_ids {
        let model = graph.model(table_id)?;
        let mut required = Vec::new();
        for rule in graph.rules.iter().filter(|rule| rule.table_def_id == table_id) {
            let column = &rule.data_key;
            if crate::table_validation::config::deserialize_field_validation(column.clone(), rule.config.clone())
                .map_err(crate::error::internal)?.required {
                required.push(column.clone());
            }
        }
        let requirements = effective_requirements(&model.columns, required);
        let mut display = HashMap::new();
        for (input, outputs) in requirements {
            let Input::SameRow(column) = input else { continue; };
            display.insert(
                model.display(table_id, &column)?.to_owned(),
                outputs.iter().map(|output| model.display(table_id, output).map(str::to_owned))
                    .collect::<Result<Vec<_>, Status>>()?,
            );
        }
        result.insert(table_id, display);
    }
    Ok(result)
}
