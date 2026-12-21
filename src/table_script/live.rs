//! Evaluate the live part of a row without updating it or proposing effects.
//! A requested linked field evaluates just its ancestors, never unrelated
//! formulas on the same row. This also keeps mutually linked tables finite.
use std::collections::{HashMap, HashSet};

use common::proto::kompress::tables_data::{FieldState, ValueState};
use common::steel::presence::DerivationDecision;
use sqlx::{Postgres, Transaction, postgres::{PgArguments, PgRow}};
use tonic::Status;

use super::derived::{DerivedModel, Input};
use super::waiting::{self, States};
use crate::catalog::shared::{
    cell::Cell, column_mapping::{TableColumnMapping, load_table_column_mappings},
    row_data::{PhysicalRow, read_stored_row, stored_row_select}, table_source,
};
use crate::column_types::storage::Storage;
use crate::error::internal;
use crate::steel::{execution, snapshot::{self, LinkedInputs}};
use crate::tables_data::operations::{
    cell_binding::{BoundColumn, bind_cell}, computed_value::request_value, value_overrides,
};

pub(crate) struct Read {
    pub(crate) values: PhysicalRow<Cell>,
    pub(crate) states: States,
}

impl Read {
    pub(crate) fn take(mut self, name: &str) -> Result<(Cell, Option<FieldState>), Status> {
        let value = self.values.remove(name).ok_or_else(|| internal("Missing live output"))?;
        Ok((value, self.states.remove(name)))
    }

    pub(crate) fn require_ready(&self) -> Result<(), Status> {
        if let Some((_, state)) = self.states.iter().min_by_key(|(name, _)| *name) {
            return Err(waiting::blocked(state));
        }
        Ok(())
    }
}

pub(crate) async fn is_live(
    tx: &mut sqlx::PgConnection,
    table: i64,
    column: Option<&str>,
) -> Result<bool, Status> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_live_columns l
                        JOIN table_definition_columns c ON c.id = l.column_id
                        WHERE c.table_definition_id = $1 AND ($2::TEXT IS NULL OR c.physical_name = $2))",
    ).bind(table).bind(column).fetch_one(tx).await.map_err(internal)
}

pub(crate) struct UnavailableColumn {
    pub(crate) physical: String,
    pub(crate) alias: String,
    reason: UnavailableReason,
}

enum UnavailableReason {
    LiveFormula,
    Waiting,
}

impl UnavailableColumn {
    pub(crate) fn message(&self) -> String {
        let key = match self.reason {
            UnavailableReason::LiveFormula => "server-query-live-field",
            UnavailableReason::Waiting => "server-query-waiting-field",
        };
        crate::i18n::text_args(key, &[("v0", self.alias.clone())])
    }
}

/// A SQL predicate or aggregate cannot use the stored placeholder for a
/// live formula or an incomplete amount. Ordinary LOOKUPs remain usable
/// unless they lead to such a field. A copied value stops traversal.
pub(crate) async fn unavailable_columns(
    conn: &mut sqlx::PgConnection,
    table: i64,
) -> Result<Vec<UnavailableColumn>, Status> {
    let rows = sqlx::query_as::<_, (String, String, bool)>(
        "WITH RECURSIVE sources(output, input) AS (
             SELECT id, id FROM table_definition_columns WHERE table_definition_id = $1
             UNION
             SELECT s.output, dependency.id
             FROM sources s
             JOIN table_definition_link_projections p ON p.output_column_id = s.input AND p.mode = $2
             JOIN table_definition_columns dependency ON dependency.id IN (p.source_column_id, p.link_column_id)
         )
         SELECT output.physical_name, output.display_name, bool_or(script.id IS NOT NULL)
         FROM sources s
         JOIN table_definition_columns output ON output.id = s.output
         JOIN table_definition_columns input ON input.id = s.input
         LEFT JOIN table_live_columns live ON live.column_id = s.input
         LEFT JOIN table_scripts script ON live.column_id IS NOT NULL
             AND script.table_definitions_id = input.table_definition_id AND script.target_column = input.physical_name
         WHERE script.id IS NOT NULL OR EXISTS (
             SELECT 1 FROM table_row_waiting w
             WHERE w.table_definition_id = input.table_definition_id AND w.target_column = input.physical_name
         )
         GROUP BY output.id ORDER BY output.id",
    ).bind(table).bind(common::proto::kompress::table_definition::LinkMode::Lookup as i16)
        .fetch_all(conn).await.map_err(internal)?;
    Ok(rows.into_iter().map(|(physical, alias, live)| UnavailableColumn {
        physical, alias,
        reason: if live { UnavailableReason::LiveFormula } else { UnavailableReason::Waiting },
    }).collect())
}

pub(crate) async fn current(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    id: i64,
) -> Result<Read, Status> {
    if is_live(tx, table, None).await? {
        return read(tx, table, id, None).await;
    }
    Ok(Read {
        values: PhysicalRow::from_storage(HashMap::new()),
        states: waiting::load(tx, table, id).await?,
    })
}

pub(crate) fn read<'a>(
    tx: &'a mut Transaction<'_, Postgres>,
    table: i64,
    id: i64,
    only: Option<&'a str>,
) -> futures::future::BoxFuture<'a, Result<Read, Status>> {
    Box::pin(async move {
        let source = table_source::load(&mut **tx, table).await?;
        let table_name = sqlx::query_scalar::<_, String>(
            "SELECT table_name FROM active_table_definitions WHERE id = $1",
        ).bind(table).fetch_one(&mut **tx).await.map_err(internal)?;
        let model = DerivedModel::load(tx, table).await?;
        let mappings = load_table_column_mappings(&mut **tx, table, &[]).await.map_err(internal)?;
        let types = mappings.iter().filter(|c| !common::system_column::is_internal_column(&c.physical_name))
            .map(|c| (c.physical_name.clone(), c.field_type.clone())).collect::<HashMap<_, _>>();
        let mut columns = types.keys().cloned().collect::<HashSet<_>>();
        columns.insert("id".into());
        let (select, _) = stored_row_select(tx, table, &columns, &types, &mappings, "r.").await?;
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {select} FROM {} r WHERE r.id = $1 AND NOT r.deleted", source.read_sql(),
        ))).bind(id).fetch_one(&mut **tx).await.map_err(internal)?;
        let mut values = read_stored_row(&row, &columns, &types, &mappings)?;
        let mut states = waiting::load(tx, table, id).await?;
        let manual = value_overrides::overridden_columns(&mut **tx, table, id).await?;
        let scripts = sqlx::query_as::<_, (i64, String, String)>(
            "SELECT id, target_column, script FROM table_scripts WHERE table_definitions_id = $1",
        ).bind(table).fetch_all(&mut **tx).await.map_err(internal)?;
        let needed = only.map(|name| model.needed_for(name));
        let mut linked = LinkedInputs::default();
        for name in model.ordered_outputs()? {
            if !model.is_live(&name) || needed.as_ref().is_some_and(|inputs| !inputs.contains(&name)) {
                continue;
            }
            states.remove(&name);
            if manual.contains(&name) {
                continue;
            }
            let result = if let Some((script_id, _, script)) = scripts.iter().find(|(_, key, _)| key == &name) {
                let mapping = mappings.iter().find(|c| c.physical_name == name)
                    .ok_or_else(|| internal("Missing live field metadata"))?;
                formula(tx, &model, table, &source.schema, &table_name, id, *script_id, script,
                    mapping, &values, &states, &mut linked).await
            } else {
                projection(tx, &model, table, id, &name, &values, &states, &mut linked).await
            };
            let (value, state) = match result {
                Ok(value) => value,
                Err(error) if matches!(error.code(), tonic::Code::InvalidArgument | tonic::Code::FailedPrecondition) => {
                    (Cell::Empty, Some(FieldState {
                        state: ValueState::Invalid.into(),
                        reason: error.message().to_string(),
                        source_table: table_name.clone(),
                        source_id: id,
                        source_column: name.clone(),
                    }))
                }
                Err(error) => return Err(error),
            };
            if let Some(state) = state {
                states.insert(name.clone(), state);
            }
            values.insert(name, value);
        }
        values.retain(|name, _| model.is_live(name));
        Ok(Read { values, states })
    })
}

async fn formula(
    tx: &mut Transaction<'_, Postgres>,
    model: &DerivedModel,
    table: i64,
    schema: &str,
    table_name: &str,
    id: i64,
    script_id: i64,
    script: &str,
    mapping: &TableColumnMapping,
    values: &PhysicalRow<Cell>,
    states: &States,
    linked: &mut LinkedInputs,
) -> Result<(Cell, Option<FieldState>), Status> {
    let (decision, state) = model.decision(tx, table, Some(id), &mapping.physical_name, values, states, linked).await?;
    if decision != DerivationDecision::Run {
        return Ok((Cell::Empty, state));
    }
    let context = snapshot::prepare_script_context(tx, script_id, schema, table_name, Some(id), values, linked).await?;
    let result = execution::execute_script_with_reused_engine(script.to_owned(), context).await
        .map_err(|error| crate::i18n::status_args(
            tonic::Code::InvalidArgument, "server-template-bd3109af328e",
            &[("v0", mapping.display_name.clone()), ("detail1", error.to_string())],
        ))?;
    let (mut output, effects) = result.into_values_and_ledger_effects();
    if !effects.is_empty() {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition, "server-calculation-live-posting",
            &[("v0", mapping.display_name.clone())],
        ));
    }
    let value = output.pop().ok_or_else(|| Status::invalid_argument("Script returned no values"))?;
    let storage = Storage::of(&mapping.field_type).ok_or_else(|| internal("Missing live storage"))?;
    let cell = request_value(storage, mapping, value)
        .map_err(|error| Status::invalid_argument(error.message().to_owned()))?;
    Ok((cell, None))
}

async fn projection(
    tx: &mut Transaction<'_, Postgres>,
    model: &DerivedModel,
    table: i64,
    id: i64,
    name: &str,
    row: &PhysicalRow<Cell>,
    states: &States,
    linked: &mut LinkedInputs,
) -> Result<(Cell, Option<FieldState>), Status> {
    let (link, column) = model.columns.iter().find(|c| c.output == name)
        .and_then(|c| c.inputs.iter().find_map(|input| match input {
            Input::LinkedRow { link_column, column } => Some((link_column, column)),
            _ => None,
        })).ok_or_else(|| internal("Missing live projection input"))?;
    if let Some(state) = states.get(link) {
        return Ok((Cell::Empty, Some(state.clone())));
    }
    let Some(target_id) = row.get(link).and_then(Cell::link_id) else {
        return Ok((Cell::Empty, None));
    };
    let (link_id, target) = model.linked_table(table, link)?;
    let version = snapshot::saved_link_version(tx, link_id, row, Some(id)).await?;
    if version.is_none() && (model.is_live(link) || is_live(tx, target, Some(column)).await?) {
        return linked.read(tx, target, column, target_id, None).await;
    }
    // Preserve the projection engine's suspension, movement position and
    // currency handling. Only the state travels separately from its value.
    let state = waiting::at(tx, target, target_id, version).await?.remove(column);
    let value = if state.is_some() { Cell::Empty } else { row.get(name).cloned().unwrap_or(Cell::Empty) };
    Ok((value, state))
}

/// Let PostgreSQL use exactly the same aggregate expression and numeric
/// semantics for evaluated and stored inputs. Never coerce cells to text.
pub(crate) async fn aggregate(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    column: &str,
    ids: Vec<i64>,
    expression: &str,
    cast: &str,
    issue: &mut Option<FieldState>,
) -> Result<Option<PgRow>, Status> {
    let mappings = load_table_column_mappings(&mut **tx, table, &[]).await.map_err(internal)?;
    let mapping = mappings.iter().find(|c| c.physical_name == column)
        .ok_or_else(|| internal("Missing aggregate input"))?;
    let storage = Storage::of(&mapping.field_type).ok_or_else(|| internal("Missing aggregate storage"))?;
    let bound = BoundColumn { label: &mapping.display_name, storage, mapping: Some(mapping) };
    let mut args = PgArguments::default();
    let mut parameters = Vec::new();
    for (index, id) in ids.into_iter().enumerate() {
        let (cell, state) = read(tx, table, id, Some(column)).await?.take(column)?;
        waiting::merge(issue, state);
        bind_cell(&mut args, cell, &bound, "UTC")?;
        parameters.push(format!("(${}::{})", index + 1, storage.sql_type()));
    }
    if issue.is_some() {
        return Ok(None);
    }
    let values = parameters.join(", ");
    let sql = format!("SELECT {expression}{cast} AS value FROM (VALUES {values}) AS r(value)");
    sqlx::query_with(sqlx::AssertSqlSafe(sql), args)
        .fetch_one(&mut **tx).await.map(Some).map_err(internal)
}
