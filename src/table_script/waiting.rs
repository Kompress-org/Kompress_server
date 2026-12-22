//! Persist only unresolved inputs. NULL by itself still means Empty.
use std::collections::{BTreeMap, HashMap};

use common::proto::kompress::tables_data::{FieldState, ValueState};
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use sqlx::{PgConnection, Postgres, Transaction, types::Json};
use tonic::Status;

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::error::internal;
use crate::steel::snapshot::saved_link_version;
use crate::tables_data::operations::link_positions::{self, LinkPosition};

pub(crate) type States = HashMap<String, FieldState>;
pub(crate) const SNAPSHOT: &str = "$waiting";

/// A copy of several unresolved inputs must block the earliest affected period.
/// An unknown date blocks every period. Invalid always dominates Waiting.
pub(crate) fn merge(current: &mut Option<FieldState>, next: Option<FieldState>) {
    let basis = |state: &FieldState| state.basis_date.as_deref().and_then(|date| date.parse::<Date>().ok());
    if let Some(state) = next
        && (state.state == ValueState::Invalid as i32 || current.as_ref().is_none_or(|old| {
            old.state != ValueState::Invalid as i32 && basis(&state) < basis(old)
        }))
    {
        *current = Some(state);
    }
}

pub(crate) fn blocked(state: &FieldState) -> Status {
    crate::i18n::status_args(
        tonic::Code::FailedPrecondition,
        "server-calculation-blocked",
        &[
            ("v0", state.source_column.clone()),
            ("v1", state.source_table.clone()),
            ("v2", state.source_id.to_string()),
            ("v3", state.reason.clone()),
        ],
    )
}

pub(crate) async fn load(conn: &mut PgConnection, table: i64, row: i64) -> Result<States, Status> {
    let rows = sqlx::query_as::<_, (String, String, String, i64, String, Option<jiff_sqlx::Date>)>(
        "SELECT target_column, reason, source_table, source_id, source_column, basis_date
         FROM table_row_waiting WHERE table_definition_id = $1 AND row_id = $2",
    ).bind(table).bind(row).fetch_all(conn).await.map_err(internal)?;
    Ok(rows.into_iter().map(|(key, reason, source_table, source_id, source_column, date)| {
        (key, FieldState {
            state: ValueState::Waiting.into(), reason, source_table, source_id, source_column,
            basis_date: date.map(|d| d.to_jiff().to_string()),
        })
    }).collect())
}

/// A version can be pinned while it is still current. Once saved, a pin
/// always reads its own absence or presence of waiting values.
pub(crate) async fn at(
    conn: &mut PgConnection,
    table: i64,
    row: i64,
    version: Option<i64>,
) -> Result<States, Status> {
    if let Some(version) = version
        && let Some(Json(saved)) = sqlx::query_scalar::<_, Json<States>>(
            "SELECT COALESCE(snapshot -> $4::text, '{}'::jsonb) FROM table_row_versions
             WHERE table_definition_id = $1 AND source_row_id = $2 AND version_number = $3",
        ).bind(table).bind(row).bind(version).bind(SNAPSHOT)
            .fetch_optional(&mut *conn).await.map_err(internal)?
    {
        return Ok(saved);
    }
    load(conn, table, row).await
}

pub(crate) async fn save(
    conn: &mut PgConnection,
    table: i64,
    row: i64,
    states: &States,
) -> Result<(), Status> {
    for state in states.values() {
        if !matches!(ValueState::try_from(state.state), Ok(ValueState::Waiting)) {
            return Err(blocked(state));
        }
    }
    sqlx::query("DELETE FROM table_row_waiting WHERE table_definition_id = $1 AND row_id = $2")
        .bind(table).bind(row).execute(&mut *conn).await.map_err(internal)?;
    for (name, state) in states {
        let basis = state.basis_date.as_deref().map(str::parse::<Date>).transpose().map_err(internal)?;
        sqlx::query(
            "INSERT INTO table_row_waiting
                 (table_definition_id, row_id, target_column, reason, source_table, source_id, source_column, basis_date)
             SELECT $1, $2, $3, $4, $5, $6, $7, $8
             WHERE NOT EXISTS (SELECT 1 FROM table_live_columns live
                               JOIN table_definition_columns c ON c.id = live.column_id
                               WHERE c.table_definition_id = $1 AND c.physical_name = $3)",
        )
        .bind(table).bind(row).bind(name).bind(&state.reason).bind(&state.source_table)
        .bind(if state.source_id == 0 { row } else { state.source_id })
        .bind(&state.source_column).bind(basis.map(|d| d.to_sqlx()))
        .execute(&mut *conn).await.map_err(internal)?;
    }
    Ok(())
}

pub(crate) async fn public(
    conn: &mut PgConnection,
    table: i64,
    states: &States,
) -> Result<States, Status> {
    let mut result = States::new();
    for (column, state) in states {
        let names = sqlx::query_as::<_, (String, Option<String>)>(
            "SELECT output.display_name, origin.display_name
             FROM table_definition_columns output
             JOIN table_definitions t ON t.id = output.table_definition_id
             LEFT JOIN active_table_definitions source ON source.schema_id = t.schema_id AND source.table_name = $3
             LEFT JOIN table_definition_columns origin ON origin.table_definition_id = source.id AND origin.physical_name = $4
             WHERE output.table_definition_id = $1 AND output.physical_name = $2",
        ).bind(table).bind(column).bind(&state.source_table).bind(&state.source_column)
            .fetch_optional(&mut *conn).await.map_err(internal)?;
        if let Some((alias, origin)) = names {
            let mut exposed = state.clone();
            if let Some(origin) = origin {
                exposed.source_column = origin;
            }
            result.insert(alias, exposed);
        }
    }
    Ok(result)
}

/// Resolve the same version as the value, including suspended LOOKUPs.
/// In particular a link to a genuinely empty amount is *not* pending.
pub(crate) async fn project(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    row_id: Option<i64>,
    row: &PhysicalRow<Cell>,
    changed: &[crate::tables_data::operations::link_projections::ProjectionWrite],
    planned: Option<&BTreeMap<String, Option<LinkPosition>>>,
    states: &mut States,
) -> Result<(), Status> {
    use common::proto::kompress::table_definition::LinkMode;
    let projections = sqlx::query_as::<_, (String, i64, String, i64, String, i16, String)>(
        "SELECT output.physical_name, link.id, link.physical_name, source.table_definition_id, source.physical_name,
                p.mode, edge.version_column_name
         FROM table_definition_link_projections p
         JOIN table_definition_columns output ON output.id = p.output_column_id
         JOIN table_definition_columns link ON link.id = p.link_column_id
         JOIN table_definition_links edge ON edge.column_id = link.id
         JOIN table_definition_columns source ON source.id = p.source_column_id
         WHERE output.table_definition_id = $1 ORDER BY output.ordinal",
    ).bind(table).fetch_all(&mut **tx).await.map_err(internal)?;
    let positions = match row_id {
        Some(id) => link_positions::stored(tx, table, id).await?,
        None => Default::default(),
    };
    // A selective refresh changes the field's pin before it is saved. An
    // explicit removal returns the field to the link's default position.
    let position = |key: &str| match planned.and_then(|changes| changes.get(key)) {
        Some(next) => next.as_ref(),
        None => positions.get(key),
    };
    for (output, link_id, link, target, column, mode, version_key) in projections {
        let copied = crate::table_definition::models::parse_link_mode(mode)? == LinkMode::Copied;
        states.remove(&output);
        if let Some(state) = states.get(&link).cloned() {
            states.insert(output, state);
        } else if let Some(id) = row.get(&link).and_then(Cell::link_id) {
            let pin = crate::catalog::shared::link_paths::field_position_key(&version_key, &output);
            let writing = changed.iter().any(|change| change.output_physical_name == output);
            let captured = position(&pin).or_else(|| position(&version_key))
                .filter(|p| copied && (!writing || planned.is_some()) && p.id == id && p.table == target);
            if let Some(cell) = captured.and_then(|p| p.cells.get(&column)) {
                if let Some(state) = &cell.state {
                    states.insert(output, state.clone());
                }
                continue;
            }
            let version = if let Some(position) = captured {
                Some(position.version)
            } else if copied && let Some(Cell::Integer(version)) = row.get(&version_key) {
                Some(*version)
            } else {
                saved_link_version(tx, link_id, row, row_id).await?
            };
            let state = if super::live::is_live(tx, target, Some(&column)).await?
                && (version.is_none() || (writing && captured.is_none()))
            {
                super::live::read(tx, target, id, Some(&column)).await?.take(&column)?.1
            } else {
                at(tx, target, id, version).await?.remove(&column)
            };
            if let Some(state) = state {
                states.insert(output, state);
            }
        }
    }
    Ok(())
}

pub(crate) fn hide_source(state: &mut FieldState) {
    state.source_table.clear();
    state.source_id = 0;
    state.source_column.clear();
    state.basis_date = None;
    state.reason = crate::i18n::text("server-calculation-restricted-source");
}

pub(crate) async fn redact(
    conn: &mut PgConnection,
    table: i64,
    states: &mut States,
    readable: Option<&std::collections::HashSet<i64>>,
) -> Result<(), Status> {
    let Some(readable) = readable else { return Ok(()) };
    for state in states.values_mut() {
        let source = sqlx::query_scalar::<_, i64>(
            "SELECT source.id FROM active_table_definitions origin
             JOIN active_table_definitions source ON source.schema_id = origin.schema_id
             WHERE origin.id = $1 AND source.table_name = $2",
        ).bind(table).bind(&state.source_table).fetch_optional(&mut *conn).await.map_err(internal)?;
        if !source.is_some_and(|id| id == table || readable.contains(&id)) {
            hide_source(state);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_copied_total_keeps_the_earliest_missing_rate_until_all_its_inputs_settle() {
        let waiting = |date: &str| FieldState {
            basis_date: Some(date.into()), state: ValueState::Waiting.into(), ..Default::default()
        };
        let mut state = Some(waiting("2026-12-01"));
        merge(&mut state, Some(waiting("2026-11-25")));
        merge(&mut state, Some(waiting("2026-12-03")));
        assert_eq!(state, Some(waiting("2026-11-25")));
        merge(&mut state, Some(FieldState { state: ValueState::Invalid.into(), ..Default::default() }));
        merge(&mut state, Some(waiting("2026-10-01")));
        assert_eq!(state.unwrap().state, ValueState::Invalid as i32);
    }

    #[test]
    fn restricted_inputs_keep_the_state_without_source_identifiers_or_details() {
        let mut state = FieldState {
            state: ValueState::Invalid.into(),
            reason: "secret formula".into(), source_table: "payments".into(),
            source_id: 57, source_column: "amount".into(),
            basis_date: Some("2026-11-25".into()),
        };
        hide_source(&mut state);
        assert!(state.source_table.is_empty() && state.source_column.is_empty());
        assert_eq!(state.source_id, 0);
        assert!(state.basis_date.is_none());
        assert_eq!(state.state, ValueState::Invalid as i32);
        assert!(!state.reason.contains("secret"));
    }
}

/// Use the date carried by each waiting value. A copied value can outlive
/// the original revision, its owner, or even the source itself.
pub(crate) async fn require_settled_until(
    conn: &mut PgConnection,
    schema: i64,
    until: Date,
) -> Result<(), Status> {
    let blocked = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (
             SELECT 1 FROM table_row_waiting w
             JOIN active_table_definitions holder ON holder.id = w.table_definition_id
             WHERE holder.schema_id = $1 AND (w.basis_date IS NULL OR w.basis_date <= $2)
         )",
    ).bind(schema).bind(until.to_sqlx()).fetch_one(conn).await.map_err(internal)?;
    if blocked {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-calculation-rate-waiting"));
    }
    Ok(())
}

/// Show the affected record, even when the quote it copied has since settled.
/// A pending rate can also hold up many formulas on the same row.
pub(crate) async fn period_records(
    conn: &mut PgConnection,
    schema: i64,
    until: Date,
    role: Option<&str>,
) -> Result<Vec<common::proto::kompress::common::WaitingRecord>, Status> {
    use common::proto::kompress::common::WaitingRecord;

    let rows = sqlx::query_as::<_, (i64, String, i64, Option<String>, Option<jiff_sqlx::Date>, String, Option<i64>)>(
        "SELECT DISTINCT ON (holder.id, w.row_id, w.basis_date, w.source_table, w.source_id, w.source_column)
                holder.id, holder.table_name, w.row_id, output.display_name, w.basis_date, w.reason, origin.id
         FROM table_row_waiting w
         JOIN active_table_definitions holder ON holder.id = w.table_definition_id
         LEFT JOIN table_definition_columns output ON output.table_definition_id = holder.id
             AND output.physical_name = w.target_column
         LEFT JOIN active_table_definitions origin ON origin.schema_id = holder.schema_id
             AND origin.table_name = w.source_table
         WHERE holder.schema_id = $1 AND (w.basis_date IS NULL OR w.basis_date <= $2)
         ORDER BY holder.id, w.row_id, w.basis_date, w.source_table, w.source_id, w.source_column,
                  (holder.id = origin.id AND w.target_column = w.source_column) DESC, output.ordinal",
    ).bind(schema).bind(until.to_sqlx()).fetch_all(&mut *conn).await.map_err(internal)?;
    let mut access = HashMap::new();
    let mut restricted = false;
    let mut records = Vec::new();
    for (table, table_name, record_id, column, date, reason, origin) in rows {
        if let Some(role) = role {
            for id in [Some(table), origin].into_iter().flatten() {
                if let std::collections::hash_map::Entry::Vacant(slot) = access.entry(id) {
                    slot.insert(match crate::auth::rbac::authorize_catalogue_read_on(conn, role, id).await {
                        Ok(()) => true,
                        Err(error) if error.code() == tonic::Code::PermissionDenied => false,
                        Err(error) => return Err(error),
                    });
                }
            }
            if !access[&table] || !origin.is_some_and(|id| access[&id]) {
                restricted = true;
                continue;
            }
        }
        records.push(WaitingRecord {
            table_name, record_id, column_name: column.unwrap_or_default(), reason,
            basis_date: date.map(|d| d.to_jiff().to_string()).unwrap_or_default(),
        });
    }
    if restricted {
        records.push(WaitingRecord {
            reason: crate::i18n::text("server-calculation-restricted-source"), ..Default::default()
        });
    }
    Ok(records)
}
