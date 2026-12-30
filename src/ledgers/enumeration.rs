//! Enum ledger: rows of other tables push one of a column's options, each
//! with its date, and the column holds the winner. The latest date wins; on
//! the same date the option declared later wins. With no push the column
//! holds its first option. A frozen row or owner still allows this column
//! to follow its pushes, while the row's calculated results wait for unlock.
//!
//! A final option wins over every date, and a column that holds one keeps it:
//! later pushes are stored but change nothing, and the push that set it cannot
//! be taken back.

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::table_definition::models::ColumnDeclaration;
use common::field_type::EnumLedgerOptions;
use jiff_sqlx::ToSqlx;
use std::collections::HashMap;

use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::{ContributionOrigin, TouchedTargets};
use crate::script_support::link_resolution::LinkResolver;
use crate::search::{SearchIndexOperation, enqueue_search_index_job};
use crate::steel::builtins::functions::EnumLedgerEffect;

#[derive(Clone, Debug, PartialEq, Eq)]
struct EnumTarget {
    table_definition_id: i64,
    table_name: String,
    display_name: String,
    row_id: i64,
    physical_column: String,
    options: EnumLedgerOptions,
    /// What the column held when the row was locked.
    held: String,
}

/// What one source row pushed before the change.
struct StoredPush {
    table_definition_id: i64,
    row_id: i64,
    physical_column: String,
    option: String,
}

impl StoredPush {
    fn reaches(&self, target: &EnumTarget) -> bool {
        self.table_definition_id == target.table_definition_id
            && self.row_id == target.row_id
            && self.physical_column == target.physical_column
    }
}

pub(crate) async fn reconcile_effects(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    source_table_definition_id: i64,
    source_row_id: i64,
    origin: ContributionOrigin,
    row_data: &PhysicalRow<Cell>,
    effects: &[EnumLedgerEffect],
    touched_targets: &mut TouchedTargets,
) -> Result<(), Status> {
    let existing_rows = sqlx::query!(
        r#"SELECT effect_index, target_table_definition_id, target_row_id,
                  target_physical_column, value
           FROM enum_ledger_contributions
           WHERE source_table_definition_id = $1
             AND source_row_id = $2
             AND script_id IS NOT DISTINCT FROM $3
             AND posting_column_id IS NOT DISTINCT FROM $4
           FOR UPDATE"#,
        source_table_definition_id,
        source_row_id,
        origin.script_id(),
        origin.posting_column_id(),
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load enum ledger contributions: {error}"))
    })?;
    let before = existing_rows
        .iter()
        .map(|row| StoredPush {
            table_definition_id: row.target_table_definition_id,
            row_id: row.target_row_id,
            physical_column: row.target_physical_column.clone(),
            option: row.value.clone(),
        })
        .collect::<Vec<_>>();
    let mut existing = existing_rows
        .into_iter()
        .map(|row| {
            (
                row.effect_index,
                (
                    row.target_table_definition_id,
                    row.target_row_id,
                    row.target_physical_column,
                ),
            )
        })
        .collect::<HashMap<_, _>>();
    let mut touched = Vec::<EnumTarget>::new();

    for (effect_index, effect) in effects.iter().enumerate() {
        let effect_index = i32::try_from(effect_index).map_err(|_| {
            crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-enum-ledger-too-many-effects",
            )
        })?;
        let target = resolve_target(
            tx,
            profile_name,
            source_table_definition_id,
            row_data,
            effect,
        )
        .await?;
        if target.options.position(&effect.option).is_none() {
            return Err(unknown_option(&target, &effect.option));
        }
        if let Some((previous_definition_id, previous_row_id, previous_column)) =
            existing.remove(&effect_index)
            && (previous_definition_id != target.table_definition_id
                || previous_row_id != target.row_id
                || previous_column != target.physical_column)
        {
            let previous = resolve_target_metadata(
                tx,
                profile_name,
                previous_definition_id,
                previous_row_id,
                &previous_column,
            )
            .await?;
            push_target(&mut touched, previous);
        }

        sqlx::query!(
            r#"INSERT INTO enum_ledger_contributions
               (source_table_definition_id, source_row_id, script_id, posting_column_id,
                effect_index, target_table_definition_id, target_row_id, target_physical_column,
                value, effective_on)
               VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
               ON CONFLICT ON CONSTRAINT enum_ledger_contributions_key
               DO UPDATE SET
                   target_table_definition_id = EXCLUDED.target_table_definition_id,
                   target_row_id = EXCLUDED.target_row_id,
                   target_physical_column = EXCLUDED.target_physical_column,
                   value = EXCLUDED.value,
                   effective_on = EXCLUDED.effective_on"#,
            source_table_definition_id,
            source_row_id,
            origin.script_id(),
            origin.posting_column_id(),
            effect_index,
            target.table_definition_id,
            target.row_id,
            &target.physical_column,
            &effect.option,
            effect.date.to_sqlx() as _,
        )
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to store enum ledger contribution: {error}"))
        })?;
        push_target(&mut touched, target);
    }

    for (effect_index, (target_definition_id, target_row_id, target_column)) in existing {
        let target = resolve_target_metadata(
            tx,
            profile_name,
            target_definition_id,
            target_row_id,
            &target_column,
        )
        .await?;
        sqlx::query!(
            r#"DELETE FROM enum_ledger_contributions
               WHERE source_table_definition_id = $1
                 AND source_row_id = $2
                 AND script_id IS NOT DISTINCT FROM $3
                 AND posting_column_id IS NOT DISTINCT FROM $4
                 AND effect_index = $5"#,
            source_table_definition_id,
            source_row_id,
            origin.script_id(),
            origin.posting_column_id(),
            effect_index,
        )
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to remove enum ledger contribution: {error}"))
        })?;
        push_target(&mut touched, target);
    }

    for target in touched {
        project_target(tx, profile_name, &target, &before, touched_targets).await?;
        touched_targets.rows.insert((target.table_definition_id, target.row_id));
    }
    Ok(())
}

pub(crate) async fn reverse_row_effects(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    source_table_definition_id: i64,
    source_row_id: i64,
    touched_targets: &mut TouchedTargets,
) -> Result<(), Status> {
    let rows = sqlx::query!(
        r#"SELECT target_table_definition_id, target_row_id, target_physical_column, value
           FROM enum_ledger_contributions
           WHERE source_table_definition_id = $1 AND source_row_id = $2
           FOR UPDATE"#,
        source_table_definition_id,
        source_row_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load enum ledger contributions: {error}"))
    })?;
    let mut before = Vec::with_capacity(rows.len());
    let mut touched = Vec::new();
    for row in rows {
        let target_column: String = row.target_physical_column;
        let target = resolve_target_metadata(
            tx,
            profile_name,
            row.target_table_definition_id,
            row.target_row_id,
            &target_column,
        )
        .await?;
        before.push(StoredPush {
            table_definition_id: target.table_definition_id,
            row_id: target.row_id,
            physical_column: target_column,
            option: row.value,
        });
        push_target(&mut touched, target);
    }
    sqlx::query!(
        r#"DELETE FROM enum_ledger_contributions
           WHERE source_table_definition_id = $1 AND source_row_id = $2"#,
        source_table_definition_id,
        source_row_id,
    )
    .execute(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to remove enum ledger contributions: {error}"))
    })?;
    for target in touched {
        project_target(tx, profile_name, &target, &before, touched_targets).await?;
        touched_targets.rows.insert((target.table_definition_id, target.row_id));
    }
    Ok(())
}

async fn resolve_target(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    source_table_definition_id: i64,
    row_data: &PhysicalRow<Cell>,
    effect: &EnumLedgerEffect,
) -> Result<EnumTarget, Status> {
    let resolved = LinkResolver::load(tx, source_table_definition_id)
        .await
        .and_then(|resolver| resolver.resolve_stored(&effect.target_table))
        .map_err(Status::from)?;
    let link = resolved.link.ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-enum-ledger-needs-link",
            &[("v0", effect.target_table.clone())],
        )
    })?;
    let row_id = row_data
        .get(&link.physical_name)
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-enum-ledger-needs-foreign-key",
                &[("v0", link.display_name.clone())],
            )
        })?
        .link_id()
        .ok_or_else(|| {
            crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-enum-ledger-invalid-foreign-key",
            )
        })?;
    if row_id <= 0 {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-enum-ledger-foreign-key-no-row",
        ));
    }
    resolve_target_metadata(
        tx,
        profile_name,
        resolved.target_table_id,
        row_id,
        &effect.target_column,
    )
    .await
}

async fn resolve_target_metadata(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_definition_id: i64,
    row_id: i64,
    physical_column: &str,
) -> Result<EnumTarget, Status> {
    let row = sqlx::query!(
        r#"SELECT target.table_name, target.columns, column_meta.display_name
           FROM table_definitions target
           JOIN schemas profile ON profile.id = target.schema_id
           JOIN table_definition_columns column_meta
             ON column_meta.table_definition_id = target.id
            AND column_meta.physical_name = $2
           WHERE target.id = $1 AND profile.name = $3 AND target.deleted = FALSE"#,
        table_definition_id,
        physical_column,
        profile_name,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to resolve enum ledger target: {error}"))
    })?
    .ok_or_else(|| {
        crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-enum-ledger-target-gone",
        )
    })?;
    let table_name: String = row.table_name;
    let display_name: String = row.display_name;
    let columns: serde_json::Value = row.columns;
    let columns: Vec<ColumnDeclaration> = crate::table_script::validation::read_columns(columns)
        .map_err(|error| {
            crate::error::internal(format!("Failed to parse enum ledger metadata: {error}"))
        })?;
    let column = columns
        .iter()
        .find(|column| column.name == display_name)
        .ok_or_else(|| {
            crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-enum-ledger-column-gone",
            )
        })?;
    let options = column
        .field_type
        .enum_ledger_options()
        .cloned()
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-enum-ledger-not-backed",
                &[("v0", table_name.clone()), ("v1", display_name.clone())],
            )
        })?;
    let held = lock_target(tx, profile_name, &table_name, row_id, physical_column).await?;
    Ok(EnumTarget {
        table_definition_id,
        table_name,
        display_name,
        row_id,
        physical_column: physical_column.to_string(),
        options,
        held,
    })
}

/// Locks the target row and returns what its column holds. Retirement also
/// freezes the row, so check it separately from ordinary freezes.
async fn lock_target(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
    row_id: i64,
    physical_column: &str,
) -> Result<String, Status> {
    let sql = format!(
        "SELECT deleted, retired_at IS NOT NULL, {} FROM {}.{} WHERE id = $1 FOR NO KEY UPDATE",
        quote_identifier(physical_column),
        quote_identifier(profile_name),
        quote_identifier(table_name)
    );
    let (deleted, retired, held) = sqlx::query_as::<_, (bool, bool, String)>(sqlx::AssertSqlSafe(sql))
        .bind(row_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to lock enum ledger target: {error}"))
        })?
        .ok_or_else(|| {
            crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-enum-ledger-row-missing",
            )
        })?;
    if deleted {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-enum-ledger-row-deleted",
        ));
    }
    if retired {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-lifecycle-already-retired",
        ));
    }
    Ok(held)
}

/// Writes the winning option to the target. `before` is what the source row
/// pushed before the change, to notice when it takes back a final option.
async fn project_target(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    target: &EnumTarget,
    before: &[StoredPush],
    touched: &mut TouchedTargets,
) -> Result<(), Status> {
    let pushes = sqlx::query!(
        r#"SELECT value, effective_on AS "effective_on: jiff_sqlx::Date"
           FROM enum_ledger_contributions
           WHERE target_table_definition_id = $1
             AND target_row_id = $2
             AND target_physical_column = $3"#,
        target.table_definition_id,
        target.row_id,
        &target.physical_column,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load enum ledger pushes: {error}"))
    })?;
    let value = if target.options.is_final(&target.held) {
        let set_it = before.iter().any(|push| push.reaches(target) && push.option == target.held);
        if set_it && !pushes.iter().any(|push| push.value == target.held) {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-enum-ledger-final",
                &[
                    ("v0", target.held.clone()),
                    ("v1", target.table_name.clone()),
                    ("v2", target.display_name.clone()),
                ],
            ));
        }
        target.held.as_str()
    } else {
        winning_option(
            &target.options,
            pushes
                .iter()
                .map(|push| (push.value.as_str(), push.effective_on.to_jiff())),
        )
        .map_err(|option| unknown_option(target, option))?
    };
    let update = format!(
        "UPDATE {}.{} SET {} = $1 WHERE id = $2 AND {} IS DISTINCT FROM $1",
        quote_identifier(profile_name),
        quote_identifier(&target.table_name),
        quote_identifier(&target.physical_column),
        quote_identifier(&target.physical_column)
    );
    crate::tables_data::row_locks::guard_enum_ledger_projection(
        tx,
        target.table_definition_id,
        target.row_id,
        &target.physical_column,
        touched.pass.as_deref(),
    )
    .await?;
    let updated = sqlx::query(sqlx::AssertSqlSafe(update))
        .bind(value)
        .bind(target.row_id)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::tables_data::row_locks::immutability_status(&error).unwrap_or_else(|| {
                crate::error::internal(format!("Failed to project enum ledger value: {error}"))
            })
        })?;
    if updated.rows_affected() == 0 {
        return Ok(());
    }
    touched.changes.push((
        (target.table_definition_id, target.row_id), target.physical_column.clone(),
        Cell::Text(target.held.clone()), Cell::Text(value.to_owned()),
    ));
    enqueue_search_index_job(
        tx,
        profile_name,
        &target.table_name,
        target.row_id,
        SearchIndexOperation::Upsert,
    )
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to persist enum ledger target indexing job: {error}"
        ))
    })?;
    Ok(())
}

/// The option the column holds: a final one, then the push with the latest
/// date, and on the same date the option declared later. With no push, the
/// first option. A push of an option the column does not declare is returned
/// as the error.
fn winning_option<'a>(
    options: &'a EnumLedgerOptions,
    pushes: impl IntoIterator<Item = (&'a str, jiff::civil::Date)>,
) -> Result<&'a str, &'a str> {
    let mut winner: Option<(bool, jiff::civil::Date, usize)> = None;
    for (option, date) in pushes {
        let position = options.position(option).ok_or(option)?;
        let push = (options.is_final(option), date, position);
        if winner.is_none_or(|current| push > current) {
            winner = Some(push);
        }
    }
    Ok(match winner {
        Some((_, _, position)) => options.as_slice()[position].as_str(),
        None => options.default_option().unwrap_or_default(),
    })
}

fn unknown_option(target: &EnumTarget, option: &str) -> Status {
    crate::i18n::status_args(
        tonic::Code::InvalidArgument,
        "server-enum-ledger-unknown-option",
        &[
            ("v0", option.to_string()),
            ("v1", target.table_name.clone()),
            ("v2", target.display_name.clone()),
            ("v3", target.options.as_slice().join(", ")),
        ],
    )
}

fn push_target(targets: &mut Vec<EnumTarget>, target: EnumTarget) {
    if !targets.iter().any(|existing| existing == &target) {
        targets.push(target);
    }
}

#[cfg(test)]
mod tests {
    use super::winning_option;
    use common::field_type::EnumLedgerOptions;
    use jiff::civil::date;

    fn warehouse() -> EnumLedgerOptions {
        EnumLedgerOptions::new(["expected", "received", "picked", "shipped", "returned"]).unwrap()
    }

    #[test]
    fn no_push_holds_the_first_option() {
        assert_eq!(winning_option(&warehouse(), []), Ok("expected"));
    }

    #[test]
    fn the_latest_date_wins_even_over_a_later_option() {
        let options = warehouse();
        let pushes = [
            ("shipped", date(2026, 11, 5)),
            ("returned", date(2026, 11, 6)),
            ("received", date(2026, 11, 7)),
        ];
        assert_eq!(winning_option(&options, pushes), Ok("received"));
    }

    #[test]
    fn on_the_same_date_the_later_option_wins() {
        let options = warehouse();
        let pushes = [
            ("shipped", date(2026, 11, 5)),
            ("picked", date(2026, 11, 5)),
            ("received", date(2026, 11, 4)),
        ];
        assert_eq!(winning_option(&options, pushes), Ok("shipped"));
    }

    #[test]
    fn a_final_option_wins_over_a_later_date() {
        let options = EnumLedgerOptions::new(["e", "k", "fs!"]).unwrap();
        let pushes = [("fs", date(2026, 11, 5)), ("k", date(2026, 11, 7))];
        assert_eq!(winning_option(&options, pushes), Ok("fs"));
    }

    #[test]
    fn an_undeclared_option_is_refused() {
        let options = warehouse();
        let pushes = [("lost", date(2026, 11, 5))];
        assert_eq!(winning_option(&options, pushes), Err("lost"));
    }
}
