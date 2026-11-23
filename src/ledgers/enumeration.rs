//! Enum ledger: rows of other tables push one of a column's options, each
//! with its date, and the column holds the winner. The latest date wins; on
//! the same date the option declared later wins. With no push the column
//! holds its first option.

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::table_definition::models::ColumnDeclaration;
use common::field_type::EnumLedgerOptions;
use std::collections::{BTreeSet, HashMap};

use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use super::{ContributionOrigin, TouchedTarget};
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
}

pub(crate) async fn reconcile_effects(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    source_table_definition_id: i64,
    source_row_id: i64,
    origin: ContributionOrigin,
    row_data: &PhysicalRow<Cell>,
    effects: &[EnumLedgerEffect],
    touched_targets: &mut BTreeSet<TouchedTarget>,
) -> Result<(), Status> {
    let existing_rows = sqlx::query(
        r#"SELECT effect_index, target_table_definition_id, target_row_id,
                  target_physical_column
           FROM enum_ledger_contributions
           WHERE source_table_definition_id = $1
             AND source_row_id = $2
             AND script_id IS NOT DISTINCT FROM $3
             AND posting_column_id IS NOT DISTINCT FROM $4
           FOR UPDATE"#,
    )
    .bind(source_table_definition_id)
    .bind(source_row_id)
    .bind(origin.script_id())
    .bind(origin.posting_column_id())
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load enum ledger contributions: {error}"))
    })?;
    let mut existing = existing_rows
        .into_iter()
        .map(|row| {
            Ok((
                row.try_get::<i32, _>("effect_index")
                    .map_err(internal_row_error)?,
                (
                    row.try_get::<i64, _>("target_table_definition_id")
                        .map_err(internal_row_error)?,
                    row.try_get::<i64, _>("target_row_id")
                        .map_err(internal_row_error)?,
                    row.try_get::<String, _>("target_physical_column")
                        .map_err(internal_row_error)?,
                ),
            ))
        })
        .collect::<Result<HashMap<_, _>, Status>>()?;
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

        sqlx::query(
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
        )
        .bind(source_table_definition_id)
        .bind(source_row_id)
        .bind(origin.script_id())
        .bind(origin.posting_column_id())
        .bind(effect_index)
        .bind(target.table_definition_id)
        .bind(target.row_id)
        .bind(&target.physical_column)
        .bind(&effect.option)
        .bind(jiff_sqlx::Date::from(effect.date))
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
        sqlx::query(
            r#"DELETE FROM enum_ledger_contributions
               WHERE source_table_definition_id = $1
                 AND source_row_id = $2
                 AND script_id IS NOT DISTINCT FROM $3
                 AND posting_column_id IS NOT DISTINCT FROM $4
                 AND effect_index = $5"#,
        )
        .bind(source_table_definition_id)
        .bind(source_row_id)
        .bind(origin.script_id())
        .bind(origin.posting_column_id())
        .bind(effect_index)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to remove enum ledger contribution: {error}"))
        })?;
        push_target(&mut touched, target);
    }

    for target in touched {
        project_target(tx, profile_name, &target).await?;
        touched_targets.insert((target.table_definition_id, target.row_id));
    }
    Ok(())
}

pub(crate) async fn reverse_row_effects(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    source_table_definition_id: i64,
    source_row_id: i64,
    touched_targets: &mut BTreeSet<TouchedTarget>,
) -> Result<(), Status> {
    let rows = sqlx::query(
        r#"SELECT target_table_definition_id, target_row_id, target_physical_column
           FROM enum_ledger_contributions
           WHERE source_table_definition_id = $1 AND source_row_id = $2
           FOR UPDATE"#,
    )
    .bind(source_table_definition_id)
    .bind(source_row_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load enum ledger contributions: {error}"))
    })?;
    let mut touched = Vec::new();
    for row in rows {
        let target_column: String = row
            .try_get("target_physical_column")
            .map_err(internal_row_error)?;
        let target = resolve_target_metadata(
            tx,
            profile_name,
            row.try_get("target_table_definition_id")
                .map_err(internal_row_error)?,
            row.try_get("target_row_id").map_err(internal_row_error)?,
            &target_column,
        )
        .await?;
        push_target(&mut touched, target);
    }
    sqlx::query(
        r#"DELETE FROM enum_ledger_contributions
           WHERE source_table_definition_id = $1 AND source_row_id = $2"#,
    )
    .bind(source_table_definition_id)
    .bind(source_row_id)
    .execute(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to remove enum ledger contributions: {error}"))
    })?;
    for target in touched {
        project_target(tx, profile_name, &target).await?;
        touched_targets.insert((target.table_definition_id, target.row_id));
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
    let row = sqlx::query(
        r#"SELECT target.table_name, target.columns, column_meta.display_name
           FROM active_table_definitions target
           JOIN schemas profile ON profile.id = target.schema_id
           JOIN table_definition_columns column_meta
             ON column_meta.table_definition_id = target.id
            AND column_meta.physical_name = $2
           WHERE target.id = $1 AND profile.name = $3"#,
    )
    .bind(table_definition_id)
    .bind(physical_column)
    .bind(profile_name)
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
    let table_name: String = row.try_get("table_name").map_err(internal_row_error)?;
    let display_name: String = row.try_get("display_name").map_err(internal_row_error)?;
    let columns: serde_json::Value = row.try_get("columns").map_err(internal_row_error)?;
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
    let target = EnumTarget {
        table_definition_id,
        table_name,
        display_name,
        row_id,
        physical_column: physical_column.to_string(),
        options,
    };
    lock_target(tx, profile_name, &target).await?;
    Ok(target)
}

async fn lock_target(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    target: &EnumTarget,
) -> Result<(), Status> {
    let sql = format!(
        "SELECT deleted FROM {}.{} WHERE id = $1 FOR NO KEY UPDATE",
        quote_identifier(profile_name),
        quote_identifier(&target.table_name)
    );
    let deleted = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(sql))
        .bind(target.row_id)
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
    Ok(())
}

async fn project_target(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    target: &EnumTarget,
) -> Result<(), Status> {
    let pushes = sqlx::query_as::<_, (String, jiff_sqlx::Date)>(
        r#"SELECT value, effective_on
           FROM enum_ledger_contributions
           WHERE target_table_definition_id = $1
             AND target_row_id = $2
             AND target_physical_column = $3"#,
    )
    .bind(target.table_definition_id)
    .bind(target.row_id)
    .bind(&target.physical_column)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load enum ledger pushes: {error}"))
    })?;
    let value = winning_option(
        &target.options,
        pushes
            .iter()
            .map(|(option, date)| (option.as_str(), date.to_jiff())),
    )
    .map_err(|option| unknown_option(target, option))?;
    let update = format!(
        "UPDATE {}.{} SET {} = $1 WHERE id = $2 AND {} IS DISTINCT FROM $1",
        quote_identifier(profile_name),
        quote_identifier(&target.table_name),
        quote_identifier(&target.physical_column),
        quote_identifier(&target.physical_column)
    );
    let updated = sqlx::query(sqlx::AssertSqlSafe(update))
        .bind(value)
        .bind(target.row_id)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to project enum ledger value: {error}"))
        })?;
    if updated.rows_affected() == 0 {
        return Ok(());
    }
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

/// The option the column holds: the push with the latest date, and on the
/// same date the option declared later. With no push, the first option. A
/// push of an option the column does not declare is returned as the error.
fn winning_option<'a>(
    options: &'a EnumLedgerOptions,
    pushes: impl IntoIterator<Item = (&'a str, jiff::civil::Date)>,
) -> Result<&'a str, &'a str> {
    let mut winner: Option<(jiff::civil::Date, usize)> = None;
    for (option, date) in pushes {
        let position = options.position(option).ok_or(option)?;
        if winner.is_none_or(|current| (date, position) > current) {
            winner = Some((date, position));
        }
    }
    Ok(match winner {
        Some((_, position)) => options.as_slice()[position].as_str(),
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

fn internal_row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Failed to read enum ledger contribution: {error}"))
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
    fn an_undeclared_option_is_refused() {
        let options = warehouse();
        let pushes = [("lost", date(2026, 11, 5))];
        assert_eq!(winning_option(&options, pushes), Err("lost"));
    }
}
