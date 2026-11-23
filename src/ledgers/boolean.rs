use crate::table_definition::models::ColumnDeclaration;
use common::field_type::FieldType;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::schema_qualifier::quote_identifier;
use std::collections::{BTreeSet, HashMap};

use common::proto::komp_ac::table_definition::BooleanLedgerOperator;
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use super::{ContributionOrigin, TouchedTarget};
use crate::script_support::link_resolution::LinkResolver;
use crate::search::{SearchIndexOperation, enqueue_search_index_job};
use crate::steel::builtins::functions::BooleanLedgerEffect;

#[derive(Clone, Debug, PartialEq, Eq)]
struct BooleanTarget {
    table_definition_id: i64,
    table_name: String,
    row_id: i64,
    physical_column: String,
    operator: BooleanLedgerOperator,
}

pub(crate) async fn reconcile_effects(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    source_table_definition_id: i64,
    source_row_id: i64,
    origin: ContributionOrigin,
    row_data: &PhysicalRow<Cell>,
    effects: &[BooleanLedgerEffect],
    touched_targets: &mut BTreeSet<TouchedTarget>,
) -> Result<(), Status> {
    let existing_rows = sqlx::query(
        r#"SELECT effect_index, target_table_definition_id, target_row_id,
                  target_physical_column
           FROM boolean_ledger_contributions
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
        crate::error::internal(format!(
            "Failed to load Boolean ledger contributions: {error}"
        ))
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
    let mut touched = Vec::<BooleanTarget>::new();

    for (effect_index, effect) in effects.iter().enumerate() {
        let effect_index = i32::try_from(effect_index).map_err(|_| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-7858c2ab0c5c")
        })?;
        let target = resolve_target(
            tx,
            profile_name,
            source_table_definition_id,
            row_data,
            effect,
        )
        .await?;
        if let Some((previous_definition_id, previous_row_id, previous_column)) =
            existing.remove(&effect_index)
            && (previous_definition_id != target.table_definition_id
                || previous_row_id != target.row_id
                || previous_column != target.physical_column)
        {
            let previous = resolve_stored_target(
                tx,
                profile_name,
                previous_definition_id,
                previous_row_id,
                previous_column,
            )
            .await?;
            push_target(&mut touched, previous);
        }

        sqlx::query(
            r#"INSERT INTO boolean_ledger_contributions
               (source_table_definition_id, source_row_id, script_id, posting_column_id,
                effect_index, target_table_definition_id, target_row_id, target_physical_column,
                value)
               VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
               ON CONFLICT ON CONSTRAINT boolean_ledger_contributions_key
               DO UPDATE SET
                   target_table_definition_id = EXCLUDED.target_table_definition_id,
                   target_row_id = EXCLUDED.target_row_id,
                   target_physical_column = EXCLUDED.target_physical_column,
                   value = EXCLUDED.value"#,
        )
        .bind(source_table_definition_id)
        .bind(source_row_id)
        .bind(origin.script_id())
        .bind(origin.posting_column_id())
        .bind(effect_index)
        .bind(target.table_definition_id)
        .bind(target.row_id)
        .bind(&target.physical_column)
        .bind(effect.value)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to store Boolean ledger contribution: {error}"
            ))
        })?;
        push_target(&mut touched, target);
    }

    for (effect_index, (target_definition_id, target_row_id, target_column)) in existing {
        let target = resolve_stored_target(
            tx,
            profile_name,
            target_definition_id,
            target_row_id,
            target_column,
        )
        .await?;
        sqlx::query(
            r#"DELETE FROM boolean_ledger_contributions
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
            crate::error::internal(format!(
                "Failed to remove Boolean ledger contribution: {error}"
            ))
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
           FROM boolean_ledger_contributions
           WHERE source_table_definition_id = $1 AND source_row_id = $2
           FOR UPDATE"#,
    )
    .bind(source_table_definition_id)
    .bind(source_row_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to load Boolean ledger contributions: {error}"
        ))
    })?;
    let mut touched = Vec::new();
    for row in rows {
        let target = resolve_stored_target(
            tx,
            profile_name,
            row.try_get("target_table_definition_id")
                .map_err(internal_row_error)?,
            row.try_get("target_row_id").map_err(internal_row_error)?,
            row.try_get("target_physical_column")
                .map_err(internal_row_error)?,
        )
        .await?;
        push_target(&mut touched, target);
    }
    sqlx::query(
        r#"DELETE FROM boolean_ledger_contributions
           WHERE source_table_definition_id = $1 AND source_row_id = $2"#,
    )
    .bind(source_table_definition_id)
    .bind(source_row_id)
    .execute(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to remove Boolean ledger contributions: {error}"
        ))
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
    effect: &BooleanLedgerEffect,
) -> Result<BooleanTarget, Status> {
    let resolved = LinkResolver::load(tx, source_table_definition_id)
        .await
        .and_then(|resolver| resolver.resolve_stored(&effect.target_table))
        .map_err(Status::from)?;
    let link = resolved.link.ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-5557ca4ced9e",
            &[("v0", format!("{}", effect.target_table))],
        )
    })?;
    let row_id = row_data
        .get(&link.physical_name)
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-09f3081c2096",
                &[("v0", format!("{}", link.display_name))],
            )
        })?
        .link_id()
        .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-28e8d267c235"))?;
    if row_id <= 0 {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-70f17703b09d",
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

async fn resolve_stored_target(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_definition_id: i64,
    row_id: i64,
    physical_column: String,
) -> Result<BooleanTarget, Status> {
    resolve_target_metadata(
        tx,
        profile_name,
        table_definition_id,
        row_id,
        &physical_column,
    )
    .await
}

async fn resolve_target_metadata(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_definition_id: i64,
    row_id: i64,
    physical_column: &str,
) -> Result<BooleanTarget, Status> {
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
        crate::error::internal(format!("Failed to resolve Boolean ledger target: {error}"))
    })?
    .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-e99dd9dcc79f"))?;
    let table_name: String = row.try_get("table_name").map_err(internal_row_error)?;
    let display_name: String = row.try_get("display_name").map_err(internal_row_error)?;
    let columns: serde_json::Value = row.try_get("columns").map_err(internal_row_error)?;
    let columns: Vec<ColumnDeclaration> = crate::table_script::validation::read_columns(columns).map_err(|error| {
        crate::error::internal(format!("Failed to parse Boolean ledger metadata: {error}"))
    })?;
    let column = columns
        .iter()
        .find(|column| column.name == display_name)
        .ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-01e034aceffa")
        })?;
    if column.quantity_ledger
        || column.field_type != FieldType::Boolean
        || !crate::table_definition::models::has_boolean_ledger(column)
    {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-d0640349e6c4",
            &[
                ("v0", format!("{}", table_name)),
                ("v1", format!("{}", display_name)),
            ],
        ));
    }
    let operator = BooleanLedgerOperator::try_from(column.boolean_ledger)
        .map_err(|_| crate::i18n::status(tonic::Code::FailedPrecondition, "server-fbb968e0c986"))?;
    if !matches!(
        operator,
        BooleanLedgerOperator::Any | BooleanLedgerOperator::All
    ) {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-d39034e3a091",
        ));
    }
    let target = BooleanTarget {
        table_definition_id,
        table_name,
        row_id,
        physical_column: physical_column.to_string(),
        operator,
    };
    lock_target(tx, profile_name, &target).await?;
    Ok(target)
}

async fn lock_target(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    target: &BooleanTarget,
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
            crate::error::internal(format!("Failed to lock Boolean ledger target: {error}"))
        })?
        .ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-004ca52f9455")
        })?;
    if deleted {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-dd2d3bc144df",
        ));
    }
    Ok(())
}

async fn project_target(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    target: &BooleanTarget,
) -> Result<(), Status> {
    let aggregate = match target.operator {
        BooleanLedgerOperator::Any => "BOOL_OR(value)",
        BooleanLedgerOperator::All => "BOOL_AND(value)",
        BooleanLedgerOperator::Unspecified => {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-ade02c1e7823",
            ));
        }
    };
    let sql = format!(
        r#"SELECT COALESCE({aggregate}, FALSE)
           FROM boolean_ledger_contributions
           WHERE target_table_definition_id = $1
             AND target_row_id = $2
             AND target_physical_column = $3"#
    );
    let value = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(sql))
        .bind(target.table_definition_id)
        .bind(target.row_id)
        .bind(&target.physical_column)
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to aggregate Boolean ledger: {error}"))
        })?;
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
            crate::error::internal(format!("Failed to project Boolean ledger value: {error}"))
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
            "Failed to persist Boolean target indexing job: {error}"
        ))
    })?;
    Ok(())
}

fn push_target(targets: &mut Vec<BooleanTarget>, target: BooleanTarget) {
    if !targets.iter().any(|existing| existing == &target) {
        targets.push(target);
    }
}

fn internal_row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!(
        "Failed to read Boolean ledger contribution: {error}"
    ))
}
