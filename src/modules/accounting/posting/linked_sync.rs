//! Keeps open accounting journals in sync when a live-linked header row changes,
//! stopping at suspended LOOKUPs even on intermediate rows.

use std::collections::{BTreeMap, BTreeSet};

use common::proto::kompress::table_definition::LinkMode;
use common::search::JOURNAL_TABLE_NAME;
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::modules::accounting::periods::PeriodStatus;
use crate::modules::accounting::periods::lifecycle::{
    ensure_journal_period_mutable, resolve_accounting_period,
};
use crate::modules::accounting::relations::resolve_accounting_relations_for_schema_id;
use crate::search::{SearchIndexOperation, enqueue_search_index_job};

use super::operations::{
    AmountChange, SourceChange, closed_source, load_source_names_and_dates, repost_after_update,
};

struct IncomingLink {
    column_id: i64,
    source_table_id: i64,
    schema_id: i64,
    link_physical_name: String,
}

struct AffectedAccountingTable {
    schema_id: i64,
    table_definition_id: i64,
    rows: BTreeMap<i64, i64>,
    name_affected: bool,
    date_affected: bool,
}

pub(crate) async fn sync_after_parent_update(
    tx: &mut Transaction<'_, Postgres>,
    parent_table_id: i64,
    parent_record_id: i64,
    previous: &PhysicalRow<Cell>,
    changes: &PhysicalRow<Cell>,
    output: &mut [crate::capabilities::ModuleWriteOutput],
) -> Result<Vec<AmountChange>, Status> {
    let mut amounts = Vec::new();
    for entry in output {
        if let crate::capabilities::ModuleWriteOutput::Accounting(_, posting) = entry {
            amounts.extend(posting.changed.take());
        }
    }
    let changed = changes
        .iter()
        .filter(|(column, value)| {
            !value.same_value(previous.get(*column).unwrap_or(&Cell::Empty))
        })
        .map(|(column, _)| column.clone())
        .collect::<BTreeSet<_>>();
    if changed.is_empty() {
        return Ok(amounts);
    }

    let mut affected = BTreeMap::<i64, AffectedAccountingTable>::new();
    let mut seen = BTreeSet::new();
    walk_live_dependents(
        tx,
        parent_table_id,
        vec![parent_record_id],
        changed,
        &mut seen,
        &mut affected,
    )
    .await?;

    for target in affected.into_values() {
        sync_affected_table(tx, target, &mut amounts).await?;
    }
    Ok(amounts)
}

async fn load_live_incoming_links(
    tx: &mut Transaction<'_, Postgres>,
    target_table_id: i64,
) -> Result<Vec<IncomingLink>, Status> {
    let rows = sqlx::query_as::<_, (i64, i64, i64, String)>(
        "SELECT link.column_id,
                link.source_table_id,
                source_table.schema_id,
                link_col.physical_name AS link_physical_name
         FROM table_definition_links link
         JOIN table_definitions source_table
           ON source_table.id = link.source_table_id AND source_table.deleted = FALSE
         JOIN table_definition_columns link_col ON link_col.id = link.column_id
         WHERE link.linked_table_id = $1 AND link.mode = $2
           AND EXISTS (SELECT 1 FROM table_accounting_definitions)",
    )
    .bind(target_table_id)
    .bind(LinkMode::Lookup as i16)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load incoming links: {error}")))?;
    Ok(rows
        .into_iter()
        .map(
            |(column_id, source_table_id, schema_id, link_physical_name)| IncomingLink {
                column_id,
                source_table_id,
                schema_id,
                link_physical_name,
            },
        )
        .collect())
}

fn walk_live_dependents<'a, 'c: 'a>(
    tx: &'a mut Transaction<'c, Postgres>,
    table_definition_id: i64,
    row_ids: Vec<i64>,
    changed: BTreeSet<String>,
    seen: &'a mut BTreeSet<(i64, i64, Vec<String>)>,
    affected: &'a mut BTreeMap<i64, AffectedAccountingTable>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Status>> + Send + 'a>> {
    Box::pin(async move {
        if row_ids.is_empty() || changed.is_empty() {
            return Ok(());
        }
        let incoming = load_live_incoming_links(tx, table_definition_id).await?;
        if incoming.is_empty() {
            return Ok(());
        }
        let changed = crate::catalog::shared::link_reads::with_generated(
            &mut **tx,
            table_definition_id,
            changed,
        )
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to load generated columns: {error}"))
        })?;
        let key = changed.iter().cloned().collect::<Vec<_>>();
        let row_ids = row_ids
            .into_iter()
            .filter(|id| seen.insert((table_definition_id, *id, key.clone())))
            .collect::<Vec<_>>();
        if row_ids.is_empty() || changed.is_empty() {
            return Ok(());
        }
        for link in incoming {
            let reads = crate::catalog::shared::link_reads::load(&mut **tx, link.column_id)
                .await
                .map_err(|error| {
                    crate::error::internal(format!("Failed to load link reads: {error}"))
                })?;
            let copied_values = reads.changed_copied_values(&changed);
            let live_values = reads
                .changed_values(&changed)
                .into_iter()
                .filter(|col| !copied_values.contains(col))
                .collect::<BTreeSet<_>>();
            let label_changed = reads.label_changed(&changed);
            if live_values.is_empty() && !label_changed {
                continue;
            }
            let source = crate::catalog::shared::link_paths::load_columns(
                &mut **tx,
                link.source_table_id,
                &[link.link_physical_name.as_str()],
            )
            .await?;
            let referencing: Vec<(i64, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT id, row_revision FROM {} reader
                 WHERE {} = ANY($1::BIGINT[]) AND NOT deleted AND {} IS NULL ORDER BY id",
                source.read_sql(),
                quote_identifier(&link.link_physical_name),
                crate::catalog::shared::link_paths::suspension_sql(link.schema_id, link.source_table_id, "reader.id"),
            )))
            .bind(&row_ids)
            .fetch_all(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to load referencing accounting rows: {error}"))
            })?;
            if referencing.is_empty() {
                continue;
            }
            let accounting = sqlx::query!(
                "SELECT name_physical_column, tax_point_date_physical_column
                 FROM table_accounting_definitions
                 WHERE table_definition_id = $1",
                link.source_table_id,
            )
            .fetch_optional(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to check table accounting definition: {error}"))
            })?;
            if let Some(accounting) = accounting {
                let name_affected = (label_changed
                    && accounting.name_physical_column == link.link_physical_name)
                    || live_values.contains(&accounting.name_physical_column);
                let date_affected = live_values.contains(&accounting.tax_point_date_physical_column);
                if name_affected || date_affected {
                    let entry = affected
                        .entry(link.source_table_id)
                        .or_insert_with(|| AffectedAccountingTable {
                            schema_id: link.schema_id,
                            table_definition_id: link.source_table_id,
                            rows: BTreeMap::new(),
                            name_affected: false,
                            date_affected: false,
                        });
                    entry.name_affected |= name_affected;
                    entry.date_affected |= date_affected;
                    for &(id, revision) in &referencing {
                        entry.rows.insert(id, revision);
                    }
                }
            }
            let mut next_changed = live_values;
            if label_changed {
                next_changed.insert(link.link_physical_name);
            }
            if !next_changed.is_empty() {
                let next_ids = referencing.into_iter().map(|(id, _)| id).collect();
                walk_live_dependents(
                    tx,
                    link.source_table_id,
                    next_ids,
                    next_changed,
                    seen,
                    affected,
                )
                .await?;
            }
        }
        Ok(())
    })
}

async fn sync_affected_table(
    tx: &mut Transaction<'_, Postgres>,
    target: AffectedAccountingTable,
    amounts: &mut Vec<AmountChange>,
) -> Result<(), Status> {
    let mut repost = BTreeSet::new();
    sync_headers(tx, &target, &mut repost).await?;
    for record_id in repost {
        let output = repost_after_update(tx, target.schema_id, target.table_definition_id,
            record_id, target.rows[&record_id], SourceChange::Edit).await?;
        amounts.extend(output.changed);
    }
    Ok(())
}

async fn sync_headers(
    tx: &mut Transaction<'_, Postgres>,
    target: &AffectedAccountingTable,
    repost: &mut BTreeSet<i64>,
) -> Result<(), Status> {
    let row_ids = target.rows.keys().copied().collect::<Vec<_>>();
    let relations = resolve_accounting_relations_for_schema_id(tx, target.schema_id).await?;
    let active_rows = sqlx::query_as::<_, (i64, i64, jiff_sqlx::Date)>(
        "SELECT DISTINCT line.journal_book_id, line.source_record_id, line.posting_date
           FROM journal_lines line
           WHERE line.schema_id = $1
             AND NOT line.deleted
             AND line.reverses_line_id IS NULL
             AND NOT EXISTS (
                 SELECT 1 FROM journal_lines reversal
                 WHERE reversal.schema_id = $1 AND reversal.reverses_line_id = line.id
             )
             AND line.source_table_definition_id = $2
             AND line.source_record_id = ANY($3::BIGINT[])
           ORDER BY line.journal_book_id, line.source_record_id",
    )
    .bind(relations.schema_id())
    .bind(target.table_definition_id)
    .bind(&row_ids)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load affected accounting lines: {error}"))
    })?;
    if active_rows.is_empty() {
        return Ok(());
    }

    let mut rows_by_journal = BTreeMap::<_, Vec<_>>::new();
    for (journal_id, row, date) in active_rows {
        rows_by_journal.entry(journal_id).or_default().push((row, date.to_jiff()));
    }

    for (journal_id, rows) in rows_by_journal {
        let journal = sqlx::query!(
            r#"SELECT journal.journal_name, journal.accounting_period_id, journal.closed_at IS NOT NULL AS "closed!",
                      period.status AS "period_status: PeriodStatus"
               FROM journal_books journal
               JOIN periods period ON period.schema_id = journal.schema_id AND period.id = journal.accounting_period_id
               WHERE journal.schema_id = $1 AND journal.id = $2
               FOR UPDATE OF journal"#,
            relations.schema_id(),
            journal_id,
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to lock affected journal: {error}"))
        })?;
        if journal.period_status != PeriodStatus::Open {
            continue;
        }
        if journal.closed {
            let closed_row_ids = rows.iter().map(|(record_id, _)| *record_id).collect::<Vec<_>>();
            let headers =
                load_source_names_and_dates(tx, target.table_definition_id, &closed_row_ids)
                    .await?;
            for (record_id, date) in rows {
                if let Some((name, issued)) = headers.get(&record_id)
                    && ((target.name_affected && *name != journal.journal_name)
                        || (target.date_affected && *issued != date))
                {
                    return Err(closed_source(journal_id));
                }
            }
            continue;
        }
        let journal_row_ids = rows.into_iter().map(|(row, _)| row).collect::<Vec<_>>();
        ensure_journal_period_mutable(tx, &relations, journal_id).await?;

        let has_other_active_lines = sqlx::query_scalar!(
            r#"SELECT EXISTS (
                   SELECT 1 FROM journal_lines line
                   WHERE line.schema_id = $1
                     AND line.journal_book_id = $2
                     AND NOT line.deleted
                     AND line.reverses_line_id IS NULL
                     AND NOT EXISTS (
                         SELECT 1 FROM journal_lines reversal
                         WHERE reversal.schema_id = $1 AND reversal.reverses_line_id = line.id
                     )
                     AND (
                         line.source_table_definition_id IS DISTINCT FROM $3
                         OR NOT (line.source_record_id = ANY($4::BIGINT[]))
                     )
               ) AS "exists!""#,
            relations.schema_id(),
            journal_id,
            target.table_definition_id,
            &journal_row_ids,
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to inspect affected journal lines: {error}"))
        })?;
        let exclusive = !has_other_active_lines;

        let mut headers =
            load_source_names_and_dates(tx, target.table_definition_id, &journal_row_ids).await?;
        let mut resolved_headers = Vec::with_capacity(journal_row_ids.len());
        for &record_id in &journal_row_ids {
            if let Some((new_name, new_date)) = headers.remove(&record_id) {
                resolved_headers.push((record_id, new_name, new_date));
            }
        }
        if resolved_headers.is_empty() {
            continue;
        }

        let mut needs_repost = false;

        if target.name_affected {
            let distinct_names = resolved_headers
                .iter()
                .map(|(_, name, _)| name.as_str())
                .collect::<BTreeSet<_>>();
            if exclusive && distinct_names.len() == 1 {
                let new_name = *distinct_names.iter().next().expect("single name");
                if new_name != journal.journal_name {
                    let collision = sqlx::query_scalar!(
                        r#"SELECT EXISTS (
                               SELECT 1 FROM journal_books
                               WHERE schema_id = $1 AND journal_name = $2 AND id <> $3
                           ) AS "exists!""#,
                        relations.schema_id(),
                        new_name,
                        journal_id,
                    )
                    .fetch_one(&mut **tx)
                    .await
                    .map_err(|error| {
                        crate::error::internal(format!(
                            "Failed to check journal name collision: {error}"
                        ))
                    })?;
                    if collision {
                        return Err(Status::already_exists(format!(
                            "Journal '{new_name}' already exists"
                        )));
                    }
                    sqlx::query!(
                        "UPDATE journal_books SET journal_name = $2 WHERE schema_id = $1 AND id = $3",
                        relations.schema_id(),
                        new_name,
                        journal_id,
                    )
                    .execute(&mut **tx)
                    .await
                    .map_err(|error| {
                        crate::error::internal(format!("Failed to rename accounting journal: {error}"))
                    })?;
                    enqueue_search_index_job(
                        tx,
                        relations.profile_name(),
                        JOURNAL_TABLE_NAME,
                        journal_id,
                        SearchIndexOperation::Upsert,
                    )
                    .await
                    .map_err(|error| {
                        crate::error::internal(format!("Failed to enqueue journal search sync: {error}"))
                    })?;
                }
            } else {
                needs_repost = true;
            }
        }

        if target.date_affected {
            let mut new_periods = BTreeSet::new();
            for &(_, _, new_date) in &resolved_headers {
                let period_id =
                    resolve_accounting_period(tx, relations.schema_id(), new_date).await?;
                new_periods.insert((period_id, new_date));
            }
            let period_ids = new_periods
                .iter()
                .map(|(period_id, _)| *period_id)
                .collect::<BTreeSet<_>>();
            if period_ids.len() == 1 {
                let (new_period_id, sample_date) = *new_periods.iter().next().expect("single period");
                if new_period_id != journal.accounting_period_id {
                    if exclusive {
                        sqlx::query!(
                            "UPDATE journal_books SET accounting_period_id = $2 WHERE schema_id = $1 AND id = $3",
                            relations.schema_id(),
                            new_period_id,
                            journal_id,
                        )
                        .execute(&mut **tx)
                        .await
                        .map_err(|error| {
                            crate::error::internal(format!(
                                "Failed to update accounting journal period: {error}"
                            ))
                        })?;
                    } else {
                        return Err(crate::i18n::status_args(
                            tonic::Code::InvalidArgument,
                            "server-template-700ae0aa16d3",
                            &[
                                ("v0", journal.journal_name.clone()),
                                ("v1", journal.accounting_period_id.to_string()),
                                ("v2", sample_date.to_string()),
                                ("v3", new_period_id.to_string()),
                            ],
                        ));
                    }
                }
            }
            needs_repost = true;
        }

        if needs_repost {
            repost.extend(resolved_headers.into_iter().map(|(record_id, _, _)| record_id));
        }
    }

    Ok(())
}
