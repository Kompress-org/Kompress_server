//! Journal lines remember the live sources they posted. Hold those sources
//! together with their document lines, never the price lists they read.

use std::collections::BTreeSet;

use common::proto::kompress::table_definition::LinkMode;
use sqlx::{Postgres, Transaction};
use tonic::Status;
use uuid::Uuid;

use crate::catalog::shared::table_resolution::resolve_visible_table;
use crate::catalog::shared::table_source::{self, quote};
use crate::error::internal;
use crate::table_script::dependencies::ScriptDependencyContext;
use crate::tables_data::row_locks::{self, LookupHold, RowLockLevel, RowLockSpec};

use super::operations::repost_after_update;

type Rows = Vec<(i64, Vec<i64>)>;

async fn sources(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    journal: i64,
) -> Result<Rows, Status> {
    sqlx::query_as(
        "SELECT line.source_table_definition_id, array_agg(DISTINCT line.source_record_id ORDER BY line.source_record_id)
         FROM journal_lines line
         JOIN active_table_definitions source ON source.id = line.source_table_definition_id
         WHERE line.schema_id = $1 AND line.journal_book_id = $2 AND NOT line.deleted
           AND line.reverses_line_id IS NULL
           AND NOT EXISTS (SELECT 1 FROM journal_lines reversal WHERE reversal.schema_id = line.schema_id AND reversal.reverses_line_id = line.id)
         GROUP BY line.source_table_definition_id ORDER BY line.source_table_definition_id",
    )
    .bind(schema)
    .bind(journal)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal)
}

pub(super) async fn close(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    journal: i64,
    actor: Uuid,
) -> Result<(), Status> {
    let mut pending = sources(tx, schema, journal).await?;
    let mut lines = Vec::new();
    for (table, ids) in &pending {
        let source = table_source::load(&mut **tx, *table).await?;
        if let Some((header, documents)) =
            hold_headers(tx, schema, journal, actor, *table, ids, &source).await?
        {
            pending_lines(tx, schema, header, &documents, &mut lines).await?;
        }
    }
    pending.extend(lines);
    let mut seen = BTreeSet::new();
    while let Some((table, mut ids)) = pending.pop() {
        ids.retain(|id| seen.insert((table, *id)));
        if ids.is_empty() {
            continue;
        }
        row_locks::hold_lookups(tx, schema, table, &ids, LookupHold::Journal(journal)).await?;
        pending_lines(tx, schema, table, &ids, &mut pending).await?;
    }
    Ok(())
}

async fn pending_lines(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    table: i64,
    ids: &[i64],
    pending: &mut Rows,
) -> Result<(), Status> {
    // A sum can declare document lines without an ownership policy.
    // Follow only links back to the document, never out to shared inputs.
    let dependencies: Vec<serde_json::Value> = sqlx::query_scalar(
        "SELECT DISTINCT context_info FROM script_dependencies
         WHERE source_table_id = $1 AND dependency_type = 'related_aggregate'",
    )
    .bind(table)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal)?;
    if dependencies.is_empty() {
        return Ok(());
    }
    let source = table_source::load(&mut **tx, table).await?;
    for dependency in dependencies {
        let ScriptDependencyContext::RelatedAggregate { path, .. } =
            serde_json::from_value(dependency).map_err(internal)?
        else {
            continue;
        };
        let mut parents = ids.to_vec();
        for hop in path {
            if hop.fk_source_table == hop.from_table || parents.is_empty() {
                break;
            }
            let child = resolve_visible_table(&mut **tx, &source.schema, &hop.to_table).await?;
            if child.schema_id != schema {
                break;
            }
            let lines = table_source::load(&mut **tx, child.table_definition_id).await?;
            parents = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT id FROM {} WHERE {} = ANY($1) AND NOT deleted ORDER BY id",
                lines.read_sql(),
                quote(&hop.fk_column),
            )))
            .bind(&parents)
            .fetch_all(&mut **tx)
            .await
            .map_err(internal)?;
            pending.push((child.table_definition_id, parents.clone()));
        }
    }
    Ok(())
}

// The posting name can be a link to a document header. Its number and
// posting date still reject direct edits, while e.g. a note stays editable.
async fn hold_headers(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    journal: i64,
    actor: Uuid,
    table: i64,
    ids: &[i64],
    source: &table_source::TableSource,
) -> Result<Option<(i64, Vec<i64>)>, Status> {
    let header: Option<(i64, String, Vec<String>)> = sqlx::query_as(
        "SELECT header.id, pointer.physical_name, array_agg(DISTINCT field.physical_name)
         FROM table_accounting_definitions accounting
         JOIN table_definition_columns name ON name.table_definition_id = accounting.table_definition_id
           AND name.physical_name = accounting.name_physical_column
         LEFT JOIN table_definition_link_projections projected ON projected.output_column_id = name.id
         JOIN table_definition_links link ON link.column_id = COALESCE(projected.link_column_id, name.id)
         JOIN table_definition_columns pointer ON pointer.id = link.column_id
         JOIN active_table_definitions header ON header.id = link.linked_table_id AND header.schema_id = accounting.schema_id
         JOIN table_definition_columns field ON field.table_definition_id = header.id
         WHERE accounting.table_definition_id = $1 AND link.mode = $2 AND COALESCE(projected.mode, link.mode) = $2
           AND ((projected.output_column_id IS NULL AND field.display_name = ANY(header.row_display_columns))
             OR field.id = projected.source_column_id
             OR EXISTS (
                 SELECT 1 FROM table_definition_link_projections projection
                 JOIN table_definition_columns output ON output.id = projection.output_column_id
                 WHERE projection.link_column_id = pointer.id AND projection.source_column_id = field.id
                   AND projection.mode = $2 AND output.physical_name = accounting.tax_point_date_physical_column
             ))
         GROUP BY header.id, pointer.physical_name",
    )
    .bind(table)
    .bind(LinkMode::Lookup as i16)
    .fetch_optional(&mut **tx)
    .await
    .map_err(internal)?;
    let Some((header, name, columns)) = header else {
        return Ok(None);
    };
    let rows: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT DISTINCT {link} FROM {} WHERE id = ANY($1) AND NOT deleted AND {link} IS NOT NULL",
        source.read_sql(),
        link = quote(&name),
    )))
    .bind(ids)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal)?;
    let headers = row_locks::acquire_with_lookups(
        tx,
        schema,
        header,
        &rows,
        &RowLockSpec {
            owner_module: "accounting".into(),
            owner_ref: format!("journal:{journal}"),
            lock_level: RowLockLevel::Columns,
            locked_columns: columns,
            locked_by: Some(actor),
            reason: "accounting_journal_closed".into(),
        },
        LookupHold::JournalHeader(journal),
    )
    .await?;
    Ok(Some((header, headers)))
}

pub(super) async fn reopen(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    journal: i64,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    let mut posted = sources(tx, schema, journal).await?;
    if posted.is_empty() {
        return Ok(());
    }
    let released = row_locks::release_lookups(
        tx,
        schema,
        &[
            LookupHold::Journal(journal),
            LookupHold::JournalHeader(journal),
        ],
    )
    .await?;
    for (table, ids) in &mut posted {
        let open = released.iter().find(|(id, _)| *id == *table);
        ids.retain(|id| open.is_some_and(|(_, rows)| rows.binary_search(id).is_ok()));
    }
    row_locks::release_module_locks(
        tx,
        schema,
        "accounting",
        &format!("journal:{journal}"),
        actor,
        released,
    )
    .await?;

    // A linked posting value can change without writing a script result.
    // The usual posting comparison keeps an unchanged journal line intact.
    for (table, ids) in posted {
        if ids.is_empty() {
            continue;
        }
        let source = table_source::load(&mut **tx, table).await?;
        let rows: Vec<(i64, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT id, row_revision FROM {} WHERE id = ANY($1) AND NOT deleted ORDER BY id FOR UPDATE",
            source.physical_relation(),
        )))
        .bind(ids)
        .fetch_all(&mut **tx)
        .await
        .map_err(internal)?;
        for (id, revision) in rows {
            repost_after_update(
                tx,
                schema,
                table,
                &source.relation,
                &source.read_sql(),
                id,
                revision,
                None,
                true,
                actor,
            )
            .await?;
        }
    }
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn another_schema_cannot_reverse_a_held_source(pool: sqlx::PgPool) {
    crate::db::migrate(&pool).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    let mut original: Option<(i64, i64, i64, i64)> = None;
    for name in ["first_profile", "second_profile"] {
        let line = sqlx::query_as(
            "WITH profile AS (
                 INSERT INTO schemas (name) VALUES ($1) RETURNING id
             ), period AS (
                 INSERT INTO periods (schema_id, period_start, period_end, period_type)
                 SELECT id, DATE '2026-01-01', DATE '2026-01-31', 'month' FROM profile RETURNING schema_id, id
             ), book AS (
                 INSERT INTO journal_books (schema_id, journal_name, currency, accounting_period_id)
                 SELECT schema_id, 'Sales', 'EUR', id FROM period RETURNING schema_id, id
             ), account AS (
                 INSERT INTO ledger_accounts (schema_id, number, denomination_currency)
                 SELECT id, '311', 'EUR' FROM profile RETURNING schema_id, id
             ), source AS (
                 INSERT INTO table_definitions (schema_id, table_name, columns, indexes)
                 SELECT id, 'invoice', '[]', '[]' FROM profile RETURNING schema_id, id
             )
             INSERT INTO journal_lines (schema_id, journal_book_id, line_number, posting_date, account_ref,
                 side, amount, source_table_definition_id, source_record_id, source_row_revision, reverses_line_id)
             SELECT book.schema_id, book.id, 1, DATE '2026-01-10', account.id, 'debit', 100, source.id, 7, 1, $2
             FROM book JOIN account USING (schema_id) JOIN source USING (schema_id)
             RETURNING schema_id, journal_book_id, source_table_definition_id, id",
        )
        .bind(name)
        .bind(original.map(|(_, _, _, id)| id))
        .fetch_one(&mut *tx).await.unwrap();
        original.get_or_insert(line);
    }
    let (schema, journal, table, _) = original.unwrap();
    assert_eq!(sources(&mut tx, schema, journal).await.unwrap(), [(table, vec![7])]);
}
