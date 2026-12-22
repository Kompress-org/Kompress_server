//! The one place where marked documents are calculated: right before COMMIT.
use super::*;
use crate::catalog::shared::table_source::{self, quote};
use crate::search::{SearchIndexOperation, enqueue_search_index_job};
use crate::tables_data::row_locks;
use calculate::Calculator;
use sqlx::AssertSqlSafe;
use std::collections::{BTreeMap, BTreeSet, HashMap, btree_map::Entry};
use std::{future::Future, pin::Pin};
use uuid::Uuid;

/// Totals can feed scripts, ledgers and other documents, which are settled in further rounds.
const ROUNDS: usize = 64;

/// Commits a transaction that may have written user rows.
pub(crate) async fn commit(mut tx: Transaction<'_, Postgres>, actor: Option<Uuid>) -> Result<(), Status> {
    settle(&mut tx, actor).await?;
    tx.commit().await.map_err(crate::error::database)
}

/// Calculates every document marked in this transaction. Rows read afterwards are final.
/// Boxed with a named type because the hooks behind it write rows themselves.
pub(crate) fn settle<'a, 'c: 'a>(
    tx: &'a mut Transaction<'c, Postgres>,
    actor: Option<Uuid>,
) -> Pin<Box<dyn Future<Output = Result<(), Status>> + Send + 'a>> {
    Box::pin(run(tx, actor))
}

/// A changed definition can change which rows VAT reads, or what it reads from them.
pub(crate) async fn settle_definitions(tx: Tx<'_, '_>) -> Result<(), Status> {
    graph::refresh(tx).await?;
    settle(tx, None).await
}

async fn run(tx: Tx<'_, '_>, actor: Option<Uuid>) -> Result<(), Status> {
    // Asked of the catalogue, so a database without this module answers it too.
    let marked: bool = sqlx::query_scalar("SELECT to_regclass('pg_temp.vat_marks') IS NOT NULL")
        .fetch_one(&mut **tx)
        .await
        .map_err(internal)?;
    if !marked {
        return Ok(());
    }
    let mut readers = BTreeMap::<i64, Reader>::new();
    let mut documents = BTreeSet::<(i64, i64)>::new();
    for _ in 0..ROUNDS {
        let marks: Vec<(i64, i64, bool)> =
            sqlx::query_as("DELETE FROM pg_temp.vat_marks RETURNING table_id, row_id, scripts")
                .fetch_all(&mut **tx)
                .await
                .map_err(internal)?;
        if !marks.is_empty() {
            let tables = marks.iter().map(|(table, _, _)| *table).collect::<BTreeSet<_>>().into_iter().collect::<Vec<_>>();
            let headers: Vec<i64> =
                sqlx::query_scalar("SELECT DISTINCT header FROM vat_watches WHERE table_id = ANY($1) ORDER BY header")
                    .bind(&tables)
                    .fetch_all(&mut **tx)
                    .await
                    .map_err(internal)?;
            for header in headers {
                if let Entry::Vacant(slot) = readers.entry(header) {
                    slot.insert(Reader::load(tx, header).await?);
                }
                let found = readers[&header].reach(tx, &marks).await?;
                documents.extend(found.into_iter().map(|id| (header, id)));
            }
            continue;
        }
        if documents.is_empty() {
            return Ok(());
        }
        // Always in the same order, so two transactions cannot wait for each other's document.
        for (header, id) in std::mem::take(&mut documents) {
            readers[&header].document.settle(tx, id, actor).await?;
        }
    }
    Err(internal("VAT totals did not settle"))
}

struct Edge {
    link: String,
    target: i64,
}

/// How a change of any watched row leads to the documents of one configuration.
struct Reader {
    document: Calculator,
    /// Links read live, by the table that holds them.
    edges: HashMap<i64, Vec<Edge>>,
    /// Tables whose own scripts feed VAT.
    scripted: BTreeSet<i64>,
}

impl Reader {
    async fn load(tx: Tx<'_, '_>, header: i64) -> Result<Self, Status> {
        let family = configuration::find(tx, header).await?.ok_or_else(|| internal("VAT watch without a configuration"))?;
        let links: Vec<(i64, String, i64)> = sqlx::query_as(
            "SELECT w.table_id, c.physical_name, l.linked_table_id FROM vat_watches w
             JOIN table_definition_columns c ON c.id = w.column_id
             JOIN table_definition_links l ON l.column_id = c.id
             WHERE w.header = $1 AND w.live_link ORDER BY c.id",
        )
        .bind(header)
        .fetch_all(&mut **tx)
        .await
        .map_err(internal)?;
        let scripted: Vec<i64> = sqlx::query_scalar(
            "SELECT DISTINCT w.table_id FROM vat_watches w JOIN table_definition_columns c ON c.id = w.column_id
             JOIN table_scripts s ON s.table_definitions_id = w.table_id AND s.target_column = c.physical_name
             WHERE w.header = $1",
        )
        .bind(header)
        .fetch_all(&mut **tx)
        .await
        .map_err(internal)?;
        let mut edges = HashMap::<_, Vec<_>>::new();
        for (table, link, target) in links {
            edges.entry(table).or_default().push(Edge { link, target });
        }
        Ok(Self { document: Calculator::load(tx, family).await?, edges, scripted: scripted.into_iter().collect() })
    }

    /// Follows live links from the marked rows to the documents that read them.
    async fn reach(&self, tx: Tx<'_, '_>, marks: &[(i64, i64, bool)]) -> Result<Vec<i64>, Status> {
        let mut seen = BTreeMap::<i64, BTreeSet<i64>>::new();
        let mut rerun = BTreeSet::new();
        for &(table, row, scripts) in marks {
            seen.entry(table).or_default().insert(row);
            if scripts && self.scripted.contains(&table) {
                rerun.insert((table, row));
            }
        }
        let mut level = seen.clone();
        while !level.is_empty() {
            let mut next = BTreeMap::<i64, BTreeSet<i64>>::new();
            for (&table, links) in &self.edges {
                for edge in links {
                    let Some(changed) = level.get(&edge.target) else { continue };
                    let source = table_source::load(&mut **tx, table).await?;
                    let rows: Vec<i64> = sqlx::query_scalar(AssertSqlSafe(format!(
                        "SELECT id FROM {} WHERE {} = ANY($1) AND NOT deleted",
                        source.read_sql(),
                        quote(&edge.link)
                    )))
                    .bind(changed.iter().copied().collect::<Vec<_>>())
                    .fetch_all(&mut **tx)
                    .await
                    .map_err(internal)?;
                    for row in rows {
                        // A script stored its result when the row was written, so it runs again.
                        if self.scripted.contains(&table) {
                            rerun.insert((table, row));
                        }
                        if seen.entry(table).or_default().insert(row) {
                            next.entry(table).or_default().insert(row);
                        }
                    }
                }
            }
            level = next;
        }
        rerun_scripts(tx, rerun).await?;

        let family = &self.document.family;
        let mut documents = seen.remove(&family.header).unwrap_or_default();
        if let Some(lines) = seen.remove(&family.lines) {
            let source = table_source::load(&mut **tx, family.lines).await?;
            let owner = self.document.fields.sql(Role::Owner);
            // A removed line still names the document it was removed from.
            let owners: Vec<i64> = sqlx::query_scalar(AssertSqlSafe(format!(
                "SELECT DISTINCT {owner} FROM {} WHERE id = ANY($1) AND {owner} IS NOT NULL",
                source.physical_relation()
            )))
            .bind(lines.into_iter().collect::<Vec<_>>())
            .fetch_all(&mut **tx)
            .await
            .map_err(internal)?;
            documents.extend(owners);
        }
        Ok(documents.into_iter().collect())
    }
}

/// Changed results are written and marked again, which the next round follows.
async fn rerun_scripts(tx: Tx<'_, '_>, rows: BTreeSet<(i64, i64)>) -> Result<(), Status> {
    let mut tables = BTreeMap::<i64, Vec<i64>>::new();
    for (table, row) in rows {
        tables.entry(table).or_default().push(row);
    }
    for (table, rows) in tables {
        let source = table_source::load(&mut **tx, table).await?;
        let rows: Vec<i64> = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT id FROM {} WHERE id = ANY($1) AND NOT deleted ORDER BY id",
            source.physical_relation()
        )))
        .bind(&rows)
        .fetch_all(&mut **tx)
        .await
        .map_err(internal)?;
        let mut open = BTreeSet::new();
        for row in rows {
            // A locked row keeps the results it was locked with.
            if source.storage.is_some() || row_locks::owners_editable(&mut **tx, table, row).await? {
                open.insert((table, row));
            }
        }
        for (_, row) in crate::ledgers::refresh::recompute_scripts(tx, &source.schema, &open).await? {
            enqueue_search_index_job(tx, &source.schema, &source.relation, row, SearchIndexOperation::Upsert)
                .await
                .map_err(internal)?;
        }
    }
    Ok(())
}
