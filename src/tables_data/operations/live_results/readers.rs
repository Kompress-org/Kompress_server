//! Finds the rows whose scripts read a changed row.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use common::proto::kompress::table_definition::LinkMode;
use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::{Change, Changed};
use crate::catalog::shared::link_reads::{self, LinkReads};
use crate::catalog::shared::schema_qualifier::{qualify_table_name_for_data, quote_identifier};
use crate::catalog::shared::{link_paths, table_source};
use crate::error::internal;
use crate::ledgers::TouchedTarget;
use crate::table_definition::lifecycle_policy::declared_ledger_projection_columns_in_tx;
use crate::table_script::dependencies::{RelationshipHop, ScriptDependencyContext};
use crate::table_script::derived::{DerivedModel, Input};

/// A LOOKUP link to the changed table.
struct LinkReader {
    table: i64,
    link: String,
    /// The linking table has scripts, so a changed linked value matters to it.
    scripted: bool,
    /// Target columns its scripts read through the link.
    script_reads: Vec<String>,
    values: LinkReads,
}

/// A related aggregate that travels through the changed table.
struct SumReader {
    owner: i64,
    owner_schema: String,
    column: Option<String>,
    path: Vec<RelationshipHop>,
}

struct TableReaders {
    name: String,
    links: Vec<LinkReader>,
    sums: Vec<SumReader>,
    model: DerivedModel,
}

/// The readers of each table met so far, loaded once per change.
#[derive(Default)]
pub(super) struct Readers {
    tables: HashMap<i64, TableReaders>,
}

impl Readers {
    async fn of(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        table: i64,
    ) -> Result<&TableReaders, Status> {
        if !self.tables.contains_key(&table) {
            self.tables.insert(table, load(tx, table).await?);
        }
        Ok(&self.tables[&table])
    }

    /// The balances a posting moved, with the results already derived from
    /// them in the same row.
    pub(super) async fn ledger_changes(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        touched: &BTreeSet<TouchedTarget>,
    ) -> Result<Vec<Change>, Status> {
        let mut rows = BTreeMap::<i64, BTreeSet<i64>>::new();
        for &(table, row) in touched {
            rows.entry(table).or_default().insert(row);
        }
        let mut changes = Vec::new();
        for (table, rows) in rows {
            let columns = declared_ledger_projection_columns_in_tx(tx, table)
                .await?
                .into_iter()
                .collect();
            let columns = with_derived(&self.of(tx, table).await?.model, columns, true);
            changes.push(Change {
                table,
                rows,
                changed: Changed::Columns(columns),
                previous: BTreeMap::new(),
                unsettled: false,
            });
        }
        Ok(changes)
    }

    /// Rows with scripts that read any of the changes, directly or through
    /// linked values of rows in between.
    pub(super) async fn stale_rows(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        changes: Vec<Change>,
    ) -> Result<BTreeSet<TouchedTarget>, Status> {
        let mut stale = BTreeSet::new();
        let mut seen = BTreeSet::<(i64, i64, Changed)>::new();
        let mut pending = merged(changes);
        while let Some(mut change) = pending.pop() {
            let readers = self.of(tx, change.table).await?;
            if let Changed::Columns(columns) = change.changed {
                change.changed = Changed::Columns(readers.with_linked(tx, change.table, columns).await?);
            }
            if change.unsettled {
                stale.extend(change.rows.iter().map(|row| (change.table, *row)));
            }
            change.rows.retain(|row| seen.insert((change.table, *row, change.changed.clone())));
            if change.rows.is_empty() {
                continue;
            }
            for sum in &readers.sums {
                for position in sum.positions(&readers.name, &change.changed) {
                    let owners = sum.owners(tx, position, &change).await?;
                    stale.extend(owners.into_iter().map(|row| (sum.owner, row)));
                }
            }
            // A row that comes or goes has no LOOKUP pointing to it.
            let Changed::Columns(columns) = &change.changed else { continue };
            for link in &readers.links {
                let values = link.values.changed_live_values(columns).collect::<Vec<_>>();
                if values.is_empty() && !link.read_by_script(columns) {
                    continue;
                }
                let rows = link.rows(tx, &change.rows).await?;
                if link.scripted {
                    stale.extend(rows.iter().map(|row| (link.table, *row)));
                }
                if rows.is_empty() || values.is_empty() {
                    continue;
                }
                let previous = values
                    .iter()
                    .filter_map(|(source, output)| {
                        Some(((*output).to_owned(), change.previous.get(*source)?.clone()))
                    })
                    .collect();
                pending.push(Change {
                    table: link.table,
                    rows,
                    changed: Changed::Columns(
                        values.into_iter().map(|(_, output)| output.to_owned()).collect(),
                    ),
                    previous,
                    unsettled: false,
                });
            }
        }
        Ok(stale)
    }

    /// [`Self::ledger_changes`] and [`Self::stale_rows`] without rows: whether
    /// any table reads what a posting into `targets` changes.
    pub(super) async fn follow_postings(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        targets: &[i64],
    ) -> Result<bool, Status> {
        let mut pending = Vec::new();
        for &table in targets {
            let columns = declared_ledger_projection_columns_in_tx(tx, table)
                .await?
                .into_iter()
                .collect();
            pending.push((table, with_derived(&self.of(tx, table).await?.model, columns, true)));
        }
        let mut seen = BTreeSet::new();
        while let Some((table, columns)) = pending.pop() {
            let readers = self.of(tx, table).await?;
            let columns = readers.with_linked(tx, table, columns).await?;
            if !seen.insert((table, columns.clone())) {
                continue;
            }
            let changed = Changed::Columns(columns.clone());
            if readers.sums.iter().any(|sum| !sum.positions(&readers.name, &changed).is_empty()) {
                return Ok(true);
            }
            for link in &readers.links {
                let outputs = link
                    .values
                    .changed_live_values(&columns)
                    .map(|(_, output)| output.to_owned())
                    .collect::<BTreeSet<_>>();
                if link.read_by_script(&columns) || (link.scripted && !outputs.is_empty()) {
                    return Ok(true);
                }
                if !outputs.is_empty() {
                    pending.push((link.table, outputs));
                }
            }
        }
        Ok(false)
    }
}

impl TableReaders {
    /// Adds what changes with `columns` in the same row without a script.
    async fn with_linked(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table: i64,
        columns: BTreeSet<String>,
    ) -> Result<BTreeSet<String>, Status> {
        let columns =
            link_reads::with_generated(&mut **tx, table, columns).await.map_err(internal)?;
        Ok(with_derived(&self.model, columns, false))
    }
}

/// Rows refreshed one by one usually changed the same columns.
fn merged(changes: Vec<Change>) -> Vec<Change> {
    let mut groups = BTreeMap::<(i64, Changed, bool), Change>::new();
    for change in changes {
        match groups.entry((change.table, change.changed.clone(), change.unsettled)) {
            std::collections::btree_map::Entry::Vacant(slot) => {
                slot.insert(change);
            }
            std::collections::btree_map::Entry::Occupied(mut slot) => {
                let group = slot.get_mut();
                group.rows.extend(change.rows);
                for (column, rows) in change.previous {
                    group.previous.entry(column).or_default().extend(rows);
                }
            }
        }
    }
    groups.into_values().collect()
}

/// Adds the linked values that follow `columns` in the same row and, with
/// `scripts`, the results calculated from them.
fn with_derived(model: &DerivedModel, mut columns: BTreeSet<String>, scripts: bool) -> BTreeSet<String> {
    loop {
        let found = model
            .columns
            .iter()
            .filter(|derived| scripts || model.projection_outputs().contains(&derived.output))
            .filter(|derived| !columns.contains(&derived.output))
            .filter(|derived| {
                derived.inputs.iter().any(|input| match input {
                    Input::SameRow(name) => columns.contains(name),
                    Input::LinkedRow { link_column, .. } => columns.contains(link_column),
                })
            })
            .map(|derived| derived.output.clone())
            .collect::<Vec<_>>();
        if found.is_empty() {
            return columns;
        }
        columns.extend(found);
    }
}

async fn load(tx: &mut Transaction<'_, Postgres>, table: i64) -> Result<TableReaders, Status> {
    let name = crate::catalog::repo::tables::name_by_id(&mut **tx, table)
        .await
        .and_then(crate::catalog::repo::required)
        .map_err(internal)?;
    let rows: Vec<(i64, i64, String, bool, Vec<String>)> = sqlx::query_as(
        "SELECT link.column_id, reader.id, link_column.physical_name,
                EXISTS (SELECT 1 FROM table_scripts WHERE table_definitions_id = reader.id),
                ARRAY(SELECT DISTINCT dependency.context_info ->> 'column' FROM script_dependencies dependency
                      WHERE dependency.link_column_id = link.column_id AND dependency.dependency_type = 'column_access')
         FROM table_definition_links link
         JOIN active_table_definitions reader ON reader.id = link.source_table_id
         JOIN table_definition_columns link_column ON link_column.id = link.column_id
         WHERE link.linked_table_id = $1 AND link.mode = $2
         ORDER BY link.column_id",
    )
    .bind(table)
    .bind(LinkMode::Lookup as i16)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal)?;
    let mut links = Vec::with_capacity(rows.len());
    for (column, reader, link, scripted, script_reads) in rows {
        let values = link_reads::load(&mut **tx, column).await.map_err(internal)?;
        links.push(LinkReader { table: reader, link, scripted, script_reads, values });
    }
    // A path names its tables, and names resolve in the owner's profile.
    let rows: Vec<(i64, String, serde_json::Value)> = sqlx::query_as(
        "SELECT owner.id, owner_schema.name, dependency.context_info
         FROM script_dependencies dependency
         JOIN active_table_definitions owner ON owner.id = dependency.source_table_id
         JOIN schemas owner_schema ON owner_schema.id = owner.schema_id
         JOIN active_table_definitions written ON written.id = $1
         WHERE dependency.dependency_type = 'related_aggregate'
           AND (written.is_global OR written.schema_id = owner.schema_id)
           AND EXISTS (SELECT 1 FROM jsonb_array_elements(dependency.context_info -> 'path') hop
                       WHERE hop ->> 'to_table' = written.table_name)
         ORDER BY dependency.id",
    )
    .bind(table)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal)?;
    let mut sums = Vec::with_capacity(rows.len());
    for (owner, owner_schema, context) in rows {
        let ScriptDependencyContext::RelatedAggregate { column, path, .. } =
            serde_json::from_value(context).map_err(internal)?
        else {
            return Err(internal("Aggregate dependency has column context"));
        };
        sums.push(SumReader { owner, owner_schema, column, path });
    }
    let model = DerivedModel::load(tx, table).await?;
    Ok(TableReaders { name, links, sums, model })
}

impl LinkReader {
    fn read_by_script(&self, columns: &BTreeSet<String>) -> bool {
        self.scripted && self.script_reads.iter().any(|name| columns.contains(name))
    }

    /// A row with suspended LOOKUPs keeps the values it was locked with.
    async fn rows(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        targets: &BTreeSet<i64>,
    ) -> Result<BTreeSet<i64>, Status> {
        let source = table_source::load(&mut **tx, self.table).await?;
        let rows: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT id FROM {} reader WHERE {} = ANY($1) AND NOT deleted AND {} IS NULL",
            source.read_sql(),
            quote_identifier(&self.link),
            link_paths::suspension_sql(source.schema_id, self.table, "reader.id"),
        )))
        .bind(targets.iter().copied().collect::<Vec<_>>())
        .fetch_all(&mut **tx)
        .await
        .map_err(internal)?;
        Ok(rows.into_iter().collect())
    }
}

/// Whether the hop's link sits in the table it comes from. The aggregate's
/// own query reads a table that links to itself the same way.
fn leaves_by_link(hop: &RelationshipHop) -> bool {
    hop.fk_source_table == hop.from_table
}

impl SumReader {
    /// Hops ending in the changed table where the change alters which rows
    /// are reached or the value they contribute.
    fn positions(&self, table: &str, changed: &Changed) -> Vec<usize> {
        let moved = |column: &str| match changed {
            Changed::Whole => true,
            Changed::Columns(columns) => columns.contains(column),
        };
        self.path
            .iter()
            .enumerate()
            .filter(|(index, hop)| {
                hop.to_table == table
                    && (*changed == Changed::Whole
                        || (!leaves_by_link(hop) && moved(&hop.fk_column))
                        || self.path.get(index + 1).is_some_and(|next| {
                            leaves_by_link(next) && moved(&next.fk_column)
                        })
                        || (index + 1 == self.path.len()
                            && self.column.as_deref().is_some_and(moved)))
            })
            .map(|(index, _)| index)
            .collect()
    }

    /// Walks the path back from the changed rows to the rows holding the sum.
    async fn owners(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        position: usize,
        change: &Change,
    ) -> Result<BTreeSet<i64>, Status> {
        let mut rows = change.rows.clone();
        for (index, hop) in self.path[..=position].iter().enumerate().rev() {
            if rows.is_empty() {
                break;
            }
            let link = quote_identifier(&hop.fk_column);
            let sql = if leaves_by_link(hop) {
                let from = qualify_table_name_for_data(&mut **tx, &self.owner_schema, &hop.from_table).await?;
                format!("SELECT id FROM {from} reached WHERE {link} = ANY($1) AND NOT deleted")
            } else {
                // A row deleted by this change still names the row it left.
                let to = qualify_table_name_for_data(&mut **tx, &self.owner_schema, &hop.to_table).await?;
                format!("SELECT {link} FROM {to} reached WHERE id = ANY($1) AND {link} IS NOT NULL")
            };
            let reached: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                .bind(rows.iter().copied().collect::<Vec<_>>())
                .fetch_all(&mut **tx)
                .await
                .map_err(internal)?;
            rows = reached.into_iter().collect();
            if index == position
                && !leaves_by_link(hop)
                && let Some(previous) = change.previous.get(&hop.fk_column)
            {
                rows.extend(previous);
            }
        }
        Ok(rows)
    }
}
