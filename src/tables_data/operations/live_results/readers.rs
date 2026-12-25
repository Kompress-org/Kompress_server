//! Finds the rows whose scripts read a changed row.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use common::proto::kompress::table_definition::LinkMode;
use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::{Change, Changed, Local, Output, Work};
use super::order::Dirty;
use super::super::write_pipeline::RateInput;
use crate::column_types::exchange_rate::RateColumns;
use crate::catalog::shared::link_reads::{self, LinkReads};
use crate::catalog::shared::schema_qualifier::{qualify_table_name_for_data, quote_identifier};
use crate::catalog::shared::link_paths;
use crate::error::internal;
use crate::ledgers::ContributionOrigin;
use crate::table_script::dependencies::{RelationshipHop, ScriptDependencyContext};
use crate::table_script::derived::{DependencyGraph, DerivedModel, GraphScope, Input};

/// A LOOKUP link to the changed table.
struct LinkReader {
    table: i64,
    link: String,
    /// Target columns its scripts read through the link.
    script_reads: Vec<(String, String)>,
    values: LinkReads,
}

/// A related aggregate that travels through the changed table.
struct SumReader {
    output: String,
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
    rate: Option<RateColumns>,
    /// The column each amount in the currency of its row takes that currency from.
    currencies: Vec<(String, String)>,
    local: BTreeMap<String, BTreeSet<Output>>,
    origins: BTreeMap<Output, ContributionOrigin>,
    postings: BTreeMap<Output, Vec<Posting>>,
}

/// Precomputed local reader metadata from `WriteSchema`, avoiding duplicate
/// `DependencyGraph`, column-mapping, and posting queries during a write.
#[derive(Clone)]
pub(in crate::tables_data::operations) struct WriteSeed {
    name: String,
    model: DerivedModel,
    rate: Option<RateColumns>,
    currencies: Vec<(String, String)>,
    local: BTreeMap<String, BTreeSet<Output>>,
    origins: BTreeMap<Output, ContributionOrigin>,
    postings: BTreeMap<Output, Vec<Posting>>,
}

#[derive(Clone)]
struct Posting {
    link: String,
    table: i64,
    column: String,
}

/// The readers of each table met so far, loaded once per change.
#[derive(Clone, Default)]
pub(in crate::tables_data::operations) struct Readers {
    tables: HashMap<i64, Arc<TableReaders>>,
    seeds: HashMap<i64, Arc<WriteSeed>>,
}

impl Readers {
    pub(in crate::tables_data::operations) fn seed(&mut self, table: i64, seed: WriteSeed) {
        self.seeds.insert(table, Arc::new(seed));
    }

    async fn of(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        table: i64,
    ) -> Result<&TableReaders, Status> {
        if !self.tables.contains_key(&table) {
            let loaded = match self.seeds.get(&table).cloned() {
                Some(seed) => load_with_seed(tx, table, seed.as_ref().clone()).await?,
                None => load(tx, table).await?,
            };
            self.tables.insert(table, Arc::new(loaded));
        }
        Ok(&self.tables[&table])
    }

    /// Start with every possible change of the saved row, but cross a row
    /// boundary before marking any of its own scripts. A local input alone
    /// is already available before storage.
    pub(in crate::tables_data::operations) async fn deferred(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        saved: i64,
        columns: BTreeSet<String>,
    ) -> Result<BTreeSet<String>, Status> {
        let root = self.of(tx, saved).await?;
        let mut pending = BTreeMap::<i64, BTreeSet<String>>::new();
        root.other_rows(columns, true, &mut pending);
        // A calculated link can supply the date or currency only after it moves.
        if let Some(rate) = &root.rate {
            for input in [&rate.currency, &rate.basis] {
                for link in root.model.own_row_inputs(input) {
                    if root.origins.contains_key(&Output::Script(link.to_owned())) {
                        pending.entry(saved).or_default().insert(link.to_owned());
                    }
                }
            }
        }

        // Each (table, column) propagates once. Only the row plan can tell
        // whether a path back to this table is a cycle in the actual data.
        let mut seen = BTreeMap::<i64, BTreeSet<String>>::new();
        while let Some((table, columns)) = pending.pop_first() {
            let reached = seen.entry(table).or_default();
            if columns.is_subset(reached) {
                continue;
            }
            let readers = self.of(tx, table).await?;
            let mut columns = readers.with_linked(tx, table, columns).await?;
            columns.retain(|name| reached.insert(name.clone()));
            for output in columns.iter().filter_map(|name| readers.local.get(name)).flatten() {
                match output {
                    Output::Script(name) => {
                        pending.entry(table).or_default().insert(name.clone());
                    }
                    Output::Rate => {
                        let rate = readers.rate.as_ref().unwrap();
                        pending.entry(table).or_default().extend([rate.date.clone(), rate.rate.clone()]);
                    }
                    Output::Posting(_) => readers.post_into(output, &mut pending),
                }
            }
            if table != saved {
                readers.other_rows(columns, false, &mut pending);
            }
        }
        Ok(seen.remove(&saved).unwrap_or_default())
    }

    /// Both the old contribution and today's link can affect a balance.
    pub(super) async fn targets(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        work: &Work,
    ) -> Result<Vec<Change>, Status> {
        let (table, row) = work.row;
        let readers = self.of(tx, table).await?;
        // A formula with an empty result can still have a contribution to reverse.
        let Some(origin) = readers.origins.get(&work.output) else {
            return Ok(Vec::new());
        };
        let mut balances: Vec<(i64, i64, String)> = sqlx::query_as(
            "SELECT target_table_definition_id, target_row_id, target_physical_column
             FROM quantity_ledger_contributions
             WHERE source_table_definition_id = $1 AND source_row_id = $2
               AND (script_id = $3 OR posting_column_id = $4)
             UNION
             SELECT target_table_definition_id, target_row_id, target_physical_column
             FROM boolean_ledger_contributions
             WHERE source_table_definition_id = $1 AND source_row_id = $2
               AND (script_id = $3 OR posting_column_id = $4)
             UNION
             SELECT target_table_definition_id, target_row_id, target_physical_column
             FROM enum_ledger_contributions
             WHERE source_table_definition_id = $1 AND source_row_id = $2
               AND (script_id = $3 OR posting_column_id = $4)",
        )
        .bind(table).bind(row).bind(origin.script_id()).bind(origin.posting_column_id())
        .fetch_all(&mut **tx).await.map_err(internal)?;
        let Some(postings) = readers.postings.get(&work.output) else {
            return Ok(balances.into_iter().map(Change::balance).collect());
        };
        let posting_links: Vec<&str> = postings
            .iter()
            .map(|posting| posting.link.as_str())
            .collect();
        let source = link_paths::load_columns(&mut **tx, table, &posting_links).await?;
        for posting in postings {
            let target: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT {} FROM {} WHERE id = $1 AND NOT deleted",
                quote_identifier(&posting.link), source.read_sql(),
            )))
            .bind(row).fetch_optional(&mut **tx).await.map_err(internal)?.flatten();
            if let Some(id) = target {
                balances.push((posting.table, id, posting.column.clone()));
            }
        }
        Ok(balances.into_iter().map(Change::balance).collect())
    }

    /// Rows with scripts that read any of the changes, directly or through
    /// linked values of rows in between.
    pub(super) async fn stale(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        changes: Vec<Change>,
    ) -> Result<BTreeMap<Work, Dirty>, Status> {
        // Keep an uninterrupted LOOKUP path even if a sum reaches the same output.
        let mut stale = BTreeMap::<Work, Dirty>::new();
        let mut seen = BTreeSet::<(i64, i64, Changed, bool)>::new();
        let mut pending = merged(changes);
        while let Some(mut change) = pending.pop() {
            let readers = self.of(tx, change.table).await?;
            if let Changed::Columns(columns) = change.changed {
                let mut columns = readers.with_linked(tx, change.table, columns).await?;
                // Moving a link can leave the values read through it unchanged.
                if let Local::Done(unchanged) | Local::Inputs(unchanged) = &change.local {
                    columns.retain(|name| !unchanged.contains(name));
                }
                change.changed = Changed::Columns(columns);
            }
            if !matches!(change.local, Local::Done(_)) {
                let mut outputs = BTreeSet::new();
                if change.local == Local::All {
                    outputs.extend(readers.model.columns.iter()
                        .filter(|item| !readers.model.projection_outputs().contains(&item.output))
                        .map(|item| Output::Script(item.output.clone())));
                }
                match &change.changed {
                    Changed::Whole => outputs.extend(readers.local.values().flatten().cloned()),
                    Changed::Columns(columns) => {
                        for name in columns {
                            if let Some(local) = readers.local.get(name) {
                                outputs.extend(local.iter().cloned());
                            }
                        }
                    }
                }
                for output in outputs {
                    for &row in &change.rows {
                        let work = Work { row: (change.table, row), output: output.clone() };
                        let dirty = stale.entry(work).or_default();
                        dirty.lookup_only |= change.lookup_only;
                        if output == Output::Rate && let Changed::Columns(columns) = &change.changed {
                            let rate = readers.rate.as_ref().unwrap();
                            let input = if columns.contains(&rate.currency) {
                                RateInput::Currency { date_supplied: false, rate_supplied: false }
                            } else {
                                RateInput::Refresh
                            };
                            dirty.rate_input = dirty.rate_input.max(input);
                        }
                    }
                }
            }
            change.rows.retain(|row| seen.insert((change.table, *row, change.changed.clone(), change.lookup_only)));
            if change.rows.is_empty() {
                continue;
            }
            for sum in &readers.sums {
                for position in sum.positions(&readers.name, &change.changed) {
                    let owners = sum.owners(tx, position, &change).await?;
                    for row in owners {
                        let work = Work { row: (sum.owner, row), output: Output::Script(sum.output.clone()) };
                        stale.entry(work).or_default();
                    }
                }
            }
            for link in &readers.links {
                // A restored target can already have links pointing at it.
                let all;
                let columns = match &change.changed {
                    Changed::Columns(columns) => columns,
                    Changed::Whole => {
                        all = link.values.shown().map(str::to_owned)
                            .chain(link.script_reads.iter().map(|(input, _)| input.clone())).collect();
                        &all
                    }
                };
                let values = link.values.changed_live_values(columns).collect::<Vec<_>>();
                if values.is_empty() && !link.read_by_script(columns) {
                    continue;
                }
                let rows = link.rows(tx, &change.rows).await?;
                for (input, output) in &link.script_reads {
                    if columns.contains(input) {
                        for &row in &rows {
                            let work = Work { row: (link.table, row), output: Output::Script(output.clone()) };
                            stale.entry(work).or_default().lookup_only |= change.lookup_only;
                        }
                    }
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
                    local: Local::Inputs(BTreeSet::new()),
                    lookup_only: change.lookup_only,
                });
            }
        }
        Ok(stale)
    }
}

impl TableReaders {
    fn post_into(&self, output: &Output, pending: &mut BTreeMap<i64, BTreeSet<String>>) {
        if let Some(postings) = self.postings.get(output) {
            for posting in postings {
                pending.entry(posting.table).or_default().insert(posting.column.clone());
            }
        }
    }

    fn other_rows(
        &self,
        columns: BTreeSet<String>,
        whole: bool,
        pending: &mut BTreeMap<i64, BTreeSet<String>>,
    ) {
        for link in &self.links {
            let outputs = pending.entry(link.table).or_default();
            outputs.extend(link.values.changed_live_values(&columns).map(|(_, name)| name.to_owned()));
            outputs.extend(link.script_reads.iter()
                .filter(|(input, _)| columns.contains(input)).map(|(_, name)| name.clone()));
        }
        for output in self.postings.keys() {
            if whole || matches!(output, Output::Script(name) if columns.contains(name)) {
                self.post_into(output, pending);
            }
        }
        let change = if whole { Changed::Whole } else { Changed::Columns(columns) };
        for sum in &self.sums {
            if !sum.positions(&self.name, &change).is_empty() {
                pending.entry(sum.owner).or_default().insert(sum.output.clone());
            }
        }
    }

    /// Adds what changes with `columns` in the same row without a script.
    async fn with_linked(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table: i64,
        columns: BTreeSet<String>,
    ) -> Result<BTreeSet<String>, Status> {
        let mut generated =
            link_reads::with_generated(&mut **tx, table, columns.clone()).await.map_err(internal)?;
        // The rate and publication date change only when their calculation writes them.
        if let Some(rate) = &self.rate {
            generated.retain(|name| columns.contains(name) || (name != &rate.rate && name != &rate.date));
        }
        let mut columns = with_derived(&self.model, generated);
        // The same number in another currency is another amount.
        let amounts = self.currencies.iter().filter(|(input, _)| columns.contains(input))
            .map(|(_, amount)| amount.clone()).collect::<Vec<_>>();
        columns.extend(amounts);
        Ok(with_derived(&self.model, columns))
    }
}

/// Rows refreshed one by one usually changed the same columns.
fn merged(changes: Vec<Change>) -> Vec<Change> {
    let mut groups = BTreeMap::<(i64, Changed, Local, bool), Change>::new();
    for change in changes {
        match groups.entry((change.table, change.changed.clone(), change.local.clone(), change.lookup_only)) {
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

/// Adds the linked values that follow `columns` in the same row.
fn with_derived(model: &DerivedModel, mut columns: BTreeSet<String>) -> BTreeSet<String> {
    loop {
        let found = model
            .columns
            .iter()
            .filter(|derived| model.projection_outputs().contains(&derived.output))
            .filter(|derived| !columns.contains(&derived.output))
            .filter(|derived| {
                derived.inputs.iter().any(|input| match input {
                    Input::SameRow(name) | Input::Presence(name) => columns.contains(name),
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

pub(in crate::tables_data::operations) fn build_seed(
    table: i64,
    name: String,
    graph: &DependencyGraph,
    model: DerivedModel,
    mappings: &[crate::catalog::shared::column_mapping::TableColumnMapping],
    rate: Option<RateColumns>,
    table_postings: &[crate::ledgers::posting::LedgerPosting],
) -> Result<WriteSeed, Status> {
    let mut local = BTreeMap::<String, BTreeSet<Output>>::new();
    let currencies = mappings.iter().filter_map(|column| {
        let input = column.row_currency.stored_currency_column()
            .or_else(|| column.row_currency.amount_source().map(|source| source.link_column.as_str()))?;
        Some((input.to_owned(), column.physical_name.clone()))
    }).collect::<Vec<_>>();
    if let Some(rate) = &rate {
        for input in [&rate.currency, &rate.basis] {
            local.entry(input.clone()).or_default().insert(Output::Rate);
        }
    }
    let mut origins = graph.metadata.iter()
        .filter(|column| column.table_definition_id == table)
        .map(|column| (Output::Posting(column.physical_name.clone()), ContributionOrigin::Posting(column.id)))
        .collect::<BTreeMap<_, _>>();
    let mut postings = BTreeMap::<Output, Vec<Posting>>::new();
    for script in &graph.scripts {
        let output = Output::Script(script.target_column.clone());
        origins.insert(output.clone(), ContributionOrigin::Script(script.id));
        // A result in the currency of its row is written again in another one.
        if let Some((input, _)) = currencies.iter().find(|(_, amount)| *amount == script.target_column) {
            local.entry(input.clone()).or_default().insert(output.clone());
        }
        for input in model.own_row_inputs(&script.target_column) {
            local.entry(input.to_owned()).or_default().insert(output.clone());
        }
        for dependency in graph.dependencies.iter().filter(|d| d.script_id == script.id) {
            let input = match &dependency.context {
                ScriptDependencyContext::RelatedAggregate { path, column, .. } => match path.first() {
                    Some(first) if leaves_by_link(first) => Some(&first.fk_column),
                    None => column.as_ref(),
                    _ => None,
                },
                ScriptDependencyContext::LedgerEffect { column, name_in_script, .. } => {
                    postings.entry(output.clone()).or_default().push(Posting {
                        link: name_in_script.clone(), table: dependency.target_table_id, column: column.clone(),
                    });
                    Some(name_in_script)
                }
                ScriptDependencyContext::ColumnAccess { .. } => None,
            };
            if let Some(input) = input {
                local.entry(input.clone()).or_default().insert(output.clone());
            }
        }
    }
    for posting in table_postings {
        let output = Output::Posting(posting.source.clone());
        for input in posting.row_columns() {
            local.entry(input.to_owned()).or_default().insert(output.clone());
        }
        postings.entry(output).or_default().push(Posting {
            link: posting.link.clone(),
            table: posting.target_table,
            column: posting.target.clone(),
        });
    }
    Ok(WriteSeed { name, model, rate, currencies, local, origins, postings })
}

async fn load_incoming(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
) -> Result<(Vec<LinkReader>, Vec<SumReader>), Status> {
    let rows: Vec<(i64, i64, String, Option<String>, Option<String>)> = sqlx::query_as(
        "SELECT link.column_id, reader.id, link_column.physical_name,
                dependency.context_info ->> 'column', script.target_column
         FROM table_definition_links link
         JOIN active_table_definitions reader ON reader.id = link.source_table_id
         JOIN table_definition_columns link_column ON link_column.id = link.column_id
         LEFT JOIN script_dependencies dependency
           ON dependency.link_column_id = link.column_id AND dependency.dependency_type = 'column_access'
         LEFT JOIN table_scripts script ON script.id = dependency.script_id
         WHERE link.linked_table_id = $1 AND link.mode = $2
         ORDER BY link.column_id",
    )
    .bind(table)
    .bind(LinkMode::Lookup as i16)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal)?;
    let mut links = Vec::new();
    for group in rows.chunk_by(|a, b| a.0 == b.0) {
        let (column, reader, link, _, _) = &group[0];
        let script_reads = group.iter()
            .filter_map(|(_, _, _, input, output)| input.clone().zip(output.clone()))
            .collect();
        let values = link_reads::load(&mut **tx, *column).await.map_err(internal)?;
        links.push(LinkReader {
            table: *reader, link: link.clone(), script_reads, values,
        });
    }
    // A path names its tables, and names resolve in the owner's profile.
    let rows: Vec<(i64, String, String, serde_json::Value)> = sqlx::query_as(
        "SELECT owner.id, owner_schema.name, script.target_column, dependency.context_info
         FROM script_dependencies dependency
         JOIN table_scripts script ON script.id = dependency.script_id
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
    for (owner, owner_schema, output, context) in rows {
        let ScriptDependencyContext::RelatedAggregate { column, path, .. } =
            serde_json::from_value(context).map_err(internal)?
        else {
            return Err(internal("Aggregate dependency has column context"));
        };
        sums.push(SumReader { output, owner, owner_schema, column, path });
    }
    Ok((links, sums))
}

async fn load_with_seed(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    seed: WriteSeed,
) -> Result<TableReaders, Status> {
    let (links, sums) = load_incoming(tx, table).await?;
    Ok(TableReaders {
        name: seed.name,
        links,
        sums,
        model: seed.model,
        rate: seed.rate,
        currencies: seed.currencies,
        local: seed.local,
        origins: seed.origins,
        postings: seed.postings,
    })
}

async fn load(tx: &mut Transaction<'_, Postgres>, table: i64) -> Result<TableReaders, Status> {
    let name = sqlx::query_scalar("SELECT table_name FROM active_table_definitions WHERE id = $1")
        .bind(table).fetch_one(&mut **tx).await.map_err(internal)?;
    let (links, sums) = load_incoming(tx, table).await?;
    let graph = DependencyGraph::load(tx, &[table], GraphScope::Owned).await?;
    let model = graph.model(table)?;
    let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(
        &mut **tx, table, &[],
    ).await.map_err(internal)?;
    let rate = RateColumns::from_mappings(&mappings)?;
    let table_postings = crate::ledgers::posting::load(&mut **tx, table).await?;
    let seed = build_seed(table, name, &graph, model, &mappings, rate, &table_postings)?;
    Ok(TableReaders {
        name: seed.name,
        links,
        sums,
        model: seed.model,
        rate: seed.rate,
        currencies: seed.currencies,
        local: seed.local,
        origins: seed.origins,
        postings: seed.postings,
    })
}

impl LinkReader {
    fn read_by_script(&self, columns: &BTreeSet<String>) -> bool {
        self.script_reads.iter().any(|(name, _)| columns.contains(name))
    }

    /// A row with suspended LOOKUPs keeps the values it was locked with.
    async fn rows(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        targets: &BTreeSet<i64>,
    ) -> Result<BTreeSet<i64>, Status> {
        let source = link_paths::load_columns(&mut **tx, self.table, &[self.link.as_str()]).await?;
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
