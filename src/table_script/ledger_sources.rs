//! A posting must keep the facts it was made from. Only reads through LOOKUP
//! start a dependency here. Balances and aggregates are not themselves LOOKUPs.

use std::collections::{BTreeMap, HashMap, VecDeque, btree_map::Entry};

use common::alias::canonical_table_name;
use common::proto::kompress::table_definition::LinkMode;
use sqlx::{Postgres, Transaction};
use tonic::{Code, Status};

use super::dependencies::{DependencyKind, ScriptDependencyContext};
use super::derived::{DependencyGraph, GraphScope};
use crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::error::internal;
use crate::table_definition::models::{companion_role, parse_link_mode};

/// Column ids identify (table, physical column), even across self links.
#[derive(Clone, Copy)]
struct Lookup {
    value: i64,
    link: i64,
}

#[derive(Default)]
struct Sources {
    readers: HashMap<i64, Vec<i64>>,
    live: BTreeMap<i64, Lookup>,
}

impl Sources {
    fn reads(&mut self, output: i64, input: i64) {
        self.readers.entry(input).or_default().push(output);
    }

    fn follow(&mut self) {
        let mut pending = self.live.keys().copied().collect::<VecDeque<_>>();
        // Each column enters the queue once, including in recursive sums.
        while let Some(input) = pending.pop_front() {
            let lookup = self.live[&input];
            for output in self.readers.remove(&input).unwrap_or_default() {
                if let Entry::Vacant(entry) = self.live.entry(output) {
                    entry.insert(Lookup {
                        value: input,
                        link: lookup.link,
                    });
                    pending.push_back(output);
                }
            }
        }
    }
}

/// Check the finished definition, after all scripts in a copy or import. An
/// aggregate can carry a changed input through any number of tables in its
/// profile. Reads across profiles already stop at a COPIED or start a LOOKUP.
pub(crate) async fn validate(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<(), Status> {
    // Two edits on different tables must see each other's committed dependencies.
    sqlx::query!(
        "SELECT id FROM schemas WHERE id = $1 FOR NO KEY UPDATE",
        schema_id
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(internal)?;
    let tables = crate::catalog::repo::tables::ids_in_schema(&mut **tx, schema_id)
        .await
        .map_err(internal)?;
    let postings = sqlx::query!(
        "SELECT p.source_column_id, p.link_column_id, p.date_column_id
         FROM table_definition_ledger_postings p
         JOIN table_definition_columns source ON source.id = p.source_column_id
         WHERE source.table_definition_id = ANY($1)
         ORDER BY p.source_column_id, p.link_column_id",
        &tables,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(internal)?;
    // Number and date may follow a linked header. Header edits are checked
    // against the posted journal when the header changes.
    let journal_inputs: Vec<i64> = sqlx::query_scalar(
        "SELECT source.id FROM table_accounting_definitions journal
         JOIN table_definition_columns source ON source.table_definition_id = journal.table_definition_id
           AND source.physical_name IN (journal.debit_physical_column, journal.credit_physical_column, journal.account_physical_column)
         WHERE journal.table_definition_id = ANY($1) ORDER BY source.id",
    )
    .bind(&tables)
    .fetch_all(&mut **tx).await.map_err(internal)?;
    if postings.is_empty() && journal_inputs.is_empty() && !sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM script_dependencies WHERE source_table_id = ANY($1) AND dependency_type = $2) AS "exists!""#,
        &tables, DependencyKind::LedgerEffect.as_str(),
    ).fetch_one(&mut **tx).await.map_err(internal)? {
        return Ok(());
    }

    let graph = DependencyGraph::load(tx, &tables, GraphScope::Owned).await?;
    let visible = graph.tables.iter()
        .filter(|table| table.schema_id == schema_id || table.profile == GLOBAL_SCHEMA_NAME)
        .map(|table| (canonical_table_name(&table.table_name), table.id))
        .collect::<HashMap<_, _>>();
    let ids = graph
        .metadata
        .iter()
        .map(|c| ((c.table_definition_id, c.physical_name.as_str()), c.id))
        .collect::<HashMap<_, _>>();
    let column_id = |table, name: &str| {
        ids.get(&(table, name))
            .copied()
            .ok_or_else(|| internal("Missing ledger dependency column"))
    };
    let mut sources = Sources::default();
    let mut modes = HashMap::new();
    let columns = sqlx::query!(
        r#"SELECT c.id, c.table_definition_id, c.generated_from_physical_column,
                  c.currency_column, c.currency_source_link, link.mode AS "link_mode?", p.mode AS "projection_mode?"
           FROM table_definition_columns c
           LEFT JOIN table_definition_links link ON link.column_id = c.id
           LEFT JOIN table_definition_link_projections p ON p.output_column_id = c.id
           WHERE c.table_definition_id = ANY($1) AND c.child_link_column_id IS NULL"#,
        &tables,
    ).fetch_all(&mut **tx).await.map_err(internal)?;
    let mut projections = HashMap::new();
    for column in columns {
        if let Some(mode) = column.link_mode {
            modes.insert(column.id, parse_link_mode(mode)?);
        }
        if let Some(mode) = column.projection_mode {
            projections.insert(column.id, parse_link_mode(mode)?);
        }
        let table = column.table_definition_id;
        if let Some(parent) = column.generated_from_physical_column {
            sources.reads(column.id, column_id(table, &parent)?);
        }
        if let Some(currency) = column.currency_source_link.or(column.currency_column) {
            sources.reads(column.id, column_id(table, &currency)?);
        }
    }
    for projection in &graph.projections {
        let mode = projections
            .get(&projection.output_column_id)
            .ok_or_else(|| internal("Missing linked value mode"))?;
        if *mode == LinkMode::Lookup {
            sources.live.insert(
                projection.output_column_id,
                Lookup {
                    value: projection.source_column_id,
                    link: projection.link_column_id,
                },
            );
        } else {
            // A different link selects a different copy.
            sources.reads(projection.output_column_id, projection.link_column_id);
        }
    }

    // Conversions also read the date and the user's rate selection.
    let conversions = sqlx::query!(
        "SELECT conversion.date_column_id, companion.id AS input, output.id AS output
         FROM table_definition_conversions conversion
         JOIN table_definition_columns amount ON amount.id = conversion.amount_column_id
         JOIN table_definition_columns companion ON companion.table_definition_id = amount.table_definition_id
           AND companion.generated_from_physical_column = amount.physical_name
           AND companion.generated_role IN ($2, $3, $4)
         JOIN table_definition_columns output ON output.table_definition_id = amount.table_definition_id
           AND output.generated_from_physical_column = amount.physical_name
           AND output.generated_role IN ($3, $5, $6)
         WHERE amount.table_definition_id = ANY($1)",
        &tables, companion_role::RATE_MODE, companion_role::RATE_DATE, companion_role::RATE,
        companion_role::CONVERTED, companion_role::CONVERSION,
    ).fetch_all(&mut **tx).await.map_err(internal)?;
    for conversion in conversions {
        sources.reads(conversion.output, conversion.date_column_id);
        sources.reads(conversion.output, conversion.input);
    }

    let mut outputs = HashMap::new();
    for script in &graph.scripts {
        outputs.insert(
            script.id,
            column_id(script.table_id, &script.target_column)?,
        );
    }
    let mut pushes = Vec::new();
    for dependency in &graph.dependencies {
        let output = outputs[&dependency.script_id];
        match &dependency.context {
            ScriptDependencyContext::ColumnAccess { column, .. } => {
                let value = column_id(dependency.target_table_id, column)?;
                if let Some(link) = dependency.link_column_id {
                    let mode = modes
                        .get(&link)
                        .ok_or_else(|| internal("Missing script link mode"))?;
                    if *mode == LinkMode::Lookup {
                        sources.live.insert(output, Lookup { value, link });
                    } else {
                        sources.reads(output, link);
                    }
                } else {
                    sources.reads(output, value);
                }
            }
            ScriptDependencyContext::RelatedAggregate { column, path, .. } => {
                // Even a count changes when a link moves a row between groups.
                for hop in path {
                    if let Some(&table) = visible.get(&canonical_table_name(&hop.fk_source_table))
                        && let Some(&link) = ids.get(&(table, hop.fk_column.as_str()))
                    {
                        sources.reads(output, link);
                    }
                }
                if let Some(column) = column {
                    sources.reads(output, column_id(dependency.target_table_id, column)?);
                }
            }
            ScriptDependencyContext::LedgerEffect { .. } => {
                let link = dependency
                    .link_column_id
                    .ok_or_else(|| internal("Ledger effect has no link"))?;
                pushes.push((output, Some(link), None));
            }
        }
    }
    pushes.extend(
        postings
            .into_iter()
            .map(|p| (p.source_column_id, Some(p.link_column_id), p.date_column_id)),
    );
    pushes.extend(journal_inputs.into_iter().map(|column| (column, None, None)));
    sources.follow();
    for (push, link, date) in pushes {
        for input in [Some(push), link, date].into_iter().flatten() {
            if let Some(lookup) = sources.live.get(&input) {
                let value = if input == push { lookup.value } else { input };
                return Err(crate::i18n::status_args(
                    Code::FailedPrecondition,
                    "server-ledger-lookup-source",
                    &[
                        ("push", label(&graph, push)?),
                        ("value", label(&graph, value)?),
                        ("link", label(&graph, lookup.link)?),
                    ],
                ));
            }
        }
    }
    Ok(())
}

fn label(graph: &DependencyGraph, id: i64) -> Result<String, Status> {
    let column = graph
        .metadata
        .iter()
        .find(|c| c.id == id)
        .ok_or_else(|| internal("Missing posting column"))?;
    let table = graph
        .tables
        .iter()
        .find(|t| t.id == column.table_definition_id)
        .ok_or_else(|| internal("Missing posting table"))?;
    Ok(format!("{}.{}", table.table_name, column.display_name))
}
