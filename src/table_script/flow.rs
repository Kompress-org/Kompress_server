//! Compile field dependencies when metadata changes. A table-level graph cannot
//! tell a stock posting from a formula reading an unrelated field on that table.
use std::collections::{BTreeMap, BTreeSet, HashMap};

use common::proto::kompress::table_definition::LinkMode;
use common::proto::kompress::tables_data::ChangeDependency;
use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::dependencies::{RelationshipHop, ScriptDependencyContext};
use super::derived::{DependencyGraph, GraphScope};
use crate::error::internal;
use crate::ledgers::ContributionOrigin;
use crate::table_definition::models::parse_link_mode;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Owned,
    Balance,
    Live,
    Pinned,
}

#[derive(Default)]
struct Flow {
    inputs: BTreeMap<i64, BTreeSet<i64>>,
    live: BTreeSet<i64>,
    postings: BTreeSet<i64>,
    balances: BTreeSet<i64>,
    conversions: BTreeSet<i64>,
    posters: BTreeMap<i64, Poster>,
    /// What a formula reads from another row, as (input, output). A stored
    /// result follows its owner, so only a value read live is refused.
    linked: BTreeSet<(i64, i64)>,
    unowned: BTreeSet<(i64, i64)>,
}

/// Everything one column posts is replaced together, so it waits for all
/// inputs of all its postings and reaches all their balances in one step.
#[derive(Default)]
struct Poster {
    inputs: BTreeSet<i64>,
    balances: BTreeSet<i64>,
}

impl Flow {
    fn post(&mut self, column: i64, inputs: impl IntoIterator<Item = i64>, balance: i64) {
        let poster = self.posters.entry(column).or_default();
        poster.inputs.insert(column);
        poster.inputs.extend(inputs);
        poster.balances.insert(balance);
    }


    fn edge(&mut self, input: i64, output: i64, kind: Kind) {
        match kind {
            Kind::Pinned => return,
            Kind::Live => { self.live.insert(output); }
            Kind::Balance => {
                self.postings.insert(input);
                self.balances.insert(output);
            }
            Kind::Owned => {}
        }
        self.inputs.entry(output).or_default().insert(input);
    }

    /// The stage of a posting column is the number of earlier balance stages
    /// it actually reads. Independent fields in two tables may post both ways.
    fn order(mut self, label: impl Fn(i64) -> String) -> Result<(BTreeSet<i64>, BTreeMap<i64, i32>), Status> {
        let posters = std::mem::take(&mut self.posters);
        for poster in posters.values() {
            for &balance in &poster.balances {
                for &input in &poster.inputs {
                    self.edge(input, balance, Kind::Balance);
                }
            }
        }
        let mut depth = BTreeMap::<i64, i32>::new();
        let mut pending = self.inputs.keys().copied().collect::<BTreeSet<_>>();
        let mut consumers = BTreeMap::<i64, Vec<i64>>::new();
        let mut ready = BTreeSet::new();
        for (&output, inputs) in &mut self.inputs {
            inputs.retain(|input| {
                if self.live.contains(input) {
                    self.live.insert(output);
                }
                pending.contains(input)
            });
            for input in inputs.iter() {
                consumers.entry(*input).or_default().push(output);
            }
            if inputs.is_empty() {
                ready.insert(output);
            }
        }
        while let Some(input) = ready.pop_first() {
            pending.remove(&input);
            let level = *depth.entry(input).or_default() + i32::from(self.balances.contains(&input));
            for &output in consumers.get(&input).into_iter().flatten() {
                if self.live.contains(&input) {
                    self.live.insert(output);
                }
                let output_depth = depth.entry(output).or_default();
                *output_depth = (*output_depth).max(level);
                let inputs = self.inputs.get_mut(&output).expect("registered consumer");
                inputs.remove(&input);
                if inputs.is_empty() {
                    ready.insert(output);
                }
            }
        }
        if let Some(mut column) = pending.pop_first() {
            let mut path = vec![];
            loop {
                if let Some(start) = path.iter().position(|node| *node == column) {
                    path.push(column);
                    let names = path[start..].iter().copied().map(&label).collect::<Vec<_>>();
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument, "server-calculation-cycle",
                        &[("v0", names.join(" → "))],
                    ));
                }
                path.push(column);
                column = *self.inputs[&column].first().expect("unresolved predecessor");
            }
        }
        let unowned = self.unowned.first()
            .or_else(|| self.linked.iter().find(|(input, _)| self.live.contains(input)));
        if let Some(&(input, output)) = unowned {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument, "server-calculation-live-input",
                &[("v0", label(output)), ("v1", label(input))],
            ));
        }
        for (blocked, key) in [
            (&self.postings, "server-calculation-live-posting"),
            (&self.conversions, "server-calculation-live-conversion"),
        ] {
            if let Some(&column) = blocked.intersection(&self.live).next() {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument, key, &[("v0", label(column))],
                ));
            }
        }
        let stages = posters.into_iter().map(|(column, poster)| {
            let stage = poster.inputs.iter().filter_map(|input| depth.get(input)).max();
            (column, stage.copied().unwrap_or_default())
        }).collect();
        Ok((self.live, stages))
    }
}

fn aggregate_kind(
    path: &[RelationshipHop],
    owners: &HashMap<String, (String, String)>,
) -> Kind {
    if path.iter().all(|hop| {
        hop.fk_source_table == hop.to_table
            && owners.get(&hop.to_table).is_some_and(|(parent, column)| {
                parent == &hop.from_table && column == &hop.fk_column
            })
    }) {
        Kind::Owned
    } else {
        Kind::Live
    }
}

/// Physical edges for both the schema compiler and the per-row evaluator.
/// Every declared rate is a step, even if it is only consumed by children.
pub(super) async fn conversion_inputs(
    tx: &mut Transaction<'_, Postgres>,
    tables: &[i64],
) -> Result<Vec<(i64, Option<i64>)>, Status> {
    sqlx::query_as(
        "SELECT rate.rate_column_id, input.id
         FROM table_definition_rates rate
         JOIN table_definition_columns choice ON choice.id = rate.rate_column_id
         JOIN table_definitions t ON t.id = choice.table_definition_id
         LEFT JOIN table_definition_columns input ON
             input.id IN (rate.date_column_id, rate.source_currency_column_id, rate.owner_rate_column_id)
             OR (input.table_definition_id = choice.table_definition_id AND (
                 (input.generated_from_physical_column = choice.physical_name AND input.generated_role IN ('rate_mode', 'rate_date'))
                 OR (rate.owner_rate_column_id IS NOT NULL AND input.physical_name = t.lifecycle_policy->>'owner_link_column')
             ))
         WHERE choice.table_definition_id = ANY($1)
         UNION ALL
         SELECT conversion.converted_column_id, input.id
         FROM table_definition_conversions conversion
         JOIN table_definition_columns amount ON amount.id = conversion.amount_column_id
         CROSS JOIN LATERAL (VALUES (conversion.amount_column_id), (conversion.rate_column_id)) AS input(id)
         WHERE amount.table_definition_id = ANY($1)
         ORDER BY 1, 2",
    ).bind(tables).fetch_all(&mut **tx).await.map_err(internal)
}

/// Inserts hold the definition for share. Take this boundary while holding it
/// for update, including deleted rows so a restore never opts into a new rule.
pub(super) async fn last_row_id(tx: &mut Transaction<'_, Postgres>, table: i64) -> Result<i64, Status> {
    let source = crate::catalog::shared::table_source::load(&mut **tx, table).await?;
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COALESCE(MAX(id), 0) FROM {} WHERE {}",
        source.physical_relation(), source.scope_predicate(),
    ))).fetch_one(&mut **tx).await.map_err(internal)
}

pub(crate) fn in_use(table: &str) -> Status {
    crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-calculation-in-use",
        &[("table", table.to_owned())])
}

pub(crate) async fn validate(tx: &mut Transaction<'_, Postgres>, table: i64) -> Result<(), Status> {
    // Serialize declarations across tables, including two concurrent halves of
    // a cycle. Readers use the previous complete classification until commit.
    let schema = sqlx::query_scalar::<_, i64>(
        "SELECT s.id FROM schemas s JOIN table_definitions t ON t.schema_id = s.id
         WHERE t.id = $1 FOR NO KEY UPDATE OF s",
    ).bind(table).fetch_one(&mut **tx).await.map_err(internal)?;
    let (tables, graph, flow) = load(tx, schema, None).await?;
    let (live, stages) = flow.order(|id| {
        let Some(c) = graph.metadata.iter().find(|c| c.id == id) else { return id.to_string() };
        let table = graph.tables.iter().find(|t| t.id == c.table_definition_id)
            .map(|t| t.table_name.as_str()).unwrap_or_default();
        format!("{}.{}", table, c.display_name)
    })?;
    let live = live.into_iter().collect::<Vec<_>>();
    // Changing ownership can turn an existing live total into a stored one
    // or vice versa. Neither dropping its value nor rewriting old rows is safe.
    let changed = sqlx::query_as::<_, (i64, String, i64)>(
        "SELECT t.id, t.table_name, s.applies_after_id FROM table_scripts s
         JOIN table_definitions t ON t.id = s.table_definitions_id
         JOIN table_definition_columns c ON c.table_definition_id = t.id AND c.physical_name = s.target_column
         LEFT JOIN table_live_columns l ON l.column_id = c.id
         WHERE t.id = ANY($1) AND (l.column_id IS NOT NULL) <> (c.id = ANY($2))
         ORDER BY t.id FOR UPDATE OF t",
    ).bind(&tables).bind(&live).fetch_all(&mut **tx).await.map_err(internal)?;
    for (table, name, after) in changed {
        if last_row_id(tx, table).await? > after {
            return Err(in_use(&name));
        }
    }
    sqlx::query(
        "DELETE FROM table_live_columns l USING table_definition_columns c
         WHERE c.id = l.column_id AND c.table_definition_id = ANY($1) AND NOT (c.id = ANY($2))",
    ).bind(&tables).bind(&live).execute(&mut **tx).await.map_err(internal)?;
    sqlx::query("INSERT INTO table_live_columns SELECT unnest($1::BIGINT[]) ON CONFLICT DO NOTHING")
        .bind(&live).execute(&mut **tx).await.map_err(internal)?;
    let (columns, stages): (Vec<i64>, Vec<i32>) = stages.into_iter().filter(|(_, stage)| *stage > 0).unzip();
    sqlx::query(
        "DELETE FROM table_posting_stages p USING table_definition_columns c
         WHERE c.id = p.column_id AND c.table_definition_id = ANY($1)",
    ).bind(&tables).execute(&mut **tx).await.map_err(internal)?;
    sqlx::query("INSERT INTO table_posting_stages SELECT * FROM unnest($1::BIGINT[], $2::INTEGER[])")
        .bind(&columns).bind(&stages).execute(&mut **tx).await.map_err(internal)?;
    Ok(())
}

/// The stages a save follows are the ones its definitions were accepted
/// with. Most tables have none, because they post before any balance.
pub(crate) async fn posting_stages(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
) -> Result<BTreeMap<ContributionOrigin, i32>, Status> {
    let rows = sqlx::query_as::<_, (i64, Option<i64>, i32)>(
        "SELECT c.id, script.id, p.stage
         FROM table_posting_stages p
         JOIN table_definition_columns c ON c.id = p.column_id
         LEFT JOIN table_scripts script ON script.table_definitions_id = c.table_definition_id
             AND script.target_column = c.physical_name
         WHERE c.table_definition_id = $1",
    ).bind(table).fetch_all(&mut **tx).await.map_err(internal)?;
    let mut stages = BTreeMap::new();
    for (column, script, stage) in rows {
        stages.insert(ContributionOrigin::Posting(column), stage);
        if let Some(script) = script {
            stages.insert(ContributionOrigin::Script(script), stage);
        }
    }
    Ok(stages)
}

/// Only connect fields that the preview already discloses. Across tables,
/// use the actual locked owner chains, never a match on row ids or names.
pub(crate) async fn changed_inputs(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    changed: &BTreeMap<(String, String), BTreeSet<i64>>,
    related: &BTreeMap<(i64, i64), BTreeSet<(i64, i64)>>,
) -> Result<Vec<ChangeDependency>, Status> {
    if changed.len() < 2 { return Ok(Vec::new()) }
    let names = changed.keys().map(|(table, _)| table.as_str()).collect::<BTreeSet<_>>();
    let (_, graph, flow) = load(tx, schema, Some(names.into_iter().collect())).await?;
    let tables = graph.tables.iter().filter(|table| table.schema_id == schema)
        .map(|table| (table.id, &table.table_name)).collect::<HashMap<_, _>>();
    let visible = graph.metadata.iter().filter_map(|column| {
        let table = *tables.get(&column.table_definition_id)?;
        let rows = changed.get(&(table.clone(), column.display_name.clone()))?;
        Some((column.id, (table, column, rows)))
    }).collect::<HashMap<_, _>>();
    let mut dependencies = Vec::new();
    for (output, inputs) in flow.inputs {
        let Some(&(table, column, rows)) = visible.get(&output) else { continue };
        for input in inputs {
            let Some(&(source, field, sources)) = visible.get(&input) else { continue };
            for &id in rows {
                let key = (column.table_definition_id, id);
                for &(input_table, input_id) in std::iter::once(&key).chain(related.get(&key).into_iter().flatten()) {
                    if input_table == field.table_definition_id && sources.contains(&input_id) {
                        dependencies.push(ChangeDependency {
                            table_name: table.clone(), id, column: column.display_name.clone(),
                            input_table: source.clone(), input_id, input_column: field.display_name.clone(),
                        });
                    }
                }
            }
        }
    }
    Ok(dependencies)
}

async fn load(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    names: Option<Vec<&str>>,
) -> Result<(Vec<i64>, DependencyGraph, Flow), Status> {
    let tables = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM active_table_definitions
         WHERE schema_id = $1 AND ($2::TEXT[] IS NULL OR table_name = ANY($2)) ORDER BY id",
    ).bind(schema).bind(names).fetch_all(&mut **tx).await.map_err(internal)?;
    let graph = DependencyGraph::load(tx, &tables, GraphScope::Owned).await?;
    let fields = graph.metadata.iter().map(|c| ((c.table_definition_id, c.physical_name.as_str()), c.id))
        .collect::<HashMap<_, _>>();
    let field = |table, name: &str| fields.get(&(table, name)).copied();
    let table_ids = graph.tables.iter().map(|t| (t.table_name.as_str(), t.id)).collect::<HashMap<_, _>>();
    let mut owners = HashMap::new();
    let mut owner_links = BTreeSet::new();
    let mut modes = HashMap::new();
    for (id, mode, child, parent, owner) in sqlx::query_as::<_, (i64, i16, String, String, Option<String>)>(
        "SELECT l.column_id, l.mode, child.table_name, parent.table_name, c.physical_name
         FROM table_definition_links l
         JOIN active_table_definitions child ON child.id = l.source_table_id
         JOIN active_table_definitions parent ON parent.id = l.linked_table_id
         LEFT JOIN table_definition_columns c ON c.id = l.column_id
             AND c.physical_name = child.lifecycle_policy->>'owner_link_column'
         WHERE child.schema_id = $1",
    ).bind(schema).fetch_all(&mut **tx).await.map_err(internal)? {
        modes.insert(id, parse_link_mode(mode)?);
        if let Some(link) = owner {
            owner_links.insert(id);
            owners.insert(child, (parent, link));
        }
    }

    let projections = sqlx::query_as::<_, (i64, i64, i64, i16)>(
        "SELECT p.output_column_id, p.link_column_id, p.source_column_id, p.mode
         FROM table_definition_link_projections p
         JOIN table_definition_columns c ON c.id = p.output_column_id
         WHERE c.table_definition_id = ANY($1)",
    ).bind(&tables).fetch_all(&mut **tx).await.map_err(internal)?;
    let lookups = projections.iter().filter(|(.., mode)| *mode == LinkMode::Lookup as i16)
        .map(|(output, ..)| *output).collect::<BTreeSet<_>>();
    let mut flow = Flow::default();
    for script in &graph.scripts {
        let output = field(script.table_id, &script.target_column)
            .ok_or_else(|| internal("Missing script output"))?;
        for dependency in graph.dependencies.iter().filter(|d| d.script_id == script.id) {
            let target = dependency.target_table_id;
            if let Some(link) = dependency.link_column_id {
                flow.edge(link, output, Kind::Owned);
            }
            match &dependency.context {
                ScriptDependencyContext::RelatedAggregate { column, path, .. } => {
                    let kind = aggregate_kind(path, &owners);
                    // Even COUNT(*) depends on membership. It does not depend
                    // on any of the row's monetary inputs.
                    if kind == Kind::Live {
                        flow.live.insert(output);
                    }
                    for hop in path {
                        if let Some(&table) = table_ids.get(hop.fk_source_table.as_str())
                            && let Some(link) = field(table, &hop.fk_column)
                        {
                            flow.edge(link, output, kind);
                        }
                    }
                    if let Some(input) = column.as_deref().and_then(|name| field(target, name)) {
                        flow.edge(input, output, kind);
                    }
                }
                ScriptDependencyContext::ColumnAccess { column, .. } => {
                    if let Some(input) = field(target, column) {
                        let pinned = dependency.link_column_id.is_some_and(|link| {
                            modes.get(&link) == Some(&LinkMode::Copied)
                        });
                        if !pinned {
                            match dependency.link_column_id {
                                Some(link) if !owner_links.contains(&link) => { flow.unowned.insert((input, output)); }
                                Some(_) => { flow.linked.insert((input, output)); }
                                None if lookups.contains(&input) => { flow.linked.insert((input, output)); }
                                None => {}
                            }
                        }
                        flow.edge(input, output, if pinned { Kind::Pinned } else { Kind::Owned });
                    }
                }
                ScriptDependencyContext::LedgerEffect { column, .. } => {
                    let balance = field(target, column).ok_or_else(|| internal("Missing ledger target"))?;
                    flow.post(output, [], balance);
                }
            }
        }
    }
    for (output, link, source, mode) in projections {
        let pinned = parse_link_mode(mode)? == LinkMode::Copied;
        flow.edge(link, output, Kind::Owned);
        flow.edge(source, output, if pinned {
            Kind::Pinned
        } else if owner_links.contains(&link) {
            Kind::Owned
        } else {
            Kind::Live
        });
    }
    for (output, input) in conversion_inputs(tx, &tables).await? {
        flow.conversions.insert(output);
        if let Some(input) = input {
            flow.edge(input, output, Kind::Owned);
        }
    }
    for (source, link, target, date) in sqlx::query_as::<_, (i64, i64, i64, Option<i64>)>(
        "SELECT p.source_column_id, p.link_column_id, p.target_column_id, p.date_column_id
         FROM table_definition_ledger_postings p
         JOIN table_definition_columns c ON c.id = p.source_column_id
         WHERE c.table_definition_id = ANY($1)",
    ).bind(&tables).fetch_all(&mut **tx).await.map_err(internal)? {
        flow.post(source, std::iter::once(link).chain(date), target);
    }
    Ok((tables, graph, flow))
}

/// One field of an owner that its owned rows calculate with. A LOOKUP shows
/// it as `output` without storing it, so the readers of `output` follow too.
/// A formula holds up an owner edit only on rows where it applies.
#[derive(sqlx::FromRow)]
pub(crate) struct OwnedReader {
    pub(crate) table: i64,
    pub(crate) owner_link: String,
    pub(crate) input: String,
    pub(crate) output: Option<String>,
    pub(crate) calculates_after: Option<i64>,
}

/// Together with the owner's rows these are one document. A COPIED value
/// keeps what it was and an ordinary link is read when it is needed.
pub(crate) async fn owned_readers(
    tx: &mut Transaction<'_, Postgres>,
    owner: i64,
) -> Result<Vec<OwnedReader>, Status> {
    sqlx::query_as(
        "SELECT child.id AS \"table\", col.physical_name AS owner_link, reads.input, reads.output, reads.calculates_after
         FROM active_table_definitions parent
         JOIN table_definition_links link ON link.linked_table_id = parent.id
         JOIN active_table_definitions child ON child.id = link.source_table_id AND child.schema_id = parent.schema_id
         JOIN table_definition_columns col ON col.id = link.column_id
             AND col.physical_name = child.lifecycle_policy->>'owner_link_column'
         CROSS JOIN LATERAL (
             SELECT d.context_info->>'column' AS input, NULL AS output, s.applies_after_id AS calculates_after
             FROM script_dependencies d JOIN table_scripts s ON s.id = d.script_id
             WHERE d.link_column_id = col.id AND d.dependency_type = 'column_access' AND link.mode = $2
             UNION
             SELECT source.physical_name, output.physical_name, (
                 SELECT MIN(CASE WHEN s.table_definitions_id = child.id THEN s.applies_after_id ELSE 0 END)
                 FROM script_dependencies d JOIN table_scripts s ON s.id = d.script_id
                 WHERE d.target_table_id = child.id AND d.context_info->>'column' = output.physical_name
             )
             FROM table_definition_link_projections p
             JOIN table_definition_columns source ON source.id = p.source_column_id
             JOIN table_definition_columns output ON output.id = p.output_column_id
             WHERE p.link_column_id = col.id AND p.mode = $2
             UNION
             SELECT inherited.physical_name, NULL, NULL
             FROM table_definition_rates rate
             JOIN table_definition_columns selection ON selection.id = rate.rate_column_id
             JOIN table_definition_columns inherited ON inherited.id = rate.owner_rate_column_id
             WHERE selection.table_definition_id = child.id AND inherited.table_definition_id = parent.id
         ) reads
         WHERE parent.id = $1
         ORDER BY child.id",
    ).bind(owner).bind(LinkMode::Lookup as i16).fetch_all(&mut **tx).await.map_err(internal)
}

/// A stored aggregate can only cross ownership links. A membership change
/// at any point in its path affects the result, even for COUNT(*) or when
/// the changed table is an intermediate owner rather than the last child.
pub(crate) async fn owner_consumers(
    tx: &mut Transaction<'_, Postgres>,
    changed_table: i64,
) -> Result<BTreeSet<i64>, Status> {
    let ids = sqlx::query_scalar::<_, i64>(
        "SELECT DISTINCT script.table_definitions_id
         FROM active_table_definitions changed
         JOIN table_scripts script ON script.schema_id = changed.schema_id
         JOIN table_definition_columns output ON output.table_definition_id = script.table_definitions_id
             AND output.physical_name = script.target_column
         JOIN script_dependencies d ON d.script_id = script.id
         WHERE changed.id = $1 AND d.dependency_type = 'related_aggregate'
             AND NOT EXISTS (SELECT 1 FROM table_live_columns live WHERE live.column_id = output.id)
             AND EXISTS (SELECT 1 FROM jsonb_array_elements(d.context_info->'path') hop
                         WHERE hop->>'to_table' = changed.table_name)",
    ).bind(changed_table).fetch_all(&mut **tx).await.map_err(internal)?;
    Ok(ids.into_iter().collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_path_made_entirely_of_owner_links_is_stored() {
        let owners = HashMap::from([
            ("line".into(), ("invoice".into(), "invoice_id".into())),
            ("part".into(), ("line".into(), "line_id".into())),
        ]);
        let hop = |from: &str, to: &str, column: &str| RelationshipHop {
            from_table: from.into(), to_table: to.into(),
            fk_source_table: to.into(), fk_column: column.into(),
        };
        let mut path = vec![hop("invoice", "line", "invoice_id"), hop("line", "part", "line_id")];
        assert!(aggregate_kind(&path, &owners) == Kind::Owned);
        path[1].fk_column = "other_line".into();
        assert!(aggregate_kind(&path, &owners) == Kind::Live);
        assert!(aggregate_kind(&[hop("invoice", "bank", "invoice_id")], &owners) == Kind::Live);
    }

    #[test]
    fn opposite_postings_follow_fields_instead_of_table_order() {
        let mut flow = Flow::default();
        flow.post(8, [], 2);
        flow.edge(2, 1, Kind::Owned);
        flow.post(1, [], 9);
        let (_, stages) = flow.order(|id| id.to_string()).unwrap();
        assert_eq!(stages[&8], 0);
        assert_eq!(stages[&1], 1);
    }

    #[test]
    fn a_column_posts_everywhere_after_the_last_input_of_any_of_its_postings() {
        let mut flow = Flow::default();
        flow.post(8, [], 2);
        flow.edge(2, 5, Kind::Owned);
        flow.post(1, [4], 9);
        flow.post(1, [5], 10);
        flow.edge(9, 11, Kind::Owned);
        flow.post(11, [], 12);
        let (_, stages) = flow.order(|id| id.to_string()).unwrap();
        assert_eq!((stages[&8], stages[&1], stages[&11]), (0, 1, 2));
    }

    #[test]
    fn live_follows_formulas_but_stops_at_a_copy() {
        let mut flow = Flow::default();
        flow.edge(1, 2, Kind::Live);
        flow.edge(2, 3, Kind::Owned);
        flow.edge(3, 4, Kind::Pinned);
        flow.post(4, [], 5);
        assert_eq!(flow.order(|id| id.to_string()).unwrap().0, BTreeSet::from([2, 3]));
    }

    #[test]
    fn a_formula_never_stores_a_live_value_of_its_owner() {
        let mut flow = Flow::default();
        flow.edge(1, 2, Kind::Owned);
        flow.linked.insert((1, 2));
        assert!(flow.order(|id| id.to_string()).unwrap().0.is_empty());

        let mut flow = Flow::default();
        flow.edge(1, 2, Kind::Live);
        flow.edge(2, 3, Kind::Owned);
        flow.linked.insert((2, 3));
        assert!(flow.order(|id| id.to_string()).unwrap_err().message().contains('3'));
    }

    #[test]
    fn posting_a_live_formula_or_feeding_a_balance_back_into_its_posting_fails() {
        for kind in [Kind::Live, Kind::Balance] {
            let mut flow = Flow::default();
            flow.edge(1, 2, kind);
            flow.edge(2, 3, Kind::Owned);
            flow.post(3, [], if kind == Kind::Live { 4 } else { 1 });
            assert!(flow.order(|id| id.to_string()).is_err());
        }
    }
}
