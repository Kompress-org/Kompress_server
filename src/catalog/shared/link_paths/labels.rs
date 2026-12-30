//! What a link shows in place of the id it stores.
//!
//! A link column stores the id of a row in the table it points at, and that id
//! means nothing to the person reading it. What the row is *called* is its
//! table's `row_display_columns`, joined with single spaces and empty ones
//! dropped. When one of those columns is a link itself, its part of the label
//! is the label of the row it
//! points at, so a link to a link still reads as a name.
//!
//! Where a link is shown on its own, its row's display values go out as they
//! are and the client joins them the way it shows any row; only a label nested
//! inside another row's display values is joined here.
//!
//! LOOKUP labels follow the current row. A COPIED label includes any
//! nested names as they appeared when the link was accepted. Past
//! `MAX_DEPTH` links the id stays, ending cycles too.

use std::collections::{BTreeSet, HashMap};

use common::proto::kompress::tables_data::GetTableDataResponse;
use futures::future::BoxFuture;
use tonic::Status;

use crate::tables_data::operations::get_table_data::{
    BatchedLinkRow, LinkColumnPlan, LinkRead, TableReadPlan, load_link_rows_batch, load_table_read_plan,
};
use crate::catalog::shared::read_plan_cache::ReadPlans;
use crate::catalog::shared::table_resolution::ResolvedTable;
use crate::column_types::temporal::InstantText;
use crate::db::DatabaseContext;

pub(crate) const MAX_DEPTH: usize = 4;

/// Which links of a row get a label.
#[derive(Clone, Copy)]
pub(crate) enum Labelled {
    /// Only the links among the columns the row is named by.
    Display,
    /// Every link the row has.
    All,
}

pub(crate) struct LinkLabels<'a> {
    pub(crate) db_pool: &'a DatabaseContext,
    pub(crate) read_plans: &'a ReadPlans,
    pub(crate) profile_name: &'a str,
    pub(crate) instants: InstantText<'a>,
}

impl LinkLabels<'_> {
    /// The display values of each row's linked rows, by link column. A link
    /// whose row is gone, or is called nothing, has none and keeps showing its
    /// id.
    pub(crate) async fn of_rows(
        &self,
        table: ResolvedTable,
        rows: &[&HashMap<String, String>],
        labelled: Labelled,
    ) -> Result<Vec<Names>, Status> {
        let plan = self
            .read_plans
            .load(table.table_definition_id, || {
                load_table_read_plan(self.db_pool, table)
            })
            .await?;
        self.of_plan_rows(&plan, rows, labelled).await
    }

    pub(crate) async fn of_plan_rows(
        &self,
        plan: &TableReadPlan,
        rows: &[&HashMap<String, String>],
        labelled: Labelled,
    ) -> Result<Vec<Names>, Status> {
        if plan.link_columns.is_empty() || rows.is_empty() {
            return Ok(rows.iter().map(|_| Names::new()).collect());
        }
        // Lists and search results carry public row data, so fetch hidden link
        // versions in one batch rather than exposing them in the API.
        let keys = rows.iter().map(|row| {
            row.get("id").and_then(|id| id.parse::<i64>().ok()).map(|id| (id, 0))
        }).collect::<Vec<_>>();
        let requested = keys.iter().flatten().copied().collect::<BTreeSet<_>>().into_iter().collect::<Vec<_>>();
        let owners = load_link_rows_batch(self.db_pool, self.profile_name, plan, &requested, self.instants, false).await?;
        let versions = keys.iter().map(|key| key.and_then(|key| owners.get(&key))
            .map(|row| row.saved_link_versions.clone()).unwrap_or_default()).collect::<Vec<_>>();
        self.links(plan, rows, &versions, labelled, MAX_DEPTH, false).await
    }

    pub(crate) async fn of_versions(
        &self,
        plan: &TableReadPlan,
        rows: &HashMap<(i64, i64), BatchedLinkRow>,
        labelled: Labelled,
    ) -> Result<HashMap<(i64, i64), Names>, Status> {
        let keys = rows.keys().copied().collect::<Vec<_>>();
        let data = keys.iter().map(|key| &rows[key].saved.data).collect::<Vec<_>>();
        let versions = keys.iter().map(|key| rows[key].saved_link_versions.clone()).collect::<Vec<_>>();
        let names = self.links(plan, &data, &versions, labelled, MAX_DEPTH, false).await?;
        Ok(keys.into_iter().zip(names).collect())
    }

    pub(crate) async fn name_batched(
        &self,
        plan: &TableReadPlan,
        rows: &mut HashMap<(i64, i64), BatchedLinkRow>,
    ) -> Result<(), Status> {
        let names = self.of_versions(plan, rows, Labelled::Display).await?;
        for (key, row) in rows {
            row.saved.row_display_values = display_values(&row.saved, &names[key]);
        }
        Ok(())
    }

    pub(crate) fn links<'s>(
        &'s self,
        plan: &'s TableReadPlan,
        rows: &'s [&'s HashMap<String, String>],
        versions: &'s [HashMap<String, LinkRead>],
        labelled: Labelled,
        depth: usize,
        frozen: bool,
    ) -> BoxFuture<'s, Result<Vec<Names>, Status>> {
        Box::pin(async move {
            let links = plan.link_columns.iter().filter(|link| match labelled {
                Labelled::Display => plan.row_display_columns.contains(&link.display_name),
                Labelled::All => true,
            }).collect::<Vec<_>>();
            let key = |row: &HashMap<String, String>, versions: &HashMap<String, LinkRead>, link: &LinkColumnPlan| {
                let id = linked_id(row, link)?;
                let read = versions.get(&link.display_name);
                if read.is_some_and(|link| link.label.is_some()) {
                    return None;
                }
                if super::frozen_link(link.mode, frozen) || read.is_some_and(|link| link.held) {
                    return None;
                }
                Some((id, 0))
            };
            let mut wanted = HashMap::<i64, (&ResolvedTable, BTreeSet<(i64, i64)>)>::new();
            if depth > 0 {
                for (row, versions) in rows.iter().zip(versions) {
                    for link in &links {
                        if let Some(key) = key(row, versions, link) {
                            wanted.entry(link.target.table_definition_id)
                                .or_insert_with(|| (&link.target, BTreeSet::new())).1.insert(key);
                        }
                    }
                }
            }
            let mut names = HashMap::<(i64, i64, i64), Vec<String>>::new();
            for (target_id, (target, requested)) in wanted {
                let requested = requested.into_iter().collect::<Vec<_>>();
                let mut connection = self.db_pool.acquire().await.map_err(crate::error::internal)?;
                let loaded = label_rows(&mut connection, target.table_definition_id, &requested, None, depth - 1, self.instants).await?;
                for ((id, version), parts) in loaded {
                    if parts.iter().any(|part| !part.is_empty()) {
                        names.insert((target_id, id, version), parts);
                    }
                }
            }

            Ok(rows.iter().zip(versions).map(|(row, versions)| {
                links.iter().filter_map(|link| {
                    if let Some(label) = versions.get(&link.display_name).and_then(|link| link.label.as_ref()) {
                        return label.iter().any(|part| !part.is_empty())
                            .then(|| (link.display_name.clone(), label.clone()));
                    }
                    let (id, version) = key(row, versions, link)?;
                    let name = names.get(&(link.target.table_definition_id, id, version))?;
                    Some((link.display_name.clone(), name.clone()))
                }).collect()
            }).collect())
        })
    }
}

/// The display values of a row's linked rows, by link column.
pub(crate) type Names = HashMap<String, Vec<String>>;

/// A row's display values, with the links among them shown by name.
pub(crate) fn display_values(row: &GetTableDataResponse, names: &Names) -> Vec<String> {
    row.row_display_columns
        .iter()
        .zip(&row.row_display_values)
        .map(|(column, value)| display_value(names, column, value))
        .collect()
}

/// What one display column shows: its linked row's name when it is a link
/// that has one, its own value otherwise.
pub(crate) fn display_value(names: &Names, column: &str, value: &str) -> String {
    match names.get(column) {
        Some(parts) => joined(parts),
        None => value.to_string(),
    }
}

fn linked_id(row: &HashMap<String, String>, link: &LinkColumnPlan) -> Option<i64> {
    row.get(&link.display_name)?.parse().ok()
}

pub(crate) fn joined(parts: &[String]) -> String {
    parts
        .iter()
        .filter(|part| !part.is_empty())
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(" ")
}

/// Read a table's labels in batches, with the same column spelling as record
/// reads. An optional revision restricts a lookup to that live revision.
pub(crate) fn label_rows<'a>(
    connection: &'a mut sqlx::PgConnection,
    table_id: i64,
    requested: &'a [(i64, i64)],
    selected: Option<&'a [String]>,
    depth: usize,
    instants: InstantText<'a>,
) -> BoxFuture<'a, Result<HashMap<(i64, i64), Vec<String>>, Status>> {
    Box::pin(async move {
        use sqlx::Row;
        use crate::catalog::shared::schema_qualifier::quote_identifier as quote;
        use crate::column_types::column_text::{column_text, reads_natively};
        if requested.is_empty() { return Ok(HashMap::new()); }
        let names = match selected {
            Some(names) => names.to_vec(),
            None => sqlx::query_scalar!("SELECT row_display_columns FROM table_definitions WHERE id = $1 AND deleted = FALSE", table_id)
                .fetch_one(&mut *connection).await.map_err(crate::error::internal)?,
        };
        let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(&mut *connection, table_id, &[])
            .await.map_err(crate::error::internal)?;
        let source = crate::catalog::shared::table_source::load(&mut *connection, table_id).await?;
        let visibility = crate::capabilities::for_table_on(&mut *connection, table_id).await?
            .column_visibility(&source.relation, &mappings)?;
        let bindings = crate::capabilities::registry().value_bindings(&mut *connection, table_id).await?;
        let columns = names.iter().filter(|name| visibility.is_visible(bindings.expose_name(name)))
            .map(|name| mappings.iter().find(|column| column.display_name == *name)
                .ok_or_else(|| crate::error::internal("Missing row display column")))
            .collect::<Result<Vec<_>, _>>()?;
        let currencies = crate::column_types::row_currency::CurrencySources::load(&mut *connection, table_id, &mappings).await?;
        let aliases = crate::catalog::shared::option_aliases::load_output_aliases(&mut *connection, table_id).await?;
        let links = super::row_links(connection, table_id).await?;
        let mut selections = vec!["requested.id AS __id".into(), "requested.saved_version AS __version".into()];
        for (index, column) in columns.iter().enumerate() {
            let physical = quote(&column.physical_name);
            let value = if reads_natively(&column.field_type) { format!("candidate.{physical}") }
                else { format!("candidate.{physical}::TEXT") };
            selections.push(format!("{value} AS {}", quote(&format!("__part_{index}"))));
            if let Some(currency) = crate::column_types::row_currency::currency_sql(&column.row_currency, "candidate.", &currencies)? {
                selections.push(format!("{currency} AS {}", quote(&format!("__currency_{index}"))));
            }
        }
        let current = source.read_sql();
        let held = super::suspension_sql(source.schema_id, table_id, "candidate.id");
        let copied = super::position_labels_sql(&super::copied_positions_sql(table_id, "candidate.id"));
        let labels = format!("({held} -> '$labels') AS __held_labels, {copied} AS __positions");
        let sql = format!(
            "WITH requested AS (SELECT * FROM UNNEST($1::BIGINT[], $2::BIGINT[]) AS input(id, saved_version))
             SELECT {}, {labels} FROM requested JOIN {current} candidate ON candidate.id = requested.id
             WHERE NOT candidate.deleted AND (requested.saved_version = 0 OR requested.saved_version = candidate.row_revision)",
            selections.join(", "),
        );
        let ids = requested.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        let versions = requested.iter().map(|(_, version)| *version).collect::<Vec<_>>();
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(ids).bind(versions)
            .fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
        let mut labels = HashMap::new();
        let mut pending = Vec::new();
        let mut wanted = HashMap::<i64, BTreeSet<(i64, i64)>>::new();
        for row in rows {
            let key = (row.try_get::<i64, _>("__id").map_err(crate::error::internal)?,
                row.try_get::<i64, _>("__version").map_err(crate::error::internal)?);
            let held: Option<serde_json::Value> = row.try_get("__held_labels").map_err(crate::error::internal)?;
            let positions: Option<serde_json::Value> = row.try_get("__positions").map_err(crate::error::internal)?;
            let mut parts = Vec::new();
            for (index, column) in columns.iter().enumerate() {
                let currency = if column.row_currency.currency_key().is_some() {
                    row.try_get::<Option<String>, _>(format!("__currency_{index}").as_str()).map_err(crate::error::internal)?
                } else { column.currency.clone() };
                let mut part = column_text(&row, &format!("__part_{index}"), &column.physical_name,
                    Some(&column.field_type), currency.as_deref(), instants)?;
                if let Some(alias) = aliases.get(&column.display_name).and_then(|values| values.get(&part)) { part = alias.clone(); }
                if depth > 0 {
                    if let Some(link) = links.get(&column.id) {
                        let fixed_label = held.as_ref().and_then(|values| values.get(&link.version_column))
                            .or_else(|| {
                                if super::frozen_link(link.mode, false) {
                                    positions.as_ref()?.get(&link.version_column)
                                } else {
                                    None
                                }
                            });
                        if let Some(label) = fixed_label {
                            let label: Vec<String> = serde_json::from_value(label.clone()).map_err(crate::error::internal)?;
                            if label.iter().any(|value| !value.is_empty()) {
                                part = joined(&label);
                            }
                        } else if !super::frozen_link(link.mode, false) && let Ok(id) = part.parse::<i64>() {
                            wanted.entry(link.target).or_default().insert((id, 0));
                            pending.push((key, index, link.target, (id, 0)));
                        }
                    }
                }
                parts.push(part);
            }
            labels.insert(key, parts);
        }
        for (target, requested) in wanted {
            let requested = requested.into_iter().collect::<Vec<_>>();
            let nested = label_rows(connection, target, &requested, None, depth - 1, instants).await?;
            for &(key, index, table, target_key) in &pending {
                if table == target {
                    if let Some(parts) = nested.get(&target_key).filter(|parts| parts.iter().any(|part| !part.is_empty())) {
                        labels.get_mut(&key).unwrap()[index] = joined(parts);
                    }
                }
            }
        }
        Ok(labels)
    })
}

pub(crate) async fn row_label(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table_id: i64,
    row_id: i64,
) -> Result<String, Status> {
    row_label_at_version(tx, table_id, row_id, 0).await
}

pub(crate) async fn row_label_at_version(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table_id: i64,
    row_id: i64,
    version: i64,
) -> Result<String, Status> {
    let labels = label_rows(&mut **tx, table_id, &[(row_id, version)], None, MAX_DEPTH, InstantText::Canonical).await?;
    let parts = labels.get(&(row_id, version)).ok_or_else(|| crate::error::internal("Missing linked row"))?;
    Ok(if parts.is_empty() { format!("#{row_id}") } else { joined(parts) })
}
