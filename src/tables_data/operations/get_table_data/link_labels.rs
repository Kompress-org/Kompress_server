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
//! LOOKUP labels follow the current row. COPIED labels follow the saved
//! version and freeze every link behind it at its stored version. Past
//! `MAX_DEPTH` links the id stays, ending cycles too.

use std::collections::{BTreeSet, HashMap};

use common::proto::komp_ac::tables_data::GetTableDataResponse;
use common::proto::komp_ac::table_definition::LinkMode;
use futures::future::BoxFuture;
use tonic::Status;

use super::{
    BatchedLinkRow, LinkColumnPlan, TableReadPlan, load_link_rows_batch, load_table_read_plan,
};
use crate::catalog::shared::read_plan_cache::ReadPlans;
use crate::catalog::shared::table_resolution::ResolvedTable;
use crate::column_types::temporal::InstantText;
use crate::db::DatabaseContext;

const MAX_DEPTH: usize = 4;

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

    pub(super) async fn of_plan_rows(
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
        let owners = load_link_rows_batch(self.db_pool, self.profile_name, plan, &requested, self.instants, false, false).await?;
        let versions = keys.iter().map(|key| key.and_then(|key| owners.get(&key))
            .map(|row| row.saved_link_versions.clone()).unwrap_or_default()).collect::<Vec<_>>();
        self.links(plan, rows, &versions, labelled, MAX_DEPTH, false).await
    }

    pub(super) async fn name_batched(
        &self,
        plan: &TableReadPlan,
        rows: &mut HashMap<(i64, i64), BatchedLinkRow>,
    ) -> Result<(), Status> {
        for frozen in [true, false] {
            let mut responses = Vec::new();
            let mut versions = Vec::new();
            for (&(_, version), row) in rows.iter_mut() {
                if frozen == (version != 0) {
                    versions.push(row.saved_link_versions.clone());
                    responses.push(&mut row.saved);
                }
                if !frozen {
                    if let Some(current) = row.current.as_mut() {
                        versions.push(row.current_link_versions.clone());
                        responses.push(current);
                    }
                }
            }
            let data = responses.iter().map(|response| &response.data).collect::<Vec<_>>();
            let names = self.links(plan, &data, &versions, Labelled::Display, MAX_DEPTH, frozen).await?;
            for (response, names) in responses.into_iter().zip(names) {
                response.row_display_values = display_values(response, &names);
            }
        }
        Ok(())
    }

    pub(super) fn links<'s>(
        &'s self,
        plan: &'s TableReadPlan,
        rows: &'s [&'s HashMap<String, String>],
        versions: &'s [HashMap<String, i64>],
        labelled: Labelled,
        depth: usize,
        frozen: bool,
    ) -> BoxFuture<'s, Result<Vec<Names>, Status>> {
        Box::pin(async move {
            let links = plan.link_columns.iter().filter(|link| match labelled {
                Labelled::Display => plan.row_display_columns.contains(&link.display_name),
                Labelled::All => true,
            }).collect::<Vec<_>>();
            let key = |row: &HashMap<String, String>, versions: &HashMap<String, i64>, link: &LinkColumnPlan| {
                let id = linked_id(row, link)?;
                let version = if !frozen && link.mode == LinkMode::Lookup { 0 }
                    else { *versions.get(&link.display_name)? };
                Some((id, version))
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
                let target_plan = self.read_plans.load(target_id, || load_table_read_plan(self.db_pool, target.clone())).await?;
                let requested = requested.into_iter().collect::<Vec<_>>();
                let loaded = load_link_rows_batch(self.db_pool, self.profile_name, &target_plan, &requested, self.instants, false, true).await?;
                for freeze_target in [true, false] {
                    let loaded = loaded.iter().filter(|((_, version), row)| (*version != 0) == freeze_target && (!row.current_deleted || *version != 0)).collect::<Vec<_>>();
                    let data = loaded.iter().map(|(_, row)| &row.saved.data).collect::<Vec<_>>();
                    let versions = loaded.iter().map(|(_, row)| row.saved_link_versions.clone()).collect::<Vec<_>>();
                    let nested = self.links(&target_plan, &data, &versions, Labelled::Display, depth - 1, freeze_target).await?;
                    for ((&(id, version), row), nested) in loaded.into_iter().zip(nested) {
                        let parts = display_values(&row.saved, &nested);
                        if parts.iter().any(|part| !part.is_empty()) {
                            names.insert((target_id, id, version), parts);
                        }
                    }
                }
            }
            Ok(rows.iter().zip(versions).map(|(row, versions)| {
                links.iter().filter_map(|link| {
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

fn joined(parts: &[String]) -> String {
    parts
        .iter()
        .filter(|part| !part.is_empty())
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(" ")
}
