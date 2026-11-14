//! What a link shows in place of the id it stores.
//!
//! A link column stores the id of a row in the table it points at, and that id
//! means nothing to the person reading it. What the row is *called* is its
//! table's `row_display_columns`, joined with single spaces and empty ones
//! dropped --- the same label an import matches a link by. When one of those
//! columns is a link itself, its part of the label is the label of the row it
//! points at, so a link to a link still reads as a name.
//!
//! Where a link is shown on its own, its row's display values go out as they
//! are and the client joins them the way it shows any row; only a label nested
//! inside another row's display values is joined here.
//!
//! A label follows each link to its row as it is now. Past `MAX_DEPTH` links
//! the id stays, which is also what ends a chain that comes back round to a
//! table it started from.

use std::collections::{BTreeSet, HashMap};

use common::proto::komp_ac::tables_data::GetTableDataResponse;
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
        self.links(plan, rows, labelled, MAX_DEPTH).await
    }

    /// Shows the links among each batched row's display values by name, in
    /// its saved version and its current one alike.
    pub(super) async fn name_batched(
        &self,
        plan: &TableReadPlan,
        rows: &mut HashMap<(i64, i64), BatchedLinkRow>,
    ) -> Result<(), Status> {
        let responses = rows
            .values_mut()
            .flat_map(|row| std::iter::once(&mut row.saved).chain(row.current.as_mut()))
            .collect::<Vec<_>>();
        let data = responses.iter().map(|response| &response.data).collect::<Vec<_>>();
        let names = self.of_plan_rows(plan, &data, Labelled::Display).await?;
        for (response, names) in responses.into_iter().zip(names) {
            response.row_display_values = display_values(response, &names);
        }
        Ok(())
    }

    fn links<'s>(
        &'s self,
        plan: &'s TableReadPlan,
        rows: &'s [&'s HashMap<String, String>],
        labelled: Labelled,
        depth: usize,
    ) -> BoxFuture<'s, Result<Vec<Names>, Status>> {
        Box::pin(async move {
            let links = plan
                .link_columns
                .iter()
                .filter(|link| match labelled {
                    Labelled::Display => plan.row_display_columns.contains(&link.display_name),
                    Labelled::All => true,
                })
                .collect::<Vec<_>>();
            let mut wanted = HashMap::<i64, (&ResolvedTable, BTreeSet<i64>)>::new();
            if depth > 0 {
                for row in rows {
                    for link in &links {
                        if let Some(id) = linked_id(row, link) {
                            wanted
                                .entry(link.target.table_definition_id)
                                .or_insert_with(|| (&link.target, BTreeSet::new()))
                                .1
                                .insert(id);
                        }
                    }
                }
            }
            let mut names = HashMap::<(i64, i64), Vec<String>>::new();
            for (target_id, (target, ids)) in wanted {
                let target_plan = self
                    .read_plans
                    .load(target_id, || load_table_read_plan(self.db_pool, target.clone()))
                    .await?;
                for (id, name) in self.names(&target_plan, ids, depth - 1).await? {
                    names.insert((target_id, id), name);
                }
            }
            Ok(rows
                .iter()
                .map(|row| {
                    links
                        .iter()
                        .filter_map(|link| {
                            let id = linked_id(row, link)?;
                            let name = names.get(&(link.target.table_definition_id, id))?;
                            Some((link.display_name.clone(), name.clone()))
                        })
                        .collect()
                })
                .collect())
        })
    }

    /// The display values of each row of `plan` among `ids` as it is now. A
    /// row deleted since, or called nothing, has none.
    async fn names(
        &self,
        plan: &TableReadPlan,
        ids: BTreeSet<i64>,
        depth: usize,
    ) -> Result<HashMap<i64, Vec<String>>, Status> {
        let sql = format!(
            "SELECT id, version FROM {} current_source WHERE id = ANY($1) AND deleted = FALSE",
            plan.qualified_table
        );
        let current: Vec<(i64, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(ids.into_iter().collect::<Vec<_>>())
            .fetch_all(self.db_pool)
            .await
            .map_err(|error| crate::error::internal(format!("Linked row lookup failed: {error}")))?;
        let rows = load_link_rows_batch(
            self.db_pool,
            self.profile_name,
            plan,
            &current,
            self.instants,
            false,
        )
        .await?
        .into_iter()
        .map(|((id, _), row)| (id, row.saved))
        .collect::<Vec<_>>();
        let data = rows.iter().map(|(_, row)| &row.data).collect::<Vec<_>>();
        let nested = self.links(plan, &data, Labelled::Display, depth).await?;
        Ok(rows
            .iter()
            .zip(nested)
            .map(|((id, row), nested)| (*id, display_values(row, &nested)))
            .filter(|(_, parts)| parts.iter().any(|part| !part.is_empty()))
            .collect())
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
