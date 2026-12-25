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

use common::proto::kompress::tables_data::GetTableDataResponse;
use futures::future::BoxFuture;
use tonic::Status;

use crate::tables_data::operations::get_table_data::{
    BatchedLinkRow, LinkColumnPlan, LinkRead, TableReadPlan, load_table_read_plan,
    read_link_versions,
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
        let has_links = plan.link_columns.iter().any(|link| match labelled {
            Labelled::Display => plan.row_display_columns.contains(&link.display_name),
            Labelled::All => true,
        });
        if !has_links || rows.is_empty() {
            return Ok(rows.iter().map(|_| Names::new()).collect());
        }
        // Lists and search results carry public row data, so fetch only the
        // hidden link versions, suspensions and copied positions in one batch.
        let keys = rows.iter().map(|row| {
            row.get("id").and_then(|id| id.parse::<i64>().ok())
        }).collect::<Vec<_>>();
        let requested = keys.iter().flatten().copied().collect::<BTreeSet<_>>().into_iter().collect::<Vec<_>>();
        let owners = load_live_link_versions(self.db_pool, plan, &requested).await?;
        let versions = keys.iter().map(|key| key.and_then(|id| owners.get(&id))
            .cloned().unwrap_or_default()).collect::<Vec<_>>();
        self.links(plan, rows, &versions, labelled, MAX_DEPTH, false).await
    }

    /// Names for rows read at a version. A saved version (nonzero) is
    /// named as it was saved: its links at their saved versions, all frozen.
    pub(crate) async fn of_versions(
        &self,
        plan: &TableReadPlan,
        rows: &HashMap<(i64, i64), BatchedLinkRow>,
        labelled: Labelled,
    ) -> Result<HashMap<(i64, i64), Names>, Status> {
        let mut names = HashMap::new();
        for frozen in [true, false] {
            let keys = rows.keys().filter(|(_, version)| frozen == (*version != 0)).copied().collect::<Vec<_>>();
            let data = keys.iter().map(|key| &rows[key].saved.data).collect::<Vec<_>>();
            let versions = keys.iter().map(|key| rows[key].saved_link_versions.clone()).collect::<Vec<_>>();
            names.extend(keys.into_iter().zip(self.links(plan, &data, &versions, labelled, MAX_DEPTH, frozen).await?));
        }
        Ok(names)
    }

    pub(crate) async fn name_batched(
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

    pub(crate) fn links<'s>(
        &'s self,
        plan: &'s TableReadPlan,
        rows: &'s [&'s HashMap<String, String>],
        versions: &'s [HashMap<String, LinkRead>],
        labelled: Labelled,
        depth: usize,
        frozen: bool,
    ) -> BoxFuture<'s, Result<Vec<Names>, Status>> {
        self.links_for_columns(
            &plan.link_columns,
            &plan.row_display_columns,
            rows,
            versions,
            labelled,
            depth,
            frozen,
        )
    }

    pub(crate) fn links_for_columns<'s>(
        &'s self,
        link_columns: &'s [LinkColumnPlan],
        row_display_columns: &'s [String],
        rows: &'s [&'s HashMap<String, String>],
        versions: &'s [HashMap<String, LinkRead>],
        labelled: Labelled,
        depth: usize,
        frozen: bool,
    ) -> BoxFuture<'s, Result<Vec<Names>, Status>> {
        Box::pin(async move {
            let links = link_columns.iter().filter(|link| match labelled {
                Labelled::Display => row_display_columns.contains(&link.display_name),
                Labelled::All => true,
            }).collect::<Vec<_>>();
            let key = |row: &HashMap<String, String>, versions: &HashMap<String, LinkRead>, link: &LinkColumnPlan| {
                let id = linked_id(row, link)?;
                let read = versions.get(&link.display_name);
                if read.is_some_and(|link| link.label.is_some()) {
                    return None;
                }
                let version = if !super::frozen_link(link.mode, frozen) && !read.is_some_and(|link| link.held) { 0 }
                    else { read?.version };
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
            let loaded_targets = futures::future::try_join_all(wanted.into_iter().map(
                |(target_id, (target, requested))| {
                    let pool = self.db_pool.pool();
                    let instants = self.instants;
                    let target_table_id = target.table_definition_id;
                    async move {
                        let requested = requested.into_iter().collect::<Vec<_>>();
                        let loaded = label_rows_pool(
                            pool,
                            target_table_id,
                            &requested,
                            None,
                            depth - 1,
                            instants,
                        )
                        .await?;
                        Ok::<_, Status>((target_id, loaded))
                    }
                },
            ))
            .await?;
            for (target_id, loaded) in loaded_targets {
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

async fn load_live_link_versions(
    db_pool: &DatabaseContext,
    plan: &TableReadPlan,
    ids: &[i64],
) -> Result<HashMap<i64, HashMap<String, LinkRead>>, Status> {
    use sqlx::Row;
    use crate::catalog::shared::schema_qualifier::quote_identifier as quote;
    if ids.is_empty() || plan.link_columns.is_empty() {
        return Ok(HashMap::new());
    }
    let version_columns = plan
        .link_columns
        .iter()
        .map(|link| link.version_column.as_str())
        .collect::<Vec<_>>();
    let source = super::load_columns(db_pool, plan.resolved.table_definition_id, &version_columns).await?;
    let mut selections = vec!["current_row.id AS __id".to_string()];
    for link in &plan.link_columns {
        selections.push(format!(
            "current_row.{} AS {}",
            quote(&link.version_column),
            quote(&link.alias),
        ));
    }
    selections.push(format!(
        "{} AS __suspended",
        super::suspension_sql(plan.resolved.schema_id, plan.resolved.table_definition_id, "current_row.id"),
    ));
    selections.push(format!(
        "{} AS __positions",
        super::copied_positions_sql(plan.resolved.table_definition_id, "current_row.id"),
    ));
    let sql = format!(
        "SELECT {} FROM {} current_row WHERE current_row.id = ANY($1) AND current_row.deleted = FALSE",
        selections.join(", "),
        source.read_sql(),
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(ids)
        .fetch_all(db_pool)
        .await
        .map_err(crate::error::internal)?;
    let mut result = HashMap::with_capacity(rows.len());
    for row in rows {
        let id: i64 = row.try_get("__id").map_err(crate::error::internal)?;
        let versions = read_link_versions(&row, plan, "", false)?;
        result.insert(id, versions);
    }
    Ok(result)
}

struct LabelQuery {
    sql: String,
    has_display_links: bool,
}

fn build_label_query(
    table_id: i64,
    requested: &[(i64, i64)],
    columns: &[&crate::catalog::shared::column_mapping::TableColumnMapping],
    links: &HashMap<i64, super::RowLink>,
    source: &crate::catalog::shared::table_source::TableSource,
    currencies: &crate::column_types::row_currency::CurrencySources,
    depth: usize,
) -> Result<LabelQuery, Status> {
    use crate::catalog::module_tables::table_spec::HistoryPolicy;
    use crate::catalog::shared::schema_qualifier::quote_identifier as quote;
    use crate::column_types::column_text::reads_natively;

    let has_display_links = depth > 0 && columns.iter().any(|column| links.contains_key(&column.id));
    let mut selections = vec!["requested.id AS __id".into(), "requested.saved_version AS __version".into()];
    for (index, column) in columns.iter().enumerate() {
        let physical = quote(&column.physical_name);
        let value = if reads_natively(&column.field_type) { format!("candidate.{physical}") }
            else { format!("candidate.{physical}::TEXT") };
        selections.push(format!("{value} AS {}", quote(&format!("__part_{index}"))));
        if let Some(currency) = crate::column_types::row_currency::currency_sql(&column.row_currency, "candidate.", currencies)? {
            selections.push(format!("{currency} AS {}", quote(&format!("__currency_{index}"))));
        }
        if has_display_links && let Some(link) = links.get(&column.id) {
            selections.push(format!("candidate.{} AS {}", quote(&link.version_column), quote(&format!("__link_{index}"))));
        }
    }
    let current = source.read_sql();
    let labels = if has_display_links {
        let held = super::suspension_sql(source.schema_id, table_id, "candidate.id");
        let copied = super::copied_positions_sql(table_id, "candidate.id");
        format!(", ({held} -> '$labels') AS __held_labels, {copied} AS __positions")
    } else {
        String::new()
    };
    let has_live = requested.iter().any(|(_, version)| *version == 0);
    let has_saved = requested.iter().any(|(_, version)| *version != 0);
    let candidate = format!("SELECT live.* FROM {current} live WHERE live.id = requested.id AND live.deleted = FALSE
                 AND (requested.saved_version = 0 OR requested.saved_version = 1)");
    // Select columns outside the branch: module read sources normalize
    // UUID/JSON/system fields, whereas physical snapshots retain SQL types.
    let sql = if source.history() == HistoryPolicy::ManagedVersions {
        let selected_list = selections.join(", ");
        let live_branch = format!(
            "SELECT {selected_list}{labels} FROM requested JOIN {current} candidate ON candidate.id = requested.id
             WHERE requested.saved_version = 0 AND candidate.deleted = FALSE"
        );
        let saved_branch = || {
            // Do not UNION whole records: module storages can have ownership
            // fields in physical snapshots that their public read source omits.
            let at_version = super::join_at_version(source, table_id, "current_source", "requested.saved_version", "candidate");
            let scope = source.owner_column().map(|column| {
                format!(" AND current_source.{} = {}", quote(column), source.schema_id)
            }).unwrap_or_default();
            let saved_labels = if has_display_links {
                let held = super::suspension_sql(source.schema_id, table_id, "candidate.id");
                let copied = super::copied_positions_sql(table_id, "candidate.id");
                format!(
                    ", CASE WHEN candidate_saved_version.id IS NULL THEN {held} -> '$labels'
                            ELSE candidate_saved_version.snapshot -> '$suspended_lookups' -> '$labels' END AS __held_labels,
                       CASE WHEN candidate_saved_version.id IS NULL THEN {copied}
                            ELSE candidate_saved_version.snapshot -> '$link_positions' END AS __positions"
                )
            } else {
                String::new()
            };
            format!(
                "SELECT {selected_list}{saved_labels}
                 FROM requested JOIN {} current_source ON current_source.id = requested.id{scope}
                 {at_version}
                 WHERE requested.saved_version <> 0 AND candidate.id IS NOT NULL
                   AND (current_source.deleted = FALSE OR candidate_saved_version.id IS NOT NULL)",
                source.physical_relation(),
            )
        };
        let body = match (has_live, has_saved) {
            (true, false) => live_branch,
            (false, true) => saved_branch(),
            _ => format!("{live_branch} UNION ALL {}", saved_branch()),
        };
        format!("WITH requested AS (SELECT * FROM UNNEST($1::BIGINT[], $2::BIGINT[]) AS input(id, saved_version)) {body}")
    } else {
        format!("WITH requested AS (SELECT * FROM UNNEST($1::BIGINT[], $2::BIGINT[]) AS input(id, saved_version))
                 SELECT {}{labels} FROM requested CROSS JOIN LATERAL ({candidate}) candidate", selections.join(", "))
    };
    Ok(LabelQuery { sql, has_display_links })
}

type PendingNested = Vec<((i64, i64), usize, i64, (i64, i64))>;

fn decode_label_rows(
    rows: Vec<sqlx::postgres::PgRow>,
    columns: &[&crate::catalog::shared::column_mapping::TableColumnMapping],
    links: &HashMap<i64, super::RowLink>,
    aliases: &crate::catalog::shared::option_aliases::OutputAliases,
    has_display_links: bool,
    instants: InstantText<'_>,
) -> Result<(HashMap<(i64, i64), Vec<String>>, PendingNested, HashMap<i64, BTreeSet<(i64, i64)>>), Status> {
    use sqlx::Row;
    use crate::column_types::column_text::column_text;

    let mut labels = HashMap::with_capacity(rows.len());
    let mut pending = Vec::new();
    let mut wanted = HashMap::<i64, BTreeSet<(i64, i64)>>::new();
    for row in rows {
        let key = (row.try_get::<i64, _>("__id").map_err(crate::error::internal)?,
            row.try_get::<i64, _>("__version").map_err(crate::error::internal)?);
        let held: Option<serde_json::Value> = if has_display_links {
            row.try_get("__held_labels").map_err(crate::error::internal)?
        } else {
            None
        };
        let positions: Option<serde_json::Value> = if has_display_links {
            row.try_get("__positions").map_err(crate::error::internal)?
        } else {
            None
        };
        let mut parts = Vec::with_capacity(columns.len());
        for (index, column) in columns.iter().enumerate() {
            let currency = if column.row_currency.currency_key().is_some() {
                row.try_get::<Option<String>, _>(format!("__currency_{index}").as_str()).map_err(crate::error::internal)?
            } else { column.currency.clone() };
            let mut part = column_text(&row, &format!("__part_{index}"), &column.physical_name,
                Some(&column.field_type), currency.as_deref(), instants)?;
            if let Some(alias) = aliases.get(&column.display_name).and_then(|values| values.get(&part)) { part = alias.clone(); }
            if has_display_links {
                if let Some(link) = links.get(&column.id) {
                    let fixed_label = held.as_ref().and_then(|values| values.get(&link.version_column))
                        .or_else(|| {
                            if super::frozen_link(link.mode, key.1 != 0) {
                                positions.as_ref()?.get(&link.version_column)?.get("label")
                            } else {
                                None
                            }
                        });
                    if let Some(label) = fixed_label {
                        let label: Vec<String> = serde_json::from_value(label.clone()).map_err(crate::error::internal)?;
                        if label.iter().any(|value| !value.is_empty()) {
                            part = joined(&label);
                        }
                    } else if let Ok(id) = part.parse::<i64>() {
                        let version = if !super::frozen_link(link.mode, key.1 != 0) { Some(0) }
                            else { row.try_get::<Option<i64>, _>(format!("__link_{index}").as_str()).map_err(crate::error::internal)? };
                        if let Some(version) = version {
                            wanted.entry(link.target).or_default().insert((id, version));
                            pending.push((key, index, link.target, (id, version)));
                        }
                    }
                }
            }
            parts.push(part);
        }
        labels.insert(key, parts);
    }
    Ok((labels, pending, wanted))
}

fn needed_label_columns<'a>(
    columns: &[&'a crate::catalog::shared::column_mapping::TableColumnMapping],
    links: &'a HashMap<i64, super::RowLink>,
    depth: usize,
) -> Vec<&'a str> {
    let mut needed = Vec::new();
    for column in columns {
        needed.push(column.physical_name.as_str());
        if let Some(currency_col) = column.row_currency.stored_currency_column() {
            needed.push(currency_col);
        }
        if let Some(currency_src) = column.row_currency.amount_source() {
            needed.push(currency_src.link_column.as_str());
        }
        if depth > 0 && let Some(link) = links.get(&column.id) {
            needed.push(link.version_column.as_str());
        }
    }
    needed
}

fn label_rows_pool<'a>(
    pool: &'a sqlx::PgPool,
    table_id: i64,
    requested: &'a [(i64, i64)],
    selected: Option<&'a [String]>,
    depth: usize,
    instants: InstantText<'a>,
) -> BoxFuture<'a, Result<HashMap<(i64, i64), Vec<String>>, Status>> {
    Box::pin(async move {
        if requested.is_empty() { return Ok(HashMap::new()); }
        let ((names, table_name), mappings, capabilities, links, aliases) = tokio::try_join!(
            async {
                match selected {
                    Some(names) => {
                        let table_name = sqlx::query_scalar!("SELECT table_name FROM table_definitions WHERE id = $1 AND deleted = FALSE", table_id)
                            .fetch_one(pool).await.map_err(crate::error::internal)?;
                        Ok::<_, Status>((names.to_vec(), table_name))
                    }
                    None => {
                        let row = sqlx::query!("SELECT table_name, row_display_columns FROM table_definitions WHERE id = $1 AND deleted = FALSE", table_id)
                            .fetch_one(pool).await.map_err(crate::error::internal)?;
                        Ok((row.row_display_columns, row.table_name))
                    }
                }
            },
            async {
                crate::catalog::shared::column_mapping::load_table_column_mappings(pool, table_id, &[])
                    .await.map_err(crate::error::internal)
            },
            crate::capabilities::for_table(pool, table_id),
            super::row_links_with(pool, table_id),
            crate::catalog::shared::option_aliases::load_output_aliases(pool, table_id),
        )?;
        let visibility = capabilities.column_visibility(&table_name, &mappings)?;
        let bindings = {
            let mut connection = pool.acquire().await.map_err(crate::error::internal)?;
            capabilities.value_bindings_for_selected(&mut connection, table_id).await?
        };
        let columns = names.iter().filter(|name| visibility.is_visible(bindings.expose_name(name)))
            .map(|name| mappings.iter().find(|column| column.display_name == *name)
                .ok_or_else(|| crate::error::internal("Missing row display column")))
            .collect::<Result<Vec<_>, _>>()?;
        let needed = needed_label_columns(&columns, &links, depth);
        let needs_currency_sources = columns.iter().any(|column| column.row_currency.amount_source().is_some());
        let (source, currencies) = tokio::try_join!(
            super::load_columns(pool, table_id, &needed),
            async {
                if !needs_currency_sources {
                    return Ok(crate::column_types::row_currency::CurrencySources::default());
                }
                let display_mappings = columns.iter().map(|column| (*column).clone()).collect::<Vec<_>>();
                let mut connection = pool.acquire().await.map_err(crate::error::internal)?;
                crate::column_types::row_currency::CurrencySources::load(&mut connection, table_id, &display_mappings).await
            },
        )?;
        let query = build_label_query(table_id, requested, &columns, &links, &source, &currencies, depth)?;
        let ids = requested.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        let versions = requested.iter().map(|(_, version)| *version).collect::<Vec<_>>();
        let rows = sqlx::query(sqlx::AssertSqlSafe(query.sql)).bind(ids).bind(versions)
            .fetch_all(pool).await.map_err(crate::error::internal)?;
        let (mut labels, pending, wanted) = decode_label_rows(
            rows, &columns, &links, &aliases, query.has_display_links, instants,
        )?;
        let nested_results = futures::future::try_join_all(wanted.into_iter().map(|(target, requested)| async move {
            let requested = requested.into_iter().collect::<Vec<_>>();
            let nested = label_rows_pool(pool, target, &requested, None, depth - 1, instants).await?;
            Ok::<_, Status>((target, nested))
        })).await?;
        for (target, nested) in nested_results {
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

/// Read a table's labels in batches, with the same column spelling as record
/// reads. A nonzero requested version freezes every link below that row.
pub(crate) fn label_rows<'a>(
    connection: &'a mut sqlx::PgConnection,
    table_id: i64,
    requested: &'a [(i64, i64)],
    selected: Option<&'a [String]>,
    depth: usize,
    instants: InstantText<'a>,
) -> BoxFuture<'a, Result<HashMap<(i64, i64), Vec<String>>, Status>> {
    Box::pin(async move {
        if requested.is_empty() { return Ok(HashMap::new()); }
        let (names, table_name) = match selected {
            Some(names) => {
                let table_name = sqlx::query_scalar!("SELECT table_name FROM table_definitions WHERE id = $1 AND deleted = FALSE", table_id)
                    .fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
                (names.to_vec(), table_name)
            }
            None => {
                let row = sqlx::query!("SELECT table_name, row_display_columns FROM table_definitions WHERE id = $1 AND deleted = FALSE", table_id)
                    .fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
                (row.row_display_columns, row.table_name)
            }
        };
        let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(&mut *connection, table_id, &[])
            .await.map_err(crate::error::internal)?;
        let capabilities = crate::capabilities::for_table_on(&mut *connection, table_id).await?;
        let visibility = capabilities.column_visibility(&table_name, &mappings)?;
        let bindings = capabilities.value_bindings_for_selected(&mut *connection, table_id).await?;
        let columns = names.iter().filter(|name| visibility.is_visible(bindings.expose_name(name)))
            .map(|name| mappings.iter().find(|column| column.display_name == *name)
                .ok_or_else(|| crate::error::internal("Missing row display column")))
            .collect::<Result<Vec<_>, _>>()?;
        let links = super::row_links(&mut *connection, table_id).await?;
        let needed = needed_label_columns(&columns, &links, depth);
        let source = super::load_columns(&mut *connection, table_id, &needed).await?;
        let currencies = if columns.iter().any(|column| column.row_currency.amount_source().is_some()) {
            let display_mappings = columns.iter().map(|column| (*column).clone()).collect::<Vec<_>>();
            crate::column_types::row_currency::CurrencySources::load(&mut *connection, table_id, &display_mappings).await?
        } else {
            crate::column_types::row_currency::CurrencySources::default()
        };
        let aliases = crate::catalog::shared::option_aliases::load_output_aliases(&mut *connection, table_id).await?;
        let query = build_label_query(table_id, requested, &columns, &links, &source, &currencies, depth)?;
        let ids = requested.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        let versions = requested.iter().map(|(_, version)| *version).collect::<Vec<_>>();
        let rows = sqlx::query(sqlx::AssertSqlSafe(query.sql)).bind(ids).bind(versions)
            .fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
        let (mut labels, pending, wanted) = decode_label_rows(
            rows, &columns, &links, &aliases, query.has_display_links, instants,
        )?;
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
