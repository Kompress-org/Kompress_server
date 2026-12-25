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
            if wanted.len() == 1 {
                let (target_id, (target, requested)) = wanted.into_iter().next().unwrap();
                let requested = requested.into_iter().collect::<Vec<_>>();
                let loaded = label_rows_cached(self.db_pool, self.read_plans, target.table_definition_id, &requested, depth - 1, self.instants).await?;
                for ((id, version), parts) in loaded {
                    if parts.iter().any(|part| !part.is_empty()) {
                        names.insert((target_id, id, version), parts);
                    }
                }
            } else if !wanted.is_empty() {
                let futures = wanted.into_iter().map(|(target_id, (target, requested))| async move {
                    let requested = requested.into_iter().collect::<Vec<_>>();
                    let loaded = label_rows_cached(self.db_pool, self.read_plans, target.table_definition_id, &requested, depth - 1, self.instants).await?;
                    Ok::<_, Status>((target_id, loaded))
                });
                for (target_id, loaded) in futures::future::try_join_all(futures).await? {
                    for ((id, version), parts) in loaded {
                        if parts.iter().any(|part| !part.is_empty()) {
                            names.insert((target_id, id, version), parts);
                        }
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

pub(crate) struct LabelColumnPlan {
    physical_name: String,
    display_name: String,
    field_type: common::field_type::FieldType,
    currency: Option<String>,
    has_row_currency_key: bool,
    link: Option<super::RowLink>,
}

pub(crate) struct LabelPlan {
    columns: Vec<LabelColumnPlan>,
    aliases: crate::catalog::shared::option_aliases::OutputAliases,
    live_only_sql: String,
    versioned_sql: String,
    has_links: bool,
}

async fn build_label_plan(
    connection: &mut sqlx::PgConnection,
    table_id: i64,
    selected: Option<&[String]>,
) -> Result<LabelPlan, Status> {
    use crate::catalog::module_tables::table_spec::HistoryPolicy;
    use crate::catalog::shared::schema_qualifier::quote_identifier as quote;
    use crate::column_types::column_text::reads_natively;
    use common::row_currency::RowCurrency;

    let names = match selected {
        Some(names) => names.to_vec(),
        None => sqlx::query_scalar!(
            "SELECT row_display_columns FROM table_definitions WHERE id = $1 AND deleted = FALSE",
            table_id
        )
        .fetch_one(&mut *connection)
        .await
        .map_err(crate::error::internal)?,
    };
    let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(
        &mut *connection,
        table_id,
        &[],
    )
    .await
    .map_err(crate::error::internal)?;
    let links = super::row_links(&mut *connection, table_id).await?;
    let mut needed_columns = Vec::new();
    for name in &names {
        if let Some(column) = mappings.iter().find(|column| column.display_name == *name) {
            needed_columns.push(column.physical_name.as_str());
            match &column.row_currency {
                RowCurrency::Amount { currency_column } => {
                    needed_columns.push(currency_column.as_str());
                }
                RowCurrency::SourceAmount { source, .. } => {
                    needed_columns.push(source.link_column.as_str());
                }
                RowCurrency::None | RowCurrency::Currency { .. } => {}
            }
            if let Some(link) = links.get(&column.id) {
                needed_columns.push(link.version_column.as_str());
            }
        }
    }
    let source = super::load_columns(&mut *connection, table_id, &needed_columns).await?;
    let visibility = crate::capabilities::for_table_on(&mut *connection, table_id)
        .await?
        .column_visibility(&source.relation, &mappings)?;
    let bindings = crate::capabilities::registry()
        .value_bindings(&mut *connection, table_id)
        .await?;
    let display_mappings = names
        .iter()
        .filter(|name| visibility.is_visible(bindings.expose_name(name)))
        .map(|name| {
            mappings
                .iter()
                .find(|column| column.display_name == *name)
                .cloned()
                .ok_or_else(|| crate::error::internal("Missing row display column"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let currencies = crate::column_types::row_currency::CurrencySources::load(
        &mut *connection,
        table_id,
        &display_mappings,
    )
    .await?;
    let aliases =
        crate::catalog::shared::option_aliases::load_output_aliases(&mut *connection, table_id)
            .await?;

    let mut selections = vec![
        "requested.id AS __id".to_string(),
        "requested.saved_version AS __version".to_string(),
    ];
    let mut columns = Vec::with_capacity(display_mappings.len());
    let mut has_links = false;
    for (index, column) in display_mappings.into_iter().enumerate() {
        let physical = quote(&column.physical_name);
        let value = if reads_natively(&column.field_type) {
            format!("candidate.{physical}")
        } else {
            format!("candidate.{physical}::TEXT")
        };
        selections.push(format!("{value} AS {}", quote(&format!("__part_{index}"))));
        if let Some(currency) = crate::column_types::row_currency::currency_sql(
            &column.row_currency,
            "candidate.",
            &currencies,
        )? {
            selections.push(format!(
                "{currency} AS {}",
                quote(&format!("__currency_{index}"))
            ));
        }
        let link = links.get(&column.id).cloned();
        if let Some(link) = &link {
            has_links = true;
            selections.push(format!(
                "candidate.{} AS {}",
                quote(&link.version_column),
                quote(&format!("__link_{index}"))
            ));
        }
        columns.push(LabelColumnPlan {
            physical_name: column.physical_name,
            display_name: column.display_name,
            field_type: column.field_type,
            currency: column.currency,
            has_row_currency_key: column.row_currency.currency_key().is_some(),
            link,
        });
    }

    let select_list = selections.join(", ");
    let current = source.read_sql();
    let (live_meta, saved_meta) = if has_links {
        let held = super::suspension_sql(source.schema_id, table_id, "candidate.id");
        let copied = super::copied_positions_sql(table_id, "candidate.id");
        (
            format!(", ({held} -> '$labels') AS __held_labels, {copied} AS __positions"),
            format!(
                ", CASE WHEN candidate_saved_version.id IS NULL THEN {held} -> '$labels'
                        ELSE candidate_saved_version.snapshot -> '$suspended_lookups' -> '$labels' END,
                   CASE WHEN candidate_saved_version.id IS NULL THEN {copied}
                        ELSE candidate_saved_version.snapshot -> '$link_positions' END"
            ),
        )
    } else {
        (String::new(), String::new())
    };

    let live_only_sql = format!(
        "WITH requested AS (SELECT * FROM UNNEST($1::BIGINT[], $2::BIGINT[]) AS input(id, saved_version))
         SELECT {select_list}{live_meta} FROM requested JOIN {current} candidate ON candidate.id = requested.id
         WHERE candidate.deleted = FALSE"
    );
    // Select columns outside the branch: module read sources normalize
    // UUID/JSON/system fields, whereas physical snapshots retain SQL types.
    let versioned_sql = if source.history() == HistoryPolicy::ManagedVersions {
        // Do not UNION whole records: module storages can have ownership
        // fields in physical snapshots that their public read source omits.
        let at_version = super::join_at_version(
            &source,
            table_id,
            "current_source",
            "requested.saved_version",
            "candidate",
        );
        format!(
            "WITH requested AS (SELECT * FROM UNNEST($1::BIGINT[], $2::BIGINT[]) AS input(id, saved_version))
             SELECT {select_list}{live_meta} FROM requested JOIN {current} candidate ON candidate.id = requested.id
             WHERE requested.saved_version = 0 AND candidate.deleted = FALSE
             UNION ALL
             SELECT {select_list}{saved_meta}
             FROM requested JOIN {current} current_source ON current_source.id = requested.id
             {at_version}
             WHERE requested.saved_version <> 0 AND candidate.id IS NOT NULL
               AND (current_source.deleted = FALSE OR candidate_saved_version.id IS NOT NULL)"
        )
    } else {
        let candidate = format!(
            "SELECT live.* FROM {current} live WHERE live.id = requested.id AND live.deleted = FALSE
             AND (requested.saved_version = 0 OR requested.saved_version = 1)"
        );
        format!(
            "WITH requested AS (SELECT * FROM UNNEST($1::BIGINT[], $2::BIGINT[]) AS input(id, saved_version))
             SELECT {select_list}{live_meta} FROM requested CROSS JOIN LATERAL ({candidate}) candidate"
        )
    };

    Ok(LabelPlan {
        columns,
        aliases,
        live_only_sql,
        versioned_sql,
        has_links,
    })
}

type PendingNested = Vec<((i64, i64), usize, i64, (i64, i64))>;

fn decode_label_rows(
    plan: &LabelPlan,
    rows: Vec<sqlx::postgres::PgRow>,
    depth: usize,
    instants: InstantText<'_>,
) -> Result<
    (
        HashMap<(i64, i64), Vec<String>>,
        PendingNested,
        HashMap<i64, BTreeSet<(i64, i64)>>,
    ),
    Status,
> {
    use crate::column_types::column_text::column_text;
    use sqlx::Row;

    let mut labels = HashMap::with_capacity(rows.len());
    let mut pending = Vec::new();
    let mut wanted = HashMap::<i64, BTreeSet<(i64, i64)>>::new();
    for row in rows {
        let key = (
            row.try_get::<i64, _>("__id").map_err(crate::error::internal)?,
            row.try_get::<i64, _>("__version").map_err(crate::error::internal)?,
        );
        let (held, positions): (Option<serde_json::Value>, Option<serde_json::Value>) =
            if plan.has_links {
                (
                    row.try_get("__held_labels").map_err(crate::error::internal)?,
                    row.try_get("__positions").map_err(crate::error::internal)?,
                )
            } else {
                (None, None)
            };
        let mut parts = Vec::with_capacity(plan.columns.len());
        for (index, column) in plan.columns.iter().enumerate() {
            let currency = if column.has_row_currency_key {
                row.try_get::<Option<String>, _>(format!("__currency_{index}").as_str())
                    .map_err(crate::error::internal)?
            } else {
                column.currency.clone()
            };
            let mut part = column_text(
                &row,
                &format!("__part_{index}"),
                &column.physical_name,
                Some(&column.field_type),
                currency.as_deref(),
                instants,
            )?;
            if let Some(alias) = plan
                .aliases
                .get(&column.display_name)
                .and_then(|values| values.get(&part))
            {
                part = alias.clone();
            }
            if depth > 0 {
                if let Some(link) = &column.link {
                    let fixed_label = held
                        .as_ref()
                        .and_then(|values| values.get(&link.version_column))
                        .or_else(|| {
                            if super::frozen_link(link.mode, key.1 != 0) {
                                positions.as_ref()?.get(&link.version_column)?.get("label")
                            } else {
                                None
                            }
                        });
                    if let Some(label) = fixed_label {
                        let label: Vec<String> = serde_json::from_value(label.clone())
                            .map_err(crate::error::internal)?;
                        if label.iter().any(|value| !value.is_empty()) {
                            part = joined(&label);
                        }
                    } else if let Ok(id) = part.parse::<i64>() {
                        let version = if !super::frozen_link(link.mode, key.1 != 0) {
                            Some(0)
                        } else {
                            row.try_get::<Option<i64>, _>(format!("__link_{index}").as_str())
                                .map_err(crate::error::internal)?
                        };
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

fn label_rows_cached<'a>(
    db_pool: &'a DatabaseContext,
    read_plans: &'a ReadPlans,
    table_id: i64,
    requested: &'a [(i64, i64)],
    depth: usize,
    instants: InstantText<'a>,
) -> BoxFuture<'a, Result<HashMap<(i64, i64), Vec<String>>, Status>> {
    Box::pin(async move {
        if requested.is_empty() {
            return Ok(HashMap::new());
        }
        let plan = read_plans
            .load_label_plan(table_id, || async {
                let mut connection = db_pool.acquire().await.map_err(crate::error::internal)?;
                build_label_plan(&mut connection, table_id, None).await
            })
            .await?;
        let all_live = requested.iter().all(|(_, version)| *version == 0);
        let sql = if all_live {
            plan.live_only_sql.clone()
        } else {
            plan.versioned_sql.clone()
        };
        let ids = requested.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        let versions = requested
            .iter()
            .map(|(_, version)| *version)
            .collect::<Vec<_>>();
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(ids)
            .bind(versions)
            .fetch_all(db_pool)
            .await
            .map_err(crate::error::internal)?;
        let (mut labels, pending, wanted) = decode_label_rows(&plan, rows, depth, instants)?;
        if wanted.len() == 1 {
            let (target, requested) = wanted.into_iter().next().unwrap();
            let requested = requested.into_iter().collect::<Vec<_>>();
            let nested = label_rows_cached(db_pool, read_plans, target, &requested, depth - 1, instants).await?;
            for &(key, index, table, target_key) in &pending {
                if table == target {
                    if let Some(parts) = nested
                        .get(&target_key)
                        .filter(|parts| parts.iter().any(|part| !part.is_empty()))
                    {
                        labels.get_mut(&key).unwrap()[index] = joined(parts);
                    }
                }
            }
        } else if !wanted.is_empty() {
            let futures = wanted.into_iter().map(|(target, requested)| async move {
                let requested = requested.into_iter().collect::<Vec<_>>();
                let nested = label_rows_cached(db_pool, read_plans, target, &requested, depth - 1, instants).await?;
                Ok::<_, Status>((target, nested))
            });
            for (target, nested) in futures::future::try_join_all(futures).await? {
                for &(key, index, table, target_key) in &pending {
                    if table == target {
                        if let Some(parts) = nested
                            .get(&target_key)
                            .filter(|parts| parts.iter().any(|part| !part.is_empty()))
                        {
                            labels.get_mut(&key).unwrap()[index] = joined(parts);
                        }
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
        if requested.is_empty() {
            return Ok(HashMap::new());
        }
        let plan = build_label_plan(&mut *connection, table_id, selected).await?;
        let all_live = requested.iter().all(|(_, version)| *version == 0);
        let sql = if all_live {
            plan.live_only_sql.clone()
        } else {
            plan.versioned_sql.clone()
        };
        let ids = requested.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        let versions = requested
            .iter()
            .map(|(_, version)| *version)
            .collect::<Vec<_>>();
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(ids)
            .bind(versions)
            .fetch_all(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
        let (mut labels, pending, wanted) = decode_label_rows(&plan, rows, depth, instants)?;
        for (target, requested) in wanted {
            let requested = requested.into_iter().collect::<Vec<_>>();
            let nested = label_rows(connection, target, &requested, None, depth - 1, instants).await?;
            for &(key, index, table, target_key) in &pending {
                if table == target {
                    if let Some(parts) = nested
                        .get(&target_key)
                        .filter(|parts| parts.iter().any(|part| !part.is_empty()))
                    {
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
