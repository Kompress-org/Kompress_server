//! Following connections make rows by themselves. Those rows come, change and go with
//! their source, so a person who copies, restores or deletes decides only about the source.
use super::super::{ID, row_path};
use super::taken::{FOLLOWING, Taken, parse_owner};
use super::*;
use crate::{
    capabilities::contracts::{MadeRow, MadeRows},
    error::database,
};
use sqlx::{PgConnection, types::Json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub(in crate::modules::connect_tables) async fn made_rows(
    db: &mut PgConnection,
    table: i64,
    rows: &[i64],
) -> Result<MadeRows> {
    let connections: Vec<(i64, Json<api::Connection>)> = sqlx::query_as(
        "SELECT c.id, c.definition FROM table_connection_tables t
         JOIN table_connections c ON c.id = t.connection_id
         WHERE t.table_id = $1 AND c.definition @> '{\"follow\":true}'",
    )
    .bind(table)
    .fetch_all(&mut *db)
    .await
    .map_err(database)?;
    let mut found = MadeRows::default();
    let mut made = BTreeMap::new();
    for (id, Json(def)) in &connections {
        let source = need(&def.source)?.id;
        for group in &def.groups {
            for target in &group.targets {
                if need(&target.table)?.id != table {
                    continue;
                }
                if !target.find.is_empty() {
                    found.searched_from.insert(source);
                    if group.each_of.is_none() {
                        for column in row_path(group) {
                            found.searched_from.insert(need(&column.table)?.id);
                        }
                    }
                }
                if !target.can_create {
                    continue;
                }
                let (_, targets) = made.entry(*id).or_insert_with(|| (source, BTreeSet::new()));
                targets.insert(target.key.as_str());
                let keys = found.makers.entry(format!("{ID}:{id}")).or_default();
                for find in &target.find {
                    let columns = find.pairs.iter().filter_map(|pair| pair.column.as_ref());
                    keys.push(columns.map(|column| column.id).collect());
                }
            }
        }
    }
    if rows.is_empty() || made.is_empty() {
        return Ok(found);
    }
    // The columns a connection fills are locked. Only a main row can be left without a lock.
    let (owners, sources): (Vec<i64>, Vec<i64>) = holders(db, table, rows).await?.into_iter().unzip();
    let reviews: Vec<(i64, i64, Json<Taken>)> = sqlx::query_as(
        "SELECT connection_id, source_id, taken FROM table_connection_reviews
         WHERE target_table = $1 AND target_id = ANY($2)
         UNION
         SELECT r.connection_id, r.source_id, r.taken
         FROM unnest($3::bigint[], $4::bigint[]) l(connection_id, source_id)
         JOIN table_connection_reviews r USING (connection_id, source_id)",
    )
    .bind(table)
    .bind(rows)
    .bind(owners)
    .bind(sources)
    .fetch_all(db)
    .await
    .map_err(database)?;
    let rows = rows.iter().copied().collect::<BTreeSet<_>>();
    // While a connection writes, its rows have no locks and their review can be gone already.
    let mut reviews = reviews
        .into_iter()
        .map(|(connection, record, Json(taken))| (connection, record, Arc::new(taken.created)))
        .collect::<Vec<_>>();
    let following = FOLLOWING.try_with(Clone::clone).unwrap_or_default();
    reviews.extend(following.into_iter().map(|(connection, now)| {
        let created = now.created.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone();
        (connection, now.source, Arc::new(created))
    }));
    for (connection, record, created) in reviews {
        let Some((source, targets)) = made.get(&connection) else {
            continue;
        };
        // A row entered by hand is only found by its keys. It is never among the created ones.
        for (key, row) in created.iter() {
            if targets.contains(key.as_str()) && rows.contains(row) {
                let maker = format!("{ID}:{connection}");
                let source = (*source, record);
                found.rows.insert(*row, MadeRow { maker, source });
            }
        }
    }
    Ok(found)
}

/// The connections and sources that lock columns of these rows, also while the lock is off.
pub(super) async fn holders(db: &mut PgConnection, table: i64, rows: &[i64]) -> Result<Vec<(i64, i64)>> {
    let locks: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT l.owner_ref FROM table_definitions t
         JOIN table_row_locks l ON l.schema_id = t.schema_id AND l.table_definition_id = t.id
         WHERE t.id = $1 AND l.row_id = ANY($2) AND l.owner_module = $3 AND l.lock_level = 'columns'",
    )
    .bind(table)
    .bind(rows)
    .bind(ID)
    .fetch_all(db)
    .await
    .map_err(database)?;
    Ok(locks.iter().filter_map(|owner| parse_owner(owner)).collect())
}

#[derive(serde::Serialize)]
pub(super) struct VersionRow {
    root_id: i64,
    source_table: i64,
    source_id: i64,
    target_table: i64,
    target_id: i64,
    main: bool,
    back_column: Option<i64>,
}

impl VersionRow {
    pub(super) fn new(
        definition: &api::Connection,
        root_id: i64,
        group: &api::Group,
        source: i64,
        target: &api::Target,
        target_id: i64,
        created: bool,
    ) -> Result<Self> {
        // An each_of list belongs to a shared lookup, not to the document.
        let (source_table, source_id) = match &group.each {
            Some(each) if group.each_of.is_none() => (need(&each.table)?.id, source),
            _ => (need(&definition.source)?.id, root_id),
        };
        // A newly created match (e.g. the first invoice's supplier) is
        // reusable even when it happens to be the main row of its group.
        let reusable = !target.find.is_empty() || target.remember.is_some()
            || target.reached_by.is_some() || target.suggest_last;
        let back_column = group.link_back.as_ref().filter(|_| target.key == group.main).map(|c| c.id);
        let main = !reusable && (created || back_column.is_some());
        Ok(Self {
            root_id, source_table, source_id, target_table: need(&target.table)?.id, target_id,
            main, back_column,
        })
    }

    pub(super) async fn save(
        db: &mut PgConnection,
        connection: i64,
        mut rows: Vec<Self>,
        allowed: &api::Allowed,
    ) -> Result<()> {
        for edge in &mut rows {
            if edge.target_id < 0 {
                let output = allowed.rows.get((-1 - edge.target_id) as usize).ok_or_else(invalid)?;
                if !output.created || need(&output.table)?.id != edge.target_table {
                    return Err(invalid());
                }
                edge.target_id = output.row;
            }
        }
        sqlx::query(
            "INSERT INTO table_connection_version_links
                 (connection_id, schema_id, connection_name, root_table, root_id, source_table, source_id,
                  target_table, target_id, main, back_column)
             SELECT c.id, c.schema_id, c.name, c.source_id, e.root_id, e.source_table, e.source_id,
                    e.target_table, e.target_id, bool_or(e.main), max(e.back_column)
             FROM table_connections c
             CROSS JOIN jsonb_to_recordset($2) AS e(root_id bigint, source_table bigint, source_id bigint,
                 target_table bigint, target_id bigint, main boolean, back_column bigint)
             WHERE c.id = $1
             GROUP BY c.id, e.root_id, e.source_table, e.source_id, e.target_table, e.target_id
             ON CONFLICT (connection_id, root_table, root_id, source_table, source_id, target_table, target_id)
             DO UPDATE SET main = excluded.main, back_column = excluded.back_column",
        )
        .bind(connection).bind(Json(rows)).execute(db).await.map_err(database)?;
        Ok(())
    }

    pub(super) async fn clear(db: &mut PgConnection, connection: i64, root: i64) -> Result<()> {
        sqlx::query("DELETE FROM table_connection_version_links WHERE connection_id = $1 AND root_id = $2
                     AND root_table = (SELECT source_id FROM table_connections WHERE id = $1)")
            .bind(connection).bind(root).execute(db).await.map_err(database)?;
        Ok(())
    }
}

/// Returns the connections and sources whose links led to the row.
pub(super) async fn remove_links(db: &mut PgConnection, table: i64, row: i64) -> Result<Vec<(i64, i64)>> {
    sqlx::query_as(
        "WITH gone AS (
             DELETE FROM table_connection_version_links
             WHERE (source_table = $1 AND source_id = $2) OR (target_table = $1 AND target_id = $2)
                OR (root_table = $1 AND root_id = $2)
             RETURNING connection_id, root_id, target_table, target_id
         )
         SELECT DISTINCT connection_id, root_id FROM gone WHERE target_table = $1 AND target_id = $2",
    )
    .bind(table).bind(row).fetch_all(db).await.map_err(database)
}

// Manually clearing or moving a link back to a source ends the relationship.
// Only inspect rows that actually carry a persisted backlink.
pub(super) async fn drop_detached_links(db: &mut PgConnection, table: i64, row: i64) -> Result<()> {
    let columns = sqlx::query_scalar::<_, i64>(
        "SELECT DISTINCT back_column FROM table_connection_version_links
         WHERE target_table = $1 AND target_id = $2 AND back_column IS NOT NULL",
    )
    .bind(table).bind(row).fetch_all(&mut *db).await.map_err(database)?;
    for column in columns {
        let links = super::super::linked_sources(db, column).await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DELETE FROM table_connection_version_links e
             WHERE target_table = $1 AND target_id = $2 AND back_column = $3
               AND NOT EXISTS (SELECT 1 FROM ({links}) live WHERE live.id = e.target_id AND live.source_id = e.source_id)"
        )))
        .bind(table).bind(row).bind(column).execute(&mut *db).await.map_err(database)?;
    }
    Ok(())
}
