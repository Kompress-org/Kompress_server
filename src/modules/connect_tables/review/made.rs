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
    let locks: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT l.owner_ref FROM table_definitions t
         JOIN table_row_locks l ON l.schema_id = t.schema_id AND l.table_definition_id = t.id
         WHERE t.id = $1 AND l.row_id = ANY($2) AND l.owner_module = $3 AND l.lock_level = 'columns'",
    )
    .bind(table)
    .bind(rows)
    .bind(ID)
    .fetch_all(&mut *db)
    .await
    .map_err(database)?;
    let (owners, sources): (Vec<i64>, Vec<i64>) =
        locks.iter().filter_map(|owner| parse_owner(owner)).unzip();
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
    reviews.extend(following.connections.into_iter().map(|(connection, now)| {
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
