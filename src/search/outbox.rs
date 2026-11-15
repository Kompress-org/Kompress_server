use sqlx::{Postgres, Transaction};
use std::future::Future;

use crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(i16)]
pub enum SearchIndexPriority {
    Interactive = 0,
    Import = 10,
    Rebuild = 20,
}

impl SearchIndexPriority {
    pub const fn value(self) -> i16 {
        self as i16
    }
}

tokio::task_local! {
    static CURRENT_SEARCH_INDEX_PRIORITY: SearchIndexPriority;
}

pub async fn with_search_index_priority<F>(priority: SearchIndexPriority, future: F) -> F::Output
where
    F: Future,
{
    CURRENT_SEARCH_INDEX_PRIORITY.scope(priority, future).await
}

fn current_search_index_priority() -> SearchIndexPriority {
    CURRENT_SEARCH_INDEX_PRIORITY
        .try_with(|priority| *priority)
        .unwrap_or(SearchIndexPriority::Interactive)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SearchIndexOperation {
    Upsert,
    Delete,
}

impl SearchIndexOperation {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Upsert => "upsert",
            Self::Delete => "delete",
        }
    }
}

impl TryFrom<String> for SearchIndexOperation {
    type Error = anyhow::Error;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        match value.as_str() {
            "upsert" => Ok(Self::Upsert),
            "delete" => Ok(Self::Delete),
            _ => Err(anyhow::anyhow!("Unknown search-index operation '{value}'")),
        }
    }
}

impl From<SearchIndexOperation> for common::proto::komp_ac::search::SearchIndexOperation {
    fn from(operation: SearchIndexOperation) -> Self {
        match operation {
            SearchIndexOperation::Upsert => Self::Upsert,
            SearchIndexOperation::Delete => Self::Delete,
        }
    }
}

pub async fn enqueue_search_index_job(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
    row_id: i64,
    operation: SearchIndexOperation,
) -> Result<(), sqlx::Error> {
    enqueue_search_index_job_with_priority(
        tx,
        profile_name,
        table_name,
        row_id,
        operation,
        current_search_index_priority(),
    )
    .await
}

async fn enqueue_search_index_job_with_priority(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
    row_id: i64,
    operation: SearchIndexOperation,
    priority: SearchIndexPriority,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"INSERT INTO search_index_outbox
               (profile_name, table_name, row_id, operation, priority)
           SELECT visible_profile.name, $2, $3, $4, $6
           FROM schemas visible_profile
           WHERE visible_profile.name <> $5
             AND EXISTS (
                 SELECT 1
                 FROM table_definitions definition
                 JOIN schemas owner ON owner.id = definition.schema_id
                 WHERE definition.table_name = $2
                   AND definition.deleted = FALSE
                   AND definition.is_global = TRUE
             )
           UNION ALL
           SELECT $1, $2, $3, $4, $6
           WHERE NOT EXISTS (
               SELECT 1
               FROM table_definitions definition
               JOIN schemas owner ON owner.id = definition.schema_id
               WHERE definition.table_name = $2
                 AND definition.deleted = FALSE
                 AND definition.is_global = TRUE
           )
           ON CONFLICT (profile_name, table_name, row_id) DO UPDATE
           SET operation = EXCLUDED.operation,
               fanout_depth = 0,
               priority = LEAST(search_index_outbox.priority, EXCLUDED.priority),
               generation = search_index_outbox.generation + 1,
               attempts = 0,
               available_at = LEAST(search_index_outbox.available_at, CURRENT_TIMESTAMP),
               last_error = NULL"#,
    )
    .bind(profile_name)
    .bind(table_name)
    .bind(row_id)
    .bind(operation.as_str())
    .bind(GLOBAL_SCHEMA_NAME)
    .bind(priority.value())
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub async fn enqueue_search_index_rows_for_profile(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
    row_ids: &[i64],
) -> Result<u64, sqlx::Error> {
    let result = sqlx::query(
        r#"INSERT INTO search_index_outbox
               (profile_name, table_name, row_id, operation, priority)
           SELECT $1, $2, requested.row_id, 'upsert', $4
           FROM UNNEST($3::BIGINT[]) AS requested(row_id)
           ON CONFLICT (profile_name, table_name, row_id) DO UPDATE
           SET operation = EXCLUDED.operation,
               fanout_depth = 0,
               priority = LEAST(search_index_outbox.priority, EXCLUDED.priority),
               generation = search_index_outbox.generation + 1,
               attempts = 0,
               available_at = LEAST(search_index_outbox.available_at, CURRENT_TIMESTAMP),
               last_error = NULL"#,
    )
    .bind(profile_name)
    .bind(table_name)
    .bind(row_ids)
    .bind(SearchIndexPriority::Rebuild.value())
    .execute(&mut **tx)
    .await?;
    Ok(result.rows_affected())
}

pub async fn enqueue_table_search_reindex(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
) -> Result<(), sqlx::Error> {
    // Definition changes affect saved labels too: metadata is not versioned.
    let tables = sqlx::query_as::<_, (i64, String, String, bool)>(
        "WITH RECURSIVE dependents(id, depth) AS (
             SELECT definition.id, 0 FROM table_definitions definition
             JOIN schemas owner ON owner.id = definition.schema_id
             WHERE definition.table_name = $2 AND NOT definition.deleted
               AND (owner.name = $1 OR definition.is_global)
             UNION
             SELECT link.source_table_id, dependents.depth + 1 FROM dependents
             JOIN table_definition_links link ON link.linked_table_id = dependents.id
             WHERE dependents.depth < $3
         )
         SELECT DISTINCT definition.id, owner.name, definition.table_name, definition.is_global
         FROM dependents JOIN table_definitions definition ON definition.id = dependents.id
         JOIN schemas owner ON owner.id = definition.schema_id WHERE NOT definition.deleted",
    ).bind(profile_name).bind(table_name)
        .bind(crate::catalog::shared::link_paths::MAX_DEPTH as i32)
        .fetch_all(&mut **tx).await?;
    for (id, owner, table, global) in tables {
        let source = crate::catalog::shared::table_source::load(&mut **tx, id).await
            .map_err(|error| sqlx::Error::Protocol(error.to_string()))?;
        let row_ids = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
            "SELECT id FROM {} indexed_rows", source.read_sql(),
        ))).fetch_all(&mut **tx).await?;
        let profiles = if global {
            sqlx::query_scalar::<_, String>("SELECT name FROM schemas WHERE name <> $1")
                .bind(GLOBAL_SCHEMA_NAME).fetch_all(&mut **tx).await?
        } else { vec![owner] };
        for profile in profiles {
            enqueue_search_index_rows_for_profile(tx, &profile, &table, &row_ids).await?;
        }
    }
    Ok(())
}

/// Compare the indexed view, rather than write requests: imports, ledgers and
/// module triggers all enter the same durable queue. Snapshot and fan-out commit
/// together, so a replay after a Tantivy commit cannot lose dependent work.
pub(crate) async fn record_indexed_values(
    connection: &mut sqlx::PgConnection,
    profile: &str,
    table_id: i64,
    rows: &[(i64, std::collections::HashMap<String, String>, i16)],
    fanout: bool,
    priority: i16,
) -> anyhow::Result<()> {
    use sqlx::Row;
    use std::collections::{HashMap, HashSet};
    let ids = rows.iter().map(|(id, _, _)| *id).collect::<Vec<_>>();
    let previous = sqlx::query_as::<_, (i64, sqlx::types::Json<HashMap<String, String>>)>(
        "SELECT row_id, row_values FROM search_index_row_values
         WHERE profile_name = $1 AND table_definition_id = $2 AND row_id = ANY($3)",
    ).bind(profile).bind(table_id).bind(&ids).fetch_all(&mut *connection).await?
        .into_iter().map(|(id, values)| (id, values.0)).collect::<HashMap<_, _>>();
    let empty = HashMap::new();
    let changed = rows.iter().map(|(id, values, depth)| {
        let old = previous.get(id).unwrap_or(&empty);
        let columns = old.keys().chain(values.keys())
            .filter(|key| old.get(*key) != values.get(*key)).cloned().collect::<HashSet<_>>();
        (*id, columns, *depth)
    }).collect::<Vec<_>>();
    if fanout && changed.iter().any(|(_, columns, _)| !columns.is_empty()) {
        let links = sqlx::query(
            "SELECT link.source_table_id, link.column_id, column_meta.physical_name,
                    definition.table_name,
                    ARRAY(SELECT target.physical_name FROM table_definition_columns target
                          JOIN table_definitions target_table ON target_table.id = target.table_definition_id
                          WHERE target.table_definition_id = $1
                            AND target.display_name = ANY(target_table.row_display_columns))
                    || ARRAY(SELECT source.physical_name FROM table_definition_link_projections projection
                             JOIN table_definition_columns source ON source.id = projection.source_column_id
                             WHERE projection.link_column_id = link.column_id) AS shown
             FROM table_definition_links link
             JOIN table_definition_columns column_meta ON column_meta.id = link.column_id
             JOIN table_definitions definition ON definition.id = link.source_table_id
             JOIN schemas owner ON owner.id = definition.schema_id
             WHERE link.linked_table_id = $1 AND link.mode = $2 AND NOT definition.deleted
               AND (owner.name = $3 OR definition.is_global)",
        ).bind(table_id).bind(common::proto::komp_ac::table_definition::LinkMode::Lookup as i16)
            .bind(profile).fetch_all(&mut *connection).await?;
        for link in links {
            let shown: Vec<String> = link.try_get("shown")?;
            let affected = changed.iter().filter(|(_, columns, depth)| {
                usize::try_from(*depth).is_ok_and(|depth| depth < crate::catalog::shared::link_paths::MAX_DEPTH)
                    && shown.iter().any(|column| columns.contains(column))
            }).collect::<Vec<_>>();
            if affected.is_empty() { continue; }
            let source = crate::catalog::shared::table_source::load(&mut *connection, link.try_get("source_table_id")?).await?;
            let column = crate::catalog::shared::table_source::quote(&link.try_get::<String, _>("physical_name")?);
            let target_ids = affected.iter().map(|(id, _, _)| *id).collect::<Vec<_>>();
            let depths = affected.iter().map(|(_, _, depth)| *depth + 1).collect::<Vec<_>>();
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO search_index_outbox AS pending
                     (profile_name, table_name, row_id, operation, priority, fanout_depth)
                 SELECT $1, $2, owner.id, 'upsert', $5, MIN(changed.depth)
                 FROM {} owner JOIN UNNEST($3::BIGINT[], $4::SMALLINT[]) changed(id, depth)
                   ON owner.{column} = changed.id
                 WHERE NOT owner.deleted GROUP BY owner.id
                 ON CONFLICT (profile_name, table_name, row_id) DO UPDATE
                 SET operation = EXCLUDED.operation,
                     fanout_depth = LEAST(pending.fanout_depth, EXCLUDED.fanout_depth),
                     priority = LEAST(pending.priority, EXCLUDED.priority),
                     generation = pending.generation + 1, attempts = 0,
                     available_at = LEAST(pending.available_at, CURRENT_TIMESTAMP), last_error = NULL",
                source.read_sql(),
            ))).bind(profile).bind(link.try_get::<String, _>("table_name")?)
                .bind(target_ids).bind(depths).bind(priority)
                .execute(&mut *connection).await?;
        }
    }
    let values = rows.iter().map(|(_, values, _)| serde_json::to_value(values))
        .collect::<Result<Vec<_>, _>>()?;
    sqlx::query(
        "INSERT INTO search_index_row_values (profile_name, table_definition_id, row_id, row_values)
         SELECT $1, $2, input.id, input.row_values
         FROM UNNEST($3::BIGINT[], $4::JSONB[]) input(id, row_values)
         ON CONFLICT (profile_name, table_definition_id, row_id) DO UPDATE SET row_values = EXCLUDED.row_values",
    ).bind(profile).bind(table_id).bind(ids).bind(values).execute(&mut *connection).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn search_index_priority_is_scoped_to_import_work() {
        assert_eq!(
            current_search_index_priority(),
            SearchIndexPriority::Interactive,
        );
        let scoped = with_search_index_priority(SearchIndexPriority::Import, async {
            current_search_index_priority()
        })
        .await;
        assert_eq!(scoped, SearchIndexPriority::Import);
        assert_eq!(
            current_search_index_priority(),
            SearchIndexPriority::Interactive,
        );
    }
}
