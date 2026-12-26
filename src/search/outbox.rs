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

#[derive(Clone, Copy, Debug, Eq, PartialEq, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case", no_pg_array)]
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

impl From<SearchIndexOperation> for common::proto::kompress::search::SearchIndexOperation {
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
    enqueue_search_index_jobs(
        tx,
        profile_name,
        table_name,
        &[row_id],
        operation,
        current_search_index_priority(),
    )
    .await
}

pub(crate) async fn enqueue_row_revisions(
    tx: &mut sqlx::PgConnection,
    source: &crate::catalog::shared::table_source::TableSource,
    ids: &[i64],
) -> Result<(), tonic::Status> {
    // Exposed module tables already enqueue their changes through a trigger.
    if source.storage.is_some() || ids.is_empty() {
        return Ok(());
    }
    enqueue_search_index_jobs(
        tx, &source.schema, &source.relation, ids,
        SearchIndexOperation::Upsert, current_search_index_priority(),
    )
    .await
    .map_err(crate::error::internal)
}

async fn enqueue_search_index_jobs(
    tx: &mut sqlx::PgConnection,
    profile_name: &str,
    table_name: &str,
    row_ids: &[i64],
    operation: SearchIndexOperation,
    priority: SearchIndexPriority,
) -> Result<(), sqlx::Error> {
    sqlx::query!(
        r#"INSERT INTO search_index_outbox
               (profile_name, table_name, row_id, operation, priority)
           WITH shared AS (
               SELECT 1 FROM active_table_definitions WHERE table_name = $2 AND is_global
           ), profiles AS (
               SELECT name FROM schemas WHERE name <> $5 AND EXISTS (SELECT 1 FROM shared)
               UNION ALL
               SELECT $1::TEXT WHERE NOT EXISTS (SELECT 1 FROM shared)
           )
           SELECT profiles.name, $2, requested.row_id, $4::TEXT, $6::SMALLINT
           FROM profiles CROSS JOIN UNNEST($3::BIGINT[]) AS requested(row_id)
           ORDER BY profiles.name, requested.row_id
           ON CONFLICT (profile_name, table_name, row_id, (fanout_depth > 0)) DO UPDATE
           SET operation = EXCLUDED.operation,
               fanout_depth = 0,
               priority = LEAST(search_index_outbox.priority, EXCLUDED.priority),
               generation = search_index_outbox.generation + 1,
               attempts = 0,
               available_at = LEAST(search_index_outbox.available_at, CURRENT_TIMESTAMP),
               last_error = NULL"#,
        profile_name,
        table_name,
        row_ids,
        operation.as_str(),
        GLOBAL_SCHEMA_NAME,
        priority.value(),
    )
    .execute(tx)
    .await?;
    Ok(())
}

pub async fn enqueue_search_index_rows_for_profile(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
    row_ids: &[i64],
) -> Result<u64, sqlx::Error> {
    let result = sqlx::query!(
        r#"INSERT INTO search_index_outbox
               (profile_name, table_name, row_id, operation, priority)
           SELECT $1, $2, requested.row_id, 'upsert', $4
           FROM UNNEST($3::BIGINT[]) AS requested(row_id)
           ORDER BY requested.row_id
           ON CONFLICT (profile_name, table_name, row_id, (fanout_depth > 0)) DO UPDATE
           SET operation = EXCLUDED.operation,
               fanout_depth = 0,
               priority = LEAST(search_index_outbox.priority, EXCLUDED.priority),
               generation = search_index_outbox.generation + 1,
               attempts = 0,
               available_at = LEAST(search_index_outbox.available_at, CURRENT_TIMESTAMP),
               last_error = NULL"#,
        profile_name,
        table_name,
        row_ids,
        SearchIndexPriority::Rebuild.value(),
    )
    .execute(&mut **tx)
    .await?;
    Ok(result.rows_affected())
}

/// A new profile was absent from the fan-out when existing global rows were saved.
/// Queue only its copy, including rows that now have only a saved version.
pub(crate) async fn enqueue_shared_rows_for_new_profile(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
) -> Result<(), tonic::Status> {
    let tables = sqlx::query_as::<_, (i64, i64, String, String, Option<serde_json::Value>)>(
        "SELECT d.id, d.schema_id, owner.name, d.table_name, binding.storage
         FROM active_table_definitions d
         JOIN schemas owner ON owner.id = d.schema_id
         LEFT JOIN table_storage_bindings binding ON binding.table_definition_id = d.id
         WHERE d.is_global ORDER BY d.id",
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    for (id, schema_id, owner, name, storage) in tables {
        let source = crate::catalog::shared::table_source::from_metadata(schema_id, owner, name, storage)?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO search_index_outbox (profile_name, table_name, row_id, operation, priority)
             SELECT $1, $2, ids.id, 'upsert', $3 FROM (
                 SELECT id FROM {} shared
                 UNION
                 SELECT source_row_id FROM table_row_versions WHERE table_definition_id = $4
             ) ids ORDER BY ids.id
             ON CONFLICT DO NOTHING",
            source.read_sql(),
        )))
        .bind(profile)
        .bind(&source.relation)
        .bind(SearchIndexPriority::Rebuild.value())
        .bind(id)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    }
    Ok(())
}

pub async fn enqueue_table_search_reindex(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
) -> Result<(), sqlx::Error> {
    // Definition changes affect saved labels too: metadata is not versioned.
    let tables = sqlx::query!(
        r#"WITH RECURSIVE dependents(id) AS (
             SELECT definition.id FROM table_definitions definition
             JOIN schemas owner ON owner.id = definition.schema_id
             WHERE definition.table_name = $2
               AND (owner.name = $1 OR definition.is_global)
               AND definition.deleted = FALSE
             UNION
             SELECT link.source_table_id FROM dependents
             JOIN table_definition_links link ON link.linked_table_id = dependents.id
         )
         SELECT DISTINCT definition.id, owner.name, definition.table_name,
                         definition.is_global
         FROM dependents JOIN table_definitions definition ON definition.id = dependents.id AND definition.deleted = FALSE
         JOIN schemas owner ON owner.id = definition.schema_id"#,
        profile_name,
        table_name,
    )
        .fetch_all(&mut **tx).await?;
    for table in tables {
        let source = crate::catalog::shared::table_source::load(&mut **tx, table.id).await
            .map_err(|error| sqlx::Error::Protocol(error.to_string()))?;
        // Linked values do not change the set of row ids, including deleted rows.
        let relation = if source.storage.is_none() { source.physical_relation() } else { source.read_sql() };
        let row_ids = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
            "SELECT id FROM {} indexed_rows", relation,
        ))).fetch_all(&mut **tx).await?;
        let profiles = if table.is_global {
            crate::catalog::repo::profiles::data_profile_names(&mut **tx).await?
        } else { vec![table.name] };
        for profile in profiles {
            enqueue_search_index_rows_for_profile(tx, &profile, &table.table_name, &row_ids).await?;
        }
    }
    Ok(())
}

/// How many link hops one change fans out through. Cycles settle on their own
/// (a row reached again compares equal); this only caps a value that never does.
const FANOUT_MAX_DEPTH: i16 = 24;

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
    use std::collections::{HashMap, HashSet};
    let ids = rows.iter().map(|(id, _, _)| *id).collect::<Vec<_>>();
    let previous = sqlx::query!(
        r#"SELECT row_id, row_values AS "row_values: sqlx::types::Json<HashMap<String, String>>" FROM search_index_row_values
         WHERE profile_name = $1 AND table_definition_id = $2 AND row_id = ANY($3::BIGINT[])"#,
        profile,
        table_id,
        ids.as_slice(),
    ).fetch_all(&mut *connection).await?
        .into_iter().map(|row| (row.row_id, row.row_values.0)).collect::<HashMap<_, _>>();
    let empty = HashMap::new();
    let changed = rows.iter().map(|(id, values, depth)| {
        let old = previous.get(id).unwrap_or(&empty);
        let columns = old.keys().chain(values.keys())
            .filter(|key| old.get(*key) != values.get(*key)).cloned().collect::<HashSet<_>>();
        (*id, columns, *depth)
    }).collect::<Vec<_>>();
    if fanout && changed.iter().any(|(_, columns, _)| !columns.is_empty()) {
        let links = sqlx::query!(
            r#"SELECT link.source_table_id, link.column_id, column_meta.physical_name,
                    definition.table_name
             FROM table_definition_links link
             JOIN table_definition_columns column_meta ON column_meta.id = link.column_id
             JOIN table_definitions definition ON definition.id = link.source_table_id AND definition.deleted = FALSE
             JOIN schemas owner ON owner.id = definition.schema_id
             WHERE link.linked_table_id = $1 AND link.mode = $2
               AND (owner.name = $3 OR definition.is_global)"#,
            table_id,
            common::proto::kompress::table_definition::LinkMode::Lookup as i16,
            profile,
        ).fetch_all(&mut *connection).await?;
        for link in links {
            let reads = crate::catalog::shared::link_reads::load(&mut *connection, link.column_id).await?;
            let shown = reads.shown().map(str::to_string).collect::<Vec<_>>();
            let affected = changed.iter().filter(|(_, columns, depth)| {
                *depth < FANOUT_MAX_DEPTH && shown.iter().any(|column| columns.contains(column))
            }).collect::<Vec<_>>();
            if affected.is_empty() { continue; }
            let source = crate::catalog::shared::table_source::load(&mut *connection, link.source_table_id).await?;
            let column = crate::catalog::shared::table_source::quote(&link.physical_name);
            let target_ids = affected.iter().map(|(id, _, _)| *id).collect::<Vec<_>>();
            let depths = affected.iter().map(|(_, _, depth)| *depth + 1).collect::<Vec<_>>();
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO search_index_outbox AS pending
                     (profile_name, table_name, row_id, operation, priority, fanout_depth)
                 SELECT $1, $2, owner.id, 'upsert', $5, MIN(changed.depth)
                 FROM {} owner JOIN UNNEST($3::BIGINT[], $4::SMALLINT[]) changed(id, depth)
                   ON owner.{column} = changed.id
                 WHERE NOT owner.deleted GROUP BY owner.id
                 ORDER BY owner.id
                 ON CONFLICT (profile_name, table_name, row_id, (fanout_depth > 0)) DO UPDATE
                 SET operation = EXCLUDED.operation,
                     fanout_depth = LEAST(pending.fanout_depth, EXCLUDED.fanout_depth),
                     priority = LEAST(pending.priority, EXCLUDED.priority),
                     generation = pending.generation + 1, attempts = 0,
                     available_at = LEAST(pending.available_at, CURRENT_TIMESTAMP), last_error = NULL",
                source.read_sql(),
            ))).bind(profile).bind(link.table_name)
                .bind(target_ids).bind(depths).bind(priority)
                .execute(&mut *connection).await?;
        }
    }
    let values = rows.iter().map(|(_, values, _)| serde_json::to_value(values))
        .collect::<Result<Vec<_>, _>>()?;
    sqlx::query!(
        "INSERT INTO search_index_row_values (profile_name, table_definition_id, row_id, row_values)
         SELECT $1, $2, input.id, input.row_values
         FROM UNNEST($3::BIGINT[], $4::JSONB[]) input(id, row_values)
         ON CONFLICT (profile_name, table_definition_id, row_id) DO UPDATE SET row_values = EXCLUDED.row_values",
        profile,
        table_id,
        ids.as_slice(),
        values.as_slice() as _,
    ).execute(&mut *connection).await?;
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
