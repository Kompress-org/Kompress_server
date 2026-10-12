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
    let qualified = crate::catalog::shared::schema_qualifier::qualify_table_name_for_data(
        &mut **tx,
        profile_name,
        table_name,
    )
    .await
    .map_err(|error| sqlx::Error::Protocol(error.to_string()))?;
    let row_ids = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {qualified} indexed_rows"
    )))
    .fetch_all(&mut **tx)
    .await?;
    for row_id in row_ids {
        enqueue_search_index_job_with_priority(
            tx,
            profile_name,
            table_name,
            row_id,
            SearchIndexOperation::Upsert,
            SearchIndexPriority::Rebuild,
        )
        .await?;
    }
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
