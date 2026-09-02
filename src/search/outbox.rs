use sqlx::{Postgres, Transaction};

use crate::catalog::table_resolution::GLOBAL_SCHEMA_NAME;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SearchIndexOperation {
    Upsert,
    Delete,
}

impl SearchIndexOperation {
    fn as_str(self) -> &'static str {
        match self {
            Self::Upsert => "upsert",
            Self::Delete => "delete",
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
    sqlx::query(
        r#"INSERT INTO search_index_outbox
               (profile_name, table_name, row_id, operation)
           SELECT visible_profile.name, $2, $3, $4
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
           SELECT $1, $2, $3, $4
           WHERE NOT EXISTS (
               SELECT 1
               FROM table_definitions definition
               JOIN schemas owner ON owner.id = definition.schema_id
               WHERE definition.table_name = $2
                 AND definition.deleted = FALSE
                 AND definition.is_global = TRUE
           )"#,
    )
    .bind(profile_name)
    .bind(table_name)
    .bind(row_id)
    .bind(operation.as_str())
    .bind(GLOBAL_SCHEMA_NAME)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub async fn enqueue_table_search_reindex(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
) -> Result<(), sqlx::Error> {
    let qualified = format!(
        "\"{}\".\"{}\"",
        profile_name.replace('"', "\"\""),
        table_name.replace('"', "\"\"")
    );
    let row_ids = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {qualified}"
    )))
    .fetch_all(&mut **tx)
    .await?;
    for row_id in row_ids {
        enqueue_search_index_job(
            tx,
            profile_name,
            table_name,
            row_id,
            SearchIndexOperation::Upsert,
        )
        .await?;
    }
    Ok(())
}
