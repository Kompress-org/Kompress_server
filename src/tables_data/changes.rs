use sqlx::{Postgres, Transaction};
use tonic::Status;

pub use crate::search::SearchIndexOperation as RowChange;

/// Records a dedicated module write in the same transaction as its data.
/// Tracked relations maintain navigation through their validated trigger;
/// direct navigation reads the committed relation and needs no counters.
pub async fn record(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
    row_id: i64,
    change: RowChange,
) -> Result<(), Status> {
    let table = crate::catalog::shared::table_resolution::resolve_visible_table(
        &mut **tx,
        profile_name,
        table_name,
    )
    .await?;
    if change == RowChange::Upsert {
        let source =
            crate::catalog::shared::table_source::load(&mut **tx, table.table_definition_id)
                .await?;
        let visible: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM {} changed_row WHERE id = $1)",
            source.read_sql(),
        )))
        .bind(row_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if !visible {
            return Err(crate::i18n::status(
                tonic::Code::NotFound,
                "server-4f48c00ff555",
            ));
        }
    }
    crate::search::enqueue_search_index_job(
        tx,
        &table.schema_name,
        &table.table_name,
        row_id,
        change,
    )
    .await
    .map_err(crate::error::internal)
}
