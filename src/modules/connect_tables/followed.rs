//! The rows that following connections keep for one source record.

use common::proto::kompress::connect_tables as api;
use sqlx::PgConnection;
use tonic::Status;

use super::setup;
use crate::capabilities::runtime::selection::for_profile_on;

/// What the connections of a profile make in one table from one source record.
pub(crate) enum Followed {
    Rows(Vec<i64>),
    /// The connections that will make the row once the record meets their conditions.
    Waiting(Vec<api::Connection>),
}

fn makes(connection: &api::Connection, source: i64, target: i64) -> bool {
    connection.follow
        && connection
            .source
            .as_ref()
            .is_some_and(|table| table.id == source)
        && connection
            .groups
            .iter()
            .filter(|group| group.each.is_none())
            .any(|group| {
                group.targets.iter().any(|item| {
                    item.key == group.main
                        && item.can_create
                        && item.table.as_ref().is_some_and(|table| table.id == target)
                })
            })
}

pub(crate) async fn followed(
    db: &mut PgConnection,
    profile: &str,
    schema: i64,
    (source, record): (i64, i64),
    target: i64,
) -> Result<Followed, Status> {
    if !for_profile_on(&mut *db, profile).await?.contains(super::ID) {
        return Ok(Followed::Waiting(Vec::new()));
    }
    let rows: Vec<i64> = sqlx::query_scalar(
        "SELECT r.target_id FROM table_connections c JOIN table_connection_reviews r ON r.connection_id = c.id
         WHERE c.schema_id = $1 AND c.source_id = $2 AND r.source_id = $3 AND r.target_table = $4
         ORDER BY r.target_id",
    )
    .bind(schema)
    .bind(source)
    .bind(record)
    .bind(target)
    .fetch_all(&mut *db)
    .await
    .map_err(crate::error::database)?;
    if !rows.is_empty() {
        return Ok(Followed::Rows(rows));
    }
    let mut connections = setup::connections(db, schema).await?;
    connections.retain(|connection| makes(connection, source, target));
    Ok(Followed::Waiting(connections))
}
