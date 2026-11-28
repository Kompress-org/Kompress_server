use sqlx::PgPool;
use tonic::Status;

fn count(value: i64) -> Result<u64, Status> {
    u64::try_from(value).map_err(crate::error::internal)
}

pub(crate) async fn last(pool: &PgPool, source: &str, visibility: &str) -> Result<(Option<i64>, u64), Status> {
    let (id, total) = sqlx::query_as::<_, (Option<i64>, i64)>(sqlx::AssertSqlSafe(format!(
        "SELECT MAX(id), COUNT(*)::BIGINT FROM {source} visible_rows WHERE {visibility}",
    )))
    .fetch_one(pool)
    .await
    .map_err(crate::error::internal)?;
    Ok((id, count(total)?))
}

pub(crate) async fn adjacent(
    pool: &PgPool,
    source: &str,
    visibility: &str,
    anchor: i64,
    next: bool,
) -> Result<(Option<i64>, Option<i64>, u64), Status> {
    let (comparison, order) = if next { (">", "ASC") } else { ("<", "DESC") };
    let (id, last, total) = sqlx::query_as::<_, (Option<i64>, Option<i64>, i64)>(sqlx::AssertSqlSafe(format!(
        "SELECT (SELECT id FROM {source} candidate WHERE {visibility} AND id {comparison} $1 ORDER BY id {order} LIMIT 1),
                MAX(id), COUNT(*)::BIGINT FROM {source} visible_rows WHERE {visibility}",
    ))).bind(anchor).fetch_one(pool).await.map_err(crate::error::internal)?;
    Ok((id, last, count(total)?))
}

pub(crate) async fn at_position(
    pool: &PgPool,
    source: &str,
    visibility: &str,
    position: u64,
) -> Result<(i64, u64), Status> {
    let offset = position
        .checked_sub(1)
        .and_then(|value| i64::try_from(value).ok())
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-960666cdcb7a"))?;
    let (id, total) = sqlx::query_as::<_, (i64, i64)>(sqlx::AssertSqlSafe(format!(
        "SELECT id, COUNT(*) OVER () FROM {source} visible_rows WHERE {visibility} ORDER BY id OFFSET $1 LIMIT 1",
    ))).bind(offset).fetch_optional(pool).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-a86e65ccba36"))?;
    Ok((id, count(total)?))
}

pub(crate) async fn position(pool: &PgPool, source: &str,
    visibility: &str, id: i64) -> Result<(u64, u64), Status> {
    let (position, total) = sqlx::query_as::<_, (i64, i64)>(sqlx::AssertSqlSafe(format!(
        "SELECT position, total FROM (
             SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS position, COUNT(*) OVER () AS total
             FROM {source} visible_rows WHERE {visibility}
         ) ranked WHERE id = $1",
    )))
    .bind(id)
    .fetch_optional(pool)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b83a481cc78c"))?;
    Ok((count(position)?, count(total)?))
}
