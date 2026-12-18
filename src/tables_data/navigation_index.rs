use sqlx::{PgPool, Row};
use tonic::Status;

pub const NAVIGATION_BLOCK_SIZE: i64 = 65_536;

/// The rows navigation counts and orders. Navigation reads physical row IDs
/// and visibility flags without compiling link paths.
pub(crate) struct NavigationSource {
    table_definition_id: i64,
    direct: bool,
    visibility: &'static str,
    read_sql: String,
    physical_relation: String,
}

impl NavigationSource {
    pub(crate) async fn load(
        pool: &PgPool,
        table: &crate::catalog::shared::table_resolution::ResolvedTable,
    ) -> Result<Self, Status> {
        let id = table.table_definition_id;
        let source = crate::catalog::shared::table_source::TableSource {
            schema_id: table.schema_id,
            schema: table.schema_name.clone(),
            relation: table.table_name.clone(),
            storage: crate::catalog::shared::table_source::load_storage_by_table(pool, &[id])
                .await?
                .remove(&id),
            link_paths: None,
        };
        let physical_relation = source.physical_relation();
        let (read_sql, visibility, owned) = if source.has_retirement_columns() {
            let mut conn = pool.acquire().await.map_err(crate::error::internal)?;
            let view = super::RetirementView::load(&mut conn, id, &source).await?;
            (view.relation, "deleted = FALSE AND retired_at IS NULL", view.owned)
        } else {
            (source.read_sql(), "deleted = FALSE", false)
        };
        Ok(Self {
            table_definition_id: id,
            // Block totals only count local flags. An ancestor can change
            // visibility without any write to this table.
            direct: owned || source.navigation()
                == crate::catalog::module_tables::table_spec::NavigationPolicy::Direct,
            read_sql,
            visibility,
            physical_relation,
        })
    }

    pub(crate) fn physical_relation(&self) -> &str {
        &self.physical_relation
    }
}

pub async fn visible_total(db_pool: &PgPool, source: &NavigationSource) -> Result<u64, Status> {
    if source.direct {
        return Ok(super::direct_navigation::last(db_pool, &source.read_sql, source.visibility).await?.1);
    }
    let table_definition_id = source.table_definition_id;
    let total = sqlx::query_scalar!(
        r#"SELECT COALESCE(SUM(visible_count), 0)::BIGINT AS "total!"
           FROM public.table_navigation_blocks
           WHERE table_definition_id = $1 AND block_number = -1"#,
        table_definition_id,
    )
    .fetch_one(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Navigation total query failed: {error}")))?;
    u64::try_from(total).map_err(|_| crate::error::internal("Navigation total cannot be negative"))
}

pub async fn last_id_and_total(
    db_pool: &PgPool,
    source: &NavigationSource,
) -> Result<(Option<i64>, u64), Status> {
    if source.direct {
        return super::direct_navigation::last(db_pool, &source.read_sql, source.visibility).await;
    }
    let visibility = source.visibility;
    let (qualified_table, table_definition_id) = (&source.read_sql, source.table_definition_id);
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT candidate.id, totals.visible_count
           FROM (
               SELECT COALESCE(SUM(visible_count), 0)::BIGINT AS visible_count
               FROM public.table_navigation_blocks
               WHERE table_definition_id = $1 AND block_number = -1
           ) totals
           LEFT JOIN LATERAL (
               SELECT id FROM {qualified_table} visible_rows
               WHERE {visibility}
               ORDER BY id DESC LIMIT 1
           ) candidate ON TRUE"#,
    )))
    .bind(table_definition_id)
    .fetch_one(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Last-row navigation query failed: {error}"))
    })?;
    let total: i64 = row
        .try_get("visible_count")
        .map_err(|error| crate::error::internal(format!("Invalid navigation total: {error}")))?;
    Ok((
        row.try_get("id")
            .map_err(|error| crate::error::internal(format!("Invalid last row id: {error}")))?,
        u64::try_from(total)
            .map_err(|_| crate::error::internal("Navigation total cannot be negative"))?,
    ))
}

pub async fn adjacent_id_and_total(
    db_pool: &PgPool,
    source: &NavigationSource,
    anchor_id: i64,
    next: bool,
) -> Result<(Option<i64>, Option<i64>, u64), Status> {
    if source.direct {
        return super::direct_navigation::adjacent(db_pool, &source.read_sql, source.visibility, anchor_id, next).await;
    }
    let visibility = source.visibility;
    let (qualified_table, table_definition_id) = (&source.read_sql, source.table_definition_id);
    let comparison = if next { ">" } else { "<" };
    let order = if next { "ASC" } else { "DESC" };
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT candidate.id, last_row.last_id, totals.visible_count
           FROM (
               SELECT COALESCE(SUM(visible_count), 0)::BIGINT AS visible_count
               FROM public.table_navigation_blocks
               WHERE table_definition_id = $1 AND block_number = -1
           ) totals
           LEFT JOIN LATERAL (
               SELECT id AS last_id FROM {qualified_table} visible_rows
               WHERE {visibility}
               ORDER BY id DESC LIMIT 1
           ) last_row ON TRUE
           LEFT JOIN LATERAL (
               SELECT id FROM {qualified_table} visible_rows
               WHERE {visibility} AND id {comparison} $2
               ORDER BY id {order} LIMIT 1
           ) candidate ON TRUE"#,
    )))
    .bind(table_definition_id)
    .bind(anchor_id)
    .fetch_one(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Adjacent-row navigation query failed: {error}"))
    })?;
    let total: i64 = row
        .try_get("visible_count")
        .map_err(|error| crate::error::internal(format!("Invalid navigation total: {error}")))?;
    Ok((
        row.try_get("id")
            .map_err(|error| crate::error::internal(format!("Invalid adjacent row id: {error}")))?,
        row.try_get("last_id")
            .map_err(|error| crate::error::internal(format!("Invalid last row id: {error}")))?,
        u64::try_from(total)
            .map_err(|_| crate::error::internal("Navigation total cannot be negative"))?,
    ))
}

pub async fn id_at_position(
    db_pool: &PgPool,
    source: &NavigationSource,
    position: u64,
) -> Result<(i64, u64), Status> {
    if source.direct {
        return super::direct_navigation::at_position(db_pool, &source.read_sql, source.visibility, position).await;
    }
    let visibility = source.visibility;
    let (qualified_table, table_definition_id) = (&source.read_sql, source.table_definition_id);
    if position == 0 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-3519b9f4b88f",
        ));
    }
    let position = i64::try_from(position)
        .map_err(|_| crate::i18n::status(tonic::Code::OutOfRange, "server-c340124bf4a1"))?;
    let mut tx = db_pool.begin().await.map_err(crate::error::internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
    let block = sqlx::query!(
        r#"WITH block_counts AS (
               SELECT block_number, SUM(visible_count)::BIGINT AS visible_count
               FROM public.table_navigation_blocks
               WHERE table_definition_id = $1 AND block_number >= 0
               GROUP BY block_number
           ), ranked AS (
               SELECT block_number, visible_count,
                      SUM(visible_count) OVER (ORDER BY block_number) AS cumulative_count,
                      (SELECT COALESCE(SUM(visible_count), 0)::BIGINT
                       FROM public.table_navigation_blocks
                       WHERE table_definition_id = $1 AND block_number = -1) AS total_count
               FROM block_counts
           )
           SELECT block_number AS "block_number!",
                  (cumulative_count - visible_count)::BIGINT AS "preceding_count!",
                  total_count::BIGINT AS "total_count!"
           FROM ranked
           WHERE cumulative_count >= $2::BIGINT
           ORDER BY block_number
           LIMIT 1"#,
        table_definition_id,
        position,
    )
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Navigation block lookup failed: {error}")))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-a86e65ccba36"))?;
    let (block_number, preceding_count, total_count) =
        (block.block_number, block.preceding_count, block.total_count);
    let local_offset = position - preceding_count - 1;
    if !(0..NAVIGATION_BLOCK_SIZE).contains(&local_offset) {
        return Err(crate::error::internal(
            "Navigation block metadata is inconsistent",
        ));
    }
    let block_start = block_number
        .checked_mul(NAVIGATION_BLOCK_SIZE)
        .ok_or_else(|| crate::i18n::status(tonic::Code::OutOfRange, "server-0bb16a57592d"))?;
    let block_end = block_start
        .checked_add(NAVIGATION_BLOCK_SIZE)
        .ok_or_else(|| crate::i18n::status(tonic::Code::OutOfRange, "server-0bb16a57592d"))?;
    let id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT id FROM {qualified_table} visible_rows
           WHERE {visibility} AND id >= $1 AND id < $2
           ORDER BY id ASC OFFSET $3 LIMIT 1"#,
    )))
    .bind(block_start)
    .bind(block_end)
    .bind(local_offset)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Bounded position lookup failed: {error}")))?
    .ok_or_else(|| crate::error::internal("Navigation block metadata does not match table rows"))?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok((
        id,
        u64::try_from(total_count)
            .map_err(|_| crate::error::internal("Navigation total cannot be negative"))?,
    ))
}

pub async fn position_of_id(
    db_pool: &PgPool,
    source: &NavigationSource,
    id: i64,
) -> Result<(u64, u64), Status> {
    if id < 0 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-acc8e63d05d5",
        ));
    }
    if source.direct {
        return super::direct_navigation::position(db_pool, &source.read_sql, source.visibility, id).await;
    }
    let visibility = source.visibility;
    let (qualified_table, table_definition_id) = (&source.read_sql, source.table_definition_id);
    let block_number = id / NAVIGATION_BLOCK_SIZE;
    let block_start = block_number * NAVIGATION_BLOCK_SIZE;
    let mut tx = db_pool.begin().await.map_err(crate::error::internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
    let counts = sqlx::query!(
        r#"SELECT
               (SELECT COALESCE(SUM(visible_count), 0)::BIGINT
                FROM public.table_navigation_blocks
                WHERE table_definition_id = $1
                  AND block_number >= 0 AND block_number < $2) AS "preceding!",
               (SELECT COALESCE(SUM(visible_count), 0)::BIGINT
                FROM public.table_navigation_blocks
                WHERE table_definition_id = $1 AND block_number = -1) AS "total!""#,
        table_definition_id,
        block_number,
    )
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Navigation rank metadata failed: {error}")))?;
    let (preceding, total) = (counts.preceding, counts.total);
    let (local_rank, found) = sqlx::query_as::<_, (i64, bool)>(sqlx::AssertSqlSafe(format!(
        r#"SELECT COUNT(*)::BIGINT, COALESCE(BOOL_OR(id = $2), FALSE)
           FROM {qualified_table} visible_rows
           WHERE {visibility} AND id >= $1 AND id <= $2"#,
    )))
    .bind(block_start)
    .bind(id)
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Bounded navigation rank failed: {error}")))?;
    if !found || local_rank == 0 {
        return Err(crate::i18n::status(
            tonic::Code::NotFound,
            "server-b83a481cc78c",
        ));
    }
    tx.commit().await.map_err(crate::error::internal)?;
    Ok((
        u64::try_from(preceding + local_rank)
            .map_err(|_| crate::error::internal("Navigation position cannot be negative"))?,
        u64::try_from(total)
            .map_err(|_| crate::error::internal("Navigation total cannot be negative"))?,
    ))
}
