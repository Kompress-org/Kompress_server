//! Full-text search over a profile: the index ranks documents, and PostgreSQL
//! decides which of them are still valid and what each row is now.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use common::alias::canonical_table_name;
use common::proto::kompress::search::SearchRequest;
use search::{
    Candidate, CandidateKey, CandidateValidator, IndexCache, IndexQuery, PageError, ProfileIndex,
    QueryRun, SearchError, ValidCandidate, VersionScope, relevance_group,
};
use sqlx::{AssertSqlSafe, PgPool, Row};
use tonic::Status;
use tracing::info;

use crate::catalog::shared::schema_qualifier::quote_identifier;

use super::catalog::{
    ResolvedOrderColumn, SearchedTable, profile_exists, resolve_constraints, resolve_link,
    resolve_order_column, searched_table, searched_tables,
};
use super::request::{
    NormalizedSearchOrder, NormalizedSearchRequest, OrderDirection, normalize_request,
};

const DEFAULT_RESULT_LIMIT: usize = 60;
const DEFAULT_LIST_LIMIT: usize = 5;

/// One row a search found, in result order. The search only decides which
/// rows match and how they rank; the server reads what each row contains.
#[derive(Debug, Clone, PartialEq)]
pub struct FoundRow {
    pub table_name: String,
    pub id: i64,
    /// The row version that matched: the current one, or a saved one.
    pub version: i64,
    pub score: f32,
    pub position: Option<u64>,
    pub is_saved_version: bool,
}

pub struct SearcherService {
    pool: PgPool,
    indexes: IndexCache,
}

impl SearcherService {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            indexes: IndexCache::new(),
        }
    }

    pub(super) fn replace_profile_index(
        &self,
        profile_name: &str,
        replace: impl FnOnce() -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        self.indexes.replace_profile_index(profile_name, replace)
    }

    /// The rows matching `request`, in result order.
    pub async fn find(&self, request: SearchRequest) -> Result<Vec<FoundRow>, Status> {
        let mut normalized = normalize_request(request)?;

        let table = match normalized.table_name.as_deref() {
            Some(table_name) => match searched_table(&self.pool, &normalized.profile_name, table_name).await? {
                Some(table) => Some(table),
                None => {
                    if !profile_exists(&self.pool, &normalized.profile_name).await? {
                        return Err(Status::not_found(format!(
                            "Profile '{}' was not found",
                            normalized.profile_name
                        )));
                    }
                    return Err(Status::not_found(format!(
                        "Table '{}' was not found in profile '{}'",
                        table_name, normalized.profile_name
                    )));
                }
            },
            None => {
                if !profile_exists(&self.pool, &normalized.profile_name).await? {
                    return Err(Status::not_found(format!(
                        "Profile '{}' was not found",
                        normalized.profile_name
                    )));
                }
                None
            }
        };
        normalized.table_name = table.as_ref().map(|table| table.name.clone());

        if !normalized.has_input() {
            if normalized.version_scope != VersionScope::Current {
                return Err(Status::invalid_argument(
                    "searches for saved versions require text or a column constraint",
                ));
            }
            let Some(table) = &table else {
                return Err(Status::invalid_argument(
                    "table_name is required when query is empty",
                ));
            };

            return fetch_ordered_rows(
                &self.pool,
                table,
                normalized.order.as_ref(),
                normalized.limit.unwrap_or(DEFAULT_LIST_LIMIT),
                normalized.offset,
            )
            .await;
        }

        let profile = self.profile_index(&normalized.profile_name)?;
        let resolved_must = resolve_constraints(
            &self.pool,
            &normalized.profile_name,
            normalized.table_name.as_deref(),
            &normalized.must,
        )
        .await?;

        let allowed_ids = related_allowed_ids(&self.pool, &profile, &normalized).await?;
        if allowed_ids.as_ref().is_some_and(HashSet::is_empty) {
            return Ok(Vec::new());
        }
        let run = profile
            .search(IndexQuery {
                free_query: &normalized.free_query,
                constraints: &resolved_must,
                table_name: normalized.table_name.as_deref(),
                version_scope: normalized.version_scope,
                allowed_ids: allowed_ids.as_ref(),
            })
            .map_err(index_status)?;
        let hits = run_search(
            &self.pool,
            &run,
            &normalized.profile_name,
            table.as_ref(),
            normalized.limit.unwrap_or(DEFAULT_RESULT_LIMIT),
            normalized.offset,
            normalized.order.as_ref(),
        )
        .await?;

        info!(
            "search: profile={} table={:?} free='{}' constraints={} hits={}",
            normalized.profile_name,
            normalized.table_name,
            normalized.free_query,
            resolved_must.len(),
            hits.len()
        );

        Ok(hits)
    }

    /// The tables child conditions search, so callers can check access to them.
    pub async fn related_tables(&self, request: &SearchRequest) -> Result<Vec<String>, Status> {
        if request.children.is_empty() {
            return Ok(Vec::new());
        }
        let Some(table_name) = request.table_name.as_deref() else {
            return Ok(Vec::new());
        };
        if searched_table(&self.pool, &request.profile_name, table_name.trim())
            .await?
            .is_none()
        {
            return Ok(Vec::new());
        }
        let mut tables = request
            .children
            .iter()
            .map(|constraint| constraint.child_table.trim().to_string())
            .collect::<Vec<_>>();
        tables.sort();
        tables.dedup();
        Ok(tables)
    }

    /// How many rows match `request` in its one table.
    pub async fn count(&self, request: SearchRequest) -> Result<u64, Status> {
        let mut normalized = normalize_request(request)?;
        let requested_table_name = normalized.table_name.clone().ok_or_else(|| {
            Status::invalid_argument("table_name is required when counting search results")
        })?;
        if !normalized.has_input() {
            return Err(Status::invalid_argument(
                "counting search results requires text or a column constraint",
            ));
        }
        let table = searched_table(&self.pool, &normalized.profile_name, &requested_table_name)
            .await?
            .ok_or_else(|| Status::not_found("Search table was not found"))?;
        normalized.table_name = Some(table.name.clone());
        let profile = self.profile_index(&normalized.profile_name)?;
        let constraints = resolve_constraints(
            &self.pool,
            &normalized.profile_name,
            Some(&table.name),
            &normalized.must,
        )
        .await?;
        let allowed_ids = related_allowed_ids(&self.pool, &profile, &normalized).await?;
        if allowed_ids.as_ref().is_some_and(HashSet::is_empty) {
            return Ok(0);
        }
        let candidates = profile
            .search(IndexQuery {
                free_query: &normalized.free_query,
                constraints: &constraints,
                table_name: Some(&table.name),
                version_scope: normalized.version_scope,
                allowed_ids: allowed_ids.as_ref(),
            })
            .and_then(|run| run.ranked_candidates())
            .map_err(index_status)?;
        let (current_rows, saved_versions) = split_candidates(candidates);
        count_validated_candidates(
            &self.pool,
            &normalized.profile_name,
            &table,
            &current_rows,
            &saved_versions,
        )
        .await
    }

    fn profile_index(&self, profile_name: &str) -> Result<Arc<ProfileIndex>, Status> {
        self.indexes
            .profile(profile_name)
            .map_err(index_status)?
            .ok_or_else(|| {
                Status::not_found(format!(
                    "No search index found for profile '{profile_name}'"
                ))
            })
    }
}

/// Requests the index cannot search are the caller's fault, everything else
/// is a failure of the index.
fn index_status(error: SearchError) -> Status {
    if error.is_invalid_query() {
        Status::invalid_argument(error.to_string())
    } else {
        Status::internal(error.to_string())
    }
}

fn intersect_allowed_ids(allowed: &mut Option<HashSet<i64>>, next: HashSet<i64>) {
    match allowed {
        Some(ids) => ids.retain(|id| next.contains(id)),
        None => *allowed = Some(next),
    }
}

/// Current rows as `(id, row_revision)` and saved versions as
/// `(table_definition_id, row_id, version)`, each sorted and without repeats.
fn split_candidates(
    candidates: impl IntoIterator<Item = Candidate>,
) -> (Vec<(i64, i64)>, Vec<(i64, i64, i64)>) {
    let mut current_rows = Vec::new();
    let mut saved_versions = Vec::new();
    for candidate in candidates {
        match candidate.saved_version {
            Some(saved) => {
                saved_versions.push((saved.table_definition_id, candidate.row_id, saved.version))
            }
            None => current_rows.push((candidate.row_id, candidate.row_revision)),
        }
    }
    current_rows.sort_unstable();
    current_rows.dedup();
    saved_versions.sort_unstable();
    saved_versions.dedup();
    (current_rows, saved_versions)
}

async fn related_allowed_ids(
    pool: &PgPool,
    profile: &ProfileIndex,
    request: &NormalizedSearchRequest,
) -> Result<Option<HashSet<i64>>, Status> {
    let mut allowed = None;
    let Some(table) = request.table_name.as_deref() else {
        return Ok(None);
    };
    for constraint in &request.children {
        let child = searched_table(pool, &request.profile_name, &constraint.child_table)
            .await?
            .ok_or_else(|| Status::invalid_argument("Child table was not found"))?;
        let (column, target) =
            resolve_link(pool, &request.profile_name, &child, &constraint.link_column).await?;
        if target != table {
            return Err(Status::invalid_argument(
                "Child link must point at the searched table",
            ));
        }
        let candidates = profile
            .search(IndexQuery {
                free_query: &constraint.query,
                table_name: Some(&child.name),
                version_scope: VersionScope::Current,
                ..IndexQuery::default()
            })
            .and_then(|run| run.ranked_candidates())
            .map_err(index_status)?;
        let (current_rows, _) = split_candidates(candidates);
        let (ids, revisions): (Vec<i64>, Vec<i64>) = current_rows.into_iter().unzip();
        let rows = child.rows_with(pool, &column).await?;
        let column = quote_identifier(&column);
        let ids = sqlx::query_scalar::<_, i64>(AssertSqlSafe(format!(
            "SELECT DISTINCT current_row.{column} FROM {rows} current_row \
             JOIN UNNEST($1::BIGINT[], $2::BIGINT[]) AS candidate(id, row_revision) \
               ON candidate.id = current_row.id AND candidate.row_revision = current_row.row_revision \
             WHERE current_row.deleted = FALSE AND current_row.{column} IS NOT NULL"
        )))
        .bind(&ids)
        .bind(&revisions)
        .fetch_all(pool)
        .await
        .map_err(|error| Status::internal(format!("Child search failed: {error}")))?;
        intersect_allowed_ids(&mut allowed, ids.into_iter().collect());
    }
    Ok(allowed)
}

async fn count_validated_candidates(
    pool: &PgPool,
    profile_name: &str,
    table: &SearchedTable,
    current_rows: &[(i64, i64)],
    saved_versions: &[(i64, i64, i64)],
) -> Result<u64, Status> {
    let current_count = if current_rows.is_empty() {
        0
    } else {
        let ids = current_rows.iter().map(|item| item.0).collect::<Vec<_>>();
        let revisions = current_rows.iter().map(|item| item.1).collect::<Vec<_>>();
        sqlx::query_scalar::<_, i64>(AssertSqlSafe(format!(
            "SELECT COUNT(*) FROM {rows} current_row \
             JOIN UNNEST($1::BIGINT[], $2::BIGINT[]) AS candidate(id, row_revision) \
               ON candidate.id = current_row.id AND candidate.row_revision = current_row.row_revision \
             WHERE current_row.deleted = FALSE",
            rows = table.rows,
        )))
        .bind(&ids)
        .bind(&revisions)
        .fetch_one(pool)
        .await
        .map_err(|error| {
            Status::internal(format!("Current search count validation failed: {error}"))
        })?
    };
    let saved_version_count = if saved_versions.is_empty() {
        0
    } else {
        let definition_ids = saved_versions.iter().map(|item| item.0).collect::<Vec<_>>();
        let row_ids = saved_versions.iter().map(|item| item.1).collect::<Vec<_>>();
        let versions = saved_versions.iter().map(|item| item.2).collect::<Vec<_>>();
        sqlx::query_scalar::<_, i64>(
            r#"SELECT COUNT(*)
               FROM UNNEST($1::BIGINT[], $2::BIGINT[], $3::BIGINT[])
                    AS requested(table_definition_id, source_row_id, version_number)
               JOIN table_row_versions version
                 ON version.table_definition_id = requested.table_definition_id
                AND version.source_row_id = requested.source_row_id
                AND version.version_number = requested.version_number
               JOIN active_table_definitions definition ON definition.id = version.table_definition_id
               JOIN schemas owner ON owner.id = definition.schema_id
               WHERE definition.table_name = $4
                 AND (owner.name = $5 OR definition.is_global = TRUE)"#,
        )
        .bind(&definition_ids)
        .bind(&row_ids)
        .bind(&versions)
        .bind(&table.name)
        .bind(profile_name)
        .fetch_one(pool)
        .await
        .map_err(|error| {
            Status::internal(format!(
                "Saved-version search count validation failed: {error}"
            ))
        })?
    };
    u64::try_from(current_count.saturating_add(saved_version_count))
        .map_err(|_| Status::internal("Search count was negative"))
}

async fn ordered_rows(
    pool: &PgPool,
    table: &SearchedTable,
    order: &ResolvedOrderColumn,
) -> Result<String, Status> {
    match order {
        ResolvedOrderColumn::Position => Ok(table.rows.clone()),
        ResolvedOrderColumn::Column(column) => table.rows_with(pool, column).await,
    }
}

async fn fetch_ordered_rows(
    pool: &PgPool,
    table: &SearchedTable,
    order: Option<&NormalizedSearchOrder>,
    limit: usize,
    offset: usize,
) -> Result<Vec<FoundRow>, Status> {
    let (resolved_order, direction) = match order {
        Some(order) => (
            resolve_order_column(pool, table, &order.column).await?,
            order.direction,
        ),
        None => (ResolvedOrderColumn::Position, OrderDirection::Desc),
    };
    if matches!(resolved_order, ResolvedOrderColumn::Position) && direction == OrderDirection::Asc {
        let sql = format!(
            "SELECT id, version FROM {} t WHERE deleted = FALSE ORDER BY id ASC LIMIT $1 OFFSET $2",
            table.rows,
        );
        let rows = sqlx::query(AssertSqlSafe(sql))
            .bind(limit as i64)
            .bind(offset as i64)
            .fetch_all(pool)
            .await
            .map_err(|e| Status::internal(format!("DB query for default results failed: {}", e)))?;
        return rows
            .into_iter()
            .enumerate()
            .map(|(index, row)| -> Result<FoundRow, Status> {
                let id: i64 = row
                    .try_get("id")
                    .map_err(|error| Status::internal(format!("Search id read failed: {}", error)))?;
                let version: i64 = row.try_get("version").map_err(|error| {
                    Status::internal(format!("Search version read failed: {}", error))
                })?;
                Ok(FoundRow {
                    table_name: table.name.clone(),
                    id,
                    version,
                    score: 0.0,
                    position: Some((offset + index + 1) as u64),
                    is_saved_version: false,
                })
            })
            .collect();
    }

    let sql = match &resolved_order {
        ResolvedOrderColumn::Position => format!(
            "WITH page AS (\
                SELECT id, version, ROW_NUMBER() OVER (ORDER BY id DESC) AS page_rank \
                FROM {} t WHERE deleted = FALSE \
                ORDER BY id DESC LIMIT $1 OFFSET $2\
            ), total AS (\
                SELECT COUNT(*)::BIGINT AS total_count FROM {} t WHERE deleted = FALSE\
            ) \
            SELECT page.id, page.version, \
                (total.total_count - $2::BIGINT - page.page_rank + 1) AS picker_position \
            FROM page CROSS JOIN total \
            ORDER BY page.page_rank ASC",
            table.rows, table.rows,
        ),
        ResolvedOrderColumn::Column(column) => {
            let rows = ordered_rows(pool, table, &resolved_order).await?;
            let quoted_column = quote_identifier(column);
            let dir = direction.sql();
            format!(
                "WITH page AS (\
                    SELECT t.id, t.version, t.{quoted_column} AS __sort_key \
                    FROM {rows} t WHERE t.deleted = FALSE \
                    ORDER BY t.{quoted_column} {dir} NULLS LAST, t.id ASC \
                    LIMIT $1 OFFSET $2\
                ), ranked AS (\
                    SELECT visible_rows.id, \
                           ROW_NUMBER() OVER (ORDER BY visible_rows.id ASC) AS picker_position \
                    FROM {base_rows} visible_rows \
                    WHERE visible_rows.deleted = FALSE \
                      AND visible_rows.id <= (SELECT MAX(id) FROM page)\
                ) \
                SELECT page.id, page.version, ranked.picker_position \
                FROM page \
                JOIN ranked ON ranked.id = page.id \
                ORDER BY page.__sort_key {dir} NULLS LAST, page.id ASC",
                base_rows = table.rows,
            )
        }
    };

    let rows = sqlx::query(AssertSqlSafe(sql))
        .bind(limit as i64)
        .bind(offset as i64)
        .fetch_all(pool)
        .await
        .map_err(|e| Status::internal(format!("DB query for default results failed: {}", e)))?;

    rows.into_iter()
        .map(|row| -> Result<FoundRow, Status> {
            let id: i64 = row
                .try_get("id")
                .map_err(|error| Status::internal(format!("Search id read failed: {}", error)))?;
            let version: i64 = row.try_get("version").map_err(|error| {
                Status::internal(format!("Search version read failed: {}", error))
            })?;
            let position: i64 = row.try_get("picker_position").map_err(|error| {
                Status::internal(format!("Search position read failed: {}", error))
            })?;
            Ok(FoundRow {
                table_name: table.name.clone(),
                id,
                version,
                score: 0.0,
                position: u64::try_from(position).ok(),
                is_saved_version: false,
            })
        })
        .collect()
}

/// Validates candidates against the profile's tables in PostgreSQL.
struct DatabaseCandidates<'a> {
    pool: &'a PgPool,
    profile_name: &'a str,
    /// The one table the search covers, or `None` for the whole profile.
    table: Option<&'a SearchedTable>,
}

impl CandidateValidator for DatabaseCandidates<'_> {
    type Error = Status;

    async fn valid_versions(
        &self,
        candidates: &[Candidate],
    ) -> Result<HashMap<CandidateKey, i64>, Status> {
        validate_search_candidates(self.pool, self.profile_name, self.table, candidates).await
    }
}

async fn validate_search_candidates(
    pool: &PgPool,
    profile_name: &str,
    table: Option<&SearchedTable>,
    candidates: &[Candidate],
) -> Result<HashMap<CandidateKey, i64>, Status> {
    let mut valid = HashMap::with_capacity(candidates.len());
    let mut current_by_table: HashMap<&str, Vec<(i64, i64)>> = HashMap::new();
    let mut saved_versions_by_table: HashMap<&str, Vec<(i64, i64, i64)>> = HashMap::new();

    for candidate in candidates {
        if let Some(saved_version) = candidate.saved_version {
            saved_versions_by_table
                .entry(&candidate.table_name)
                .or_default()
                .push((
                    saved_version.table_definition_id,
                    candidate.row_id,
                    saved_version.version,
                ));
        } else {
            current_by_table
                .entry(&candidate.table_name)
                .or_default()
                .push((candidate.row_id, candidate.row_revision));
        }
    }

    let tables = if table.is_some() || current_by_table.is_empty() {
        HashMap::new()
    } else {
        let table_names = current_by_table.keys().copied().collect::<Vec<_>>();
        searched_tables(pool, profile_name, &table_names).await?
    };
    for (table_name, rows) in current_by_table {
        // A table deleted since it was indexed has no valid rows left.
        let Some(table) = table.or_else(|| tables.get(&canonical_table_name(table_name))) else {
            continue;
        };
        let ids = rows.iter().map(|item| item.0).collect::<Vec<_>>();
        let revisions = rows.iter().map(|item| item.1).collect::<Vec<_>>();
        let sql = format!(
            "SELECT current_row.id, current_row.row_revision, current_row.version \
             FROM UNNEST($1::BIGINT[], $2::BIGINT[]) \
                 AS candidate(id, row_revision) \
             JOIN {} current_row \
               ON current_row.id = candidate.id \
              AND current_row.row_revision = candidate.row_revision \
             WHERE current_row.deleted = FALSE",
            table.rows,
        );
        let valid_rows = sqlx::query_as::<_, (i64, i64, i64)>(AssertSqlSafe(sql))
            .bind(&ids)
            .bind(&revisions)
            .fetch_all(pool)
            .await
            .map_err(|error| {
                Status::internal(format!(
                    "Current search candidate validation failed: {error}"
                ))
            })?;
        for (row_id, row_revision, version) in valid_rows {
            valid.insert(
                CandidateKey::Current {
                    table_name: table_name.to_string(),
                    row_id,
                    row_revision,
                },
                version,
            );
        }
    }

    for (table_name, saved_versions) in saved_versions_by_table {
        let definition_ids = saved_versions.iter().map(|item| item.0).collect::<Vec<_>>();
        let row_ids = saved_versions.iter().map(|item| item.1).collect::<Vec<_>>();
        let versions = saved_versions.iter().map(|item| item.2).collect::<Vec<_>>();
        let rows = sqlx::query(
            r#"SELECT version.table_definition_id, version.source_row_id,
                      version.version_number
               FROM UNNEST($1::BIGINT[], $2::BIGINT[], $3::BIGINT[])
                    AS requested(table_definition_id, source_row_id, version_number)
               JOIN table_row_versions version
                 ON version.table_definition_id = requested.table_definition_id
                AND version.source_row_id = requested.source_row_id
                AND version.version_number = requested.version_number
               JOIN active_table_definitions definition ON definition.id = version.table_definition_id
               JOIN schemas owner ON owner.id = definition.schema_id
               WHERE definition.table_name = $4
                 AND (owner.name = $5 OR definition.is_global = TRUE)"#,
        )
        .bind(&definition_ids)
        .bind(&row_ids)
        .bind(&versions)
        .bind(table_name)
        .bind(profile_name)
        .fetch_all(pool)
        .await
        .map_err(|error| {
            Status::internal(format!(
                "Saved-version search candidate validation failed: {error}"
            ))
        })?;
        for row in rows {
            let definition_id: i64 = row.try_get("table_definition_id").map_err(|error| {
                Status::internal(format!("Saved-version table id read failed: {error}"))
            })?;
            let row_id: i64 = row.try_get("source_row_id").map_err(|error| {
                Status::internal(format!("Saved-version row id read failed: {error}"))
            })?;
            let version: i64 = row.try_get("version_number").map_err(|error| {
                Status::internal(format!("Saved version number read failed: {error}"))
            })?;
            valid.insert(
                CandidateKey::SavedVersion {
                    table_definition_id: definition_id,
                    row_id,
                    version,
                },
                version,
            );
        }
    }

    Ok(valid)
}

async fn run_search(
    pool: &PgPool,
    run: &QueryRun,
    profile_name: &str,
    table: Option<&SearchedTable>,
    limit: usize,
    offset: usize,
    order: Option<&NormalizedSearchOrder>,
) -> Result<Vec<FoundRow>, Status> {
    if let Some(order) = order {
        let candidates = run.ranked_candidates().map_err(index_status)?;
        if candidates.is_empty() {
            return Ok(Vec::new());
        }
        let table = table.ok_or_else(|| {
            Status::invalid_argument("table_name is required when order is specified")
        })?;
        return fetch_ordered_candidate_rows(pool, table, &candidates, order, limit, offset).await;
    }

    let validator = DatabaseCandidates {
        pool,
        profile_name,
        table,
    };
    let page = run
        .valid_page(offset, limit, &validator)
        .await
        .map_err(|error| match error {
            PageError::Index(error) => index_status(error),
            PageError::Validator(status) => status,
        })?;
    Ok(page
        .into_iter()
        .map(|ValidCandidate { candidate, version }| FoundRow {
            table_name: candidate.table_name,
            id: candidate.row_id,
            version,
            score: candidate.score,
            position: None,
            is_saved_version: candidate.saved_version.is_some(),
        })
        .collect())
}

async fn fetch_ordered_candidate_rows(
    pool: &PgPool,
    table: &SearchedTable,
    candidates: &[Candidate],
    order: &NormalizedSearchOrder,
    limit: usize,
    offset: usize,
) -> Result<Vec<FoundRow>, Status> {
    let resolved_order = resolve_order_column(pool, table, &order.column).await?;
    let dir = order.direction.sql();
    let sql = match &resolved_order {
        ResolvedOrderColumn::Position => format!(
            "WITH page AS (\
                SELECT t.id, t.version, candidate.candidate_score, candidate.candidate_group \
                FROM UNNEST($1::BIGINT[], $2::BIGINT[], $3::REAL[], $4::INTEGER[]) \
                    AS candidate(candidate_id, candidate_revision, candidate_score, candidate_group) \
                JOIN {base_rows} t \
                  ON t.id = candidate.candidate_id \
                 AND t.row_revision = candidate.candidate_revision \
                WHERE t.deleted = FALSE \
                ORDER BY candidate.candidate_group DESC, t.id {dir} \
                LIMIT $5 OFFSET $6\
            ), ranked AS (\
                SELECT visible_rows.id, \
                       ROW_NUMBER() OVER (ORDER BY visible_rows.id ASC) AS picker_position \
                FROM {base_rows} visible_rows \
                WHERE visible_rows.deleted = FALSE \
                  AND visible_rows.id <= (SELECT MAX(id) FROM page)\
            ) \
            SELECT page.id, page.version, ranked.picker_position, page.candidate_score \
            FROM page \
            JOIN ranked ON ranked.id = page.id \
            ORDER BY page.candidate_group DESC, page.id {dir}",
            base_rows = table.rows,
        ),
        ResolvedOrderColumn::Column(column) => {
            let rows = ordered_rows(pool, table, &resolved_order).await?;
            let quoted_column = quote_identifier(column);
            format!(
                "WITH page AS (\
                    SELECT t.id, t.version, t.{quoted_column} AS __sort_key, \
                           candidate.candidate_score, candidate.candidate_group \
                    FROM UNNEST($1::BIGINT[], $2::BIGINT[], $3::REAL[], $4::INTEGER[]) \
                        AS candidate(candidate_id, candidate_revision, candidate_score, candidate_group) \
                    JOIN {rows} t \
                      ON t.id = candidate.candidate_id \
                     AND t.row_revision = candidate.candidate_revision \
                    WHERE t.deleted = FALSE \
                    ORDER BY candidate.candidate_group DESC, t.{quoted_column} {dir} NULLS LAST, t.id ASC \
                    LIMIT $5 OFFSET $6\
                ), ranked AS (\
                    SELECT visible_rows.id, \
                           ROW_NUMBER() OVER (ORDER BY visible_rows.id ASC) AS picker_position \
                    FROM {base_rows} visible_rows \
                    WHERE visible_rows.deleted = FALSE \
                      AND visible_rows.id <= (SELECT MAX(id) FROM page)\
                ) \
                SELECT page.id, page.version, ranked.picker_position, page.candidate_score \
                FROM page \
                JOIN ranked ON ranked.id = page.id \
                ORDER BY page.candidate_group DESC, page.__sort_key {dir} NULLS LAST, page.id ASC",
                base_rows = table.rows,
            )
        }
    };
    let ids = candidates
        .iter()
        .map(|candidate| candidate.row_id)
        .collect::<Vec<_>>();
    let scores = candidates
        .iter()
        .map(|candidate| candidate.score)
        .collect::<Vec<_>>();
    let revisions = candidates
        .iter()
        .map(|candidate| candidate.row_revision)
        .collect::<Vec<_>>();
    let best_score = scores
        .iter()
        .copied()
        .max_by(f32::total_cmp)
        .unwrap_or_default();
    let groups = scores
        .iter()
        .map(|score| relevance_group(*score, best_score))
        .collect::<Vec<_>>();
    let rows = sqlx::query(AssertSqlSafe(sql))
        .bind(&ids)
        .bind(&revisions)
        .bind(&scores)
        .bind(&groups)
        .bind(limit as i64)
        .bind(offset as i64)
        .fetch_all(pool)
        .await
        .map_err(|e| Status::internal(format!("Ordered search query failed: {}", e)))?;

    rows.into_iter()
        .map(|row| -> Result<FoundRow, Status> {
            let id: i64 = row
                .try_get("id")
                .map_err(|error| Status::internal(format!("Search id read failed: {}", error)))?;
            let version: i64 = row.try_get("version").map_err(|error| {
                Status::internal(format!("Search version read failed: {}", error))
            })?;
            let position: i64 = row.try_get("picker_position").map_err(|error| {
                Status::internal(format!("Search position read failed: {}", error))
            })?;
            let score: f32 = row.try_get("candidate_score").map_err(|error| {
                Status::internal(format!("Search score read failed: {}", error))
            })?;
            Ok(FoundRow {
                table_name: table.name.clone(),
                id,
                version,
                score,
                position: u64::try_from(position).ok(),
                is_saved_version: false,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use search::SavedVersion;

    #[test]
    fn related_constraints_intersect_independent_row_sets() {
        let mut allowed = None;
        intersect_allowed_ids(&mut allowed, HashSet::from([1, 2, 3]));
        intersect_allowed_ids(&mut allowed, HashSet::from([2, 3, 4]));
        assert_eq!(allowed, Some(HashSet::from([2, 3])));
        intersect_allowed_ids(&mut allowed, HashSet::from([5]));
        assert_eq!(allowed, Some(HashSet::new()));
        intersect_allowed_ids(&mut allowed, HashSet::from([2]));
        assert_eq!(allowed, Some(HashSet::new()));
    }

    #[test]
    fn counted_candidates_split_by_kind_without_repeats() {
        let candidate = |row_id, row_revision, saved_version| Candidate {
            score: 1.0,
            table_name: "invoices".to_string(),
            row_id,
            row_revision,
            saved_version,
        };
        let saved = Some(SavedVersion {
            table_definition_id: 7,
            version: 2,
        });
        let (current, saved_versions) = split_candidates([
            candidate(2, 5, None),
            candidate(1, 3, None),
            candidate(2, 5, None),
            candidate(1, 3, saved),
            candidate(1, 3, saved),
        ]);

        assert_eq!(current, vec![(1, 3), (2, 5)]);
        assert_eq!(saved_versions, vec![(7, 1, 2)]);
    }

    #[test]
    fn invalid_queries_are_invalid_arguments() {
        assert_eq!(
            index_status(SearchError::NoFuzzyTokens).code(),
            tonic::Code::InvalidArgument
        );
        assert_eq!(
            index_status(SearchError::Poisoned("Profile index cache")).code(),
            tonic::Code::Internal
        );
    }
}
