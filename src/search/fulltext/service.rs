//! Full-text search over a profile: the index ranks documents, and PostgreSQL
//! decides which of them are still valid and what each row is now.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use common::proto::kompress::search::SearchRequest;
use search::{
    Candidate, CandidateKey, CandidateValidator, IndexCache, IndexQuery, PageError, ProfileIndex,
    QueryRun, SearchError, VersionScope, relevance_group,
};
use sqlx::{AssertSqlSafe, PgPool, Row};
use tonic::Status;
use tracing::info;

use crate::catalog::shared::schema_qualifier::{qualify_table_name_for_data, quote_identifier};

use super::catalog::{
    ResolvedOrderColumn, order_clause, profile_exists, ranked_order_clause, resolve_constraints,
    resolve_link, resolve_order_column, visible_table_name,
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

        if !profile_exists(&self.pool, &normalized.profile_name).await? {
            return Err(Status::not_found(format!(
                "Profile '{}' was not found",
                normalized.profile_name
            )));
        }

        if let Some(table_name) = normalized.table_name.clone() {
            normalized.table_name = Some(
                visible_table_name(&self.pool, &normalized.profile_name, &table_name)
                    .await?
                    .ok_or_else(|| {
                        Status::not_found(format!(
                            "Table '{}' was not found in profile '{}'",
                            table_name, normalized.profile_name
                        ))
                    })?,
            );
        }

        if !normalized.has_input() {
            if normalized.version_scope != VersionScope::Current {
                return Err(Status::invalid_argument(
                    "searches for saved versions require text or a column constraint",
                ));
            }
            let Some(table_name) = normalized.table_name.as_deref() else {
                return Err(Status::invalid_argument(
                    "table_name is required when query is empty",
                ));
            };

            return fetch_ordered_rows(
                &self.pool,
                &normalized.profile_name,
                table_name,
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
            normalized.table_name.as_deref(),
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
        if visible_table_name(&self.pool, &request.profile_name, table_name.trim())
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
        if !profile_exists(&self.pool, &normalized.profile_name).await? {
            return Err(Status::not_found("Search table was not found"));
        }
        normalized.table_name =
            visible_table_name(&self.pool, &normalized.profile_name, &requested_table_name).await?;
        let table_name = normalized
            .table_name
            .as_deref()
            .ok_or_else(|| Status::not_found("Search table was not found"))?;
        let profile = self.profile_index(&normalized.profile_name)?;
        let constraints = resolve_constraints(
            &self.pool,
            &normalized.profile_name,
            Some(table_name),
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
                table_name: Some(table_name),
                version_scope: normalized.version_scope,
                allowed_ids: allowed_ids.as_ref(),
            })
            .and_then(|run| run.ranked_candidates())
            .map_err(index_status)?;
        let (current_rows, saved_versions) = split_candidates(candidates);
        count_validated_candidates(
            &self.pool,
            &normalized.profile_name,
            table_name,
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

async fn matching_current_ids(
    pool: &PgPool,
    profile: &ProfileIndex,
    profile_name: &str,
    table_name: &str,
    text: &str,
) -> Result<Vec<i64>, Status> {
    let candidates = profile
        .search(IndexQuery {
            free_query: text,
            table_name: Some(table_name),
            version_scope: VersionScope::Current,
            ..IndexQuery::default()
        })
        .and_then(|run| run.ranked_candidates())
        .map_err(index_status)?;
    let (current, _) = split_candidates(candidates);
    Ok(
        validated_current_ids(pool, profile_name, table_name, &current)
            .await?
            .into_iter()
            .collect(),
    )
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
        let child = visible_table_name(pool, &request.profile_name, &constraint.child_table)
            .await?
            .ok_or_else(|| Status::invalid_argument("Child table was not found"))?;
        let (column, target) =
            resolve_link(pool, &request.profile_name, &child, &constraint.link_column).await?;
        if target != table {
            return Err(Status::invalid_argument(
                "Child link must point at the searched table",
            ));
        }
        let ids = matching_current_ids(
            pool,
            profile,
            &request.profile_name,
            &child,
            &constraint.query,
        )
        .await?;
        let qualified = qualify_table_name_for_data(pool, &request.profile_name, &child).await?;
        let column = quote_identifier(&column);
        let ids = sqlx::query_scalar::<_, i64>(AssertSqlSafe(format!(
            "SELECT DISTINCT {column} FROM {qualified} \
             WHERE deleted = FALSE AND id = ANY($1) AND {column} IS NOT NULL"
        )))
        .bind(&ids)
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
    table_name: &str,
    current_rows: &[(i64, i64)],
    saved_versions: &[(i64, i64, i64)],
) -> Result<u64, Status> {
    let current_count = validated_current_ids(pool, profile_name, table_name, current_rows)
        .await?
        .len() as i64;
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
        .bind(table_name)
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

async fn validated_current_ids(
    pool: &PgPool,
    profile_name: &str,
    table_name: &str,
    current_rows: &[(i64, i64)],
) -> Result<HashSet<i64>, Status> {
    if current_rows.is_empty() {
        return Ok(HashSet::new());
    }
    let qualified_table = qualify_table_name_for_data(pool, profile_name, table_name).await?;
    let ids = current_rows.iter().map(|item| item.0).collect::<Vec<_>>();
    let revisions = current_rows.iter().map(|item| item.1).collect::<Vec<_>>();
    let ids = sqlx::query_scalar::<_, i64>(AssertSqlSafe(format!(
        "SELECT current_row.id FROM {qualified_table} current_row \
         JOIN UNNEST($1::BIGINT[], $2::BIGINT[]) AS candidate(id, row_revision) \
           ON candidate.id = current_row.id AND candidate.row_revision = current_row.row_revision \
         WHERE current_row.deleted = FALSE"
    )))
    .bind(&ids)
    .bind(&revisions)
    .fetch_all(pool)
    .await
    .map_err(|error| Status::internal(format!("Current search validation failed: {error}")))?;
    Ok(ids.into_iter().collect())
}

async fn fetch_ordered_rows(
    pool: &PgPool,
    profile_name: &str,
    table_name: &str,
    order: Option<&NormalizedSearchOrder>,
    limit: usize,
    offset: usize,
) -> Result<Vec<FoundRow>, Status> {
    let (resolved_order, direction) = match order {
        Some(order) => (
            resolve_order_column(pool, profile_name, table_name, &order.column).await?,
            order.direction,
        ),
        None => (ResolvedOrderColumn::Position, OrderDirection::Desc),
    };
    let qualified_table = qualify_table_name_for_data(pool, profile_name, table_name).await?;
    let sql = format!(
        "WITH positioned AS (\
            SELECT t.*, ROW_NUMBER() OVER (ORDER BY id ASC) AS picker_position \
            FROM {} t WHERE deleted = FALSE\
        ) \
        SELECT id, version, picker_position \
        FROM positioned ORDER BY {} LIMIT $1 OFFSET $2",
        qualified_table,
        order_clause(&resolved_order, direction),
    );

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
                table_name: table_name.to_string(),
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
}

impl CandidateValidator for DatabaseCandidates<'_> {
    type Error = Status;

    async fn valid_keys(&self, candidates: &[Candidate]) -> Result<HashSet<CandidateKey>, Status> {
        validate_search_candidates(self.pool, self.profile_name, candidates).await
    }
}

async fn validate_search_candidates(
    pool: &PgPool,
    profile_name: &str,
    candidates: &[Candidate],
) -> Result<HashSet<CandidateKey>, Status> {
    let mut valid_keys = HashSet::new();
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

    for (table_name, rows) in current_by_table {
        let qualified_table = qualify_table_name_for_data(pool, profile_name, table_name).await?;
        let ids = rows.iter().map(|item| item.0).collect::<Vec<_>>();
        let revisions = rows.iter().map(|item| item.1).collect::<Vec<_>>();
        let sql = format!(
            "SELECT candidate.id, candidate.row_revision \
             FROM UNNEST($1::BIGINT[], $2::BIGINT[]) \
                 AS candidate(id, row_revision) \
             JOIN {qualified_table} current_row \
               ON current_row.id = candidate.id \
              AND current_row.row_revision = candidate.row_revision \
             WHERE current_row.deleted = FALSE"
        );
        let valid_rows = sqlx::query(AssertSqlSafe(sql))
            .bind(&ids)
            .bind(&revisions)
            .fetch_all(pool)
            .await
            .map_err(|error| {
                Status::internal(format!(
                    "Current search candidate validation failed: {error}"
                ))
            })?;
        for row in valid_rows {
            let row_id: i64 = row.try_get("id").map_err(|error| {
                Status::internal(format!("Current search id read failed: {error}"))
            })?;
            let revision: i64 = row.try_get("row_revision").map_err(|error| {
                Status::internal(format!("Current search revision read failed: {error}"))
            })?;
            valid_keys.insert(CandidateKey::Current {
                table_name: table_name.to_string(),
                row_id,
                row_revision: revision,
            });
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
            valid_keys.insert(CandidateKey::SavedVersion {
                table_definition_id: definition_id,
                row_id,
                version,
            });
        }
    }

    Ok(valid_keys)
}

async fn run_search(
    pool: &PgPool,
    run: &QueryRun,
    profile_name: &str,
    table_filter: Option<&str>,
    limit: usize,
    offset: usize,
    order: Option<&NormalizedSearchOrder>,
) -> Result<Vec<FoundRow>, Status> {
    if let Some(order) = order {
        let candidates = run.ranked_candidates().map_err(index_status)?;
        if candidates.is_empty() {
            return Ok(Vec::new());
        }
        let table_name = table_filter.ok_or_else(|| {
            Status::invalid_argument("table_name is required when order is specified")
        })?;
        return fetch_ordered_candidate_rows(
            pool,
            profile_name,
            table_name,
            &candidates,
            order,
            limit,
            offset,
        )
        .await;
    }

    let validator = DatabaseCandidates { pool, profile_name };
    let candidates =
        run.valid_page(offset, limit, &validator)
            .await
            .map_err(|error| match error {
                PageError::Index(error) => index_status(error),
                PageError::Validator(status) => status,
            })?;
    if candidates.is_empty() {
        return Ok(Vec::new());
    }

    // A current row is found at the version it has now; it must still be the
    // revision the index matched, or it changed since and is left out.
    let mut rows_by_table: HashMap<String, Vec<(i64, i64)>> = HashMap::new();
    for candidate in &candidates {
        if candidate.saved_version.is_some() {
            continue;
        }
        rows_by_table
            .entry(candidate.table_name.clone())
            .or_default()
            .push((candidate.row_id, candidate.row_revision));
    }

    let mut current_versions: HashMap<(String, i64), i64> = HashMap::new();
    for (table_name, candidate_rows) in rows_by_table {
        let qualified_table = qualify_table_name_for_data(pool, profile_name, &table_name).await?;
        let ids = candidate_rows.iter().map(|item| item.0).collect::<Vec<_>>();
        let revisions = candidate_rows.iter().map(|item| item.1).collect::<Vec<_>>();
        let sql = format!(
            "SELECT current_row.id, current_row.version \
             FROM UNNEST($1::BIGINT[], $2::BIGINT[]) AS candidate(id, row_revision) \
             JOIN {qualified_table} current_row \
               ON current_row.id = candidate.id \
              AND current_row.row_revision = candidate.row_revision \
             WHERE current_row.deleted = FALSE"
        );
        let rows = sqlx::query(AssertSqlSafe(sql))
            .bind(&ids)
            .bind(&revisions)
            .fetch_all(pool)
            .await
            .map_err(|e| Status::internal(format!("Database query failed: {}", e)))?;
        for row in rows {
            let id: i64 = row
                .try_get("id")
                .map_err(|error| Status::internal(format!("Search id read failed: {error}")))?;
            let version: i64 = row.try_get("version").map_err(|error| {
                Status::internal(format!("Search version read failed: {error}"))
            })?;
            current_versions.insert((table_name.clone(), id), version);
        }
    }

    let found = candidates
        .into_iter()
        .filter_map(|candidate| {
            let (version, is_saved_version) = match candidate.saved_version {
                Some(saved) => (saved.version, true),
                None => (
                    *current_versions.get(&(candidate.table_name.clone(), candidate.row_id))?,
                    false,
                ),
            };
            Some(FoundRow {
                table_name: candidate.table_name,
                id: candidate.row_id,
                version,
                score: candidate.score,
                position: None,
                is_saved_version,
            })
        })
        .collect::<Vec<_>>();
    Ok(found)
}

async fn fetch_ordered_candidate_rows(
    pool: &PgPool,
    profile_name: &str,
    table_name: &str,
    candidates: &[Candidate],
    order: &NormalizedSearchOrder,
    limit: usize,
    offset: usize,
) -> Result<Vec<FoundRow>, Status> {
    let resolved_order =
        resolve_order_column(pool, profile_name, table_name, &order.column).await?;
    let qualified_table = qualify_table_name_for_data(pool, profile_name, table_name).await?;
    let sql = format!(
        "WITH positioned AS (\
            SELECT t.*, ROW_NUMBER() OVER (ORDER BY id ASC) AS picker_position \
            FROM {} t WHERE deleted = FALSE\
        ) \
        SELECT positioned.id, positioned.version, \
            picker_position, candidate_score \
        FROM positioned \
        JOIN UNNEST($1::BIGINT[], $2::BIGINT[], $3::REAL[], $4::INTEGER[]) \
            AS candidate(candidate_id, candidate_revision, candidate_score, candidate_group) \
            ON candidate_id = positioned.id \
           AND candidate_revision = positioned.row_revision \
        ORDER BY {} LIMIT $5 OFFSET $6",
        qualified_table,
        ranked_order_clause(&resolved_order, order.direction),
    );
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
                table_name: table_name.to_string(),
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
