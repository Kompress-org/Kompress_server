// src/search/fulltext/grpc.rs
//
// The full-text index is built once per profile and shared by every caller, so
// permissions cannot be pushed down into the query the way analytics narrows
// its catalog. Instead the search runs, and its hits are filtered against the
// caller's read grants before anything leaves the server.
//
// A hit count is itself information, so filtering happens on the hits and not
// merely on their contents.

use std::collections::HashMap;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use common::proto::kompress::search::{
    SearchCountResponse, SearchRequest, SearchResponse, search_response::Hit,
    searcher_server::Searcher,
};
use search::{FoundRow, SearcherService};
use sqlx::PgPool;
use tonic::{Request, Response, Status};

use crate::auth::rbac;
use crate::column_types::temporal::InstantText;
use crate::tables_data::operations::get_table_data::{Labelled, LinkLabels, display_value};

pub struct AuthorizedSearchService {
    inner: Arc<SearcherService>,
    db_pool: crate::db::DatabaseContext,
    search_ready: Arc<AtomicBool>,
}

impl AuthorizedSearchService {
    pub fn new(db_pool: PgPool) -> Self {
        Self {
            inner: Arc::new(SearcherService::new(db_pool.clone())),
            db_pool: crate::db::DatabaseContext::uncached(db_pool),
            search_ready: Arc::new(AtomicBool::new(true)),
        }
    }

    pub fn with_readiness(
        db_pool: crate::db::DatabaseContext,
        search_ready: Arc<AtomicBool>,
        inner: Arc<SearcherService>,
    ) -> Self {
        Self {
            inner,
            db_pool,
            search_ready,
        }
    }

    fn require_ready(&self) -> Result<(), Status> {
        if self.search_ready.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(crate::error::unavailable(
                "Full-text search index is still initializing",
            ))
        }
    }
}

/// The search only finds rows; what a hit contains is read here like any
/// other row read, so values have their one spelling (money padded to its
/// currency) and option aliases, account paths and hidden columns apply.
async fn read_hits(
    db_pool: &crate::db::DatabaseContext,
    profile_name: &str,
    found: Vec<FoundRow>,
) -> Result<Vec<Hit>, Status> {
    let read_plans = crate::catalog::shared::read_plan_cache::read(db_pool).await;
    let selected_modules = crate::capabilities::for_profile(db_pool, profile_name).await?;
    let mut requested: HashMap<&str, Vec<(i64, i64)>> = HashMap::new();
    for row in &found {
        requested
            .entry(&row.table_name)
            .or_default()
            .push(read_key(row));
    }
    let mut tables = HashMap::new();
    for (table_name, rows) in requested {
        let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
            db_pool,
            profile_name,
            table_name,
        )
        .await?;
        let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(
            db_pool,
            resolved.table_definition_id,
            &[],
        )
        .await
        .map_err(crate::error::internal)?;
        let projections = selected_modules
            .public_projections(
                db_pool,
                &crate::capabilities::PublicProjectionContext {
                    profile_name,
                    table_name: &resolved.table_name,
                    physical_to_display:
                        &crate::catalog::shared::column_mapping::physical_to_display_map(
                            &mappings,
                        ),
                },
            )
            .await?;
        let bindings = crate::capabilities::registry()
            .load_value_bindings(db_pool, resolved.table_definition_id)
            .await?;
        let table_definition_id = resolved.table_definition_id;
        let plan = read_plans
            .load(table_definition_id, || {
                crate::tables_data::operations::get_table_data::load_table_read_plan(db_pool, resolved)
            })
            .await?;
        let mut loaded = crate::tables_data::operations::get_table_data::load_link_rows_batch(
            db_pool, profile_name, &plan, &rows, InstantText::Canonical, true,
        )
        .await?;
        // Live search hits exclude deleted and retired rows; saved versions stay searchable.
        loaded.retain(|&(_, version), row| {
            version != 0 || (!row.current_deleted && !row.current_retired)
        });
        let labels = LinkLabels {
            db_pool,
            read_plans: &read_plans,
            profile_name,
            instants: InstantText::Canonical,
        };
        let names = labels.of_versions(&plan, &loaded, Labelled::Display).await?;
        let current_ids: Vec<i64> = rows
            .iter()
            .filter_map(|&(id, version)| (version == 0).then_some(id))
            .collect();
        let mut connection = db_pool.acquire().await.map_err(crate::error::internal)?;
        let overrides = crate::tables_data::operations::value_overrides::warnings_for_rows(
            &mut connection,
            table_definition_id,
            &current_ids,
        )
        .await?;
        let rows = loaded.into_iter().map(|(key, row)| (key, row.saved)).collect::<HashMap<_, _>>();
        tables.insert(table_name.to_string(), (rows, names, projections, bindings, overrides));
    }

    let mut hits = Vec::with_capacity(found.len());
    for row in found {
        // A row changed or deleted since it was found has nothing to show.
        let Some((rows, names, projections, bindings, overrides)) = tables.get(&row.table_name) else {
            continue;
        };
        let Some(read) = rows.get(&read_key(&row)) else {
            continue;
        };
        let names = &names[&read_key(&row)];
        let mut content = read
            .data
            .iter()
            .map(|(name, value)| (name.clone(), serde_json::Value::String(value.clone())))
            .collect::<serde_json::Map<_, _>>();
        let fallback = bindings
            .expose_search_output(db_pool, profile_name, &mut content)
            .await?;
        let mut row_display_columns = projections.row_display_columns(&read.row_display_columns);
        if row_display_columns.is_empty() {
            row_display_columns.extend(fallback);
        }
        // Hidden columns are already gone from the content.
        row_display_columns.retain(|column| content.contains_key(column));
        let row_display_values = row_display_columns
            .iter()
            .map(|column| {
                let value = content
                    .get(column)
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default();
                display_value(names, column, value)
            })
            .collect();
        let value_overrides = if row.is_saved_version {
            Vec::new()
        } else {
            overrides
                .get(&row.id)
                .map(|warnings| {
                    warnings
                        .iter()
                        .filter(|warning| content.contains_key(&warning.column))
                        .cloned()
                        .collect()
                })
                .unwrap_or_default()
        };
        let mut field_states = read.field_states.clone();
        field_states.retain(|column, _| content.contains_key(column));
        hits.push(Hit {
            id: row.id,
            score: row.score,
            content_json: serde_json::Value::Object(content).to_string(),
            table_name: row.table_name,
            row_display_values,
            row_display_columns,
            position: row.position,
            version_number: row.version,
            is_saved_version: row.is_saved_version,
            value_overrides,
            field_states,
        });
    }
    Ok(hits)
}

/// Current hits read the live row (version 0), so LOOKUP values follow their
/// targets; saved-version hits read the version that matched.
fn read_key(row: &FoundRow) -> (i64, i64) {
    (row.id, if row.is_saved_version { row.version } else { 0 })
}

async fn resolve_option_alias_constraints(
    db_pool: &PgPool,
    request: &mut SearchRequest,
) -> Result<(), Status> {
    let Some(table_name) = request.table_name.as_deref() else {
        return Ok(());
    };
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        db_pool,
        &request.profile_name,
        table_name,
    )
    .await?;
    let aliases = crate::catalog::shared::option_aliases::load_output_aliases(
        db_pool,
        resolved.table_definition_id,
    )
    .await?;
    if request.version_scope != common::proto::kompress::search::SearchVersionScope::SavedVersions as i32
        && (request.order.is_some() || !request.must.is_empty())
    {
        let mut connection = db_pool.acquire().await.map_err(crate::error::internal)?;
        let unavailable = crate::table_script::live::unavailable_columns(
            &mut connection, resolved.table_definition_id,
        ).await?;
        for column in request.order.iter().map(|order| &order.column).chain(request.must.iter().map(|filter| &filter.column)) {
            let name = common::alias::canonical_alias(column);
            if let Some(issue) = unavailable.iter().find(|field| !field.waits() && common::alias::canonical_alias(&field.alias) == name) {
                return Err(Status::failed_precondition(issue.message()));
            }
        }
    }
    for constraint in &mut request.must {
        constraint.query = crate::catalog::shared::option_aliases::resolve_public_output_alias(
            &constraint.column,
            &constraint.query,
            &aliases,
        )?;
    }
    Ok(())
}

impl AuthorizedSearchService {
    /// Linked and child conditions search other tables, so each of them must be readable too;
    /// otherwise their matches would reveal rows the caller may not see.
    async fn authorize_related_tables(&self, request: &Request<SearchRequest>) -> Result<(), Status> {
        let profile_name = &request.get_ref().profile_name;
        for table_name in self.inner.related_tables(request.get_ref()).await? {
            rbac::authorize_table(&self.db_pool, request, profile_name, &table_name, rbac::action::READ).await?;
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl Searcher for AuthorizedSearchService {
    async fn search(
        &self,
        mut request: Request<SearchRequest>,
    ) -> Result<Response<SearchResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let profile_name = request.get_ref().profile_name.clone();

        // A search naming one table is refused outright when that table is out
        // of reach: there is nothing to filter and a silent empty result would
        // be misleading.
        if let Some(table_name) = request.get_ref().table_name.clone() {
            rbac::authorize_table(
                &self.db_pool,
                &request,
                &profile_name,
                &table_name,
                rbac::action::READ,
            )
            .await?;
            self.authorize_related_tables(&request).await?;
            resolve_option_alias_constraints(&self.db_pool, request.get_mut()).await?;
            if !request.get_ref().free_query.is_empty() || !request.get_ref().must.is_empty()
                || !request.get_ref().linked.is_empty() || !request.get_ref().children.is_empty()
            {
                self.require_ready()?;
            }
            let found = self
                .inner
                .find(request.into_inner())
                .await
                .map_err(|error| crate::error::from_error(&error))?;
            let hits = read_hits(&self.db_pool, &profile_name, found).await?;
            return Ok(Response::new(SearchResponse { hits }));
        }

        self.require_ready()?;
        let found = self
            .inner
            .find(request.into_inner())
            .await
            .map_err(|error| crate::error::from_error(&error))?;

        let mut decisions: HashMap<String, bool> = HashMap::new();
        let mut visible = Vec::with_capacity(found.len());
        for hit in found {
            // A failure here must surface, not read as "not permitted": a
            // database outage would otherwise look to the caller like an
            // ordinary empty result.
            let readable = match decisions.get(&hit.table_name) {
                Some(readable) => *readable,
                None => {
                    let readable =
                        rbac::may_read_table(&self.db_pool, &role, &profile_name, &hit.table_name)
                            .await?;
                    decisions.insert(hit.table_name.clone(), readable);
                    readable
                }
            };
            if readable {
                visible.push(hit);
            }
        }
        let hits = read_hits(&self.db_pool, &profile_name, visible).await?;

        Ok(Response::new(SearchResponse { hits }))
    }

    async fn get_filtered_row(
        &self,
        request: Request<SearchRequest>,
    ) -> Result<Response<common::proto::kompress::tables_data::GetTableDataResponse>, Status> {
        use common::proto::kompress::tables_data::{
            GetTableDataRequest, RowNavigation, RowNavigationMode,
        };

        let (metadata, extensions, mut query) = request.into_parts();
        let table_name = query
            .table_name
            .clone()
            .filter(|name| !name.is_empty())
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-8795c38f7dd4")
            })?;
        if query.version_scope != 0 {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-1e288026a718",
            ));
        }
        if query.free_query.trim().is_empty() && query.must.is_empty()
            && query.linked.is_empty() && query.children.is_empty()
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-3ee4e6e9c227",
            ));
        }
        let position = u64::from(query.offset.unwrap_or(0)) + 1;
        query.limit = Some(1);
        let mut count_query = query.clone();
        count_query.offset = None;
        count_query.limit = None;
        let hits = self
            .search(Request::from_parts(
                metadata.clone(),
                extensions.clone(),
                query.clone(),
            ))
            .await?;
        let hit = hits
            .into_inner()
            .hits
            .into_iter()
            .next()
            .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-adcf3b67c2db"))?;
        let total = self
            .count(Request::from_parts(
                metadata.clone(),
                extensions.clone(),
                count_query,
            ))
            .await?
            .into_inner()
            .count;
        if position > total {
            return Err(crate::i18n::status(
                tonic::Code::NotFound,
                "server-adcf3b67c2db",
            ));
        }
        let mut response = crate::tables_data::grpc::read_authorized_table_data(
            &self.db_pool,
            Request::from_parts(
                metadata,
                extensions,
                GetTableDataRequest {
                    profile_name: query.profile_name,
                    table_name,
                    id: hit.id,
                },
            ),
        )
        .await?;
        response.get_mut().navigation = Some(RowNavigation {
            mode: RowNavigationMode::Position as i32,
            current: position,
            total,
        });
        Ok(response)
    }

    async fn batch_count(
        &self,
        request: Request<common::proto::kompress::search::BatchCountRequest>,
    ) -> Result<Response<common::proto::kompress::search::BatchCountResponse>, Status> {
        use common::proto::kompress::search::{
            BatchCountResponse, BatchCountResult, batch_count_result::Outcome,
        };
        use futures::{StreamExt, stream};

        rbac::role_of(&self.db_pool, &request).await?;
        if request.get_ref().requests.len() > 64 {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-87fdfbfcfa12",
            ));
        }
        let (metadata, extensions, batch) = request.into_parts();
        let results = stream::iter(batch.requests.into_iter().map(|query| {
            let request = Request::from_parts(metadata.clone(), extensions.clone(), query);
            async move {
                let outcome = match self.count(request).await {
                    Ok(response) => Outcome::Count(response.into_inner().count),
                    Err(error) => Outcome::Error(error.to_string()),
                };
                BatchCountResult {
                    outcome: Some(outcome),
                }
            }
        }))
        .buffered(8)
        .collect()
        .await;
        Ok(Response::new(BatchCountResponse { results }))
    }

    async fn count(
        &self,
        mut request: Request<SearchRequest>,
    ) -> Result<Response<SearchCountResponse>, Status> {
        let profile_name = request.get_ref().profile_name.clone();
        let table_name = request.get_ref().table_name.clone().ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-23e0bbdc6c2f")
        })?;
        rbac::authorize_table(
            &self.db_pool,
            &request,
            &profile_name,
            &table_name,
            rbac::action::READ,
        )
        .await?;
        self.authorize_related_tables(&request).await?;
        resolve_option_alias_constraints(&self.db_pool, request.get_mut()).await?;
        self.require_ready()?;
        let count = self
            .inner
            .count(request.into_inner())
            .await
            .map_err(|error| crate::error::from_error(&error))?;
        Ok(Response::new(SearchCountResponse { count }))
    }
}
