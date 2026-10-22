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

use common::proto::komp_ac::search::{
    SearchCountResponse, SearchRequest, SearchResponse, searcher_server::Searcher,
};
use search::SearcherService;
use sqlx::PgPool;
use tonic::{Request, Response, Status};

use crate::auth::rbac;
use crate::column_types::money::{self as amounts, money_text};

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

async fn expose_option_aliases(
    db_pool: &PgPool,
    profile_name: &str,
    response: &mut SearchResponse,
) -> Result<(), Status> {
    let selected_modules = crate::capabilities::for_profile(db_pool, profile_name).await?;
    let mut visibility_by_table = HashMap::new();
    let mut aliases_by_table = HashMap::new();
    let mut bindings_by_table = HashMap::new();
    let mut projections_by_table = HashMap::new();
    let mut money_by_table = HashMap::new();
    for hit in &mut response.hits {
        if !aliases_by_table.contains_key(&hit.table_name) {
            let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
                db_pool,
                profile_name,
                &hit.table_name,
            )
            .await?;
            let aliases = crate::catalog::shared::option_aliases::load_output_aliases(
                db_pool,
                resolved.table_definition_id,
            )
            .await?;
            let visibility = selected_modules
                .load_column_visibility(db_pool, resolved.table_definition_id, &resolved.table_name)
                .await?;
            visibility_by_table.insert(hit.table_name.clone(), visibility);
            aliases_by_table.insert(hit.table_name.clone(), aliases);
            let bindings = crate::capabilities::registry()
                .load_value_bindings(db_pool, resolved.table_definition_id)
                .await?;
            let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(
                db_pool,
                resolved.table_definition_id,
                &[],
            )
            .await
            .map_err(crate::error::internal)?;
            let names = mappings
                .iter()
                .map(|mapping| (mapping.physical_name.clone(), mapping.display_name.clone()))
                .collect();
            let money = mappings
                .iter()
                .filter(|mapping| mapping.field_type.eq_ignore_ascii_case("money"))
                .map(|mapping| (mapping.display_name.clone(), mapping.currency.clone()))
                .collect::<Vec<_>>();
            money_by_table.insert(hit.table_name.clone(), money);
            let projections = selected_modules
                .public_projections(
                    db_pool,
                    &crate::capabilities::PublicProjectionContext {
                        profile_name,
                        table_name: &resolved.table_name,
                        physical_to_display: &names,
                    },
                )
                .await?;
            projections_by_table.insert(hit.table_name.clone(), projections);
            bindings_by_table.insert(hit.table_name.clone(), bindings);
        }
        let Some(aliases) = aliases_by_table.get(&hit.table_name) else {
            continue;
        };
        let mut content =
            serde_json::from_str::<serde_json::Value>(&hit.content_json).map_err(|error| {
                crate::error::internal(format!("Invalid indexed row data: {error}"))
            })?;
        if let Some(projections) = projections_by_table.get(&hit.table_name) {
            projections.apply(hit.id, &mut content)?;
            hit.row_display_columns = projections.row_display_columns(&hit.row_display_columns);
            hit.row_display_values
                .resize(hit.row_display_columns.len(), String::new());
        }
        let Some(object) = content.as_object_mut() else {
            return Err(crate::error::internal("Indexed row data is not an object"));
        };
        if let Some(money) = money_by_table.get(&hit.table_name) {
            pad_money(object, money)?;
        }
        crate::catalog::shared::option_aliases::expose_json_output_aliases(object, aliases);
        if let Some(bindings) = bindings_by_table.get(&hit.table_name) {
            let fallback = bindings
                .expose_search_output(db_pool, profile_name, object)
                .await?;
            for display_column in &mut hit.row_display_columns {
                *display_column = bindings.expose_name(display_column).to_string();
            }
            if hit.row_display_columns.is_empty()
                && let Some(column) = fallback
            {
                hit.row_display_columns.push(column);
                hit.row_display_values.push(String::new());
            }
        }
        if let Some(visibility) = visibility_by_table.get(&hit.table_name) {
            object.retain(|name, _| visibility.is_visible(name));
            visibility
                .retain_display_values(&mut hit.row_display_columns, &mut hit.row_display_values);
        }
        for (index, column) in hit.row_display_columns.iter().enumerate() {
            let public_value = match object.get(column) {
                Some(serde_json::Value::String(value)) => Some(value.clone()),
                Some(serde_json::Value::Number(value)) => Some(value.to_string()),
                Some(serde_json::Value::Bool(value)) => Some(value.to_string()),
                _ => None,
            };
            if let Some(public_value) = public_value
                && let Some(value) = hit.row_display_values.get_mut(index)
            {
                *value = public_value;
            }
        }
        hit.content_json = content.to_string();
    }
    Ok(())
}

/// The search crate returns a stored amount as its exact text; money leaves
/// the server padded to its currency like every other row value.
fn pad_money(
    object: &mut serde_json::Map<String, serde_json::Value>,
    money: &[(String, Option<String>)],
) -> Result<(), Status> {
    for (column, currency) in money {
        let Some(serde_json::Value::String(amount)) = object.get(column) else {
            continue;
        };
        let currency = currency.as_deref().ok_or_else(|| {
            crate::error::internal(format!("MONEY column '{column}' is missing its currency"))
        })?;
        let text = money_text(&amounts::money(amount, currency)?);
        object.insert(column.clone(), serde_json::Value::String(text));
    }
    Ok(())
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
    for constraint in &mut request.must {
        constraint.query = crate::catalog::shared::option_aliases::resolve_public_output_alias(
            &constraint.column,
            &constraint.query,
            &aliases,
        )?;
    }
    Ok(())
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
            resolve_option_alias_constraints(&self.db_pool, request.get_mut()).await?;
            if !request.get_ref().free_query.is_empty() || !request.get_ref().must.is_empty() {
                self.require_ready()?;
            }
            let mut response = self
                .inner
                .search(request)
                .await
                .map_err(|error| crate::error::from_error(&error))?;
            expose_option_aliases(&self.db_pool, &profile_name, response.get_mut()).await?;
            return Ok(response);
        }

        self.require_ready()?;
        let mut response = self
            .inner
            .search(request)
            .await
            .map_err(|error| crate::error::from_error(&error))?;

        let mut decisions: HashMap<String, bool> = HashMap::new();
        let mut visible = Vec::with_capacity(response.get_ref().hits.len());
        for hit in std::mem::take(&mut response.get_mut().hits) {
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
        response.get_mut().hits = visible;
        expose_option_aliases(&self.db_pool, &profile_name, response.get_mut()).await?;

        Ok(response)
    }

    async fn get_filtered_row(
        &self,
        request: Request<SearchRequest>,
    ) -> Result<Response<common::proto::komp_ac::tables_data::GetTableDataResponse>, Status> {
        use common::proto::komp_ac::tables_data::{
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
        if query.free_query.trim().is_empty() && query.must.is_empty() {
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
        request: Request<common::proto::komp_ac::search::BatchCountRequest>,
    ) -> Result<Response<common::proto::komp_ac::search::BatchCountResponse>, Status> {
        use common::proto::komp_ac::search::{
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
        resolve_option_alias_constraints(&self.db_pool, request.get_mut()).await?;
        self.require_ready()?;
        self.inner
            .count(request)
            .await
            .map_err(|error| crate::error::from_error(&error))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn money_in_a_hit_is_padded_to_its_currency() {
        let mut object = serde_json::json!({"Total": "10.5", "Count": "3", "Cost": "1.505"})
            .as_object()
            .unwrap()
            .clone();
        let money = [
            ("Total".to_string(), Some("EUR".to_string())),
            ("Cost".to_string(), Some("EUR".to_string())),
        ];
        pad_money(&mut object, &money).unwrap();
        assert_eq!(object["Total"], "10.50");
        assert_eq!(object["Cost"], "1.505");
        assert_eq!(object["Count"], "3");
        assert!(pad_money(&mut object, &[("Total".to_string(), None)]).is_err());
    }
}
