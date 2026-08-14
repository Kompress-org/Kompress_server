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

use common::proto::komp_ac::search::{
    SearchCountResponse, SearchRequest, SearchResponse, searcher_server::Searcher,
};
use search::SearcherService;
use sqlx::{PgPool, Row};
use tonic::{Request, Response, Status};

use crate::auth::rbac;

pub struct AuthorizedSearchService {
    inner: SearcherService,
    db_pool: PgPool,
}

impl AuthorizedSearchService {
    pub fn new(db_pool: PgPool) -> Self {
        Self {
            inner: SearcherService::new(db_pool.clone()),
            db_pool,
        }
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
            translate_public_columns(&self.db_pool, request.get_mut()).await?;
            let mut response = self.inner.search(request).await?;
            expose_hit_aliases(&self.db_pool, &profile_name, response.get_mut()).await?;
            return Ok(response);
        }

        let mut response = self.inner.search(request).await?;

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

        expose_hit_aliases(&self.db_pool, &profile_name, response.get_mut()).await?;
        Ok(response)
    }

    async fn count(
        &self,
        mut request: Request<SearchRequest>,
    ) -> Result<Response<SearchCountResponse>, Status> {
        let profile_name = request.get_ref().profile_name.clone();
        let table_name = request.get_ref().table_name.clone().ok_or_else(|| {
            Status::invalid_argument("table_name is required when counting search results")
        })?;
        rbac::authorize_table(
            &self.db_pool,
            &request,
            &profile_name,
            &table_name,
            rbac::action::READ,
        )
        .await?;
        translate_public_columns(&self.db_pool, request.get_mut()).await?;
        self.inner.count(request).await
    }
}

async fn translate_public_columns(db_pool: &PgPool, request: &mut SearchRequest) -> Result<(), Status> {
    let Some(table_name) = request.table_name.as_deref() else {
        if !request.must.is_empty() || request.order.is_some() {
            return Err(Status::invalid_argument(
                "Column constraints and ordering require table_name",
            ));
        }
        return Ok(());
    };
    let resolved = crate::catalog::table_resolution::resolve_visible_table(
        db_pool,
        &request.profile_name,
        table_name,
    )
    .await?;
    let rows = sqlx::query(
        "SELECT display_name, physical_name FROM table_definition_columns WHERE table_definition_id = $1",
    )
    .bind(resolved.table_definition_id)
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load search column aliases: {error}")))?;
    let aliases = rows
        .into_iter()
        .map(|row| Ok((row.try_get::<String, _>("display_name")?, row.try_get::<String, _>("physical_name")?)))
        .collect::<Result<HashMap<_, _>, sqlx::Error>>()
        .map_err(|error| crate::error::internal(format!("Invalid search column alias: {error}")))?;
    let translate = |name: &str| {
        aliases.get(name).cloned().or_else(|| {
            matches!(name, "id" | "row_revision" | "created_at").then(|| name.to_string())
        })
    };
    for constraint in &mut request.must {
        constraint.column = translate(&constraint.column).ok_or_else(|| {
            Status::invalid_argument(format!("Unknown column alias '{}'", constraint.column))
        })?;
    }
    if let Some(order) = &mut request.order {
        order.column = translate(&order.column).ok_or_else(|| {
            Status::invalid_argument(format!("Unknown column alias '{}'", order.column))
        })?;
    }
    Ok(())
}

async fn expose_hit_aliases(
    db_pool: &PgPool,
    profile_name: &str,
    response: &mut SearchResponse,
) -> Result<(), Status> {
    let mut aliases_by_table = HashMap::<String, HashMap<String, String>>::new();
    for hit in &mut response.hits {
        if !aliases_by_table.contains_key(&hit.table_name) {
            let resolved = crate::catalog::table_resolution::resolve_visible_table(
                db_pool,
                profile_name,
                &hit.table_name,
            )
            .await?;
            let rows = sqlx::query(
                "SELECT physical_name, display_name FROM table_definition_columns WHERE table_definition_id = $1",
            )
            .bind(resolved.table_definition_id)
            .fetch_all(db_pool)
            .await
            .map_err(|error| crate::error::internal(format!("Failed to expose search aliases: {error}")))?;
            let aliases = rows
                .into_iter()
                .map(|row| Ok((row.try_get::<String, _>("physical_name")?, row.try_get::<String, _>("display_name")?)))
                .collect::<Result<HashMap<_, _>, sqlx::Error>>()
                .map_err(|error| crate::error::internal(format!("Invalid search alias: {error}")))?;
            aliases_by_table.insert(hit.table_name.clone(), aliases);
        }
        let Some(object) = serde_json::from_str::<serde_json::Value>(&hit.content_json)
            .ok()
            .and_then(|value| value.as_object().cloned())
        else {
            continue;
        };
        let aliases = &aliases_by_table[&hit.table_name];
        let exposed = object
            .into_iter()
            .map(|(name, value)| (aliases.get(&name).cloned().unwrap_or(name), value))
            .collect::<serde_json::Map<_, _>>();
        hit.content_json = serde_json::Value::Object(exposed).to_string();
    }
    Ok(())
}
