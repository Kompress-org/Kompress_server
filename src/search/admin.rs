use common::proto::kompress::search::search_admin_server::{SearchAdmin, SearchAdminServer};
use common::proto::kompress::search::{
    ReindexProfileRequest, ReindexResponse, ReindexTableChunkRequest, ReindexTableRequest,
};
use sqlx::PgPool;
use tokio::sync::{mpsc, oneshot};
use tonic::{Request, Response, Status};

use crate::auth::rbac;

const MAX_REINDEX_CHUNK_ROWS: usize = 10_000;

#[derive(Clone)]
pub struct SearchAdminService {
    db_pool: PgPool,
    indexer_tx: mpsc::Sender<crate::search::IndexCommand>,
}

impl SearchAdminService {
    pub fn new(db_pool: PgPool, indexer_tx: mpsc::Sender<crate::search::IndexCommand>) -> Self {
        Self {
            db_pool,
            indexer_tx,
        }
    }

    fn require_search_enabled(&self) -> Result<(), Status> {
        if cfg!(feature = "tantivy") {
            Ok(())
        } else {
            Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-f4cb2bdbe2d0",
            ))
        }
    }

    fn require_search_profile(profile_name: &str) -> Result<(), Status> {
        if profile_name == crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME {
            Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-7583626fa26e",
            ))
        } else {
            Ok(())
        }
    }

    async fn wait_for_rebuild(
        &self,
        command: impl FnOnce(
            oneshot::Sender<Result<crate::search::RebuildResult, String>>,
        ) -> crate::search::IndexCommand,
    ) -> Result<crate::search::RebuildResult, Status> {
        let (completion_tx, completion_rx) = oneshot::channel();
        self.indexer_tx
            .send(command(completion_tx))
            .await
            .map_err(|_| crate::error::unavailable("Search indexer is not running"))?;
        completion_rx
            .await
            .map_err(|_| crate::error::unavailable("Search indexer stopped during rebuild"))?
            .map_err(|error| crate::error::internal(format!("Search rebuild failed: {error}")))
    }
}

#[tonic::async_trait]
impl SearchAdmin for SearchAdminService {
    async fn reindex_table_chunk(
        &self,
        request: Request<ReindexTableChunkRequest>,
    ) -> Result<Response<ReindexResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        self.require_search_enabled()?;
        let mut request = request.into_inner();
        Self::require_search_profile(&request.profile_name)?;
        if request.row_ids.is_empty() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-3eb3c1eb4cbe",
            ));
        }
        if request.row_ids.len() > MAX_REINDEX_CHUNK_ROWS {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-5d760f087d29",
                &[("v0", format!("{}", MAX_REINDEX_CHUNK_ROWS))],
            ));
        }
        if request.row_ids.iter().any(|row_id| *row_id <= 0) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-084ba0e2aab0",
            ));
        }
        request.row_ids.sort_unstable();
        request.row_ids.dedup();

        let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
            &self.db_pool,
            &request.profile_name,
            &request.table_name,
        )
        .await?;
        let mut tx = self.db_pool.begin().await.map_err(|error| {
            crate::error::internal(format!("Failed to begin search reindex request: {error}"))
        })?;
        let queued_rows = crate::search::enqueue_search_index_rows_for_profile(
            &mut tx,
            &request.profile_name,
            &resolved.table_name,
            &request.row_ids,
        )
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to queue search reindex chunk: {error}"))
        })?;
        tx.commit().await.map_err(|error| {
            crate::error::internal(format!("Failed to commit search reindex request: {error}"))
        })?;
        Ok(Response::new(ReindexResponse {
            row_count: queued_rows,
            affected_tables: 1,
        }))
    }

    async fn reindex_table(
        &self,
        request: Request<ReindexTableRequest>,
    ) -> Result<Response<ReindexResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        self.require_search_enabled()?;
        let request = request.into_inner();
        Self::require_search_profile(&request.profile_name)?;
        let profile_name = request.profile_name;
        let table_name = request.table_name;
        let result = self
            .wait_for_rebuild(
                move |completion| crate::search::IndexCommand::RebuildTable {
                    profile_name,
                    table_name,
                    completion,
                },
            )
            .await?;
        Ok(Response::new(ReindexResponse {
            row_count: result.row_count,
            affected_tables: result.table_count,
        }))
    }

    async fn reindex_profile(
        &self,
        request: Request<ReindexProfileRequest>,
    ) -> Result<Response<ReindexResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::PROFILE).await?;
        self.require_search_enabled()?;
        let request = request.into_inner();
        Self::require_search_profile(&request.profile_name)?;
        let profile_name = request.profile_name;
        let result = self
            .wait_for_rebuild(
                move |completion| crate::search::IndexCommand::RebuildProfile {
                    profile_name,
                    completion,
                },
            )
            .await?;
        Ok(Response::new(ReindexResponse {
            row_count: result.row_count,
            affected_tables: result.table_count,
        }))
    }
}

pub type SearchAdminServiceServer = SearchAdminServer<SearchAdminService>;
