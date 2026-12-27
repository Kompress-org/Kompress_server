use super::{api, data::Store, need, plan::{Plan, Purpose}, sources::Scope};
use crate::{
    auth::rbac,
    capabilities::RowOptions,
    db::DatabaseContext,
    search::IndexCommand,
    tables_data::{
        grpc::load_user_table_preferences, operations::row_batch::RowBatch, write_transaction,
    },
};
use tonic::{Request, Response, Status};

#[derive(Debug)]
pub(crate) struct ReviewService {
    pub db: DatabaseContext,
    pub indexer: tokio::sync::mpsc::Sender<IndexCommand>,
}

#[tonic::async_trait]
impl api::connect_tables_review_server::ConnectTablesReview for ReviewService {
    async fn preview_opening(
        &self,
        request: Request<api::OpeningRequest>,
    ) -> Result<Response<api::OpeningReview>, Status> {
        let role = rbac::role_of(&self.db, &request).await?;
        let mut tx = write_transaction::begin(&self.db).await?;
        let mut store = Store::new(&mut tx, &role);
        let opening = super::opening::Opening::compute(&mut store, request.get_ref()).await?;
        Ok(Response::new(opening.review))
    }

    async fn save_opening(
        &self,
        request: Request<api::SaveOpeningRequest>,
    ) -> Result<Response<api::Allowed>, Status> {
        let role = rbac::role_of(&self.db, &request).await?;
        let actor = rbac::claims(&request)?.sub;
        let preferences = load_user_table_preferences(&self.db, actor).await?;
        let input = request.into_inner();
        let request = need(&input.opening)?;
        write_transaction::retry(|| async {
            let options = RowOptions::new(Default::default(), vec![]);
            let mut batch = RowBatch::begin(&self.db, &self.indexer, options).await?;
            let mut store = Store::new(batch.connection(), &role);
            let opening = super::opening::Opening::compute(&mut store, request).await?;
            let mut relations = store.into_relations();
            let result = opening.save(&mut batch, &role, actor, &preferences, &input, &mut relations).await?;
            batch.commit().await?;
            Ok(Response::new(result))
        }).await
    }

    async fn list_sources(
        &self,
        request: Request<api::SourcesRequest>,
    ) -> Result<Response<api::Sources>, Status> {
        let role = rbac::role_of(&self.db, &request).await?;
        let input = request.into_inner();
        let mut tx = write_transaction::begin(&self.db).await?;
        let mut store = Store::new(&mut tx, &role);
        let scope = Scope::review(&mut store, &input.profile, &input.connection).await?;
        Ok(Response::new(scope.list(&mut store, &input).await?))
    }

    async fn preview_review(
        &self,
        request: Request<api::ReviewRequest>,
    ) -> Result<Response<api::Review>, Status> {
        let role = rbac::role_of(&self.db, &request).await?;
        let preferences = load_user_table_preferences(&self.db, rbac::claims(&request)?.sub).await?;
        let input = request.into_inner();
        let mut tx = write_transaction::begin(&self.db).await?;
        let mut store = Store::new(&mut tx, &role);
        store.today = jiff::Timestamp::now().in_tz(&preferences.timezone).map_err(crate::error::internal)?.date();
        let scope = Scope::review(&mut store, &input.profile, &input.connection).await?;
        let plan = Plan::compute(&mut store, &scope, &input, Purpose::Preview).await?;
        Ok(Response::new(plan.review))
    }

    async fn allow_review(
        &self,
        request: Request<api::AllowRequest>,
    ) -> Result<Response<api::Allowed>, Status> {
        let role = rbac::role_of(&self.db, &request).await?;
        let actor = rbac::claims(&request)?.sub;
        let preferences = load_user_table_preferences(&self.db, actor).await?;
        let input = request.into_inner();
        let review = need(&input.review)?;
        write_transaction::retry(|| async {
            let options = RowOptions::new(Default::default(), vec![]);
            let mut batch = RowBatch::begin(&self.db, &self.indexer, options).await?;
            let mut store = Store::new(batch.connection(), &role);
            store.today = jiff::Timestamp::now().in_tz(&preferences.timezone).map_err(crate::error::internal)?.date();
            let scope = Scope::review(&mut store, &review.profile, &review.connection).await?;
            let plan = Plan::compute(&mut store, &scope, review, Purpose::Allow).await?;
            let mut relations = store.into_relations();
            plan.verify(&input.digest)?;
            let result = plan
                .apply(
                    &mut batch,
                    scope.schema,
                    &scope.definition,
                    actor,
                    &preferences,
                    &mut relations,
                )
                .await?;
            batch.commit().await?;
            Ok(Response::new(result))
        })
        .await
    }

    async fn reopen_row(
        &self,
        request: Request<api::ReopenRowRequest>,
    ) -> Result<Response<api::ReopenRowResponse>, Status> {
        let role = rbac::role_of(&self.db, &request).await?;
        let input = request.into_inner();
        write_transaction::retry(|| async {
            let mut tx = write_transaction::begin(&self.db).await?;
            let mut store = Store::new(&mut tx, &role);
            let scope = Scope::review(&mut store, &input.profile, &input.connection).await?;
            scope.reopen(&mut store, &input).await?;
            tx.commit().await.map_err(crate::error::database)?;
            Ok(Response::new(api::ReopenRowResponse {}))
        })
        .await
    }
}
