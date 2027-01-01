use super::{api, button, data::Store, need, plan::{Plan, Purpose}, sources::Scope};
use crate::{
    auth::rbac,
    capabilities::RowOptions,
    db::DatabaseContext,
    search::IndexCommand,
    tables_data::{
        grpc::load_user_table_preferences, operations::row_batch::RowBatch, write_transaction,
    },
};
use tonic::{Code, Request, Response, Status};

#[derive(Debug)]
pub(crate) struct ReviewService {
    pub db: DatabaseContext,
    pub indexer: tokio::sync::mpsc::Sender<IndexCommand>,
}

impl ReviewService {
    async fn recheck_warnings(
        &self,
        role: &str,
        input: &api::ReviewRequest,
    ) -> Result<Vec<common::proto::kompress::common::RecordWarning>, Status> {
        let mut tx = write_transaction::begin(&self.db).await?;
        let scope = Scope::review(&mut Store::new(&mut tx, role), &input.profile_name, &input.connection).await?;
        let table = need(&scope.definition.source)?.id;
        let modules = crate::capabilities::for_table_on(&mut tx, table).await?;
        tx.rollback().await.map_err(crate::error::database)?;
        modules.recheck_warnings(&self.db, role, table, input.source).await
    }
}

#[tonic::async_trait]
impl api::connect_tables_review_server::ConnectTablesReview for ReviewService {
    async fn list_sources(
        &self,
        request: Request<api::SourcesRequest>,
    ) -> Result<Response<api::Sources>, Status> {
        let role = rbac::role_of(&self.db, &request).await?;
        let input = request.into_inner();
        let mut tx = write_transaction::begin(&self.db).await?;
        let mut store = Store::new(&mut tx, &role);
        let scope = Scope::review(&mut store, &input.profile_name, &input.connection).await?;
        Ok(Response::new(scope.list(&mut store, &input).await?))
    }

    async fn preview_review(
        &self,
        request: Request<api::ReviewRequest>,
    ) -> Result<Response<api::Review>, Status> {
        let role = rbac::role_of(&self.db, &request).await?;
        let preferences = load_user_table_preferences(&self.db, rbac::claims(&request)?.sub).await?;
        let input = request.into_inner();
        let unchecked = if input.recheck_warnings { self.recheck_warnings(&role, &input).await? } else { Vec::new() };
        let mut tx = write_transaction::begin(&self.db).await?;
        let mut store = Store::new(&mut tx, &role);
        store.today = jiff::Timestamp::now().in_tz(&preferences.timezone).map_err(crate::error::internal)?.date();
        let scope = Scope::review(&mut store, &input.profile_name, &input.connection).await?;
        let mut plan = Plan::compute(&mut store, &scope, &input, Purpose::Preview).await?;
        // Ask the source profile, which can differ from the year being reviewed.
        // A change to a warning must never invalidate the approval digest.
        let table = need(&scope.definition.source)?.id;
        let modules = crate::capabilities::for_table_on(store.db, table).await?;
        plan.review.warnings = modules.record_warnings(store.db, &role, table, &[input.source]).await?
            .remove(&input.source).unwrap_or_default();
        plan.review.warnings.extend(unchecked);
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
            let scope = Scope::review(&mut store, &review.profile_name, &review.connection).await?;
            let plan = Plan::compute(&mut store, &scope, review, Purpose::Allow).await?;
            let mut relations = store.into_relations();
            plan.verify(&input.digest)?;
            let apply = plan
                .apply(
                    &mut batch,
                    scope.schema,
                    &scope.definition,
                    actor,
                    &preferences,
                    &mut relations,
                );
            // Saves that follow the created rows are not the reviewer's own.
            let result = super::taken::FOLLOWING.scope(Default::default(), apply).await?;
            batch.commit_in_profile(&review.profile_name).await?;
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
            let scope = Scope::review(&mut store, &input.profile_name, &input.connection).await?;
            scope.reopen(&mut store, &input).await?;
            tx.commit().await.map_err(crate::error::database)?;
            Ok(Response::new(api::ReopenRowResponse {}))
        })
        .await
    }

    async fn get_button(
        &self,
        request: Request<api::ButtonRequest>,
    ) -> Result<Response<api::ButtonStatus>, Status> {
        let role = rbac::role_of(&self.db, &request).await?;
        let input = request.into_inner();
        let mut tx = write_transaction::begin(&self.db).await?;
        let state = match button::state(&mut Store::new(&mut tx, &role), &input).await {
            Err(error) if error.code() == Code::PermissionDenied => api::ButtonState::Blocked,
            state => state?,
        };
        Ok(Response::new(api::ButtonStatus { state: state.into() }))
    }

    async fn press_button(
        &self,
        request: Request<api::ButtonRequest>,
    ) -> Result<Response<api::ButtonResult>, Status> {
        let role = rbac::role_of(&self.db, &request).await?;
        let actor = rbac::claims(&request)?.sub;
        let preferences = load_user_table_preferences(&self.db, actor).await?;
        let input = request.into_inner();
        write_transaction::retry(|| async {
            let options = RowOptions::new(Default::default(), vec![]);
            let mut batch = RowBatch::begin(&self.db, &self.indexer, options).await?;
            let result = button::press(&mut batch, &role, actor, &preferences, &input).await?;
            // Anything else drops the batch and with it every lock.
            if result.outcome() == api::ButtonOutcome::Completed {
                batch.commit_in_profile(&input.profile_name).await?;
            }
            Ok(Response::new(result))
        })
        .await
    }
}
