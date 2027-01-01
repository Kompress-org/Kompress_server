use common::proto::kompress::posting_templates::{posting_templates_server::PostingTemplates, *};
use tokio::sync::mpsc;
use tonic::{Request, Response, Status};

use crate::auth::rbac::{self, action};
use crate::db::DatabaseContext;
use crate::search::IndexCommand;
use crate::tables_data::grpc::{
    authorize_table_action, load_user_table_preferences, require_post_operation,
};

#[derive(Debug)]
pub struct PostingTemplatesService {
    pub db_pool: DatabaseContext,
    pub indexer_tx: mpsc::Sender<IndexCommand>,
}

#[tonic::async_trait]
impl PostingTemplates for PostingTemplatesService {
    async fn describe_posting_template(
        &self,
        request: Request<DescribePostingTemplateRequest>,
    ) -> Result<Response<PostingTemplateDescription>, Status> {
        rbac::role_of(&self.db_pool, &request).await?;
        let input = request.get_ref();
        let table =
            super::apply::target_table_name(&self.db_pool, &input.profile_name, input.template_id)
                .await?;
        authorize_table_action(
            &self.db_pool,
            &request,
            &input.profile_name,
            &table,
            action::INSERT,
        )
        .await?;
        Ok(Response::new(
            super::apply::describe(&self.db_pool, request.into_inner()).await?,
        ))
    }

    async fn preview_posting_template(
        &self,
        request: Request<PreviewPostingTemplateRequest>,
    ) -> Result<Response<PostingTemplatePreview>, Status> {
        rbac::role_of(&self.db_pool, &request).await?;
        let input = request.get_ref();
        let table =
            super::apply::target_table_name(&self.db_pool, &input.profile_name, input.template_id)
                .await?;
        let actor = authorize_table_action(
            &self.db_pool,
            &request,
            &input.profile_name,
            &table,
            action::INSERT,
        )
        .await?;
        Ok(Response::new(
            super::apply::preview(&self.db_pool, actor, request.into_inner()).await?,
        ))
    }

    async fn apply_posting_template(
        &self,
        request: Request<ApplyPostingTemplateRequest>,
    ) -> Result<Response<ApplyPostingTemplateResponse>, Status> {
        rbac::role_of(&self.db_pool, &request).await?;
        let idempotency_key = require_post_operation(&request, jiff::Timestamp::now())?;
        let input = request.get_ref();
        let actor = rbac::claims(&request)?.sub;
        if let Some(posted) =
            super::apply::posted(&self.db_pool, actor, idempotency_key, input).await?
        {
            let table = posted.posting.as_ref().map(|posting| posting.table_name.as_str())
                .ok_or_else(|| crate::error::internal("Posted template has no posting"))?;
            authorize_table_action(
                &self.db_pool,
                &request,
                &input.profile_name,
                table,
                action::INSERT,
            )
            .await?;
            return Ok(Response::new(posted));
        }
        let table =
            super::apply::target_table_name(&self.db_pool, &input.profile_name, input.template_id)
                .await?;
        let actor = authorize_table_action(
            &self.db_pool,
            &request,
            &input.profile_name,
            &table,
            action::INSERT,
        )
        .await?;
        let preferences = load_user_table_preferences(&self.db_pool, actor).await?;
        let writer = super::apply::Writer {
            actor,
            idempotency_key,
            timezone: preferences.timezone,
            phone_country: Some(preferences.phone_country),
        };
        Ok(Response::new(
            super::apply::apply(
                &self.db_pool,
                &self.indexer_tx,
                &writer,
                request.into_inner(),
            )
            .await?,
        ))
    }
}
