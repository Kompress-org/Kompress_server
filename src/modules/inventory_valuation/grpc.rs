use common::proto::komp_ac::inventory_valuation::{
    self as api, inventory_valuation_server::InventoryValuation,
};
use sqlx::PgPool;
use tonic::{Request, Response, Status};

use super::{api as service, api_contract as contract, operations};
use crate::auth::rbac;
use crate::capabilities::contracts::OperationContext;

pub(crate) struct InventoryValuationService {
    pub db_pool: PgPool,
}

#[tonic::async_trait]
impl InventoryValuation for InventoryValuationService {
    async fn adopt_location(
        &self,
        request: Request<api::AdoptLocationRequest>,
    ) -> Result<Response<api::Pool>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor_id = rbac::claims(&request)?.sub;
        let input = request.into_inner();
        let profile = input.profile_name.clone();
        let context = OperationContext {
            actor_id,
            role: &role,
            profile_name: &profile,
        };
        Ok(Response::new(
            super::location_api::adopt(&self.db_pool, &context, input).await?,
        ))
    }
    async fn save_binding(
        &self,
        request: Request<api::SaveBindingRequest>,
    ) -> Result<Response<api::DocumentBinding>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor_id = rbac::claims(&request)?.sub;
        let input = request.into_inner();
        let profile = input.profile_name.clone();
        let context = OperationContext {
            actor_id,
            role: &role,
            profile_name: &profile,
        };
        Ok(Response::new(
            super::binding_api::save(&self.db_pool, &context, input).await?,
        ))
    }
    async fn get_workspace(
        &self,
        request: Request<api::WorkspaceRequest>,
    ) -> Result<Response<api::Workspace>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor_id = rbac::claims(&request)?.sub;
        let input = request.into_inner();
        let context = OperationContext {
            actor_id,
            role: &role,
            profile_name: &input.profile_name,
        };
        Ok(Response::new(
            service::workspace(&self.db_pool, &context).await?,
        ))
    }

    async fn refresh_inventory(
        &self,
        request: Request<api::WorkspaceRequest>,
    ) -> Result<Response<api::Workspace>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor_id = rbac::claims(&request)?.sub;
        let input = request.into_inner();
        let context = OperationContext {
            actor_id,
            role: &role,
            profile_name: &input.profile_name,
        };
        Ok(Response::new(
            service::refresh(&self.db_pool, &context).await?,
        ))
    }

    async fn create_pool(
        &self,
        request: Request<api::CreatePoolRequest>,
    ) -> Result<Response<api::Pool>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor_id = rbac::claims(&request)?.sub;
        let input = request.into_inner();
        let profile = input.profile_name.clone();
        let context = OperationContext {
            actor_id,
            role: &role,
            profile_name: &profile,
        };
        Ok(Response::new(
            service::create_pool(&self.db_pool, &context, input).await?,
        ))
    }

    async fn preview_operation(
        &self,
        request: Request<api::PreviewRequest>,
    ) -> Result<Response<api::OperationPreview>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor_id = rbac::claims(&request)?.sub;
        let input = request.into_inner();
        let profile = input.profile_name.clone();
        let context = OperationContext {
            actor_id,
            role: &role,
            profile_name: &profile,
        };
        if input.kind != api::OperationKind::AcceptCosts as i32 {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-0353da194542",
            ));
        }
        let key = contract::key(&input.request_key)?;
        let result =
            operations::prepare(&self.db_pool, &context, key, contract::request(input)?).await?;
        Ok(Response::new(
            service::preview(&self.db_pool, &context, result).await?,
        ))
    }

    async fn get_operation(
        &self,
        request: Request<api::OperationRequest>,
    ) -> Result<Response<api::OperationPreview>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor_id = rbac::claims(&request)?.sub;
        let input = request.into_inner();
        let context = OperationContext {
            actor_id,
            role: &role,
            profile_name: &input.profile_name,
        };
        let result =
            operations::get_preview(&self.db_pool, &context, contract::id(&input.operation_id)?)
                .await?;
        Ok(Response::new(
            service::preview(&self.db_pool, &context, result).await?,
        ))
    }

    async fn apply_operation(
        &self,
        request: Request<api::ApplyRequest>,
    ) -> Result<Response<api::AppliedOperation>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor_id = rbac::claims(&request)?.sub;
        let input = request.into_inner();
        let context = OperationContext {
            actor_id,
            role: &role,
            profile_name: &input.profile_name,
        };
        let operation =
            operations::get_preview(&self.db_pool, &context, contract::id(&input.operation_id)?)
                .await?;
        if operation.prepared.kind != super::operation_model::OperationKind::AcceptCosts {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-0353da194542",
            ));
        }
        Ok(Response::new(service::applied(
            operations::apply(
                &self.db_pool,
                &context,
                contract::id(&input.operation_id)?,
                &input.fingerprint,
            )
            .await?,
        )))
    }

    async fn cancel_operation(
        &self,
        request: Request<api::CancelRequest>,
    ) -> Result<Response<api::Empty>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor_id = rbac::claims(&request)?.sub;
        let input = request.into_inner();
        let context = OperationContext {
            actor_id,
            role: &role,
            profile_name: &input.profile_name,
        };
        operations::cancel(
            &self.db_pool,
            &context,
            contract::id(&input.operation_id)?,
            &input.reason,
        )
        .await?;
        Ok(Response::new(api::Empty {}))
    }

    async fn get_position(
        &self,
        request: Request<api::PositionRequest>,
    ) -> Result<Response<api::Position>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor_id = rbac::claims(&request)?.sub;
        let input = request.into_inner();
        let profile = input.profile_name.clone();
        let context = OperationContext {
            actor_id,
            role: &role,
            profile_name: &profile,
        };
        Ok(Response::new(
            service::position(&self.db_pool, &context, input).await?,
        ))
    }
}
