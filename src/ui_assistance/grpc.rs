use super::{
    accounting, authority, errors, guidance, invalid, metadata,
    permission::{ModuleFailure, PermissionContext, TableActions},
};
use common::proto::komp_ac::ui_assistance::{self as p, ui_assistance_server::UiAssistance};
use common::ui_assistance::ProtoEnum;
use sqlx::PgPool;
use tonic::{Request, Response, Status};
use ui_guide::{protocol as g, types::*};

pub struct UiAssistanceService {
    pool: PgPool,
}

impl UiAssistanceService {
    pub fn new(pool: PgPool) -> Self {
        errors::initialize();
        Self { pool }
    }

    /// Role is read per call from the session, never from the request body.
    async fn context<T>(
        &self,
        request: &Request<T>,
        profile: &str,
        table_actions: TableActions,
    ) -> Result<(String, PermissionContext), Status> {
        let role = crate::auth::rbac::role_of(&self.pool, request).await?;
        let context = PermissionContext::load(
            &self.pool,
            &role,
            profile,
            table_actions,
            ModuleFailure::Fail,
        )
        .await?;
        Ok((role, context))
    }
}

fn name(value: Option<p::UserText>) -> Result<UserText, Status> {
    let value = UserText::try_from(value.ok_or_else(|| invalid(()))?).map_err(invalid)?;
    if value.as_str().is_empty() {
        return Err(invalid(()));
    }
    Ok(value)
}

fn optional_name(value: Option<p::UserText>) -> Result<Option<UserText>, Status> {
    value.map(|text| name(Some(text))).transpose()
}

#[tonic::async_trait]
impl UiAssistance for UiAssistanceService {
    async fn list_tables(
        &self,
        request: Request<p::ListTablesRequest>,
    ) -> Result<Response<p::Tables>, Status> {
        let profile = request.get_ref().profile.clone();
        let (_, ctx) = self.context(&request, &profile, TableActions::Skip).await?;
        Ok(Response::new(guidance::tables(&ctx).into()))
    }

    async fn find_destination(
        &self,
        request: Request<p::FindDestinationRequest>,
    ) -> Result<Response<p::Destinations>, Status> {
        let profile = request.get_ref().profile.clone();
        let (_, ctx) = self.context(&request, &profile, TableActions::Load).await?;
        let payload = request.into_inner();
        let client = ProtoEnum(payload.client_kind).try_into().map_err(invalid)?;
        Ok(Response::new(
            guidance::find(&ctx, &payload.query, client).into(),
        ))
    }

    async fn route_to(
        &self,
        request: Request<p::RouteToRequest>,
    ) -> Result<Response<p::Route>, Status> {
        let profile = request.get_ref().profile.clone();
        let (_, ctx) = self.context(&request, &profile, TableActions::Load).await?;
        let payload = request.into_inner();
        let client = ProtoEnum(payload.client_kind).try_into().map_err(invalid)?;
        let page = ProtoEnum(payload.from).try_into().map_err(invalid)?;
        let destination = payload
            .destination
            .ok_or_else(|| invalid(()))?
            .try_into()
            .map_err(invalid)?;
        let from_table = optional_name(payload.from_table)?;
        let route = guidance::route(&ctx, page, from_table.as_ref(), &destination, client);
        Ok(Response::new(route.into()))
    }

    async fn how_to(
        &self,
        request: Request<p::HowToRequest>,
    ) -> Result<Response<p::WorkflowHelp>, Status> {
        let profile = request.get_ref().profile.clone();
        let (_, ctx) = self.context(&request, &profile, TableActions::Load).await?;
        let payload = request.into_inner();
        let client = ProtoEnum(payload.client_kind).try_into().map_err(invalid)?;
        let workflow = ProtoEnum(payload.workflow).try_into().map_err(invalid)?;
        let table = optional_name(payload.table)?;
        let help = guidance::how_to(&ctx, workflow, client, table.as_ref());
        Ok(Response::new(help.into()))
    }

    async fn why_blocked(
        &self,
        request: Request<p::WhyBlockedRequest>,
    ) -> Result<Response<p::BlockExplanation>, Status> {
        let profile = request.get_ref().profile.clone();
        let (_, ctx) = self.context(&request, &profile, TableActions::Load).await?;
        let payload = request.into_inner();
        let target = payload
            .target
            .ok_or_else(|| invalid(()))?
            .try_into()
            .map_err(invalid)?;
        let client = ProtoEnum(payload.client_kind).try_into().map_err(invalid)?;
        let table = optional_name(payload.table)?;
        Ok(Response::new(
            guidance::blocked(&ctx, &target, client, table.as_ref()).into(),
        ))
    }

    async fn explain_field(
        &self,
        request: Request<p::ExplainFieldRequest>,
    ) -> Result<Response<p::FieldExplanation>, Status> {
        let profile = request.get_ref().profile.clone();
        let (_, ctx) = self.context(&request, &profile, TableActions::Skip).await?;
        let payload = request.into_inner();
        let table = name(payload.table)?;
        let column = name(payload.column)?;
        let field = metadata::field(&self.pool, &ctx, &table, &column).await?;
        Ok(Response::new(field.map(Into::into).unwrap_or_default()))
    }

    async fn explain_error(
        &self,
        request: Request<p::ExplainErrorRequest>,
    ) -> Result<Response<p::ErrorExplanation>, Status> {
        crate::auth::rbac::role_of(&self.pool, &request).await?;
        Ok(Response::new(
            errors::explain(&request.get_ref().key).into(),
        ))
    }

    async fn search_help(
        &self,
        request: Request<p::SearchHelpRequest>,
    ) -> Result<Response<p::HelpResults>, Status> {
        let profile = request.get_ref().profile.clone();
        let (_, ctx) = self.context(&request, &profile, TableActions::Load).await?;
        Ok(Response::new(
            guidance::help(&ctx, &request.get_ref().query).into(),
        ))
    }

    async fn my_permissions(
        &self,
        request: Request<p::MyPermissionsRequest>,
    ) -> Result<Response<p::Permissions>, Status> {
        let profile = request.get_ref().profile.clone();
        let (role, ctx) = self.context(&request, &profile, TableActions::Skip).await?;
        Ok(Response::new(
            authority::permissions(&role, &profile, &ctx)?.into(),
        ))
    }

    async fn accounting_state(
        &self,
        request: Request<p::AccountingStateRequest>,
    ) -> Result<Response<p::AccountingState>, Status> {
        let profile = request.get_ref().profile.clone();
        let (_, ctx) = self.context(&request, &profile, TableActions::Skip).await?;
        let state = accounting::state(&self.pool, &profile, &ctx).await?;
        Ok(Response::new(state.into()))
    }

    async fn module_status(
        &self,
        request: Request<p::ModuleStatusRequest>,
    ) -> Result<Response<p::Modules>, Status> {
        let profile = request.get_ref().profile.clone();
        let (_, ctx) = self.context(&request, &profile, TableActions::Skip).await?;
        let module = request
            .into_inner()
            .module
            .map(|module| ModuleId::try_from(ProtoEnum(module)))
            .transpose()
            .map_err(invalid)?;
        Ok(Response::new(accounting::modules(&ctx, module).into()))
    }

    async fn inspect_schema(
        &self,
        request: Request<p::InspectSchemaRequest>,
    ) -> Result<Response<p::Schema>, Status> {
        let profile = request.get_ref().profile.clone();
        let (_, ctx) = self.context(&request, &profile, TableActions::Skip).await?;
        let table = name(request.into_inner().table)?;
        let schema = metadata::schema(&self.pool, &ctx, &table).await?;
        Ok(Response::new(schema.into()))
    }

    async fn explain_authority(
        &self,
        request: Request<p::ExplainAuthorityRequest>,
    ) -> Result<Response<p::Authority>, Status> {
        let profile = request.get_ref().profile.clone();
        let (role, ctx) = self.context(&request, &profile, TableActions::Skip).await?;
        let payload = request.into_inner();
        let target = name(payload.role)?;
        let resource: g::PermissionResource = payload
            .resource
            .ok_or_else(|| invalid(()))?
            .try_into()
            .map_err(invalid)?;
        let action: PermissionAction = ProtoEnum(payload.action).try_into().map_err(invalid)?;
        // Structural areas take only `manage`, and nothing else does.
        if (resource.kind == ResourceKind::StructuralArea) != (action == PermissionAction::Manage) {
            return Err(invalid(()));
        }
        let authority = authority::explain(
            &self.pool, &role, &profile, &ctx, &target, &resource, action,
        )
        .await?;
        Ok(Response::new(authority.into()))
    }

    async fn inspect_validation(
        &self,
        request: Request<p::InspectValidationRequest>,
    ) -> Result<Response<p::Validation>, Status> {
        let profile = request.get_ref().profile.clone();
        let (_, ctx) = self.context(&request, &profile, TableActions::Skip).await?;
        let payload = request.into_inner();
        let table = name(payload.table)?;
        let column = optional_name(payload.column)?;
        let rules = metadata::validation(&self.pool, &ctx, &table, column.as_ref()).await?;
        Ok(Response::new(rules.into()))
    }

    async fn diagnostic_summary(
        &self,
        request: Request<p::DiagnosticSummaryRequest>,
    ) -> Result<Response<p::Diagnostics>, Status> {
        let profile = request.get_ref().profile.clone();
        let role = crate::auth::rbac::role_of(&self.pool, &request).await?;
        // The one tool whose answer is that the modules do not load.
        let ctx = PermissionContext::load(
            &self.pool,
            &role,
            &profile,
            TableActions::Skip,
            ModuleFailure::Report,
        )
        .await?;
        let component = request
            .into_inner()
            .component
            .map(|component| DiagnosticComponent::try_from(ProtoEnum(component)))
            .transpose()
            .map_err(invalid)?;
        if !ctx.permits(&ui_guide::catalog::Requirement::StructuralRole) {
            return Err(super::denied());
        }
        Ok(Response::new(accounting::diagnostics(&ctx, component).into()))
    }
}
