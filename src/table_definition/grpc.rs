use crate::db::DatabaseContext;
// src/table_definition/grpc.rs
use crate::auth::rbac;
use crate::table_definition::lifecycle_policy::{
    get_table_lifecycle_policy_public, lifecycle_policy_from_proto, lifecycle_policy_to_proto,
    resolve_lifecycle_policy_table, set_table_lifecycle_policy_public,
};
use crate::table_definition::qr_input_config::{
    get_table_qr_input_config_public, qr_input_config_from_proto, qr_input_config_to_proto,
    resolve_qr_input_table, set_table_qr_input_config_public,
};
use crate::table_definition::operations::{
    add_table_columns, apply_invoice_template_table, copy_profile,
    create_custom_exchange_rates_table, create_invoice_template_table, create_profile,
    delete_profile, delete_table, export_profile_blueprint, get_alias_change_history,
    get_profile_details, get_profile_tree, get_table_catalog,
    list_column_types, plan_profile_blueprint_import, post_table_definition, put_table_definition,
    reset_my_carry_rules, set_carry_rules, set_column_form_visibility,
    set_column_ledger_postings,
    set_column_option_aliases_for_actor, set_column_presentation_for_actor, set_column_required, set_column_unique,
    set_my_carry_rules, set_row_display_columns, set_table_indexes, set_table_unique_groups,
};
use common::proto::kompress::{
    carry_rules::{
        ResetMyCarryRulesRequest, SetCarryRulesRequest, SetCarryRulesResponse, SetMyCarryRulesRequest,
    },
    common::Empty,
    table_definition::{
        AddTableColumnsRequest, ApplyInvoiceTemplateTableRequest, CopyProfileRequest,
        CopyProfileResponse, CreateCustomExchangeRatesTableRequest, CreateOwnedTableRequest,
        CreateCustomExchangeRatesTableResponse, CreateInvoiceTemplateTableRequest,
        CreateInvoiceTemplateTableResponse, CreateProfileRequest, CreateProfileResponse,
        DeleteProfileRequest, DeleteProfileResponse, DeleteTableRequest, DeleteTableResponse,
        ExportProfileBlueprintRequest, ExportProfileBlueprintResponse,
        GetAliasChangeHistoryRequest, GetAliasChangeHistoryResponse, GetModuleConfigurationRequest,
        GetProfileDetailsRequest, GetProfileDetailsResponse, GetTableCatalogRequest,
        GetTableLifecyclePolicyRequest, GetTableLifecyclePolicyResponse,
        GetTableQrInputConfigRequest, GetTableQrInputConfigResponse,
        GetTableCatalogResponse, ImportProfileBlueprintRequest, ImportProfileBlueprintResponse,
        ListColumnTypesResponse, ModuleConfiguration, PlanProfileBlueprintImportRequest,
        PlanProfileBlueprintImportResponse, PostTableDefinitionRequest, ProfileTreeResponse,
        PutTableDefinitionRequest, PutTableDefinitionResponse, ResetModuleDefaultsRequest,
        ResetModuleDefaultsResponse, SetColumnFormVisibilityRequest,
        SetColumnFormVisibilityResponse, SetColumnLedgerPostingsRequest,
        SetColumnLedgerPostingsResponse, SetColumnOptionAliasesRequest,
        SetColumnOptionAliasesResponse, SetColumnPresentationRequest,
        SetColumnPresentationResponse, SetColumnRequiredRequest, SetColumnRequiredResponse,
        SetColumnUniqueRequest, SetColumnUniqueResponse,
        SetModuleConfigurationRequest, SetRowDisplayColumnsRequest, SetRowDisplayColumnsResponse,
        SetTableIndexesRequest, SetTableIndexesResponse, SetTableUniqueGroupsRequest, SetTableUniqueGroupsResponse, TableDefinitionResponse,
        SetTableLifecyclePolicyRequest, SetTableLifecyclePolicyResponse,
        SetTableQrInputConfigRequest, SetTableQrInputConfigResponse,
        table_definition_server::TableDefinition,
    },
};
use tonic::{Request, Response, Status};

#[derive(Debug)]
pub struct TableDefinitionService {
    pub db_pool: DatabaseContext,
}

impl TableDefinitionService {
    pub fn new(db_pool: DatabaseContext) -> Self {
        Self { db_pool }
    }

    async fn started_by<T>(&self, request: &Request<T>) -> Result<crate::setup_pause::StartedBy, Status> {
        let administrator = sqlx::query_scalar("SELECT username FROM users WHERE id = $1")
            .bind(rbac::claims(request)?.sub)
            .fetch_optional(self.db_pool.pool())
            .await
            .map_err(crate::error::database)?;
        Ok(crate::setup_pause::StartedBy {
            administrator,
            session: request.extensions().get::<crate::connection_management::SessionId>().map(|id| id.0),
        })
    }
}

#[tonic::async_trait]
impl TableDefinition for TableDefinitionService {
    async fn create_profile(
        &self,
        request: Request<CreateProfileRequest>,
    ) -> Result<Response<CreateProfileResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::PROFILE).await?;
        let request = request.into_inner();
        let profile_id = create_profile(
            &self.db_pool,
            &request.profile_name,
            request.accounting_currency.as_deref(),
        )
        .await?;
        Ok(Response::new(CreateProfileResponse { profile_id }))
    }

    async fn get_module_configuration(
        &self,
        request: Request<GetModuleConfigurationRequest>,
    ) -> Result<Response<ModuleConfiguration>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::PROFILE).await?;
        let response = crate::capabilities::runtime::configuration::get_configuration(
            &self.db_pool,
            request.into_inner(),
        )
        .await?;
        Ok(Response::new(response))
    }

    async fn set_module_configuration(
        &self,
        request: Request<SetModuleConfigurationRequest>,
    ) -> Result<Response<ModuleConfiguration>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::PROFILE).await?;
        let response = crate::capabilities::runtime::configuration::set_configuration(
            &self.db_pool,
            request.into_inner(),
        )
        .await?;
        Ok(Response::new(response))
    }

    async fn post_table_definition(
        &self,
        request: Request<PostTableDefinitionRequest>,
    ) -> Result<Response<TableDefinitionResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let response = post_table_definition(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn create_owned_table(
        &self,
        request: Request<CreateOwnedTableRequest>,
    ) -> Result<Response<TableDefinitionResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let args = request.into_inner();
        let definition = args.definition.ok_or_else(super::lifecycle_policy::invalid_owner)?;
        let owner = (!args.owner_link_column.is_empty()).then_some(args.owner_link_column);
        if owner.is_none() && args.nonnegative_ledger_columns.is_empty() {
            return Err(super::lifecycle_policy::invalid_owner());
        }
        let response = super::operations::link_column_projection::post_table_definition(
            &self.db_pool, definition,
            Some(common::lifecycle_policy::TableLifecyclePolicy {
                owner_link_column: owner,
                nonnegative_ledger_columns: args.nonnegative_ledger_columns.into_iter().collect(),
                ..Default::default()
            }),
        ).await?;
        Ok(Response::new(response))
    }

    async fn create_custom_exchange_rates_table(
        &self,
        request: Request<CreateCustomExchangeRatesTableRequest>,
    ) -> Result<Response<CreateCustomExchangeRatesTableResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let response =
            create_custom_exchange_rates_table(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn add_table_columns(
        &self,
        request: Request<AddTableColumnsRequest>,
    ) -> Result<Response<TableDefinitionResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let response = add_table_columns(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn put_table_definition(
        &self,
        request: Request<PutTableDefinitionRequest>,
    ) -> Result<Response<PutTableDefinitionResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let response = put_table_definition(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn create_invoice_template_table(
        &self,
        request: Request<CreateInvoiceTemplateTableRequest>,
    ) -> Result<Response<CreateInvoiceTemplateTableResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let response = create_invoice_template_table(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn apply_invoice_template_table(
        &self,
        request: Request<ApplyInvoiceTemplateTableRequest>,
    ) -> Result<Response<CreateInvoiceTemplateTableResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let response = apply_invoice_template_table(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn get_profile_tree(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<ProfileTreeResponse>, Status> {
        get_profile_tree::get_profile_tree(&self.db_pool, request).await
    }

    async fn get_table_catalog(
        &self,
        request: Request<GetTableCatalogRequest>,
    ) -> Result<Response<GetTableCatalogResponse>, Status> {
        get_table_catalog(&self.db_pool, request).await
    }

    async fn list_column_types(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<ListColumnTypesResponse>, Status> {
        // The type catalogue is static server metadata, not anyone's data, so
        // any current authenticated user may read it.
        rbac::role_of(&self.db_pool, &request).await?;
        list_column_types::list_column_types(&self.db_pool, request).await
    }

    async fn get_profile_details(
        &self,
        request: Request<GetProfileDetailsRequest>,
    ) -> Result<Response<GetProfileDetailsResponse>, Status> {
        get_profile_details::get_profile_details(&self.db_pool, request).await
    }

    async fn copy_profile(
        &self,
        request: Request<CopyProfileRequest>,
    ) -> Result<Response<CopyProfileResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::PROFILE).await?;
        let by = self.started_by(&request).await?;
        let response = copy_profile::copy_profile_by(&self.db_pool, request.into_inner(), by).await?;
        Ok(Response::new(response))
    }

    async fn export_profile_blueprint(
        &self,
        request: Request<ExportProfileBlueprintRequest>,
    ) -> Result<Response<ExportProfileBlueprintResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::PROFILE).await?;
        rbac::authorize_area(&self.db_pool, &request, rbac::area::ANALYTICS).await?;
        let response = export_profile_blueprint(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn plan_profile_blueprint_import(
        &self,
        request: Request<PlanProfileBlueprintImportRequest>,
    ) -> Result<Response<PlanProfileBlueprintImportResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::PROFILE).await?;
        rbac::authorize_area(&self.db_pool, &request, rbac::area::ANALYTICS).await?;
        let response = plan_profile_blueprint_import(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn import_profile_blueprint(
        &self,
        request: Request<ImportProfileBlueprintRequest>,
    ) -> Result<Response<ImportProfileBlueprintResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::PROFILE).await?;
        rbac::authorize_area(&self.db_pool, &request, rbac::area::ANALYTICS).await?;
        let actor = rbac::claims(&request)?.sub;
        let by = self.started_by(&request).await?;
        let response = copy_profile::import_profile_blueprint_by(&self.db_pool, request.into_inner(), actor, by).await?;
        Ok(Response::new(response))
    }

    async fn get_alias_change_history(
        &self,
        request: Request<GetAliasChangeHistoryRequest>,
    ) -> Result<Response<GetAliasChangeHistoryResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let response = get_alias_change_history(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn set_column_presentation(
        &self,
        request: Request<SetColumnPresentationRequest>,
    ) -> Result<Response<SetColumnPresentationResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let actor_id = rbac::claims(&request)?.sub;
        let response =
            set_column_presentation_for_actor(&self.db_pool, request.into_inner(), Some(actor_id))
                .await?;
        Ok(Response::new(response))
    }

    async fn set_column_required(
        &self,
        request: Request<SetColumnRequiredRequest>,
    ) -> Result<Response<SetColumnRequiredResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let response = set_column_required(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn set_column_ledger_postings(
        &self,
        request: Request<SetColumnLedgerPostingsRequest>,
    ) -> Result<Response<SetColumnLedgerPostingsResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let response = set_column_ledger_postings(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn set_column_unique(
        &self,
        request: Request<SetColumnUniqueRequest>,
    ) -> Result<Response<SetColumnUniqueResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let response = set_column_unique(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn reset_module_defaults(
        &self,
        request: Request<ResetModuleDefaultsRequest>,
    ) -> Result<Response<ResetModuleDefaultsResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let actor_id = rbac::claims(&request)?.sub;
        let response = super::operations::reset_module_defaults::reset_module_defaults_for_actor(
            &self.db_pool,
            request.into_inner(),
            Some(actor_id),
        )
        .await?;
        Ok(Response::new(response))
    }

    async fn set_row_display_columns(
        &self,
        request: Request<SetRowDisplayColumnsRequest>,
    ) -> Result<Response<SetRowDisplayColumnsResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let response = set_row_display_columns(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn set_table_indexes(
        &self,
        request: Request<SetTableIndexesRequest>,
    ) -> Result<Response<SetTableIndexesResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let response = set_table_indexes(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn set_table_unique_groups(
        &self,
        request: Request<SetTableUniqueGroupsRequest>,
    ) -> Result<Response<SetTableUniqueGroupsResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let response = set_table_unique_groups(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn get_table_lifecycle_policy(
        &self,
        request: Request<GetTableLifecyclePolicyRequest>,
    ) -> Result<Response<GetTableLifecyclePolicyResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let _read_plans = crate::catalog::shared::read_plan_cache::read(&self.db_pool).await;
        let args = request.into_inner();
        let table = resolve_lifecycle_policy_table(&self.db_pool, &args.profile_name, &args.table_name)
            .await?;
        if !rbac::may_manage_area(&role, rbac::area::TABLE)?
            && !rbac::may_see_table_definition(&self.db_pool, &role, table.table_definition_id)
                .await?
        {
            return Err(crate::i18n::status(tonic::Code::PermissionDenied, "server-0f03d52abd37"));
        }
        let (policy, table_revision) = get_table_lifecycle_policy_public(&self.db_pool, &table).await?;
        Ok(Response::new(GetTableLifecyclePolicyResponse {
            policy: Some(lifecycle_policy_to_proto(policy)),
            table_revision,
        }))
    }

    async fn set_table_lifecycle_policy(
        &self,
        request: Request<SetTableLifecyclePolicyRequest>,
    ) -> Result<Response<SetTableLifecyclePolicyResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let args = request.get_ref();
        let policy = lifecycle_policy_from_proto(args.policy.clone())?;
        let result = set_table_lifecycle_policy_public(
            &self.db_pool,
            &args.profile_name,
            &args.table_name,
            policy,
            args.expected_row_version,
        )
        .await;
        let (policy, table_revision) = match result {
            Err(mut status) if status.metadata().get_bin(common::grpc_error::NEGATIVE_BALANCE_BLOCKERS_KEY).is_some() => {
                let role = rbac::role_of(&self.db_pool, &request).await?;
                if !rbac::may_read_table(&self.db_pool, &role, &args.profile_name, &args.table_name).await? {
                    status.metadata_mut().remove_bin(common::grpc_error::NEGATIVE_BALANCE_BLOCKERS_KEY);
                }
                return Err(status);
            }
            result => result?,
        };
        Ok(Response::new(SetTableLifecyclePolicyResponse {
            policy: Some(lifecycle_policy_to_proto(policy)),
            table_revision,
        }))
    }

    async fn get_table_qr_input_config(
        &self,
        request: Request<GetTableQrInputConfigRequest>,
    ) -> Result<Response<GetTableQrInputConfigResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let _read_plans = crate::catalog::shared::read_plan_cache::read(&self.db_pool).await;
        let args = request.into_inner();
        let table =
            resolve_qr_input_table(&self.db_pool, &args.profile_name, &args.table_name).await?;
        if !rbac::may_manage_area(&role, rbac::area::TABLE)?
            && !rbac::may_see_table_definition(&self.db_pool, &role, table.table_definition_id)
                .await?
        {
            return Err(crate::i18n::status(tonic::Code::PermissionDenied, "server-9278c152d5ce"));
        }
        let (config, table_revision) =
            get_table_qr_input_config_public(&self.db_pool, &table).await?;
        Ok(Response::new(GetTableQrInputConfigResponse {
            config: Some(qr_input_config_to_proto(&config)),
            table_revision,
        }))
    }

    async fn set_table_qr_input_config(
        &self,
        request: Request<SetTableQrInputConfigRequest>,
    ) -> Result<Response<SetTableQrInputConfigResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let args = request.into_inner();
        let config = qr_input_config_from_proto(args.config)?;
        let (config, table_revision) = set_table_qr_input_config_public(
            &self.db_pool,
            &args.profile_name,
            &args.table_name,
            config,
            args.expected_row_version,
        )
        .await?;
        Ok(Response::new(SetTableQrInputConfigResponse {
            config: Some(qr_input_config_to_proto(&config)),
            table_revision,
        }))
    }

    async fn set_column_option_aliases(
        &self,
        request: Request<SetColumnOptionAliasesRequest>,
    ) -> Result<Response<SetColumnOptionAliasesResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let actor_id = rbac::claims(&request)?.sub;
        let response = set_column_option_aliases_for_actor(
            &self.db_pool,
            request.into_inner(),
            Some(actor_id),
        )
        .await?;
        Ok(Response::new(response))
    }

    async fn set_carry_rules(
        &self,
        request: Request<SetCarryRulesRequest>,
    ) -> Result<Response<SetCarryRulesResponse>, Status> {
        let response = set_carry_rules(&self.db_pool, request).await?;
        Ok(Response::new(response))
    }

    async fn set_my_carry_rules(
        &self,
        request: Request<SetMyCarryRulesRequest>,
    ) -> Result<Response<Empty>, Status> {
        let response = set_my_carry_rules(&self.db_pool, request).await?;
        Ok(Response::new(response))
    }

    async fn reset_my_carry_rules(
        &self,
        request: Request<ResetMyCarryRulesRequest>,
    ) -> Result<Response<Empty>, Status> {
        let response = reset_my_carry_rules(&self.db_pool, request).await?;
        Ok(Response::new(response))
    }

    async fn set_column_form_visibility(
        &self,
        request: Request<SetColumnFormVisibilityRequest>,
    ) -> Result<Response<SetColumnFormVisibilityResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let response = set_column_form_visibility(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn get_table_deletion_plan(
        &self,
        request: Request<common::proto::kompress::table_definition::GetTableDeletionPlanRequest>,
    ) -> Result<Response<common::proto::kompress::table_definition::TableDeletionPlan>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let response = super::operations::get_table_deletion_plan(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn delete_table(
        &self,
        request: Request<DeleteTableRequest>,
    ) -> Result<Response<DeleteTableResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let allow_profile_deletion =
            rbac::role_of(&self.db_pool, &request).await? == rbac::SUPERADMIN;
        let response =
            delete_table(&self.db_pool, request.into_inner(), allow_profile_deletion).await?;
        Ok(Response::new(response))
    }

    async fn delete_profile(
        &self,
        request: Request<DeleteProfileRequest>,
    ) -> Result<Response<DeleteProfileResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::PROFILE).await?;
        if rbac::role_of(&self.db_pool, &request).await? != rbac::SUPERADMIN {
            return Err(crate::i18n::status(
                tonic::Code::PermissionDenied,
                "server-e7e4d4eb1e5d",
            ));
        }
        let response = delete_profile(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }
}
