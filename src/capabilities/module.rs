use std::collections::{HashMap, HashSet};

use common::proto::komp_ac::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use common::proto::komp_ac::tables_data::GetTableDataResponse;
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use tonic::Status;

use super::*;
use crate::catalog::row_data::ColumnNames;
use crate::column_types::registry::ColumnTypeSpec;
use crate::table_definition::managed_table::ManagedColumnDefinition;
use crate::table_definition::models::{ColumnSemantics, ExpandedColumn};

use crate::modules::accounting::capability::AccountingCapability;
use crate::modules::exchange_rates::capability::ExchangeRatesCapability;

pub(crate) enum Module {
    Accounting(AccountingCapability),
    ExchangeRates(ExchangeRatesCapability),
}

impl Module {
    pub(crate) fn currency_conversion(&self) -> Option<ModuleConversion> {
        match self {
            Self::Accounting(_) => None,
            Self::ExchangeRates(module) => Some(ModuleConversion::ExchangeRates(*module)),
        }
    }

    pub(crate) fn id(&self) -> &'static str {
        match self {
            Self::Accounting(module) => Capability::id(module),
            Self::ExchangeRates(module) => Capability::id(module),
        }
    }

    pub(crate) fn row_options(&self, request: &super::RowOptionsRequest) -> Option<super::RowOptions> {
        match self {
            Self::Accounting(module) => Capability::row_options(module, request),
            Self::ExchangeRates(module) => Capability::row_options(module, request),
        }
    }

    pub(crate) fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        match self {
            Self::Accounting(module) => Capability::migrations(module),
            Self::ExchangeRates(module) => Capability::migrations(module),
        }
    }

    pub(crate) async fn activate(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: super::ModuleContext<'_>,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => Capability::activate(module, tx, context).await,
            Self::ExchangeRates(module) => Capability::activate(module, tx, context).await,
        }
    }

    pub(crate) async fn validate_deactivation(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: super::ModuleContext<'_>,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => {
                Capability::validate_deactivation(module, tx, context).await
            }
            Self::ExchangeRates(module) => {
                Capability::validate_deactivation(module, tx, context).await
            }
        }
    }

    pub(crate) fn profile_blueprint(&self) -> Option<ModuleBlueprint<'_>> {
        match self {
            Self::Accounting(module) => {
                Capability::profile_blueprint(module).map(ModuleBlueprint::Accounting)
            }
            Self::ExchangeRates(module) => {
                Capability::profile_blueprint(module).map(ModuleBlueprint::ExchangeRates)
            }
        }
    }

    pub(crate) fn column_roles(&self) -> &'static [super::ColumnRole] {
        match self {
            Self::Accounting(module) => Capability::column_roles(module),
            Self::ExchangeRates(module) => Capability::column_roles(module),
        }
    }

    pub(crate) fn allows_system_column_alias(&self, canonical_alias: &str) -> bool {
        match self {
            Self::Accounting(module) => {
                Capability::allows_system_column_alias(module, canonical_alias)
            }
            Self::ExchangeRates(module) => {
                Capability::allows_system_column_alias(module, canonical_alias)
            }
        }
    }

    pub(crate) async fn resolve_column_role(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table_definition_id: i64,
        role: &str,
    ) -> Result<String, Status> {
        match self {
            Self::Accounting(module) => {
                Capability::resolve_column_role(module, tx, table_definition_id, role).await
            }
            Self::ExchangeRates(module) => {
                Capability::resolve_column_role(module, tx, table_definition_id, role).await
            }
        }
    }

    pub(crate) fn operations(&self) -> &'static [&'static str] {
        match self {
            Self::Accounting(module) => Capability::operations(module),
            Self::ExchangeRates(module) => Capability::operations(module),
        }
    }

    pub(crate) fn column_types(&self) -> &'static [ColumnTypeSpec] {
        match self {
            Self::Accounting(module) => Capability::column_types(module),
            Self::ExchangeRates(module) => Capability::column_types(module),
        }
    }

    pub(crate) fn storage_type(&self, field_type: &str) -> Option<&'static str> {
        match self {
            Self::Accounting(module) => Capability::storage_type(module, field_type),
            Self::ExchangeRates(module) => Capability::storage_type(module, field_type),
        }
    }

    pub(crate) fn validation_type(&self, field_type: &str) -> Option<&'static str> {
        match self {
            Self::Accounting(module) => Capability::validation_type(module, field_type),
            Self::ExchangeRates(module) => Capability::validation_type(module, field_type),
        }
    }

    pub(crate) fn intrinsic_options(&self, field_type: &str) -> Option<IntrinsicOptions> {
        match self {
            Self::Accounting(module) => Capability::intrinsic_options(module, field_type),
            Self::ExchangeRates(module) => Capability::intrinsic_options(module, field_type),
        }
    }

    pub(crate) fn decimal_type(&self, field_type: &str) -> bool {
        match self {
            Self::Accounting(module) => Capability::decimal_type(module, field_type),
            Self::ExchangeRates(module) => Capability::decimal_type(module, field_type),
        }
    }

    pub(crate) fn column_semantics(&self, field_type: &str) -> Option<ColumnSemantics> {
        match self {
            Self::Accounting(module) => Capability::column_semantics(module, field_type),
            Self::ExchangeRates(module) => Capability::column_semantics(module, field_type),
        }
    }

    pub(crate) fn validate_declarations(&self, columns: &[ColumnDefinition]) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => Capability::validate_declarations(module, columns),
            Self::ExchangeRates(module) => Capability::validate_declarations(module, columns),
        }
    }

    pub(crate) fn expand_column(
        &self,
        column: &ColumnDefinition,
        context: &mut ExpansionContext<'_>,
    ) -> Result<Option<Vec<ExpandedColumn>>, Status> {
        match self {
            Self::Accounting(module) => Capability::expand_column(module, column, context),
            Self::ExchangeRates(module) => Capability::expand_column(module, column, context),
        }
    }

    pub(crate) fn definition_column_names(&self, state: &Extensions, names: &mut HashSet<String>) {
        match self {
            Self::Accounting(module) => Capability::definition_column_names(module, state, names),
            Self::ExchangeRates(module) => {
                Capability::definition_column_names(module, state, names)
            }
        }
    }

    pub(crate) fn column_policy(
        &self,
        column: &ColumnDefinition,
        state: &Extensions,
    ) -> Result<ColumnPolicy, Status> {
        match self {
            Self::Accounting(module) => Capability::column_policy(module, column, state),
            Self::ExchangeRates(module) => Capability::column_policy(module, column, state),
        }
    }

    pub(crate) fn indexes(&self, context: &IndexContext<'_>) -> Result<Vec<String>, Status> {
        match self {
            Self::Accounting(module) => Capability::indexes(module, context),
            Self::ExchangeRates(module) => Capability::indexes(module, context),
        }
    }

    pub(crate) fn reserved_tables(&self) -> &'static [&'static str] {
        match self {
            Self::Accounting(module) => Capability::reserved_tables(module),
            Self::ExchangeRates(module) => Capability::reserved_tables(module),
        }
    }

    pub(crate) fn row_write_tables(&self) -> &'static [&'static str] {
        match self {
            Self::Accounting(module) => Capability::row_write_tables(module),
            Self::ExchangeRates(module) => Capability::row_write_tables(module),
        }
    }

    pub(crate) fn system_tables(&self) -> &'static [super::SystemTablePolicy] {
        match self {
            Self::Accounting(module) => Capability::system_tables(module),
            Self::ExchangeRates(module) => Capability::system_tables(module),
        }
    }

    pub(crate) fn column_presentation(
        &self,
        context: &super::ColumnPresentationContext<'_>,
    ) -> super::ColumnPresentation {
        match self {
            Self::Accounting(module) => Capability::column_presentation(module, context),
            Self::ExchangeRates(module) => Capability::column_presentation(module, context),
        }
    }

    pub(crate) async fn column_metadata(
        &self,
        pool: &PgPool,
        table_definition_ids: &[i64],
    ) -> Result<Vec<(i64, String, ColumnSemantics)>, Status> {
        match self {
            Self::Accounting(module) => {
                Capability::column_metadata(module, pool, table_definition_ids).await
            }
            Self::ExchangeRates(module) => {
                Capability::column_metadata(module, pool, table_definition_ids).await
            }
        }
    }

    pub(crate) async fn column_restrictions(
        &self,
        connection: &mut PgConnection,
        table_definition_id: i64,
    ) -> Result<Vec<(i64, ColumnRestrictions)>, Status> {
        match self {
            Self::Accounting(module) => {
                Capability::column_restrictions(module, connection, table_definition_id).await
            }
            Self::ExchangeRates(module) => {
                Capability::column_restrictions(module, connection, table_definition_id).await
            }
        }
    }

    pub(crate) async fn remove_columns(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table_definition_id: i64,
        physicals: &[&str],
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => {
                Capability::remove_columns(module, tx, table_definition_id, physicals).await
            }
            Self::ExchangeRates(module) => {
                Capability::remove_columns(module, tx, table_definition_id, physicals).await
            }
        }
    }

    pub(crate) fn validate_table_rename(&self, new_name: &str) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => Capability::validate_table_rename(module, new_name),
            Self::ExchangeRates(module) => Capability::validate_table_rename(module, new_name),
        }
    }

    pub(crate) fn uses_definition(&self, request: &PostTableDefinitionRequest) -> bool {
        match self {
            Self::Accounting(module) => module.uses_definition(request),
            Self::ExchangeRates(module) => module.uses_definition(request),
        }
    }

    pub(crate) fn prepare_definition(
        &self,
        request: &mut PostTableDefinitionRequest,
        global: bool,
        state: &mut Extensions,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => {
                Capability::prepare_definition(module, request, global, state)
            }
            Self::ExchangeRates(module) => {
                Capability::prepare_definition(module, request, global, state)
            }
        }
    }

    pub(crate) fn validate_public_definition(
        &self,
        request: &PostTableDefinitionRequest,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => Capability::validate_public_definition(module, request),
            Self::ExchangeRates(module) => Capability::validate_public_definition(module, request),
        }
    }

    pub(crate) async fn definition(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: DefinitionPhase,
        table: DefinitionContext<'_>,
        columns: &[ManagedColumnDefinition],
        state: &Extensions,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => {
                Capability::definition(module, tx, phase, table, columns, state).await
            }
            Self::ExchangeRates(module) => {
                Capability::definition(module, tx, phase, table, columns, state).await
            }
        }
    }

    pub(crate) async fn authorize_structured_search(
        &self,
        pool: &PgPool,
        role: &str,
        profile_name: &str,
        canonical_table_name: &str,
    ) -> Result<bool, Status> {
        match self {
            Self::Accounting(module) => {
                Capability::authorize_structured_search(
                    module,
                    pool,
                    role,
                    profile_name,
                    canonical_table_name,
                )
                .await
            }
            Self::ExchangeRates(module) => {
                Capability::authorize_structured_search(
                    module,
                    pool,
                    role,
                    profile_name,
                    canonical_table_name,
                )
                .await
            }
        }
    }

    pub(crate) fn search_text_column(&self, canonical_table_name: &str) -> Option<&'static str> {
        match self {
            Self::Accounting(module) => {
                Capability::search_text_column(module, canonical_table_name)
            }
            Self::ExchangeRates(module) => {
                Capability::search_text_column(module, canonical_table_name)
            }
        }
    }

    pub(crate) async fn public_projections(
        &self,
        pool: &PgPool,
        context: &super::PublicProjectionContext<'_>,
    ) -> Result<Vec<ModulePublicProjection>, Status> {
        match self {
            Self::Accounting(module) => Ok(Capability::public_projections(module, pool, context)
                .await?
                .into_iter()
                .map(ModulePublicProjection::Accounting)
                .collect()),
            Self::ExchangeRates(module) => {
                Ok(Capability::public_projections(module, pool, context)
                    .await?
                    .into_iter()
                    .map(ModulePublicProjection::ExchangeRates)
                    .collect())
            }
        }
    }

    pub(crate) async fn index_projections(
        &self,
        connection: &mut PgConnection,
        profile_name: &str,
        table_definition_id: i64,
    ) -> Result<Vec<ModuleIndexProjection>, Status> {
        match self {
            Self::Accounting(module) => Ok(Capability::index_projections(
                module,
                connection,
                profile_name,
                table_definition_id,
            )
            .await?
            .into_iter()
            .map(ModuleIndexProjection::Accounting)
            .collect()),
            Self::ExchangeRates(module) => Ok(Capability::index_projections(
                module,
                connection,
                profile_name,
                table_definition_id,
            )
            .await?
            .into_iter()
            .map(ModuleIndexProjection::ExchangeRates)
            .collect()),
        }
    }

    pub(crate) async fn value_bindings(
        &self,
        connection: &mut PgConnection,
        table_definition_id: i64,
    ) -> Result<Vec<ModuleValueBinding>, Status> {
        match self {
            Self::Accounting(module) => {
                Ok(
                    Capability::value_bindings(module, connection, table_definition_id)
                        .await?
                        .into_iter()
                        .map(ModuleValueBinding::Accounting)
                        .collect(),
                )
            }
            Self::ExchangeRates(module) => {
                Ok(
                    Capability::value_bindings(module, connection, table_definition_id)
                        .await?
                        .into_iter()
                        .map(ModuleValueBinding::ExchangeRates)
                        .collect(),
                )
            }
        }
    }

    pub(crate) async fn profile_copy(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: super::ProfileCopyPhase,
        context: &super::ProfileCopyContext<'_>,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => Capability::profile_copy(module, tx, phase, context).await,
            Self::ExchangeRates(module) => {
                Capability::profile_copy(module, tx, phase, context).await
            }
        }
    }

    pub(crate) async fn bootstrap(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: super::ModuleContext<'_>,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => Capability::bootstrap(module, tx, context).await,
            Self::ExchangeRates(module) => Capability::bootstrap(module, tx, context).await,
        }
    }

    pub(crate) async fn delete_profile(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => Capability::delete_profile(module, tx, schema_id).await,
            Self::ExchangeRates(module) => Capability::delete_profile(module, tx, schema_id).await,
        }
    }

    pub(crate) async fn row_input(
        &self,
        pool: &PgPool,
        input: &mut RowInput<'_>,
        state: &mut Extensions,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => Capability::row_input(module, pool, input, state).await,
            Self::ExchangeRates(module) => Capability::row_input(module, pool, input, state).await,
        }
    }

    pub(crate) async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_>,
        output: &mut Extensions,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => Capability::row(module, tx, phase, context, output).await,
            Self::ExchangeRates(module) => {
                Capability::row(module, tx, phase, context, output).await
            }
        }
    }

    pub(crate) async fn prepare_write(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        input: &mut RowInput<'_>,
        state: &mut Extensions,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => Capability::prepare_write(module, tx, input, state).await,
            Self::ExchangeRates(module) => {
                Capability::prepare_write(module, tx, input, state).await
            }
        }
    }

    pub(crate) fn storage_error(&self, error: &sqlx::Error, state: &Extensions) -> Option<Status> {
        match self {
            Self::Accounting(module) => Capability::storage_error(module, error, state),
            Self::ExchangeRates(module) => Capability::storage_error(module, error, state),
        }
    }

    pub(crate) fn decorate_response(&self, output: &Extensions, response: &mut RowResponse<'_>) {
        match self {
            Self::Accounting(module) => Capability::decorate_response(module, output, response),
            Self::ExchangeRates(module) => Capability::decorate_response(module, output, response),
        }
    }

    pub(crate) async fn execute(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &OperationContext<'_>,
        operation: &str,
        input: &serde_json::Value,
    ) -> Result<serde_json::Value, Status> {
        match self {
            Self::Accounting(module) => {
                Capability::execute(module, tx, context, operation, input).await
            }
            Self::ExchangeRates(module) => {
                Capability::execute(module, tx, context, operation, input).await
            }
        }
    }
}

pub(crate) enum ModuleConversion {
    ExchangeRates(ExchangeRatesCapability),
}

impl crate::currency_conversion::CurrencyConversion for ModuleConversion {
    async fn record(&self, tx: &mut Transaction<'_, Postgres>, request: &crate::currency_conversion::ConversionRequest, context: &crate::currency_conversion::ConversionContext, result: &crate::currency_conversion::ConversionResult) -> Result<crate::currency_conversion::ConversionRecord, Status> {
        match self {
            Self::ExchangeRates(module) => module.record(tx, request, context, result).await,
        }
    }

    async fn quote(&self, connection: &mut PgConnection, request: &crate::currency_conversion::ConversionRequest) -> Result<crate::currency_conversion::ConversionQuote, Status> {
        match self {
            Self::ExchangeRates(module) => module.quote(connection, request).await,
        }
    }

    async fn validate_currency(&self, connection: &mut PgConnection, profile_name: &str, currency: &'static rusty_money::iso::Currency, require_coverage: bool) -> Result<(), Status> {
        match self {
            Self::ExchangeRates(module) => module.validate_currency(connection, profile_name, currency, require_coverage).await,
        }
    }

    async fn validate_source(&self, source_id: &str) -> Result<(), Status> {
        match self {
            Self::ExchangeRates(module) => module.validate_source(source_id).await,
        }
    }
}

pub(crate) enum ModuleBlueprint<'m> {
    Accounting(&'m <AccountingCapability as Capability>::ProfileBlueprint),
    ExchangeRates(&'m <ExchangeRatesCapability as Capability>::ProfileBlueprint),
}

impl ModuleBlueprint<'_> {
    pub(crate) fn fields(&self) -> &'static [&'static str] {
        match self {
            Self::Accounting(module) => ProfileBlueprint::fields(*module),
            Self::ExchangeRates(module) => ProfileBlueprint::fields(*module),
        }
    }

    pub(crate) fn table_fields(&self) -> &'static [&'static str] {
        match self {
            Self::Accounting(module) => ProfileBlueprint::table_fields(*module),
            Self::ExchangeRates(module) => ProfileBlueprint::table_fields(*module),
        }
    }

    pub(crate) fn provisioned_local_tables(&self) -> &'static [&'static str] {
        match self {
            Self::Accounting(module) => ProfileBlueprint::provisioned_local_tables(*module),
            Self::ExchangeRates(module) => ProfileBlueprint::provisioned_local_tables(*module),
        }
    }

    pub(crate) fn validate_table(
        &self,
        table: &super::TableContract,
        settings: &BlueprintSettings,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => ProfileBlueprint::validate_table(*module, table, settings),
            Self::ExchangeRates(module) => {
                ProfileBlueprint::validate_table(*module, table, settings)
            }
        }
    }

    pub(crate) fn binding_column(
        &self,
        settings: &BlueprintSettings,
        role: &str,
    ) -> Result<Option<String>, Status> {
        match self {
            Self::Accounting(module) => ProfileBlueprint::binding_column(*module, settings, role),
            Self::ExchangeRates(module) => {
                ProfileBlueprint::binding_column(*module, settings, role)
            }
        }
    }

    pub(crate) fn validate(&self, settings: &BlueprintSettings) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => ProfileBlueprint::validate(*module, settings),
            Self::ExchangeRates(module) => ProfileBlueprint::validate(*module, settings),
        }
    }

    pub(crate) fn normalize(
        &self,
        settings: BlueprintSettings,
    ) -> Result<BlueprintSettings, Status> {
        match self {
            Self::Accounting(module) => ProfileBlueprint::normalize(*module, settings),
            Self::ExchangeRates(module) => ProfileBlueprint::normalize(*module, settings),
        }
    }

    pub(crate) fn normalize_table(
        &self,
        settings: BlueprintSettings,
    ) -> Result<BlueprintSettings, Status> {
        match self {
            Self::Accounting(module) => ProfileBlueprint::normalize_table(*module, settings),
            Self::ExchangeRates(module) => ProfileBlueprint::normalize_table(*module, settings),
        }
    }

    pub(crate) async fn export(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
    ) -> Result<BlueprintSettings, Status> {
        match self {
            Self::Accounting(module) => ProfileBlueprint::export(*module, tx, schema_id).await,
            Self::ExchangeRates(module) => ProfileBlueprint::export(*module, tx, schema_id).await,
        }
    }

    pub(crate) async fn export_table(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table_id: i64,
    ) -> Result<BlueprintSettings, Status> {
        match self {
            Self::Accounting(module) => ProfileBlueprint::export_table(*module, tx, table_id).await,
            Self::ExchangeRates(module) => {
                ProfileBlueprint::export_table(*module, tx, table_id).await
            }
        }
    }

    pub(crate) async fn table_dependencies(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        table: &super::TableContract,
    ) -> Result<Vec<(i64, String)>, Status> {
        match self {
            Self::Accounting(module) => {
                ProfileBlueprint::table_dependencies(*module, tx, schema_id, table).await
            }
            Self::ExchangeRates(module) => {
                ProfileBlueprint::table_dependencies(*module, tx, schema_id, table).await
            }
        }
    }

    pub(crate) async fn plan(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintPlanContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<Vec<BlueprintAction>, Status> {
        match self {
            Self::Accounting(module) => {
                ProfileBlueprint::plan(*module, tx, context, settings).await
            }
            Self::ExchangeRates(module) => {
                ProfileBlueprint::plan(*module, tx, context, settings).await
            }
        }
    }

    pub(crate) async fn apply(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: BlueprintImportPhase,
        context: &BlueprintImportContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<BlueprintTableIds, Status> {
        match self {
            Self::Accounting(module) => {
                ProfileBlueprint::apply(*module, tx, phase, context, settings).await
            }
            Self::ExchangeRates(module) => {
                ProfileBlueprint::apply(*module, tx, phase, context, settings).await
            }
        }
    }
}

pub(crate) enum ModuleValueBinding {
    Accounting(<AccountingCapability as Capability>::ValueBinding),
    ExchangeRates(<ExchangeRatesCapability as Capability>::ValueBinding),
}

impl ModuleValueBinding {
    pub(crate) fn add_input_names(&self, names: &mut ColumnNames) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => ValueBinding::add_input_names(module, names),
            Self::ExchangeRates(module) => ValueBinding::add_input_names(module, names),
        }
    }

    pub(crate) fn expose_name<'a>(&'a self, name: &'a str) -> &'a str {
        match self {
            Self::Accounting(module) => ValueBinding::expose_name(module, name),
            Self::ExchangeRates(module) => ValueBinding::expose_name(module, name),
        }
    }

    pub(crate) async fn expose_output(
        &self,
        pool: &PgPool,
        profile_name: &str,
        record_id: i64,
        data: &mut HashMap<String, String>,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => {
                ValueBinding::expose_output(module, pool, profile_name, record_id, data).await
            }
            Self::ExchangeRates(module) => {
                ValueBinding::expose_output(module, pool, profile_name, record_id, data).await
            }
        }
    }

    pub(crate) async fn expose_search_output(
        &self,
        pool: &PgPool,
        profile_name: &str,
        data: &mut serde_json::Map<String, serde_json::Value>,
    ) -> Result<Option<String>, Status> {
        match self {
            Self::Accounting(module) => {
                ValueBinding::expose_search_output(module, pool, profile_name, data).await
            }
            Self::ExchangeRates(module) => {
                ValueBinding::expose_search_output(module, pool, profile_name, data).await
            }
        }
    }

    pub(crate) async fn decorate_read_response(
        &self,
        pool: &PgPool,
        profile_name: &str,
        table_definition_id: i64,
        record_id: i64,
        response: &mut GetTableDataResponse,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => {
                ValueBinding::decorate_read_response(
                    module,
                    pool,
                    profile_name,
                    table_definition_id,
                    record_id,
                    response,
                )
                .await
            }
            Self::ExchangeRates(module) => {
                ValueBinding::decorate_read_response(
                    module,
                    pool,
                    profile_name,
                    table_definition_id,
                    record_id,
                    response,
                )
                .await
            }
        }
    }
}

pub(crate) enum ModuleIndexProjection {
    Accounting(<AccountingCapability as Capability>::IndexProjection),
    ExchangeRates(<ExchangeRatesCapability as Capability>::IndexProjection),
}

impl IndexProjection for ModuleIndexProjection {
    fn apply(
        &self,
        row_id: i64,
        row: &mut crate::catalog::row_data::PhysicalRow<serde_json::Value>,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => module.apply(row_id, row),
            Self::ExchangeRates(module) => IndexProjection::apply(module, row_id, row),
        }
    }
}

pub(crate) enum ModulePublicProjection {
    Accounting(<AccountingCapability as Capability>::PublicProjection),
    ExchangeRates(<ExchangeRatesCapability as Capability>::PublicProjection),
}

impl PublicProjection for ModulePublicProjection {
    fn apply(&self, row_id: i64, output: &mut serde_json::Value) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => module.apply(row_id, output),
            Self::ExchangeRates(module) => PublicProjection::apply(module, row_id, output),
        }
    }
    fn row_display_columns(&self, columns: &[String]) -> Option<Vec<String>> {
        match self {
            Self::Accounting(module) => module.row_display_columns(columns),
            Self::ExchangeRates(module) => module.row_display_columns(columns),
        }
    }
}
