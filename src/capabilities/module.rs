use std::collections::{HashMap, HashSet};

use common::proto::komp_ac::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use common::proto::komp_ac::tables_data::GetTableDataResponse;
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use tonic::Status;

use super::*;
use crate::catalog::shared::row_data::ColumnNames;
use crate::column_types::registry::ColumnTypeSpec;
use crate::table_definition::managed_table::ManagedColumnDefinition;
use crate::table_definition::models::{ColumnSemantics, ExpandedColumn};

use crate::modules::accounting::capability::AccountingCapability;
use crate::modules::exchange_rates::capability::ExchangeRatesCapability;
use crate::modules::documents_typst::TypstCapability;
use crate::modules::documents_text::TextCapability;

#[derive(Clone, Copy)]
pub(crate) enum Module {
    Accounting(AccountingCapability),
    ExchangeRates(ExchangeRatesCapability),
    DocumentsTypst(TypstCapability),
    DocumentsText(TextCapability),
}

impl Module {
    pub(crate) fn tables(&self) -> Vec<crate::catalog::module_tables::exposure::ExposedTable> {
        match self {
            Self::Accounting(module) => Capability::tables(module),
            Self::ExchangeRates(module) => Capability::tables(module),
            Self::DocumentsTypst(module) => Capability::tables(module),
            Self::DocumentsText(module) => Capability::tables(module),
        }
    }

    async fn register_tables(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: super::ModuleContext<'_>,
    ) -> Result<(), Status> {
        let tables = self.tables();
        let mut names = HashSet::new();
        for table in &tables {
            if !names.insert(common::alias::canonical_table_name(table.name())) {
                return Err(Status::invalid_argument("Module declares a table more than once"));
            }
        }
        for table in &tables {
            crate::catalog::module_tables::registration::register_exposed(
                tx, self.id(), context.schema_id, context.profile_name, table,
            ).await?;
        }
        Ok(())
    }

    pub(crate) fn document_format(&self) -> Option<crate::documents::DocumentFormat> {
        match self {
            Self::DocumentsTypst(_) => Some(crate::documents::DocumentFormat::Typst),
            Self::DocumentsText(_) => Some(crate::documents::DocumentFormat::PlainText),
            Self::Accounting(_) | Self::ExchangeRates(_) => None,
        }
    }

    pub(crate) fn migration_id(&self) -> &'static str {
        match self {
            Self::DocumentsTypst(_) | Self::DocumentsText(_) => "documents",
            Self::Accounting(_) | Self::ExchangeRates(_) => self.id(),
        }
    }

    pub(crate) fn currency_conversion(&self) -> Option<ModuleConversion> {
        match self {
            Self::Accounting(_) => None,
            Self::ExchangeRates(module) => Some(ModuleConversion::ExchangeRates(*module)),
            Self::DocumentsTypst(_) => None,
            Self::DocumentsText(_) => None,
        }
    }

    pub(crate) fn id(&self) -> &'static str {
        match self {
            Self::Accounting(module) => Capability::id(module),
            Self::ExchangeRates(module) => Capability::id(module),
            Self::DocumentsTypst(module) => Capability::id(module),
            Self::DocumentsText(module) => Capability::id(module),
        }
    }

    pub(crate) fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        match self {
            Self::Accounting(module) => Capability::migrations(module),
            Self::ExchangeRates(module) => Capability::migrations(module),
            Self::DocumentsTypst(module) => Capability::migrations(module),
            Self::DocumentsText(module) => Capability::migrations(module),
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
            Self::DocumentsTypst(module) => Capability::activate(module, tx, context).await,
            Self::DocumentsText(module) => Capability::activate(module, tx, context).await,
        }?;
        self.register_tables(tx, context).await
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
            Self::DocumentsTypst(module) => {
                Capability::validate_deactivation(module, tx, context).await
            }
            Self::DocumentsText(module) => {
                Capability::validate_deactivation(module, tx, context).await
            }
        }
    }

    pub(crate) fn profile_blueprint(&self) -> Option<ModuleBlueprint> {
        match self {
            Self::Accounting(module) => {
                Capability::profile_blueprint(module).map(ModuleBlueprint::Accounting)
            }
            Self::ExchangeRates(module) => {
                Capability::profile_blueprint(module).map(ModuleBlueprint::ExchangeRates)
            }
            Self::DocumentsTypst(module) => {
                Capability::profile_blueprint(module).map(ModuleBlueprint::DocumentsTypst)
            }
            Self::DocumentsText(module) => {
                Capability::profile_blueprint(module).map(ModuleBlueprint::DocumentsText)
            }
        }
    }

    pub(crate) fn column_roles(&self) -> &'static [super::ColumnRole] {
        match self {
            Self::Accounting(module) => Capability::column_roles(module),
            Self::ExchangeRates(module) => Capability::column_roles(module),
            Self::DocumentsTypst(module) => Capability::column_roles(module),
            Self::DocumentsText(module) => Capability::column_roles(module),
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
            Self::DocumentsTypst(module) => {
                Capability::allows_system_column_alias(module, canonical_alias)
            }
            Self::DocumentsText(module) => {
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
            Self::DocumentsTypst(module) => {
                Capability::resolve_column_role(module, tx, table_definition_id, role).await
            }
            Self::DocumentsText(module) => {
                Capability::resolve_column_role(module, tx, table_definition_id, role).await
            }
        }
    }

    pub(crate) fn operations(&self) -> &'static [&'static str] {
        match self {
            Self::Accounting(module) => Capability::operations(module),
            Self::ExchangeRates(module) => Capability::operations(module),
            Self::DocumentsTypst(module) => Capability::operations(module),
            Self::DocumentsText(module) => Capability::operations(module),
        }
    }

    pub(crate) fn column_types(&self) -> &'static [ColumnTypeSpec] {
        match self {
            Self::Accounting(module) => Capability::column_types(module),
            Self::ExchangeRates(module) => Capability::column_types(module),
            Self::DocumentsTypst(module) => Capability::column_types(module),
            Self::DocumentsText(module) => Capability::column_types(module),
        }
    }

    pub(crate) fn storage_type(&self, field_type: &str) -> Option<&'static str> {
        match self {
            Self::Accounting(module) => Capability::storage_type(module, field_type),
            Self::ExchangeRates(module) => Capability::storage_type(module, field_type),
            Self::DocumentsTypst(module) => Capability::storage_type(module, field_type),
            Self::DocumentsText(module) => Capability::storage_type(module, field_type),
        }
    }

    pub(crate) fn validation_type(&self, field_type: &str) -> Option<&'static str> {
        match self {
            Self::Accounting(module) => Capability::validation_type(module, field_type),
            Self::ExchangeRates(module) => Capability::validation_type(module, field_type),
            Self::DocumentsTypst(module) => Capability::validation_type(module, field_type),
            Self::DocumentsText(module) => Capability::validation_type(module, field_type),
        }
    }

    pub(crate) fn intrinsic_options(&self, field_type: &str) -> Option<IntrinsicOptions> {
        match self {
            Self::Accounting(module) => Capability::intrinsic_options(module, field_type),
            Self::ExchangeRates(module) => Capability::intrinsic_options(module, field_type),
            Self::DocumentsTypst(module) => Capability::intrinsic_options(module, field_type),
            Self::DocumentsText(module) => Capability::intrinsic_options(module, field_type),
        }
    }

    pub(crate) fn decimal_type(&self, field_type: &str) -> bool {
        match self {
            Self::Accounting(module) => Capability::decimal_type(module, field_type),
            Self::ExchangeRates(module) => Capability::decimal_type(module, field_type),
            Self::DocumentsTypst(module) => Capability::decimal_type(module, field_type),
            Self::DocumentsText(module) => Capability::decimal_type(module, field_type),
        }
    }

    pub(crate) fn column_semantics(&self, field_type: &str) -> Option<ColumnSemantics> {
        match self {
            Self::Accounting(module) => Capability::column_semantics(module, field_type),
            Self::ExchangeRates(module) => Capability::column_semantics(module, field_type),
            Self::DocumentsTypst(module) => Capability::column_semantics(module, field_type),
            Self::DocumentsText(module) => Capability::column_semantics(module, field_type),
        }
    }

    pub(crate) fn validate_declarations(&self, columns: &[ColumnDefinition]) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => Capability::validate_declarations(module, columns),
            Self::ExchangeRates(module) => Capability::validate_declarations(module, columns),
            Self::DocumentsTypst(module) => Capability::validate_declarations(module, columns),
            Self::DocumentsText(module) => Capability::validate_declarations(module, columns),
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
            Self::DocumentsTypst(module) => Capability::expand_column(module, column, context),
            Self::DocumentsText(module) => Capability::expand_column(module, column, context),
        }
    }



    pub(crate) fn indexes(&self, context: &IndexContext<'_>) -> Result<Vec<String>, Status> {
        match self {
            Self::Accounting(module) => Capability::indexes(module, context),
            Self::ExchangeRates(module) => Capability::indexes(module, context),
            Self::DocumentsTypst(module) => Capability::indexes(module, context),
            Self::DocumentsText(module) => Capability::indexes(module, context),
        }
    }

    pub(crate) fn reserved_tables(&self) -> &'static [&'static str] {
        match self {
            Self::Accounting(module) => Capability::reserved_tables(module),
            Self::ExchangeRates(module) => Capability::reserved_tables(module),
            Self::DocumentsTypst(module) => Capability::reserved_tables(module),
            Self::DocumentsText(module) => Capability::reserved_tables(module),
        }
    }

    pub(crate) fn row_write_tables(&self) -> &'static [&'static str] {
        match self {
            Self::Accounting(module) => Capability::row_write_tables(module),
            Self::ExchangeRates(module) => Capability::row_write_tables(module),
            Self::DocumentsTypst(module) => Capability::row_write_tables(module),
            Self::DocumentsText(module) => Capability::row_write_tables(module),
        }
    }

    pub(crate) fn system_tables(&self) -> &'static [super::SystemTablePolicy] {
        match self {
            Self::Accounting(module) => Capability::system_tables(module),
            Self::ExchangeRates(module) => Capability::system_tables(module),
            Self::DocumentsTypst(module) => Capability::system_tables(module),
            Self::DocumentsText(module) => Capability::system_tables(module),
        }
    }

    pub(crate) fn column_presentation(
        &self,
        context: &super::ColumnPresentationContext<'_>,
    ) -> super::ColumnPresentation {
        match self {
            Self::Accounting(module) => Capability::column_presentation(module, context),
            Self::ExchangeRates(module) => Capability::column_presentation(module, context),
            Self::DocumentsTypst(module) => Capability::column_presentation(module, context),
            Self::DocumentsText(module) => Capability::column_presentation(module, context),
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
            Self::DocumentsTypst(module) => {
                Capability::column_metadata(module, pool, table_definition_ids).await
            }
            Self::DocumentsText(module) => {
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
            Self::DocumentsTypst(module) => {
                Capability::column_restrictions(module, connection, table_definition_id).await
            }
            Self::DocumentsText(module) => {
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
            Self::DocumentsTypst(module) => {
                Capability::remove_columns(module, tx, table_definition_id, physicals).await
            }
            Self::DocumentsText(module) => {
                Capability::remove_columns(module, tx, table_definition_id, physicals).await
            }
        }
    }

    pub(crate) fn validate_table_rename(&self, new_name: &str) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => Capability::validate_table_rename(module, new_name),
            Self::ExchangeRates(module) => Capability::validate_table_rename(module, new_name),
            Self::DocumentsTypst(module) => Capability::validate_table_rename(module, new_name),
            Self::DocumentsText(module) => Capability::validate_table_rename(module, new_name),
        }
    }

    pub(crate) fn uses_definition(&self, request: &PostTableDefinitionRequest) -> bool {
        match self {
            Self::Accounting(module) => module.uses_definition(request),
            Self::ExchangeRates(module) => module.uses_definition(request),
            Self::DocumentsTypst(module) => module.uses_definition(request),
            Self::DocumentsText(module) => module.uses_definition(request),
        }
    }

    pub(crate) fn prepare_definition(
        &self,
        request: &mut PostTableDefinitionRequest,
        global: bool,
    ) -> Result<ModuleDefinition, Status> {
        match self {
            Self::Accounting(module) => {
                Capability::prepare_definition(module, request, global)
                    .map(|state| ModuleDefinition::Accounting(*module, state))
            }
            Self::ExchangeRates(module) => {
                Capability::prepare_definition(module, request, global)
                    .map(|state| ModuleDefinition::ExchangeRates(*module, state))
            }
            Self::DocumentsTypst(module) => {
                Capability::prepare_definition(module, request, global)
                    .map(|state| ModuleDefinition::DocumentsTypst(*module, state))
            }
            Self::DocumentsText(module) => {
                Capability::prepare_definition(module, request, global)
                    .map(|state| ModuleDefinition::DocumentsText(*module, state))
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
            Self::DocumentsTypst(module) => Capability::validate_public_definition(module, request),
            Self::DocumentsText(module) => Capability::validate_public_definition(module, request),
        }
    }

    pub(crate) fn unprepared_definition(&self) -> ModuleDefinition {
        match self {
            Self::Accounting(module) => {
                ModuleDefinition::Accounting(*module, None)
            }
            Self::ExchangeRates(module) => {
                ModuleDefinition::ExchangeRates(*module, None)
            }
            Self::DocumentsTypst(module) => {
                ModuleDefinition::DocumentsTypst(*module, None)
            }
            Self::DocumentsText(module) => {
                ModuleDefinition::DocumentsText(*module, None)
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
            Self::DocumentsTypst(module) => {
                Capability::authorize_structured_search(
                    module,
                    pool,
                    role,
                    profile_name,
                    canonical_table_name,
                )
                .await
            }
            Self::DocumentsText(module) => {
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
            Self::DocumentsTypst(module) => {
                Capability::search_text_column(module, canonical_table_name)
            }
            Self::DocumentsText(module) => {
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
            Self::DocumentsTypst(module) => {
                Ok(Capability::public_projections(module, pool, context)
                    .await?
                    .into_iter()
                    .map(ModulePublicProjection::DocumentsTypst)
                    .collect())
            }
            Self::DocumentsText(module) => {
                Ok(Capability::public_projections(module, pool, context)
                    .await?
                    .into_iter()
                    .map(ModulePublicProjection::DocumentsText)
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
            Self::DocumentsTypst(module) => Ok(Capability::index_projections(
                module,
                connection,
                profile_name,
                table_definition_id,
            )
            .await?
            .into_iter()
            .map(ModuleIndexProjection::DocumentsTypst)
            .collect()),
            Self::DocumentsText(module) => Ok(Capability::index_projections(
                module,
                connection,
                profile_name,
                table_definition_id,
            )
            .await?
            .into_iter()
            .map(ModuleIndexProjection::DocumentsText)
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
            Self::DocumentsTypst(module) => {
                Ok(
                    Capability::value_bindings(module, connection, table_definition_id)
                        .await?
                        .into_iter()
                        .map(ModuleValueBinding::DocumentsTypst)
                        .collect(),
                )
            }
            Self::DocumentsText(module) => {
                Ok(
                    Capability::value_bindings(module, connection, table_definition_id)
                        .await?
                        .into_iter()
                        .map(ModuleValueBinding::DocumentsText)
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
            Self::DocumentsTypst(module) => {
                Capability::profile_copy(module, tx, phase, context).await
            }
            Self::DocumentsText(module) => {
                Capability::profile_copy(module, tx, phase, context).await
            }
        }?;
        if matches!(phase, super::ProfileCopyPhase::ProfileCreated | super::ProfileCopyPhase::BeforeTables) {
            self.register_tables(tx, super::ModuleContext {
                schema_id: context.target_schema_id,
                profile_name: context.target_profile_name,
                global: false,
            }).await?;
        }
        Ok(())
    }

    pub(crate) async fn bootstrap(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: super::ModuleContext<'_>,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => Capability::bootstrap(module, tx, context).await,
            Self::ExchangeRates(module) => Capability::bootstrap(module, tx, context).await,
            Self::DocumentsTypst(module) => Capability::bootstrap(module, tx, context).await,
            Self::DocumentsText(module) => Capability::bootstrap(module, tx, context).await,
        }?;
        self.register_tables(tx, context).await
    }

    pub(crate) async fn delete_profile(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => Capability::delete_profile(module, tx, schema_id).await,
            Self::ExchangeRates(module) => Capability::delete_profile(module, tx, schema_id).await,
            Self::DocumentsTypst(module) => Capability::delete_profile(module, tx, schema_id).await,
            Self::DocumentsText(module) => Capability::delete_profile(module, tx, schema_id).await,
        }
    }

    pub(crate) async fn row_input(
        &self,
        pool: &PgPool,
        input: &mut RowInput<'_>,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => {
                let options = match input.options {
                    Some(ModuleRowOptions::Accounting(options)) => Some(options),
                    None => None,
                };
                let mut input = input.with_options(options);
                Capability::row_input(module, pool, &mut input).await
            }
            Self::ExchangeRates(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::row_input(module, pool, &mut input).await
            }
            Self::DocumentsTypst(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::row_input(module, pool, &mut input).await
            }
            Self::DocumentsText(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::row_input(module, pool, &mut input).await
            }
        }
    }

    pub(crate) async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_>,
    ) -> Result<Option<ModuleWriteOutput>, Status> {
        match self {
            Self::Accounting(module) => {
                let options = match context.options {
                    Some(ModuleRowOptions::Accounting(options)) => Some(options),
                    None => None,
                };
                let context = context.with_options(options);
                Capability::row(module, tx, phase, &context).await
                    .map(|output| output.map(|output| ModuleWriteOutput::Accounting(*module, output)))
            }
            Self::ExchangeRates(module) => {
                let options = None;
                let context = context.with_options(options);
                Capability::row(module, tx, phase, &context).await
                    .map(|output| output.map(|output| ModuleWriteOutput::ExchangeRates(*module, output)))
            }
            Self::DocumentsTypst(module) => {
                let options = None;
                let context = context.with_options(options);
                Capability::row(module, tx, phase, &context).await
                    .map(|output| output.map(|output| ModuleWriteOutput::DocumentsTypst(*module, output)))
            }
            Self::DocumentsText(module) => {
                let options = None;
                let context = context.with_options(options);
                Capability::row(module, tx, phase, &context).await
                    .map(|output| output.map(|output| ModuleWriteOutput::DocumentsText(*module, output)))
            }
        }
    }

    pub(crate) async fn prepare_write(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        input: &mut RowInput<'_>,
    ) -> Result<ModuleWriteState, Status> {
        match self {
            Self::Accounting(module) => {
                let options = match input.options {
                    Some(ModuleRowOptions::Accounting(options)) => Some(options),
                    None => None,
                };
                let mut input = input.with_options(options);
                Capability::prepare_write(module, tx, &mut input).await
                    .map(|state| ModuleWriteState::Accounting(*module, state))
            }
            Self::ExchangeRates(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::prepare_write(module, tx, &mut input).await
                    .map(|state| ModuleWriteState::ExchangeRates(*module, state))
            }
            Self::DocumentsTypst(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::prepare_write(module, tx, &mut input).await
                    .map(|state| ModuleWriteState::DocumentsTypst(*module, state))
            }
            Self::DocumentsText(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::prepare_write(module, tx, &mut input).await
                    .map(|state| ModuleWriteState::DocumentsText(*module, state))
            }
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
            Self::DocumentsTypst(module) => {
                Capability::execute(module, tx, context, operation, input).await
            }
            Self::DocumentsText(module) => {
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

pub(crate) enum ModuleBlueprint {
    Accounting(<AccountingCapability as Capability>::ProfileBlueprint),
    ExchangeRates(<ExchangeRatesCapability as Capability>::ProfileBlueprint),
    DocumentsTypst(<TypstCapability as Capability>::ProfileBlueprint),
    DocumentsText(<TextCapability as Capability>::ProfileBlueprint),
}

impl ModuleBlueprint {
    pub(crate) fn template_count(&self, settings: &BlueprintSettings) -> Result<usize, Status> {
        match self {
            Self::Accounting(module) => ProfileBlueprint::template_count(module, settings),
            Self::ExchangeRates(module) => ProfileBlueprint::template_count(module, settings),
            Self::DocumentsTypst(module) => ProfileBlueprint::template_count(module, settings),
            Self::DocumentsText(module) => ProfileBlueprint::template_count(module, settings),
        }
    }

    pub(crate) fn validate_tables(&self, settings: &BlueprintSettings, tables: &[TableContract]) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => ProfileBlueprint::validate_tables(module, settings, tables),
            Self::ExchangeRates(module) => ProfileBlueprint::validate_tables(module, settings, tables),
            Self::DocumentsTypst(module) => ProfileBlueprint::validate_tables(module, settings, tables),
            Self::DocumentsText(module) => ProfileBlueprint::validate_tables(module, settings, tables),
        }
    }

    pub(crate) fn fields(&self) -> &'static [&'static str] {
        match self {
            Self::Accounting(module) => ProfileBlueprint::fields(module),
            Self::ExchangeRates(module) => ProfileBlueprint::fields(module),
            Self::DocumentsTypst(module) => ProfileBlueprint::fields(module),
            Self::DocumentsText(module) => ProfileBlueprint::fields(module),
        }
    }

    pub(crate) fn table_fields(&self) -> &'static [&'static str] {
        match self {
            Self::Accounting(module) => ProfileBlueprint::table_fields(module),
            Self::ExchangeRates(module) => ProfileBlueprint::table_fields(module),
            Self::DocumentsTypst(module) => ProfileBlueprint::table_fields(module),
            Self::DocumentsText(module) => ProfileBlueprint::table_fields(module),
        }
    }

    pub(crate) fn provisioned_local_tables(&self) -> &'static [&'static str] {
        match self {
            Self::Accounting(module) => ProfileBlueprint::provisioned_local_tables(module),
            Self::ExchangeRates(module) => ProfileBlueprint::provisioned_local_tables(module),
            Self::DocumentsTypst(module) => ProfileBlueprint::provisioned_local_tables(module),
            Self::DocumentsText(module) => ProfileBlueprint::provisioned_local_tables(module),
        }
    }

    pub(crate) fn validate_table(
        &self,
        table: &super::TableContract,
        settings: &BlueprintSettings,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => ProfileBlueprint::validate_table(module, table, settings),
            Self::ExchangeRates(module) => {
                ProfileBlueprint::validate_table(module, table, settings)
            }
            Self::DocumentsTypst(module) => {
                ProfileBlueprint::validate_table(module, table, settings)
            }
            Self::DocumentsText(module) => {
                ProfileBlueprint::validate_table(module, table, settings)
            }
        }
    }

    pub(crate) fn binding_column(
        &self,
        settings: &BlueprintSettings,
        role: &str,
    ) -> Result<Option<String>, Status> {
        match self {
            Self::Accounting(module) => ProfileBlueprint::binding_column(module, settings, role),
            Self::ExchangeRates(module) => {
                ProfileBlueprint::binding_column(module, settings, role)
            }
            Self::DocumentsTypst(module) => {
                ProfileBlueprint::binding_column(module, settings, role)
            }
            Self::DocumentsText(module) => {
                ProfileBlueprint::binding_column(module, settings, role)
            }
        }
    }

    pub(crate) fn validate(&self, settings: &BlueprintSettings) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => ProfileBlueprint::validate(module, settings),
            Self::ExchangeRates(module) => ProfileBlueprint::validate(module, settings),
            Self::DocumentsTypst(module) => ProfileBlueprint::validate(module, settings),
            Self::DocumentsText(module) => ProfileBlueprint::validate(module, settings),
        }
    }

    pub(crate) fn normalize(
        &self,
        settings: BlueprintSettings,
    ) -> Result<BlueprintSettings, Status> {
        match self {
            Self::Accounting(module) => ProfileBlueprint::normalize(module, settings),
            Self::ExchangeRates(module) => ProfileBlueprint::normalize(module, settings),
            Self::DocumentsTypst(module) => ProfileBlueprint::normalize(module, settings),
            Self::DocumentsText(module) => ProfileBlueprint::normalize(module, settings),
        }
    }

    pub(crate) fn normalize_table(
        &self,
        settings: BlueprintSettings,
    ) -> Result<BlueprintSettings, Status> {
        match self {
            Self::Accounting(module) => ProfileBlueprint::normalize_table(module, settings),
            Self::ExchangeRates(module) => ProfileBlueprint::normalize_table(module, settings),
            Self::DocumentsTypst(module) => ProfileBlueprint::normalize_table(module, settings),
            Self::DocumentsText(module) => ProfileBlueprint::normalize_table(module, settings),
        }
    }

    pub(crate) async fn export(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        table_ids: &[i64],
    ) -> Result<BlueprintSettings, Status> {
        match self {
            Self::Accounting(module) => ProfileBlueprint::export(module, tx, schema_id, table_ids).await,
            Self::ExchangeRates(module) => ProfileBlueprint::export(module, tx, schema_id, table_ids).await,
            Self::DocumentsTypst(module) => ProfileBlueprint::export(module, tx, schema_id, table_ids).await,
            Self::DocumentsText(module) => ProfileBlueprint::export(module, tx, schema_id, table_ids).await,
        }
    }

    pub(crate) async fn export_table(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table_id: i64,
    ) -> Result<BlueprintSettings, Status> {
        match self {
            Self::Accounting(module) => ProfileBlueprint::export_table(module, tx, table_id).await,
            Self::ExchangeRates(module) => {
                ProfileBlueprint::export_table(module, tx, table_id).await
            }
            Self::DocumentsTypst(module) => {
                ProfileBlueprint::export_table(module, tx, table_id).await
            }
            Self::DocumentsText(module) => {
                ProfileBlueprint::export_table(module, tx, table_id).await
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
                ProfileBlueprint::table_dependencies(module, tx, schema_id, table).await
            }
            Self::ExchangeRates(module) => {
                ProfileBlueprint::table_dependencies(module, tx, schema_id, table).await
            }
            Self::DocumentsTypst(module) => {
                ProfileBlueprint::table_dependencies(module, tx, schema_id, table).await
            }
            Self::DocumentsText(module) => {
                ProfileBlueprint::table_dependencies(module, tx, schema_id, table).await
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
                ProfileBlueprint::plan(module, tx, context, settings).await
            }
            Self::ExchangeRates(module) => {
                ProfileBlueprint::plan(module, tx, context, settings).await
            }
            Self::DocumentsTypst(module) => {
                ProfileBlueprint::plan(module, tx, context, settings).await
            }
            Self::DocumentsText(module) => {
                ProfileBlueprint::plan(module, tx, context, settings).await
            }
        }
    }

    pub(crate) async fn apply(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: BlueprintImportPhase,
        context: &BlueprintImportContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<BlueprintApplyResult, Status> {
        match self {
            Self::Accounting(module) => {
                ProfileBlueprint::apply(module, tx, phase, context, settings).await
            }
            Self::ExchangeRates(module) => {
                ProfileBlueprint::apply(module, tx, phase, context, settings).await
            }
            Self::DocumentsTypst(module) => {
                ProfileBlueprint::apply(module, tx, phase, context, settings).await
            }
            Self::DocumentsText(module) => {
                ProfileBlueprint::apply(module, tx, phase, context, settings).await
            }
        }
    }
}

pub(crate) enum ModuleValueBinding {
    Accounting(<AccountingCapability as Capability>::ValueBinding),
    ExchangeRates(<ExchangeRatesCapability as Capability>::ValueBinding),
    DocumentsTypst(<TypstCapability as Capability>::ValueBinding),
    DocumentsText(<TextCapability as Capability>::ValueBinding),
}

impl ModuleValueBinding {
    pub(crate) fn add_input_names(&self, names: &mut ColumnNames) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => ValueBinding::add_input_names(module, names),
            Self::ExchangeRates(module) => ValueBinding::add_input_names(module, names),
            Self::DocumentsTypst(module) => ValueBinding::add_input_names(module, names),
            Self::DocumentsText(module) => ValueBinding::add_input_names(module, names),
        }
    }

    pub(crate) fn expose_name<'a>(&'a self, name: &'a str) -> &'a str {
        match self {
            Self::Accounting(module) => ValueBinding::expose_name(module, name),
            Self::ExchangeRates(module) => ValueBinding::expose_name(module, name),
            Self::DocumentsTypst(module) => ValueBinding::expose_name(module, name),
            Self::DocumentsText(module) => ValueBinding::expose_name(module, name),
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
            Self::DocumentsTypst(module) => {
                ValueBinding::expose_output(module, pool, profile_name, record_id, data).await
            }
            Self::DocumentsText(module) => {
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
            Self::DocumentsTypst(module) => {
                ValueBinding::expose_search_output(module, pool, profile_name, data).await
            }
            Self::DocumentsText(module) => {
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
            Self::DocumentsTypst(module) => {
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
            Self::DocumentsText(module) => {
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
    DocumentsTypst(<TypstCapability as Capability>::IndexProjection),
    DocumentsText(<TextCapability as Capability>::IndexProjection),
}

impl IndexProjection for ModuleIndexProjection {
    fn apply(
        &self,
        row_id: i64,
        row: &mut crate::catalog::shared::row_data::PhysicalRow<serde_json::Value>,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => module.apply(row_id, row),
            Self::ExchangeRates(module) => IndexProjection::apply(module, row_id, row),
            Self::DocumentsTypst(module) => IndexProjection::apply(module, row_id, row),
            Self::DocumentsText(module) => IndexProjection::apply(module, row_id, row),
        }
    }
}

pub(crate) enum ModulePublicProjection {
    Accounting(<AccountingCapability as Capability>::PublicProjection),
    ExchangeRates(<ExchangeRatesCapability as Capability>::PublicProjection),
    DocumentsTypst(<TypstCapability as Capability>::PublicProjection),
    DocumentsText(<TextCapability as Capability>::PublicProjection),
}

impl PublicProjection for ModulePublicProjection {
    fn apply(&self, row_id: i64, output: &mut serde_json::Value) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => module.apply(row_id, output),
            Self::ExchangeRates(module) => PublicProjection::apply(module, row_id, output),
            Self::DocumentsTypst(module) => PublicProjection::apply(module, row_id, output),
            Self::DocumentsText(module) => PublicProjection::apply(module, row_id, output),
        }
    }
    fn row_display_columns(&self, columns: &[String]) -> Option<Vec<String>> {
        match self {
            Self::Accounting(module) => module.row_display_columns(columns),
            Self::ExchangeRates(module) => module.row_display_columns(columns),
            Self::DocumentsTypst(module) => module.row_display_columns(columns),
            Self::DocumentsText(module) => module.row_display_columns(columns),
        }
    }
}


pub(crate) enum ModuleDefinition {
    Accounting(AccountingCapability, Option<<AccountingCapability as Capability>::DefinitionState>),
    ExchangeRates(ExchangeRatesCapability, Option<<ExchangeRatesCapability as Capability>::DefinitionState>),
    DocumentsTypst(TypstCapability, Option<<TypstCapability as Capability>::DefinitionState>),
    DocumentsText(TextCapability, Option<<TextCapability as Capability>::DefinitionState>),
}

impl std::fmt::Debug for ModuleDefinition {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Accounting(_, _) => formatter.write_str("Accounting"),
            Self::ExchangeRates(_, _) => formatter.write_str("ExchangeRates"),
            Self::DocumentsTypst(_, _) => formatter.write_str("DocumentsTypst"),
            Self::DocumentsText(_, _) => formatter.write_str("DocumentsText"),
        }
    }
}

pub(crate) enum ModuleWriteState {
    Accounting(AccountingCapability, Option<<AccountingCapability as Capability>::WriteState>),
    ExchangeRates(ExchangeRatesCapability, Option<<ExchangeRatesCapability as Capability>::WriteState>),
    DocumentsTypst(TypstCapability, Option<<TypstCapability as Capability>::WriteState>),
    DocumentsText(TextCapability, Option<<TextCapability as Capability>::WriteState>),
}

impl std::fmt::Debug for ModuleWriteState {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Accounting(_, _) => formatter.write_str("Accounting"),
            Self::ExchangeRates(_, _) => formatter.write_str("ExchangeRates"),
            Self::DocumentsTypst(_, _) => formatter.write_str("DocumentsTypst"),
            Self::DocumentsText(_, _) => formatter.write_str("DocumentsText"),
        }
    }
}

pub(crate) enum ModuleWriteOutput {
    Accounting(AccountingCapability, <AccountingCapability as Capability>::WriteOutput),
    ExchangeRates(ExchangeRatesCapability, <ExchangeRatesCapability as Capability>::WriteOutput),
    DocumentsTypst(TypstCapability, <TypstCapability as Capability>::WriteOutput),
    DocumentsText(TextCapability, <TextCapability as Capability>::WriteOutput),
}

impl std::fmt::Debug for ModuleWriteOutput {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Accounting(_, _) => formatter.write_str("Accounting"),
            Self::ExchangeRates(_, _) => formatter.write_str("ExchangeRates"),
            Self::DocumentsTypst(_, _) => formatter.write_str("DocumentsTypst"),
            Self::DocumentsText(_, _) => formatter.write_str("DocumentsText"),
        }
    }
}

impl ModuleDefinition {
    pub(crate) fn module_id(&self) -> &'static str {
        match self {
            Self::Accounting(module, _) => module.id(),
            Self::ExchangeRates(module, _) => module.id(),
            Self::DocumentsTypst(module, _) => module.id(),
            Self::DocumentsText(module, _) => module.id(),
        }
    }

    pub(crate) fn definition_column_names(&self, names: &mut HashSet<String>) {
        match self {
            Self::Accounting(module, state) => Capability::definition_column_names(module, state.as_ref(), names),
            Self::ExchangeRates(module, state) => Capability::definition_column_names(module, state.as_ref(), names),
            Self::DocumentsTypst(module, state) => Capability::definition_column_names(module, state.as_ref(), names),
            Self::DocumentsText(module, state) => Capability::definition_column_names(module, state.as_ref(), names),
        }
    }

    pub(crate) fn column_policy(&self, column: &ColumnDefinition) -> Result<ColumnPolicy, Status> {
        match self {
            Self::Accounting(module, state) => Capability::column_policy(module, column, state.as_ref()),
            Self::ExchangeRates(module, state) => Capability::column_policy(module, column, state.as_ref()),
            Self::DocumentsTypst(module, state) => Capability::column_policy(module, column, state.as_ref()),
            Self::DocumentsText(module, state) => Capability::column_policy(module, column, state.as_ref()),
        }
    }

    pub(crate) async fn definition(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: DefinitionPhase,
        table: DefinitionContext<'_>,
        columns: &[ManagedColumnDefinition],
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module, state) => Capability::definition(module, tx, phase, table, columns, state.as_ref()).await,
            Self::ExchangeRates(module, state) => Capability::definition(module, tx, phase, table, columns, state.as_ref()).await,
            Self::DocumentsTypst(module, state) => Capability::definition(module, tx, phase, table, columns, state.as_ref()).await,
            Self::DocumentsText(module, state) => Capability::definition(module, tx, phase, table, columns, state.as_ref()).await,
        }
    }
}

impl ModuleWriteState {
    pub(crate) fn storage_error(&self, error: &sqlx::Error) -> Option<Status> {
        match self {
            Self::Accounting(module, state) => Capability::storage_error(module, error, state.as_ref()),
            Self::ExchangeRates(module, state) => Capability::storage_error(module, error, state.as_ref()),
            Self::DocumentsTypst(module, state) => Capability::storage_error(module, error, state.as_ref()),
            Self::DocumentsText(module, state) => Capability::storage_error(module, error, state.as_ref()),
        }
    }
}

impl ModuleWriteOutput {
    pub(crate) fn decorate_response(&self, response: &mut RowResponse<'_>) {
        match self {
            Self::Accounting(module, state) => Capability::decorate_response(module, state, response),
            Self::ExchangeRates(module, state) => Capability::decorate_response(module, state, response),
            Self::DocumentsTypst(module, state) => Capability::decorate_response(module, state, response),
            Self::DocumentsText(module, state) => Capability::decorate_response(module, state, response),
        }
    }
}

pub(crate) enum ModuleRowOptions {
    Accounting(<AccountingCapability as Capability>::RowOptions),
}

impl ModuleRowOptions {
    pub(crate) fn module_id(&self) -> &'static str {
        match self {
            Self::Accounting(_) => AccountingCapability.id(),
        }
    }
}

impl std::fmt::Debug for ModuleRowOptions {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("ModuleRowOptions").field("module", &self.module_id()).finish()
    }
}

pub(crate) enum RowOptionsRequest {
    Accounting(crate::currency_conversion::CurrencyConversionOptions),
}

impl RowOptionsRequest {
    pub(crate) fn module_id(&self) -> &'static str {
        match self {
            Self::Accounting(_) => AccountingCapability.id(),
        }
    }

    pub(crate) fn prepare(&self) -> RowOptions {
        match self {
            Self::Accounting(selection) => {
                let (options, fingerprint) = AccountingCapability.row_options(selection);
                RowOptions::new(ModuleRowOptions::Accounting(options), fingerprint)
            }
        }
    }
}
