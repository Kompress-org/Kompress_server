use std::collections::HashSet;

use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::*;
use crate::capabilities::contracts::{BlueprintOperation, BlueprintStep};
use crate::capabilities::TableContract;
use common::blueprint::{BlueprintSettings, TableDeclaration};
use serde::Serialize;

use crate::modules::accounting::capability::AccountingCapability;
use crate::modules::documents_text::TextCapability;
use crate::modules::documents_typst::TypstCapability;
use crate::modules::einvoicing::EinvoicingCapability;
use crate::modules::exchange_rates::application::capability::ExchangeRatesCapability;
use crate::modules::pricing::PricingCapability;
use crate::modules::sales::SalesCapability;
use crate::modules::single_entry_accounting::capability::SingleEntryAccountingCapability;
use crate::modules::connect_tables::ConnectTablesCapability;
use crate::modules::warehouse_dispatch::WarehouseDispatchCapability;
use crate::modules::xml::XmlCapability;

pub(crate) enum ModuleBlueprint {
    Accounting(<AccountingCapability as Capability>::ProfileBlueprint),
    ExchangeRates(<ExchangeRatesCapability as Capability>::ProfileBlueprint),
    Pricing(<PricingCapability as Capability>::ProfileBlueprint),
    ConnectTables(<ConnectTablesCapability as Capability>::ProfileBlueprint),
    WarehouseDispatch(<WarehouseDispatchCapability as Capability>::ProfileBlueprint),
    Xml(<XmlCapability as Capability>::ProfileBlueprint),
    Einvoicing(<EinvoicingCapability as Capability>::ProfileBlueprint),
    Sales(<SalesCapability as Capability>::ProfileBlueprint),
    DocumentsTypst(<TypstCapability as Capability>::ProfileBlueprint),
    DocumentsText(<TextCapability as Capability>::ProfileBlueprint),
    SingleEntryAccounting(<SingleEntryAccountingCapability as Capability>::ProfileBlueprint),
}

#[derive(Serialize)]
pub(crate) enum ModuleImportPlan {
    Accounting(Vec<BlueprintStep<<<AccountingCapability as Capability>::ProfileBlueprint as ProfileBlueprint>::ImportOperation>>),
    ExchangeRates(Vec<BlueprintStep<<<ExchangeRatesCapability as Capability>::ProfileBlueprint as ProfileBlueprint>::ImportOperation>>),
    Pricing(Vec<BlueprintStep<<<PricingCapability as Capability>::ProfileBlueprint as ProfileBlueprint>::ImportOperation>>),
    ConnectTables(Vec<BlueprintStep<<<ConnectTablesCapability as Capability>::ProfileBlueprint as ProfileBlueprint>::ImportOperation>>),
    WarehouseDispatch(Vec<BlueprintStep<<<WarehouseDispatchCapability as Capability>::ProfileBlueprint as ProfileBlueprint>::ImportOperation>>),
    Xml(Vec<BlueprintStep<<<XmlCapability as Capability>::ProfileBlueprint as ProfileBlueprint>::ImportOperation>>),
    Einvoicing(Vec<BlueprintStep<<<EinvoicingCapability as Capability>::ProfileBlueprint as ProfileBlueprint>::ImportOperation>>),
    Sales(Vec<BlueprintStep<<<SalesCapability as Capability>::ProfileBlueprint as ProfileBlueprint>::ImportOperation>>),
    DocumentsTypst(Vec<BlueprintStep<<<TypstCapability as Capability>::ProfileBlueprint as ProfileBlueprint>::ImportOperation>>),
    DocumentsText(Vec<BlueprintStep<<<TextCapability as Capability>::ProfileBlueprint as ProfileBlueprint>::ImportOperation>>),
    SingleEntryAccounting(Vec<BlueprintStep<<<SingleEntryAccountingCapability as Capability>::ProfileBlueprint as ProfileBlueprint>::ImportOperation>>),
}

impl ModuleImportPlan {
    pub(crate) fn actions(&self) -> Vec<BlueprintAction> {
        match self {
            Self::Accounting(steps) => steps.iter().map(BlueprintStep::action).collect(),
            Self::ExchangeRates(steps) => steps.iter().map(BlueprintStep::action).collect(),
            Self::Pricing(steps) => steps.iter().map(BlueprintStep::action).collect(),
            Self::ConnectTables(steps) => steps.iter().map(BlueprintStep::action).collect(),
            Self::WarehouseDispatch(steps) => steps.iter().map(BlueprintStep::action).collect(),
            Self::Xml(steps) => steps.iter().map(BlueprintStep::action).collect(),
            Self::Einvoicing(steps) => steps.iter().map(BlueprintStep::action).collect(),
            Self::Sales(steps) => steps.iter().map(BlueprintStep::action).collect(),
            Self::DocumentsTypst(steps) | Self::DocumentsText(steps) => {
                steps.iter().map(BlueprintStep::action).collect()
            }
            Self::SingleEntryAccounting(steps) => steps.iter().map(BlueprintStep::action).collect(),
        }
    }

    async fn execute(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: BlueprintImportPhase,
        context: &BlueprintImportContext<'_>,
    ) -> Result<BlueprintApplyResult, Status> {
        async fn execute_steps<T: BlueprintOperation>(
            steps: &[BlueprintStep<T>],
            tx: &mut Transaction<'_, Postgres>,
            phase: BlueprintImportPhase,
            context: &BlueprintImportContext<'_>,
        ) -> Result<BlueprintApplyResult, Status> {
            let mut result = BlueprintApplyResult::default();
            for step in steps {
                let applied = step.execute(tx, phase, context).await?;
                result.templates_created += applied.templates_created;
                result.templates_reused += applied.templates_reused;
                for (key, id) in applied.table_ids {
                    if result.table_ids.insert(key, id).is_some() {
                        return Err(crate::error::internal("Duplicate module table operation"));
                    }
                }
            }
            Ok(result)
        }
        match self {
            Self::Accounting(steps) => execute_steps(steps, tx, phase, context).await,
            Self::ExchangeRates(steps) => execute_steps(steps, tx, phase, context).await,
            Self::Pricing(steps) => execute_steps(steps, tx, phase, context).await,
            Self::ConnectTables(steps) => execute_steps(steps, tx, phase, context).await,
            Self::WarehouseDispatch(steps) => execute_steps(steps, tx, phase, context).await,
            Self::Xml(steps) => execute_steps(steps, tx, phase, context).await,
            Self::Einvoicing(steps) => execute_steps(steps, tx, phase, context).await,
            Self::Sales(steps) => execute_steps(steps, tx, phase, context).await,
            Self::DocumentsTypst(steps) | Self::DocumentsText(steps) => {
                execute_steps(steps, tx, phase, context).await
            }
            Self::SingleEntryAccounting(steps) => execute_steps(steps, tx, phase, context).await,
        }
    }
}

impl ModuleBlueprint {
    pub(crate) fn template_count(&self, settings: &BlueprintSettings) -> Result<usize, Status> {
        match self {
            Self::Accounting(module) => ProfileBlueprint::template_count(module, settings),
            Self::ExchangeRates(module) => ProfileBlueprint::template_count(module, settings),
            Self::Pricing(module) => ProfileBlueprint::template_count(module, settings),
            Self::ConnectTables(module) => ProfileBlueprint::template_count(module, settings),
            Self::WarehouseDispatch(module) => ProfileBlueprint::template_count(module, settings),
            Self::Xml(module) => ProfileBlueprint::template_count(module, settings),
            Self::Einvoicing(module) => ProfileBlueprint::template_count(module, settings),
            Self::Sales(module) => ProfileBlueprint::template_count(module, settings),
            Self::DocumentsTypst(module) => ProfileBlueprint::template_count(module, settings),
            Self::DocumentsText(module) => ProfileBlueprint::template_count(module, settings),
            Self::SingleEntryAccounting(module) => {
                ProfileBlueprint::template_count(module, settings)
            }
        }
    }

    pub(crate) fn validate_tables(
        &self,
        settings: &BlueprintSettings,
        tables: &[TableDeclaration],
        created: &crate::capabilities::CreatedTables,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => {
                ProfileBlueprint::validate_tables(module, settings, tables, created)
            }
            Self::ExchangeRates(module) => {
                ProfileBlueprint::validate_tables(module, settings, tables, created)
            }
            Self::Pricing(module) => {
                ProfileBlueprint::validate_tables(module, settings, tables, created)
            }
            Self::ConnectTables(module) => {
                ProfileBlueprint::validate_tables(module, settings, tables, created)
            }
            Self::WarehouseDispatch(module) => {
                ProfileBlueprint::validate_tables(module, settings, tables, created)
            }
            Self::Xml(module) => {
                ProfileBlueprint::validate_tables(module, settings, tables, created)
            }
            Self::Einvoicing(module) => {
                ProfileBlueprint::validate_tables(module, settings, tables, created)
            }
            Self::Sales(module) => {
                ProfileBlueprint::validate_tables(module, settings, tables, created)
            }
            Self::DocumentsTypst(module) => {
                ProfileBlueprint::validate_tables(module, settings, tables, created)
            }
            Self::DocumentsText(module) => {
                ProfileBlueprint::validate_tables(module, settings, tables, created)
            }
            Self::SingleEntryAccounting(module) => {
                ProfileBlueprint::validate_tables(module, settings, tables, created)
            }
        }
    }

    pub(crate) fn fields(&self) -> &'static [&'static str] {
        match self {
            Self::Accounting(module) => ProfileBlueprint::fields(module),
            Self::ExchangeRates(module) => ProfileBlueprint::fields(module),
            Self::Pricing(module) => ProfileBlueprint::fields(module),
            Self::ConnectTables(module) => ProfileBlueprint::fields(module),
            Self::WarehouseDispatch(module) => ProfileBlueprint::fields(module),
            Self::Xml(module) => ProfileBlueprint::fields(module),
            Self::Einvoicing(module) => ProfileBlueprint::fields(module),
            Self::Sales(module) => ProfileBlueprint::fields(module),
            Self::DocumentsTypst(module) => ProfileBlueprint::fields(module),
            Self::DocumentsText(module) => ProfileBlueprint::fields(module),
            Self::SingleEntryAccounting(module) => ProfileBlueprint::fields(module),
        }
    }

    pub(crate) fn table_fields(&self) -> &'static [&'static str] {
        match self {
            Self::Accounting(module) => ProfileBlueprint::table_fields(module),
            Self::ExchangeRates(module) => ProfileBlueprint::table_fields(module),
            Self::Pricing(module) => ProfileBlueprint::table_fields(module),
            Self::ConnectTables(module) => ProfileBlueprint::table_fields(module),
            Self::WarehouseDispatch(module) => ProfileBlueprint::table_fields(module),
            Self::Xml(module) => ProfileBlueprint::table_fields(module),
            Self::Einvoicing(module) => ProfileBlueprint::table_fields(module),
            Self::Sales(module) => ProfileBlueprint::table_fields(module),
            Self::DocumentsTypst(module) => ProfileBlueprint::table_fields(module),
            Self::DocumentsText(module) => ProfileBlueprint::table_fields(module),
            Self::SingleEntryAccounting(module) => ProfileBlueprint::table_fields(module),
        }
    }

    pub(crate) fn provisioned_local_tables(&self) -> &'static [&'static str] {
        match self {
            Self::Accounting(module) => ProfileBlueprint::provisioned_local_tables(module),
            Self::ExchangeRates(module) => ProfileBlueprint::provisioned_local_tables(module),
            Self::Pricing(module) => ProfileBlueprint::provisioned_local_tables(module),
            Self::ConnectTables(module) => ProfileBlueprint::provisioned_local_tables(module),
            Self::WarehouseDispatch(module) => ProfileBlueprint::provisioned_local_tables(module),
            Self::Xml(module) => ProfileBlueprint::provisioned_local_tables(module),
            Self::Einvoicing(module) => ProfileBlueprint::provisioned_local_tables(module),
            Self::Sales(module) => ProfileBlueprint::provisioned_local_tables(module),
            Self::DocumentsTypst(module) => ProfileBlueprint::provisioned_local_tables(module),
            Self::DocumentsText(module) => ProfileBlueprint::provisioned_local_tables(module),
            Self::SingleEntryAccounting(module) => {
                ProfileBlueprint::provisioned_local_tables(module)
            }
        }
    }

    pub(crate) fn accounting_currency(
        &self,
        settings: &BlueprintSettings,
    ) -> Result<Option<&'static rusty_money::iso::Currency>, Status> {
        match self {
            Self::Accounting(module) => ProfileBlueprint::accounting_currency(module, settings),
            Self::ExchangeRates(module) => ProfileBlueprint::accounting_currency(module, settings),
            Self::Pricing(module) => ProfileBlueprint::accounting_currency(module, settings),
            Self::ConnectTables(module) => ProfileBlueprint::accounting_currency(module, settings),
            Self::WarehouseDispatch(module) => ProfileBlueprint::accounting_currency(module, settings),
            Self::Xml(module) => ProfileBlueprint::accounting_currency(module, settings),
            Self::Einvoicing(module) => ProfileBlueprint::accounting_currency(module, settings),
            Self::Sales(module) => ProfileBlueprint::accounting_currency(module, settings),
            Self::DocumentsTypst(module) => ProfileBlueprint::accounting_currency(module, settings),
            Self::DocumentsText(module) => ProfileBlueprint::accounting_currency(module, settings),
            Self::SingleEntryAccounting(module) => {
                ProfileBlueprint::accounting_currency(module, settings)
            }
        }
    }

    pub(crate) fn validate_table(
        &self,
        table: &TableContract,
        settings: &BlueprintSettings,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => ProfileBlueprint::validate_table(module, table, settings),
            Self::ExchangeRates(module) => {
                ProfileBlueprint::validate_table(module, table, settings)
            }
            Self::Pricing(module) => ProfileBlueprint::validate_table(module, table, settings),
            Self::ConnectTables(module) => ProfileBlueprint::validate_table(module, table, settings),
            Self::WarehouseDispatch(module) => ProfileBlueprint::validate_table(module, table, settings),
            Self::Xml(module) => ProfileBlueprint::validate_table(module, table, settings),
            Self::Einvoicing(module) => ProfileBlueprint::validate_table(module, table, settings),
            Self::Sales(module) => ProfileBlueprint::validate_table(module, table, settings),
            Self::DocumentsTypst(module) => {
                ProfileBlueprint::validate_table(module, table, settings)
            }
            Self::DocumentsText(module) => {
                ProfileBlueprint::validate_table(module, table, settings)
            }
            Self::SingleEntryAccounting(module) => {
                ProfileBlueprint::validate_table(module, table, settings)
            }
        }
    }

    pub(crate) fn binding_column(
        &self,
        table: &TableDeclaration,
        role: crate::capabilities::contracts::ModuleColumnRole,
    ) -> Result<Option<String>, Status> {
        match self {
            Self::Accounting(module) => ProfileBlueprint::binding_column(module, table, role),
            Self::ExchangeRates(module) => ProfileBlueprint::binding_column(module, table, role),
            Self::Pricing(module) => ProfileBlueprint::binding_column(module, table, role),
            Self::ConnectTables(module) => ProfileBlueprint::binding_column(module, table, role),
            Self::WarehouseDispatch(module) => ProfileBlueprint::binding_column(module, table, role),
            Self::Xml(module) => ProfileBlueprint::binding_column(module, table, role),
            Self::Einvoicing(module) => ProfileBlueprint::binding_column(module, table, role),
            Self::Sales(module) => ProfileBlueprint::binding_column(module, table, role),
            Self::DocumentsTypst(module) => ProfileBlueprint::binding_column(module, table, role),
            Self::DocumentsText(module) => ProfileBlueprint::binding_column(module, table, role),
            Self::SingleEntryAccounting(module) => {
                ProfileBlueprint::binding_column(module, table, role)
            }
        }
    }

    pub(crate) fn creates_before(
        &self,
        earlier: &TableDeclaration,
        later: &TableDeclaration,
    ) -> bool {
        match self {
            Self::Accounting(module) => ProfileBlueprint::creates_before(module, earlier, later),
            Self::ExchangeRates(module) => ProfileBlueprint::creates_before(module, earlier, later),
            Self::Pricing(module) => ProfileBlueprint::creates_before(module, earlier, later),
            Self::ConnectTables(module) => ProfileBlueprint::creates_before(module, earlier, later),
            Self::WarehouseDispatch(module) => ProfileBlueprint::creates_before(module, earlier, later),
            Self::Xml(module) => ProfileBlueprint::creates_before(module, earlier, later),
            Self::Einvoicing(module) => ProfileBlueprint::creates_before(module, earlier, later),
            Self::Sales(module) => ProfileBlueprint::creates_before(module, earlier, later),
            Self::DocumentsTypst(module) => {
                ProfileBlueprint::creates_before(module, earlier, later)
            }
            Self::DocumentsText(module) => ProfileBlueprint::creates_before(module, earlier, later),
            Self::SingleEntryAccounting(module) => {
                ProfileBlueprint::creates_before(module, earlier, later)
            }
        }
    }

    pub(crate) fn validate(&self, settings: &BlueprintSettings) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => ProfileBlueprint::validate(module, settings),
            Self::ExchangeRates(module) => ProfileBlueprint::validate(module, settings),
            Self::Pricing(module) => ProfileBlueprint::validate(module, settings),
            Self::ConnectTables(module) => ProfileBlueprint::validate(module, settings),
            Self::WarehouseDispatch(module) => ProfileBlueprint::validate(module, settings),
            Self::Xml(module) => ProfileBlueprint::validate(module, settings),
            Self::Einvoicing(module) => ProfileBlueprint::validate(module, settings),
            Self::Sales(module) => ProfileBlueprint::validate(module, settings),
            Self::DocumentsTypst(module) => ProfileBlueprint::validate(module, settings),
            Self::DocumentsText(module) => ProfileBlueprint::validate(module, settings),
            Self::SingleEntryAccounting(module) => ProfileBlueprint::validate(module, settings),
        }
    }

    pub(crate) fn normalize(
        &self,
        settings: BlueprintSettings,
    ) -> Result<BlueprintSettings, Status> {
        match self {
            Self::Accounting(module) => ProfileBlueprint::normalize(module, settings),
            Self::ExchangeRates(module) => ProfileBlueprint::normalize(module, settings),
            Self::Pricing(module) => ProfileBlueprint::normalize(module, settings),
            Self::ConnectTables(module) => ProfileBlueprint::normalize(module, settings),
            Self::WarehouseDispatch(module) => ProfileBlueprint::normalize(module, settings),
            Self::Xml(module) => ProfileBlueprint::normalize(module, settings),
            Self::Einvoicing(module) => ProfileBlueprint::normalize(module, settings),
            Self::Sales(module) => ProfileBlueprint::normalize(module, settings),
            Self::DocumentsTypst(module) => ProfileBlueprint::normalize(module, settings),
            Self::DocumentsText(module) => ProfileBlueprint::normalize(module, settings),
            Self::SingleEntryAccounting(module) => ProfileBlueprint::normalize(module, settings),
        }
    }

    pub(crate) async fn export(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        table_ids: &[i64],
    ) -> Result<BlueprintSettings, Status> {
        match self {
            Self::Accounting(module) => {
                ProfileBlueprint::export(module, tx, schema_id, table_ids).await
            }
            Self::ExchangeRates(module) => {
                ProfileBlueprint::export(module, tx, schema_id, table_ids).await
            }
            Self::Pricing(module) => {
                ProfileBlueprint::export(module, tx, schema_id, table_ids).await
            }
            Self::ConnectTables(module) => ProfileBlueprint::export(module, tx, schema_id, table_ids).await,
            Self::WarehouseDispatch(module) => ProfileBlueprint::export(module, tx, schema_id, table_ids).await,
            Self::Xml(module) => ProfileBlueprint::export(module, tx, schema_id, table_ids).await,
            Self::Einvoicing(module) => {
                ProfileBlueprint::export(module, tx, schema_id, table_ids).await
            }
            Self::Sales(module) => ProfileBlueprint::export(module, tx, schema_id, table_ids).await,
            Self::DocumentsTypst(module) => {
                ProfileBlueprint::export(module, tx, schema_id, table_ids).await
            }
            Self::DocumentsText(module) => {
                ProfileBlueprint::export(module, tx, schema_id, table_ids).await
            }
            Self::SingleEntryAccounting(module) => {
                ProfileBlueprint::export(module, tx, schema_id, table_ids).await
            }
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
            Self::Pricing(module) => ProfileBlueprint::export_table(module, tx, table_id).await,
            Self::ConnectTables(module) => ProfileBlueprint::export_table(module, tx, table_id).await,
            Self::WarehouseDispatch(module) => ProfileBlueprint::export_table(module, tx, table_id).await,
            Self::Xml(module) => ProfileBlueprint::export_table(module, tx, table_id).await,
            Self::Einvoicing(module) => ProfileBlueprint::export_table(module, tx, table_id).await,
            Self::Sales(module) => ProfileBlueprint::export_table(module, tx, table_id).await,
            Self::DocumentsTypst(module) => {
                ProfileBlueprint::export_table(module, tx, table_id).await
            }
            Self::DocumentsText(module) => {
                ProfileBlueprint::export_table(module, tx, table_id).await
            }
            Self::SingleEntryAccounting(module) => {
                ProfileBlueprint::export_table(module, tx, table_id).await
            }
        }
    }

    async fn export_companions(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
    ) -> Result<Vec<(i64, i64)>, Status> {
        match self {
            Self::Accounting(module) => module.export_companions(tx, schema_id).await,
            Self::ExchangeRates(module) => module.export_companions(tx, schema_id).await,
            Self::Pricing(module) => module.export_companions(tx, schema_id).await,
            Self::ConnectTables(module) => module.export_companions(tx, schema_id).await,
            Self::WarehouseDispatch(module) => module.export_companions(tx, schema_id).await,
            Self::Xml(module) => module.export_companions(tx, schema_id).await,
            Self::Einvoicing(module) => module.export_companions(tx, schema_id).await,
            Self::Sales(module) => module.export_companions(tx, schema_id).await,
            Self::DocumentsTypst(module) => module.export_companions(tx, schema_id).await,
            Self::DocumentsText(module) => module.export_companions(tx, schema_id).await,
            Self::SingleEntryAccounting(module) => module.export_companions(tx, schema_id).await,
        }
    }

    pub(crate) async fn table_dependencies(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        table: &TableContract,
    ) -> Result<Vec<(i64, String)>, Status> {
        match self {
            Self::Accounting(module) => {
                ProfileBlueprint::table_dependencies(module, tx, schema_id, table).await
            }
            Self::ExchangeRates(module) => {
                ProfileBlueprint::table_dependencies(module, tx, schema_id, table).await
            }
            Self::Pricing(module) => {
                ProfileBlueprint::table_dependencies(module, tx, schema_id, table).await
            }
            Self::ConnectTables(module) => {
                ProfileBlueprint::table_dependencies(module, tx, schema_id, table).await
            }
            Self::WarehouseDispatch(module) => {
                ProfileBlueprint::table_dependencies(module, tx, schema_id, table).await
            }
            Self::Xml(module) => {
                ProfileBlueprint::table_dependencies(module, tx, schema_id, table).await
            }
            Self::Einvoicing(module) => {
                ProfileBlueprint::table_dependencies(module, tx, schema_id, table).await
            }
            Self::Sales(module) => {
                ProfileBlueprint::table_dependencies(module, tx, schema_id, table).await
            }
            Self::DocumentsTypst(module) => {
                ProfileBlueprint::table_dependencies(module, tx, schema_id, table).await
            }
            Self::DocumentsText(module) => {
                ProfileBlueprint::table_dependencies(module, tx, schema_id, table).await
            }
            Self::SingleEntryAccounting(module) => {
                ProfileBlueprint::table_dependencies(module, tx, schema_id, table).await
            }
        }
    }

    pub(crate) async fn plan(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintPlanContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<ModuleImportPlan, Status> {
        Ok(match self {
            Self::Accounting(module) => {
                ModuleImportPlan::Accounting(module.plan(tx, context, settings).await?)
            }
            Self::ExchangeRates(module) => {
                ModuleImportPlan::ExchangeRates(module.plan(tx, context, settings).await?)
            }
            Self::Pricing(module) => {
                ModuleImportPlan::Pricing(module.plan(tx, context, settings).await?)
            }
            Self::ConnectTables(module) => ModuleImportPlan::ConnectTables(module.plan(tx, context, settings).await?),
            Self::WarehouseDispatch(module) => ModuleImportPlan::WarehouseDispatch(module.plan(tx, context, settings).await?),
            Self::Xml(module) => ModuleImportPlan::Xml(module.plan(tx, context, settings).await?),
            Self::Einvoicing(module) => {
                ModuleImportPlan::Einvoicing(module.plan(tx, context, settings).await?)
            }
            Self::Sales(module) => {
                ModuleImportPlan::Sales(module.plan(tx, context, settings).await?)
            }
            Self::DocumentsTypst(module) => {
                ModuleImportPlan::DocumentsTypst(module.plan(tx, context, settings).await?)
            }
            Self::DocumentsText(module) => {
                ModuleImportPlan::DocumentsText(module.plan(tx, context, settings).await?)
            }
            Self::SingleEntryAccounting(module) => {
                ModuleImportPlan::SingleEntryAccounting(module.plan(tx, context, settings).await?)
            }
        })
    }
}

fn owned_settings(provider: &ModuleBlueprint, settings: &BlueprintSettings) -> BlueprintSettings {
    settings
        .iter()
        .filter(|(key, _)| provider.fields().contains(&key.as_str()))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

fn owned_table_settings(
    provider: &ModuleBlueprint,
    settings: &BlueprintSettings,
) -> BlueprintSettings {
    settings
        .iter()
        .filter(|(key, _)| provider.table_fields().contains(&key.as_str()))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

impl CapabilityRegistry {
    pub(crate) fn normalize_profile_blueprint(
        &self,
        settings: &mut BlueprintSettings,
    ) -> Result<(), Status> {
        self.validate_profile_blueprint(settings)?;
        for provider in self.blueprints() {
            let owned = owned_settings(&provider, settings);
            if owned.is_empty() {
                continue;
            }
            let normalized = provider.normalize(owned)?;
            if normalized
                .keys()
                .any(|key| !provider.fields().contains(&key.as_str()))
            {
                return Err(crate::error::internal(
                    "Capability normalized an undeclared profile blueprint field",
                ));
            }
            settings.retain(|key, _| !provider.fields().contains(&key.as_str()));
            settings.extend(normalized);
        }
        self.validate_profile_blueprint(settings)
    }

    pub(in crate::capabilities) fn validate_profile_blueprint_owners(&self) -> Result<(), Status> {
        let mut fields = HashSet::from(["description", "is_active"]);
        let mut table_fields = HashSet::from([
            "name",
            "global",
            "create",
            "root_table",
            "columns_json",
            "indexes_json",
            "row_display_columns",
            "columns",
            "links",
            "projections",
            "validations",
            "scripts",
        ]);
        let mut system_tables = HashSet::new();
        for provider in self.blueprints() {
            for field in provider.fields() {
                if field.is_empty() || !fields.insert(*field) {
                    return Err(crate::i18n::status(
                        tonic::Code::FailedPrecondition,
                        "server-86d0afac549c",
                    ));
                }
            }
            for field in provider.table_fields() {
                if field.is_empty() || !table_fields.insert(*field) {
                    return Err(crate::i18n::status(
                        tonic::Code::FailedPrecondition,
                        "server-56d111318974",
                    ));
                }
            }
            for name in provider.provisioned_local_tables() {
                if name.is_empty()
                    || !system_tables.insert(common::alias::canonical_table_name(name))
                {
                    return Err(crate::i18n::status(
                        tonic::Code::FailedPrecondition,
                        "server-a10812cbc2e3",
                    ));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn validate_profile_blueprint(
        &self,
        settings: &BlueprintSettings,
    ) -> Result<(), Status> {
        self.validate()?;
        for key in settings.keys() {
            if !self
                .blueprints()
                .any(|provider| provider.fields().contains(&key.as_str()))
            {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-bab65f10f86f",
                    &[("v0", format!("{}", key))],
                ));
            }
        }
        for provider in self.blueprints() {
            let owned = owned_settings(&provider, settings);
            if !owned.is_empty() {
                provider.validate(&owned)?;
            }
        }
        Ok(())
    }

    pub(crate) fn validate_blueprint_tables(
        &self,
        settings: &BlueprintSettings,
        tables: &[TableDeclaration],
        created: &crate::capabilities::CreatedTables,
    ) -> Result<(), Status> {
        for provider in self.blueprints() {
            let owned = owned_settings(&provider, settings);
            if !owned.is_empty() {
                provider.validate_tables(&owned, tables, created)?;
            }
        }
        Ok(())
    }

    pub(crate) fn blueprint_template_count(
        &self,
        settings: &BlueprintSettings,
    ) -> Result<usize, Status> {
        let mut count = 0;
        for provider in self.blueprints() {
            let owned = owned_settings(&provider, settings);
            if !owned.is_empty() {
                count += provider.template_count(&owned)?;
            }
        }
        Ok(count)
    }

    pub(crate) fn is_provisioned_blueprint_table(&self, global: bool, name: &str) -> bool {
        if self.entries.iter().any(|module| {
            module.tables().iter().any(|table| {
                (!global || table.registers_in_global_scope())
                    && common::alias::canonical_table_name(table.name())
                        == common::alias::canonical_table_name(name)
            })
        }) {
            return true;
        }
        if global {
            return false;
        }
        for provider in self.blueprints() {
            if provider.provisioned_local_tables().iter().any(|owned| {
                common::alias::canonical_table_name(owned)
                    == common::alias::canonical_table_name(name)
            }) {
                return true;
            }
        }
        false
    }

    pub(crate) fn validate_table_blueprint(
        &self,
        table: &TableContract,
    ) -> Result<(), Status> {
        self.validate()?;
        for key in table.settings.keys() {
            if !self
                .blueprints()
                .any(|provider| provider.table_fields().contains(&key.as_str()))
            {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-499d61f91494",
                    &[("v0", format!("{}", key))],
                ));
            }
        }
        for provider in self.blueprints() {
            provider.validate_table(table, &owned_table_settings(&provider, &table.settings))?;
        }
        Ok(())
    }

    pub(crate) fn blueprint_binding_column(
        &self,
        table: &TableDeclaration,
        role: crate::capabilities::contracts::ModuleColumnRole,
    ) -> Result<Option<String>, Status> {
        self.column_role(role)?;
        let provider = self
            .entries
            .iter()
            .find(|entry| entry.id() == role.module_id())
            .and_then(|entry| entry.profile_blueprint())
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-7ab2709b7c98")
            })?;
        provider.binding_column(table, role)
    }

    pub(crate) fn blueprint_creates_before(
        &self,
        earlier: &TableDeclaration,
        later: &TableDeclaration,
    ) -> bool {
        self.blueprints()
            .any(|provider| provider.creates_before(earlier, later))
    }
}

impl CapabilityRegistry {
    pub(crate) async fn export_profile_blueprint(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        table_ids: &[i64],
    ) -> Result<BlueprintSettings, Status> {
        let selected = super::selection::for_schema_on(&mut **tx, schema_id).await?;
        selected.validate()?;
        let mut settings = BlueprintSettings::new();
        for provider in selected.blueprints() {
            let exported = provider.export(tx, schema_id, table_ids).await?;
            if exported
                .keys()
                .any(|key| !provider.fields().contains(&key.as_str()))
            {
                return Err(crate::error::internal(
                    "Capability exported an undeclared profile blueprint field",
                ));
            }
            provider.validate(&exported)?;
            settings.extend(exported);
        }
        Ok(settings)
    }

    /// The currency import planning sees: the destination profile's own, or
    /// else the one the blueprint's accounting engine sets. Exclusive roles
    /// leave at most one engine to report it.
    pub(crate) async fn plan_accounting_currency(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        target_schema_id: Option<i64>,
        settings: &BlueprintSettings,
    ) -> Result<Option<&'static rusty_money::iso::Currency>, Status> {
        if let Some(schema_id) = target_schema_id {
            let stored: Option<String> =
                crate::catalog::repo::profiles::accounting_currency_by_id(&mut **tx, schema_id)
                    .await
                    .and_then(crate::catalog::repo::required)
                    .map_err(crate::error::internal)?;
            if let Some(code) = stored {
                return crate::column_types::money::require_iso_currency_code(&code)
                    .map(Some)
                    .map_err(crate::error::internal);
            }
        }
        for provider in self.blueprints() {
            let owned = owned_settings(&provider, settings);
            if owned.is_empty() {
                continue;
            }
            if let Some(currency) = provider.accounting_currency(&owned)? {
                return Ok(Some(currency));
            }
        }
        Ok(None)
    }

    pub(crate) async fn plan_profile_blueprint(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintPlanContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<Vec<ModuleImportPlan>, Status> {
        self.validate_profile_blueprint(settings)?;
        let mut plans = Vec::new();
        for provider in self.blueprints() {
            let owned = owned_settings(&provider, settings);
            if !owned.is_empty() {
                plans.push(provider.plan(tx, context, &owned).await?);
            }
        }
        Ok(plans)
    }

    pub(crate) async fn execute_profile_blueprint(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: BlueprintImportPhase,
        context: &BlueprintImportContext<'_>,
        plans: &[ModuleImportPlan],
    ) -> Result<BlueprintApplyResult, Status> {
        let mut result = BlueprintApplyResult::default();
        for plan in plans {
            let applied = plan.execute(tx, phase, context).await?;
            result.templates_created += applied.templates_created;
            result.templates_reused += applied.templates_reused;
            for ((global, name), id) in applied.table_ids {
                let name = common::alias::canonical_table_name(&name);
                if phase != BlueprintImportPhase::BeforeTables
                    || global
                    || !self.is_provisioned_blueprint_table(global, &name)
                    || result.table_ids.insert((global, name), id).is_some()
                {
                    return Err(crate::error::internal(
                        "Capability returned an invalid provisioned blueprint table",
                    ));
                }
            }
        }
        Ok(result)
    }

    pub(crate) async fn export_table_blueprint(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table_id: i64,
    ) -> Result<BlueprintSettings, Status> {
        let selected = super::selection::for_table_on(&mut **tx, table_id).await?;
        selected.validate()?;
        let mut settings = BlueprintSettings::new();
        for provider in selected.blueprints() {
            let exported = provider.export_table(tx, table_id).await?;
            if exported
                .keys()
                .any(|key| !provider.table_fields().contains(&key.as_str()))
            {
                return Err(crate::error::internal(
                    "Capability exported an undeclared table blueprint field",
                ));
            }
            settings.extend(exported);
        }
        Ok(settings)
    }

    pub(crate) async fn blueprint_export_companions(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
    ) -> Result<Vec<(i64, i64)>, Status> {
        let mut pairs = Vec::new();
        for provider in self.blueprints() {
            pairs.extend(provider.export_companions(tx, schema_id).await?);
        }
        Ok(pairs)
    }

    pub(crate) async fn blueprint_table_dependencies(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        table: &TableContract,
    ) -> Result<Vec<(i64, String)>, Status> {
        let selected = super::selection::for_schema_on(&mut **tx, schema_id).await?;
        selected.validate_table_blueprint(table)?;
        let mut dependencies = Vec::new();
        for provider in selected.blueprints() {
            dependencies.extend(provider.table_dependencies(tx, schema_id, table).await?);
        }
        Ok(dependencies)
    }
}
