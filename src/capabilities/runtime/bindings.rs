use std::collections::HashMap;

use common::proto::kompress::tables_data::GetTableDataResponse;
use sqlx::{PgConnection, PgPool};
use tonic::Status;

use super::*;
use crate::catalog::shared::row_data::ColumnNames;

use crate::modules::accounting::capability::AccountingCapability;
use crate::modules::bank_reconciliation::BankReconciliationCapability;
use crate::modules::companies::CompaniesCapability;
use crate::modules::company_directory::CompanyDirectoryCapability;
use crate::modules::documents_text::TextCapability;
use crate::modules::documents_typst::TypstCapability;
use crate::modules::einvoicing::EinvoicingCapability;
use crate::modules::exchange_rates::application::capability::ExchangeRatesCapability;
use crate::modules::financial_reports_basic::ReportsCapability;
use crate::modules::inventory_valuation::InventoryValuationCapability;
use crate::modules::legal_archive::LegalArchiveCapability;
use crate::modules::posting_templates::PostingTemplatesCapability;
use crate::modules::carry_manual::CarryManualCapability;
use crate::modules::carry_accounts::CarryAccountsCapability;
use crate::modules::pricing::PricingCapability;
use crate::modules::single_entry_accounting::capability::SingleEntryAccountingCapability;
use crate::modules::xml::XmlCapability;

use std::sync::Arc;

#[derive(Clone, Default)]
pub(crate) struct ValueBindings {
    values: Arc<[super::ModuleValueBinding]>,
}

impl ValueBindings {
    pub(crate) fn new(values: Vec<super::ModuleValueBinding>) -> Self {
        Self {
            values: values.into(),
        }
    }

    pub(crate) fn add_input_names(&self, names: &mut ColumnNames) -> Result<(), Status> {
        for binding in self.values.iter() {
            binding.add_input_names(names)?;
        }
        Ok(())
    }

    pub(crate) fn import_bindings(&self) -> Vec<ImportBinding<'_>> {
        self.values
            .iter()
            .filter_map(ModuleValueBinding::import_binding)
            .collect()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    pub(crate) fn expose_name<'a>(&'a self, name: &'a str) -> &'a str {
        self.values
            .iter()
            .fold(name, |name, binding| binding.expose_name(name))
    }
}

impl ValueBindings {
    pub(crate) async fn expose_output(
        &self,
        pool: &PgPool,
        profile_name: &str,
        record_id: i64,
        data: &mut HashMap<String, String>,
    ) -> Result<(), Status> {
        for binding in self.values.iter() {
            binding
                .expose_output(pool, profile_name, record_id, data)
                .await?;
        }
        Ok(())
    }

    pub(crate) async fn expose_outputs(
        &self,
        pool: &PgPool,
        profile_name: &str,
        rows: &mut [(i64, &mut HashMap<String, String>)],
    ) -> Result<(), Status> {
        if self.values.is_empty() || rows.is_empty() {
            return Ok(());
        }
        for binding in self.values.iter() {
            binding.expose_outputs(pool, profile_name, rows).await?;
        }
        Ok(())
    }

    pub(crate) async fn expose_json_outputs(
        &self,
        pool: &PgPool,
        profile_name: &str,
        rows: &mut [(i64, &mut serde_json::Map<String, serde_json::Value>)],
    ) -> Result<(), Status> {
        if self.values.is_empty() || rows.is_empty() {
            return Ok(());
        }
        for binding in self.values.iter() {
            binding.expose_json_outputs(pool, profile_name, rows).await?;
        }
        Ok(())
    }

    pub(crate) async fn expose_search_output(
        &self,
        pool: &PgPool,
        profile_name: &str,
        data: &mut serde_json::Map<String, serde_json::Value>,
    ) -> Result<Option<String>, Status> {
        let mut fallback = None;
        for binding in self.values.iter() {
            let next = binding
                .expose_search_output(pool, profile_name, data)
                .await?;
            fallback = fallback.or(next);
        }
        Ok(fallback)
    }

    pub(crate) async fn decorate_read_response(
        &self,
        pool: &PgPool,
        profile_name: &str,
        table_definition_id: i64,
        record_id: i64,
        response: &mut GetTableDataResponse,
    ) -> Result<(), Status> {
        for binding in self.values.iter() {
            binding
                .decorate_read_response(
                    pool,
                    profile_name,
                    table_definition_id,
                    record_id,
                    response,
                )
                .await?;
        }
        Ok(())
    }
}
pub(crate) enum ModuleValueBinding {
    Accounting(<AccountingCapability as Capability>::ValueBinding),
    ExchangeRates(<ExchangeRatesCapability as Capability>::ValueBinding),
    DocumentsTypst(<TypstCapability as Capability>::ValueBinding),
    DocumentsText(<TextCapability as Capability>::ValueBinding),
    FinancialReports(<ReportsCapability as Capability>::ValueBinding),
    PostingTemplates(<PostingTemplatesCapability as Capability>::ValueBinding),
    CarryManual(<CarryManualCapability as Capability>::ValueBinding),
    CarryAccounts(<CarryAccountsCapability as Capability>::ValueBinding),
    LegalArchive(<LegalArchiveCapability as Capability>::ValueBinding),
    Xml(<XmlCapability as Capability>::ValueBinding),
    Einvoicing(<EinvoicingCapability as Capability>::ValueBinding),
    BankReconciliation(<BankReconciliationCapability as Capability>::ValueBinding),
    SingleEntryAccounting(<SingleEntryAccountingCapability as Capability>::ValueBinding),
    Companies(<CompaniesCapability as Capability>::ValueBinding),
    CompanyDirectory(<CompanyDirectoryCapability as Capability>::ValueBinding),
    InventoryValuation(<InventoryValuationCapability as Capability>::ValueBinding),
    Pricing(<PricingCapability as Capability>::ValueBinding),
}

impl ModuleValueBinding {
    pub(crate) fn add_input_names(&self, names: &mut ColumnNames) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => ValueBinding::add_input_names(module, names),
            Self::ExchangeRates(module) => ValueBinding::add_input_names(module, names),
            Self::DocumentsTypst(module) => ValueBinding::add_input_names(module, names),
            Self::DocumentsText(module) => ValueBinding::add_input_names(module, names),
            Self::FinancialReports(module) => ValueBinding::add_input_names(module, names),
            Self::PostingTemplates(module) => ValueBinding::add_input_names(module, names),
            Self::CarryManual(module) => ValueBinding::add_input_names(module, names),
            Self::CarryAccounts(module) => ValueBinding::add_input_names(module, names),
            Self::LegalArchive(module) => ValueBinding::add_input_names(module, names),
            Self::Xml(module) => ValueBinding::add_input_names(module, names),
            Self::Einvoicing(module) => ValueBinding::add_input_names(module, names),
            Self::BankReconciliation(module) => ValueBinding::add_input_names(module, names),
            Self::SingleEntryAccounting(module) => ValueBinding::add_input_names(module, names),
            Self::Companies(module) => ValueBinding::add_input_names(module, names),
            Self::CompanyDirectory(module) => ValueBinding::add_input_names(module, names),
            Self::InventoryValuation(module) => ValueBinding::add_input_names(module, names),
            Self::Pricing(module) => ValueBinding::add_input_names(module, names),
        }
    }

    pub(crate) fn import_binding(&self) -> Option<ImportBinding<'_>> {
        match self {
            Self::Accounting(module) => ValueBinding::import_binding(module),
            Self::ExchangeRates(module) => ValueBinding::import_binding(module),
            Self::DocumentsTypst(module) => ValueBinding::import_binding(module),
            Self::DocumentsText(module) => ValueBinding::import_binding(module),
            Self::FinancialReports(module) => ValueBinding::import_binding(module),
            Self::PostingTemplates(module) => ValueBinding::import_binding(module),
            Self::CarryManual(module) => ValueBinding::import_binding(module),
            Self::CarryAccounts(module) => ValueBinding::import_binding(module),
            Self::LegalArchive(module) => ValueBinding::import_binding(module),
            Self::Xml(module) => ValueBinding::import_binding(module),
            Self::Einvoicing(module) => ValueBinding::import_binding(module),
            Self::BankReconciliation(module) => ValueBinding::import_binding(module),
            Self::SingleEntryAccounting(module) => ValueBinding::import_binding(module),
            Self::Companies(module) => ValueBinding::import_binding(module),
            Self::CompanyDirectory(module) => ValueBinding::import_binding(module),
            Self::InventoryValuation(module) => ValueBinding::import_binding(module),
            Self::Pricing(module) => ValueBinding::import_binding(module),
        }
    }

    pub(crate) fn expose_name<'a>(&'a self, name: &'a str) -> &'a str {
        match self {
            Self::Accounting(module) => ValueBinding::expose_name(module, name),
            Self::ExchangeRates(module) => ValueBinding::expose_name(module, name),
            Self::DocumentsTypst(module) => ValueBinding::expose_name(module, name),
            Self::DocumentsText(module) => ValueBinding::expose_name(module, name),
            Self::FinancialReports(module) => ValueBinding::expose_name(module, name),
            Self::PostingTemplates(module) => ValueBinding::expose_name(module, name),
            Self::CarryManual(module) => ValueBinding::expose_name(module, name),
            Self::CarryAccounts(module) => ValueBinding::expose_name(module, name),
            Self::LegalArchive(module) => ValueBinding::expose_name(module, name),
            Self::Xml(module) => ValueBinding::expose_name(module, name),
            Self::Einvoicing(module) => ValueBinding::expose_name(module, name),
            Self::BankReconciliation(module) => ValueBinding::expose_name(module, name),
            Self::SingleEntryAccounting(module) => ValueBinding::expose_name(module, name),
            Self::Companies(module) => ValueBinding::expose_name(module, name),
            Self::CompanyDirectory(module) => ValueBinding::expose_name(module, name),
            Self::InventoryValuation(module) => ValueBinding::expose_name(module, name),
            Self::Pricing(module) => ValueBinding::expose_name(module, name),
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
            Self::FinancialReports(module) => {
                ValueBinding::expose_output(module, pool, profile_name, record_id, data).await
            }
            Self::PostingTemplates(module) => {
                ValueBinding::expose_output(module, pool, profile_name, record_id, data).await
            }
            Self::CarryManual(module) => {
                ValueBinding::expose_output(module, pool, profile_name, record_id, data).await
            }
            Self::CarryAccounts(module) => {
                ValueBinding::expose_output(module, pool, profile_name, record_id, data).await
            }
            Self::LegalArchive(module) => {
                ValueBinding::expose_output(module, pool, profile_name, record_id, data).await
            }
            Self::Xml(module) => {
                ValueBinding::expose_output(module, pool, profile_name, record_id, data).await
            }
            Self::Einvoicing(module) => {
                ValueBinding::expose_output(module, pool, profile_name, record_id, data).await
            }
            Self::BankReconciliation(module) => {
                ValueBinding::expose_output(module, pool, profile_name, record_id, data).await
            }
            Self::SingleEntryAccounting(module) => {
                ValueBinding::expose_output(module, pool, profile_name, record_id, data).await
            }
            Self::Companies(module) => {
                ValueBinding::expose_output(module, pool, profile_name, record_id, data).await
            }
            Self::CompanyDirectory(module) => {
                ValueBinding::expose_output(module, pool, profile_name, record_id, data).await
            }
            Self::InventoryValuation(module) => {
                ValueBinding::expose_output(module, pool, profile_name, record_id, data).await
            }
            Self::Pricing(module) => {
                ValueBinding::expose_output(module, pool, profile_name, record_id, data).await
            }
        }
    }

    pub(crate) async fn expose_outputs(
        &self,
        pool: &PgPool,
        profile_name: &str,
        rows: &mut [(i64, &mut HashMap<String, String>)],
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => {
                ValueBinding::expose_outputs(module, pool, profile_name, rows).await
            }
            Self::ExchangeRates(module) => {
                ValueBinding::expose_outputs(module, pool, profile_name, rows).await
            }
            Self::DocumentsTypst(module) => {
                ValueBinding::expose_outputs(module, pool, profile_name, rows).await
            }
            Self::DocumentsText(module) => {
                ValueBinding::expose_outputs(module, pool, profile_name, rows).await
            }
            Self::FinancialReports(module) => {
                ValueBinding::expose_outputs(module, pool, profile_name, rows).await
            }
            Self::PostingTemplates(module) => {
                ValueBinding::expose_outputs(module, pool, profile_name, rows).await
            }
            Self::CarryManual(module) => {
                ValueBinding::expose_outputs(module, pool, profile_name, rows).await
            }
            Self::CarryAccounts(module) => {
                ValueBinding::expose_outputs(module, pool, profile_name, rows).await
            }
            Self::LegalArchive(module) => {
                ValueBinding::expose_outputs(module, pool, profile_name, rows).await
            }
            Self::Xml(module) => {
                ValueBinding::expose_outputs(module, pool, profile_name, rows).await
            }
            Self::Einvoicing(module) => {
                ValueBinding::expose_outputs(module, pool, profile_name, rows).await
            }
            Self::BankReconciliation(module) => {
                ValueBinding::expose_outputs(module, pool, profile_name, rows).await
            }
            Self::SingleEntryAccounting(module) => {
                ValueBinding::expose_outputs(module, pool, profile_name, rows).await
            }
            Self::Companies(module) => {
                ValueBinding::expose_outputs(module, pool, profile_name, rows).await
            }
            Self::CompanyDirectory(module) => {
                ValueBinding::expose_outputs(module, pool, profile_name, rows).await
            }
            Self::InventoryValuation(module) => {
                ValueBinding::expose_outputs(module, pool, profile_name, rows).await
            }
            Self::Pricing(module) => {
                ValueBinding::expose_outputs(module, pool, profile_name, rows).await
            }
        }
    }

    pub(crate) async fn expose_json_outputs(
        &self,
        pool: &PgPool,
        profile_name: &str,
        rows: &mut [(i64, &mut serde_json::Map<String, serde_json::Value>)],
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => {
                ValueBinding::expose_json_outputs(module, pool, profile_name, rows).await
            }
            Self::ExchangeRates(module) => {
                ValueBinding::expose_json_outputs(module, pool, profile_name, rows).await
            }
            Self::DocumentsTypst(module) => {
                ValueBinding::expose_json_outputs(module, pool, profile_name, rows).await
            }
            Self::DocumentsText(module) => {
                ValueBinding::expose_json_outputs(module, pool, profile_name, rows).await
            }
            Self::FinancialReports(module) => {
                ValueBinding::expose_json_outputs(module, pool, profile_name, rows).await
            }
            Self::PostingTemplates(module) => {
                ValueBinding::expose_json_outputs(module, pool, profile_name, rows).await
            }
            Self::CarryManual(module) => {
                ValueBinding::expose_json_outputs(module, pool, profile_name, rows).await
            }
            Self::CarryAccounts(module) => {
                ValueBinding::expose_json_outputs(module, pool, profile_name, rows).await
            }
            Self::LegalArchive(module) => {
                ValueBinding::expose_json_outputs(module, pool, profile_name, rows).await
            }
            Self::Xml(module) => {
                ValueBinding::expose_json_outputs(module, pool, profile_name, rows).await
            }
            Self::Einvoicing(module) => {
                ValueBinding::expose_json_outputs(module, pool, profile_name, rows).await
            }
            Self::BankReconciliation(module) => {
                ValueBinding::expose_json_outputs(module, pool, profile_name, rows).await
            }
            Self::SingleEntryAccounting(module) => {
                ValueBinding::expose_json_outputs(module, pool, profile_name, rows).await
            }
            Self::Companies(module) => {
                ValueBinding::expose_json_outputs(module, pool, profile_name, rows).await
            }
            Self::CompanyDirectory(module) => {
                ValueBinding::expose_json_outputs(module, pool, profile_name, rows).await
            }
            Self::InventoryValuation(module) => {
                ValueBinding::expose_json_outputs(module, pool, profile_name, rows).await
            }
            Self::Pricing(module) => {
                ValueBinding::expose_json_outputs(module, pool, profile_name, rows).await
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
            Self::FinancialReports(module) => {
                ValueBinding::expose_search_output(module, pool, profile_name, data).await
            }
            Self::PostingTemplates(module) => {
                ValueBinding::expose_search_output(module, pool, profile_name, data).await
            }
            Self::CarryManual(module) => {
                ValueBinding::expose_search_output(module, pool, profile_name, data).await
            }
            Self::CarryAccounts(module) => {
                ValueBinding::expose_search_output(module, pool, profile_name, data).await
            }
            Self::LegalArchive(module) => {
                ValueBinding::expose_search_output(module, pool, profile_name, data).await
            }
            Self::Xml(module) => {
                ValueBinding::expose_search_output(module, pool, profile_name, data).await
            }
            Self::Einvoicing(module) => {
                ValueBinding::expose_search_output(module, pool, profile_name, data).await
            }
            Self::BankReconciliation(module) => {
                ValueBinding::expose_search_output(module, pool, profile_name, data).await
            }
            Self::SingleEntryAccounting(module) => {
                ValueBinding::expose_search_output(module, pool, profile_name, data).await
            }
            Self::Companies(module) => {
                ValueBinding::expose_search_output(module, pool, profile_name, data).await
            }
            Self::CompanyDirectory(module) => {
                ValueBinding::expose_search_output(module, pool, profile_name, data).await
            }
            Self::InventoryValuation(module) => {
                ValueBinding::expose_search_output(module, pool, profile_name, data).await
            }
            Self::Pricing(module) => {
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
            Self::FinancialReports(module) => {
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
            Self::PostingTemplates(module) => {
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
            Self::CarryManual(module) => {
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
            Self::CarryAccounts(module) => {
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
            Self::LegalArchive(module) => {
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
            Self::Xml(module) => {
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
            Self::Einvoicing(module) => {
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
            Self::BankReconciliation(module) => {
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
            Self::SingleEntryAccounting(module) => {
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
            Self::Companies(module) => {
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
            Self::CompanyDirectory(module) => {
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
            Self::InventoryValuation(module) => {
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
            Self::Pricing(module) => {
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

impl CapabilityRegistry {
    pub(crate) async fn value_bindings_for_selected(
        &self,
        connection: &mut PgConnection,
        table_definition_id: i64,
    ) -> Result<super::ValueBindings, Status> {
        self.validate()?;
        let mut values = Vec::new();
        for entry in &self.entries {
            values.extend(
                entry
                    .value_bindings(connection, table_definition_id)
                    .await?,
            );
        }
        Ok(super::ValueBindings::new(values))
    }

    pub(crate) async fn value_bindings(
        &self,
        connection: &mut PgConnection,
        table_definition_id: i64,
    ) -> Result<super::ValueBindings, Status> {
        let selected =
            super::selection::for_table_on(&mut *connection, table_definition_id).await?;
        selected
            .value_bindings_for_selected(connection, table_definition_id)
            .await
    }

    pub(crate) async fn load_value_bindings(
        &self,
        pool: &PgPool,
        table_definition_id: i64,
    ) -> Result<super::ValueBindings, Status> {
        let mut connection = pool.acquire().await.map_err(|error| {
            crate::error::internal(format!("Failed to load value bindings: {error}"))
        })?;
        self.value_bindings(&mut connection, table_definition_id)
            .await
    }
}
