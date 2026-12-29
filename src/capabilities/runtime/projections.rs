use sqlx::{PgConnection, PgPool};
use tonic::Status;

use super::*;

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
use crate::modules::connect_tables::ConnectTablesCapability;
use crate::modules::warehouse_dispatch::WarehouseDispatchCapability;
use crate::modules::xml::XmlCapability;

pub(crate) enum ModuleIndexProjection {
    Accounting(<AccountingCapability as Capability>::IndexProjection),
    ExchangeRates(<ExchangeRatesCapability as Capability>::IndexProjection),
    DocumentsTypst(<TypstCapability as Capability>::IndexProjection),
    DocumentsText(<TextCapability as Capability>::IndexProjection),
    FinancialReports(<ReportsCapability as Capability>::IndexProjection),
    PostingTemplates(<PostingTemplatesCapability as Capability>::IndexProjection),
    CarryManual(<CarryManualCapability as Capability>::IndexProjection),
    CarryAccounts(<CarryAccountsCapability as Capability>::IndexProjection),
    LegalArchive(<LegalArchiveCapability as Capability>::IndexProjection),
    ConnectTables(<ConnectTablesCapability as Capability>::IndexProjection),
    WarehouseDispatch(<WarehouseDispatchCapability as Capability>::IndexProjection),
    Xml(<XmlCapability as Capability>::IndexProjection),
    Einvoicing(<EinvoicingCapability as Capability>::IndexProjection),
    BankReconciliation(<BankReconciliationCapability as Capability>::IndexProjection),
    SingleEntryAccounting(<SingleEntryAccountingCapability as Capability>::IndexProjection),
    Companies(<CompaniesCapability as Capability>::IndexProjection),
    CompanyDirectory(<CompanyDirectoryCapability as Capability>::IndexProjection),
    InventoryValuation(<InventoryValuationCapability as Capability>::IndexProjection),
    Pricing(<PricingCapability as Capability>::IndexProjection),
}

impl IndexProjection for ModuleIndexProjection {
    fn owned_column(&self) -> Option<&str> {
        match self {
            Self::Accounting(module) => module.owned_column(),
            _ => None,
        }
    }

    fn apply(
        &self,
        row_id: i64,
        row: &mut crate::catalog::shared::row_data::PhysicalRow<String>,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => module.apply(row_id, row),
            Self::ExchangeRates(module) => IndexProjection::apply(module, row_id, row),
            Self::DocumentsTypst(module) => IndexProjection::apply(module, row_id, row),
            Self::DocumentsText(module) => IndexProjection::apply(module, row_id, row),
            Self::FinancialReports(module) => IndexProjection::apply(module, row_id, row),
            Self::PostingTemplates(module) => IndexProjection::apply(module, row_id, row),
            Self::CarryManual(module) => IndexProjection::apply(module, row_id, row),
            Self::CarryAccounts(module) => IndexProjection::apply(module, row_id, row),
            Self::LegalArchive(module) => IndexProjection::apply(module, row_id, row),
            Self::ConnectTables(module) => IndexProjection::apply(module, row_id, row),
            Self::WarehouseDispatch(module) => IndexProjection::apply(module, row_id, row),
            Self::Xml(module) => IndexProjection::apply(module, row_id, row),
            Self::Einvoicing(module) => IndexProjection::apply(module, row_id, row),
            Self::BankReconciliation(module) => IndexProjection::apply(module, row_id, row),
            Self::SingleEntryAccounting(module) => IndexProjection::apply(module, row_id, row),
            Self::Companies(module) => IndexProjection::apply(module, row_id, row),
            Self::CompanyDirectory(module) => IndexProjection::apply(module, row_id, row),
            Self::InventoryValuation(module) => IndexProjection::apply(module, row_id, row),
            Self::Pricing(module) => IndexProjection::apply(module, row_id, row),
        }
    }
}

pub(crate) enum ModulePublicProjection {
    Accounting(<AccountingCapability as Capability>::PublicProjection),
    ExchangeRates(<ExchangeRatesCapability as Capability>::PublicProjection),
    DocumentsTypst(<TypstCapability as Capability>::PublicProjection),
    DocumentsText(<TextCapability as Capability>::PublicProjection),
    FinancialReports(<ReportsCapability as Capability>::PublicProjection),
    PostingTemplates(<PostingTemplatesCapability as Capability>::PublicProjection),
    CarryManual(<CarryManualCapability as Capability>::PublicProjection),
    CarryAccounts(<CarryAccountsCapability as Capability>::PublicProjection),
    LegalArchive(<LegalArchiveCapability as Capability>::PublicProjection),
    ConnectTables(<ConnectTablesCapability as Capability>::PublicProjection),
    WarehouseDispatch(<WarehouseDispatchCapability as Capability>::PublicProjection),
    Xml(<XmlCapability as Capability>::PublicProjection),
    Einvoicing(<EinvoicingCapability as Capability>::PublicProjection),
    BankReconciliation(<BankReconciliationCapability as Capability>::PublicProjection),
    SingleEntryAccounting(<SingleEntryAccountingCapability as Capability>::PublicProjection),
    Companies(<CompaniesCapability as Capability>::PublicProjection),
    CompanyDirectory(<CompanyDirectoryCapability as Capability>::PublicProjection),
    InventoryValuation(<InventoryValuationCapability as Capability>::PublicProjection),
    Pricing(<PricingCapability as Capability>::PublicProjection),
}

impl PublicProjection for ModulePublicProjection {
    fn apply(&self, row_id: i64, output: &mut serde_json::Value) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => module.apply(row_id, output),
            Self::ExchangeRates(module) => PublicProjection::apply(module, row_id, output),
            Self::DocumentsTypst(module) => PublicProjection::apply(module, row_id, output),
            Self::DocumentsText(module) => PublicProjection::apply(module, row_id, output),
            Self::FinancialReports(module) => PublicProjection::apply(module, row_id, output),
            Self::PostingTemplates(module) => PublicProjection::apply(module, row_id, output),
            Self::CarryManual(module) => PublicProjection::apply(module, row_id, output),
            Self::CarryAccounts(module) => PublicProjection::apply(module, row_id, output),
            Self::LegalArchive(module) => PublicProjection::apply(module, row_id, output),
            Self::ConnectTables(module) => PublicProjection::apply(module, row_id, output),
            Self::WarehouseDispatch(module) => PublicProjection::apply(module, row_id, output),
            Self::Xml(module) => PublicProjection::apply(module, row_id, output),
            Self::Einvoicing(module) => PublicProjection::apply(module, row_id, output),
            Self::BankReconciliation(module) => PublicProjection::apply(module, row_id, output),
            Self::SingleEntryAccounting(module) => PublicProjection::apply(module, row_id, output),
            Self::Companies(module) => PublicProjection::apply(module, row_id, output),
            Self::CompanyDirectory(module) => PublicProjection::apply(module, row_id, output),
            Self::InventoryValuation(module) => PublicProjection::apply(module, row_id, output),
            Self::Pricing(module) => PublicProjection::apply(module, row_id, output),
        }
    }
    fn row_display_columns(&self, columns: &[String]) -> Option<Vec<String>> {
        match self {
            Self::Accounting(module) => module.row_display_columns(columns),
            Self::ExchangeRates(module) => module.row_display_columns(columns),
            Self::DocumentsTypst(module) => module.row_display_columns(columns),
            Self::DocumentsText(module) => module.row_display_columns(columns),
            Self::FinancialReports(module) => module.row_display_columns(columns),
            Self::PostingTemplates(module) => module.row_display_columns(columns),
            Self::CarryManual(module) => module.row_display_columns(columns),
            Self::CarryAccounts(module) => module.row_display_columns(columns),
            Self::LegalArchive(module) => module.row_display_columns(columns),
            Self::ConnectTables(module) => module.row_display_columns(columns),
            Self::WarehouseDispatch(module) => module.row_display_columns(columns),
            Self::Xml(module) => module.row_display_columns(columns),
            Self::Einvoicing(module) => module.row_display_columns(columns),
            Self::BankReconciliation(module) => module.row_display_columns(columns),
            Self::SingleEntryAccounting(module) => module.row_display_columns(columns),
            Self::Companies(module) => module.row_display_columns(columns),
            Self::CompanyDirectory(module) => module.row_display_columns(columns),
            Self::InventoryValuation(module) => module.row_display_columns(columns),
            Self::Pricing(module) => module.row_display_columns(columns),
        }
    }
}

impl CapabilityRegistry {
    pub(crate) fn search_text_column(
        &self,
        table_name: &str,
    ) -> Result<Option<&'static str>, Status> {
        self.validate()?;
        let canonical = common::alias::canonical_table_name(table_name);
        let mut column = None;
        for entry in &self.entries {
            if let Some(next) = entry.search_text_column(&canonical) {
                if column.is_some_and(|current| current != next) {
                    return Err(crate::i18n::status(
                        tonic::Code::FailedPrecondition,
                        "server-22ebe5246752",
                    ));
                }
                column = Some(next);
            }
        }
        Ok(column)
    }

    pub(crate) async fn authorize_structured_search(
        &self,
        pool: &PgPool,
        role: &str,
        profile_name: &str,
        table_name: &str,
    ) -> Result<bool, Status> {
        let selected = super::selection::for_profile(pool, profile_name).await?;
        selected.validate()?;
        let canonical = common::alias::canonical_table_name(table_name);
        let mut authorized = false;
        for entry in &selected.entries {
            authorized |= entry
                .authorize_structured_search(pool, role, profile_name, &canonical)
                .await?;
        }
        Ok(authorized)
    }

    pub(crate) async fn public_projections(
        &self,
        pool: &PgPool,
        context: &super::PublicProjectionContext<'_>,
    ) -> Result<super::PublicProjections, Status> {
        let selected = super::selection::for_profile(pool, context.profile_name).await?;
        selected.validate()?;
        let mut values = Vec::new();
        for entry in &selected.entries {
            values.extend(entry.public_projections(pool, context).await?);
        }
        Ok(super::PublicProjections::new(values))
    }

    pub(crate) async fn index_projections(
        &self,
        connection: &mut PgConnection,
        profile_name: &str,
        table_definition_id: i64,
    ) -> Result<super::IndexProjections, Status> {
        let selected = super::selection::for_profile_on(&mut *connection, profile_name).await?;
        selected.validate()?;
        let mut values = Vec::new();
        for entry in &selected.entries {
            values.extend(
                entry
                    .index_projections(connection, profile_name, table_definition_id)
                    .await?,
            );
        }
        Ok(super::IndexProjections::new(values))
    }
}
