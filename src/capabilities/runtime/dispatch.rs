use common::field_type::FieldType;
use std::collections::{BTreeSet, HashSet};

use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use tonic::Status;

use super::*;
use crate::column_types::registry::ColumnTypeSpec;
use crate::column_types::storage::Storage;
use crate::table_definition::models::{
    ColumnSemantics, ColumnDeclaration, ExpandedColumn, TableDefinitionRequest,
};

use crate::modules::accounting::capability::AccountingCapability;
use crate::modules::bank_reconciliation::BankReconciliationCapability;
use crate::modules::companies::CompaniesCapability;
use crate::modules::company_directory::CompanyDirectoryCapability;
use crate::modules::documents_text::TextCapability;
use crate::modules::documents_typst::TypstCapability;
use crate::modules::einvoicing::EinvoicingCapability;
use crate::modules::eshop::EshopCapability;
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

#[derive(Clone, Copy)]
pub(crate) enum Module {
    Accounting(AccountingCapability),
    ExchangeRates(ExchangeRatesCapability),
    DocumentsTypst(TypstCapability),
    DocumentsText(TextCapability),
    FinancialReports(ReportsCapability),
    PostingTemplates(PostingTemplatesCapability),
    CarryManual(CarryManualCapability),
    CarryAccounts(CarryAccountsCapability),
    LegalArchive(LegalArchiveCapability),
    ConnectTables(ConnectTablesCapability),
    WarehouseDispatch(WarehouseDispatchCapability),
    Xml(XmlCapability),
    Einvoicing(EinvoicingCapability),
    Eshop(EshopCapability),
    BankReconciliation(BankReconciliationCapability),
    SingleEntryAccounting(SingleEntryAccountingCapability),
    Companies(CompaniesCapability),
    CompanyDirectory(CompanyDirectoryCapability),
    InventoryValuation(InventoryValuationCapability),
    Pricing(PricingCapability),
    Sales(crate::modules::sales::SalesCapability),
}

impl Module {
    pub(crate) async fn uses_inventory_binding(
        &self,
        connection: &mut PgConnection,
        schema_id: i64,
        binding_id: i64,
    ) -> Result<bool, Status> {
        match self {
            Self::Accounting(module) => {
                Capability::uses_inventory_binding(module, connection, schema_id, binding_id).await
            }
            Self::ExchangeRates(module) => {
                Capability::uses_inventory_binding(module, connection, schema_id, binding_id).await
            }
            Self::DocumentsTypst(module) => {
                Capability::uses_inventory_binding(module, connection, schema_id, binding_id).await
            }
            Self::DocumentsText(module) => {
                Capability::uses_inventory_binding(module, connection, schema_id, binding_id).await
            }
            Self::FinancialReports(module) => {
                Capability::uses_inventory_binding(module, connection, schema_id, binding_id).await
            }
            Self::PostingTemplates(module) => {
                Capability::uses_inventory_binding(module, connection, schema_id, binding_id).await
            }
            Self::CarryManual(module) => {
                Capability::uses_inventory_binding(module, connection, schema_id, binding_id).await
            }
            Self::CarryAccounts(module) => {
                Capability::uses_inventory_binding(module, connection, schema_id, binding_id).await
            }
            Self::LegalArchive(module) => {
                Capability::uses_inventory_binding(module, connection, schema_id, binding_id).await
            }
            Self::ConnectTables(module) => {
                Capability::uses_inventory_binding(module, connection, schema_id, binding_id).await
            }
            Self::WarehouseDispatch(module) => {
                Capability::uses_inventory_binding(module, connection, schema_id, binding_id).await
            }
            Self::Xml(module) => {
                Capability::uses_inventory_binding(module, connection, schema_id, binding_id).await
            }
            Self::Einvoicing(module) => {
                Capability::uses_inventory_binding(module, connection, schema_id, binding_id).await
            }
            Self::Eshop(module) => {
                Capability::uses_inventory_binding(module, connection, schema_id, binding_id).await
            }
            Self::BankReconciliation(module) => {
                Capability::uses_inventory_binding(module, connection, schema_id, binding_id).await
            }
            Self::SingleEntryAccounting(module) => {
                Capability::uses_inventory_binding(module, connection, schema_id, binding_id).await
            }
            Self::Sales(module) => {
                Capability::uses_inventory_binding(module, connection, schema_id, binding_id).await
            }
            Self::Companies(module) => {
                Capability::uses_inventory_binding(module, connection, schema_id, binding_id).await
            }
            Self::CompanyDirectory(module) => {
                Capability::uses_inventory_binding(module, connection, schema_id, binding_id).await
            }
            Self::InventoryValuation(module) => {
                Capability::uses_inventory_binding(module, connection, schema_id, binding_id).await
            }
            Self::Pricing(module) => {
                Capability::uses_inventory_binding(module, connection, schema_id, binding_id).await
            }
        }
    }

    pub(crate) fn guards_closed_periods(&self) -> bool {
        match self {
            Self::Accounting(module) => Capability::guards_closed_periods(module),
            Self::ExchangeRates(module) => Capability::guards_closed_periods(module),
            Self::DocumentsTypst(module) => Capability::guards_closed_periods(module),
            Self::DocumentsText(module) => Capability::guards_closed_periods(module),
            Self::FinancialReports(module) => Capability::guards_closed_periods(module),
            Self::PostingTemplates(module) => Capability::guards_closed_periods(module),
            Self::CarryManual(module) => Capability::guards_closed_periods(module),
            Self::CarryAccounts(module) => Capability::guards_closed_periods(module),
            Self::LegalArchive(module) => Capability::guards_closed_periods(module),
            Self::ConnectTables(module) => Capability::guards_closed_periods(module),
            Self::WarehouseDispatch(module) => Capability::guards_closed_periods(module),
            Self::Xml(module) => Capability::guards_closed_periods(module),
            Self::Einvoicing(module) => Capability::guards_closed_periods(module),
            Self::Eshop(module) => Capability::guards_closed_periods(module),
            Self::BankReconciliation(module) => Capability::guards_closed_periods(module),
            Self::SingleEntryAccounting(module) => {
                Capability::guards_closed_periods(module)
            }
            Self::Sales(module) => Capability::guards_closed_periods(module),
            Self::Companies(module) => Capability::guards_closed_periods(module),
            Self::CompanyDirectory(module) => Capability::guards_closed_periods(module),
            Self::InventoryValuation(module) => Capability::guards_closed_periods(module),
            Self::Pricing(module) => Capability::guards_closed_periods(module),
        }
    }

    pub(crate) async fn ensure_dates_mutable(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        dates: &BTreeSet<Option<jiff::civil::Date>>,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => module.ensure_dates_mutable(tx, schema_id, dates).await,
            Self::ExchangeRates(module) => module.ensure_dates_mutable(tx, schema_id, dates).await,
            Self::DocumentsTypst(module) => module.ensure_dates_mutable(tx, schema_id, dates).await,
            Self::DocumentsText(module) => module.ensure_dates_mutable(tx, schema_id, dates).await,
            Self::FinancialReports(module) => module.ensure_dates_mutable(tx, schema_id, dates).await,
            Self::PostingTemplates(module) => module.ensure_dates_mutable(tx, schema_id, dates).await,
            Self::CarryManual(module) => module.ensure_dates_mutable(tx, schema_id, dates).await,
            Self::CarryAccounts(module) => module.ensure_dates_mutable(tx, schema_id, dates).await,
            Self::LegalArchive(module) => module.ensure_dates_mutable(tx, schema_id, dates).await,
            Self::ConnectTables(module) => module.ensure_dates_mutable(tx, schema_id, dates).await,
            Self::WarehouseDispatch(module) => module.ensure_dates_mutable(tx, schema_id, dates).await,
            Self::Xml(module) => module.ensure_dates_mutable(tx, schema_id, dates).await,
            Self::Einvoicing(module) => module.ensure_dates_mutable(tx, schema_id, dates).await,
            Self::Eshop(module) => module.ensure_dates_mutable(tx, schema_id, dates).await,
            Self::BankReconciliation(module) => module.ensure_dates_mutable(tx, schema_id, dates).await,
            Self::SingleEntryAccounting(module) => {
                module.ensure_dates_mutable(tx, schema_id, dates).await
            }
            Self::Sales(module) => module.ensure_dates_mutable(tx, schema_id, dates).await,
            Self::Companies(module) => module.ensure_dates_mutable(tx, schema_id, dates).await,
            Self::CompanyDirectory(module) => module.ensure_dates_mutable(tx, schema_id, dates).await,
            Self::InventoryValuation(module) => module.ensure_dates_mutable(tx, schema_id, dates).await,
            Self::Pricing(module) => module.ensure_dates_mutable(tx, schema_id, dates).await,
        }
    }

    pub(crate) fn supports_inventory_accounting(&self) -> bool {
        match self {
            Self::Accounting(module) => Capability::supports_inventory_accounting(module),
            Self::ExchangeRates(module) => Capability::supports_inventory_accounting(module),
            Self::DocumentsTypst(module) => Capability::supports_inventory_accounting(module),
            Self::DocumentsText(module) => Capability::supports_inventory_accounting(module),
            Self::FinancialReports(module) => Capability::supports_inventory_accounting(module),
            Self::PostingTemplates(module) => Capability::supports_inventory_accounting(module),
            Self::CarryManual(module) => Capability::supports_inventory_accounting(module),
            Self::CarryAccounts(module) => Capability::supports_inventory_accounting(module),
            Self::LegalArchive(module) => Capability::supports_inventory_accounting(module),
            Self::ConnectTables(module) => Capability::supports_inventory_accounting(module),
            Self::WarehouseDispatch(module) => Capability::supports_inventory_accounting(module),
            Self::Xml(module) => Capability::supports_inventory_accounting(module),
            Self::Einvoicing(module) => Capability::supports_inventory_accounting(module),
            Self::Eshop(module) => Capability::supports_inventory_accounting(module),
            Self::BankReconciliation(module) => Capability::supports_inventory_accounting(module),
            Self::SingleEntryAccounting(module) => {
                Capability::supports_inventory_accounting(module)
            }
            Self::Sales(module) => Capability::supports_inventory_accounting(module),
            Self::Companies(module) => Capability::supports_inventory_accounting(module),
            Self::CompanyDirectory(module) => Capability::supports_inventory_accounting(module),
            Self::InventoryValuation(module) => Capability::supports_inventory_accounting(module),
            Self::Pricing(module) => Capability::supports_inventory_accounting(module),
        }
    }

    pub(crate) fn authorize_inventory_accounting_read(
        &self,
        role: &str,
        profile: &str,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => {
                Capability::authorize_inventory_accounting_read(module, role, profile)
            }
            Self::ExchangeRates(module) => {
                Capability::authorize_inventory_accounting_read(module, role, profile)
            }
            Self::DocumentsTypst(module) => {
                Capability::authorize_inventory_accounting_read(module, role, profile)
            }
            Self::DocumentsText(module) => {
                Capability::authorize_inventory_accounting_read(module, role, profile)
            }
            Self::FinancialReports(module) => {
                Capability::authorize_inventory_accounting_read(module, role, profile)
            }
            Self::PostingTemplates(module) => {
                Capability::authorize_inventory_accounting_read(module, role, profile)
            }
            Self::CarryManual(module) => {
                Capability::authorize_inventory_accounting_read(module, role, profile)
            }
            Self::CarryAccounts(module) => {
                Capability::authorize_inventory_accounting_read(module, role, profile)
            }
            Self::LegalArchive(module) => {
                Capability::authorize_inventory_accounting_read(module, role, profile)
            }
            Self::ConnectTables(module) => {
                Capability::authorize_inventory_accounting_read(module, role, profile)
            }
            Self::WarehouseDispatch(module) => {
                Capability::authorize_inventory_accounting_read(module, role, profile)
            }
            Self::Xml(module) => {
                Capability::authorize_inventory_accounting_read(module, role, profile)
            }
            Self::Einvoicing(module) => {
                Capability::authorize_inventory_accounting_read(module, role, profile)
            }
            Self::Eshop(module) => {
                Capability::authorize_inventory_accounting_read(module, role, profile)
            }
            Self::BankReconciliation(module) => {
                Capability::authorize_inventory_accounting_read(module, role, profile)
            }
            Self::SingleEntryAccounting(module) => {
                Capability::authorize_inventory_accounting_read(module, role, profile)
            }
            Self::Sales(module) => {
                Capability::authorize_inventory_accounting_read(module, role, profile)
            }
            Self::Companies(module) => {
                Capability::authorize_inventory_accounting_read(module, role, profile)
            }
            Self::CompanyDirectory(module) => {
                Capability::authorize_inventory_accounting_read(module, role, profile)
            }
            Self::InventoryValuation(module) => {
                Capability::authorize_inventory_accounting_read(module, role, profile)
            }
            Self::Pricing(module) => {
                Capability::authorize_inventory_accounting_read(module, role, profile)
            }
        }
    }

    pub(crate) async fn inventory_accounting_currency(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
    ) -> Result<String, Status> {
        match self {
            Self::Accounting(module) => {
                Capability::inventory_accounting_currency(module, tx, schema_id).await
            }
            Self::ExchangeRates(module) => {
                Capability::inventory_accounting_currency(module, tx, schema_id).await
            }
            Self::DocumentsTypst(module) => {
                Capability::inventory_accounting_currency(module, tx, schema_id).await
            }
            Self::DocumentsText(module) => {
                Capability::inventory_accounting_currency(module, tx, schema_id).await
            }
            Self::FinancialReports(module) => {
                Capability::inventory_accounting_currency(module, tx, schema_id).await
            }
            Self::PostingTemplates(module) => {
                Capability::inventory_accounting_currency(module, tx, schema_id).await
            }
            Self::CarryManual(module) => {
                Capability::inventory_accounting_currency(module, tx, schema_id).await
            }
            Self::CarryAccounts(module) => {
                Capability::inventory_accounting_currency(module, tx, schema_id).await
            }
            Self::LegalArchive(module) => {
                Capability::inventory_accounting_currency(module, tx, schema_id).await
            }
            Self::ConnectTables(module) => {
                Capability::inventory_accounting_currency(module, tx, schema_id).await
            }
            Self::WarehouseDispatch(module) => {
                Capability::inventory_accounting_currency(module, tx, schema_id).await
            }
            Self::Xml(module) => {
                Capability::inventory_accounting_currency(module, tx, schema_id).await
            }
            Self::Einvoicing(module) => {
                Capability::inventory_accounting_currency(module, tx, schema_id).await
            }
            Self::Eshop(module) => {
                Capability::inventory_accounting_currency(module, tx, schema_id).await
            }
            Self::BankReconciliation(module) => {
                Capability::inventory_accounting_currency(module, tx, schema_id).await
            }
            Self::SingleEntryAccounting(module) => {
                Capability::inventory_accounting_currency(module, tx, schema_id).await
            }
            Self::Sales(module) => {
                Capability::inventory_accounting_currency(module, tx, schema_id).await
            }
            Self::Companies(module) => {
                Capability::inventory_accounting_currency(module, tx, schema_id).await
            }
            Self::CompanyDirectory(module) => {
                Capability::inventory_accounting_currency(module, tx, schema_id).await
            }
            Self::InventoryValuation(module) => {
                Capability::inventory_accounting_currency(module, tx, schema_id).await
            }
            Self::Pricing(module) => {
                Capability::inventory_accounting_currency(module, tx, schema_id).await
            }
        }
    }

    pub(crate) async fn inventory_accounting_revisions(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
    ) -> Result<Vec<(i64, i64, bool)>, Status> {
        match self {
            Self::Accounting(module) => {
                Capability::inventory_accounting_revisions(module, tx, schema_id).await
            }
            Self::ExchangeRates(module) => {
                Capability::inventory_accounting_revisions(module, tx, schema_id).await
            }
            Self::DocumentsTypst(module) => {
                Capability::inventory_accounting_revisions(module, tx, schema_id).await
            }
            Self::DocumentsText(module) => {
                Capability::inventory_accounting_revisions(module, tx, schema_id).await
            }
            Self::FinancialReports(module) => {
                Capability::inventory_accounting_revisions(module, tx, schema_id).await
            }
            Self::PostingTemplates(module) => {
                Capability::inventory_accounting_revisions(module, tx, schema_id).await
            }
            Self::CarryManual(module) => {
                Capability::inventory_accounting_revisions(module, tx, schema_id).await
            }
            Self::CarryAccounts(module) => {
                Capability::inventory_accounting_revisions(module, tx, schema_id).await
            }
            Self::LegalArchive(module) => {
                Capability::inventory_accounting_revisions(module, tx, schema_id).await
            }
            Self::ConnectTables(module) => {
                Capability::inventory_accounting_revisions(module, tx, schema_id).await
            }
            Self::WarehouseDispatch(module) => {
                Capability::inventory_accounting_revisions(module, tx, schema_id).await
            }
            Self::Xml(module) => {
                Capability::inventory_accounting_revisions(module, tx, schema_id).await
            }
            Self::Einvoicing(module) => {
                Capability::inventory_accounting_revisions(module, tx, schema_id).await
            }
            Self::Eshop(module) => {
                Capability::inventory_accounting_revisions(module, tx, schema_id).await
            }
            Self::BankReconciliation(module) => {
                Capability::inventory_accounting_revisions(module, tx, schema_id).await
            }
            Self::SingleEntryAccounting(module) => {
                Capability::inventory_accounting_revisions(module, tx, schema_id).await
            }
            Self::Sales(module) => {
                Capability::inventory_accounting_revisions(module, tx, schema_id).await
            }
            Self::Companies(module) => {
                Capability::inventory_accounting_revisions(module, tx, schema_id).await
            }
            Self::CompanyDirectory(module) => {
                Capability::inventory_accounting_revisions(module, tx, schema_id).await
            }
            Self::InventoryValuation(module) => {
                Capability::inventory_accounting_revisions(module, tx, schema_id).await
            }
            Self::Pricing(module) => {
                Capability::inventory_accounting_revisions(module, tx, schema_id).await
            }
        }
    }

    pub(crate) fn exclusive_roles(
        &self,
    ) -> &'static [common::proto::kompress::table_definition::ModuleRole] {
        match self {
            Self::Accounting(module) => module.exclusive_roles(),
            Self::ExchangeRates(module) => module.exclusive_roles(),
            Self::DocumentsTypst(module) => module.exclusive_roles(),
            Self::DocumentsText(module) => module.exclusive_roles(),
            Self::FinancialReports(module) => module.exclusive_roles(),
            Self::PostingTemplates(module) => module.exclusive_roles(),
            Self::CarryManual(module) => module.exclusive_roles(),
            Self::CarryAccounts(module) => module.exclusive_roles(),
            Self::LegalArchive(module) => module.exclusive_roles(),
            Self::ConnectTables(module) => module.exclusive_roles(),
            Self::WarehouseDispatch(module) => module.exclusive_roles(),
            Self::Xml(module) => module.exclusive_roles(),
            Self::Einvoicing(module) => module.exclusive_roles(),
            Self::Eshop(module) => module.exclusive_roles(),
            Self::BankReconciliation(module) => module.exclusive_roles(),
            Self::SingleEntryAccounting(module) => module.exclusive_roles(),
            Self::Sales(module) => module.exclusive_roles(),
            Self::Companies(module) => module.exclusive_roles(),
            Self::CompanyDirectory(module) => module.exclusive_roles(),
            Self::InventoryValuation(module) => module.exclusive_roles(),
            Self::Pricing(module) => module.exclusive_roles(),
        }
    }

    pub(crate) fn table_group(&self) -> TableGroup {
        match self {
            Self::Accounting(module) => module.table_group(),
            Self::ExchangeRates(module) => module.table_group(),
            Self::DocumentsTypst(module) => module.table_group(),
            Self::DocumentsText(module) => module.table_group(),
            Self::FinancialReports(module) => module.table_group(),
            Self::PostingTemplates(module) => module.table_group(),
            Self::CarryManual(module) => module.table_group(),
            Self::CarryAccounts(module) => module.table_group(),
            Self::LegalArchive(module) => module.table_group(),
            Self::ConnectTables(module) => module.table_group(),
            Self::WarehouseDispatch(module) => module.table_group(),
            Self::Xml(module) => module.table_group(),
            Self::Einvoicing(module) => module.table_group(),
            Self::Eshop(module) => module.table_group(),
            Self::BankReconciliation(module) => module.table_group(),
            Self::SingleEntryAccounting(module) => module.table_group(),
            Self::Sales(module) => module.table_group(),
            Self::Companies(module) => module.table_group(),
            Self::CompanyDirectory(module) => module.table_group(),
            Self::InventoryValuation(module) => module.table_group(),
            Self::Pricing(module) => module.table_group(),
        }
    }

    pub(crate) fn exposed_data(&self) -> &'static [DataExport] {
        match self {
            Self::Accounting(module) => module.exposed_data(),
            Self::ExchangeRates(module) => module.exposed_data(),
            Self::DocumentsTypst(module) => module.exposed_data(),
            Self::DocumentsText(module) => module.exposed_data(),
            Self::FinancialReports(module) => module.exposed_data(),
            Self::PostingTemplates(module) => module.exposed_data(),
            Self::CarryManual(module) => module.exposed_data(),
            Self::CarryAccounts(module) => module.exposed_data(),
            Self::LegalArchive(module) => module.exposed_data(),
            Self::ConnectTables(module) => module.exposed_data(),
            Self::WarehouseDispatch(module) => module.exposed_data(),
            Self::Xml(module) => module.exposed_data(),
            Self::Einvoicing(module) => module.exposed_data(),
            Self::Eshop(module) => module.exposed_data(),
            Self::BankReconciliation(module) => module.exposed_data(),
            Self::SingleEntryAccounting(module) => module.exposed_data(),
            Self::Sales(module) => module.exposed_data(),
            Self::Companies(module) => module.exposed_data(),
            Self::CompanyDirectory(module) => module.exposed_data(),
            Self::InventoryValuation(module) => module.exposed_data(),
            Self::Pricing(module) => module.exposed_data(),
        }
    }

    pub(crate) fn required_modules(&self) -> &'static [&'static str] {
        match self {
            Self::Accounting(module) => module.required_modules(),
            Self::ExchangeRates(module) => module.required_modules(),
            Self::DocumentsTypst(module) => module.required_modules(),
            Self::DocumentsText(module) => module.required_modules(),
            Self::FinancialReports(module) => module.required_modules(),
            Self::PostingTemplates(module) => module.required_modules(),
            Self::CarryManual(module) => module.required_modules(),
            Self::CarryAccounts(module) => module.required_modules(),
            Self::LegalArchive(module) => module.required_modules(),
            Self::ConnectTables(module) => module.required_modules(),
            Self::WarehouseDispatch(module) => module.required_modules(),
            Self::Xml(module) => module.required_modules(),
            Self::Einvoicing(module) => module.required_modules(),
            Self::Eshop(module) => module.required_modules(),
            Self::BankReconciliation(module) => module.required_modules(),
            Self::SingleEntryAccounting(module) => module.required_modules(),
            Self::Sales(module) => module.required_modules(),
            Self::Companies(module) => module.required_modules(),
            Self::CompanyDirectory(module) => module.required_modules(),
            Self::InventoryValuation(module) => module.required_modules(),
            Self::Pricing(module) => module.required_modules(),
        }
    }

    pub(crate) fn requested_data(&self) -> &'static [DataExportId] {
        match self {
            Self::Accounting(module) => module.requested_data(),
            Self::ExchangeRates(module) => module.requested_data(),
            Self::DocumentsTypst(module) => module.requested_data(),
            Self::DocumentsText(module) => module.requested_data(),
            Self::FinancialReports(module) => module.requested_data(),
            Self::PostingTemplates(module) => module.requested_data(),
            Self::CarryManual(module) => module.requested_data(),
            Self::CarryAccounts(module) => module.requested_data(),
            Self::LegalArchive(module) => module.requested_data(),
            Self::ConnectTables(module) => module.requested_data(),
            Self::WarehouseDispatch(module) => module.requested_data(),
            Self::Xml(module) => module.requested_data(),
            Self::Einvoicing(module) => module.requested_data(),
            Self::Eshop(module) => module.requested_data(),
            Self::BankReconciliation(module) => module.requested_data(),
            Self::SingleEntryAccounting(module) => module.requested_data(),
            Self::Sales(module) => module.requested_data(),
            Self::Companies(module) => module.requested_data(),
            Self::CompanyDirectory(module) => module.requested_data(),
            Self::InventoryValuation(module) => module.requested_data(),
            Self::Pricing(module) => module.requested_data(),
        }
    }

    pub(crate) fn tables(&self) -> Vec<crate::catalog::module_tables::exposure::ExposedTable> {
        match self {
            Self::Accounting(module) => Capability::tables(module),
            Self::ExchangeRates(module) => Capability::tables(module),
            Self::DocumentsTypst(module) => Capability::tables(module),
            Self::DocumentsText(module) => Capability::tables(module),
            Self::FinancialReports(module) => Capability::tables(module),
            Self::PostingTemplates(module) => Capability::tables(module),
            Self::CarryManual(module) => Capability::tables(module),
            Self::CarryAccounts(module) => Capability::tables(module),
            Self::LegalArchive(module) => Capability::tables(module),
            Self::ConnectTables(module) => Capability::tables(module),
            Self::WarehouseDispatch(module) => Capability::tables(module),
            Self::Xml(module) => Capability::tables(module),
            Self::Einvoicing(module) => Capability::tables(module),
            Self::Eshop(module) => Capability::tables(module),
            Self::BankReconciliation(module) => Capability::tables(module),
            Self::SingleEntryAccounting(module) => Capability::tables(module),
            Self::Sales(module) => Capability::tables(module),
            Self::Companies(module) => Capability::tables(module),
            Self::CompanyDirectory(module) => Capability::tables(module),
            Self::InventoryValuation(module) => Capability::tables(module),
            Self::Pricing(module) => Capability::tables(module),
        }
    }

    pub(crate) fn global_tables(
        &self,
    ) -> Vec<crate::catalog::module_tables::exposure::ExposedTable> {
        match self {
            Self::Accounting(module) => Capability::global_tables(module),
            Self::ExchangeRates(module) => Capability::global_tables(module),
            Self::DocumentsTypst(module) => Capability::global_tables(module),
            Self::DocumentsText(module) => Capability::global_tables(module),
            Self::FinancialReports(module) => Capability::global_tables(module),
            Self::PostingTemplates(module) => Capability::global_tables(module),
            Self::CarryManual(module) => Capability::global_tables(module),
            Self::CarryAccounts(module) => Capability::global_tables(module),
            Self::LegalArchive(module) => Capability::global_tables(module),
            Self::ConnectTables(module) => Capability::global_tables(module),
            Self::WarehouseDispatch(module) => Capability::global_tables(module),
            Self::Xml(module) => Capability::global_tables(module),
            Self::Einvoicing(module) => Capability::global_tables(module),
            Self::Eshop(module) => Capability::global_tables(module),
            Self::BankReconciliation(module) => Capability::global_tables(module),
            Self::SingleEntryAccounting(module) => Capability::global_tables(module),
            Self::Sales(module) => Capability::global_tables(module),
            Self::Companies(module) => Capability::global_tables(module),
            Self::CompanyDirectory(module) => Capability::global_tables(module),
            Self::InventoryValuation(module) => Capability::global_tables(module),
            Self::Pricing(module) => Capability::global_tables(module),
        }
    }

    pub(super) async fn register_tables(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: super::ModuleContext<'_>,
    ) -> Result<(), Status> {
        let tables = self.tables();
        let selected = super::selection::for_profile_on(&mut **tx, context.profile_name).await?;
        let mut names = HashSet::new();
        for table in &tables {
            if !names.insert(common::alias::canonical_table_name(table.name())) {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-0484e4b3cd28",
                ));
            }
        }
        for table in &tables {
            if context.global && table.profile_scoped() && !table.registers_in_global_scope() {
                continue;
            }
            if table
                .required_modules()
                .any(|module_id| !selected.contains(module_id))
            {
                sqlx::query!(
                    "UPDATE table_definitions definition SET deleted = TRUE
                     WHERE schema_id = $1 AND canonical_table_name = $2
                       AND EXISTS (SELECT 1 FROM table_storage_bindings binding WHERE binding.table_definition_id = definition.id AND binding.owner_module = $3)",
                    context.schema_id,
                    common::alias::canonical_table_name(table.name()),
                    self.id(),
                )
                    .execute(&mut **tx).await.map_err(crate::error::internal)?;
                continue;
            }
            crate::catalog::module_tables::registration::register_exposed(
                tx,
                self.id(),
                context.schema_id,
                context.profile_name,
                table,
            )
            .await?;
        }
        Ok(())
    }

    pub(crate) fn document_format(&self) -> Option<crate::documents::DocumentFormat> {
        match self {
            Self::DocumentsTypst(_) => Some(crate::documents::DocumentFormat::Typst),
            Self::DocumentsText(_) => Some(crate::documents::DocumentFormat::PlainText),
            Self::FinancialReports(_) => None,
            Self::PostingTemplates(_) => None,
            Self::CarryManual(_) => None,
            Self::CarryAccounts(_) => None,
            Self::LegalArchive(_) => None,
            Self::ConnectTables(_) => None,
            Self::WarehouseDispatch(_) => None,
            Self::Xml(_) => None,
            Self::Einvoicing(_) => None,
            Self::Eshop(_) => None,
            Self::BankReconciliation(_) => None,
            Self::SingleEntryAccounting(_) => None,
            Self::Sales(_) => None,
            Self::Companies(_) => None,
            Self::CompanyDirectory(_) => None,
            Self::InventoryValuation(_) => None,
            Self::Pricing(_) => None,
            Self::Accounting(_) | Self::ExchangeRates(_) => None,
        }
    }

    pub(crate) fn migration_id(&self) -> &'static str {
        match self {
            Self::DocumentsTypst(_) | Self::DocumentsText(_) => "documents",
            Self::Accounting(_)
            | Self::ExchangeRates(_)
            | Self::FinancialReports(_)
            | Self::Eshop(_)
            | Self::BankReconciliation(_)
            | Self::SingleEntryAccounting(_)
            | Self::Sales(_)
            | Self::Companies(_)
            | Self::CompanyDirectory(_)
            | Self::InventoryValuation(_)
            | Self::Pricing(_)
            | Self::Einvoicing(_)
            | Self::ConnectTables(_)
            | Self::WarehouseDispatch(_)
            | Self::Xml(_)
            | Self::LegalArchive(_)
            | Self::PostingTemplates(_)
            | Self::CarryManual(_) => self.id(),
            Self::CarryAccounts(_) => "carry_accounts",
        }
    }

    pub(crate) fn currency_conversion(&self) -> Option<ModuleConversion> {
        match self {
            Self::Accounting(_) => None,
            Self::ExchangeRates(module) => Some(ModuleConversion::ExchangeRates(*module)),
            Self::DocumentsTypst(_) => None,
            Self::DocumentsText(_) => None,
            Self::FinancialReports(_) => None,
            Self::PostingTemplates(_) => None,
            Self::CarryManual(_) => None,
            Self::CarryAccounts(_) => None,
            Self::LegalArchive(_) => None,
            Self::ConnectTables(_) => None,
            Self::WarehouseDispatch(_) => None,
            Self::Xml(_) => None,
            Self::Einvoicing(_) => None,
            Self::Eshop(_) => None,
            Self::BankReconciliation(_) => None,
            Self::SingleEntryAccounting(_) => None,
            Self::Sales(_) => None,
            Self::Companies(_) => None,
            Self::CompanyDirectory(_) => None,
            Self::InventoryValuation(_) => None,
            Self::Pricing(_) => None,
        }
    }

    pub(crate) fn id(&self) -> &'static str {
        match self {
            Self::Accounting(module) => Capability::id(module),
            Self::ExchangeRates(module) => Capability::id(module),
            Self::DocumentsTypst(module) => Capability::id(module),
            Self::DocumentsText(module) => Capability::id(module),
            Self::FinancialReports(module) => Capability::id(module),
            Self::PostingTemplates(module) => Capability::id(module),
            Self::CarryManual(module) => Capability::id(module),
            Self::CarryAccounts(module) => Capability::id(module),
            Self::LegalArchive(module) => Capability::id(module),
            Self::ConnectTables(module) => Capability::id(module),
            Self::WarehouseDispatch(module) => Capability::id(module),
            Self::Xml(module) => Capability::id(module),
            Self::Einvoicing(module) => Capability::id(module),
            Self::Eshop(module) => Capability::id(module),
            Self::BankReconciliation(module) => Capability::id(module),
            Self::SingleEntryAccounting(module) => Capability::id(module),
            Self::Sales(module) => Capability::id(module),
            Self::Companies(module) => Capability::id(module),
            Self::CompanyDirectory(module) => Capability::id(module),
            Self::InventoryValuation(module) => Capability::id(module),
            Self::Pricing(module) => Capability::id(module),
        }
    }

    pub(crate) fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        match self {
            Self::Accounting(module) => Capability::migrations(module),
            Self::ExchangeRates(module) => Capability::migrations(module),
            Self::DocumentsTypst(module) => Capability::migrations(module),
            Self::DocumentsText(module) => Capability::migrations(module),
            Self::FinancialReports(module) => Capability::migrations(module),
            Self::PostingTemplates(module) => Capability::migrations(module),
            Self::CarryManual(module) => Capability::migrations(module),
            Self::CarryAccounts(module) => Capability::migrations(module),
            Self::LegalArchive(module) => Capability::migrations(module),
            Self::ConnectTables(module) => Capability::migrations(module),
            Self::WarehouseDispatch(module) => Capability::migrations(module),
            Self::Xml(module) => Capability::migrations(module),
            Self::Einvoicing(module) => Capability::migrations(module),
            Self::Eshop(module) => Capability::migrations(module),
            Self::BankReconciliation(module) => Capability::migrations(module),
            Self::SingleEntryAccounting(module) => Capability::migrations(module),
            Self::Sales(module) => Capability::migrations(module),
            Self::Companies(module) => Capability::migrations(module),
            Self::CompanyDirectory(module) => Capability::migrations(module),
            Self::InventoryValuation(module) => Capability::migrations(module),
            Self::Pricing(module) => Capability::migrations(module),
        }
    }

    pub(crate) fn profile_migrations(&self) -> Option<sqlx::migrate::Migrator> {
        match self {
            Self::Accounting(module) => Capability::profile_migrations(module),
            Self::ExchangeRates(module) => Capability::profile_migrations(module),
            Self::DocumentsTypst(module) => Capability::profile_migrations(module),
            Self::DocumentsText(module) => Capability::profile_migrations(module),
            Self::FinancialReports(module) => Capability::profile_migrations(module),
            Self::PostingTemplates(module) => Capability::profile_migrations(module),
            Self::CarryManual(module) => Capability::profile_migrations(module),
            Self::CarryAccounts(module) => Capability::profile_migrations(module),
            Self::LegalArchive(module) => Capability::profile_migrations(module),
            Self::ConnectTables(module) => Capability::profile_migrations(module),
            Self::WarehouseDispatch(module) => Capability::profile_migrations(module),
            Self::Xml(module) => Capability::profile_migrations(module),
            Self::Einvoicing(module) => Capability::profile_migrations(module),
            Self::Eshop(module) => Capability::profile_migrations(module),
            Self::BankReconciliation(module) => Capability::profile_migrations(module),
            Self::SingleEntryAccounting(module) => Capability::profile_migrations(module),
            Self::Sales(module) => Capability::profile_migrations(module),
            Self::Companies(module) => Capability::profile_migrations(module),
            Self::CompanyDirectory(module) => Capability::profile_migrations(module),
            Self::InventoryValuation(module) => Capability::profile_migrations(module),
            Self::Pricing(module) => Capability::profile_migrations(module),
        }
    }

    pub(in crate::capabilities) async fn migrate_profile(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: super::ModuleContext<'_>,
    ) -> Result<(), Status> {
        if !context.global
            && let Some(migrator) = self.profile_migrations()
        {
            crate::db::migrate_profile_module(tx, self.migration_id(), context, migrator).await?;
        }
        Ok(())
    }

    pub(crate) async fn activate(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: super::ModuleContext<'_>,
    ) -> Result<(), Status> {
        self.migrate_profile(tx, context).await?;
        match self {
            Self::Accounting(module) => Capability::activate(module, tx, context).await,
            Self::ExchangeRates(module) => Capability::activate(module, tx, context).await,
            Self::DocumentsTypst(module) => Capability::activate(module, tx, context).await,
            Self::DocumentsText(module) => Capability::activate(module, tx, context).await,
            Self::FinancialReports(module) => Capability::activate(module, tx, context).await,
            Self::PostingTemplates(module) => Capability::activate(module, tx, context).await,
            Self::CarryManual(module) => Capability::activate(module, tx, context).await,
            Self::CarryAccounts(module) => Capability::activate(module, tx, context).await,
            Self::LegalArchive(module) => Capability::activate(module, tx, context).await,
            Self::ConnectTables(module) => Capability::activate(module, tx, context).await,
            Self::WarehouseDispatch(module) => Capability::activate(module, tx, context).await,
            Self::Xml(module) => Capability::activate(module, tx, context).await,
            Self::Einvoicing(module) => Capability::activate(module, tx, context).await,
            Self::Eshop(module) => Capability::activate(module, tx, context).await,
            Self::BankReconciliation(module) => Capability::activate(module, tx, context).await,
            Self::SingleEntryAccounting(module) => Capability::activate(module, tx, context).await,
            Self::Sales(module) => Capability::activate(module, tx, context).await,
            Self::Companies(module) => Capability::activate(module, tx, context).await,
            Self::CompanyDirectory(module) => Capability::activate(module, tx, context).await,
            Self::InventoryValuation(module) => Capability::activate(module, tx, context).await,
            Self::Pricing(module) => Capability::activate(module, tx, context).await,
        }?;
        self.register_tables(tx, context).await
    }

    pub(crate) async fn enabled(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: super::ModuleContext<'_>,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => Capability::enabled(module, tx, context).await,
            Self::ExchangeRates(module) => Capability::enabled(module, tx, context).await,
            Self::DocumentsTypst(module) => Capability::enabled(module, tx, context).await,
            Self::DocumentsText(module) => Capability::enabled(module, tx, context).await,
            Self::FinancialReports(module) => Capability::enabled(module, tx, context).await,
            Self::PostingTemplates(module) => Capability::enabled(module, tx, context).await,
            Self::CarryManual(module) => Capability::enabled(module, tx, context).await,
            Self::CarryAccounts(module) => Capability::enabled(module, tx, context).await,
            Self::LegalArchive(module) => Capability::enabled(module, tx, context).await,
            Self::ConnectTables(module) => Capability::enabled(module, tx, context).await,
            Self::WarehouseDispatch(module) => Capability::enabled(module, tx, context).await,
            Self::Xml(module) => Capability::enabled(module, tx, context).await,
            Self::Einvoicing(module) => Capability::enabled(module, tx, context).await,
            Self::Eshop(module) => Capability::enabled(module, tx, context).await,
            Self::BankReconciliation(module) => Capability::enabled(module, tx, context).await,
            Self::SingleEntryAccounting(module) => Capability::enabled(module, tx, context).await,
            Self::Sales(module) => Capability::enabled(module, tx, context).await,
            Self::Companies(module) => Capability::enabled(module, tx, context).await,
            Self::CompanyDirectory(module) => Capability::enabled(module, tx, context).await,
            Self::InventoryValuation(module) => Capability::enabled(module, tx, context).await,
            Self::Pricing(module) => Capability::enabled(module, tx, context).await,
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
            Self::DocumentsTypst(module) => {
                Capability::validate_deactivation(module, tx, context).await
            }
            Self::DocumentsText(module) => {
                Capability::validate_deactivation(module, tx, context).await
            }
            Self::FinancialReports(module) => {
                Capability::validate_deactivation(module, tx, context).await
            }
            Self::PostingTemplates(module) => {
                Capability::validate_deactivation(module, tx, context).await
            }
            Self::CarryManual(module) => {
                Capability::validate_deactivation(module, tx, context).await
            }
            Self::CarryAccounts(module) => {
                Capability::validate_deactivation(module, tx, context).await
            }
            Self::LegalArchive(module) => {
                Capability::validate_deactivation(module, tx, context).await
            }
            Self::ConnectTables(module) => Capability::validate_deactivation(module, tx, context).await,
            Self::WarehouseDispatch(module) => Capability::validate_deactivation(module, tx, context).await,
            Self::Xml(module) => Capability::validate_deactivation(module, tx, context).await,
            Self::Einvoicing(module) => {
                Capability::validate_deactivation(module, tx, context).await
            }
            Self::Eshop(module) => Capability::validate_deactivation(module, tx, context).await,
            Self::BankReconciliation(module) => {
                Capability::validate_deactivation(module, tx, context).await
            }
            Self::SingleEntryAccounting(module) => {
                Capability::validate_deactivation(module, tx, context).await
            }
            Self::Sales(module) => Capability::validate_deactivation(module, tx, context).await,
            Self::Companies(module) => Capability::validate_deactivation(module, tx, context).await,
            Self::CompanyDirectory(module) => Capability::validate_deactivation(module, tx, context).await,
            Self::InventoryValuation(module) => {
                Capability::validate_deactivation(module, tx, context).await
            }
            Self::Pricing(module) => Capability::validate_deactivation(module, tx, context).await,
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
            Self::FinancialReports(_) => None,
            Self::PostingTemplates(_) => None,
            Self::CarryManual(_) => None,
            Self::CarryAccounts(_) => None,
            Self::LegalArchive(_) => None,
            Self::ConnectTables(module) => Capability::profile_blueprint(module).map(ModuleBlueprint::ConnectTables),
            Self::WarehouseDispatch(module) => Capability::profile_blueprint(module).map(ModuleBlueprint::WarehouseDispatch),
            Self::Xml(module) => Capability::profile_blueprint(module).map(ModuleBlueprint::Xml),
            Self::Einvoicing(module) => {
                Capability::profile_blueprint(module).map(ModuleBlueprint::Einvoicing)
            }
            Self::Eshop(_) => None,
            Self::BankReconciliation(_) => None,
            Self::SingleEntryAccounting(module) => {
                Capability::profile_blueprint(module).map(ModuleBlueprint::SingleEntryAccounting)
            }
            Self::Sales(module) => {
                Capability::profile_blueprint(module).map(ModuleBlueprint::Sales)
            }
            Self::Companies(_) => None,
            Self::CompanyDirectory(_) => None,
            Self::InventoryValuation(_) => None,
            Self::Pricing(module) => {
                Capability::profile_blueprint(module).map(ModuleBlueprint::Pricing)
            }
        }
    }

    pub(crate) fn column_roles(&self) -> &'static [super::ColumnRole] {
        match self {
            Self::Accounting(module) => Capability::column_roles(module),
            Self::ExchangeRates(module) => Capability::column_roles(module),
            Self::DocumentsTypst(module) => Capability::column_roles(module),
            Self::DocumentsText(module) => Capability::column_roles(module),
            Self::FinancialReports(module) => Capability::column_roles(module),
            Self::PostingTemplates(module) => Capability::column_roles(module),
            Self::CarryManual(module) => Capability::column_roles(module),
            Self::CarryAccounts(module) => Capability::column_roles(module),
            Self::LegalArchive(module) => Capability::column_roles(module),
            Self::ConnectTables(module) => Capability::column_roles(module),
            Self::WarehouseDispatch(module) => Capability::column_roles(module),
            Self::Xml(module) => Capability::column_roles(module),
            Self::Einvoicing(module) => Capability::column_roles(module),
            Self::Eshop(module) => Capability::column_roles(module),
            Self::BankReconciliation(module) => Capability::column_roles(module),
            Self::SingleEntryAccounting(module) => Capability::column_roles(module),
            Self::Sales(module) => Capability::column_roles(module),
            Self::Companies(module) => Capability::column_roles(module),
            Self::CompanyDirectory(module) => Capability::column_roles(module),
            Self::InventoryValuation(module) => Capability::column_roles(module),
            Self::Pricing(module) => Capability::column_roles(module),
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
            Self::FinancialReports(module) => {
                Capability::allows_system_column_alias(module, canonical_alias)
            }
            Self::PostingTemplates(module) => {
                Capability::allows_system_column_alias(module, canonical_alias)
            }
            Self::CarryManual(module) => {
                Capability::allows_system_column_alias(module, canonical_alias)
            }
            Self::CarryAccounts(module) => {
                Capability::allows_system_column_alias(module, canonical_alias)
            }
            Self::LegalArchive(module) => {
                Capability::allows_system_column_alias(module, canonical_alias)
            }
            Self::ConnectTables(module) => Capability::allows_system_column_alias(module, canonical_alias),
            Self::WarehouseDispatch(module) => Capability::allows_system_column_alias(module, canonical_alias),
            Self::Xml(module) => Capability::allows_system_column_alias(module, canonical_alias),
            Self::Einvoicing(module) => {
                Capability::allows_system_column_alias(module, canonical_alias)
            }
            Self::Eshop(module) => Capability::allows_system_column_alias(module, canonical_alias),
            Self::BankReconciliation(module) => {
                Capability::allows_system_column_alias(module, canonical_alias)
            }
            Self::SingleEntryAccounting(module) => {
                Capability::allows_system_column_alias(module, canonical_alias)
            }
            Self::Sales(module) => Capability::allows_system_column_alias(module, canonical_alias),
            Self::Companies(module) => {
                Capability::allows_system_column_alias(module, canonical_alias)
            }
            Self::CompanyDirectory(module) => {
                Capability::allows_system_column_alias(module, canonical_alias)
            }
            Self::InventoryValuation(module) => {
                Capability::allows_system_column_alias(module, canonical_alias)
            }
            Self::Pricing(module) => {
                Capability::allows_system_column_alias(module, canonical_alias)
            }
        }
    }

    pub(crate) async fn resolve_column_role(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table_definition_id: i64,
        role: crate::capabilities::contracts::ModuleColumnRole,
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
            Self::FinancialReports(module) => {
                Capability::resolve_column_role(module, tx, table_definition_id, role).await
            }
            Self::PostingTemplates(module) => {
                Capability::resolve_column_role(module, tx, table_definition_id, role).await
            }
            Self::CarryManual(module) => {
                Capability::resolve_column_role(module, tx, table_definition_id, role).await
            }
            Self::CarryAccounts(module) => {
                Capability::resolve_column_role(module, tx, table_definition_id, role).await
            }
            Self::LegalArchive(module) => {
                Capability::resolve_column_role(module, tx, table_definition_id, role).await
            }
            Self::ConnectTables(module) => {
                Capability::resolve_column_role(module, tx, table_definition_id, role).await
            }
            Self::WarehouseDispatch(module) => {
                Capability::resolve_column_role(module, tx, table_definition_id, role).await
            }
            Self::Xml(module) => {
                Capability::resolve_column_role(module, tx, table_definition_id, role).await
            }
            Self::Einvoicing(module) => {
                Capability::resolve_column_role(module, tx, table_definition_id, role).await
            }
            Self::Eshop(module) => {
                Capability::resolve_column_role(module, tx, table_definition_id, role).await
            }
            Self::BankReconciliation(module) => {
                Capability::resolve_column_role(module, tx, table_definition_id, role).await
            }
            Self::SingleEntryAccounting(module) => {
                Capability::resolve_column_role(module, tx, table_definition_id, role).await
            }
            Self::Sales(module) => {
                Capability::resolve_column_role(module, tx, table_definition_id, role).await
            }
            Self::Companies(module) => {
                Capability::resolve_column_role(module, tx, table_definition_id, role).await
            }
            Self::CompanyDirectory(module) => {
                Capability::resolve_column_role(module, tx, table_definition_id, role).await
            }
            Self::InventoryValuation(module) => {
                Capability::resolve_column_role(module, tx, table_definition_id, role).await
            }
            Self::Pricing(module) => {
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
            Self::FinancialReports(module) => Capability::operations(module),
            Self::PostingTemplates(module) => Capability::operations(module),
            Self::CarryManual(module) => Capability::operations(module),
            Self::CarryAccounts(module) => Capability::operations(module),
            Self::LegalArchive(module) => Capability::operations(module),
            Self::ConnectTables(module) => Capability::operations(module),
            Self::WarehouseDispatch(module) => Capability::operations(module),
            Self::Xml(module) => Capability::operations(module),
            Self::Einvoicing(module) => Capability::operations(module),
            Self::Eshop(module) => Capability::operations(module),
            Self::BankReconciliation(module) => Capability::operations(module),
            Self::SingleEntryAccounting(module) => Capability::operations(module),
            Self::Sales(module) => Capability::operations(module),
            Self::Companies(module) => Capability::operations(module),
            Self::CompanyDirectory(module) => Capability::operations(module),
            Self::InventoryValuation(module) => Capability::operations(module),
            Self::Pricing(module) => Capability::operations(module),
        }
    }

    pub(crate) fn column_types(&self) -> &'static [ColumnTypeSpec] {
        match self {
            Self::Accounting(module) => Capability::column_types(module),
            Self::ExchangeRates(module) => Capability::column_types(module),
            Self::DocumentsTypst(module) => Capability::column_types(module),
            Self::DocumentsText(module) => Capability::column_types(module),
            Self::FinancialReports(module) => Capability::column_types(module),
            Self::PostingTemplates(module) => Capability::column_types(module),
            Self::CarryManual(module) => Capability::column_types(module),
            Self::CarryAccounts(module) => Capability::column_types(module),
            Self::LegalArchive(module) => Capability::column_types(module),
            Self::ConnectTables(module) => Capability::column_types(module),
            Self::WarehouseDispatch(module) => Capability::column_types(module),
            Self::Xml(module) => Capability::column_types(module),
            Self::Einvoicing(module) => Capability::column_types(module),
            Self::Eshop(module) => Capability::column_types(module),
            Self::BankReconciliation(module) => Capability::column_types(module),
            Self::SingleEntryAccounting(module) => Capability::column_types(module),
            Self::Sales(module) => Capability::column_types(module),
            Self::Companies(module) => Capability::column_types(module),
            Self::CompanyDirectory(module) => Capability::column_types(module),
            Self::InventoryValuation(module) => Capability::column_types(module),
            Self::Pricing(module) => Capability::column_types(module),
        }
    }

    pub(crate) fn storage_type(&self, field_type: &FieldType) -> Option<Storage> {
        match self {
            Self::Accounting(module) => Capability::storage_type(module, field_type),
            Self::ExchangeRates(module) => Capability::storage_type(module, field_type),
            Self::DocumentsTypst(module) => Capability::storage_type(module, field_type),
            Self::DocumentsText(module) => Capability::storage_type(module, field_type),
            Self::FinancialReports(module) => Capability::storage_type(module, field_type),
            Self::PostingTemplates(module) => Capability::storage_type(module, field_type),
            Self::CarryManual(module) => Capability::storage_type(module, field_type),
            Self::CarryAccounts(module) => Capability::storage_type(module, field_type),
            Self::LegalArchive(module) => Capability::storage_type(module, field_type),
            Self::ConnectTables(module) => Capability::storage_type(module, field_type),
            Self::WarehouseDispatch(module) => Capability::storage_type(module, field_type),
            Self::Xml(module) => Capability::storage_type(module, field_type),
            Self::Einvoicing(module) => Capability::storage_type(module, field_type),
            Self::Eshop(module) => Capability::storage_type(module, field_type),
            Self::BankReconciliation(module) => Capability::storage_type(module, field_type),
            Self::SingleEntryAccounting(module) => Capability::storage_type(module, field_type),
            Self::Sales(module) => Capability::storage_type(module, field_type),
            Self::Companies(module) => Capability::storage_type(module, field_type),
            Self::CompanyDirectory(module) => Capability::storage_type(module, field_type),
            Self::InventoryValuation(module) => Capability::storage_type(module, field_type),
            Self::Pricing(module) => Capability::storage_type(module, field_type),
        }
    }

    pub(crate) fn validation_type(&self, field_type: &FieldType) -> Option<Storage> {
        match self {
            Self::Accounting(module) => Capability::validation_type(module, field_type),
            Self::ExchangeRates(module) => Capability::validation_type(module, field_type),
            Self::DocumentsTypst(module) => Capability::validation_type(module, field_type),
            Self::DocumentsText(module) => Capability::validation_type(module, field_type),
            Self::FinancialReports(module) => Capability::validation_type(module, field_type),
            Self::PostingTemplates(module) => Capability::validation_type(module, field_type),
            Self::CarryManual(module) => Capability::validation_type(module, field_type),
            Self::CarryAccounts(module) => Capability::validation_type(module, field_type),
            Self::LegalArchive(module) => Capability::validation_type(module, field_type),
            Self::ConnectTables(module) => Capability::validation_type(module, field_type),
            Self::WarehouseDispatch(module) => Capability::validation_type(module, field_type),
            Self::Xml(module) => Capability::validation_type(module, field_type),
            Self::Einvoicing(module) => Capability::validation_type(module, field_type),
            Self::Eshop(module) => Capability::validation_type(module, field_type),
            Self::BankReconciliation(module) => Capability::validation_type(module, field_type),
            Self::SingleEntryAccounting(module) => Capability::validation_type(module, field_type),
            Self::Sales(module) => Capability::validation_type(module, field_type),
            Self::Companies(module) => Capability::validation_type(module, field_type),
            Self::CompanyDirectory(module) => Capability::validation_type(module, field_type),
            Self::InventoryValuation(module) => Capability::validation_type(module, field_type),
            Self::Pricing(module) => Capability::validation_type(module, field_type),
        }
    }

    pub(crate) fn intrinsic_options(&self, field_type: &FieldType) -> Option<IntrinsicOptions> {
        match self {
            Self::Accounting(module) => Capability::intrinsic_options(module, field_type),
            Self::ExchangeRates(module) => Capability::intrinsic_options(module, field_type),
            Self::DocumentsTypst(module) => Capability::intrinsic_options(module, field_type),
            Self::DocumentsText(module) => Capability::intrinsic_options(module, field_type),
            Self::FinancialReports(module) => Capability::intrinsic_options(module, field_type),
            Self::PostingTemplates(module) => Capability::intrinsic_options(module, field_type),
            Self::CarryManual(module) => Capability::intrinsic_options(module, field_type),
            Self::CarryAccounts(module) => Capability::intrinsic_options(module, field_type),
            Self::LegalArchive(module) => Capability::intrinsic_options(module, field_type),
            Self::ConnectTables(module) => Capability::intrinsic_options(module, field_type),
            Self::WarehouseDispatch(module) => Capability::intrinsic_options(module, field_type),
            Self::Xml(module) => Capability::intrinsic_options(module, field_type),
            Self::Einvoicing(module) => Capability::intrinsic_options(module, field_type),
            Self::Eshop(module) => Capability::intrinsic_options(module, field_type),
            Self::BankReconciliation(module) => Capability::intrinsic_options(module, field_type),
            Self::SingleEntryAccounting(module) => {
                Capability::intrinsic_options(module, field_type)
            }
            Self::Sales(module) => Capability::intrinsic_options(module, field_type),
            Self::Companies(module) => Capability::intrinsic_options(module, field_type),
            Self::CompanyDirectory(module) => Capability::intrinsic_options(module, field_type),
            Self::InventoryValuation(module) => Capability::intrinsic_options(module, field_type),
            Self::Pricing(module) => Capability::intrinsic_options(module, field_type),
        }
    }

    pub(crate) fn validate_declarations(&self, columns: &[ColumnDeclaration]) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => Capability::validate_declarations(module, columns),
            Self::ExchangeRates(module) => Capability::validate_declarations(module, columns),
            Self::DocumentsTypst(module) => Capability::validate_declarations(module, columns),
            Self::DocumentsText(module) => Capability::validate_declarations(module, columns),
            Self::FinancialReports(module) => Capability::validate_declarations(module, columns),
            Self::PostingTemplates(module) => Capability::validate_declarations(module, columns),
            Self::CarryManual(module) => Capability::validate_declarations(module, columns),
            Self::CarryAccounts(module) => Capability::validate_declarations(module, columns),
            Self::LegalArchive(module) => Capability::validate_declarations(module, columns),
            Self::ConnectTables(module) => Capability::validate_declarations(module, columns),
            Self::WarehouseDispatch(module) => Capability::validate_declarations(module, columns),
            Self::Xml(module) => Capability::validate_declarations(module, columns),
            Self::Einvoicing(module) => Capability::validate_declarations(module, columns),
            Self::Eshop(module) => Capability::validate_declarations(module, columns),
            Self::BankReconciliation(module) => Capability::validate_declarations(module, columns),
            Self::SingleEntryAccounting(module) => {
                Capability::validate_declarations(module, columns)
            }
            Self::Sales(module) => Capability::validate_declarations(module, columns),
            Self::Companies(module) => Capability::validate_declarations(module, columns),
            Self::CompanyDirectory(module) => Capability::validate_declarations(module, columns),
            Self::InventoryValuation(module) => Capability::validate_declarations(module, columns),
            Self::Pricing(module) => Capability::validate_declarations(module, columns),
        }
    }

    pub(crate) fn expand_column(
        &self,
        column: &ColumnDeclaration,
        context: &mut ExpansionContext<'_>,
    ) -> Result<Option<Vec<ExpandedColumn>>, Status> {
        match self {
            Self::Accounting(module) => Capability::expand_column(module, column, context),
            Self::ExchangeRates(module) => Capability::expand_column(module, column, context),
            Self::DocumentsTypst(module) => Capability::expand_column(module, column, context),
            Self::DocumentsText(module) => Capability::expand_column(module, column, context),
            Self::FinancialReports(module) => Capability::expand_column(module, column, context),
            Self::PostingTemplates(module) => Capability::expand_column(module, column, context),
            Self::CarryManual(module) => Capability::expand_column(module, column, context),
            Self::CarryAccounts(module) => Capability::expand_column(module, column, context),
            Self::LegalArchive(module) => Capability::expand_column(module, column, context),
            Self::ConnectTables(module) => Capability::expand_column(module, column, context),
            Self::WarehouseDispatch(module) => Capability::expand_column(module, column, context),
            Self::Xml(module) => Capability::expand_column(module, column, context),
            Self::Einvoicing(module) => Capability::expand_column(module, column, context),
            Self::Eshop(module) => Capability::expand_column(module, column, context),
            Self::BankReconciliation(module) => Capability::expand_column(module, column, context),
            Self::SingleEntryAccounting(module) => {
                Capability::expand_column(module, column, context)
            }
            Self::Sales(module) => Capability::expand_column(module, column, context),
            Self::Companies(module) => Capability::expand_column(module, column, context),
            Self::CompanyDirectory(module) => Capability::expand_column(module, column, context),
            Self::InventoryValuation(module) => Capability::expand_column(module, column, context),
            Self::Pricing(module) => Capability::expand_column(module, column, context),
        }
    }

    pub(crate) fn indexes(&self, context: &IndexContext<'_>) -> Result<Vec<String>, Status> {
        match self {
            Self::Accounting(module) => Capability::indexes(module, context),
            Self::ExchangeRates(module) => Capability::indexes(module, context),
            Self::DocumentsTypst(module) => Capability::indexes(module, context),
            Self::DocumentsText(module) => Capability::indexes(module, context),
            Self::FinancialReports(module) => Capability::indexes(module, context),
            Self::PostingTemplates(module) => Capability::indexes(module, context),
            Self::CarryManual(module) => Capability::indexes(module, context),
            Self::CarryAccounts(module) => Capability::indexes(module, context),
            Self::LegalArchive(module) => Capability::indexes(module, context),
            Self::ConnectTables(module) => Capability::indexes(module, context),
            Self::WarehouseDispatch(module) => Capability::indexes(module, context),
            Self::Xml(module) => Capability::indexes(module, context),
            Self::Einvoicing(module) => Capability::indexes(module, context),
            Self::Eshop(module) => Capability::indexes(module, context),
            Self::BankReconciliation(module) => Capability::indexes(module, context),
            Self::SingleEntryAccounting(module) => Capability::indexes(module, context),
            Self::Sales(module) => Capability::indexes(module, context),
            Self::Companies(module) => Capability::indexes(module, context),
            Self::CompanyDirectory(module) => Capability::indexes(module, context),
            Self::InventoryValuation(module) => Capability::indexes(module, context),
            Self::Pricing(module) => Capability::indexes(module, context),
        }
    }

    pub(crate) fn reserved_tables(&self) -> &'static [&'static str] {
        match self {
            Self::Accounting(module) => Capability::reserved_tables(module),
            Self::ExchangeRates(module) => Capability::reserved_tables(module),
            Self::DocumentsTypst(module) => Capability::reserved_tables(module),
            Self::DocumentsText(module) => Capability::reserved_tables(module),
            Self::FinancialReports(module) => Capability::reserved_tables(module),
            Self::PostingTemplates(module) => Capability::reserved_tables(module),
            Self::CarryManual(module) => Capability::reserved_tables(module),
            Self::CarryAccounts(module) => Capability::reserved_tables(module),
            Self::LegalArchive(module) => Capability::reserved_tables(module),
            Self::ConnectTables(module) => Capability::reserved_tables(module),
            Self::WarehouseDispatch(module) => Capability::reserved_tables(module),
            Self::Xml(module) => Capability::reserved_tables(module),
            Self::Einvoicing(module) => Capability::reserved_tables(module),
            Self::Eshop(module) => Capability::reserved_tables(module),
            Self::BankReconciliation(module) => Capability::reserved_tables(module),
            Self::SingleEntryAccounting(module) => Capability::reserved_tables(module),
            Self::Sales(module) => Capability::reserved_tables(module),
            Self::Companies(module) => Capability::reserved_tables(module),
            Self::CompanyDirectory(module) => Capability::reserved_tables(module),
            Self::InventoryValuation(module) => Capability::reserved_tables(module),
            Self::Pricing(module) => Capability::reserved_tables(module),
        }
    }

    pub(crate) fn row_write_tables(&self) -> &'static [&'static str] {
        match self {
            Self::Accounting(module) => Capability::row_write_tables(module),
            Self::ExchangeRates(module) => Capability::row_write_tables(module),
            Self::DocumentsTypst(module) => Capability::row_write_tables(module),
            Self::DocumentsText(module) => Capability::row_write_tables(module),
            Self::FinancialReports(module) => Capability::row_write_tables(module),
            Self::PostingTemplates(module) => Capability::row_write_tables(module),
            Self::CarryManual(module) => Capability::row_write_tables(module),
            Self::CarryAccounts(module) => Capability::row_write_tables(module),
            Self::LegalArchive(module) => Capability::row_write_tables(module),
            Self::ConnectTables(module) => Capability::row_write_tables(module),
            Self::WarehouseDispatch(module) => Capability::row_write_tables(module),
            Self::Xml(module) => Capability::row_write_tables(module),
            Self::Einvoicing(module) => Capability::row_write_tables(module),
            Self::Eshop(module) => Capability::row_write_tables(module),
            Self::BankReconciliation(module) => Capability::row_write_tables(module),
            Self::SingleEntryAccounting(module) => Capability::row_write_tables(module),
            Self::Sales(module) => Capability::row_write_tables(module),
            Self::Companies(module) => Capability::row_write_tables(module),
            Self::CompanyDirectory(module) => Capability::row_write_tables(module),
            Self::InventoryValuation(module) => Capability::row_write_tables(module),
            Self::Pricing(module) => Capability::row_write_tables(module),
        }
    }

    pub(crate) fn system_tables(&self) -> &'static [super::SystemTablePolicy] {
        match self {
            Self::Accounting(module) => Capability::system_tables(module),
            Self::ExchangeRates(module) => Capability::system_tables(module),
            Self::DocumentsTypst(module) => Capability::system_tables(module),
            Self::DocumentsText(module) => Capability::system_tables(module),
            Self::FinancialReports(module) => Capability::system_tables(module),
            Self::PostingTemplates(module) => Capability::system_tables(module),
            Self::CarryManual(module) => Capability::system_tables(module),
            Self::CarryAccounts(module) => Capability::system_tables(module),
            Self::LegalArchive(module) => Capability::system_tables(module),
            Self::ConnectTables(module) => Capability::system_tables(module),
            Self::WarehouseDispatch(module) => Capability::system_tables(module),
            Self::Xml(module) => Capability::system_tables(module),
            Self::Einvoicing(module) => Capability::system_tables(module),
            Self::Eshop(module) => Capability::system_tables(module),
            Self::BankReconciliation(module) => Capability::system_tables(module),
            Self::SingleEntryAccounting(module) => Capability::system_tables(module),
            Self::Sales(module) => Capability::system_tables(module),
            Self::Companies(module) => Capability::system_tables(module),
            Self::CompanyDirectory(module) => Capability::system_tables(module),
            Self::InventoryValuation(module) => Capability::system_tables(module),
            Self::Pricing(module) => Capability::system_tables(module),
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
            Self::FinancialReports(module) => Capability::column_presentation(module, context),
            Self::PostingTemplates(module) => Capability::column_presentation(module, context),
            Self::CarryManual(module) => Capability::column_presentation(module, context),
            Self::CarryAccounts(module) => Capability::column_presentation(module, context),
            Self::LegalArchive(module) => Capability::column_presentation(module, context),
            Self::ConnectTables(module) => Capability::column_presentation(module, context),
            Self::WarehouseDispatch(module) => Capability::column_presentation(module, context),
            Self::Xml(module) => Capability::column_presentation(module, context),
            Self::Einvoicing(module) => Capability::column_presentation(module, context),
            Self::Eshop(module) => Capability::column_presentation(module, context),
            Self::BankReconciliation(module) => Capability::column_presentation(module, context),
            Self::SingleEntryAccounting(module) => Capability::column_presentation(module, context),
            Self::Sales(module) => Capability::column_presentation(module, context),
            Self::Companies(module) => Capability::column_presentation(module, context),
            Self::CompanyDirectory(module) => Capability::column_presentation(module, context),
            Self::InventoryValuation(module) => Capability::column_presentation(module, context),
            Self::Pricing(module) => Capability::column_presentation(module, context),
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
            Self::FinancialReports(module) => {
                Capability::column_metadata(module, pool, table_definition_ids).await
            }
            Self::PostingTemplates(module) => {
                Capability::column_metadata(module, pool, table_definition_ids).await
            }
            Self::CarryManual(module) => {
                Capability::column_metadata(module, pool, table_definition_ids).await
            }
            Self::CarryAccounts(module) => {
                Capability::column_metadata(module, pool, table_definition_ids).await
            }
            Self::LegalArchive(module) => {
                Capability::column_metadata(module, pool, table_definition_ids).await
            }
            Self::ConnectTables(module) => {
                Capability::column_metadata(module, pool, table_definition_ids).await
            }
            Self::WarehouseDispatch(module) => {
                Capability::column_metadata(module, pool, table_definition_ids).await
            }
            Self::Xml(module) => {
                Capability::column_metadata(module, pool, table_definition_ids).await
            }
            Self::Einvoicing(module) => {
                Capability::column_metadata(module, pool, table_definition_ids).await
            }
            Self::Eshop(module) => {
                Capability::column_metadata(module, pool, table_definition_ids).await
            }
            Self::BankReconciliation(module) => {
                Capability::column_metadata(module, pool, table_definition_ids).await
            }
            Self::SingleEntryAccounting(module) => {
                Capability::column_metadata(module, pool, table_definition_ids).await
            }
            Self::Sales(module) => {
                Capability::column_metadata(module, pool, table_definition_ids).await
            }
            Self::Companies(module) => {
                Capability::column_metadata(module, pool, table_definition_ids).await
            }
            Self::CompanyDirectory(module) => {
                Capability::column_metadata(module, pool, table_definition_ids).await
            }
            Self::InventoryValuation(module) => {
                Capability::column_metadata(module, pool, table_definition_ids).await
            }
            Self::Pricing(module) => {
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
            Self::FinancialReports(module) => {
                Capability::column_restrictions(module, connection, table_definition_id).await
            }
            Self::PostingTemplates(module) => {
                Capability::column_restrictions(module, connection, table_definition_id).await
            }
            Self::CarryManual(module) => {
                Capability::column_restrictions(module, connection, table_definition_id).await
            }
            Self::CarryAccounts(module) => {
                Capability::column_restrictions(module, connection, table_definition_id).await
            }
            Self::LegalArchive(module) => {
                Capability::column_restrictions(module, connection, table_definition_id).await
            }
            Self::ConnectTables(module) => {
                Capability::column_restrictions(module, connection, table_definition_id).await
            }
            Self::WarehouseDispatch(module) => {
                Capability::column_restrictions(module, connection, table_definition_id).await
            }
            Self::Xml(module) => {
                Capability::column_restrictions(module, connection, table_definition_id).await
            }
            Self::Einvoicing(module) => {
                Capability::column_restrictions(module, connection, table_definition_id).await
            }
            Self::Eshop(module) => {
                Capability::column_restrictions(module, connection, table_definition_id).await
            }
            Self::BankReconciliation(module) => {
                Capability::column_restrictions(module, connection, table_definition_id).await
            }
            Self::SingleEntryAccounting(module) => {
                Capability::column_restrictions(module, connection, table_definition_id).await
            }
            Self::Sales(module) => {
                Capability::column_restrictions(module, connection, table_definition_id).await
            }
            Self::Companies(module) => {
                Capability::column_restrictions(module, connection, table_definition_id).await
            }
            Self::CompanyDirectory(module) => {
                Capability::column_restrictions(module, connection, table_definition_id).await
            }
            Self::InventoryValuation(module) => {
                Capability::column_restrictions(module, connection, table_definition_id).await
            }
            Self::Pricing(module) => {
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
            Self::FinancialReports(module) => {
                Capability::remove_columns(module, tx, table_definition_id, physicals).await
            }
            Self::PostingTemplates(module) => {
                Capability::remove_columns(module, tx, table_definition_id, physicals).await
            }
            Self::CarryManual(module) => {
                Capability::remove_columns(module, tx, table_definition_id, physicals).await
            }
            Self::CarryAccounts(module) => {
                Capability::remove_columns(module, tx, table_definition_id, physicals).await
            }
            Self::LegalArchive(module) => {
                Capability::remove_columns(module, tx, table_definition_id, physicals).await
            }
            Self::ConnectTables(module) => {
                Capability::remove_columns(module, tx, table_definition_id, physicals).await
            }
            Self::WarehouseDispatch(module) => {
                Capability::remove_columns(module, tx, table_definition_id, physicals).await
            }
            Self::Xml(module) => {
                Capability::remove_columns(module, tx, table_definition_id, physicals).await
            }
            Self::Einvoicing(module) => {
                Capability::remove_columns(module, tx, table_definition_id, physicals).await
            }
            Self::Eshop(module) => {
                Capability::remove_columns(module, tx, table_definition_id, physicals).await
            }
            Self::BankReconciliation(module) => {
                Capability::remove_columns(module, tx, table_definition_id, physicals).await
            }
            Self::SingleEntryAccounting(module) => {
                Capability::remove_columns(module, tx, table_definition_id, physicals).await
            }
            Self::Sales(module) => {
                Capability::remove_columns(module, tx, table_definition_id, physicals).await
            }
            Self::Companies(module) => {
                Capability::remove_columns(module, tx, table_definition_id, physicals).await
            }
            Self::CompanyDirectory(module) => {
                Capability::remove_columns(module, tx, table_definition_id, physicals).await
            }
            Self::InventoryValuation(module) => {
                Capability::remove_columns(module, tx, table_definition_id, physicals).await
            }
            Self::Pricing(module) => {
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
            Self::FinancialReports(module) => Capability::validate_table_rename(module, new_name),
            Self::PostingTemplates(module) => Capability::validate_table_rename(module, new_name),
            Self::CarryManual(module) => Capability::validate_table_rename(module, new_name),
            Self::CarryAccounts(module) => Capability::validate_table_rename(module, new_name),
            Self::LegalArchive(module) => Capability::validate_table_rename(module, new_name),
            Self::ConnectTables(module) => Capability::validate_table_rename(module, new_name),
            Self::WarehouseDispatch(module) => Capability::validate_table_rename(module, new_name),
            Self::Xml(module) => Capability::validate_table_rename(module, new_name),
            Self::Einvoicing(module) => Capability::validate_table_rename(module, new_name),
            Self::Eshop(module) => Capability::validate_table_rename(module, new_name),
            Self::BankReconciliation(module) => Capability::validate_table_rename(module, new_name),
            Self::SingleEntryAccounting(module) => {
                Capability::validate_table_rename(module, new_name)
            }
            Self::Sales(module) => Capability::validate_table_rename(module, new_name),
            Self::Companies(module) => Capability::validate_table_rename(module, new_name),
            Self::CompanyDirectory(module) => Capability::validate_table_rename(module, new_name),
            Self::InventoryValuation(module) => Capability::validate_table_rename(module, new_name),
            Self::Pricing(module) => Capability::validate_table_rename(module, new_name),
        }
    }

    pub(crate) fn uses_definition(&self, request: &TableDefinitionRequest) -> bool {
        match self {
            Self::Accounting(module) => module.uses_definition(request),
            Self::ExchangeRates(module) => module.uses_definition(request),
            Self::DocumentsTypst(module) => module.uses_definition(request),
            Self::DocumentsText(module) => module.uses_definition(request),
            Self::FinancialReports(module) => module.uses_definition(request),
            Self::PostingTemplates(module) => module.uses_definition(request),
            Self::CarryManual(module) => module.uses_definition(request),
            Self::CarryAccounts(module) => module.uses_definition(request),
            Self::LegalArchive(module) => module.uses_definition(request),
            Self::ConnectTables(module) => module.uses_definition(request),
            Self::WarehouseDispatch(module) => module.uses_definition(request),
            Self::Xml(module) => module.uses_definition(request),
            Self::Einvoicing(module) => module.uses_definition(request),
            Self::Eshop(module) => module.uses_definition(request),
            Self::BankReconciliation(module) => module.uses_definition(request),
            Self::SingleEntryAccounting(module) => module.uses_definition(request),
            Self::Sales(module) => module.uses_definition(request),
            Self::Companies(module) => module.uses_definition(request),
            Self::CompanyDirectory(module) => module.uses_definition(request),
            Self::InventoryValuation(module) => module.uses_definition(request),
            Self::Pricing(module) => module.uses_definition(request),
        }
    }

    pub(crate) fn prepare_definition(
        &self,
        request: &mut TableDefinitionRequest,
        global: bool,
    ) -> Result<ModuleDefinition, Status> {
        match self {
            Self::Accounting(module) => Capability::prepare_definition(module, request, global)
                .map(|state| ModuleDefinition::Accounting(*module, state)),
            Self::ExchangeRates(module) => Capability::prepare_definition(module, request, global)
                .map(|state| ModuleDefinition::ExchangeRates(*module, state)),
            Self::DocumentsTypst(module) => Capability::prepare_definition(module, request, global)
                .map(|state| ModuleDefinition::DocumentsTypst(*module, state)),
            Self::DocumentsText(module) => Capability::prepare_definition(module, request, global)
                .map(|state| ModuleDefinition::DocumentsText(*module, state)),
            Self::FinancialReports(module) => {
                Capability::prepare_definition(module, request, global)
                    .map(|state| ModuleDefinition::FinancialReports(*module, state))
            }
            Self::PostingTemplates(module) => {
                Capability::prepare_definition(module, request, global)
                    .map(|state| ModuleDefinition::PostingTemplates(*module, state))
            }
            Self::CarryManual(module) => {
                Capability::prepare_definition(module, request, global)
                    .map(|state| ModuleDefinition::CarryManual(*module, state))
            }
            Self::CarryAccounts(module) => {
                Capability::prepare_definition(module, request, global)
                    .map(|state| ModuleDefinition::CarryAccounts(*module, state))
            }
            Self::LegalArchive(module) => Capability::prepare_definition(module, request, global)
                .map(|state| ModuleDefinition::LegalArchive(*module, state)),
            Self::ConnectTables(module) => Capability::prepare_definition(module, request, global)
                .map(|state| ModuleDefinition::ConnectTables(*module, state)),
            Self::WarehouseDispatch(module) => Capability::prepare_definition(module, request, global)
                .map(|state| ModuleDefinition::WarehouseDispatch(*module, state)),
            Self::Xml(module) => Capability::prepare_definition(module, request, global)
                .map(|state| ModuleDefinition::Xml(*module, state)),
            Self::Einvoicing(module) => Capability::prepare_definition(module, request, global)
                .map(|state| ModuleDefinition::Einvoicing(*module, state)),
            Self::Eshop(module) => Capability::prepare_definition(module, request, global)
                .map(|state| ModuleDefinition::Eshop(*module, state)),
            Self::BankReconciliation(module) => {
                Capability::prepare_definition(module, request, global)
                    .map(|state| ModuleDefinition::BankReconciliation(*module, state))
            }
            Self::SingleEntryAccounting(module) => {
                Capability::prepare_definition(module, request, global)
                    .map(|state| ModuleDefinition::SingleEntryAccounting(*module, state))
            }
            Self::Sales(module) => Capability::prepare_definition(module, request, global)
                .map(|state| ModuleDefinition::Sales(*module, state)),
            Self::Companies(module) => Capability::prepare_definition(module, request, global)
                .map(|state| ModuleDefinition::Companies(*module, state)),
            Self::CompanyDirectory(module) => Capability::prepare_definition(module, request, global)
                .map(|state| ModuleDefinition::CompanyDirectory(*module, state)),
            Self::InventoryValuation(module) => {
                Capability::prepare_definition(module, request, global)
                    .map(|state| ModuleDefinition::InventoryValuation(*module, state))
            }
            Self::Pricing(module) => Capability::prepare_definition(module, request, global)
                .map(|state| ModuleDefinition::Pricing(*module, state)),
        }
    }

    pub(crate) fn validate_public_definition(
        &self,
        request: &TableDefinitionRequest,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => Capability::validate_public_definition(module, request),
            Self::ExchangeRates(module) => Capability::validate_public_definition(module, request),
            Self::DocumentsTypst(module) => Capability::validate_public_definition(module, request),
            Self::DocumentsText(module) => Capability::validate_public_definition(module, request),
            Self::FinancialReports(module) => {
                Capability::validate_public_definition(module, request)
            }
            Self::PostingTemplates(module) => {
                Capability::validate_public_definition(module, request)
            }
            Self::CarryManual(module) => {
                Capability::validate_public_definition(module, request)
            }
            Self::CarryAccounts(module) => {
                Capability::validate_public_definition(module, request)
            }
            Self::LegalArchive(module) => Capability::validate_public_definition(module, request),
            Self::ConnectTables(module) => Capability::validate_public_definition(module, request),
            Self::WarehouseDispatch(module) => Capability::validate_public_definition(module, request),
            Self::Xml(module) => Capability::validate_public_definition(module, request),
            Self::Einvoicing(module) => Capability::validate_public_definition(module, request),
            Self::Eshop(module) => Capability::validate_public_definition(module, request),
            Self::BankReconciliation(module) => {
                Capability::validate_public_definition(module, request)
            }
            Self::SingleEntryAccounting(module) => {
                Capability::validate_public_definition(module, request)
            }
            Self::Sales(module) => Capability::validate_public_definition(module, request),
            Self::Companies(module) => Capability::validate_public_definition(module, request),
            Self::CompanyDirectory(module) => Capability::validate_public_definition(module, request),
            Self::InventoryValuation(module) => {
                Capability::validate_public_definition(module, request)
            }
            Self::Pricing(module) => Capability::validate_public_definition(module, request),
        }
    }

    pub(crate) fn unprepared_definition(&self) -> ModuleDefinition {
        match self {
            Self::Accounting(module) => ModuleDefinition::Accounting(*module, None),
            Self::ExchangeRates(module) => ModuleDefinition::ExchangeRates(*module, None),
            Self::DocumentsTypst(module) => ModuleDefinition::DocumentsTypst(*module, None),
            Self::DocumentsText(module) => ModuleDefinition::DocumentsText(*module, None),
            Self::FinancialReports(module) => ModuleDefinition::FinancialReports(*module, None),
            Self::PostingTemplates(module) => ModuleDefinition::PostingTemplates(*module, None),
            Self::CarryManual(module) => ModuleDefinition::CarryManual(*module, None),
            Self::CarryAccounts(module) => ModuleDefinition::CarryAccounts(*module, None),
            Self::LegalArchive(module) => ModuleDefinition::LegalArchive(*module, None),
            Self::ConnectTables(module) => ModuleDefinition::ConnectTables(*module, None),
            Self::WarehouseDispatch(module) => ModuleDefinition::WarehouseDispatch(*module, None),
            Self::Xml(module) => ModuleDefinition::Xml(*module, None),
            Self::Einvoicing(module) => ModuleDefinition::Einvoicing(*module, None),
            Self::Eshop(module) => ModuleDefinition::Eshop(*module, None),
            Self::BankReconciliation(module) => ModuleDefinition::BankReconciliation(*module, None),
            Self::SingleEntryAccounting(module) => {
                ModuleDefinition::SingleEntryAccounting(*module, None)
            }
            Self::Sales(module) => ModuleDefinition::Sales(*module, None),
            Self::Companies(module) => ModuleDefinition::Companies(*module, None),
            Self::CompanyDirectory(module) => ModuleDefinition::CompanyDirectory(*module, None),
            Self::InventoryValuation(module) => ModuleDefinition::InventoryValuation(*module, None),
            Self::Pricing(module) => ModuleDefinition::Pricing(*module, None),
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
            Self::FinancialReports(module) => {
                Capability::authorize_structured_search(
                    module,
                    pool,
                    role,
                    profile_name,
                    canonical_table_name,
                )
                .await
            }
            Self::PostingTemplates(module) => {
                Capability::authorize_structured_search(
                    module,
                    pool,
                    role,
                    profile_name,
                    canonical_table_name,
                )
                .await
            }
            Self::CarryManual(module) => {
                Capability::authorize_structured_search(
                    module,
                    pool,
                    role,
                    profile_name,
                    canonical_table_name,
                )
                .await
            }
            Self::CarryAccounts(module) => {
                Capability::authorize_structured_search(
                    module,
                    pool,
                    role,
                    profile_name,
                    canonical_table_name,
                )
                .await
            }
            Self::LegalArchive(module) => {
                Capability::authorize_structured_search(
                    module,
                    pool,
                    role,
                    profile_name,
                    canonical_table_name,
                )
                .await
            }
            Self::ConnectTables(module) => {
                Capability::authorize_structured_search(
                    module,
                    pool,
                    role,
                    profile_name,
                    canonical_table_name,
                )
                .await
            }
            Self::WarehouseDispatch(module) => {
                Capability::authorize_structured_search(
                    module,
                    pool,
                    role,
                    profile_name,
                    canonical_table_name,
                )
                .await
            }
            Self::Xml(module) => {
                Capability::authorize_structured_search(
                    module,
                    pool,
                    role,
                    profile_name,
                    canonical_table_name,
                )
                .await
            }
            Self::Einvoicing(module) => {
                Capability::authorize_structured_search(
                    module,
                    pool,
                    role,
                    profile_name,
                    canonical_table_name,
                )
                .await
            }
            Self::Eshop(module) => {
                Capability::authorize_structured_search(
                    module,
                    pool,
                    role,
                    profile_name,
                    canonical_table_name,
                )
                .await
            }
            Self::BankReconciliation(module) => {
                Capability::authorize_structured_search(
                    module,
                    pool,
                    role,
                    profile_name,
                    canonical_table_name,
                )
                .await
            }
            Self::SingleEntryAccounting(module) => {
                Capability::authorize_structured_search(
                    module,
                    pool,
                    role,
                    profile_name,
                    canonical_table_name,
                )
                .await
            }
            Self::Sales(module) => {
                Capability::authorize_structured_search(
                    module,
                    pool,
                    role,
                    profile_name,
                    canonical_table_name,
                )
                .await
            }
            Self::Companies(module) => {
                Capability::authorize_structured_search(
                    module,
                    pool,
                    role,
                    profile_name,
                    canonical_table_name,
                )
                .await
            }
            Self::CompanyDirectory(module) => {
                Capability::authorize_structured_search(
                    module,
                    pool,
                    role,
                    profile_name,
                    canonical_table_name,
                )
                .await
            }
            Self::InventoryValuation(module) => {
                Capability::authorize_structured_search(
                    module,
                    pool,
                    role,
                    profile_name,
                    canonical_table_name,
                )
                .await
            }
            Self::Pricing(module) => {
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
            Self::FinancialReports(module) => {
                Capability::search_text_column(module, canonical_table_name)
            }
            Self::PostingTemplates(module) => {
                Capability::search_text_column(module, canonical_table_name)
            }
            Self::CarryManual(module) => {
                Capability::search_text_column(module, canonical_table_name)
            }
            Self::CarryAccounts(module) => {
                Capability::search_text_column(module, canonical_table_name)
            }
            Self::LegalArchive(module) => {
                Capability::search_text_column(module, canonical_table_name)
            }
            Self::ConnectTables(module) => Capability::search_text_column(module, canonical_table_name),
            Self::WarehouseDispatch(module) => Capability::search_text_column(module, canonical_table_name),
            Self::Xml(module) => Capability::search_text_column(module, canonical_table_name),
            Self::Einvoicing(module) => {
                Capability::search_text_column(module, canonical_table_name)
            }
            Self::Eshop(module) => Capability::search_text_column(module, canonical_table_name),
            Self::BankReconciliation(module) => {
                Capability::search_text_column(module, canonical_table_name)
            }
            Self::SingleEntryAccounting(module) => {
                Capability::search_text_column(module, canonical_table_name)
            }
            Self::Sales(module) => Capability::search_text_column(module, canonical_table_name),
            Self::Companies(module) => Capability::search_text_column(module, canonical_table_name),
            Self::CompanyDirectory(module) => Capability::search_text_column(module, canonical_table_name),
            Self::InventoryValuation(module) => {
                Capability::search_text_column(module, canonical_table_name)
            }
            Self::Pricing(module) => Capability::search_text_column(module, canonical_table_name),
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
            Self::FinancialReports(module) => {
                Ok(Capability::public_projections(module, pool, context)
                    .await?
                    .into_iter()
                    .map(ModulePublicProjection::FinancialReports)
                    .collect())
            }
            Self::PostingTemplates(module) => {
                Ok(Capability::public_projections(module, pool, context)
                    .await?
                    .into_iter()
                    .map(ModulePublicProjection::PostingTemplates)
                    .collect())
            }
            Self::CarryManual(module) => {
                Ok(Capability::public_projections(module, pool, context)
                    .await?
                    .into_iter()
                    .map(ModulePublicProjection::CarryManual)
                    .collect())
            }
            Self::CarryAccounts(module) => {
                Ok(Capability::public_projections(module, pool, context)
                    .await?
                    .into_iter()
                    .map(ModulePublicProjection::CarryAccounts)
                    .collect())
            }
            Self::LegalArchive(module) => Ok(Capability::public_projections(module, pool, context)
                .await?
                .into_iter()
                .map(ModulePublicProjection::LegalArchive)
                .collect()),
            Self::ConnectTables(module) => Ok(Capability::public_projections(module, pool, context)
                .await?
                .into_iter()
                .map(ModulePublicProjection::ConnectTables)
                .collect()),
            Self::WarehouseDispatch(module) => Ok(Capability::public_projections(module, pool, context)
                .await?
                .into_iter()
                .map(ModulePublicProjection::WarehouseDispatch)
                .collect()),
            Self::Xml(module) => Ok(Capability::public_projections(module, pool, context)
                .await?
                .into_iter()
                .map(ModulePublicProjection::Xml)
                .collect()),
            Self::Einvoicing(module) => Ok(Capability::public_projections(module, pool, context)
                .await?
                .into_iter()
                .map(ModulePublicProjection::Einvoicing)
                .collect()),
            Self::Eshop(_) => Ok(Vec::new()),
            Self::BankReconciliation(module) => {
                Ok(Capability::public_projections(module, pool, context)
                    .await?
                    .into_iter()
                    .map(ModulePublicProjection::BankReconciliation)
                    .collect())
            }
            Self::SingleEntryAccounting(module) => {
                Ok(Capability::public_projections(module, pool, context)
                    .await?
                    .into_iter()
                    .map(ModulePublicProjection::SingleEntryAccounting)
                    .collect())
            }
            Self::Sales(_) => Ok(Vec::new()),
            Self::Companies(module) => Ok(Capability::public_projections(module, pool, context)
                .await?
                .into_iter()
                .map(ModulePublicProjection::Companies)
                .collect()),
            Self::CompanyDirectory(module) => Ok(Capability::public_projections(module, pool, context)
                .await?
                .into_iter()
                .map(ModulePublicProjection::CompanyDirectory)
                .collect()),
            Self::InventoryValuation(module) => {
                Ok(Capability::public_projections(module, pool, context)
                    .await?
                    .into_iter()
                    .map(ModulePublicProjection::InventoryValuation)
                    .collect())
            }
            Self::Pricing(module) => Ok(Capability::public_projections(module, pool, context)
                .await?
                .into_iter()
                .map(ModulePublicProjection::Pricing)
                .collect()),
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
            Self::FinancialReports(module) => Ok(Capability::index_projections(
                module,
                connection,
                profile_name,
                table_definition_id,
            )
            .await?
            .into_iter()
            .map(ModuleIndexProjection::FinancialReports)
            .collect()),
            Self::PostingTemplates(module) => Ok(Capability::index_projections(
                module,
                connection,
                profile_name,
                table_definition_id,
            )
            .await?
            .into_iter()
            .map(ModuleIndexProjection::PostingTemplates)
            .collect()),
            Self::CarryManual(module) => Ok(Capability::index_projections(
                module,
                connection,
                profile_name,
                table_definition_id,
            )
            .await?
            .into_iter()
            .map(ModuleIndexProjection::CarryManual)
            .collect()),
            Self::CarryAccounts(module) => Ok(Capability::index_projections(
                module,
                connection,
                profile_name,
                table_definition_id,
            )
            .await?
            .into_iter()
            .map(ModuleIndexProjection::CarryAccounts)
            .collect()),
            Self::LegalArchive(module) => Ok(Capability::index_projections(
                module,
                connection,
                profile_name,
                table_definition_id,
            )
            .await?
            .into_iter()
            .map(ModuleIndexProjection::LegalArchive)
            .collect()),
            Self::ConnectTables(module) => Ok(Capability::index_projections(
                module,
                connection,
                profile_name,
                table_definition_id,
            )
            .await?
            .into_iter()
            .map(ModuleIndexProjection::ConnectTables)
            .collect()),
            Self::WarehouseDispatch(module) => Ok(Capability::index_projections(
                module,
                connection,
                profile_name,
                table_definition_id,
            )
            .await?
            .into_iter()
            .map(ModuleIndexProjection::WarehouseDispatch)
            .collect()),
            Self::Xml(module) => Ok(Capability::index_projections(
                module,
                connection,
                profile_name,
                table_definition_id,
            )
            .await?
            .into_iter()
            .map(ModuleIndexProjection::Xml)
            .collect()),
            Self::Einvoicing(module) => Ok(Capability::index_projections(
                module,
                connection,
                profile_name,
                table_definition_id,
            )
            .await?
            .into_iter()
            .map(ModuleIndexProjection::Einvoicing)
            .collect()),
            Self::Eshop(_) => Ok(Vec::new()),
            Self::BankReconciliation(module) => Ok(Capability::index_projections(
                module,
                connection,
                profile_name,
                table_definition_id,
            )
            .await?
            .into_iter()
            .map(ModuleIndexProjection::BankReconciliation)
            .collect()),
            Self::SingleEntryAccounting(module) => Ok(Capability::index_projections(
                module,
                connection,
                profile_name,
                table_definition_id,
            )
            .await?
            .into_iter()
            .map(ModuleIndexProjection::SingleEntryAccounting)
            .collect()),
            Self::Sales(_) => Ok(Vec::new()),
            Self::Companies(module) => Ok(Capability::index_projections(
                module,
                connection,
                profile_name,
                table_definition_id,
            )
            .await?
            .into_iter()
            .map(ModuleIndexProjection::Companies)
            .collect()),
            Self::CompanyDirectory(module) => Ok(Capability::index_projections(
                module,
                connection,
                profile_name,
                table_definition_id,
            )
            .await?
            .into_iter()
            .map(ModuleIndexProjection::CompanyDirectory)
            .collect()),
            Self::InventoryValuation(module) => Ok(Capability::index_projections(
                module,
                connection,
                profile_name,
                table_definition_id,
            )
            .await?
            .into_iter()
            .map(ModuleIndexProjection::InventoryValuation)
            .collect()),
            Self::Pricing(module) => Ok(Capability::index_projections(
                module,
                connection,
                profile_name,
                table_definition_id,
            )
            .await?
            .into_iter()
            .map(ModuleIndexProjection::Pricing)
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
            Self::FinancialReports(module) => {
                Ok(
                    Capability::value_bindings(module, connection, table_definition_id)
                        .await?
                        .into_iter()
                        .map(ModuleValueBinding::FinancialReports)
                        .collect(),
                )
            }
            Self::PostingTemplates(module) => {
                Ok(
                    Capability::value_bindings(module, connection, table_definition_id)
                        .await?
                        .into_iter()
                        .map(ModuleValueBinding::PostingTemplates)
                        .collect(),
                )
            }
            Self::CarryManual(module) => {
                Ok(
                    Capability::value_bindings(module, connection, table_definition_id)
                        .await?
                        .into_iter()
                        .map(ModuleValueBinding::CarryManual)
                        .collect(),
                )
            }
            Self::CarryAccounts(module) => {
                Ok(
                    Capability::value_bindings(module, connection, table_definition_id)
                        .await?
                        .into_iter()
                        .map(ModuleValueBinding::CarryAccounts)
                        .collect(),
                )
            }
            Self::LegalArchive(module) => {
                Ok(
                    Capability::value_bindings(module, connection, table_definition_id)
                        .await?
                        .into_iter()
                        .map(ModuleValueBinding::LegalArchive)
                        .collect(),
                )
            }
            Self::ConnectTables(module) => {
                Ok(
                    Capability::value_bindings(module, connection, table_definition_id)
                        .await?
                        .into_iter()
                        .map(ModuleValueBinding::ConnectTables)
                        .collect(),
                )
            }
            Self::WarehouseDispatch(module) => {
                Ok(
                    Capability::value_bindings(module, connection, table_definition_id)
                        .await?
                        .into_iter()
                        .map(ModuleValueBinding::WarehouseDispatch)
                        .collect(),
                )
            }
            Self::Xml(module) => {
                Ok(
                    Capability::value_bindings(module, connection, table_definition_id)
                        .await?
                        .into_iter()
                        .map(ModuleValueBinding::Xml)
                        .collect(),
                )
            }
            Self::Einvoicing(module) => {
                Ok(
                    Capability::value_bindings(module, connection, table_definition_id)
                        .await?
                        .into_iter()
                        .map(ModuleValueBinding::Einvoicing)
                        .collect(),
                )
            }
            Self::Eshop(_) => Ok(Vec::new()),
            Self::BankReconciliation(module) => {
                Ok(
                    Capability::value_bindings(module, connection, table_definition_id)
                        .await?
                        .into_iter()
                        .map(ModuleValueBinding::BankReconciliation)
                        .collect(),
                )
            }
            Self::SingleEntryAccounting(module) => {
                Ok(
                    Capability::value_bindings(module, connection, table_definition_id)
                        .await?
                        .into_iter()
                        .map(ModuleValueBinding::SingleEntryAccounting)
                        .collect(),
                )
            }
            Self::Sales(_) => Ok(Vec::new()),
            Self::Companies(module) => {
                Ok(
                    Capability::value_bindings(module, connection, table_definition_id)
                        .await?
                        .into_iter()
                        .map(ModuleValueBinding::Companies)
                        .collect(),
                )
            }
            Self::CompanyDirectory(module) => {
                Ok(
                    Capability::value_bindings(module, connection, table_definition_id)
                        .await?
                        .into_iter()
                        .map(ModuleValueBinding::CompanyDirectory)
                        .collect(),
                )
            }
            Self::InventoryValuation(module) => {
                Ok(
                    Capability::value_bindings(module, connection, table_definition_id)
                        .await?
                        .into_iter()
                        .map(ModuleValueBinding::InventoryValuation)
                        .collect(),
                )
            }
            Self::Pricing(module) => {
                Ok(
                    Capability::value_bindings(module, connection, table_definition_id)
                        .await?
                        .into_iter()
                        .map(ModuleValueBinding::Pricing)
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
        if matches!(
            phase,
            super::ProfileCopyPhase::ProfileCreated | super::ProfileCopyPhase::BeforeTables
        ) {
            self.migrate_profile(
                tx,
                super::ModuleContext {
                    schema_id: context.target_schema_id,
                    profile_name: context.target_profile_name,
                    global: false,
                },
            )
            .await?;
        }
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
            Self::FinancialReports(module) => {
                Capability::profile_copy(module, tx, phase, context).await
            }
            Self::PostingTemplates(module) => {
                Capability::profile_copy(module, tx, phase, context).await
            }
            Self::CarryManual(module) => {
                Capability::profile_copy(module, tx, phase, context).await
            }
            Self::CarryAccounts(module) => {
                Capability::profile_copy(module, tx, phase, context).await
            }
            Self::LegalArchive(module) => {
                Capability::profile_copy(module, tx, phase, context).await
            }
            Self::ConnectTables(module) => Capability::profile_copy(module, tx, phase, context).await,
            Self::WarehouseDispatch(module) => Capability::profile_copy(module, tx, phase, context).await,
            Self::Xml(module) => Capability::profile_copy(module, tx, phase, context).await,
            Self::Einvoicing(module) => Capability::profile_copy(module, tx, phase, context).await,
            Self::Eshop(module) => Capability::profile_copy(module, tx, phase, context).await,
            Self::BankReconciliation(module) => {
                Capability::profile_copy(module, tx, phase, context).await
            }
            Self::SingleEntryAccounting(module) => {
                Capability::profile_copy(module, tx, phase, context).await
            }
            Self::Sales(module) => Capability::profile_copy(module, tx, phase, context).await,
            Self::Companies(module) => Capability::profile_copy(module, tx, phase, context).await,
            Self::CompanyDirectory(module) => Capability::profile_copy(module, tx, phase, context).await,
            Self::InventoryValuation(module) => {
                Capability::profile_copy(module, tx, phase, context).await
            }
            Self::Pricing(module) => Capability::profile_copy(module, tx, phase, context).await,
        }?;
        if matches!(
            phase,
            super::ProfileCopyPhase::ProfileCreated | super::ProfileCopyPhase::BeforeTables
        ) {
            self.register_tables(
                tx,
                super::ModuleContext {
                    schema_id: context.target_schema_id,
                    profile_name: context.target_profile_name,
                    global: false,
                },
            )
            .await?;
        }
        Ok(())
    }

    pub(crate) async fn bootstrap(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: super::ModuleContext<'_>,
    ) -> Result<(), Status> {
        self.migrate_profile(tx, context).await?;
        match self {
            Self::Accounting(module) => Capability::bootstrap(module, tx, context).await,
            Self::ExchangeRates(module) => Capability::bootstrap(module, tx, context).await,
            Self::DocumentsTypst(module) => Capability::bootstrap(module, tx, context).await,
            Self::DocumentsText(module) => Capability::bootstrap(module, tx, context).await,
            Self::FinancialReports(module) => Capability::bootstrap(module, tx, context).await,
            Self::PostingTemplates(module) => Capability::bootstrap(module, tx, context).await,
            Self::CarryManual(module) => Capability::bootstrap(module, tx, context).await,
            Self::CarryAccounts(module) => Capability::bootstrap(module, tx, context).await,
            Self::LegalArchive(module) => Capability::bootstrap(module, tx, context).await,
            Self::ConnectTables(module) => Capability::bootstrap(module, tx, context).await,
            Self::WarehouseDispatch(module) => Capability::bootstrap(module, tx, context).await,
            Self::Xml(module) => Capability::bootstrap(module, tx, context).await,
            Self::Einvoicing(module) => Capability::bootstrap(module, tx, context).await,
            Self::Eshop(module) => Capability::bootstrap(module, tx, context).await,
            Self::BankReconciliation(module) => Capability::bootstrap(module, tx, context).await,
            Self::SingleEntryAccounting(module) => Capability::bootstrap(module, tx, context).await,
            Self::Sales(module) => Capability::bootstrap(module, tx, context).await,
            Self::Companies(module) => Capability::bootstrap(module, tx, context).await,
            Self::CompanyDirectory(module) => Capability::bootstrap(module, tx, context).await,
            Self::InventoryValuation(module) => Capability::bootstrap(module, tx, context).await,
            Self::Pricing(module) => Capability::bootstrap(module, tx, context).await,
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
            Self::FinancialReports(module) => {
                Capability::delete_profile(module, tx, schema_id).await
            }
            Self::PostingTemplates(module) => {
                Capability::delete_profile(module, tx, schema_id).await
            }
            Self::CarryManual(module) => {
                Capability::delete_profile(module, tx, schema_id).await
            }
            Self::CarryAccounts(module) => {
                Capability::delete_profile(module, tx, schema_id).await
            }
            Self::LegalArchive(module) => Capability::delete_profile(module, tx, schema_id).await,
            Self::ConnectTables(module) => Capability::delete_profile(module, tx, schema_id).await,
            Self::WarehouseDispatch(module) => Capability::delete_profile(module, tx, schema_id).await,
            Self::Xml(module) => Capability::delete_profile(module, tx, schema_id).await,
            Self::Einvoicing(module) => Capability::delete_profile(module, tx, schema_id).await,
            Self::Eshop(module) => Capability::delete_profile(module, tx, schema_id).await,
            Self::BankReconciliation(module) => {
                Capability::delete_profile(module, tx, schema_id).await
            }
            Self::SingleEntryAccounting(module) => {
                Capability::delete_profile(module, tx, schema_id).await
            }
            Self::Sales(module) => Capability::delete_profile(module, tx, schema_id).await,
            Self::Companies(module) => Capability::delete_profile(module, tx, schema_id).await,
            Self::CompanyDirectory(module) => Capability::delete_profile(module, tx, schema_id).await,
            Self::InventoryValuation(module) => {
                Capability::delete_profile(module, tx, schema_id).await
            }
            Self::Pricing(module) => Capability::delete_profile(module, tx, schema_id).await,
        }
    }

    pub(crate) async fn reserved_postings(
        &self,
        connection: &mut PgConnection,
        schema: i64,
    ) -> Result<Vec<(i64, String)>, Status> {
        match self {
            Self::Accounting(module) => module.reserved_postings(connection, schema).await,
            Self::ExchangeRates(module) => module.reserved_postings(connection, schema).await,
            Self::DocumentsTypst(module) => module.reserved_postings(connection, schema).await,
            Self::DocumentsText(module) => module.reserved_postings(connection, schema).await,
            Self::FinancialReports(module) => module.reserved_postings(connection, schema).await,
            Self::PostingTemplates(module) => module.reserved_postings(connection, schema).await,
            Self::CarryManual(module) => module.reserved_postings(connection, schema).await,
            Self::CarryAccounts(module) => module.reserved_postings(connection, schema).await,
            Self::LegalArchive(module) => module.reserved_postings(connection, schema).await,
            Self::ConnectTables(module) => module.reserved_postings(connection, schema).await,
            Self::WarehouseDispatch(module) => module.reserved_postings(connection, schema).await,
            Self::Xml(module) => module.reserved_postings(connection, schema).await,
            Self::Einvoicing(module) => module.reserved_postings(connection, schema).await,
            Self::Eshop(module) => module.reserved_postings(connection, schema).await,
            Self::BankReconciliation(module) => module.reserved_postings(connection, schema).await,
            Self::SingleEntryAccounting(module) => module.reserved_postings(connection, schema).await,
            Self::Sales(module) => module.reserved_postings(connection, schema).await,
            Self::Companies(module) => module.reserved_postings(connection, schema).await,
            Self::CompanyDirectory(module) => module.reserved_postings(connection, schema).await,
            Self::InventoryValuation(module) => module.reserved_postings(connection, schema).await,
            Self::Pricing(module) => module.reserved_postings(connection, schema).await,
        }
    }

    pub(crate) async fn column_lock_source(
        &self,
        connection: &mut PgConnection,
        lock: &crate::tables_data::row_locks::RowLockRecord,
    ) -> Result<Option<i64>, Status> {
        match self {
            Self::Accounting(module) => module.column_lock_source(connection, lock).await,
            Self::ExchangeRates(module) => module.column_lock_source(connection, lock).await,
            Self::DocumentsTypst(module) => module.column_lock_source(connection, lock).await,
            Self::DocumentsText(module) => module.column_lock_source(connection, lock).await,
            Self::FinancialReports(module) => module.column_lock_source(connection, lock).await,
            Self::PostingTemplates(module) => module.column_lock_source(connection, lock).await,
            Self::CarryManual(module) => module.column_lock_source(connection, lock).await,
            Self::CarryAccounts(module) => module.column_lock_source(connection, lock).await,
            Self::LegalArchive(module) => module.column_lock_source(connection, lock).await,
            Self::ConnectTables(module) => module.column_lock_source(connection, lock).await,
            Self::WarehouseDispatch(module) => module.column_lock_source(connection, lock).await,
            Self::Xml(module) => module.column_lock_source(connection, lock).await,
            Self::Einvoicing(module) => module.column_lock_source(connection, lock).await,
            Self::Eshop(module) => module.column_lock_source(connection, lock).await,
            Self::BankReconciliation(module) => module.column_lock_source(connection, lock).await,
            Self::SingleEntryAccounting(module) => module.column_lock_source(connection, lock).await,
            Self::Sales(module) => module.column_lock_source(connection, lock).await,
            Self::Companies(module) => module.column_lock_source(connection, lock).await,
            Self::CompanyDirectory(module) => module.column_lock_source(connection, lock).await,
            Self::InventoryValuation(module) => module.column_lock_source(connection, lock).await,
            Self::Pricing(module) => module.column_lock_source(connection, lock).await,
        }
    }

    pub(crate) async fn column_lock_inputs(
        &self,
        connection: &mut PgConnection,
        lock: &crate::tables_data::row_locks::RowLockRecord,
    ) -> Result<Vec<crate::table_validation::calculated::InputSource>, Status> {
        match self {
            Self::Accounting(module) => module.column_lock_inputs(connection, lock).await,
            Self::ExchangeRates(module) => module.column_lock_inputs(connection, lock).await,
            Self::DocumentsTypst(module) => module.column_lock_inputs(connection, lock).await,
            Self::DocumentsText(module) => module.column_lock_inputs(connection, lock).await,
            Self::FinancialReports(module) => module.column_lock_inputs(connection, lock).await,
            Self::PostingTemplates(module) => module.column_lock_inputs(connection, lock).await,
            Self::CarryManual(module) => module.column_lock_inputs(connection, lock).await,
            Self::CarryAccounts(module) => module.column_lock_inputs(connection, lock).await,
            Self::LegalArchive(module) => module.column_lock_inputs(connection, lock).await,
            Self::ConnectTables(module) => module.column_lock_inputs(connection, lock).await,
            Self::WarehouseDispatch(module) => module.column_lock_inputs(connection, lock).await,
            Self::Xml(module) => module.column_lock_inputs(connection, lock).await,
            Self::Einvoicing(module) => module.column_lock_inputs(connection, lock).await,
            Self::Eshop(module) => module.column_lock_inputs(connection, lock).await,
            Self::BankReconciliation(module) => module.column_lock_inputs(connection, lock).await,
            Self::SingleEntryAccounting(module) => module.column_lock_inputs(connection, lock).await,
            Self::Sales(module) => module.column_lock_inputs(connection, lock).await,
            Self::Companies(module) => module.column_lock_inputs(connection, lock).await,
            Self::CompanyDirectory(module) => module.column_lock_inputs(connection, lock).await,
            Self::InventoryValuation(module) => module.column_lock_inputs(connection, lock).await,
            Self::Pricing(module) => module.column_lock_inputs(connection, lock).await,
        }
    }

    pub(crate) async fn review_display_columns(
        &self,
        connection: &mut PgConnection,
        table: i64,
    ) -> Result<Vec<i64>, Status> {
        match self {
            Self::Accounting(module) => module.review_display_columns(connection, table).await,
            Self::ExchangeRates(module) => module.review_display_columns(connection, table).await,
            Self::DocumentsTypst(module) => module.review_display_columns(connection, table).await,
            Self::DocumentsText(module) => module.review_display_columns(connection, table).await,
            Self::FinancialReports(module) => module.review_display_columns(connection, table).await,
            Self::PostingTemplates(module) => module.review_display_columns(connection, table).await,
            Self::CarryManual(module) => module.review_display_columns(connection, table).await,
            Self::CarryAccounts(module) => module.review_display_columns(connection, table).await,
            Self::LegalArchive(module) => module.review_display_columns(connection, table).await,
            Self::ConnectTables(module) => module.review_display_columns(connection, table).await,
            Self::WarehouseDispatch(module) => module.review_display_columns(connection, table).await,
            Self::Xml(module) => module.review_display_columns(connection, table).await,
            Self::Einvoicing(module) => module.review_display_columns(connection, table).await,
            Self::Eshop(module) => module.review_display_columns(connection, table).await,
            Self::BankReconciliation(module) => module.review_display_columns(connection, table).await,
            Self::SingleEntryAccounting(module) => module.review_display_columns(connection, table).await,
            Self::Sales(module) => module.review_display_columns(connection, table).await,
            Self::Companies(module) => module.review_display_columns(connection, table).await,
            Self::CompanyDirectory(module) => module.review_display_columns(connection, table).await,
            Self::InventoryValuation(module) => module.review_display_columns(connection, table).await,
            Self::Pricing(module) => module.review_display_columns(connection, table).await,
        }
    }

    pub(crate) async fn packed_rows(
        &self,
        connection: &mut PgConnection,
        table: i64,
        ids: &[i64],
    ) -> Result<Vec<i64>, Status> {
        match self {
            Self::Accounting(module) => module.packed_rows(connection, table, ids).await,
            Self::ExchangeRates(module) => module.packed_rows(connection, table, ids).await,
            Self::DocumentsTypst(module) => module.packed_rows(connection, table, ids).await,
            Self::DocumentsText(module) => module.packed_rows(connection, table, ids).await,
            Self::FinancialReports(module) => module.packed_rows(connection, table, ids).await,
            Self::PostingTemplates(module) => module.packed_rows(connection, table, ids).await,
            Self::CarryManual(module) => module.packed_rows(connection, table, ids).await,
            Self::CarryAccounts(module) => module.packed_rows(connection, table, ids).await,
            Self::LegalArchive(module) => module.packed_rows(connection, table, ids).await,
            Self::ConnectTables(module) => module.packed_rows(connection, table, ids).await,
            Self::WarehouseDispatch(module) => module.packed_rows(connection, table, ids).await,
            Self::Xml(module) => module.packed_rows(connection, table, ids).await,
            Self::Einvoicing(module) => module.packed_rows(connection, table, ids).await,
            Self::Eshop(module) => module.packed_rows(connection, table, ids).await,
            Self::BankReconciliation(module) => module.packed_rows(connection, table, ids).await,
            Self::SingleEntryAccounting(module) => module.packed_rows(connection, table, ids).await,
            Self::Sales(module) => module.packed_rows(connection, table, ids).await,
            Self::Companies(module) => module.packed_rows(connection, table, ids).await,
            Self::CompanyDirectory(module) => module.packed_rows(connection, table, ids).await,
            Self::InventoryValuation(module) => module.packed_rows(connection, table, ids).await,
            Self::Pricing(module) => module.packed_rows(connection, table, ids).await,
        }
    }

    pub(crate) async fn unchangeable_rows(
        &self,
        connection: &mut PgConnection,
        table: i64,
        ids: &[i64],
    ) -> Result<Vec<i64>, Status> {
        match self {
            Self::Accounting(module) => module.unchangeable_rows(connection, table, ids).await,
            Self::ExchangeRates(module) => module.unchangeable_rows(connection, table, ids).await,
            Self::DocumentsTypst(module) => module.unchangeable_rows(connection, table, ids).await,
            Self::DocumentsText(module) => module.unchangeable_rows(connection, table, ids).await,
            Self::FinancialReports(module) => module.unchangeable_rows(connection, table, ids).await,
            Self::PostingTemplates(module) => module.unchangeable_rows(connection, table, ids).await,
            Self::CarryManual(module) => module.unchangeable_rows(connection, table, ids).await,
            Self::CarryAccounts(module) => module.unchangeable_rows(connection, table, ids).await,
            Self::LegalArchive(module) => module.unchangeable_rows(connection, table, ids).await,
            Self::ConnectTables(module) => module.unchangeable_rows(connection, table, ids).await,
            Self::WarehouseDispatch(module) => module.unchangeable_rows(connection, table, ids).await,
            Self::Xml(module) => module.unchangeable_rows(connection, table, ids).await,
            Self::Einvoicing(module) => module.unchangeable_rows(connection, table, ids).await,
            Self::Eshop(module) => module.unchangeable_rows(connection, table, ids).await,
            Self::BankReconciliation(module) => module.unchangeable_rows(connection, table, ids).await,
            Self::SingleEntryAccounting(module) => module.unchangeable_rows(connection, table, ids).await,
            Self::Sales(module) => module.unchangeable_rows(connection, table, ids).await,
            Self::Companies(module) => module.unchangeable_rows(connection, table, ids).await,
            Self::CompanyDirectory(module) => module.unchangeable_rows(connection, table, ids).await,
            Self::InventoryValuation(module) => module.unchangeable_rows(connection, table, ids).await,
            Self::Pricing(module) => module.unchangeable_rows(connection, table, ids).await,
        }
    }

    pub(crate) async fn record_warnings(
        &self,
        connection: &mut PgConnection,
        role: &str,
        table: i64,
        ids: &[i64],
    ) -> Result<Vec<(i64, common::proto::kompress::common::RecordWarning)>, Status> {
        match self {
            Self::Accounting(module) => module.record_warnings(connection, role, table, ids).await,
            Self::ExchangeRates(module) => module.record_warnings(connection, role, table, ids).await,
            Self::DocumentsTypst(module) => module.record_warnings(connection, role, table, ids).await,
            Self::DocumentsText(module) => module.record_warnings(connection, role, table, ids).await,
            Self::FinancialReports(module) => module.record_warnings(connection, role, table, ids).await,
            Self::PostingTemplates(module) => module.record_warnings(connection, role, table, ids).await,
            Self::CarryManual(module) => module.record_warnings(connection, role, table, ids).await,
            Self::CarryAccounts(module) => module.record_warnings(connection, role, table, ids).await,
            Self::LegalArchive(module) => module.record_warnings(connection, role, table, ids).await,
            Self::ConnectTables(module) => module.record_warnings(connection, role, table, ids).await,
            Self::WarehouseDispatch(module) => module.record_warnings(connection, role, table, ids).await,
            Self::Xml(module) => module.record_warnings(connection, role, table, ids).await,
            Self::Einvoicing(module) => module.record_warnings(connection, role, table, ids).await,
            Self::Eshop(module) => module.record_warnings(connection, role, table, ids).await,
            Self::BankReconciliation(module) => module.record_warnings(connection, role, table, ids).await,
            Self::SingleEntryAccounting(module) => module.record_warnings(connection, role, table, ids).await,
            Self::Sales(module) => module.record_warnings(connection, role, table, ids).await,
            Self::Companies(module) => module.record_warnings(connection, role, table, ids).await,
            Self::CompanyDirectory(module) => module.record_warnings(connection, role, table, ids).await,
            Self::InventoryValuation(module) => module.record_warnings(connection, role, table, ids).await,
            Self::Pricing(module) => module.record_warnings(connection, role, table, ids).await,
        }
    }

    pub(crate) async fn recheck_warnings(
        &self,
        db: &crate::db::DatabaseContext,
        role: &str,
        table: i64,
        id: i64,
    ) -> Result<Vec<common::proto::kompress::common::RecordWarning>, Status> {
        match self {
            Self::Accounting(module) => module.recheck_warnings(db, role, table, id).await,
            Self::ExchangeRates(module) => module.recheck_warnings(db, role, table, id).await,
            Self::DocumentsTypst(module) => module.recheck_warnings(db, role, table, id).await,
            Self::DocumentsText(module) => module.recheck_warnings(db, role, table, id).await,
            Self::FinancialReports(module) => module.recheck_warnings(db, role, table, id).await,
            Self::PostingTemplates(module) => module.recheck_warnings(db, role, table, id).await,
            Self::CarryManual(module) => module.recheck_warnings(db, role, table, id).await,
            Self::CarryAccounts(module) => module.recheck_warnings(db, role, table, id).await,
            Self::LegalArchive(module) => module.recheck_warnings(db, role, table, id).await,
            Self::ConnectTables(module) => module.recheck_warnings(db, role, table, id).await,
            Self::WarehouseDispatch(module) => module.recheck_warnings(db, role, table, id).await,
            Self::Xml(module) => module.recheck_warnings(db, role, table, id).await,
            Self::Einvoicing(module) => module.recheck_warnings(db, role, table, id).await,
            Self::Eshop(module) => module.recheck_warnings(db, role, table, id).await,
            Self::BankReconciliation(module) => module.recheck_warnings(db, role, table, id).await,
            Self::SingleEntryAccounting(module) => module.recheck_warnings(db, role, table, id).await,
            Self::Sales(module) => module.recheck_warnings(db, role, table, id).await,
            Self::Companies(module) => module.recheck_warnings(db, role, table, id).await,
            Self::CompanyDirectory(module) => module.recheck_warnings(db, role, table, id).await,
            Self::InventoryValuation(module) => module.recheck_warnings(db, role, table, id).await,
            Self::Pricing(module) => module.recheck_warnings(db, role, table, id).await,
        }
    }

    pub(crate) async fn follows_import(
        &self,
        connection: &mut PgConnection,
        table: i64,
    ) -> Result<bool, Status> {
        match self {
            Self::Accounting(module) => module.follows_import(connection, table).await,
            Self::ExchangeRates(module) => module.follows_import(connection, table).await,
            Self::DocumentsTypst(module) => module.follows_import(connection, table).await,
            Self::DocumentsText(module) => module.follows_import(connection, table).await,
            Self::FinancialReports(module) => module.follows_import(connection, table).await,
            Self::PostingTemplates(module) => module.follows_import(connection, table).await,
            Self::CarryManual(module) => module.follows_import(connection, table).await,
            Self::CarryAccounts(module) => module.follows_import(connection, table).await,
            Self::LegalArchive(module) => module.follows_import(connection, table).await,
            Self::ConnectTables(module) => module.follows_import(connection, table).await,
            Self::WarehouseDispatch(module) => module.follows_import(connection, table).await,
            Self::Xml(module) => module.follows_import(connection, table).await,
            Self::Einvoicing(module) => module.follows_import(connection, table).await,
            Self::Eshop(module) => module.follows_import(connection, table).await,
            Self::BankReconciliation(module) => module.follows_import(connection, table).await,
            Self::SingleEntryAccounting(module) => module.follows_import(connection, table).await,
            Self::Sales(module) => module.follows_import(connection, table).await,
            Self::Companies(module) => module.follows_import(connection, table).await,
            Self::CompanyDirectory(module) => module.follows_import(connection, table).await,
            Self::InventoryValuation(module) => module.follows_import(connection, table).await,
            Self::Pricing(module) => module.follows_import(connection, table).await,
        }
    }

    pub(crate) async fn record_inputs(
        &self,
        connection: &mut PgConnection,
        columns: &BTreeSet<(i64, String)>,
    ) -> Result<Vec<(i64, String)>, Status> {
        match self {
            Self::Accounting(module) => module.record_inputs(connection, columns).await,
            Self::ExchangeRates(module) => module.record_inputs(connection, columns).await,
            Self::DocumentsTypst(module) => module.record_inputs(connection, columns).await,
            Self::DocumentsText(module) => module.record_inputs(connection, columns).await,
            Self::FinancialReports(module) => module.record_inputs(connection, columns).await,
            Self::PostingTemplates(module) => module.record_inputs(connection, columns).await,
            Self::CarryManual(module) => module.record_inputs(connection, columns).await,
            Self::CarryAccounts(module) => module.record_inputs(connection, columns).await,
            Self::LegalArchive(module) => module.record_inputs(connection, columns).await,
            Self::ConnectTables(module) => module.record_inputs(connection, columns).await,
            Self::WarehouseDispatch(module) => module.record_inputs(connection, columns).await,
            Self::Xml(module) => module.record_inputs(connection, columns).await,
            Self::Einvoicing(module) => module.record_inputs(connection, columns).await,
            Self::Eshop(module) => module.record_inputs(connection, columns).await,
            Self::BankReconciliation(module) => module.record_inputs(connection, columns).await,
            Self::SingleEntryAccounting(module) => module.record_inputs(connection, columns).await,
            Self::Sales(module) => module.record_inputs(connection, columns).await,
            Self::Companies(module) => module.record_inputs(connection, columns).await,
            Self::CompanyDirectory(module) => module.record_inputs(connection, columns).await,
            Self::InventoryValuation(module) => module.record_inputs(connection, columns).await,
            Self::Pricing(module) => module.record_inputs(connection, columns).await,
        }
    }

    pub(crate) async fn made_rows(
        &self,
        connection: &mut PgConnection,
        table: i64,
        rows: &[i64],
    ) -> Result<MadeRows, Status> {
        match self {
            Self::Accounting(module) => module.made_rows(connection, table, rows).await,
            Self::ExchangeRates(module) => module.made_rows(connection, table, rows).await,
            Self::DocumentsTypst(module) => module.made_rows(connection, table, rows).await,
            Self::DocumentsText(module) => module.made_rows(connection, table, rows).await,
            Self::FinancialReports(module) => module.made_rows(connection, table, rows).await,
            Self::PostingTemplates(module) => module.made_rows(connection, table, rows).await,
            Self::CarryManual(module) => module.made_rows(connection, table, rows).await,
            Self::CarryAccounts(module) => module.made_rows(connection, table, rows).await,
            Self::LegalArchive(module) => module.made_rows(connection, table, rows).await,
            Self::ConnectTables(module) => module.made_rows(connection, table, rows).await,
            Self::WarehouseDispatch(module) => module.made_rows(connection, table, rows).await,
            Self::Xml(module) => module.made_rows(connection, table, rows).await,
            Self::Einvoicing(module) => module.made_rows(connection, table, rows).await,
            Self::Eshop(module) => module.made_rows(connection, table, rows).await,
            Self::BankReconciliation(module) => module.made_rows(connection, table, rows).await,
            Self::SingleEntryAccounting(module) => module.made_rows(connection, table, rows).await,
            Self::Sales(module) => module.made_rows(connection, table, rows).await,
            Self::Companies(module) => module.made_rows(connection, table, rows).await,
            Self::CompanyDirectory(module) => module.made_rows(connection, table, rows).await,
            Self::InventoryValuation(module) => module.made_rows(connection, table, rows).await,
            Self::Pricing(module) => module.made_rows(connection, table, rows).await,
        }
    }

    pub(crate) async fn issued_tables(&self, connection: &mut PgConnection) -> Result<IssuedTables, Status> {
        match self {
            Self::Accounting(module) => module.issued_tables(connection).await,
            Self::ExchangeRates(module) => module.issued_tables(connection).await,
            Self::DocumentsTypst(module) => module.issued_tables(connection).await,
            Self::DocumentsText(module) => module.issued_tables(connection).await,
            Self::FinancialReports(module) => module.issued_tables(connection).await,
            Self::PostingTemplates(module) => module.issued_tables(connection).await,
            Self::CarryManual(module) => module.issued_tables(connection).await,
            Self::CarryAccounts(module) => module.issued_tables(connection).await,
            Self::LegalArchive(module) => module.issued_tables(connection).await,
            Self::ConnectTables(module) => module.issued_tables(connection).await,
            Self::WarehouseDispatch(module) => module.issued_tables(connection).await,
            Self::Xml(module) => module.issued_tables(connection).await,
            Self::Einvoicing(module) => module.issued_tables(connection).await,
            Self::Eshop(module) => module.issued_tables(connection).await,
            Self::BankReconciliation(module) => module.issued_tables(connection).await,
            Self::SingleEntryAccounting(module) => module.issued_tables(connection).await,
            Self::Sales(module) => module.issued_tables(connection).await,
            Self::Companies(module) => module.issued_tables(connection).await,
            Self::CompanyDirectory(module) => module.issued_tables(connection).await,
            Self::InventoryValuation(module) => module.issued_tables(connection).await,
            Self::Pricing(module) => module.issued_tables(connection).await,
        }
    }

    pub(crate) async fn record_event(
        &self,
        tx: &mut crate::tables_data::operations::row_batch::TransactionScope<'_, '_>,
        table: i64,
        row: i64,
        event: &mut RecordEvent<'_>,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => module.record_event(tx, table, row, event).await,
            Self::ExchangeRates(module) => module.record_event(tx, table, row, event).await,
            Self::DocumentsTypst(module) => module.record_event(tx, table, row, event).await,
            Self::DocumentsText(module) => module.record_event(tx, table, row, event).await,
            Self::FinancialReports(module) => module.record_event(tx, table, row, event).await,
            Self::PostingTemplates(module) => module.record_event(tx, table, row, event).await,
            Self::CarryManual(module) => module.record_event(tx, table, row, event).await,
            Self::CarryAccounts(module) => module.record_event(tx, table, row, event).await,
            Self::LegalArchive(module) => module.record_event(tx, table, row, event).await,
            Self::ConnectTables(module) => module.record_event(tx, table, row, event).await,
            Self::WarehouseDispatch(module) => module.record_event(tx, table, row, event).await,
            Self::Xml(module) => module.record_event(tx, table, row, event).await,
            Self::Einvoicing(module) => module.record_event(tx, table, row, event).await,
            Self::Eshop(module) => module.record_event(tx, table, row, event).await,
            Self::BankReconciliation(module) => module.record_event(tx, table, row, event).await,
            Self::SingleEntryAccounting(module) => module.record_event(tx, table, row, event).await,
            Self::Sales(module) => module.record_event(tx, table, row, event).await,
            Self::Companies(module) => module.record_event(tx, table, row, event).await,
            Self::CompanyDirectory(module) => module.record_event(tx, table, row, event).await,
            Self::InventoryValuation(module) => module.record_event(tx, table, row, event).await,
            Self::Pricing(module) => module.record_event(tx, table, row, event).await,
        }
    }

    pub(crate) async fn held_rows(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table: &TableContext<'_>,
        ids: &[i64],
    ) -> Result<BTreeSet<i64>, Status> {
        match self {
            Self::Accounting(module) => Capability::held_rows(module, tx, table, ids).await,
            Self::ExchangeRates(module) => {
                Capability::held_rows(module, tx, table, ids).await
            }
            Self::DocumentsTypst(module) => {
                Capability::held_rows(module, tx, table, ids).await
            }
            Self::DocumentsText(module) => {
                Capability::held_rows(module, tx, table, ids).await
            }
            Self::FinancialReports(module) => {
                Capability::held_rows(module, tx, table, ids).await
            }
            Self::PostingTemplates(module) => {
                Capability::held_rows(module, tx, table, ids).await
            }
            Self::CarryManual(module) => Capability::held_rows(module, tx, table, ids).await,
            Self::CarryAccounts(module) => {
                Capability::held_rows(module, tx, table, ids).await
            }
            Self::LegalArchive(module) => Capability::held_rows(module, tx, table, ids).await,
            Self::ConnectTables(module) => Capability::held_rows(module, tx, table, ids).await,
            Self::WarehouseDispatch(module) => Capability::held_rows(module, tx, table, ids).await,
            Self::Xml(module) => Capability::held_rows(module, tx, table, ids).await,
            Self::Einvoicing(module) => Capability::held_rows(module, tx, table, ids).await,
            Self::Eshop(module) => Capability::held_rows(module, tx, table, ids).await,
            Self::BankReconciliation(module) => {
                Capability::held_rows(module, tx, table, ids).await
            }
            Self::SingleEntryAccounting(module) => {
                Capability::held_rows(module, tx, table, ids).await
            }
            Self::Sales(module) => Capability::held_rows(module, tx, table, ids).await,
            Self::Companies(module) => Capability::held_rows(module, tx, table, ids).await,
            Self::CompanyDirectory(module) => {
                Capability::held_rows(module, tx, table, ids).await
            }
            Self::InventoryValuation(module) => {
                Capability::held_rows(module, tx, table, ids).await
            }
            Self::Pricing(module) => Capability::held_rows(module, tx, table, ids).await,
        }
    }

    pub(crate) async fn row_input(
        &self,
        connection: &mut PgConnection,
        input: &mut RowInput<'_>,
    ) -> Result<(), Status> {
        match self {
            Self::Accounting(module) => {
                let options = input
                    .options
                    .and_then(|options| options.accounting.as_deref());
                let mut input = input.with_options(options);
                Capability::row_input(module, connection, &mut input).await
            }
            Self::ExchangeRates(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::row_input(module, connection, &mut input).await
            }
            Self::DocumentsTypst(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::row_input(module, connection, &mut input).await
            }
            Self::DocumentsText(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::row_input(module, connection, &mut input).await
            }
            Self::FinancialReports(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::row_input(module, connection, &mut input).await
            }
            Self::PostingTemplates(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::row_input(module, connection, &mut input).await
            }
            Self::CarryManual(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::row_input(module, connection, &mut input).await
            }
            Self::CarryAccounts(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::row_input(module, connection, &mut input).await
            }
            Self::LegalArchive(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::row_input(module, connection, &mut input).await
            }
            Self::ConnectTables(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::row_input(module, connection, &mut input).await
            }
            Self::WarehouseDispatch(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::row_input(module, connection, &mut input).await
            }
            Self::Xml(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::row_input(module, connection, &mut input).await
            }
            Self::Einvoicing(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::row_input(module, connection, &mut input).await
            }
            Self::Eshop(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::row_input(module, connection, &mut input).await
            }
            Self::BankReconciliation(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::row_input(module, connection, &mut input).await
            }
            Self::SingleEntryAccounting(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::row_input(module, connection, &mut input).await
            }
            Self::Sales(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::row_input(module, connection, &mut input).await
            }
            Self::Companies(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::row_input(module, connection, &mut input).await
            }
            Self::CompanyDirectory(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::row_input(module, connection, &mut input).await
            }
            Self::InventoryValuation(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::row_input(module, connection, &mut input).await
            }
            Self::Pricing(module) => {
                let options = input.options.and_then(|options| options.pricing.as_deref());
                let mut input = input.with_options(options);
                Capability::row_input(module, connection, &mut input).await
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
                let options = context
                    .options
                    .and_then(|options| options.accounting.as_deref());
                let context = context.with_options(options);
                Capability::row(module, tx, phase, &context)
                    .await
                    .map(|output| {
                        output.map(|output| ModuleWriteOutput::Accounting(*module, output))
                    })
            }
            Self::ExchangeRates(module) => {
                let options = None;
                let context = context.with_options(options);
                Capability::row(module, tx, phase, &context)
                    .await
                    .map(|output| {
                        output.map(|output| ModuleWriteOutput::ExchangeRates(*module, output))
                    })
            }
            Self::DocumentsTypst(module) => {
                let options = None;
                let context = context.with_options(options);
                Capability::row(module, tx, phase, &context)
                    .await
                    .map(|output| {
                        output.map(|output| ModuleWriteOutput::DocumentsTypst(*module, output))
                    })
            }
            Self::DocumentsText(module) => {
                let options = None;
                let context = context.with_options(options);
                Capability::row(module, tx, phase, &context)
                    .await
                    .map(|output| {
                        output.map(|output| ModuleWriteOutput::DocumentsText(*module, output))
                    })
            }
            Self::FinancialReports(module) => {
                let options = None;
                let context = context.with_options(options);
                Capability::row(module, tx, phase, &context)
                    .await
                    .map(|output| {
                        output.map(|output| ModuleWriteOutput::FinancialReports(*module, output))
                    })
            }
            Self::PostingTemplates(module) => {
                let options = None;
                let context = context.with_options(options);
                Capability::row(module, tx, phase, &context)
                    .await
                    .map(|output| {
                        output.map(|output| ModuleWriteOutput::PostingTemplates(*module, output))
                    })
            }
            Self::CarryManual(module) => {
                let options = None;
                let context = context.with_options(options);
                Capability::row(module, tx, phase, &context)
                    .await
                    .map(|output| {
                        output.map(|output| ModuleWriteOutput::CarryManual(*module, output))
                    })
            }
            Self::CarryAccounts(module) => {
                let options = None;
                let context = context.with_options(options);
                Capability::row(module, tx, phase, &context)
                    .await
                    .map(|output| {
                        output.map(|output| ModuleWriteOutput::CarryAccounts(*module, output))
                    })
            }
            Self::LegalArchive(module) => {
                let options = None;
                let context = context.with_options(options);
                Capability::row(module, tx, phase, &context)
                    .await
                    .map(|output| {
                        output.map(|output| ModuleWriteOutput::LegalArchive(*module, output))
                    })
            }
            Self::ConnectTables(module) => {
                let options = None;
                let context = context.with_options(options);
                Capability::row(module, tx, phase, &context)
                    .await
                    .map(|output| output.map(|output| ModuleWriteOutput::ConnectTables(*module, output)))
            }
            Self::WarehouseDispatch(module) => {
                let options = None;
                let context = context.with_options(options);
                Capability::row(module, tx, phase, &context)
                    .await
                    .map(|output| output.map(|output| ModuleWriteOutput::WarehouseDispatch(*module, output)))
            }
            Self::Xml(module) => {
                let options = None;
                let context = context.with_options(options);
                Capability::row(module, tx, phase, &context)
                    .await
                    .map(|output| output.map(|output| ModuleWriteOutput::Xml(*module, output)))
            }
            Self::Einvoicing(module) => {
                let options = None;
                let context = context.with_options(options);
                Capability::row(module, tx, phase, &context)
                    .await
                    .map(|output| {
                        output.map(|output| ModuleWriteOutput::Einvoicing(*module, output))
                    })
            }
            Self::Eshop(module) => {
                let options = context.options.and_then(|options| options.eshop.as_deref());
                let context = context.with_options(options);
                Capability::row(module, tx, phase, &context)
                    .await
                    .map(|output| output.map(|output| ModuleWriteOutput::Eshop(*module, output)))
            }
            Self::BankReconciliation(module) => {
                let options = context
                    .options
                    .and_then(|options| options.bank_reconciliation.as_deref());
                let context = context.with_options(options);
                Capability::row(module, tx, phase, &context)
                    .await
                    .map(|output| {
                        output.map(|output| ModuleWriteOutput::BankReconciliation(*module, output))
                    })
            }
            Self::SingleEntryAccounting(module) => {
                let options = None;
                let context = context.with_options(options);
                Capability::row(module, tx, phase, &context)
                    .await
                    .map(|output| {
                        output
                            .map(|output| ModuleWriteOutput::SingleEntryAccounting(*module, output))
                    })
            }
            Self::Sales(module) => {
                let options = None;
                let context = context.with_options(options);
                Capability::row(module, tx, phase, &context)
                    .await
                    .map(|output| output.map(|output| ModuleWriteOutput::Sales(*module, output)))
            }
            Self::Companies(module) => {
                let options = None;
                let context = context.with_options(options);
                Capability::row(module, tx, phase, &context)
                    .await
                    .map(|output| {
                        output.map(|output| ModuleWriteOutput::Companies(*module, output))
                    })
            }
            Self::CompanyDirectory(module) => {
                let options = None;
                let context = context.with_options(options);
                Capability::row(module, tx, phase, &context)
                    .await
                    .map(|output| {
                        output.map(|output| ModuleWriteOutput::CompanyDirectory(*module, output))
                    })
            }
            Self::InventoryValuation(module) => {
                let options = None;
                let context = context.with_options(options);
                Capability::row(module, tx, phase, &context)
                    .await
                    .map(|output| {
                        output.map(|output| ModuleWriteOutput::InventoryValuation(*module, output))
                    })
            }
            Self::Pricing(module) => {
                let options = context
                    .options
                    .and_then(|options| options.pricing.as_deref());
                let context = context.with_options(options);
                Capability::row(module, tx, phase, &context)
                    .await
                    .map(|output| output.map(|output| ModuleWriteOutput::Pricing(*module, output)))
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
                let options = input
                    .options
                    .and_then(|options| options.accounting.as_deref());
                let mut input = input.with_options(options);
                Capability::prepare_write(module, tx, &mut input)
                    .await
                    .map(|state| ModuleWriteState::Accounting(*module, state))
            }
            Self::ExchangeRates(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::prepare_write(module, tx, &mut input)
                    .await
                    .map(|state| ModuleWriteState::ExchangeRates(*module, state))
            }
            Self::DocumentsTypst(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::prepare_write(module, tx, &mut input)
                    .await
                    .map(|state| ModuleWriteState::DocumentsTypst(*module, state))
            }
            Self::DocumentsText(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::prepare_write(module, tx, &mut input)
                    .await
                    .map(|state| ModuleWriteState::DocumentsText(*module, state))
            }
            Self::FinancialReports(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::prepare_write(module, tx, &mut input)
                    .await
                    .map(|state| ModuleWriteState::FinancialReports(*module, state))
            }
            Self::PostingTemplates(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::prepare_write(module, tx, &mut input)
                    .await
                    .map(|state| ModuleWriteState::PostingTemplates(*module, state))
            }
            Self::CarryManual(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::prepare_write(module, tx, &mut input)
                    .await
                    .map(|state| ModuleWriteState::CarryManual(*module, state))
            }
            Self::CarryAccounts(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::prepare_write(module, tx, &mut input)
                    .await
                    .map(|state| ModuleWriteState::CarryAccounts(*module, state))
            }
            Self::LegalArchive(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::prepare_write(module, tx, &mut input)
                    .await
                    .map(|state| ModuleWriteState::LegalArchive(*module, state))
            }
            Self::ConnectTables(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::prepare_write(module, tx, &mut input)
                    .await
                    .map(|state| ModuleWriteState::ConnectTables(*module, state))
            }
            Self::WarehouseDispatch(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::prepare_write(module, tx, &mut input)
                    .await
                    .map(|state| ModuleWriteState::WarehouseDispatch(*module, state))
            }
            Self::Xml(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::prepare_write(module, tx, &mut input)
                    .await
                    .map(|state| ModuleWriteState::Xml(*module, state))
            }
            Self::Einvoicing(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::prepare_write(module, tx, &mut input)
                    .await
                    .map(|state| ModuleWriteState::Einvoicing(*module, state))
            }
            Self::Eshop(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::prepare_write(module, tx, &mut input)
                    .await
                    .map(|state| ModuleWriteState::Eshop(*module, state))
            }
            Self::BankReconciliation(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::prepare_write(module, tx, &mut input)
                    .await
                    .map(|state| ModuleWriteState::BankReconciliation(*module, state))
            }
            Self::SingleEntryAccounting(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::prepare_write(module, tx, &mut input)
                    .await
                    .map(|state| ModuleWriteState::SingleEntryAccounting(*module, state))
            }
            Self::Sales(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::prepare_write(module, tx, &mut input)
                    .await
                    .map(|state| ModuleWriteState::Sales(*module, state))
            }
            Self::Companies(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::prepare_write(module, tx, &mut input)
                    .await
                    .map(|state| ModuleWriteState::Companies(*module, state))
            }
            Self::CompanyDirectory(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::prepare_write(module, tx, &mut input)
                    .await
                    .map(|state| ModuleWriteState::CompanyDirectory(*module, state))
            }
            Self::InventoryValuation(module) => {
                let options = None;
                let mut input = input.with_options(options);
                Capability::prepare_write(module, tx, &mut input)
                    .await
                    .map(|state| ModuleWriteState::InventoryValuation(*module, state))
            }
            Self::Pricing(module) => {
                let options = input.options.and_then(|options| options.pricing.as_deref());
                let mut input = input.with_options(options);
                Capability::prepare_write(module, tx, &mut input)
                    .await
                    .map(|state| ModuleWriteState::Pricing(*module, state))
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
            Self::FinancialReports(module) => {
                Capability::execute(module, tx, context, operation, input).await
            }
            Self::PostingTemplates(module) => {
                Capability::execute(module, tx, context, operation, input).await
            }
            Self::CarryManual(module) => {
                Capability::execute(module, tx, context, operation, input).await
            }
            Self::CarryAccounts(module) => {
                Capability::execute(module, tx, context, operation, input).await
            }
            Self::LegalArchive(module) => {
                Capability::execute(module, tx, context, operation, input).await
            }
            Self::ConnectTables(module) => Capability::execute(module, tx, context, operation, input).await,
            Self::WarehouseDispatch(module) => Capability::execute(module, tx, context, operation, input).await,
            Self::Xml(module) => Capability::execute(module, tx, context, operation, input).await,
            Self::Einvoicing(module) => {
                Capability::execute(module, tx, context, operation, input).await
            }
            Self::Eshop(module) => Capability::execute(module, tx, context, operation, input).await,
            Self::BankReconciliation(module) => {
                Capability::execute(module, tx, context, operation, input).await
            }
            Self::SingleEntryAccounting(module) => {
                Capability::execute(module, tx, context, operation, input).await
            }
            Self::Sales(module) => Capability::execute(module, tx, context, operation, input).await,
            Self::Companies(module) => {
                Capability::execute(module, tx, context, operation, input).await
            }
            Self::CompanyDirectory(module) => {
                Capability::execute(module, tx, context, operation, input).await
            }
            Self::InventoryValuation(module) => {
                Capability::execute(module, tx, context, operation, input).await
            }
            Self::Pricing(module) => {
                Capability::execute(module, tx, context, operation, input).await
            }
        }
    }
}
