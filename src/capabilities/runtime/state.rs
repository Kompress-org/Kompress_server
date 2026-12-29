use std::collections::HashSet;

use crate::table_definition::models::ColumnDeclaration;
use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::*;
use crate::table_definition::managed_table::ManagedColumnDefinition;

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
use crate::modules::sales::SalesCapability;
use crate::modules::single_entry_accounting::capability::SingleEntryAccountingCapability;
use crate::modules::connect_tables::ConnectTablesCapability;
use crate::modules::warehouse_dispatch::WarehouseDispatchCapability;
use crate::modules::xml::XmlCapability;

use std::sync::Arc;

/// Module options of a record write. Clones share the module values. Most are
/// fixed settings, but the bank's `Deferred` collects state while the rows are
/// written, so options are built fresh for every transaction attempt. The
/// fingerprint participates in the record operation's idempotency hash.
#[derive(Clone, Debug)]
pub(crate) struct RowOptions {
    values: Arc<super::ModuleRowOptions>,
    fingerprint: Vec<u8>,
}

impl RowOptions {
    pub(crate) fn new(values: super::ModuleRowOptions, fingerprint: Vec<u8>) -> Self {
        Self {
            values: Arc::new(values),
            fingerprint,
        }
    }

    pub(crate) fn values(&self) -> &super::ModuleRowOptions {
        &self.values
    }

    pub(crate) fn fingerprint(&self) -> &[u8] {
        &self.fingerprint
    }
}

pub(crate) enum ModuleDefinition {
    Accounting(
        AccountingCapability,
        Option<<AccountingCapability as Capability>::DefinitionState>,
    ),
    ExchangeRates(
        ExchangeRatesCapability,
        Option<<ExchangeRatesCapability as Capability>::DefinitionState>,
    ),
    DocumentsTypst(
        TypstCapability,
        Option<<TypstCapability as Capability>::DefinitionState>,
    ),
    DocumentsText(
        TextCapability,
        Option<<TextCapability as Capability>::DefinitionState>,
    ),
    FinancialReports(
        ReportsCapability,
        Option<<ReportsCapability as Capability>::DefinitionState>,
    ),
    PostingTemplates(
        PostingTemplatesCapability,
        Option<<PostingTemplatesCapability as Capability>::DefinitionState>,
    ),
    CarryManual(
        CarryManualCapability,
        Option<<CarryManualCapability as Capability>::DefinitionState>,
    ),
    CarryAccounts(
        CarryAccountsCapability,
        Option<<CarryAccountsCapability as Capability>::DefinitionState>,
    ),
    LegalArchive(
        LegalArchiveCapability,
        Option<<LegalArchiveCapability as Capability>::DefinitionState>,
    ),
    ConnectTables(
        ConnectTablesCapability,
        Option<<ConnectTablesCapability as Capability>::DefinitionState>,
    ),
    WarehouseDispatch(
        WarehouseDispatchCapability,
        Option<<WarehouseDispatchCapability as Capability>::DefinitionState>,
    ),
    Xml(
        XmlCapability,
        Option<<XmlCapability as Capability>::DefinitionState>,
    ),
    Einvoicing(
        EinvoicingCapability,
        Option<<EinvoicingCapability as Capability>::DefinitionState>,
    ),
    Eshop(
        EshopCapability,
        Option<<EshopCapability as Capability>::DefinitionState>,
    ),
    BankReconciliation(
        BankReconciliationCapability,
        Option<<BankReconciliationCapability as Capability>::DefinitionState>,
    ),
    SingleEntryAccounting(
        SingleEntryAccountingCapability,
        Option<<SingleEntryAccountingCapability as Capability>::DefinitionState>,
    ),
    Sales(
        SalesCapability,
        Option<<SalesCapability as Capability>::DefinitionState>,
    ),
    Companies(
        CompaniesCapability,
        Option<<CompaniesCapability as Capability>::DefinitionState>,
    ),
    CompanyDirectory(
        CompanyDirectoryCapability,
        Option<<CompanyDirectoryCapability as Capability>::DefinitionState>,
    ),
    InventoryValuation(
        InventoryValuationCapability,
        Option<<InventoryValuationCapability as Capability>::DefinitionState>,
    ),
    Pricing(
        PricingCapability,
        Option<<PricingCapability as Capability>::DefinitionState>,
    ),
}

impl std::fmt::Debug for ModuleDefinition {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Accounting(_, _) => formatter.write_str("Accounting"),
            Self::ExchangeRates(_, _) => formatter.write_str("ExchangeRates"),
            Self::DocumentsTypst(_, _) => formatter.write_str("DocumentsTypst"),
            Self::DocumentsText(_, _) => formatter.write_str("DocumentsText"),
            Self::FinancialReports(_, _) => formatter.write_str("FinancialReports"),
            Self::PostingTemplates(_, _) => formatter.write_str("PostingTemplates"),
            Self::CarryManual(_, _) => formatter.write_str("CarryManual"),
            Self::CarryAccounts(_, _) => formatter.write_str("CarryAccounts"),
            Self::LegalArchive(_, _) => formatter.write_str("LegalArchive"),
            Self::ConnectTables(_, _) => formatter.write_str("ConnectTables"),
            Self::WarehouseDispatch(_, _) => formatter.write_str("WarehouseDispatch"),
            Self::Xml(_, _) => formatter.write_str("Xml"),
            Self::Einvoicing(_, _) => formatter.write_str("Einvoicing"),
            Self::Eshop(_, _) => formatter.write_str("Eshop"),
            Self::BankReconciliation(_, _) => formatter.write_str("BankReconciliation"),
            Self::SingleEntryAccounting(_, _) => formatter.write_str("SingleEntryAccounting"),
            Self::Sales(_, _) => formatter.write_str("Sales"),
            Self::Companies(_, _) => formatter.write_str("Companies"),
            Self::CompanyDirectory(_, _) => formatter.write_str("CompanyDirectory"),
            Self::InventoryValuation(_, _) => formatter.write_str("InventoryValuation"),
            Self::Pricing(_, _) => formatter.write_str("Pricing"),
        }
    }
}

pub(crate) enum ModuleWriteState {
    Accounting(
        AccountingCapability,
        Option<<AccountingCapability as Capability>::WriteState>,
    ),
    ExchangeRates(
        ExchangeRatesCapability,
        Option<<ExchangeRatesCapability as Capability>::WriteState>,
    ),
    DocumentsTypst(
        TypstCapability,
        Option<<TypstCapability as Capability>::WriteState>,
    ),
    DocumentsText(
        TextCapability,
        Option<<TextCapability as Capability>::WriteState>,
    ),
    FinancialReports(
        ReportsCapability,
        Option<<ReportsCapability as Capability>::WriteState>,
    ),
    PostingTemplates(
        PostingTemplatesCapability,
        Option<<PostingTemplatesCapability as Capability>::WriteState>,
    ),
    CarryManual(
        CarryManualCapability,
        Option<<CarryManualCapability as Capability>::WriteState>,
    ),
    CarryAccounts(
        CarryAccountsCapability,
        Option<<CarryAccountsCapability as Capability>::WriteState>,
    ),
    LegalArchive(
        LegalArchiveCapability,
        Option<<LegalArchiveCapability as Capability>::WriteState>,
    ),
    ConnectTables(
        ConnectTablesCapability,
        Option<<ConnectTablesCapability as Capability>::WriteState>,
    ),
    WarehouseDispatch(
        WarehouseDispatchCapability,
        Option<<WarehouseDispatchCapability as Capability>::WriteState>,
    ),
    Xml(
        XmlCapability,
        Option<<XmlCapability as Capability>::WriteState>,
    ),
    Einvoicing(
        EinvoicingCapability,
        Option<<EinvoicingCapability as Capability>::WriteState>,
    ),
    Eshop(
        EshopCapability,
        Option<<EshopCapability as Capability>::WriteState>,
    ),
    BankReconciliation(
        BankReconciliationCapability,
        Option<<BankReconciliationCapability as Capability>::WriteState>,
    ),
    SingleEntryAccounting(
        SingleEntryAccountingCapability,
        Option<<SingleEntryAccountingCapability as Capability>::WriteState>,
    ),
    Sales(
        SalesCapability,
        Option<<SalesCapability as Capability>::WriteState>,
    ),
    Companies(
        CompaniesCapability,
        Option<<CompaniesCapability as Capability>::WriteState>,
    ),
    CompanyDirectory(
        CompanyDirectoryCapability,
        Option<<CompanyDirectoryCapability as Capability>::WriteState>,
    ),
    InventoryValuation(
        InventoryValuationCapability,
        Option<<InventoryValuationCapability as Capability>::WriteState>,
    ),
    Pricing(
        PricingCapability,
        Option<<PricingCapability as Capability>::WriteState>,
    ),
}

impl std::fmt::Debug for ModuleWriteState {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Accounting(_, _) => formatter.write_str("Accounting"),
            Self::ExchangeRates(_, _) => formatter.write_str("ExchangeRates"),
            Self::DocumentsTypst(_, _) => formatter.write_str("DocumentsTypst"),
            Self::DocumentsText(_, _) => formatter.write_str("DocumentsText"),
            Self::FinancialReports(_, _) => formatter.write_str("FinancialReports"),
            Self::PostingTemplates(_, _) => formatter.write_str("PostingTemplates"),
            Self::CarryManual(_, _) => formatter.write_str("CarryManual"),
            Self::CarryAccounts(_, _) => formatter.write_str("CarryAccounts"),
            Self::LegalArchive(_, _) => formatter.write_str("LegalArchive"),
            Self::ConnectTables(_, _) => formatter.write_str("ConnectTables"),
            Self::WarehouseDispatch(_, _) => formatter.write_str("WarehouseDispatch"),
            Self::Xml(_, _) => formatter.write_str("Xml"),
            Self::Einvoicing(_, _) => formatter.write_str("Einvoicing"),
            Self::Eshop(_, _) => formatter.write_str("Eshop"),
            Self::BankReconciliation(_, _) => formatter.write_str("BankReconciliation"),
            Self::SingleEntryAccounting(_, _) => formatter.write_str("SingleEntryAccounting"),
            Self::Sales(_, _) => formatter.write_str("Sales"),
            Self::Companies(_, _) => formatter.write_str("Companies"),
            Self::CompanyDirectory(_, _) => formatter.write_str("CompanyDirectory"),
            Self::InventoryValuation(_, _) => formatter.write_str("InventoryValuation"),
            Self::Pricing(_, _) => formatter.write_str("Pricing"),
        }
    }
}

pub(crate) enum ModuleWriteOutput {
    Accounting(
        AccountingCapability,
        <AccountingCapability as Capability>::WriteOutput,
    ),
    ExchangeRates(
        ExchangeRatesCapability,
        <ExchangeRatesCapability as Capability>::WriteOutput,
    ),
    DocumentsTypst(
        TypstCapability,
        <TypstCapability as Capability>::WriteOutput,
    ),
    DocumentsText(TextCapability, <TextCapability as Capability>::WriteOutput),
    FinancialReports(
        ReportsCapability,
        <ReportsCapability as Capability>::WriteOutput,
    ),
    PostingTemplates(
        PostingTemplatesCapability,
        <PostingTemplatesCapability as Capability>::WriteOutput,
    ),
    CarryManual(
        CarryManualCapability,
        <CarryManualCapability as Capability>::WriteOutput,
    ),
    CarryAccounts(
        CarryAccountsCapability,
        <CarryAccountsCapability as Capability>::WriteOutput,
    ),
    LegalArchive(
        LegalArchiveCapability,
        <LegalArchiveCapability as Capability>::WriteOutput,
    ),
    ConnectTables(ConnectTablesCapability, <ConnectTablesCapability as Capability>::WriteOutput),
    WarehouseDispatch(WarehouseDispatchCapability, <WarehouseDispatchCapability as Capability>::WriteOutput),
    Xml(XmlCapability, <XmlCapability as Capability>::WriteOutput),
    Einvoicing(
        EinvoicingCapability,
        <EinvoicingCapability as Capability>::WriteOutput,
    ),
    Eshop(
        EshopCapability,
        <EshopCapability as Capability>::WriteOutput,
    ),
    BankReconciliation(
        BankReconciliationCapability,
        <BankReconciliationCapability as Capability>::WriteOutput,
    ),
    SingleEntryAccounting(
        SingleEntryAccountingCapability,
        <SingleEntryAccountingCapability as Capability>::WriteOutput,
    ),
    Sales(
        SalesCapability,
        <SalesCapability as Capability>::WriteOutput,
    ),
    Companies(
        CompaniesCapability,
        <CompaniesCapability as Capability>::WriteOutput,
    ),
    CompanyDirectory(
        CompanyDirectoryCapability,
        <CompanyDirectoryCapability as Capability>::WriteOutput,
    ),
    InventoryValuation(
        InventoryValuationCapability,
        <InventoryValuationCapability as Capability>::WriteOutput,
    ),
    Pricing(
        PricingCapability,
        <PricingCapability as Capability>::WriteOutput,
    ),
}

impl std::fmt::Debug for ModuleWriteOutput {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Accounting(_, _) => formatter.write_str("Accounting"),
            Self::ExchangeRates(_, _) => formatter.write_str("ExchangeRates"),
            Self::DocumentsTypst(_, _) => formatter.write_str("DocumentsTypst"),
            Self::DocumentsText(_, _) => formatter.write_str("DocumentsText"),
            Self::FinancialReports(_, _) => formatter.write_str("FinancialReports"),
            Self::PostingTemplates(_, _) => formatter.write_str("PostingTemplates"),
            Self::CarryManual(_, _) => formatter.write_str("CarryManual"),
            Self::CarryAccounts(_, _) => formatter.write_str("CarryAccounts"),
            Self::LegalArchive(_, _) => formatter.write_str("LegalArchive"),
            Self::ConnectTables(_, _) => formatter.write_str("ConnectTables"),
            Self::WarehouseDispatch(_, _) => formatter.write_str("WarehouseDispatch"),
            Self::Xml(_, _) => formatter.write_str("Xml"),
            Self::Einvoicing(_, _) => formatter.write_str("Einvoicing"),
            Self::Eshop(_, _) => formatter.write_str("Eshop"),
            Self::BankReconciliation(_, _) => formatter.write_str("BankReconciliation"),
            Self::SingleEntryAccounting(_, _) => formatter.write_str("SingleEntryAccounting"),
            Self::Sales(_, _) => formatter.write_str("Sales"),
            Self::Companies(_, _) => formatter.write_str("Companies"),
            Self::CompanyDirectory(_, _) => formatter.write_str("CompanyDirectory"),
            Self::InventoryValuation(_, _) => formatter.write_str("InventoryValuation"),
            Self::Pricing(_, _) => formatter.write_str("Pricing"),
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
            Self::FinancialReports(module, _) => module.id(),
            Self::PostingTemplates(module, _) => module.id(),
            Self::CarryManual(module, _) => module.id(),
            Self::CarryAccounts(module, _) => module.id(),
            Self::LegalArchive(module, _) => module.id(),
            Self::ConnectTables(module, _) => module.id(),
            Self::WarehouseDispatch(module, _) => module.id(),
            Self::Xml(module, _) => module.id(),
            Self::Einvoicing(module, _) => module.id(),
            Self::Eshop(module, _) => module.id(),
            Self::BankReconciliation(module, _) => module.id(),
            Self::SingleEntryAccounting(module, _) => module.id(),
            Self::Sales(module, _) => module.id(),
            Self::Companies(module, _) => module.id(),
            Self::CompanyDirectory(module, _) => module.id(),
            Self::InventoryValuation(module, _) => module.id(),
            Self::Pricing(module, _) => module.id(),
        }
    }

    pub(crate) fn definition_column_names(&self, names: &mut HashSet<String>) {
        match self {
            Self::Accounting(module, state) => {
                Capability::definition_column_names(module, state.as_ref(), names)
            }
            Self::ExchangeRates(module, state) => {
                Capability::definition_column_names(module, state.as_ref(), names)
            }
            Self::DocumentsTypst(module, state) => {
                Capability::definition_column_names(module, state.as_ref(), names)
            }
            Self::DocumentsText(module, state) => {
                Capability::definition_column_names(module, state.as_ref(), names)
            }
            Self::FinancialReports(module, state) => {
                Capability::definition_column_names(module, state.as_ref(), names)
            }
            Self::PostingTemplates(module, state) => {
                Capability::definition_column_names(module, state.as_ref(), names)
            }
            Self::CarryManual(module, state) => {
                Capability::definition_column_names(module, state.as_ref(), names)
            }
            Self::CarryAccounts(module, state) => {
                Capability::definition_column_names(module, state.as_ref(), names)
            }
            Self::LegalArchive(module, state) => {
                Capability::definition_column_names(module, state.as_ref(), names)
            }
            Self::ConnectTables(module, state) => {
                Capability::definition_column_names(module, state.as_ref(), names)
            }
            Self::WarehouseDispatch(module, state) => {
                Capability::definition_column_names(module, state.as_ref(), names)
            }
            Self::Xml(module, state) => {
                Capability::definition_column_names(module, state.as_ref(), names)
            }
            Self::Einvoicing(module, state) => {
                Capability::definition_column_names(module, state.as_ref(), names)
            }
            Self::Eshop(module, state) => {
                Capability::definition_column_names(module, state.as_ref(), names)
            }
            Self::BankReconciliation(module, state) => {
                Capability::definition_column_names(module, state.as_ref(), names)
            }
            Self::SingleEntryAccounting(module, state) => {
                Capability::definition_column_names(module, state.as_ref(), names)
            }
            Self::Sales(module, state) => {
                Capability::definition_column_names(module, state.as_ref(), names)
            }
            Self::Companies(module, state) => {
                Capability::definition_column_names(module, state.as_ref(), names)
            }
            Self::CompanyDirectory(module, state) => {
                Capability::definition_column_names(module, state.as_ref(), names)
            }
            Self::InventoryValuation(module, state) => {
                Capability::definition_column_names(module, state.as_ref(), names)
            }
            Self::Pricing(module, state) => {
                Capability::definition_column_names(module, state.as_ref(), names)
            }
        }
    }

    pub(crate) fn column_policy(&self, column: &ColumnDeclaration) -> Result<ColumnPolicy, Status> {
        match self {
            Self::Accounting(module, state) => {
                Capability::column_policy(module, column, state.as_ref())
            }
            Self::ExchangeRates(module, state) => {
                Capability::column_policy(module, column, state.as_ref())
            }
            Self::DocumentsTypst(module, state) => {
                Capability::column_policy(module, column, state.as_ref())
            }
            Self::DocumentsText(module, state) => {
                Capability::column_policy(module, column, state.as_ref())
            }
            Self::FinancialReports(module, state) => {
                Capability::column_policy(module, column, state.as_ref())
            }
            Self::PostingTemplates(module, state) => {
                Capability::column_policy(module, column, state.as_ref())
            }
            Self::CarryManual(module, state) => {
                Capability::column_policy(module, column, state.as_ref())
            }
            Self::CarryAccounts(module, state) => {
                Capability::column_policy(module, column, state.as_ref())
            }
            Self::LegalArchive(module, state) => {
                Capability::column_policy(module, column, state.as_ref())
            }
            Self::ConnectTables(module, state) => Capability::column_policy(module, column, state.as_ref()),
            Self::WarehouseDispatch(module, state) => Capability::column_policy(module, column, state.as_ref()),
            Self::Xml(module, state) => Capability::column_policy(module, column, state.as_ref()),
            Self::Einvoicing(module, state) => {
                Capability::column_policy(module, column, state.as_ref())
            }
            Self::Eshop(module, state) => Capability::column_policy(module, column, state.as_ref()),
            Self::BankReconciliation(module, state) => {
                Capability::column_policy(module, column, state.as_ref())
            }
            Self::SingleEntryAccounting(module, state) => {
                Capability::column_policy(module, column, state.as_ref())
            }
            Self::Sales(module, state) => Capability::column_policy(module, column, state.as_ref()),
            Self::Companies(module, state) => {
                Capability::column_policy(module, column, state.as_ref())
            }
            Self::CompanyDirectory(module, state) => {
                Capability::column_policy(module, column, state.as_ref())
            }
            Self::InventoryValuation(module, state) => {
                Capability::column_policy(module, column, state.as_ref())
            }
            Self::Pricing(module, state) => {
                Capability::column_policy(module, column, state.as_ref())
            }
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
            Self::Accounting(module, state) => {
                Capability::definition(module, tx, phase, table, columns, state.as_ref()).await
            }
            Self::ExchangeRates(module, state) => {
                Capability::definition(module, tx, phase, table, columns, state.as_ref()).await
            }
            Self::DocumentsTypst(module, state) => {
                Capability::definition(module, tx, phase, table, columns, state.as_ref()).await
            }
            Self::DocumentsText(module, state) => {
                Capability::definition(module, tx, phase, table, columns, state.as_ref()).await
            }
            Self::FinancialReports(module, state) => {
                Capability::definition(module, tx, phase, table, columns, state.as_ref()).await
            }
            Self::PostingTemplates(module, state) => {
                Capability::definition(module, tx, phase, table, columns, state.as_ref()).await
            }
            Self::CarryManual(module, state) => {
                Capability::definition(module, tx, phase, table, columns, state.as_ref()).await
            }
            Self::CarryAccounts(module, state) => {
                Capability::definition(module, tx, phase, table, columns, state.as_ref()).await
            }
            Self::LegalArchive(module, state) => {
                Capability::definition(module, tx, phase, table, columns, state.as_ref()).await
            }
            Self::ConnectTables(module, state) => {
                Capability::definition(module, tx, phase, table, columns, state.as_ref()).await
            }
            Self::WarehouseDispatch(module, state) => {
                Capability::definition(module, tx, phase, table, columns, state.as_ref()).await
            }
            Self::Xml(module, state) => {
                Capability::definition(module, tx, phase, table, columns, state.as_ref()).await
            }
            Self::Einvoicing(module, state) => {
                Capability::definition(module, tx, phase, table, columns, state.as_ref()).await
            }
            Self::Eshop(module, state) => {
                Capability::definition(module, tx, phase, table, columns, state.as_ref()).await
            }
            Self::BankReconciliation(module, state) => {
                Capability::definition(module, tx, phase, table, columns, state.as_ref()).await
            }
            Self::SingleEntryAccounting(module, state) => {
                Capability::definition(module, tx, phase, table, columns, state.as_ref()).await
            }
            Self::Sales(module, state) => {
                Capability::definition(module, tx, phase, table, columns, state.as_ref()).await
            }
            Self::Companies(module, state) => {
                Capability::definition(module, tx, phase, table, columns, state.as_ref()).await
            }
            Self::CompanyDirectory(module, state) => {
                Capability::definition(module, tx, phase, table, columns, state.as_ref()).await
            }
            Self::InventoryValuation(module, state) => {
                Capability::definition(module, tx, phase, table, columns, state.as_ref()).await
            }
            Self::Pricing(module, state) => {
                Capability::definition(module, tx, phase, table, columns, state.as_ref()).await
            }
        }
    }
}

impl ModuleWriteState {
    pub(crate) fn storage_error(&self, error: &sqlx::Error) -> Option<Status> {
        match self {
            Self::Accounting(module, state) => {
                Capability::storage_error(module, error, state.as_ref())
            }
            Self::ExchangeRates(module, state) => {
                Capability::storage_error(module, error, state.as_ref())
            }
            Self::DocumentsTypst(module, state) => {
                Capability::storage_error(module, error, state.as_ref())
            }
            Self::DocumentsText(module, state) => {
                Capability::storage_error(module, error, state.as_ref())
            }
            Self::FinancialReports(module, state) => {
                Capability::storage_error(module, error, state.as_ref())
            }
            Self::PostingTemplates(module, state) => {
                Capability::storage_error(module, error, state.as_ref())
            }
            Self::CarryManual(module, state) => {
                Capability::storage_error(module, error, state.as_ref())
            }
            Self::CarryAccounts(module, state) => {
                Capability::storage_error(module, error, state.as_ref())
            }
            Self::LegalArchive(module, state) => {
                Capability::storage_error(module, error, state.as_ref())
            }
            Self::ConnectTables(module, state) => Capability::storage_error(module, error, state.as_ref()),
            Self::WarehouseDispatch(module, state) => Capability::storage_error(module, error, state.as_ref()),
            Self::Xml(module, state) => Capability::storage_error(module, error, state.as_ref()),
            Self::Einvoicing(module, state) => {
                Capability::storage_error(module, error, state.as_ref())
            }
            Self::Eshop(module, state) => Capability::storage_error(module, error, state.as_ref()),
            Self::BankReconciliation(module, state) => {
                Capability::storage_error(module, error, state.as_ref())
            }
            Self::SingleEntryAccounting(module, state) => {
                Capability::storage_error(module, error, state.as_ref())
            }
            Self::Sales(module, state) => Capability::storage_error(module, error, state.as_ref()),
            Self::Companies(module, state) => {
                Capability::storage_error(module, error, state.as_ref())
            }
            Self::CompanyDirectory(module, state) => {
                Capability::storage_error(module, error, state.as_ref())
            }
            Self::InventoryValuation(module, state) => {
                Capability::storage_error(module, error, state.as_ref())
            }
            Self::Pricing(module, state) => {
                Capability::storage_error(module, error, state.as_ref())
            }
        }
    }
}

impl ModuleWriteOutput {
    pub(crate) fn decorate_response(&self, response: &mut RowResponse<'_>) {
        match self {
            Self::Accounting(module, state) => {
                Capability::decorate_response(module, state, response)
            }
            Self::ExchangeRates(module, state) => {
                Capability::decorate_response(module, state, response)
            }
            Self::DocumentsTypst(module, state) => {
                Capability::decorate_response(module, state, response)
            }
            Self::DocumentsText(module, state) => {
                Capability::decorate_response(module, state, response)
            }
            Self::FinancialReports(module, state) => {
                Capability::decorate_response(module, state, response)
            }
            Self::PostingTemplates(module, state) => {
                Capability::decorate_response(module, state, response)
            }
            Self::CarryManual(module, state) => {
                Capability::decorate_response(module, state, response)
            }
            Self::CarryAccounts(module, state) => {
                Capability::decorate_response(module, state, response)
            }
            Self::LegalArchive(module, state) => {
                Capability::decorate_response(module, state, response)
            }
            Self::ConnectTables(module, state) => Capability::decorate_response(module, state, response),
            Self::WarehouseDispatch(module, state) => Capability::decorate_response(module, state, response),
            Self::Xml(module, state) => Capability::decorate_response(module, state, response),
            Self::Einvoicing(module, state) => {
                Capability::decorate_response(module, state, response)
            }
            Self::Eshop(module, state) => Capability::decorate_response(module, state, response),
            Self::BankReconciliation(module, state) => {
                Capability::decorate_response(module, state, response)
            }
            Self::SingleEntryAccounting(module, state) => {
                Capability::decorate_response(module, state, response)
            }
            Self::Sales(module, state) => Capability::decorate_response(module, state, response),
            Self::Companies(module, state) => {
                Capability::decorate_response(module, state, response)
            }
            Self::CompanyDirectory(module, state) => {
                Capability::decorate_response(module, state, response)
            }
            Self::InventoryValuation(module, state) => {
                Capability::decorate_response(module, state, response)
            }
            Self::Pricing(module, state) => Capability::decorate_response(module, state, response),
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct ModuleRowOptions {
    pub(crate) eshop: Option<Arc<<EshopCapability as Capability>::RowOptions>>,
    pub(crate) accounting: Option<Arc<<AccountingCapability as Capability>::RowOptions>>,
    pub(crate) pricing: Option<Arc<<PricingCapability as Capability>::RowOptions>>,
    pub(crate) bank_reconciliation: Option<Arc<<BankReconciliationCapability as Capability>::RowOptions>>,
}

impl ModuleRowOptions {
    pub(crate) fn module_ids(&self) -> Vec<&'static str> {
        let mut modules = Vec::new();
        if self.eshop.is_some() {
            modules.push(EshopCapability.id());
        }
        if self.accounting.is_some() {
            modules.push(AccountingCapability.id());
        }
        if self.pricing.is_some() {
            modules.push(PricingCapability.id());
        }
        if self.bank_reconciliation.is_some() {
            modules.push(BankReconciliationCapability.id());
        }
        modules
    }

    /// Runs `Capability::rows_written` of every module these options belong to.
    pub(crate) async fn rows_written(
        &self,
        tx: &mut Transaction<'_, Postgres>,
    ) -> Result<(), Status> {
        if let Some(options) = &self.eshop {
            EshopCapability.rows_written(tx, options).await?;
        }
        if let Some(options) = &self.accounting {
            AccountingCapability.rows_written(tx, options).await?;
        }
        if let Some(options) = &self.pricing {
            PricingCapability.rows_written(tx, options).await?;
        }
        if let Some(options) = &self.bank_reconciliation {
            BankReconciliationCapability.rows_written(tx, options).await?;
        }
        Ok(())
    }
}

impl std::fmt::Debug for ModuleRowOptions {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ModuleRowOptions")
            .field("modules", &self.module_ids())
            .finish()
    }
}

impl RowOptions {
    pub(crate) fn with_pricing(
        existing: Option<Self>,
        options: crate::modules::pricing::SaveOptions,
    ) -> Result<Self, Status> {
        let pricing_fingerprint = options.fingerprint()?;
        let mut values = existing
            .as_ref()
            .map(|options| options.values().clone())
            .unwrap_or_default();
        if values.pricing.is_some() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-db05ee95ec7b",
            ));
        }
        let prior = existing
            .as_ref()
            .map(|options| options.fingerprint())
            .unwrap_or_default();
        let mut fingerprint = b"record-options:pricing:v1".to_vec();
        fingerprint.extend_from_slice(&(prior.len() as u64).to_be_bytes());
        fingerprint.extend_from_slice(prior);
        fingerprint.extend_from_slice(&pricing_fingerprint);
        values.pricing = Some(Arc::new(options));
        Ok(Self::new(values, fingerprint))
    }
}
