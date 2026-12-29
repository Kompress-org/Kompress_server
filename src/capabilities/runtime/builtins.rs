use super::{CapabilityRegistry, Module};
use crate::modules::accounting::capability::AccountingCapability;
use crate::modules::exchange_rates::application::capability::ExchangeRatesCapability;

static MODULES: &[Module] = &[
    #[cfg(feature = "custom_eshop")]
    Module::Eshop(crate::modules::eshop::EshopCapability),
    Module::Sales(crate::modules::sales::SalesCapability),
    Module::BankReconciliation(crate::modules::bank_reconciliation::BankReconciliationCapability),
    Module::Companies(crate::modules::companies::CompaniesCapability(
        crate::modules::companies::RegistryProvider::Gleif,
    )),
    Module::Companies(crate::modules::companies_cz::CAPABILITY),
    Module::Companies(crate::modules::companies_sk::CAPABILITY),
    Module::CompanyDirectory(crate::modules::company_directory::CompanyDirectoryCapability),
    Module::Pricing(crate::modules::pricing::PricingCapability),
    Module::InventoryValuation(crate::modules::inventory_valuation::InventoryValuationCapability),
    Module::Accounting(AccountingCapability),
    Module::SingleEntryAccounting(
        crate::modules::single_entry_accounting::capability::SingleEntryAccountingCapability,
    ),
    Module::ExchangeRates(ExchangeRatesCapability),
    Module::DocumentsTypst(crate::modules::documents_typst::TypstCapability),
    Module::DocumentsText(crate::modules::documents_text::TextCapability),
    Module::FinancialReports(crate::modules::financial_reports_basic::ReportsCapability),
    Module::PostingTemplates(crate::modules::posting_templates::PostingTemplatesCapability),
    Module::CarryAccounts(crate::modules::carry_accounts::CarryAccountsCapability::Basic),
    Module::CarryAccounts(crate::modules::carry_accounts::CarryAccountsCapability::Exact),
    Module::CarryManual(crate::modules::carry_manual::CarryManualCapability),
    Module::ConnectTables(crate::modules::connect_tables::ConnectTablesCapability),
    Module::WarehouseDispatch(crate::modules::warehouse_dispatch::WarehouseDispatchCapability),
    Module::Xml(crate::modules::xml::XmlCapability),
    // After xml: its channels reference XML mappings.
    Module::Einvoicing(crate::modules::einvoicing::EinvoicingCapability),
    // Last: its migration takes over the documents archive.
    Module::LegalArchive(crate::modules::legal_archive::LegalArchiveCapability),
];

pub(crate) fn registry() -> CapabilityRegistry {
    CapabilityRegistry::new(MODULES.to_vec())
}
