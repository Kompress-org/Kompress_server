use std::collections::HashSet;

use common::proto::komp_ac::table_definition::ColumnDefinition;
use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::*;
use crate::table_definition::managed_table::ManagedColumnDefinition;

use crate::modules::accounting::capability::AccountingCapability;
use crate::modules::exchange_rates::application::capability::ExchangeRatesCapability;
use crate::modules::documents_typst::TypstCapability;
use crate::modules::documents_text::TextCapability;
use crate::modules::financial_reports_basic::ReportsCapability;
use crate::modules::companies::CompaniesCapability;

use std::sync::Arc;

/// Immutable options can be shared across transaction retries. The fingerprint
/// participates in the record operation's idempotency hash.
#[derive(Clone, Debug)]
pub(crate) struct RowOptions {
    values: Arc<super::ModuleRowOptions>,
    fingerprint: Vec<u8>,
}

impl RowOptions {
    pub(crate) fn new(values: super::ModuleRowOptions, fingerprint: Vec<u8>) -> Self {
        Self { values: Arc::new(values), fingerprint }
    }

    pub(crate) fn values(&self) -> &super::ModuleRowOptions {
        &self.values
    }

    pub(crate) fn fingerprint(&self) -> &[u8] {
        &self.fingerprint
    }
}

pub(crate) enum ModuleDefinition {
    Accounting(AccountingCapability, Option<<AccountingCapability as Capability>::DefinitionState>),
    ExchangeRates(ExchangeRatesCapability, Option<<ExchangeRatesCapability as Capability>::DefinitionState>),
    DocumentsTypst(TypstCapability, Option<<TypstCapability as Capability>::DefinitionState>),
    DocumentsText(TextCapability, Option<<TextCapability as Capability>::DefinitionState>),
    FinancialReports(ReportsCapability, Option<<ReportsCapability as Capability>::DefinitionState>),
    Companies(CompaniesCapability, Option<<CompaniesCapability as Capability>::DefinitionState>),
}

impl std::fmt::Debug for ModuleDefinition {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Accounting(_, _) => formatter.write_str("Accounting"),
            Self::ExchangeRates(_, _) => formatter.write_str("ExchangeRates"),
            Self::DocumentsTypst(_, _) => formatter.write_str("DocumentsTypst"),
            Self::DocumentsText(_, _) => formatter.write_str("DocumentsText"),
            Self::FinancialReports(_, _) => formatter.write_str("FinancialReports"),
            Self::Companies(_, _) => formatter.write_str("Companies"),
        }
    }
}

pub(crate) enum ModuleWriteState {
    Accounting(AccountingCapability, Option<<AccountingCapability as Capability>::WriteState>),
    ExchangeRates(ExchangeRatesCapability, Option<<ExchangeRatesCapability as Capability>::WriteState>),
    DocumentsTypst(TypstCapability, Option<<TypstCapability as Capability>::WriteState>),
    DocumentsText(TextCapability, Option<<TextCapability as Capability>::WriteState>),
    FinancialReports(ReportsCapability, Option<<ReportsCapability as Capability>::WriteState>),
    Companies(CompaniesCapability, Option<<CompaniesCapability as Capability>::WriteState>),
}

impl std::fmt::Debug for ModuleWriteState {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Accounting(_, _) => formatter.write_str("Accounting"),
            Self::ExchangeRates(_, _) => formatter.write_str("ExchangeRates"),
            Self::DocumentsTypst(_, _) => formatter.write_str("DocumentsTypst"),
            Self::DocumentsText(_, _) => formatter.write_str("DocumentsText"),
            Self::FinancialReports(_, _) => formatter.write_str("FinancialReports"),
            Self::Companies(_, _) => formatter.write_str("Companies"),
        }
    }
}

pub(crate) enum ModuleWriteOutput {
    Accounting(AccountingCapability, <AccountingCapability as Capability>::WriteOutput),
    ExchangeRates(ExchangeRatesCapability, <ExchangeRatesCapability as Capability>::WriteOutput),
    DocumentsTypst(TypstCapability, <TypstCapability as Capability>::WriteOutput),
    DocumentsText(TextCapability, <TextCapability as Capability>::WriteOutput),
    FinancialReports(ReportsCapability, <ReportsCapability as Capability>::WriteOutput),
    Companies(CompaniesCapability, <CompaniesCapability as Capability>::WriteOutput),
}

impl std::fmt::Debug for ModuleWriteOutput {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Accounting(_, _) => formatter.write_str("Accounting"),
            Self::ExchangeRates(_, _) => formatter.write_str("ExchangeRates"),
            Self::DocumentsTypst(_, _) => formatter.write_str("DocumentsTypst"),
            Self::DocumentsText(_, _) => formatter.write_str("DocumentsText"),
            Self::FinancialReports(_, _) => formatter.write_str("FinancialReports"),
            Self::Companies(_, _) => formatter.write_str("Companies"),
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
            Self::Companies(module, _) => module.id(),
        }
    }

    pub(crate) fn definition_column_names(&self, names: &mut HashSet<String>) {
        match self {
            Self::Accounting(module, state) => Capability::definition_column_names(module, state.as_ref(), names),
            Self::ExchangeRates(module, state) => Capability::definition_column_names(module, state.as_ref(), names),
            Self::DocumentsTypst(module, state) => Capability::definition_column_names(module, state.as_ref(), names),
            Self::DocumentsText(module, state) => Capability::definition_column_names(module, state.as_ref(), names),
            Self::FinancialReports(module, state) => Capability::definition_column_names(module, state.as_ref(), names),
            Self::Companies(module, state) => Capability::definition_column_names(module, state.as_ref(), names),
        }
    }

    pub(crate) fn column_policy(&self, column: &ColumnDefinition) -> Result<ColumnPolicy, Status> {
        match self {
            Self::Accounting(module, state) => Capability::column_policy(module, column, state.as_ref()),
            Self::ExchangeRates(module, state) => Capability::column_policy(module, column, state.as_ref()),
            Self::DocumentsTypst(module, state) => Capability::column_policy(module, column, state.as_ref()),
            Self::DocumentsText(module, state) => Capability::column_policy(module, column, state.as_ref()),
            Self::FinancialReports(module, state) => Capability::column_policy(module, column, state.as_ref()),
            Self::Companies(module, state) => Capability::column_policy(module, column, state.as_ref()),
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
            Self::FinancialReports(module, state) => Capability::definition(module, tx, phase, table, columns, state.as_ref()).await,
            Self::Companies(module, state) => Capability::definition(module, tx, phase, table, columns, state.as_ref()).await,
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
            Self::FinancialReports(module, state) => Capability::storage_error(module, error, state.as_ref()),
            Self::Companies(module, state) => Capability::storage_error(module, error, state.as_ref()),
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
            Self::FinancialReports(module, state) => Capability::decorate_response(module, state, response),
            Self::Companies(module, state) => Capability::decorate_response(module, state, response),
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
