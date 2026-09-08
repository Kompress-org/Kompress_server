use super::{CapabilityRegistry, Module};
use crate::modules::accounting::capability::AccountingCapability;
use crate::modules::exchange_rates::application::capability::ExchangeRatesCapability;

static MODULES: &[Module] = &[
    Module::Accounting(AccountingCapability),
    Module::ExchangeRates(ExchangeRatesCapability),
    Module::DocumentsTypst(crate::modules::documents_typst::TypstCapability),
    Module::DocumentsText(crate::modules::documents_text::TextCapability),
];

pub(crate) fn registry() -> CapabilityRegistry {
    CapabilityRegistry::new(MODULES.to_vec())
}
