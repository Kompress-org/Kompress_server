use super::{CapabilityRegistry, module::Module};
use crate::modules::accounting::capability::AccountingCapability;
use crate::modules::exchange_rates::capability::ExchangeRatesCapability;

static MODULES: &[Module] = &[
    Module::Accounting(AccountingCapability),
    Module::ExchangeRates(ExchangeRatesCapability),
    Module::DocumentsTypst(crate::modules::documents_typst::TypstCapability),
    Module::DocumentsText(crate::modules::documents_text::TextCapability),
];

pub(crate) fn registry() -> CapabilityRegistry<'static> {
    CapabilityRegistry::new(MODULES.iter().collect())
}
