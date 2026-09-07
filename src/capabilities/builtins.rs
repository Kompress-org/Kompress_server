use super::CapabilityRegistry;
use crate::accounting::capability::AccountingCapability;
use crate::exchange_rates::capability::ExchangeRatesCapability;

pub(crate) type BuiltinValueBindings = super::ValueBindings<
    <AccountingCapability as super::Capability>::ValueBinding,
    <ExchangeRatesCapability as super::Capability>::ValueBinding,
>;

/// The composition root fixes the concrete module types and execution order.
pub(crate) fn registry() -> CapabilityRegistry<'static, AccountingCapability, ExchangeRatesCapability> {
    static ACCOUNTING: AccountingCapability = AccountingCapability;
    static EXCHANGE_RATES: ExchangeRatesCapability = ExchangeRatesCapability;
    CapabilityRegistry::new(&ACCOUNTING, &EXCHANGE_RATES)
}
