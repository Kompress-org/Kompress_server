use super::CapabilityRegistry;
use crate::accounting::capability::AccountingCapability;
use crate::exchange_rates::capability::ExchangeRatesCapability;

/// The composition root fixes the concrete module types and execution order.
pub(crate) fn registry() -> CapabilityRegistry<'static, AccountingCapability, ExchangeRatesCapability> {
    static ACCOUNTING: AccountingCapability = AccountingCapability;
    static EXCHANGE_RATES: ExchangeRatesCapability = ExchangeRatesCapability;
    CapabilityRegistry::new(&ACCOUNTING, &EXCHANGE_RATES)
}
