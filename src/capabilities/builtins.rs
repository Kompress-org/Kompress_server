use super::CapabilityRegistry;

/// The composition root is the only framework file that names domain modules.
pub(crate) fn registry() -> CapabilityRegistry<'static> {
    static ACCOUNTING: crate::accounting::capability::AccountingCapability =
        crate::accounting::capability::AccountingCapability;
    static EXCHANGE_RATES: crate::exchange_rates::capability::ExchangeRatesCapability =
        crate::exchange_rates::capability::ExchangeRatesCapability;
    static ENTRIES: [&dyn super::Capability; 2] = [&ACCOUNTING, &EXCHANGE_RATES];
    CapabilityRegistry::new(&ENTRIES)
}
