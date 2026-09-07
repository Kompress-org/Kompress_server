use super::CapabilityRegistry;
use crate::accounting::capability::AccountingCapability;
use crate::exchange_rates::capability::ExchangeRatesCapability;

pub(crate) type BuiltinCapabilityRegistry = CapabilityRegistry<'static, AccountingCapability, ExchangeRatesCapability>;

pub(crate) type BuiltinValueBindings = super::ValueBindings<
    <AccountingCapability as super::Capability>::ValueBinding,
    <ExchangeRatesCapability as super::Capability>::ValueBinding,
>;

pub(crate) type BuiltinIndexProjections = super::IndexProjections<
    <AccountingCapability as super::Capability>::IndexProjection,
    <ExchangeRatesCapability as super::Capability>::IndexProjection,
>;

pub(crate) type BuiltinPublicProjections = super::PublicProjections<
    <AccountingCapability as super::Capability>::PublicProjection,
    <ExchangeRatesCapability as super::Capability>::PublicProjection,
>;

/// The composition root fixes the concrete module types and execution order.
pub(crate) fn registry() -> BuiltinCapabilityRegistry {
    static ACCOUNTING: AccountingCapability = AccountingCapability;
    static EXCHANGE_RATES: ExchangeRatesCapability = ExchangeRatesCapability;
    CapabilityRegistry::new(&ACCOUNTING, &EXCHANGE_RATES)
}
