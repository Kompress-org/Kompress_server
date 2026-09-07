//! Provider-neutral direct exchange-rate contracts.
//!
//! A conversion consumes one foreign currency and produces the profile's
//! accounting currency from one bilateral observation. There is deliberately
//! no route graph, pivot, triangulation, or chained evidence model here.

pub const CUSTOM_EXCHANGE_RATES_TABLE_NAME: &str = "custom_exchange_rates";

mod profile;
mod blueprint;
mod conversion;
pub(crate) mod capability;
mod currency;
mod custom_rate;
pub(crate) mod create_table;
pub mod ecb;
mod evidence;
pub(crate) mod conversion_evidence;
pub mod grpc;
mod models;
mod preview;
mod selection;
pub mod settings;

use jiff::civil::Date;
use rust_decimal::Decimal;
#[cfg(test)]
use crate::column_types::money::IsoMoney as Money;
use sqlx::PgConnection;
use std::{
    collections::BTreeMap,
    sync::{OnceLock, RwLock},
};

pub use conversion::convert_official;
pub use currency::CurrencyCode;
pub use custom_rate::{ACTIVE_RATE_INDEX, CustomRateObservation, convert_with_custom_rate};
pub(crate) use custom_rate::{
    constrain_custom_rate_table, duplicate_custom_rate_status, validate_custom_rate_post_input,
    validate_custom_rate_put_input,
};
pub use evidence::{save_conversion_evidence, save_conversion_evidence_in_transaction};
pub use models::{
    ConversionRate, DirectConversion, DirectConversionContext, ExchangeRateError,
    ManualRateObservation, OfficialRateObservation, PostedValueReference,
};
pub use preview::preview_direct_conversion;
pub(crate) use selection::convert_to_accounting_with_selection_on_connection;
pub use selection::{ResolvedExchangeRateSelection, resolve_exchange_rate_selection};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DirectRateRequest {
    pub foreign_currency: CurrencyCode,
    pub accounting_currency: CurrencyCode,
    pub context: DirectConversionContext,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DirectQuote {
    accounting_currency: CurrencyCode,
    accounting_units: Decimal,
    foreign_currency: CurrencyCode,
    foreign_units: Decimal,
}

impl DirectQuote {
    pub fn accounting_currency(&self) -> CurrencyCode { self.accounting_currency }
    pub fn foreign_currency(&self) -> CurrencyCode { self.foreign_currency }
    pub fn accounting_units(&self) -> Decimal { self.accounting_units }
    pub fn foreign_units(&self) -> Decimal { self.foreign_units }

    pub fn new(
        accounting_currency: CurrencyCode,
        accounting_units: Decimal,
        foreign_currency: CurrencyCode,
        foreign_units: Decimal,
    ) -> Result<Self, ExchangeRateError> {
        if accounting_currency == foreign_currency
            || accounting_units <= Decimal::ZERO
            || foreign_units <= Decimal::ZERO
        {
            return Err(ExchangeRateError::InvalidRateSelection(
                "a direct quote requires two currencies and positive units".to_string(),
            ));
        }
        Ok(Self {
            accounting_currency,
            accounting_units,
            foreign_currency,
            foreign_units,
        })
    }

    pub fn convert(
        self,
        money: crate::column_types::money::IsoMoney,
    ) -> Result<crate::column_types::money::MoneyCalculation, ExchangeRateError> {
        if money.currency() != self.foreign_currency.as_iso() {
            return Err(ExchangeRateError::InvalidCurrency(
                money.currency().iso_alpha_code.to_string(),
            ));
        }
        crate::column_types::money::MoneyCalculation::convert(
            money, self.foreign_currency.as_iso(), self.accounting_currency.as_iso(),
            self.accounting_units, self.foreign_units,
        ).map_err(ExchangeRateError::Arithmetic)

    }
}

#[tonic::async_trait]
pub trait DirectRateSource: Send + Sync {
    fn id(&self) -> &'static str;
    fn supports_pair(
        &self,
        accounting_currency: CurrencyCode,
        foreign_currency: CurrencyCode,
    ) -> bool;
    fn required_rate_date(
        &self,
        context: DirectConversionContext,
    ) -> Result<Date, ExchangeRateError>;
    async fn resolve_official(
        &self,
        connection: &mut PgConnection,
        request: DirectRateRequest,
    ) -> Result<OfficialRateObservation, ExchangeRateError>;
    async fn validate_official(
        &self,
        connection: &mut PgConnection,
        observation: &OfficialRateObservation,
        context: DirectConversionContext,
    ) -> Result<(), ExchangeRateError>;
}

static SOURCES: OnceLock<RwLock<BTreeMap<&'static str, &'static dyn DirectRateSource>>> =
    OnceLock::new();

/// Installs the providers selected by the application composition root.
///
/// The direct-rate core deliberately does not import any provider module. A
/// binary chooses its compiled providers once during startup.
pub fn install_sources(
    sources: &'static [&'static dyn DirectRateSource],
) -> Result<(), ExchangeRateError> {
    for (index, candidate) in sources.iter().enumerate() {
        if candidate.id().trim().is_empty()
            || sources[..index]
                .iter()
                .any(|registered| registered.id() == candidate.id())
        {
            return Err(ExchangeRateError::InvalidConfiguration(format!(
                "exchange-rate source IDs must be non-empty and unique; got '{}'",
                candidate.id()
            )));
        }
    }
    let registry = SOURCES.get_or_init(|| RwLock::new(BTreeMap::new()));
    let mut registry = registry.write().map_err(|_| {
        ExchangeRateError::InvalidConfiguration("exchange-rate registry lock is poisoned".into())
    })?;
    for candidate in sources {
        if let Some(registered) = registry.get(candidate.id()) {
            if !std::ptr::eq(*registered, *candidate) {
                return Err(ExchangeRateError::InvalidConfiguration(format!(
                    "exchange-rate source '{}' is already registered by another implementation",
                    candidate.id()
                )));
            }
        } else {
            registry.insert(candidate.id(), *candidate);
        }
    }
    Ok(())
}

pub fn source(source_id: &str) -> Option<&'static dyn DirectRateSource> {
    SOURCES
        .get()
        .and_then(|sources| sources.read().ok())
        .and_then(|sources| sources.get(source_id).copied())
}

/// Stable IDs of the providers installed by the application composition root.
/// The registry is a BTreeMap, so discovery is deterministic for every client.
pub fn source_ids() -> Vec<String> {
    SOURCES
        .get()
        .and_then(|sources| sources.read().ok())
        .map(|sources| sources.keys().map(|id| (*id).to_string()).collect())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn direct_quote_names_both_sides_without_a_route() {
        let quote = DirectQuote::new(
            CurrencyCode::from_user_input("USD").unwrap(),
            dec!(1),
            CurrencyCode::from_user_input("MXN").unwrap(),
            dec!(18.5),
        )
        .unwrap();
        assert_eq!(quote.accounting_currency.code(), "USD");
        assert_eq!(quote.accounting_units, dec!(1));
        assert_eq!(quote.foreign_currency.code(), "MXN");
        assert_eq!(quote.foreign_units, dec!(18.5));
    }

    #[test]
    fn direct_quote_divides_by_the_published_foreign_units_exactly() {
        let quote = DirectQuote::new(
            CurrencyCode::from_user_input("EUR").unwrap(),
            dec!(1),
            CurrencyCode::from_user_input("CZK").unwrap(),
            dec!(24.153),
        )
        .unwrap();
        let foreign = Money::from_decimal(dec!(2415.30), rusty_money::iso::CZK);

        let accounting = quote.convert(foreign).unwrap().finish(common::proto::komp_ac::table_definition::MoneyRounding::None).unwrap();

        assert_eq!(accounting.currency().iso_alpha_code, "EUR");
        assert_eq!(*accounting.amount(), dec!(100));
    }
}
