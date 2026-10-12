//! Provider-neutral direct exchange-rate contracts.
//!
//! A conversion consumes one foreign currency and produces the profile's
//! accounting currency from one bilateral observation. There is deliberately
//! no route graph, pivot, triangulation, or chained evidence model here.

pub mod application;
pub mod ecb;
pub mod rates;

pub use application::{
    ACTIVE_RATE_INDEX, conversion_options, convert_official, convert_with_custom_rate,
    list_conversion_evidence, preview_direct_conversion, provision_profile,
};
pub use rates::{
    CUSTOM_EXCHANGE_RATES_TABLE_NAME, ConversionRate, CurrencyCode, CustomRateObservation,
    DirectConversion, DirectConversionContext, DirectQuote, DirectRateRequest, DirectRateSource,
    ExchangeRateError, ManualRateObservation, OfficialRateObservation,
    ResolvedExchangeRateSelection, install_sources, resolve_exchange_rate_selection, source,
    source_ids,
};
