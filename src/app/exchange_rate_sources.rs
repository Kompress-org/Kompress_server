//! Application composition for compiled exchange-rate providers.

use crate::exchange_rates::{self, DirectRateSource, ExchangeRateError};

static COMPILED_SOURCES: &[&dyn DirectRateSource] =
    &[&crate::exchange_rates::ecb::ECB_DIRECT_RATE_SOURCE];

pub fn install_exchange_rate_sources() -> Result<(), ExchangeRateError> {
    exchange_rates::install_sources(COMPILED_SOURCES)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exchange_rates::{CurrencyCode, source};

    #[test]
    fn installs_the_compiled_provider_set() {
        install_exchange_rate_sources().unwrap();
        let provider = source("ecb").unwrap();
        assert_eq!(provider.accounting_currency().code(), "EUR");
        assert!(provider.supports_foreign_currency(CurrencyCode::from_user_input("CZK").unwrap()));
        assert!(source("unknown").is_none());
    }
}
