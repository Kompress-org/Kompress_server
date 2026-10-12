use std::{
    collections::BTreeMap,
    sync::{OnceLock, RwLock},
};

use super::{DirectRateSource, ExchangeRateError};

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
            return Err(ExchangeRateError::InvalidConfiguration(
                crate::i18n::text_args(
                    "server-extra-dec04697a3eb",
                    &[("v0", format!("{}", candidate.id()))],
                ),
            ));
        }
    }
    let registry = SOURCES.get_or_init(|| RwLock::new(BTreeMap::new()));
    let mut registry = registry.write().map_err(|_| {
        ExchangeRateError::InvalidConfiguration("exchange-rate registry lock is poisoned".into())
    })?;
    for candidate in sources {
        if let Some(registered) = registry.get(candidate.id()) {
            if !std::ptr::eq(*registered, *candidate) {
                return Err(ExchangeRateError::InvalidConfiguration(
                    crate::i18n::text_args(
                        "server-extra-941961ae70c0",
                        &[("v0", format!("{}", candidate.id()))],
                    ),
                ));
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
