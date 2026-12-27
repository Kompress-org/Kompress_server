use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use super::CurrencyCode;

pub(crate) const RATES_REQUESTED: &str = "exchange_rates_requested";

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ProfileRateConfiguration {
    pub(super) enabled_rate_sources: Vec<String>,
    pub(super) foreign_currency_sources: Vec<CurrencySourceBinding>,
    pub(super) foreign_currency_defaults: Vec<CurrencySourceBinding>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Ord, PartialOrd, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CurrencySourceBinding {
    pub(super) currency: String,
    pub(super) source: String,
}

impl ProfileRateConfiguration {
    pub(super) fn validate(&self) -> Result<(), Status> {
        let mut enabled = BTreeSet::new();
        for source in &self.enabled_rate_sources {
            if super::source(source).is_none() || !enabled.insert(source) {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-50bf621115d8",
                    &[("v0", format!("{}", source))],
                ));
            }
        }
        let mut bindings = BTreeSet::new();
        for binding in &self.foreign_currency_sources {
            CurrencyCode::from_stored_code(&binding.currency)
                .map_err(|error| Status::invalid_argument(error.to_string()))?;
            if !enabled.contains(&binding.source) || !bindings.insert(binding) {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-53be8bc148d6",
                ));
            }
        }
        let mut defaults = BTreeSet::new();
        for binding in &self.foreign_currency_defaults {
            if !bindings.contains(binding) || !defaults.insert(&binding.currency) {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-7e16af2b44af",
                ));
            }
        }
        if let Some(binding) = bindings
            .iter()
            .find(|binding| !defaults.contains(&binding.currency))
        {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-4c1e8a7d2b90",
                &[("v0", binding.currency.clone())],
            ));
        }
        Ok(())
    }
}

pub(super) async fn load_configuration(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<ProfileRateConfiguration, Status> {
    let rows = sqlx::query!(
        "SELECT foreign_currency, source_id, is_default
        FROM rate_sources
        WHERE schema_id = $1 AND deleted = FALSE
        ORDER BY foreign_currency, source_id",
        schema_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(configuration_error(
        "Failed to load foreign-currency sources",
    ))?;
    let enabled_rate_sources = rows
        .iter()
        .map(|row| row.source_id.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let mut foreign_currency_sources = Vec::with_capacity(rows.len());
    let mut foreign_currency_defaults = Vec::new();
    for row in rows {
        let binding = CurrencySourceBinding {
            currency: row.foreign_currency,
            source: row.source_id,
        };
        if row.is_default {
            foreign_currency_defaults.push(binding.clone());
        }
        foreign_currency_sources.push(binding);
    }
    foreign_currency_sources.sort();
    foreign_currency_defaults.sort();
    Ok(ProfileRateConfiguration {
        enabled_rate_sources,
        foreign_currency_sources,
        foreign_currency_defaults,
    })
}

fn configuration_error(prefix: &'static str) -> impl FnOnce(sqlx::Error) -> Status {
    move |error| crate::error::internal(format!("{prefix}: {error}"))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedProfileRateSettings {
    pub accounting_currency: String,
    pub source_id: String,
    pub foreign_currencies: Vec<String>,
}

pub fn prepare_profile_rate_settings(
    accounting_currency: &str,
    source_id: &str,
    foreign_currencies: &[String],
) -> Result<PreparedProfileRateSettings, Status> {
    let accounting = CurrencyCode::from_user_input(accounting_currency)
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
    let provider = super::source(source_id).ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-156b14010470",
            &[("v0", format!("{}", source_id))],
        )
    })?;
    let mut currencies = BTreeSet::new();
    for value in foreign_currencies {
        let foreign = CurrencyCode::from_user_input(value)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        if foreign == accounting {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-f1616b86225c",
                &[("v0", format!("{}", foreign))],
            ));
        }
        if !provider.supports_pair(accounting, foreign) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-2db103b9ba27",
                &[
                    ("v0", format!("{}", provider.id())),
                    ("v1", format!("{}", accounting)),
                    ("v2", format!("{}", foreign)),
                ],
            ));
        }
        currencies.insert(foreign.code().to_string());
    }
    Ok(PreparedProfileRateSettings {
        accounting_currency: accounting.code().to_string(),
        source_id: provider.id().to_string(),
        foreign_currencies: currencies.into_iter().collect(),
    })
}

pub async fn insert_initial_currencies(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    settings: &PreparedProfileRateSettings,
) -> Result<(), Status> {
    let accounting = CurrencyCode::from_stored_code(&settings.accounting_currency)
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
    for currency in &settings.foreign_currencies {
        let foreign = CurrencyCode::from_stored_code(currency)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let prepared = prepare_currency_source(accounting, foreign, &settings.source_id)?;
        ensure_currency_source(&mut **tx, schema_id, &prepared).await?;
        select_currency_default(&mut **tx, schema_id, foreign, prepared.source_id).await?;
    }
    Ok(())
}

pub(super) struct PreparedCurrencySource {
    accounting: CurrencyCode,
    foreign: CurrencyCode,
    source_id: &'static str,
}

pub(super) fn prepare_currency_source(
    accounting: CurrencyCode,
    foreign: CurrencyCode,
    source_id: &str,
) -> Result<PreparedCurrencySource, Status> {
    let provider = super::source(source_id).ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-156b14010470",
            &[("v0", format!("{}", source_id))],
        )
    })?;
    if accounting == foreign {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-5de5547306a9",
        ));
    }
    if !provider.supports_pair(accounting, foreign) {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-2db103b9ba27",
            &[
                ("v0", format!("{}", provider.id())),
                ("v1", format!("{}", accounting)),
                ("v2", format!("{}", foreign)),
            ],
        ));
    }
    Ok(PreparedCurrencySource {
        accounting,
        foreign,
        source_id: provider.id(),
    })
}

/// Adds a non-default source for the currency unless it is already configured.
pub(super) async fn ensure_currency_source(
    connection: &mut PgConnection,
    schema_id: i64,
    prepared: &PreparedCurrencySource,
) -> Result<(), Status> {
    sqlx::query!(
        "INSERT INTO rate_sources (schema_id, foreign_currency, source_id) VALUES ($1, $2, $3) ON CONFLICT (schema_id, foreign_currency, source_id) WHERE deleted = FALSE DO NOTHING",
        schema_id,
        prepared.foreign.code(),
        prepared.source_id,
    )
    .execute(&mut *connection)
    .await
    .map_err(configuration_error("Failed to enable currency source"))?;
    ensure_coverage_requested(
        connection,
        prepared.source_id,
        prepared.accounting.code(),
        prepared.foreign.code(),
    )
    .await
}

/// Marks a configured source as the currency default when it has none yet.
/// A different existing default is a conflict, never silently replaced.
pub(super) async fn select_currency_default(
    connection: &mut PgConnection,
    schema_id: i64,
    foreign: CurrencyCode,
    source_id: &str,
) -> Result<(), Status> {
    let current = sqlx::query_scalar!(
        "SELECT source_id FROM rate_sources WHERE schema_id = $1 AND foreign_currency = $2 AND is_default AND deleted = FALSE",
        schema_id,
        foreign.code(),
    )
    .fetch_optional(&mut *connection)
    .await
    .map_err(configuration_error("Failed to inspect default source"))?;
    match current.as_deref() {
        Some(current) if current == source_id => return Ok(()),
        Some(_) => {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-7f8eb343cac6",
                &[("v0", format!("{}", foreign))],
            ));
        }
        None => {}
    }
    let selected = sqlx::query!(
        "UPDATE rate_sources SET is_default = TRUE, row_revision = row_revision + 1 WHERE schema_id = $1 AND foreign_currency = $2 AND source_id = $3 AND deleted = FALSE",
        schema_id,
        foreign.code(),
        source_id,
    )
    .execute(connection)
    .await
    .map_err(configuration_error("Failed to select default source"))?;
    if selected.rows_affected() != 1 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-7e16af2b44af",
        ));
    }
    Ok(())
}

pub(in crate::modules::exchange_rates) async fn ensure_coverage_requested(
    connection: &mut PgConnection,
    source_id: &str,
    accounting_currency: &str,
    foreign_currency: &str,
) -> Result<(), Status> {
    sqlx::query!(
        r#"INSERT INTO exchange_rate_coverage
           (source_id, accounting_currency, foreign_currency) VALUES ($1, $2, $3)
           ON CONFLICT DO NOTHING"#,
        source_id,
        accounting_currency,
        foreign_currency,
    )
    .execute(&mut *connection)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to schedule rate coverage: {error}"))
    })?;
    request_rates(connection).await
}

/// Wakes the rate importers. PostgreSQL sends the notice only when the caller's
/// transaction commits, so an importer always sees what was asked for.
pub(super) async fn request_rates(connection: &mut PgConnection) -> Result<(), Status> {
    sqlx::query("SELECT pg_notify($1, '')")
        .bind(RATES_REQUESTED)
        .execute(connection)
        .await
        .map_err(crate::error::internal)?;
    Ok(())
}
