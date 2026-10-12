use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use super::CurrencyCode;

use super::settings_read::profile_currency;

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
        Ok(())
    }
}

pub(super) async fn load_configuration(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<ProfileRateConfiguration, Status> {
    let mut enabled_rate_sources = sqlx::query_scalar(
        "SELECT source_id
        FROM profile_enabled_rate_sources
        WHERE schema_id = $1
        ORDER BY source_id",
    )
    .bind(schema_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(configuration_error("Failed to load profile rate sources"))?;
    enabled_rate_sources.sort();
    let mut foreign_currency_sources = sqlx::query_as::<_, (String, String)>(
        "SELECT foreign_currency, source_id
        FROM profile_foreign_currency_sources
        WHERE schema_id = $1
        ORDER BY foreign_currency, source_id",
    )
    .bind(schema_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(configuration_error(
        "Failed to load foreign-currency sources",
    ))?
    .into_iter()
    .map(|row| CurrencySourceBinding {
        currency: row.0,
        source: row.1,
    })
    .collect::<Vec<_>>();
    foreign_currency_sources.sort();
    let mut foreign_currency_defaults = sqlx::query_as::<_, (String, String)>(
        r#"SELECT DISTINCT ON (foreign_currency) foreign_currency, source_id
           FROM profile_foreign_currency_source_defaults
           WHERE schema_id = $1
           ORDER BY foreign_currency, id DESC"#,
    )
    .bind(schema_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(configuration_error(
        "Failed to load foreign-currency defaults",
    ))?
    .into_iter()
    .map(|row| CurrencySourceBinding {
        currency: row.0,
        source: row.1,
    })
    .collect::<Vec<_>>();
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
    enable_source(&mut **tx, schema_id, &settings.source_id).await?;
    for currency in &settings.foreign_currencies {
        insert_currency_source(
            &mut **tx,
            schema_id,
            &settings.accounting_currency,
            currency,
            &settings.source_id,
            true,
        )
        .await?;
    }
    Ok(())
}

pub(super) async fn enable_source(
    connection: &mut PgConnection,
    schema_id: i64,
    source_id: &str,
) -> Result<(), Status> {
    super::source(source_id).ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-156b14010470",
            &[("v0", format!("{}", source_id))],
        )
    })?;
    sqlx::query(
        "INSERT INTO profile_enabled_rate_sources (schema_id, source_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
    )
    .bind(schema_id)
    .bind(source_id)
    .execute(connection)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to enable rate source: {error}")))?;
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DefaultSourcePolicy {
    SelectIfMissing,
    Replace,
    RequireSameOrMissing,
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

pub(super) async fn ensure_currency_source(
    connection: &mut PgConnection,
    schema_id: i64,
    prepared: &PreparedCurrencySource,
) -> Result<(), Status> {
    enable_source(&mut *connection, schema_id, prepared.source_id).await?;
    sqlx::query(
        "INSERT INTO profile_foreign_currency_sources (schema_id, foreign_currency, source_id) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
    ).bind(schema_id).bind(prepared.foreign.code()).bind(prepared.source_id)
        .execute(&mut *connection).await.map_err(configuration_error("Failed to enable currency source"))?;
    ensure_coverage_requested(
        connection,
        prepared.source_id,
        prepared.accounting.code(),
        prepared.foreign.code(),
    )
    .await
}

pub(super) async fn select_currency_default(
    connection: &mut PgConnection,
    schema_id: i64,
    foreign: CurrencyCode,
    source_id: &str,
    policy: DefaultSourcePolicy,
) -> Result<(), Status> {
    let current = sqlx::query_scalar::<_, String>(
        "SELECT source_id FROM profile_foreign_currency_source_defaults WHERE schema_id = $1 AND foreign_currency = $2 ORDER BY id DESC LIMIT 1",
    ).bind(schema_id).bind(foreign.code()).fetch_optional(&mut *connection).await
        .map_err(configuration_error("Failed to inspect default source"))?;
    match (policy, current.as_deref()) {
        (DefaultSourcePolicy::SelectIfMissing, Some(_)) => return Ok(()),
        (DefaultSourcePolicy::RequireSameOrMissing, Some(current)) if current == source_id => {
            return Ok(());
        }
        (DefaultSourcePolicy::RequireSameOrMissing, Some(_)) => {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-7f8eb343cac6",
                &[("v0", format!("{}", foreign))],
            ));
        }
        _ => {}
    }
    sqlx::query(
        "INSERT INTO profile_foreign_currency_source_defaults (schema_id, foreign_currency, source_id) VALUES ($1, $2, $3)",
    ).bind(schema_id).bind(foreign.code()).bind(source_id).execute(connection).await
        .map_err(configuration_error("Failed to select default source"))?;
    Ok(())
}

async fn insert_currency_source(
    connection: &mut PgConnection,
    schema_id: i64,
    accounting_currency: &str,
    foreign_currency: &str,
    source_id: &str,
    make_default: bool,
) -> Result<(), Status> {
    let accounting = CurrencyCode::from_stored_code(accounting_currency)
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
    let foreign = CurrencyCode::from_stored_code(foreign_currency)
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
    let prepared = prepare_currency_source(accounting, foreign, source_id)?;
    ensure_currency_source(&mut *connection, schema_id, &prepared).await?;
    select_currency_default(
        connection,
        schema_id,
        foreign,
        source_id,
        if make_default {
            DefaultSourcePolicy::Replace
        } else {
            DefaultSourcePolicy::SelectIfMissing
        },
    )
    .await
}

async fn ensure_coverage_requested(
    connection: &mut PgConnection,
    source_id: &str,
    accounting_currency: &str,
    foreign_currency: &str,
) -> Result<(), Status> {
    sqlx::query(
        r#"INSERT INTO exchange_rate_coverage
           (source_id, accounting_currency, foreign_currency) VALUES ($1, $2, $3)
           ON CONFLICT DO NOTHING"#,
    )
    .bind(source_id)
    .bind(accounting_currency)
    .bind(foreign_currency)
    .execute(connection)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to schedule rate coverage: {error}"))
    })?;
    Ok(())
}

pub async fn add_currency_source(
    pool: &sqlx::PgPool,
    profile_name: &str,
    currency_text: &str,
    source_id: &str,
    make_default: bool,
) -> Result<common::proto::komp_ac::exchange_rates::ProfileForeignCurrency, Status> {
    let foreign = CurrencyCode::from_user_input(currency_text)
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
    let provider = super::source(source_id).ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-156b14010470",
            &[("v0", format!("{}", source_id))],
        )
    })?;
    let mut tx = pool
        .begin()
        .await
        .map_err(|error| crate::error::internal(error.to_string()))?;
    crate::capabilities::runtime::selection::require_enabled_on(
        &mut tx,
        profile_name,
        "exchange_rates",
    )
    .await?;
    let profile = sqlx::query_as::<_, (i64, String)>(
        "SELECT id, accounting_currency FROM schemas WHERE name = $1 FOR UPDATE",
    )
    .bind(profile_name)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(error.to_string()))?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-0193c743366f",
            &[("v0", format!("{}", profile_name))],
        )
    })?;
    let accounting = CurrencyCode::from_stored_code(&profile.1)
        .map_err(|error| crate::error::internal(error.to_string()))?;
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
    insert_currency_source(
        &mut tx,
        profile.0,
        accounting.code(),
        foreign.code(),
        provider.id(),
        make_default,
    )
    .await?;
    tx.commit()
        .await
        .map_err(|error| crate::error::internal(error.to_string()))?;
    profile_currency(pool, profile_name, foreign.code()).await
}
