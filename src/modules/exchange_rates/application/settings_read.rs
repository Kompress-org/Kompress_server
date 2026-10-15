use sqlx::PgConnection;
use sqlx::Row;
use tonic::Status;

use super::{CurrencyCode, ExchangeRateError};

pub(crate) async fn resolve_profile_source(
    connection: &mut PgConnection,
    profile_name: &str,
    accounting_currency: CurrencyCode,
    foreign_currency: CurrencyCode,
    requested_source_id: Option<&str>,
) -> Result<(String, bool), ExchangeRateError> {
    let row = sqlx::query(
        r#"SELECT profile.id,
                  (SELECT defaults.source_id
                   FROM profile_foreign_currency_source_defaults defaults
                   WHERE defaults.schema_id = profile.id AND defaults.foreign_currency = $2
                   ORDER BY defaults.id DESC LIMIT 1) AS default_source_id
           FROM schemas profile WHERE profile.name = $1"#,
    )
    .bind(profile_name)
    .bind(foreign_currency.code())
    .fetch_optional(&mut *connection)
    .await?
    .ok_or_else(|| ExchangeRateError::UnknownProfile {
        profile: profile_name.to_string(),
    })?;
    let schema_id: i64 = row.try_get("id")?;
    let default_source: Option<String> = row.try_get("default_source_id")?;
    let chosen = requested_source_id
        .map(str::to_string)
        .or_else(|| default_source.clone())
        .ok_or_else(|| {
            ExchangeRateError::InvalidRateSelection(crate::i18n::text_args(
                "server-final-21ae72020b78",
                &[
                    ("v0", format!("{}", foreign_currency)),
                    ("v1", format!("{}", profile_name)),
                ],
            ))
        })?;
    let enabled = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (SELECT 1 FROM profile_foreign_currency_sources
           WHERE schema_id = $1 AND foreign_currency = $2 AND source_id = $3)"#,
    )
    .bind(schema_id)
    .bind(foreign_currency.code())
    .bind(&chosen)
    .fetch_one(&mut *connection)
    .await?;
    if !enabled {
        return Err(ExchangeRateError::InvalidRateSelection(
            crate::i18n::text_args(
                "server-final-d311cf6f0729",
                &[
                    ("v0", format!("{}", chosen)),
                    ("v1", format!("{}", foreign_currency)),
                    ("v2", format!("{}", profile_name)),
                ],
            ),
        ));
    }
    let provider = super::source(&chosen).ok_or_else(|| {
        ExchangeRateError::InvalidConfiguration(crate::i18n::text_args(
            "server-extra-2125b29ea6b5",
            &[("v0", format!("{}", chosen))],
        ))
    })?;
    if !provider.supports_pair(accounting_currency, foreign_currency) {
        return Err(ExchangeRateError::InvalidConfiguration(
            crate::i18n::text_args(
                "server-extra-412fc6913c13",
                &[
                    ("v0", format!("{}", chosen)),
                    ("v1", format!("{}", accounting_currency)),
                    ("v2", format!("{}", foreign_currency)),
                ],
            ),
        ));
    }
    Ok((
        chosen.clone(),
        default_source.as_deref() != Some(chosen.as_str()),
    ))
}

pub async fn require_enabled_currency(
    connection: &mut PgConnection,
    profile_name: &str,
    currency: CurrencyCode,
    require_coverage: bool,
) -> Result<(), Status> {
    let accounting_text = sqlx::query_scalar::<_, Option<String>>(
        "SELECT accounting_currency FROM schemas WHERE name = $1",
    )
    .bind(profile_name)
    .fetch_optional(&mut *connection)
    .await
    .map_err(|error| crate::error::internal(error.to_string()))?
    .flatten()
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-0193c743366f",
            &[("v0", format!("{}", profile_name))],
        )
    })?;
    let accounting = CurrencyCode::from_stored_code(&accounting_text)
        .map_err(|error| crate::error::internal(error.to_string()))?;
    if accounting == currency {
        return Ok(());
    }
    let (source_id, _) =
        resolve_profile_source(&mut *connection, profile_name, accounting, currency, None)
            .await
            .map_err(|error| Status::failed_precondition(error.to_string()))?;
    if require_coverage {
        let complete = sqlx::query_scalar::<_, bool>(
            r#"SELECT EXISTS (SELECT 1 FROM exchange_rate_coverage
               WHERE source_id = $1 AND accounting_currency = $2
                 AND foreign_currency = $3 AND status = 'complete')"#,
        )
        .bind(&source_id)
        .bind(accounting.code())
        .bind(currency.code())
        .fetch_one(connection)
        .await
        .map_err(|error| crate::error::internal(error.to_string()))?;
        if !complete {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-2b6efad87c0f",
                &[
                    ("v0", format!("{}", currency)),
                    ("v1", format!("{}", source_id)),
                ],
            ));
        }
    }
    Ok(())
}

pub(super) async fn profile_currency(
    pool: &sqlx::PgPool,
    profile_name: &str,
    currency: &str,
) -> Result<common::proto::komp_ac::exchange_rates::ProfileForeignCurrency, Status> {
    Ok(profile_currencies(pool, profile_name, Some(currency))
        .await?
        .into_iter()
        .next()
        .unwrap_or_else(
            || common::proto::komp_ac::exchange_rates::ProfileForeignCurrency {
                currency: currency.to_string(),
                default_source_id: String::new(),
                sources: Vec::new(),
            },
        ))
}

async fn profile_currencies(
    pool: &sqlx::PgPool,
    profile_name: &str,
    currency: Option<&str>,
) -> Result<Vec<common::proto::komp_ac::exchange_rates::ProfileForeignCurrency>, Status> {
    use common::proto::komp_ac::exchange_rates::{ProfileCurrencySource, ProfileForeignCurrency};
    let rows = sqlx::query(
        r#"SELECT binding.foreign_currency, binding.source_id, coverage.status, coverage.verified_from_date,
                  coverage.verified_through_date,
                  (SELECT defaults.source_id FROM profile_foreign_currency_source_defaults defaults
                   WHERE defaults.schema_id = profile.id AND defaults.foreign_currency = binding.foreign_currency
                   ORDER BY defaults.id DESC LIMIT 1) AS default_source_id
           FROM schemas profile
           JOIN profile_foreign_currency_sources binding ON binding.schema_id = profile.id
           LEFT JOIN exchange_rate_coverage coverage
             ON coverage.source_id = binding.source_id
            AND coverage.accounting_currency = profile.accounting_currency
            AND coverage.foreign_currency = binding.foreign_currency
           WHERE profile.name = $1 AND ($2::TEXT IS NULL OR binding.foreign_currency = $2)
           ORDER BY binding.foreign_currency, binding.source_id"#,
    )
    .bind(profile_name)
    .bind(currency)
    .fetch_all(pool)
    .await
    .map_err(|error| crate::error::internal(error.to_string()))?;
    let mut currencies: Vec<ProfileForeignCurrency> = Vec::new();
    for row in rows {
        let currency: String = row
            .try_get("foreign_currency")
            .map_err(|error| crate::error::internal(error.to_string()))?;
        let source = ProfileCurrencySource {
            source_id: row.try_get("source_id").unwrap_or_default(),
            coverage_complete: row
                .try_get::<Option<String>, _>("status")
                .ok()
                .flatten()
                .as_deref()
                == Some("complete"),
            verified_from_date: row
                .try_get::<Option<jiff_sqlx::Date>, _>("verified_from_date")
                .ok()
                .flatten()
                .map(|date| date.to_jiff().to_string()),
            verified_through_date: row
                .try_get::<Option<jiff_sqlx::Date>, _>("verified_through_date")
                .ok()
                .flatten()
                .map(|date| date.to_jiff().to_string()),
        };
        if let Some(previous) = currencies
            .last_mut()
            .filter(|previous| previous.currency == currency)
        {
            previous.sources.push(source);
        } else {
            currencies.push(ProfileForeignCurrency {
                currency,
                default_source_id: row
                    .try_get::<Option<String>, _>("default_source_id")
                    .ok()
                    .flatten()
                    .unwrap_or_default(),
                sources: vec![source],
            });
        }
    }
    Ok(currencies)
}

pub async fn get_profile_settings(
    pool: &sqlx::PgPool,
    profile_name: &str,
) -> Result<common::proto::komp_ac::exchange_rates::ProfileExchangeRateSettings, Status> {
    crate::capabilities::runtime::selection::require_enabled(pool, profile_name, "exchange_rates")
        .await?;
    let accounting_currency = sqlx::query_scalar::<_, Option<String>>(
        "SELECT accounting_currency FROM schemas WHERE name = $1",
    )
    .bind(profile_name)
    .fetch_optional(pool)
    .await
    .map_err(|error| crate::error::internal(error.to_string()))?
    .flatten()
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-0193c743366f",
            &[("v0", format!("{}", profile_name))],
        )
    })?;
    let enabled_source_ids = sqlx::query_scalar::<_, String>(
        r#"SELECT source_id FROM profile_enabled_rate_sources enabled
           JOIN schemas profile ON profile.id = enabled.schema_id
           WHERE profile.name = $1 ORDER BY source_id"#,
    )
    .bind(profile_name)
    .fetch_all(pool)
    .await
    .map_err(|error| crate::error::internal(error.to_string()))?;
    let foreign_currencies = profile_currencies(pool, profile_name, None).await?;
    Ok(
        common::proto::komp_ac::exchange_rates::ProfileExchangeRateSettings {
            profile_name: profile_name.to_string(),
            accounting_currency,
            enabled_source_ids,
            foreign_currencies,
        },
    )
}
