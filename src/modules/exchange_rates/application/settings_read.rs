use sqlx::PgConnection;
use tonic::Status;

use super::{CurrencyCode, ExchangeRateError};

#[derive(Debug)]
struct CoverageDate(Option<jiff_sqlx::Date>);

impl sqlx::Type<sqlx::Postgres> for CoverageDate {
    fn type_info() -> sqlx::postgres::PgTypeInfo {
        <jiff_sqlx::Date as sqlx::Type<sqlx::Postgres>>::type_info()
    }
}

impl<'r> sqlx::Decode<'r, sqlx::Postgres> for CoverageDate {
    fn decode(value: sqlx::postgres::PgValueRef<'r>) -> Result<Self, sqlx::error::BoxDynError> {
        // This settings view omits dates outside Jiff's supported range.
        Ok(Self(<jiff_sqlx::Date as sqlx::Decode<sqlx::Postgres>>::decode(value).ok()))
    }
}

pub(crate) async fn resolve_profile_source(
    connection: &mut PgConnection,
    profile_name: &str,
    accounting_currency: CurrencyCode,
    foreign_currency: CurrencyCode,
    requested_source_id: Option<&str>,
) -> Result<(String, bool), ExchangeRateError> {
    let row = sqlx::query!(
        r#"SELECT profile.id,
                  (SELECT defaults.source_id
                   FROM rate_sources defaults
                   WHERE defaults.schema_id = profile.id AND defaults.foreign_currency = $2
                     AND defaults.is_default AND defaults.deleted = FALSE) AS "default_source_id?"
           FROM schemas profile WHERE profile.name = $1"#,
        profile_name,
        foreign_currency.code(),
    )
    .fetch_optional(&mut *connection)
    .await?
    .ok_or_else(|| ExchangeRateError::UnknownProfile {
        profile: profile_name.to_string(),
    })?;
    let schema_id: i64 = row.id;
    let default_source: Option<String> = row.default_source_id;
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
    let enabled = sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM rate_sources
           WHERE schema_id = $1 AND foreign_currency = $2 AND source_id = $3 AND deleted = FALSE) AS "exists!""#,
        schema_id,
        foreign_currency.code(),
        &chosen,
    )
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
    let accounting_text = crate::catalog::repo::profiles::accounting_currency_by_name(
        &mut *connection,
        profile_name,
    )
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
            .map_err(|error| match super::service::message(&error) {
                Some((key, args)) => {
                    crate::i18n::status_args(tonic::Code::FailedPrecondition, key, &args)
                }
                None => match error {
                    ExchangeRateError::Internal(status) => status,
                    error => Status::failed_precondition(error.to_string()),
                },
            })?;
    if require_coverage {
        let complete = sqlx::query_scalar!(
            r#"SELECT EXISTS (SELECT 1 FROM exchange_rate_coverage
               WHERE source_id = $1 AND accounting_currency = $2
                 AND foreign_currency = $3 AND status = 'complete') AS "exists!""#,
            &source_id,
            accounting.code(),
            currency.code(),
        )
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

async fn profile_currencies(
    pool: &sqlx::PgPool,
    profile_name: &str,
) -> Result<Vec<common::proto::kompress::exchange_rates::ProfileForeignCurrency>, Status> {
    use common::proto::kompress::exchange_rates::{ProfileCurrencySource, ProfileForeignCurrency};
    let rows = sqlx::query!(
        r#"SELECT binding.foreign_currency, binding.source_id, coverage.status AS "status?",
                  coverage.verified_from_date AS "verified_from_date?: CoverageDate",
                  coverage.verified_through_date AS "verified_through_date?: CoverageDate",
                  (SELECT defaults.source_id FROM rate_sources defaults
                   WHERE defaults.schema_id = profile.id AND defaults.foreign_currency = binding.foreign_currency
                     AND defaults.is_default AND defaults.deleted = FALSE) AS "default_source_id?"
           FROM schemas profile
           JOIN rate_sources binding ON binding.schema_id = profile.id AND binding.deleted = FALSE
           LEFT JOIN exchange_rate_coverage coverage
             ON coverage.source_id = binding.source_id
            AND coverage.accounting_currency = profile.accounting_currency
            AND coverage.foreign_currency = binding.foreign_currency
           WHERE profile.name = $1
           ORDER BY binding.foreign_currency, binding.source_id"#,
        profile_name,
    )
    .fetch_all(pool)
    .await
    .map_err(|error| crate::error::internal(error.to_string()))?;
    let mut currencies: Vec<ProfileForeignCurrency> = Vec::new();
    for row in rows {
        let currency: String = row.foreign_currency;
        let source = ProfileCurrencySource {
            source_id: row.source_id,
            coverage_complete: row.status.as_deref() == Some("complete"),
            verified_from_date: row.verified_from_date
                .and_then(|date| date.0)
                .map(|date| date.to_jiff().to_string()),
            verified_through_date: row.verified_through_date
                .and_then(|date| date.0)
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
                default_source_id: row.default_source_id.unwrap_or_default(),
                sources: vec![source],
            });
        }
    }
    Ok(currencies)
}

pub async fn get_profile_settings(
    pool: &sqlx::PgPool,
    profile_name: &str,
) -> Result<common::proto::kompress::exchange_rates::ProfileExchangeRateSettings, Status> {
    crate::capabilities::runtime::selection::require_enabled(pool, profile_name, "exchange_rates")
        .await?;
    let accounting_currency = crate::catalog::repo::profiles::accounting_currency_by_name(
        pool,
        profile_name,
    )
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
    let enabled_source_ids = sqlx::query_scalar!(
        r#"SELECT DISTINCT binding.source_id FROM rate_sources binding
           JOIN schemas profile ON profile.id = binding.schema_id
           WHERE profile.name = $1 AND binding.deleted = FALSE ORDER BY binding.source_id"#,
        profile_name,
    )
    .fetch_all(pool)
    .await
    .map_err(|error| crate::error::internal(error.to_string()))?;
    let foreign_currencies = profile_currencies(pool, profile_name).await?;
    Ok(
        common::proto::kompress::exchange_rates::ProfileExchangeRateSettings {
            profile_name: profile_name.to_string(),
            accounting_currency,
            enabled_source_ids,
            foreign_currencies,
        },
    )
}
