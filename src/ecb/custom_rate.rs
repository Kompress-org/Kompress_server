use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use sqlx::{PgPool, Row};

use crate::accounting::CUSTOM_EXCHANGE_RATES_TABLE_NAME;

use super::{
    ConversionRate, EcbConversionContext, EcbCurrency, EcbError, EurConversion,
    convert_foreign_money_to_eur, required_publication_date,
};

pub const CUSTOM_DETERMINATION_METHOD: &str = "custom_rate";

/// A rate a user entered by hand for one publication date, standing in for the ECB
/// observation of that same date.
///
/// The row it came from stays editable, so everything a conversion depends on is copied
/// out here and, from here, into immutable evidence. The identifiers are kept only so an
/// auditor can find the row that was consulted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CustomRateObservation {
    pub table_definition_id: i64,
    pub record_id: i64,
    pub row_revision: i64,
    pub rate_date: Date,
    pub currency: EcbCurrency,
    pub units_per_eur: Decimal,
    pub note: String,
}

/// Convert with a custom rate explicitly entered for the profile.
///
/// This path never consults ECB coverage. It also never falls back to ECB: callers that
/// request a custom rate must have entered one for the required publication date.
pub async fn convert_to_eur_with_custom_rate(
    pool: &PgPool,
    profile_name: &str,
    original_money: crate::shared::money::IsoMoney,
    context: EcbConversionContext,
) -> Result<EurConversion, EcbError> {
    let currency = EcbCurrency::from_iso(original_money.currency());
    if currency.is_eur() {
        return Ok(EurConversion {
            original_money,
            eur_money: original_money,
            context,
            rate: ConversionRate::AlreadyEur,
        });
    }

    let rate_date = required_publication_date(context)?;
    let custom = custom_rate_on(pool, profile_name, currency, rate_date)
        .await?
        .ok_or_else(|| EcbError::CustomRateNotEntered {
            currency: currency.code().to_string(),
            date: rate_date,
        })?;
    let eur_money = convert_foreign_money_to_eur(original_money, custom.units_per_eur)?;

    Ok(EurConversion {
        original_money,
        eur_money,
        context,
        rate: ConversionRate::Custom(custom),
    })
}

/// The profile's hand-entered rate for exactly `rate_date`, if it has one.
///
/// There is deliberately no search backwards: a rate entered for Friday is found by
/// Monday's accounting cases because Friday *is* the publication date they are entitled
/// to, not because it is the nearest one. A profile that wants Tuesday's cases converted
/// by hand enters a Monday row.
///
/// `Ok(None)` means the profile is configured to hold custom rates but has not entered
/// one for this date and currency. An unknown profile or a missing rate table is a
/// configuration fault.
pub async fn custom_rate_on(
    pool: &PgPool,
    profile_name: &str,
    currency: EcbCurrency,
    rate_date: Date,
) -> Result<Option<CustomRateObservation>, EcbError> {
    let table_definition_id = custom_rate_definition_id(pool, profile_name).await?;

    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT id, row_revision, units_per_eur, note
           FROM {}.{}
           WHERE rate_date = $1 AND currency = $2 AND deleted = FALSE"#,
        quote_identifier(profile_name),
        quote_identifier(CUSTOM_EXCHANGE_RATES_TABLE_NAME),
    )))
    .bind(rate_date.to_sqlx())
    .bind(currency.code())
    .fetch_optional(pool)
    .await?;

    let Some(row) = row else { return Ok(None) };
    let units_per_eur = row.try_get::<Decimal, _>("units_per_eur")?;
    if units_per_eur <= Decimal::ZERO {
        return Err(EcbError::InvalidCustomRate {
            currency: currency.code().to_string(),
            date: rate_date,
            reason: "rate must be greater than zero".to_string(),
        });
    }

    Ok(Some(CustomRateObservation {
        table_definition_id,
        record_id: row.try_get("id")?,
        row_revision: row.try_get("row_revision")?,
        rate_date,
        currency,
        units_per_eur,
        note: row.try_get("note")?,
    }))
}

/// Resolve the profile's rate table, distinguishing "no such profile" from "profile is
/// not set up to hold rates" so the caller can say which one went wrong.
async fn custom_rate_definition_id(pool: &PgPool, profile_name: &str) -> Result<i64, EcbError> {
    let schema_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(profile_name)
        .fetch_optional(pool)
        .await?
        .ok_or_else(|| EcbError::UnknownProfile {
            profile: profile_name.to_string(),
        })?;

    sqlx::query_scalar::<_, i64>(
        r#"SELECT id
           FROM table_definitions
           WHERE schema_id = $1
             AND table_name = $2
             AND table_kind = 'system'
             AND deleted = FALSE"#,
    )
    .bind(schema_id)
    .bind(CUSTOM_EXCHANGE_RATES_TABLE_NAME)
    .fetch_optional(pool)
    .await?
    .ok_or_else(|| EcbError::CustomRateTableMissing {
        profile: profile_name.to_string(),
    })
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}
