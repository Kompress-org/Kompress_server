use chrono::NaiveDate;
use rust_decimal::Decimal;
use sqlx::{PgPool, Row};

use crate::accounting::CUSTOM_EXCHANGE_RATES_TABLE_NAME;

use super::{EcbCurrency, EcbError};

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
    pub rate_date: NaiveDate,
    pub currency: EcbCurrency,
    pub units_per_eur: Decimal,
    pub note: String,
}

/// The profile's hand-entered rate for exactly `rate_date`, if it has one.
///
/// There is deliberately no search backwards: a rate entered for Friday is found by
/// Monday's accounting cases because Friday *is* the publication date they are entitled
/// to, not because it is the nearest one. A profile that wants Tuesday's cases converted
/// by hand enters a Monday row.
///
/// A profile without the table at all simply has no custom rates, which is why a missing
/// definition is `Ok(None)` rather than an error.
pub async fn custom_rate_on(
    pool: &PgPool,
    profile_name: &str,
    currency: EcbCurrency,
    rate_date: NaiveDate,
) -> Result<Option<CustomRateObservation>, EcbError> {
    if currency.is_eur() {
        return Ok(None);
    }
    let Some(table_definition_id) = custom_rate_definition_id(pool, profile_name).await? else {
        return Ok(None);
    };

    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT id, row_revision, units_per_eur, note
           FROM {}.{}
           WHERE rate_date = $1 AND currency = $2 AND deleted = FALSE"#,
        quote_identifier(profile_name),
        quote_identifier(CUSTOM_EXCHANGE_RATES_TABLE_NAME),
    )))
    .bind(rate_date)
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

async fn custom_rate_definition_id(
    pool: &PgPool,
    profile_name: &str,
) -> Result<Option<i64>, EcbError> {
    sqlx::query_scalar::<_, i64>(
        r#"SELECT definition.id
           FROM table_definitions definition
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = $1
             AND definition.table_name = $2
             AND definition.table_kind = 'system'
             AND definition.deleted = FALSE"#,
    )
    .bind(profile_name)
    .bind(CUSTOM_EXCHANGE_RATES_TABLE_NAME)
    .fetch_optional(pool)
    .await
    .map_err(EcbError::from)
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}
