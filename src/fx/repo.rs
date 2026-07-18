use std::collections::HashSet;

use rust_decimal::Decimal;
use rusty_money::iso;
use sqlx::{PgConnection, PgPool, Row};

use super::{FxError, FxRateSet, currency};

pub async fn required_money_currencies(
    pool: &PgPool,
) -> Result<HashSet<&'static iso::Currency>, FxError> {
    let codes = sqlx::query_scalar::<_, String>(
        r#"SELECT DISTINCT UPPER(required.currency)
           FROM (
               SELECT definition.base_currency AS currency
               FROM table_definitions definition
               JOIN table_definition_columns column_definition
                 ON column_definition.table_definition_id = definition.id
               WHERE definition.deleted = FALSE
                 AND definition.base_currency IS NOT NULL
                 AND LOWER(column_definition.field_type) = 'money'
               UNION ALL
               SELECT dependency.from_currency
               FROM script_fx_dependencies dependency
               UNION ALL
               SELECT dependency.to_currency
               FROM script_fx_dependencies dependency
           ) required
           ORDER BY UPPER(required.currency)"#,
    )
    .fetch_all(pool)
    .await
    .map_err(|error| FxError::Database(error.to_string()))?;

    codes
        .into_iter()
        .map(|code| currency(&code))
        .collect::<Result<HashSet<_>, _>>()
}

pub(crate) async fn load_rate_set(
    connection: &mut PgConnection,
    source: &str,
    as_of: Option<chrono::NaiveDate>,
) -> Result<FxRateSet, FxError> {
    let row = sqlx::query(
        r#"SELECT id, source, base_currency, effective_date, revision,
                  published_at, fetched_at
           FROM fx_rate_sets
           WHERE source = $1
             AND ($2::DATE IS NULL OR effective_date <= $2)
           ORDER BY effective_date DESC, revision DESC
           LIMIT 1"#,
    )
    .bind(source)
    .bind(as_of)
    .fetch_optional(connection)
    .await
    .map_err(|error| FxError::Database(error.to_string()))?
    .ok_or_else(|| FxError::RateSetUnavailable {
        provider: source.to_string(),
        date: as_of
            .map(|date| format!(" on or before {}", date))
            .unwrap_or_default(),
    })?;

    let base_currency: String = row
        .try_get("base_currency")
        .map_err(|error| FxError::Database(error.to_string()))?;
    Ok(FxRateSet {
        id: row
            .try_get("id")
            .map_err(|error| FxError::Database(error.to_string()))?,
        source: row
            .try_get("source")
            .map_err(|error| FxError::Database(error.to_string()))?,
        base_currency: currency(&base_currency)?,
        effective_date: row
            .try_get("effective_date")
            .map_err(|error| FxError::Database(error.to_string()))?,
        revision: row
            .try_get("revision")
            .map_err(|error| FxError::Database(error.to_string()))?,
        published_at: row
            .try_get("published_at")
            .map_err(|error| FxError::Database(error.to_string()))?,
        fetched_at: row
            .try_get("fetched_at")
            .map_err(|error| FxError::Database(error.to_string()))?,
    })
}

pub(crate) async fn load_quote(
    connection: &mut PgConnection,
    rate_set: &FxRateSet,
    quote_currency: &'static iso::Currency,
) -> Result<Decimal, FxError> {
    if quote_currency == rate_set.base_currency {
        return Ok(Decimal::ONE);
    }

    let value = sqlx::query_scalar::<_, Decimal>(
        "SELECT units_per_base FROM fx_quotes WHERE rate_set_id = $1 AND currency = $2",
    )
    .bind(rate_set.id)
    .bind(quote_currency.iso_alpha_code)
    .fetch_optional(connection)
    .await
    .map_err(|error| FxError::Database(error.to_string()))?
    .ok_or_else(|| FxError::QuoteUnavailable {
        rate_set_id: rate_set.id,
        currency: quote_currency.iso_alpha_code.to_string(),
    })?;

    if value <= Decimal::ZERO {
        return Err(FxError::InvalidQuote {
            currency: quote_currency.iso_alpha_code.to_string(),
        });
    }
    Ok(value)
}
