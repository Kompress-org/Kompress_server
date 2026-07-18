use chrono::NaiveDate;
use rust_decimal::Decimal;
use rusty_money::iso;
use sqlx::{PgConnection, PgPool};

use super::{FxError, FxRateComponent, ResolvedFxRate, load_quote, load_rate_set};

pub async fn resolve_rate(
    pool: &PgPool,
    source: &str,
    as_of: Option<NaiveDate>,
    from: &'static iso::Currency,
    to: &'static iso::Currency,
) -> Result<ResolvedFxRate, FxError> {
    let mut connection = pool
        .acquire()
        .await
        .map_err(|error| FxError::Database(error.to_string()))?;
    resolve_rate_with_connection(&mut connection, source, as_of, from, to).await
}

pub async fn resolve_rate_with_connection(
    connection: &mut PgConnection,
    source: &str,
    as_of: Option<NaiveDate>,
    from: &'static iso::Currency,
    to: &'static iso::Currency,
) -> Result<ResolvedFxRate, FxError> {
    let rate_set = load_rate_set(connection, source, as_of).await?;
    let from_quote = load_quote(connection, &rate_set, from).await?;
    let to_quote = load_quote(connection, &rate_set, to).await?;
    let rate = if from == to {
        Decimal::ONE
    } else {
        to_quote
            .checked_div(from_quote)
            .ok_or_else(|| FxError::RateOverflow {
                from: from.iso_alpha_code.to_string(),
                to: to.iso_alpha_code.to_string(),
            })?
    };
    let mut components = Vec::new();
    components.push(FxRateComponent {
        currency: from,
        units_per_base: from_quote,
    });
    if to != from {
        components.push(FxRateComponent {
            currency: to,
            units_per_base: to_quote,
        });
    }

    Ok(ResolvedFxRate {
        from,
        to,
        rate,
        effective_date: rate_set.effective_date,
        source: rate_set.source,
        rate_set_id: rate_set.id,
        revision: rate_set.revision,
        base_currency: rate_set.base_currency,
        components,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn cross_rate_uses_target_quote_over_source_quote() {
        let usd = Decimal::new(108, 2);
        let czk = Decimal::new(2510, 2);
        assert_eq!(czk.checked_div(usd).map(|rate| rate.round_dp(6)), Some(dec!(23.240741)));
    }
}
