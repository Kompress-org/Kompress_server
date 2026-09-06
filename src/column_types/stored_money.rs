use rust_decimal::Decimal;
use sqlx::{Row, postgres::PgRow};
use tonic::Status;

use super::money::{IsoMoney, money_from_decimal, require_iso_currency_code};
use super::stored_decimal;

/// Reads stored money without allowing numeric decoding to discard precision.
pub(crate) fn read_money(row: &PgRow, amount_column: &str, currency: &str) -> Result<IsoMoney, Status> {
    let amount = stored_decimal::read(row, amount_column).map_err(read_error)?;
    money_from_decimal(amount, currency).map_err(crate::error::internal)
}

pub(crate) fn read_optional_money(row: &PgRow, amount_column: &str, currency: &str) -> Result<Option<IsoMoney>, Status> {
    let currency = require_iso_currency_code(currency).map_err(crate::error::internal)?;
    stored_decimal::read_optional(row, amount_column).map_err(read_error)
        .map(|amount| amount.map(|amount| IsoMoney::from_decimal(amount, currency)))
}

/// Optional amount and currency must both be present or both be absent.
pub(crate) fn read_optional_money_pair(row: &PgRow, amount_column: &str, currency_column: &str) -> Result<Option<IsoMoney>, Status> {
    optional_pair(
        stored_decimal::read_optional(row, amount_column).map_err(read_error)?,
        row.try_get::<Option<String>, _>(currency_column).map_err(read_error)?.as_deref(),
    )
}

fn optional_pair(amount: Option<Decimal>, currency: Option<&str>) -> Result<Option<IsoMoney>, Status> {
    match (amount, currency) {
        (None, None) => Ok(None),
        (Some(amount), Some(currency)) => money_from_decimal(amount, currency).map(Some).map_err(crate::error::internal),
        _ => Err(Status::data_loss("Stored money has an incomplete amount/currency pair")),
    }
}

fn read_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Failed to read stored money: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stored_money_requires_a_complete_valid_currency_pair() {
        assert!(optional_pair(None, None).unwrap().is_none());
        assert!(optional_pair(Some(Decimal::ZERO), None).is_err());
        assert!(optional_pair(None, Some("EUR")).is_err());
        for currency in ["", "eur", " EUR", "AAA"] {
            assert!(optional_pair(Some(Decimal::ZERO), Some(currency)).is_err());
        }
        let amount = Decimal::from_str_exact("0.0000000000000000000000000001").unwrap();
        let money = optional_pair(Some(amount), Some("CZK")).unwrap().unwrap();
        assert_eq!(*money.amount(), amount);
        assert_eq!(money.currency().iso_alpha_code, "CZK");
    }

    #[sqlx::test(migrations = false)]
    async fn stored_money_reads_physical_columns_without_rounding(pool: sqlx::PgPool) {
        let row = sqlx::query(r#"SELECT 12.345::numeric AS "13", 'CZK'::text AS "14", NULL::numeric AS absent"#)
            .fetch_one(&pool).await.unwrap();
        let money = read_optional_money_pair(&row, "13", "14").unwrap().unwrap();
        assert_eq!(*money.amount(), Decimal::from_str_exact("12.345").unwrap());
        assert_eq!(money.currency().iso_alpha_code, "CZK");
        assert!(read_optional_money_pair(&row, "absent", "14").is_err());
        assert!(read_money(&row, "display_alias", "CZK").is_err());
        assert!(read_optional_money(&row, "absent", "AAA").is_err());
        assert!(read_optional_money(&row, "absent", "CZK").unwrap().is_none());
    }

    #[sqlx::test(migrations = false)]
    async fn stored_money_rejects_loss_before_currency_construction(pool: sqlx::PgPool) {
        for value in ["792281625142643375935439503.36", "0.00000000000000000000000000001", "NaN"] {
            let row = sqlx::query("SELECT $1::text::numeric AS amount")
                .bind(value).fetch_one(&pool).await.unwrap();
            assert!(read_money(&row, "amount", "EUR").is_err());
            assert!(read_optional_money(&row, "amount", "EUR").is_err());
        }
    }
}
