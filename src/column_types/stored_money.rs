use rust_decimal::Decimal;
use sqlx::encode::IsNull;
use sqlx::error::BoxDynError;
use sqlx::postgres::{PgArgumentBuffer, PgRow, PgTypeInfo};
use sqlx::{Encode, Postgres, Row, Type};
use tonic::Status;

use super::money::{IsoMoney, money_from_decimal, pad_to_currency, require_iso_currency_code};
use super::stored_decimal;

/// Money bound for storage. It encodes as NUMERIC padded to its currency's
/// decimals: `10.5` EUR is written as `10.50`. Bind money as
/// `.bind(StoredMoney(money))`, never as its raw amount.
#[derive(Clone, Copy, Debug)]
pub(crate) struct StoredMoney(pub IsoMoney);

impl StoredMoney {
    /// The padded amount, for storage paths that mix money with plain quantities.
    pub(crate) fn amount(self) -> Decimal {
        *pad_to_currency(self.0).amount()
    }
}

impl Type<Postgres> for StoredMoney {
    fn type_info() -> PgTypeInfo {
        <Decimal as Type<Postgres>>::type_info()
    }

    fn compatible(ty: &PgTypeInfo) -> bool {
        <Decimal as Type<Postgres>>::compatible(ty)
    }
}

impl<'q> Encode<'q, Postgres> for StoredMoney {
    fn encode_by_ref(&self, buffer: &mut PgArgumentBuffer) -> Result<IsNull, BoxDynError> {
        <Decimal as Encode<'q, Postgres>>::encode(self.amount(), buffer)
    }
}

/// Reads stored money without allowing numeric decoding to discard precision.
pub(crate) fn read_money(
    row: &PgRow,
    amount_column: &str,
    currency: &str,
) -> Result<IsoMoney, Status> {
    let amount = stored_decimal::read(row, amount_column).map_err(read_error)?;
    money_from_decimal(amount, currency).map_err(crate::error::internal)
}

pub(crate) fn read_money_pair(
    row: &PgRow,
    amount_column: &str,
    currency_column: &str,
) -> Result<IsoMoney, Status> {
    let currency: String = row.try_get(currency_column).map_err(read_error)?;
    read_money(row, amount_column, &currency)
}

/// Uses the stored currency and rejects a mismatch with the expected currency.
pub(crate) fn read_money_in_currency(
    row: &PgRow,
    amount_column: &str,
    currency_column: &str,
    expected_currency: &str,
) -> Result<IsoMoney, Status> {
    let money = read_money_pair(row, amount_column, currency_column)?;
    let expected = require_iso_currency_code(expected_currency).map_err(crate::error::internal)?;
    if money.currency() != expected {
        return Err(crate::error::data_loss(format!(
            "Stored money uses {}, but expected {}",
            money.currency().iso_alpha_code,
            expected.iso_alpha_code
        )));
    }
    Ok(money)
}

pub(crate) fn read_optional_money(
    row: &PgRow,
    amount_column: &str,
    currency: &str,
) -> Result<Option<IsoMoney>, Status> {
    let currency = require_iso_currency_code(currency).map_err(crate::error::internal)?;
    stored_decimal::read_optional(row, amount_column)
        .map_err(read_error)
        .map(|amount| amount.map(|amount| IsoMoney::from_decimal(amount, currency)))
}

/// Optional amount and currency must both be present or both be absent.
pub(crate) fn read_optional_money_pair(
    row: &PgRow,
    amount_column: &str,
    currency_column: &str,
) -> Result<Option<IsoMoney>, Status> {
    optional_pair(
        stored_decimal::read_optional(row, amount_column).map_err(read_error)?,
        row.try_get::<Option<String>, _>(currency_column)
            .map_err(read_error)?
            .as_deref(),
    )
}

fn optional_pair(
    amount: Option<Decimal>,
    currency: Option<&str>,
) -> Result<Option<IsoMoney>, Status> {
    match (amount, currency) {
        (None, None) => Ok(None),
        (Some(amount), Some(currency)) => money_from_decimal(amount, currency)
            .map(Some)
            .map_err(crate::error::internal),
        _ => Err(crate::error::data_loss(
            "Stored money has an incomplete amount/currency pair",
        )),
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
        let row = sqlx::query(
            r#"SELECT 12.345::numeric AS "13", 'CZK'::text AS "14", NULL::numeric AS absent"#,
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let money = read_optional_money_pair(&row, "13", "14").unwrap().unwrap();
        assert_eq!(*money.amount(), Decimal::from_str_exact("12.345").unwrap());
        assert_eq!(money.currency().iso_alpha_code, "CZK");
        assert_eq!(read_money_pair(&row, "13", "14").unwrap(), money);
        assert!(read_money_pair(&row, "absent", "14").is_err());
        assert!(read_money_pair(&row, "13", "display_alias").is_err());
        assert!(read_optional_money_pair(&row, "absent", "14").is_err());
        assert!(read_money(&row, "display_alias", "CZK").is_err());
        assert!(read_optional_money(&row, "absent", "AAA").is_err());
        assert!(
            read_optional_money(&row, "absent", "CZK")
                .unwrap()
                .is_none()
        );
    }

    #[sqlx::test(migrations = false)]
    async fn stored_money_rejects_loss_before_currency_construction(pool: sqlx::PgPool) {
        for value in [
            "792281625142643375935439503.36",
            "0.00000000000000000000000000001",
            "NaN",
        ] {
            let row = sqlx::query("SELECT $1::text::numeric AS amount")
                .bind(value)
                .fetch_one(&pool)
                .await
                .unwrap();
            assert!(read_money(&row, "amount", "EUR").is_err());
            assert!(read_optional_money(&row, "amount", "EUR").is_err());
        }
    }

    #[sqlx::test(migrations = false)]
    async fn stored_money_checks_actual_currency_without_relabeling(pool: sqlx::PgPool) {
        let row = sqlx::query(
            r#"SELECT 12.345::numeric AS "13", 'CZK'::text AS "14", 0::numeric AS zero"#,
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let money = read_money_in_currency(&row, "13", "14", "CZK").unwrap();
        assert_eq!(*money.amount(), Decimal::from_str_exact("12.345").unwrap());
        assert_eq!(money.currency().iso_alpha_code, "CZK");
        for column in ["13", "zero"] {
            let error = read_money_in_currency(&row, column, "14", "EUR").unwrap_err();
            assert_eq!(error.code(), tonic::Code::DataLoss);
        }
        assert!(read_money_in_currency(&row, "13", "display_alias", "CZK").is_err());
        assert!(read_money_in_currency(&row, "13", "14", "AAA").is_err());
    }

    #[sqlx::test(migrations = false)]
    async fn stored_money_expected_currency_does_not_mask_invalid_storage(pool: sqlx::PgPool) {
        for currency in [Some("AAA"), Some("eur"), Some(" EUR"), None] {
            let row = sqlx::query("SELECT 1::numeric AS amount, $1::text AS currency")
                .bind(currency)
                .fetch_one(&pool)
                .await
                .unwrap();
            assert!(read_money_pair(&row, "amount", "currency").is_err());
            assert!(read_money_in_currency(&row, "amount", "currency", "EUR").is_err());
        }
        let row = sqlx::query(
            "SELECT 792281625142643375935439503.36::numeric AS amount, 'EUR'::text AS currency",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(read_money_pair(&row, "amount", "currency").is_err());
        assert!(read_money_in_currency(&row, "amount", "currency", "EUR").is_err());
    }
}
