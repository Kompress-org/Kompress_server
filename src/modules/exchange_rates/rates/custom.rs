use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use sqlx::PgConnection;
use sqlx::Row;

use super::{
    ConversionRate, CurrencyCode, DirectConversion, DirectConversionContext, DirectQuote,
    ExchangeRateError, source,
};
use crate::column_types::money::IsoMoney;

pub const CUSTOM_EXCHANGE_RATES_TABLE_NAME: &str = "custom_exchange_rates";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CustomRateObservation {
    pub table_definition_id: i64,
    pub record_id: i64,
    pub row_revision: i64,
    pub rate_date: Date,
    pub quote: DirectQuote,
    pub note: String,
}

pub(crate) async fn convert_with_custom_rate_on_connection(
    connection: &mut PgConnection,
    profile_name: &str,
    source_id: &str,
    accounting_currency: CurrencyCode,
    original_money: IsoMoney,
    context: DirectConversionContext,
) -> Result<DirectConversion, ExchangeRateError> {
    let foreign_currency = CurrencyCode::from_iso(original_money.currency());
    let provider = source(source_id).ok_or_else(|| {
        ExchangeRateError::InvalidRateSelection(crate::i18n::text_args(
            "server-final-e5c35f56fff1",
            &[("v0", format!("{}", source_id))],
        ))
    })?;
    let rate_date = provider.required_rate_date(context)?;
    let custom = custom_rate_on_connection(
        connection,
        profile_name,
        accounting_currency,
        foreign_currency,
        rate_date,
    )
    .await?
    .ok_or_else(|| ExchangeRateError::CustomRateNotEntered {
        currency: foreign_currency.code().to_string(),
        date: rate_date,
    })?;
    let accounting_money = custom.quote.convert(original_money)?;
    Ok(DirectConversion {
        original_money,
        accounting_money,
        rounding: common::proto::komp_ac::table_definition::MoneyRounding::None,
        context,
        rate: ConversionRate::SavedCustom(custom),
        selection_reason: String::new(),
        source_id: source_id.to_string(),
    })
}

async fn custom_rate_on_connection(
    connection: &mut PgConnection,
    profile_name: &str,
    accounting_currency: CurrencyCode,
    foreign_currency: CurrencyCode,
    rate_date: Date,
) -> Result<Option<CustomRateObservation>, ExchangeRateError> {
    let definition_id = definition_id(connection, profile_name).await?;
    let source = crate::catalog::shared::table_source::load(&mut *connection, definition_id)
        .await
        .map_err(ExchangeRateError::Internal)?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT id, row_revision, accounting_units, foreign_units, COALESCE(note, '') AS note
           FROM {} rates WHERE rate_date = $1 AND accounting_currency = $2
             AND foreign_currency = $3 AND deleted = FALSE"#,
        source.read_sql(),
    )))
    .bind(rate_date.to_sqlx())
    .bind(accounting_currency.code())
    .bind(foreign_currency.code())
    .fetch_optional(connection)
    .await?;
    let Some(row) = row else { return Ok(None) };
    let quote = DirectQuote::new(
        accounting_currency,
        crate::column_types::stored_decimal::read(&row, "accounting_units")?,
        foreign_currency,
        crate::column_types::stored_decimal::read(&row, "foreign_units")?,
    )?;
    Ok(Some(CustomRateObservation {
        table_definition_id: definition_id,
        record_id: row.try_get("id")?,
        row_revision: row.try_get("row_revision")?,
        rate_date,
        quote,
        note: row.try_get("note")?,
    }))
}

async fn definition_id(
    connection: &mut PgConnection,
    profile_name: &str,
) -> Result<i64, ExchangeRateError> {
    let schema_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(profile_name)
        .fetch_optional(&mut *connection)
        .await?
        .ok_or_else(|| ExchangeRateError::UnknownProfile {
            profile: profile_name.to_string(),
        })?;
    sqlx::query_scalar::<_, i64>(
        r#"SELECT id FROM table_definitions WHERE schema_id = $1
        AND table_name = $2 AND deleted = FALSE"#,
    )
    .bind(schema_id)
    .bind(CUSTOM_EXCHANGE_RATES_TABLE_NAME)
    .fetch_optional(connection)
    .await?
    .ok_or_else(|| ExchangeRateError::CustomRateTableMissing {
        profile: profile_name.to_string(),
    })
}
