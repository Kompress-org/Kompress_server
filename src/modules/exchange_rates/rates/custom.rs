use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use sqlx::PgConnection;
use sqlx::Row;

use super::{
    ConversionRate, CurrencyCode, DirectConversion, DirectConversionContext, DirectQuote,
    ExchangeRateError, source,
};
use crate::column_types::money::IsoMoney;

pub const CUSTOM_EXCHANGE_RATES_TABLE_NAME: &str = "custom_rates";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CustomRateObservation {
    pub table_definition_id: i64,
    pub record_id: i64,
    pub row_revision: i64,
    pub version: i64,
    pub rate_date: Date,
    pub quote: DirectQuote,
    pub note: String,
}

pub(crate) async fn convert_with_custom_rate_on_connection(
    connection: &mut PgConnection,
    profile_name: &str,
    source_id: &str,
    accounting_currency: CurrencyCode,
    foreign_currency: CurrencyCode,
    original_money: IsoMoney,
    context: DirectConversionContext,
) -> Result<DirectConversion, ExchangeRateError> {
    let custom = resolve_custom_on_connection(
        connection, profile_name, source_id, accounting_currency, foreign_currency, context,
    ).await?;
    let converted_money = custom.quote.convert(original_money)?;
    Ok(DirectConversion {
        original_money,
        converted_money,
        context,
        rate: ConversionRate::SavedCustom(custom),
        selection_reason: String::new(),
        source_id: source_id.to_string(),
    })
}

pub(crate) async fn resolve_custom_on_connection(
    connection: &mut PgConnection,
    profile_name: &str,
    source_id: &str,
    accounting_currency: CurrencyCode,
    foreign_currency: CurrencyCode,
    context: DirectConversionContext,
) -> Result<CustomRateObservation, ExchangeRateError> {
    let rate_date = match context {
        DirectConversionContext::SpecificPublicationDate { publication_date, .. } => publication_date,
        _ => source(source_id).ok_or_else(|| {
            ExchangeRateError::InvalidRateSelection(crate::i18n::text_args(
                "server-final-e5c35f56fff1",
                &[("v0", source_id.to_string())],
            ))
        })?.required_rate_date(context)?,
    };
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
    Ok(custom)
}

pub(crate) async fn custom_rate_on_connection(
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
        r#"SELECT id, row_revision, version, accounting_units, foreign_units, COALESCE(note, '') AS note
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
        version: row.try_get("version")?,
        rate_date,
        quote,
        note: row.try_get::<Option<String>, _>("note")?.unwrap_or_default(),
    }))
}

async fn definition_id(
    connection: &mut PgConnection,
    profile_name: &str,
) -> Result<i64, ExchangeRateError> {
    let schema_id = crate::catalog::repo::profiles::id_by_name(&mut *connection, profile_name)
        .await?
        .ok_or_else(|| ExchangeRateError::UnknownProfile {
            profile: profile_name.to_string(),
        })?;
    crate::catalog::repo::tables::id_in_schema(connection, schema_id, CUSTOM_EXCHANGE_RATES_TABLE_NAME)
        .await?
        .ok_or_else(|| ExchangeRateError::CustomRateTableMissing {
            profile: profile_name.to_string(),
        })
}

pub(crate) async fn rate_by_id(
    connection: &mut PgConnection,
    profile_name: &str,
    record_id: i64,
    version: Option<i64>,
) -> Result<Option<CustomRateObservation>, ExchangeRateError> {
    let definition_id = definition_id(connection, profile_name).await?;
    let source = crate::catalog::shared::table_source::load(&mut *connection, definition_id)
        .await.map_err(ExchangeRateError::Internal)?;
    let fields = ["id", "row_revision", "version", "rate_date", "accounting_currency", "accounting_units", "foreign_currency", "foreign_units", "note"]
        .iter().map(|field| format!("CASE WHEN $2::BIGINT IS NULL OR rates.version = $2 THEN rates.{field} ELSE saved_row.{field} END AS {field}"))
        .collect::<Vec<_>>().join(", ");
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {fields} FROM {} rates
         LEFT JOIN table_row_versions saved_snapshot ON saved_snapshot.table_definition_id = $3
           AND saved_snapshot.source_row_id = rates.id AND saved_snapshot.version_number = $2
         LEFT JOIN LATERAL jsonb_populate_record(NULL::{}, saved_snapshot.snapshot) saved_row ON saved_snapshot.id IS NOT NULL
         WHERE rates.id = $1 AND ($2::BIGINT IS NULL OR rates.version = $2 OR saved_snapshot.id IS NOT NULL)
           AND NOT CASE WHEN $2::BIGINT IS NULL OR rates.version = $2 THEN rates.deleted ELSE saved_row.deleted END",
        source.read_sql(), source.physical_relation(),
    )))
    .bind(record_id).bind(version).bind(definition_id).fetch_optional(connection).await?;
    let Some(row) = row else { return Ok(None) };
    Ok(Some(CustomRateObservation {
        table_definition_id: definition_id,
        record_id,
        row_revision: row.try_get("row_revision")?,
        version: row.try_get("version")?,
        rate_date: row.try_get::<jiff_sqlx::Date, _>("rate_date")?.to_jiff(),
        quote: DirectQuote::new(
            CurrencyCode::from_stored_code(row.try_get::<String, _>("accounting_currency")?.as_str())?,
            crate::column_types::stored_decimal::read(&row, "accounting_units")?,
            CurrencyCode::from_stored_code(row.try_get::<String, _>("foreign_currency")?.as_str())?,
            crate::column_types::stored_decimal::read(&row, "foreign_units")?,
        )?,
        note: row.try_get::<Option<String>, _>("note")?.unwrap_or_default(),
    }))
}
