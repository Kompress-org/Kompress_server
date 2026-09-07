use jiff_sqlx::ToSqlx;
use sqlx::{PgConnection, PgPool, Postgres, Row, Transaction};
use uuid::Uuid;

use super::{ConversionRate, DirectConversion, ExchangeRateError, PostedValueReference, source};

pub async fn save_conversion_evidence(
    pool: &PgPool,
    posted: &PostedValueReference,
    conversion: &DirectConversion,
    actor: Uuid,
) -> Result<i64, ExchangeRateError> {
    let mut connection = pool.acquire().await?;
    save_on_connection(&mut connection, posted, conversion, actor).await
}
pub async fn save_conversion_evidence_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    posted: &PostedValueReference,
    conversion: &DirectConversion,
    actor: Uuid,
) -> Result<i64, ExchangeRateError> {
    save_on_connection(&mut **tx, posted, conversion, actor).await
}

async fn save_on_connection(
    connection: &mut PgConnection,
    posted: &PostedValueReference,
    conversion: &DirectConversion,
    actor: Uuid,
) -> Result<i64, ExchangeRateError> {
    if posted.record_id <= 0
        || posted.row_revision <= 0
        || posted.column_physical_name.trim().is_empty()
    {
        return Err(ExchangeRateError::InvalidEvidence(
            "posted-value reference is invalid".into(),
        ));
    }
    let column_holds_money = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
        SELECT 1 FROM table_definition_columns column_definition
        JOIN table_definitions definition ON definition.id = column_definition.table_definition_id
        WHERE definition.id = $1 AND definition.deleted = FALSE
          AND column_definition.physical_name = $2
          AND (LOWER(column_definition.field_type) = 'money'
            OR (definition.table_kind = 'system' AND definition.table_name = 'journal_lines'
                AND column_definition.physical_name = 'amount')))"#,
    )
    .bind(posted.table_definition_id)
    .bind(&posted.column_physical_name)
    .fetch_one(&mut *connection)
    .await?;
    if !column_holds_money {
        return Err(ExchangeRateError::InvalidEvidence(
            "evidence target must be an existing money column".into(),
        ));
    }
    validate_conversion(connection, conversion).await?;
    if matches!(conversion.rate(), ConversionRate::SameCurrency) {
        return Err(ExchangeRateError::InvalidEvidence(
            "same-currency postings do not create conversion evidence".into(),
        ));
    }
    let quote = conversion
        .quote()
        .ok_or_else(|| ExchangeRateError::InvalidEvidence("conversion quote is missing".into()))?;
    let official_id = conversion.official_observation().map(|value| value.id);
    let custom = conversion.custom_rate();
    let row = sqlx::query(r#"INSERT INTO exchange_rate_conversion_evidence (
        table_definition_id, record_id, row_revision, column_physical_name,
        original_amount, original_currency, accounting_amount, accounting_currency,
        accounting_units, foreign_currency, foreign_units, source_id,
        conversion_context, conversion_basis_date, determination_method, rounding_method,
        rate_date, official_observation_id, custom_rate_table_definition_id,
        custom_rate_record_id, custom_rate_row_revision, custom_rate_note,
        selection_reason, selected_by_user_id)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24)
        RETURNING id"#)
        .bind(posted.table_definition_id).bind(posted.record_id).bind(posted.row_revision)
        .bind(&posted.column_physical_name).bind(*conversion.original_money().amount())
        .bind(conversion.original_currency().code()).bind(*conversion.accounting_money()?.amount())
        .bind(conversion.accounting_currency().code()).bind(quote.accounting_units())
        .bind(quote.foreign_currency().code()).bind(quote.foreign_units()).bind(conversion.source_id())
        .bind(conversion.context().database_name()).bind(conversion.context().conversion_basis_date().to_sqlx())
        .bind(conversion.determination_method()).bind(conversion.rounding().as_storage_str())
        .bind(conversion.rate_date().map(|date| date.to_sqlx())).bind(official_id)
        .bind(custom.map(|value| value.table_definition_id)).bind(custom.map(|value| value.record_id))
        .bind(custom.map(|value| value.row_revision)).bind(custom.map(|value| value.note.as_str()))
        .bind(conversion.selection_reason()).bind(actor).fetch_one(&mut *connection).await?;
    row.try_get("id").map_err(ExchangeRateError::from)
}

async fn validate_conversion(
    connection: &mut PgConnection,
    conversion: &DirectConversion,
) -> Result<(), ExchangeRateError> {
    match conversion.rate() {
        ConversionRate::SameCurrency => {
            if conversion.original_money() != conversion.accounting_money()? {
                return Err(ExchangeRateError::InvalidEvidence(
                    "same-currency amount changed".into(),
                ));
            }
            Ok(())
        }
        ConversionRate::Official(observation) => {
            source(conversion.source_id())
                .ok_or_else(|| {
                    ExchangeRateError::InvalidEvidence("conversion source is not registered".into())
                })?
                .validate_official(connection, observation, conversion.context())
                .await?;
            validate_quote_arithmetic(conversion, observation.quote)
        }
        ConversionRate::SavedCustom(custom) => {
            if custom.table_definition_id <= 0 || custom.record_id <= 0 || custom.row_revision <= 0
            {
                return Err(ExchangeRateError::InvalidEvidence(
                    "saved custom quote has no stored row".into(),
                ));
            }
            let provider = source(conversion.source_id()).ok_or_else(|| {
                ExchangeRateError::InvalidEvidence("conversion source is not registered".into())
            })?;
            if custom.rate_date != provider.required_rate_date(conversion.context())? {
                return Err(ExchangeRateError::InvalidEvidence(
                    "saved custom quote date is invalid".into(),
                ));
            }
            validate_quote_arithmetic(conversion, custom.quote)
        }
        ConversionRate::Manual(manual) => {
            if conversion.selection_reason().trim().is_empty() {
                return Err(ExchangeRateError::InvalidEvidence(
                    "manual quote requires a reason".into(),
                ));
            }
            let provider = source(conversion.source_id()).ok_or_else(|| {
                ExchangeRateError::InvalidEvidence("conversion source is not registered".into())
            })?;
            if manual.rate_date != provider.required_rate_date(conversion.context())? {
                return Err(ExchangeRateError::InvalidEvidence(
                    "manual quote date is invalid".into(),
                ));
            }
            validate_quote_arithmetic(conversion, manual.quote)
        }
    }
}
fn validate_quote_arithmetic(
    conversion: &DirectConversion,
    quote: super::DirectQuote,
) -> Result<(), ExchangeRateError> {
    if quote.foreign_currency() != conversion.original_currency()
        || quote.accounting_currency() != conversion.accounting_currency()
        || quote.convert(conversion.original_money())?.finish(conversion.rounding()).map_err(ExchangeRateError::Arithmetic)? != conversion.accounting_money()?
    {
        return Err(ExchangeRateError::InvalidEvidence(
            "conversion currencies or amount do not match the direct quote".into(),
        ));
    }
    Ok(())
}
