use sqlx::PgConnection;

use super::{
    ConversionRate, CurrencyCode, DirectConversion, DirectConversionContext, DirectRateRequest,
    ExchangeRateError, source,
};
use crate::column_types::money::IsoMoney;

pub(crate) async fn convert_official_on_connection(
    connection: &mut PgConnection,
    source_id: &str,
    accounting_currency: CurrencyCode,
    foreign_currency: CurrencyCode,
    original_money: IsoMoney,
    context: DirectConversionContext,
) -> Result<DirectConversion, ExchangeRateError> {
    if foreign_currency == accounting_currency {
        return Ok(DirectConversion {
            original_money,
            converted_money: original_money,
            rounding: common::proto::kompress::table_definition::MoneyRounding::None,
            context,
            rate: ConversionRate::SameCurrency,
            selection_reason: String::new(),
            source_id: source_id.to_string(),
        });
    }
    let official = resolve_official_on_connection(
        connection, source_id, accounting_currency, foreign_currency, context,
    ).await?;
    let converted_money = official.quote.convert(original_money)?;
    Ok(DirectConversion {
        original_money,
        converted_money,
        rounding: common::proto::kompress::table_definition::MoneyRounding::None,
        context,
        rate: ConversionRate::Official(official),
        selection_reason: String::new(),
        source_id: source_id.to_string(),
    })
}

pub(crate) async fn resolve_official_on_connection(
    connection: &mut PgConnection,
    source_id: &str,
    accounting_currency: CurrencyCode,
    foreign_currency: CurrencyCode,
    context: DirectConversionContext,
) -> Result<super::OfficialRateObservation, ExchangeRateError> {
    let provider = source(source_id).ok_or_else(|| {
        ExchangeRateError::InvalidRateSelection(crate::i18n::text_args(
            "server-final-e5c35f56fff1",
            &[("v0", format!("{}", source_id))],
        ))
    })?;
    let request = DirectRateRequest {
        foreign_currency,
        accounting_currency,
        context,
    };
    let official = provider.resolve_official(connection, request).await?;
    provider
        .validate_official(connection, &official, context)
        .await?;
    if official.source_id != source_id
        || official.quote.accounting_currency() != accounting_currency
        || official.quote.foreign_currency() != foreign_currency
    {
        return Err(ExchangeRateError::InvalidRateSelection(
            crate::i18n::text("server-final-7644f84b0529").into(),
        ));
    }
    Ok(official)
}
