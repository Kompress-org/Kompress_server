use common::proto::komp_ac::exchange_rates::{
    ExchangeRateDateRule, ExchangeRateSelection, ExchangeRateSource,
};
use jiff::civil::Date;
use rust_decimal::Decimal;
use sqlx::{PgConnection, Row};

use super::{
    ConversionRate, CurrencyCode, DirectConversion, DirectConversionContext, DirectQuote,
    ExchangeRateError, ManualRateObservation, source,
};
use crate::column_types::money::{IsoMoney, parse_decimal_exact};

const MAX_SELECTION_REASON_LENGTH: usize = 1_000;

#[derive(Clone, Debug)]
pub struct ResolvedExchangeRateSelection {
    date_rule: ExchangeRateDateRule,
    pub(crate) context: DirectConversionContext,
    source: ExchangeRateSource,
    manual_foreign_units: Option<Decimal>,
    requested_source_id: Option<String>,
    reason: String,
}
impl ResolvedExchangeRateSelection {
    pub fn previous_publication(basis_date: Date) -> Self {
        Self {
            date_rule: ExchangeRateDateRule::PreviousPublication,
            context: DirectConversionContext::OrdinaryTransaction {
                transaction_date: basis_date,
            },
            source: ExchangeRateSource::Official,
            manual_foreign_units: None,
            requested_source_id: None,
            reason: String::new(),
        }
    }
    pub fn date_rule(&self) -> ExchangeRateDateRule {
        self.date_rule
    }
    pub fn source(&self) -> ExchangeRateSource {
        self.source
    }
}

pub fn resolve_exchange_rate_selection(
    selection: Option<ExchangeRateSelection>,
    basis_date: Date,
) -> Result<ResolvedExchangeRateSelection, ExchangeRateError> {
    let Some(selection) = selection else {
        return Ok(ResolvedExchangeRateSelection::previous_publication(
            basis_date,
        ));
    };
    let date_rule = ExchangeRateDateRule::try_from(selection.date_rule)
        .map_err(|_| invalid("date_rule is invalid"))?;
    let source_kind =
        ExchangeRateSource::try_from(selection.source).map_err(|_| invalid("source is invalid"))?;
    if date_rule == ExchangeRateDateRule::Unspecified {
        return Err(invalid("date_rule is required"));
    }
    if source_kind == ExchangeRateSource::Unspecified {
        return Err(invalid("source is required"));
    }
    let reason = selection.reason.trim().to_string();
    if reason.chars().count() > MAX_SELECTION_REASON_LENGTH {
        return Err(invalid(&format!(
            "reason cannot exceed {MAX_SELECTION_REASON_LENGTH} characters"
        )));
    }
    let specific = selection
        .specific_rate_date
        .as_deref()
        .map(parse_date)
        .transpose()?;
    let requested_source_id = selection
        .rate_source_id
        .as_deref()
        .map(|value| {
            if value.is_empty()
                || value != value.trim()
                || value
                    .chars()
                    .any(|character| character.is_ascii_uppercase())
            {
                Err(invalid(
                    "rate_source_id must be a lowercase source identifier",
                ))
            } else {
                Ok(value.to_string())
            }
        })
        .transpose()?;
    let mut context = match date_rule {
        ExchangeRateDateRule::PreviousPublication => {
            reject_date(specific)?;
            DirectConversionContext::OrdinaryTransaction {
                transaction_date: basis_date,
            }
        }
        ExchangeRateDateRule::OnOrBeforeDate => {
            reject_date(specific)?;
            DirectConversionContext::FinancialStatement {
                statement_date: basis_date,
            }
        }
        ExchangeRateDateRule::SpecificPublicationDate => {
            require_reason(&reason, "specific publication date")?;
            DirectConversionContext::SpecificPublicationDate {
                basis_date,
                publication_date: specific
                    .ok_or_else(|| invalid("specific_rate_date is required"))?,
            }
        }
        ExchangeRateDateRule::Unspecified => unreachable!(),
    };
    let manual_foreign_units = match source_kind {
        ExchangeRateSource::Manual => {
            require_reason(&reason, "manual rate")?;
            let DirectConversionContext::SpecificPublicationDate {
                publication_date: rate_date,
                ..
            } = context
            else {
                return Err(invalid("a manual rate requires SPECIFIC_PUBLICATION_DATE"));
            };
            context = DirectConversionContext::ManualRate {
                basis_date,
                rate_date,
            };
            let value = selection
                .manual_foreign_units
                .as_deref()
                .ok_or_else(|| invalid("manual_foreign_units is required for a manual rate"))?;
            let value = parse_decimal_exact(value)
                .map_err(|_| invalid("manual_foreign_units must be an exact decimal"))?;
            if value <= Decimal::ZERO {
                return Err(invalid("manual_foreign_units must be greater than zero"));
            }
            Some(value)
        }
        ExchangeRateSource::Official | ExchangeRateSource::SavedCustom => {
            if selection.manual_foreign_units.is_some() {
                return Err(invalid(
                    "manual_foreign_units is allowed only for a manual rate",
                ));
            }
            None
        }
        ExchangeRateSource::Unspecified => unreachable!(),
    };
    Ok(ResolvedExchangeRateSelection {
        date_rule,
        context,
        source: source_kind,
        manual_foreign_units,
        requested_source_id,
        reason,
    })
}

pub(crate) async fn convert_to_accounting_with_selection_on_connection(
    connection: &mut PgConnection,
    profile_name: &str,
    original_money: IsoMoney,
    selection: ResolvedExchangeRateSelection,
) -> Result<DirectConversion, ExchangeRateError> {
    let profile = sqlx::query("SELECT accounting_currency FROM schemas WHERE name = $1")
        .bind(profile_name)
        .fetch_optional(&mut *connection)
        .await?
        .ok_or_else(|| ExchangeRateError::UnknownProfile {
            profile: profile_name.to_string(),
        })?;
    let accounting_currency = CurrencyCode::from_stored_code(
        profile
            .try_get::<String, _>("accounting_currency")?
            .as_str(),
    )?;
    let original_currency = CurrencyCode::from_iso(original_money.currency());
    if original_currency == accounting_currency {
        if selection.source == ExchangeRateSource::Manual {
            return Err(invalid(
                "a manual rate cannot be applied to same-currency input",
            ));
        }
        return Ok(DirectConversion {
            original_money,
            accounting_money: original_money.into(),
            rounding: common::proto::komp_ac::table_definition::MoneyRounding::None,
            context: selection.context,
            rate: ConversionRate::SameCurrency,
            selection_reason: selection.reason,
            source_id: String::new(),
        });
    }
    let (source_id, source_override) = super::settings::resolve_profile_source(
        &mut *connection,
        profile_name,
        accounting_currency,
        original_currency,
        selection.requested_source_id.as_deref(),
    )
    .await?;
    if source_override && selection.reason.is_empty() {
        return Err(invalid(
            "selecting a non-default rate source requires a reason",
        ));
    }
    let mut conversion = match selection.source {
        ExchangeRateSource::Official => {
            super::conversion::convert_official_on_connection(
                connection,
                &source_id,
                accounting_currency,
                original_money,
                selection.context,
            )
            .await?
        }
        ExchangeRateSource::SavedCustom => {
            super::custom_rate::convert_with_custom_rate_on_connection(
                connection,
                profile_name,
                &source_id,
                accounting_currency,
                original_money,
                selection.context,
            )
            .await?
        }
        ExchangeRateSource::Manual => {
            let provider = source(&source_id)
                .ok_or_else(|| invalid("profile rate source is not registered"))?;
            let rate_date = provider.required_rate_date(selection.context)?;
            let quote = DirectQuote::new(
                accounting_currency,
                Decimal::ONE,
                original_currency,
                selection
                    .manual_foreign_units
                    .ok_or_else(|| invalid("manual rate is missing"))?,
            )?;
            DirectConversion {
                original_money,
                accounting_money: quote.convert(original_money)?,
                rounding: common::proto::komp_ac::table_definition::MoneyRounding::None,
                context: selection.context,
                rate: ConversionRate::Manual(ManualRateObservation { rate_date, quote }),
                selection_reason: String::new(),
                source_id: source_id.clone(),
            }
        }
        ExchangeRateSource::Unspecified => return Err(invalid("source is required")),
    };
    conversion.selection_reason = selection.reason;
    Ok(conversion)
}

fn invalid(message: &str) -> ExchangeRateError {
    ExchangeRateError::InvalidRateSelection(message.to_string())
}
fn parse_date(value: &str) -> Result<Date, ExchangeRateError> {
    if value != value.trim() {
        return Err(invalid(
            "specific_rate_date cannot contain surrounding whitespace",
        ));
    }
    Date::strptime("%Y-%m-%d", value).map_err(|_| invalid("specific_rate_date must use YYYY-MM-DD"))
}
fn reject_date(value: Option<Date>) -> Result<(), ExchangeRateError> {
    if value.is_some() {
        Err(invalid(
            "specific_rate_date is allowed only with SPECIFIC_PUBLICATION_DATE",
        ))
    } else {
        Ok(())
    }
}
fn require_reason(reason: &str, description: &str) -> Result<(), ExchangeRateError> {
    if reason.is_empty() {
        Err(invalid(&format!("a reason is required for {description}")))
    } else {
        Ok(())
    }
}
