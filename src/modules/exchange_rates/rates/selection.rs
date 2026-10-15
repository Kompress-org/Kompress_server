use common::proto::komp_ac::exchange_rates::{
    ExchangeRateDateRule, ExchangeRateSelection, ExchangeRateSource,
};
use jiff::civil::Date;
use rust_decimal::Decimal;

use super::{DirectConversionContext, ExchangeRateError};
use crate::column_types::money::parse_decimal_exact;

const MAX_SELECTION_REASON_LENGTH: usize = 1_000;

#[derive(Clone, Debug)]
pub struct ResolvedExchangeRateSelection {
    pub(in crate::modules::exchange_rates) date_rule: ExchangeRateDateRule,
    pub(crate) context: DirectConversionContext,
    pub(in crate::modules::exchange_rates) source: ExchangeRateSource,
    pub(in crate::modules::exchange_rates) manual_foreign_units: Option<Decimal>,
    pub(in crate::modules::exchange_rates) requested_source_id: Option<String>,
    pub(in crate::modules::exchange_rates) reason: String,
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
        .map_err(|_| invalid(crate::i18n::text("server-extra-e027ca293d94").as_str()))?;
    let source_kind = ExchangeRateSource::try_from(selection.source)
        .map_err(|_| invalid(crate::i18n::text("server-extra-ad1d9bd7f5ef").as_str()))?;
    if date_rule == ExchangeRateDateRule::Unspecified {
        return Err(invalid(
            crate::i18n::text("server-extra-6bd1b42d4912").as_str(),
        ));
    }
    if source_kind == ExchangeRateSource::Unspecified {
        return Err(invalid(
            crate::i18n::text("server-extra-a0c008b65cdf").as_str(),
        ));
    }
    let reason = selection.reason.trim().to_string();
    if reason.chars().count() > MAX_SELECTION_REASON_LENGTH {
        return Err(invalid(&crate::i18n::text_args(
            "server-detail-64bf2b3d6464",
            &[("v0", format!("{}", MAX_SELECTION_REASON_LENGTH))],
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
                    crate::i18n::text("server-extra-d4b297d63cfe").as_str(),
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
                publication_date: specific.ok_or_else(|| {
                    invalid(crate::i18n::text("server-extra-5761f26aee56").as_str())
                })?,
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
                return Err(invalid(
                    crate::i18n::text("server-extra-e0c37899d445").as_str(),
                ));
            };
            context = DirectConversionContext::ManualRate {
                basis_date,
                rate_date,
            };
            let value = selection
                .manual_foreign_units
                .as_deref()
                .ok_or_else(|| invalid(crate::i18n::text("server-extra-ffdbee04990b").as_str()))?;
            let value = parse_decimal_exact(value)
                .map_err(|_| invalid(crate::i18n::text("server-extra-9f18b4f5bfb9").as_str()))?;
            if value <= Decimal::ZERO {
                return Err(invalid(
                    crate::i18n::text("server-extra-7a44e30f34d9").as_str(),
                ));
            }
            Some(value)
        }
        ExchangeRateSource::Official | ExchangeRateSource::SavedCustom => {
            if selection.manual_foreign_units.is_some() {
                return Err(invalid(
                    crate::i18n::text("server-extra-267c0adedc6b").as_str(),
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

fn invalid(message: &str) -> ExchangeRateError {
    ExchangeRateError::InvalidRateSelection(message.to_string())
}
fn parse_date(value: &str) -> Result<Date, ExchangeRateError> {
    if value != value.trim() {
        return Err(invalid(
            crate::i18n::text("server-extra-39a84bb8c8a9").as_str(),
        ));
    }
    crate::column_types::temporal::parse_civil_date(value, "Date")
        .map_err(|_| invalid(crate::i18n::text("server-5f50cd5b06fb").as_str()))
}
fn reject_date(value: Option<Date>) -> Result<(), ExchangeRateError> {
    if value.is_some() {
        Err(invalid(
            crate::i18n::text("server-extra-5b9d5aad88a3").as_str(),
        ))
    } else {
        Ok(())
    }
}
fn require_reason(reason: &str, description: &str) -> Result<(), ExchangeRateError> {
    if reason.is_empty() {
        Err(invalid(&crate::i18n::text_args(
            "server-detail-0b38461f63cb",
            &[("label0", format!("{}", description))],
        )))
    } else {
        Ok(())
    }
}
