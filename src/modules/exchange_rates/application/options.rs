use crate::column_types::money::format_decimal;
use crate::currency_conversion::{
    ClosingRatePolicy, ConversionPurpose, ConversionRequest, CurrencyConversionOptions,
};
use common::proto::komp_ac::exchange_rates::{
    ExchangeRateDateRule, ExchangeRateSelection, ExchangeRateSource,
};
use jiff::civil::Date;
use rust_decimal::Decimal;
use tonic::Status;

pub fn conversion_options(
    selection: ExchangeRateSelection,
) -> Result<CurrencyConversionOptions, Status> {
    Ok(CurrencyConversionOptions {
        module_id: "exchange_rates".into(),
        options_json: serde_json::to_string(&selection)
            .map_err(|error| crate::error::internal(error.to_string()))?,
    })
}

pub(super) fn selection_for_request(
    request: &ConversionRequest,
) -> Result<Option<ExchangeRateSelection>, Status> {
    match &request.purpose {
        ConversionPurpose::Posting | ConversionPurpose::RowValue => request
            .options
            .as_ref()
            .map(|options| {
                let selection = serde_json::from_str(&options.options_json).map_err(|error| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-ed84b47f03d9",
                        &[("detail0", format!("{}", error))],
                    )
                })?;
                Selection::from_proto(selection).map(|selection| selection.to_proto())
            })
            .transpose(),
        ConversionPurpose::ClosingValuation {
            policy,
            source_id,
            reason,
        } => {
            if request.options.is_some() {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-163a2f9619cd",
                ));
            }
            Ok(Some(ExchangeRateSelection {
                date_rule: ExchangeRateDateRule::OnOrBeforeDate.into(),
                source: match policy {
                    ClosingRatePolicy::Published => ExchangeRateSource::Official.into(),
                    ClosingRatePolicy::Saved => ExchangeRateSource::SavedCustom.into(),
                },
                rate_source_id: source_id.clone(),
                reason: reason.clone(),
                ..Default::default()
            }))
        }
    }
}

#[derive(Clone, Debug)]
pub struct Selection {
    pub date_rule: ExchangeRateDateRule,
    pub source: ExchangeRateSource,
    pub specific_rate_date: Option<Date>,
    pub manual_foreign_units: Option<Decimal>,
    pub source_id: Option<String>,
    pub reason: String,
}

impl Selection {
    pub fn from_proto(value: ExchangeRateSelection) -> Result<Self, Status> {
        let date_rule = ExchangeRateDateRule::try_from(value.date_rule).map_err(|_| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-010c9a257cd9")
        })?;
        let source = ExchangeRateSource::try_from(value.source).map_err(|_| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-78ae209395f4")
        })?;
        if date_rule == ExchangeRateDateRule::Unspecified
            || source == ExchangeRateSource::Unspecified
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-f6ca7cfe6ffc",
            ));
        }
        let specific_rate_date = value
            .specific_rate_date
            .map(|value| {
                value
                    .parse::<Date>()
                    .ok()
                    .filter(|date| date.to_string() == value)
                    .ok_or_else(|| {
                        crate::i18n::status(tonic::Code::InvalidArgument, "server-5f50cd5b06fb")
                    })
            })
            .transpose()?;
        let manual_foreign_units = value
            .manual_foreign_units
            .map(|value| {
                crate::column_types::money::parse_decimal_exact(&value)
                    .map_err(Status::invalid_argument)
            })
            .transpose()?;
        Ok(Self {
            date_rule,
            source,
            specific_rate_date,
            manual_foreign_units,
            source_id: value.rate_source_id,
            reason: value.reason,
        })
    }

    pub(crate) fn to_proto(&self) -> ExchangeRateSelection {
        ExchangeRateSelection {
            date_rule: self.date_rule.into(),
            source: self.source.into(),
            specific_rate_date: self.specific_rate_date.map(|date| date.to_string()),
            manual_foreign_units: self.manual_foreign_units.map(|value| format_decimal(&value)),
            rate_source_id: self.source_id.clone(),
            reason: self.reason.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn closing_policies_are_translated_inside_the_provider() {
        let mut request = ConversionRequest {
            profile_name: "books".into(),
            original: crate::column_types::money::IsoMoney::from_decimal(
                Decimal::ONE,
                rusty_money::iso::USD,
            ),
            target_currency: rusty_money::iso::EUR,
            basis_date: jiff::civil::date(2026, 12, 31),
            rounding: common::proto::komp_ac::table_definition::MoneyRounding::HalfUp,
            purpose: ConversionPurpose::Posting,
            options: None,
        };
        assert!(selection_for_request(&request).unwrap().is_none());
        for (policy, source) in [
            (ClosingRatePolicy::Published, ExchangeRateSource::Official),
            (ClosingRatePolicy::Saved, ExchangeRateSource::SavedCustom),
        ] {
            request.purpose = ConversionPurpose::ClosingValuation {
                policy,
                source_id: Some("ecb".into()),
                reason: "Year-end valuation".into(),
            };
            let selection = selection_for_request(&request).unwrap().unwrap();
            assert_eq!(
                selection.date_rule,
                i32::from(ExchangeRateDateRule::OnOrBeforeDate)
            );
            assert_eq!(selection.source, i32::from(source));
            assert_eq!(selection.rate_source_id.as_deref(), Some("ecb"));
            assert_eq!(selection.reason, "Year-end valuation");
            let resolved = crate::modules::exchange_rates::resolve_exchange_rate_selection(
                Some(selection),
                request.basis_date,
            )
            .unwrap();
            assert_eq!(resolved.date_rule(), ExchangeRateDateRule::OnOrBeforeDate);
        }
        request.options = Some(
            conversion_options(ExchangeRateSelection {
                date_rule: ExchangeRateDateRule::PreviousPublication.into(),
                source: ExchangeRateSource::Official.into(),
                ..Default::default()
            })
            .unwrap(),
        );
        assert!(selection_for_request(&request).is_err());
        request.purpose = ConversionPurpose::Posting;
        assert_eq!(
            selection_for_request(&request).unwrap().unwrap().date_rule,
            i32::from(ExchangeRateDateRule::PreviousPublication)
        );
    }

    #[test]
    fn selection_rejects_unknown_or_unspecified_protocol_values() {
        for value in [
            ExchangeRateSelection::default(),
            ExchangeRateSelection {
                date_rule: 999,
                source: ExchangeRateSource::Official.into(),
                ..Default::default()
            },
        ] {
            assert_eq!(
                Selection::from_proto(value).unwrap_err().code(),
                tonic::Code::InvalidArgument
            );
        }
    }
}
