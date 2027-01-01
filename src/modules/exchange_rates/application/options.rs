use crate::currency_conversion::{
    ClosingRatePolicy, ConversionPurpose, ConversionRequest, CurrencyConversionOptions,
};
use common::proto::kompress::exchange_rates::{
    ExchangeRateDateRule, ExchangeRateSelection, ExchangeRateSource,
};
use jiff::civil::Date;
#[cfg(test)]
use rust_decimal::Decimal;
use tonic::Status;

/// A rate choice as `options_json` spells it.
///
/// The text is saved with the evidence of the conversion and counted into the
/// hash of its request, so these keys are storage and stay when the contract
/// renames a field. An unknown key is refused. Ignoring one would drop the
/// reviewed revision of a saved rate and take the rate as it is today.
#[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredSelection {
    date_rule: i32,
    source: i32,
    specific_rate_date: Option<String>,
    reason: String,
    rate_source_id: Option<String>,
    custom_rate_record_id: Option<i64>,
    #[serde(rename = "custom_rate_version")]
    custom_rate_revision: Option<i64>,
}

impl From<ExchangeRateSelection> for StoredSelection {
    fn from(value: ExchangeRateSelection) -> Self {
        Self {
            date_rule: value.date_rule,
            source: value.source,
            specific_rate_date: value.specific_rate_date,
            reason: value.reason,
            rate_source_id: value.rate_source_id,
            custom_rate_record_id: value.custom_rate_record_id,
            custom_rate_revision: value.custom_rate_revision,
        }
    }
}

impl From<StoredSelection> for ExchangeRateSelection {
    fn from(value: StoredSelection) -> Self {
        Self {
            date_rule: value.date_rule,
            source: value.source,
            specific_rate_date: value.specific_rate_date,
            reason: value.reason,
            rate_source_id: value.rate_source_id,
            custom_rate_record_id: value.custom_rate_record_id,
            custom_rate_revision: value.custom_rate_revision,
        }
    }
}

pub fn conversion_options(
    selection: ExchangeRateSelection,
) -> Result<CurrencyConversionOptions, Status> {
    Ok(CurrencyConversionOptions {
        module_id: "exchange_rates".into(),
        options_json: serde_json::to_string(&StoredSelection::from(selection))
            .map_err(|error| crate::error::internal(error.to_string()))?,
    })
}

pub(super) fn selection_for_request(
    request: &ConversionRequest,
) -> Result<Option<ExchangeRateSelection>, Status> {
    match &request.purpose {
        ConversionPurpose::Posting => request
            .options
            .as_ref()
            .map(|options| {
                let selection = serde_json::from_str::<StoredSelection>(&options.options_json).map_err(|error| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-ed84b47f03d9",
                        &[("detail0", format!("{}", error))],
                    )
                })?;
                Selection::from_proto(selection.into()).map(|selection| selection.to_proto())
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
    pub custom_rate_record_id: Option<i64>,
    pub custom_rate_revision: Option<i64>,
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
        Ok(Self {
            date_rule,
            source,
            specific_rate_date,
            custom_rate_record_id: value.custom_rate_record_id,
            custom_rate_revision: value.custom_rate_revision,
            source_id: value.rate_source_id,
            reason: value.reason,
        })
    }

    pub(crate) fn to_proto(&self) -> ExchangeRateSelection {
        ExchangeRateSelection {
            date_rule: self.date_rule.into(),
            source: self.source.into(),
            specific_rate_date: self.specific_rate_date.map(|date| date.to_string()),
            custom_rate_record_id: self.custom_rate_record_id,
            custom_rate_revision: self.custom_rate_revision,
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
            rounding: common::proto::kompress::table_definition::MoneyRounding::HalfUp,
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

    fn reviewed_rate() -> ExchangeRateSelection {
        ExchangeRateSelection {
            date_rule: ExchangeRateDateRule::SpecificPublicationDate.into(),
            source: ExchangeRateSource::SavedCustom.into(),
            specific_rate_date: Some("2026-12-30".into()),
            reason: "Agreed rate".into(),
            rate_source_id: None,
            custom_rate_record_id: Some(41),
            custom_rate_revision: Some(3),
        }
    }

    fn read(options_json: &str) -> Result<ExchangeRateSelection, Status> {
        selection_for_request(&ConversionRequest {
            profile_name: "books".into(),
            original: crate::column_types::money::IsoMoney::from_decimal(Decimal::ONE, rusty_money::iso::USD),
            target_currency: rusty_money::iso::EUR,
            basis_date: jiff::civil::date(2026, 12, 31),
            rounding: common::proto::kompress::table_definition::MoneyRounding::HalfUp,
            purpose: ConversionPurpose::Posting,
            options: Some(CurrencyConversionOptions {
                module_id: "exchange_rates".into(),
                options_json: options_json.into(),
            }),
        })
        .map(Option::unwrap)
    }

    /// The text the released clients and server wrote and evidence holds.
    #[test]
    fn a_saved_choice_keeps_its_text_and_the_reviewed_revision_of_its_rate() {
        let reviewed = concat!(
            r#"{"date_rule":3,"source":2,"specific_rate_date":"2026-12-30","reason":"Agreed rate","#,
            r#""rate_source_id":null,"custom_rate_record_id":41,"custom_rate_version":3}"#,
        );
        assert_eq!(conversion_options(reviewed_rate()).unwrap().options_json, reviewed);
        assert_eq!(read(reviewed).unwrap(), reviewed_rate());

        let current = reviewed.replace(r#""custom_rate_version":3"#, r#""custom_rate_version":null"#);
        let choice = ExchangeRateSelection { custom_rate_revision: None, ..reviewed_rate() };
        assert_eq!(conversion_options(choice.clone()).unwrap().options_json, current);
        assert_eq!(read(&current).unwrap(), choice);
        // Released clients can leave out what they did not choose.
        let omitted = r#"{"date_rule":1,"source":1,"reason":""}"#;
        assert_eq!(read(omitted).unwrap().custom_rate_revision, None);
    }

    #[test]
    fn a_reviewed_revision_under_another_key_is_refused_instead_of_lost() {
        let reviewed = conversion_options(reviewed_rate()).unwrap().options_json;
        for key in ["custom_rate_row_revision", "custom_rate_revision", "customRateVersion"] {
            let error = read(&reviewed.replace("custom_rate_version", key)).unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument, "{key}");
        }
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
