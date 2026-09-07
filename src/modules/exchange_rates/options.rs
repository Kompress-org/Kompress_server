use common::proto::komp_ac::exchange_rates::{
    ExchangeRateDateRule, ExchangeRateSelection, ExchangeRateSource,
};
use jiff::civil::Date;
use rust_decimal::Decimal;
use tonic::Status;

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
        let date_rule = ExchangeRateDateRule::try_from(value.date_rule)
            .map_err(|_| Status::invalid_argument("Invalid conversion date rule"))?;
        let source = ExchangeRateSource::try_from(value.source)
            .map_err(|_| Status::invalid_argument("Invalid conversion source"))?;
        if date_rule == ExchangeRateDateRule::Unspecified
            || source == ExchangeRateSource::Unspecified
        {
            return Err(Status::invalid_argument(
                "Conversion date rule and source are required",
            ));
        }
        let specific_rate_date = value
            .specific_rate_date
            .map(|value| {
                Date::strptime("%Y-%m-%d", &value)
                    .ok()
                    .filter(|date| date.to_string() == value)
                    .ok_or_else(|| {
                        Status::invalid_argument("specific_rate_date must use YYYY-MM-DD")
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
            manual_foreign_units: self.manual_foreign_units.map(|value| value.to_string()),
            rate_source_id: self.source_id.clone(),
            reason: self.reason.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
