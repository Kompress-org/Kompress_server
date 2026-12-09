use common::decimal::parse_decimal_exact;
use common::proto::kompress::analytics::*;
use common::reporting::enum_value;
use jiff::{Timestamp, civil::Date};
use rust_decimal::Decimal;
use std::collections::{HashMap, HashSet};
use tonic::Status;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Scalar {
    Null,
    Text(String),
    Integer(i64),
    Decimal(Decimal),
    Date(Date),
    Timestamp(Timestamp),
    Boolean(bool),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Parameter {
    pub kind: ReportDataType,
    pub multiple: bool,
    pub values: Vec<Scalar>,
}

pub(super) fn parse_scalar(value: &ReportScalar, kind: ReportDataType) -> Result<Scalar, Status> {
    use report_scalar::Value;
    let value = value
        .value
        .as_ref()
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-a3892bcda0ba"))?;
    let invalid = || crate::i18n::status(tonic::Code::InvalidArgument, "server-e619a72a1c14");
    let parsed = match value {
        Value::NullValue(0) => Scalar::Null,
        Value::Text(value)
            if kind == ReportDataType::Text && value.len() <= 8192 && !value.contains('\0') =>
        {
            Scalar::Text(value.clone())
        }
        Value::Integer(value) if kind == ReportDataType::Integer => {
            let number = value.parse::<i64>().map_err(|_| invalid())?;
            if number.to_string() != *value {
                return Err(invalid());
            }
            Scalar::Integer(number)
        }
        Value::Decimal(value) if kind == ReportDataType::Decimal => {
            Scalar::Decimal(parse_decimal_exact(value).map_err(Status::invalid_argument)?)
        }
        Value::Date(value) if kind == ReportDataType::Date => {
            let date: Date = value.parse().map_err(|_| invalid())?;
            if date.to_string() != *value {
                return Err(invalid());
            }
            Scalar::Date(date)
        }
        Value::Timestamp(value) if kind == ReportDataType::Timestamp => {
            Scalar::Timestamp(value.parse().map_err(|_| invalid())?)
        }
        Value::Boolean(value) if kind == ReportDataType::Boolean => Scalar::Boolean(*value),
        _ => return Err(invalid()),
    };
    Ok(parsed)
}

fn default_values(parameter: &ReportParameter, today: Date) -> Result<Vec<ReportScalar>, Status> {
    let kind: ReportDefaultKind = enum_value(parameter.default_kind, "parameter default")
        .map_err(Status::invalid_argument)?;
    let date = match kind {
        ReportDefaultKind::Literal => return Ok(parameter.default_values.clone()),
        ReportDefaultKind::Today => today,
        ReportDefaultKind::MonthStart => today.first_of_month(),
        ReportDefaultKind::YearStart => today.first_of_year(),
        ReportDefaultKind::Unspecified => {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-e84fbd1162a5",
            ));
        }
    };
    Ok(vec![ReportScalar {
        value: Some(report_scalar::Value::Date(date.to_string())),
    }])
}

pub(super) fn validate_value(
    parameter: &ReportParameter,
    value: &Parameter,
    allow_missing: bool,
) -> Result<(), Status> {
    let kind: ReportDataType =
        enum_value(parameter.data_type, "parameter data type").map_err(Status::invalid_argument)?;
    if value.kind != kind || value.multiple != parameter.multiple {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-1aa68edebdb4",
            &[("v0", format!("{}", parameter.label))],
        ));
    }
    if value.values.len() > 500 || (!parameter.multiple && value.values.len() > 1) {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-6fe6bc972fb4",
            &[("v0", format!("{}", parameter.label))],
        ));
    }
    if !allow_missing
        && parameter.required
        && (value.values.is_empty()
            || value.values.iter().any(|value| {
                matches!(value, Scalar::Null)
                    || matches!(value, Scalar::Text(text) if text.trim().is_empty())
            }))
    {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-386826395381",
            &[("v0", format!("{}", parameter.label))],
        ));
    }
    if !parameter.choices.is_empty() {
        let choices = parameter
            .choices
            .iter()
            .map(|choice| {
                parse_scalar(
                    choice.value.as_ref().ok_or_else(|| {
                        crate::i18n::status(tonic::Code::InvalidArgument, "server-10e1eefb5063")
                    })?,
                    kind,
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        if value
            .values
            .iter()
            .any(|value| !matches!(value, Scalar::Null) && !choices.contains(value))
        {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-6e419eb4d3e4",
                &[("v0", format!("{}", parameter.label))],
            ));
        }
    }
    Ok(())
}

pub(super) fn resolve(
    parameters: &[ReportParameter],
    bindings: &[ReportParameterBinding],
    today: Date,
    allow_missing: bool,
) -> Result<HashMap<String, Parameter>, Status> {
    let known: HashSet<_> = parameters
        .iter()
        .map(|parameter| parameter.key.as_str())
        .collect();
    let mut input = HashMap::new();
    for binding in bindings {
        if !known.contains(binding.key.as_str())
            || input
                .insert(binding.key.as_str(), &binding.values)
                .is_some()
        {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-4b3ac8389d01",
                &[("v0", format!("{}", binding.key))],
            ));
        }
    }
    parameters
        .iter()
        .map(|parameter| {
            let kind = enum_value(parameter.data_type, "parameter data type")
                .map_err(Status::invalid_argument)?;
            let defaults = default_values(parameter, today)?;
            let values = input
                .get(parameter.key.as_str())
                .copied()
                .unwrap_or(&defaults)
                .iter()
                .map(|value| parse_scalar(value, kind))
                .collect::<Result<Vec<_>, _>>()?;
            let value = Parameter {
                kind,
                multiple: parameter.multiple,
                values,
            };
            validate_value(parameter, &value, allow_missing)?;
            Ok((parameter.key.clone(), value))
        })
        .collect()
}

pub(super) fn validate_period(
    dashboard: &ReportDashboardDefinition,
    values: &HashMap<String, Parameter>,
    required: bool,
) -> Result<(), Status> {
    let Some(period) = &dashboard.period else {
        return Ok(());
    };
    let value = |key: &str| {
        values
            .get(key)
            .and_then(|parameter| parameter.values.first())
    };
    let missing = || crate::i18n::status(tonic::Code::InvalidArgument, "server-8000abc272a6");
    match period.selection.as_ref().ok_or_else(missing)? {
        report_period::Selection::DateRange(range) => {
            let boundary: ReportPeriodBoundary =
                enum_value(range.end_boundary, "period end boundary")
                    .map_err(Status::invalid_argument)?;
            match (value(&range.start_filter), value(&range.end_filter)) {
                (Some(Scalar::Date(start)), Some(Scalar::Date(end))) => {
                    if start > end || (boundary == ReportPeriodBoundary::Exclusive && start == end)
                    {
                        return Err(crate::i18n::status(
                            tonic::Code::InvalidArgument,
                            "server-ea5d722f2e0d",
                        ));
                    }
                }
                _ if required => return Err(missing()),
                _ => {}
            }
        }
        report_period::Selection::AccountingPeriodFilter(key) => {
            if required && !matches!(value(key), Some(Scalar::Integer(id)) if *id > 0) {
                return Err(missing());
            }
        }
        report_period::Selection::AsOfFilter(key) => {
            if required && !matches!(value(key), Some(Scalar::Date(_))) {
                return Err(missing());
            }
        }
    }
    Ok(())
}

pub(super) fn validate_defaults(definition: &ReportDefinition, today: Date) -> Result<(), Status> {
    if let Some(report_definition::Content::Dashboard(dashboard)) = &definition.content {
        let controls = dashboard
            .filters
            .iter()
            .filter_map(|filter| filter.parameter.clone())
            .collect::<Vec<_>>();
        validate_period(dashboard, &resolve(&controls, &[], today, true)?, false)?;
        for query in &dashboard.queries {
            if let Some(dataset) = &query.definition {
                validate_defaults(
                    &ReportDefinition {
                        schema_version: definition.schema_version,
                        content: Some(report_definition::Content::Dataset(dataset.clone())),
                    },
                    today,
                )
                .map_err(|error| {
                    crate::i18n::status_args(
                        error.code(),
                        "server-template-eb332186ec48",
                        &[
                            ("v0", format!("{}", query.key)),
                            ("detail1", error.message().to_owned()),
                        ],
                    )
                })?;
            }
        }
    }
    let parameters = match definition.content.as_ref() {
        Some(report_definition::Content::Dataset(dataset)) => dataset.parameters.clone(),
        Some(report_definition::Content::Dashboard(dashboard)) => dashboard
            .filters
            .iter()
            .filter_map(|filter| filter.parameter.clone())
            .collect(),
        None => {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-2ae644f095a6",
            ));
        }
    };
    resolve(&parameters, &[], today, true)?;
    for parameter in parameters {
        let kind =
            enum_value(parameter.data_type, "parameter type").map_err(Status::invalid_argument)?;
        for choice in parameter.choices {
            parse_scalar(
                choice.value.as_ref().ok_or_else(|| {
                    crate::i18n::status(tonic::Code::InvalidArgument, "server-10e1eefb5063")
                })?,
                kind,
            )?;
        }
    }
    Ok(())
}

#[cfg(feature = "datafusion")]
pub(super) fn sql_values(
    parameters: HashMap<String, Parameter>,
) -> Result<HashMap<String, datafusion::scalar::ScalarValue>, Status> {
    use datafusion::arrow::datatypes::{DataType, TimeUnit};
    use datafusion::scalar::ScalarValue;
    parameters
        .into_iter()
        .map(|(key, parameter)| {
            let scale = parameter
                .values
                .iter()
                .filter_map(|value| match value {
                    Scalar::Decimal(value) => Some(value.scale()),
                    _ => None,
                })
                .max()
                .unwrap_or(0);
            let data_type = match parameter.kind {
                ReportDataType::Text => DataType::Utf8,
                ReportDataType::Integer => DataType::Int64,
                ReportDataType::Decimal => DataType::Decimal128(38, scale as i8),
                ReportDataType::Date => DataType::Date32,
                ReportDataType::Timestamp => {
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
                }
                ReportDataType::Boolean => DataType::Boolean,
                ReportDataType::Unspecified => {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-bb7566f15d5f",
                    ));
                }
            };
            let null = || {
                ScalarValue::try_from(&data_type)
                    .map_err(|error| Status::invalid_argument(error.to_string()))
            };
            let values = parameter
                .values
                .iter()
                .map(|value| {
                    Ok(match value {
                        Scalar::Null => null()?,
                        Scalar::Text(value) => ScalarValue::Utf8(Some(value.clone())),
                        Scalar::Integer(value) => ScalarValue::Int64(Some(*value)),
                        Scalar::Decimal(value) => {
                            let multiplier =
                                10i128.checked_pow(scale - value.scale()).ok_or_else(|| {
                                    crate::i18n::status(
                                        tonic::Code::InvalidArgument,
                                        "server-a8a43210322f",
                                    )
                                })?;
                            let mantissa = value
                                .mantissa()
                                .checked_mul(multiplier)
                                .filter(|number| number.unsigned_abs() < 10u128.pow(38))
                                .ok_or_else(|| {
                                    crate::i18n::status(
                                        tonic::Code::InvalidArgument,
                                        "server-297decf440f9",
                                    )
                                })?;
                            ScalarValue::Decimal128(Some(mantissa), 38, scale as i8)
                        }
                        Scalar::Date(value) => {
                            let epoch = Date::new(1970, 1, 1)
                                .map_err(|error| crate::error::internal(error.to_string()))?;
                            let days = value
                                .since((jiff::Unit::Day, epoch))
                                .map_err(|error| Status::invalid_argument(error.to_string()))?
                                .get_days();
                            ScalarValue::Date32(Some(days))
                        }
                        Scalar::Timestamp(value) => ScalarValue::TimestampMicrosecond(
                            Some(value.as_microsecond()),
                            Some("UTC".into()),
                        ),
                        Scalar::Boolean(value) => ScalarValue::Boolean(Some(*value)),
                    })
                })
                .collect::<Result<Vec<_>, Status>>()?;
            let value = if parameter.multiple {
                ScalarValue::List(ScalarValue::new_list(&values, &data_type, true))
            } else {
                values.into_iter().next().map(Ok).unwrap_or_else(null)?
            };
            Ok((key, value))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn report_period_requires_dates_and_respects_the_end_boundary() {
        let definition = |boundary: ReportPeriodBoundary| ReportDashboardDefinition {
            period: Some(ReportPeriod {
                date_basis: "Posting date".into(),
                selection: Some(report_period::Selection::DateRange(ReportDateRange {
                    start_filter: "from".into(),
                    end_filter: "to".into(),
                    end_boundary: boundary.into(),
                })),
            }),
            ..Default::default()
        };
        let values = |start: &str, end: &str| {
            HashMap::from([
                (
                    "from".into(),
                    Parameter {
                        kind: ReportDataType::Date,
                        multiple: false,
                        values: vec![Scalar::Date(start.parse().unwrap())],
                    },
                ),
                (
                    "to".into(),
                    Parameter {
                        kind: ReportDataType::Date,
                        multiple: false,
                        values: vec![Scalar::Date(end.parse().unwrap())],
                    },
                ),
            ])
        };
        assert!(
            validate_period(
                &definition(ReportPeriodBoundary::Inclusive),
                &values("2026-08-01", "2026-08-01"),
                true
            )
            .is_ok()
        );
        assert!(
            validate_period(
                &definition(ReportPeriodBoundary::Exclusive),
                &values("2026-08-01", "2026-08-01"),
                true
            )
            .is_err()
        );
        assert!(
            validate_period(
                &definition(ReportPeriodBoundary::Exclusive),
                &values("2026-08-01", "2026-09-01"),
                true
            )
            .is_ok()
        );
        assert!(
            validate_period(
                &definition(ReportPeriodBoundary::Inclusive),
                &values("2026-09-01", "2026-08-01"),
                true
            )
            .is_err()
        );
        assert!(
            validate_period(
                &definition(ReportPeriodBoundary::Inclusive),
                &HashMap::new(),
                true
            )
            .is_err()
        );
        assert!(
            validate_period(
                &definition(ReportPeriodBoundary::Inclusive),
                &HashMap::new(),
                false
            )
            .is_ok()
        );
        assert!(
            validate_period(
                &definition(ReportPeriodBoundary::Unspecified),
                &HashMap::new(),
                false
            )
            .is_err()
        );
    }

    fn parameter() -> ReportParameter {
        ReportParameter {
            key: "amount".into(),
            label: "Amount".into(),
            data_type: ReportDataType::Decimal.into(),
            control: ReportFilterControl::Number.into(),
            default_kind: ReportDefaultKind::Literal.into(),
            ..Default::default()
        }
    }

    #[test]
    fn preserves_decimal_precision_and_rejects_mismatched_types() {
        let value = ReportScalar {
            value: Some(report_scalar::Value::Decimal(
                "12345678901234567890.12".into(),
            )),
        };
        assert_eq!(
            parse_scalar(&value, ReportDataType::Decimal).unwrap(),
            Scalar::Decimal(parse_decimal_exact("12345678901234567890.12").unwrap())
        );
        assert!(parse_scalar(&value, ReportDataType::Integer).is_err());
        assert!(
            parse_scalar(
                &ReportScalar {
                    value: Some(report_scalar::Value::Decimal("1e6".into()))
                },
                ReportDataType::Decimal
            )
            .is_err()
        );
        assert!(
            parse_scalar(
                &ReportScalar {
                    value: Some(report_scalar::Value::NullValue(9))
                },
                ReportDataType::Text
            )
            .is_err()
        );
    }

    #[test]
    fn rejects_unknown_duplicate_and_required_parameters() {
        let today = Date::new(2026, 9, 16).unwrap();
        let definition = parameter();
        let binding = ReportParameterBinding {
            key: "other".into(),
            values: vec![],
        };
        assert!(resolve(&[definition.clone()], &[binding], today, false).is_err());
        let binding = ReportParameterBinding {
            key: "amount".into(),
            values: vec![],
        };
        assert!(
            resolve(
                &[definition.clone()],
                &[binding.clone(), binding],
                today,
                false
            )
            .is_err()
        );
        assert!(
            resolve(
                &[ReportParameter {
                    required: true,
                    ..definition
                }],
                &[],
                today,
                false
            )
            .is_err()
        );
    }

    #[test]
    fn relative_defaults_and_explicit_null_have_distinct_meanings() {
        let today = Date::new(2026, 9, 16).unwrap();
        let definition = ReportParameter {
            key: "from".into(),
            label: "From".into(),
            data_type: ReportDataType::Date.into(),
            control: ReportFilterControl::Date.into(),
            default_kind: ReportDefaultKind::MonthStart.into(),
            ..Default::default()
        };
        assert_eq!(
            resolve(&[definition.clone()], &[], today, false).unwrap()["from"].values,
            vec![Scalar::Date(Date::new(2026, 9, 1).unwrap())]
        );
        assert!(
            resolve(
                &[definition],
                &[ReportParameterBinding {
                    key: "from".into(),
                    values: vec![]
                }],
                today,
                false
            )
            .unwrap()["from"]
                .values
                .is_empty()
        );
    }

    #[cfg(feature = "datafusion")]
    #[test]
    fn binds_decimal_lists_with_a_common_exact_scale() {
        let parameters = HashMap::from([(
            "amounts".into(),
            Parameter {
                kind: ReportDataType::Decimal,
                multiple: true,
                values: vec![
                    Scalar::Decimal(parse_decimal_exact("12.5").unwrap()),
                    Scalar::Decimal(parse_decimal_exact("0.001").unwrap()),
                ],
            },
        )]);
        let values = sql_values(parameters).unwrap();
        assert!(matches!(
            values["amounts"],
            datafusion::scalar::ScalarValue::List(_)
        ));
    }
}
