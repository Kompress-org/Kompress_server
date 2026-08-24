use tonic::Status;

use crate::catalog::column_mapping::{FieldType, TableColumnMapping};
use crate::column_types::money::{
    money_from_decimal, parse_decimal_exact, round_money, stored_rounding,
};

/// Holds a value to the contract of an explicitly opted-in `decimal(p,s)`
/// column without relying on PostgreSQL's silent scale coercion.
pub(super) fn validate_fixed_decimal(
    value: rust_decimal::Decimal,
    field_type: &FieldType,
) -> Result<(), String> {
    let FieldType::FixedDecimal { precision, scale } = field_type else {
        return Ok(());
    };

    let normalized = value.normalize();
    let fractional_digits = normalized.scale();
    if fractional_digits > *scale {
        return Err(format!(
            "has {} decimal places, but {field_type} allows {scale}; round the value explicitly",
            fractional_digits
        ));
    }
    let mantissa = normalized.mantissa().unsigned_abs();
    let significant_digits = if mantissa == 0 { 0 } else { mantissa.ilog10() + 1 };
    let integer_digits = significant_digits.saturating_sub(fractional_digits);
    let integer_capacity = precision - scale;
    if integer_digits > integer_capacity {
        return Err(format!(
            "has {integer_digits} digits before the decimal point, but {field_type} allows {integer_capacity}"
        ));
    }
    Ok(())
}

#[derive(Clone, Copy)]
pub(super) enum ComparedValueSource {
    Request,
    StoredRow,
}

pub(super) fn values_match(
    value: &str,
    computed: &str,
    sql_type: &str,
    mapping: &TableColumnMapping,
    source: ComparedValueSource,
) -> Result<bool, Status> {
    if value.is_empty() || computed.is_empty() {
        return Ok(value == computed);
    }

    let sql_type = sql_type
        .split_once('(')
        .map(|(name, _)| name)
        .unwrap_or(sql_type)
        .trim()
        .to_ascii_uppercase();

    match sql_type.as_str() {
        "NUMERIC" => {
            let value = parse_decimal_exact(value)
                .map_err(|_| invalid_value(source, mapping, "decimal", value))?;
            let computed = parse_decimal_exact(computed)
                .map_err(|_| invalid_computed(mapping, "decimal", computed))?;

            if mapping.field_type.is_named("money") {
                let currency = mapping.currency.as_deref().ok_or_else(|| {
                    crate::error::internal(format!(
                        "MONEY column '{}' is missing its currency",
                        mapping.display_name
                    ))
                })?;
                let rounding = stored_rounding(&mapping.rounding)?;
                let value = money_from_decimal(value, currency).map_err(crate::error::internal)?;
                let computed =
                    money_from_decimal(computed, currency).map_err(crate::error::internal)?;
                Ok(round_money(value, rounding) == round_money(computed, rounding))
            } else {
                validate_fixed_decimal(value, &mapping.field_type)
                    .map_err(|reason| invalid_fixed_value(source, mapping, &reason))?;
                validate_fixed_decimal(computed, &mapping.field_type).map_err(|reason| {
                    Status::failed_precondition(format!(
                        "Script for fixed-scale column '{}' produced a value that {reason}",
                        mapping.display_name
                    ))
                })?;
                Ok(value == computed)
            }
        }
        "INTEGER" => {
            let value = value
                .parse::<i32>()
                .map_err(|_| invalid_value(source, mapping, "integer", value))?;
            let computed = computed
                .parse::<i32>()
                .map_err(|_| invalid_computed(mapping, "integer", computed))?;
            Ok(value == computed)
        }
        "BIGINT" => {
            let value = value
                .parse::<i64>()
                .map_err(|_| invalid_value(source, mapping, "big integer", value))?;
            let computed = computed
                .parse::<i64>()
                .map_err(|_| invalid_computed(mapping, "big integer", computed))?;
            Ok(value == computed)
        }
        "BOOLEAN" => {
            let value = value
                .parse::<bool>()
                .map_err(|_| invalid_value(source, mapping, "boolean", value))?;
            let computed = computed
                .parse::<bool>()
                .map_err(|_| invalid_computed(mapping, "boolean", computed))?;
            Ok(value == computed)
        }
        _ => Ok(value == computed),
    }
}

fn invalid_fixed_value(
    source: ComparedValueSource,
    mapping: &TableColumnMapping,
    reason: &str,
) -> Status {
    let message = format!(
        "Value for fixed-scale column '{}' {reason}",
        mapping.display_name
    );
    match source {
        ComparedValueSource::Request => Status::invalid_argument(message),
        ComparedValueSource::StoredRow => crate::error::internal(message),
    }
}

fn invalid_value(
    source: ComparedValueSource,
    mapping: &TableColumnMapping,
    value_type: &str,
    value: &str,
) -> Status {
    let message = format!(
        "Invalid {value_type} format for column '{}': {value}",
        mapping.display_name
    );
    match source {
        ComparedValueSource::Request => Status::invalid_argument(message),
        ComparedValueSource::StoredRow => crate::error::internal(message),
    }
}

fn invalid_computed(
    mapping: &TableColumnMapping,
    value_type: &str,
    value: &str,
) -> Status {
    crate::error::internal(format!(
        "Script for column '{}' produced an invalid {value_type} format: {value}",
        mapping.display_name
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mapping(field_type: &str) -> TableColumnMapping {
        TableColumnMapping {
            id: 1,
            ordinal: 1,
            physical_name: "1".to_string(),
            display_name: "computed".to_string(),
            field_type: FieldType::from_stored(field_type),
            rounding: "none".to_string(),
            currency: None,
            generated_from_physical_column: None,
            generated_role: None,
        }
    }

    #[test]
    fn decimals_compare_by_exact_numeric_value() {
        let mapping = mapping("numeric");
        assert!(
            values_match(
                "76.50",
                "76.5",
                "NUMERIC(10, 2)",
                &mapping,
                ComparedValueSource::Request,
            )
            .unwrap()
        );
        assert!(
            !values_match(
                "76.51",
                "76.5",
                "NUMERIC",
                &mapping,
                ComparedValueSource::Request,
            )
            .unwrap()
        );
    }

    #[test]
    fn fixed_scale_is_an_explicit_rejection_boundary() {
        let mapping = mapping("decimal(10,2)");

        assert!(
            values_match(
                "3.33",
                "3.3300",
                "NUMERIC(10, 2)",
                &mapping,
                ComparedValueSource::Request,
            )
            .unwrap()
        );

        let request_error = values_match(
            "3.333",
            "3.33",
            "NUMERIC(10, 2)",
            &mapping,
            ComparedValueSource::Request,
        )
        .unwrap_err();
        assert_eq!(request_error.code(), tonic::Code::InvalidArgument);
        assert!(request_error.message().contains("round the value explicitly"));

        let script_error = values_match(
            "3.33",
            "3.333",
            "NUMERIC(10, 2)",
            &mapping,
            ComparedValueSource::Request,
        )
        .unwrap_err();
        assert_eq!(script_error.code(), tonic::Code::FailedPrecondition);
        assert!(script_error.message().contains("Script for fixed-scale column"));

        assert!(validate_fixed_decimal(
            rust_decimal::Decimal::MAX,
            &FieldType::FixedDecimal {
                precision: 5,
                scale: 2,
            },
        )
        .is_err());
    }

    #[test]
    fn decimals_reject_ambiguous_and_non_finite_spellings() {
        let mapping = mapping("numeric");
        for value in ["1e2", "+1", "NaN", " 1"] {
            assert_eq!(
                values_match(value, "1", "NUMERIC", &mapping, ComparedValueSource::Request)
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument
            );
            assert_eq!(
                values_match("1", value, "NUMERIC", &mapping, ComparedValueSource::Request)
                    .unwrap_err()
                    .code(),
                tonic::Code::Internal
            );
        }
    }

    #[test]
    fn integer_comparison_obeys_the_sql_width() {
        let mapping = mapping("int");
        assert!(
            values_match(
                "01",
                "1",
                "INTEGER",
                &mapping,
                ComparedValueSource::Request,
            )
            .unwrap()
        );
        assert_eq!(
            values_match("2147483648", "1", "INTEGER", &mapping, ComparedValueSource::Request)
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
        assert!(
            values_match(
                "9223372036854775807",
                "9223372036854775807",
                "BIGINT",
                &mapping,
                ComparedValueSource::Request,
            )
            .unwrap()
        );
        assert_eq!(
            values_match("1", "2147483648", "INTEGER", &mapping, ComparedValueSource::Request)
                .unwrap_err()
                .code(),
            tonic::Code::Internal
        );
    }

    #[test]
    fn money_compares_after_the_configured_currency_rounding() {
        let mut mapping = mapping("money");
        mapping.currency = Some("EUR".to_string());
        mapping.rounding = "half_up".to_string();

        assert!(
            values_match(
                "12.345",
                "12.349",
                "NUMERIC",
                &mapping,
                ComparedValueSource::Request,
            )
            .unwrap()
        );
        assert!(
            !values_match(
                "12.344",
                "12.345",
                "NUMERIC",
                &mapping,
                ComparedValueSource::Request,
            )
            .unwrap()
        );

        mapping.rounding = "none".to_string();
        assert!(
            !values_match(
                "12.345",
                "12.349",
                "NUMERIC",
                &mapping,
                ComparedValueSource::Request,
            )
            .unwrap()
        );
    }

    #[test]
    fn boolean_text_and_empty_values_have_unambiguous_equality() {
        let boolean = mapping("boolean");
        assert!(
            values_match(
                "true",
                "true",
                "BOOLEAN",
                &boolean,
                ComparedValueSource::Request,
            )
            .unwrap()
        );
        assert!(
            !values_match(
                "true",
                "false",
                "BOOLEAN",
                &boolean,
                ComparedValueSource::Request,
            )
            .unwrap()
        );
        assert_eq!(
            values_match("yes", "true", "BOOLEAN", &boolean, ComparedValueSource::Request)
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );

        let text = mapping("text");
        assert!(
            values_match(
                "invoice",
                "invoice",
                "TEXT",
                &text,
                ComparedValueSource::Request,
            )
            .unwrap()
        );
        assert!(
            !values_match(
                "Invoice",
                "invoice",
                "TEXT",
                &text,
                ComparedValueSource::Request,
            )
            .unwrap()
        );
        assert!(
            values_match("", "", "NUMERIC", &text, ComparedValueSource::Request).unwrap()
        );
        assert!(
            !values_match("", "0", "NUMERIC", &text, ComparedValueSource::Request).unwrap()
        );
    }

    #[test]
    fn invalid_stored_values_are_server_errors() {
        let mapping = mapping("numeric");
        assert_eq!(
            values_match(
                "not stored numeric data",
                "1",
                "NUMERIC",
                &mapping,
                ComparedValueSource::StoredRow,
            )
            .unwrap_err()
            .code(),
            tonic::Code::Internal
        );
    }
}
