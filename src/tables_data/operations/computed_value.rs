use tonic::Status;

use crate::catalog::shared::column_mapping::TableColumnMapping;
use crate::column_types::money::{
    money_from_decimal, parse_decimal_exact, round_money,
};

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
                .map_err(|_| invalid_value(source, mapping, "numeric", value))?;
            let computed = parse_decimal_exact(computed)
                .map_err(|_| invalid_computed(mapping, "numeric", computed))?;

            if mapping.field_type.eq_ignore_ascii_case("money") {
                let currency = mapping.currency.as_deref().ok_or_else(|| {
                    crate::error::internal(format!(
                        "MONEY column '{}' is missing its currency",
                        mapping.display_name
                    ))
                })?;
                let rounding = mapping.rounding;
                let value = money_from_decimal(value, currency).map_err(crate::error::internal)?;
                let computed =
                    money_from_decimal(computed, currency).map_err(crate::error::internal)?;
                Ok(round_money(value, rounding) == round_money(computed, rounding))
            } else {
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

fn invalid_value(
    source: ComparedValueSource,
    mapping: &TableColumnMapping,
    value_type: &str,
    value: &str,
) -> Status {
    let message = crate::i18n::text_args("server-detail-b437750f0f4e", &[("v0", format!("{}", value_type)), ("v1", format!("{}", mapping.display_name)), ("v2", format!("{}", value))]);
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
            field_type: field_type.to_string(),
            rounding: common::money::MoneyRounding::None,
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
        mapping.rounding = common::money::MoneyRounding::HalfUp;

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

        mapping.rounding = common::money::MoneyRounding::None;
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
