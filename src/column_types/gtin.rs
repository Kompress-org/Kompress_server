use common::field_type::FieldType;
use gtin_validate::{gtin8, gtin12, gtin13, gtin14};
use prost_types::Value;
use std::collections::HashMap;
use tonic::Status;

use super::string_values::{column_status, validate_string_values};

pub fn validate_gtin_values(
    data: &mut HashMap<String, Value>,
    logical_types: &HashMap<String, FieldType>,
) -> Result<(), Status> {
    validate_string_values(
        data,
        logical_types,
        GtinFormat::from_field_type,
        |gtin_format, column_name, gtin| {
            if gtin_format.check(gtin) {
                Ok(())
            } else {
                Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-extra-f26bec2ed0e5",
                    &[
                        ("v0", format!("{}", gtin_format.name())),
                        ("v1", format!("{}", column_name)),
                    ],
                ))
            }
        },
        "server-template-a2e3d548a199",
    )
}

#[derive(Clone, Copy)]
enum GtinFormat {
    Gtin8,
    Gtin12,
    Gtin13,
    Gtin14,
}

impl GtinFormat {
    fn from_field_type(field_type: &FieldType) -> Option<Self> {
        match field_type {
            FieldType::Gtin8 => Some(Self::Gtin8),
            FieldType::Gtin12 => Some(Self::Gtin12),
            FieldType::Gtin13 => Some(Self::Gtin13),
            FieldType::Gtin14 => Some(Self::Gtin14),
            _ => None,
        }
    }

    fn check(self, gtin: &str) -> bool {
        match self {
            Self::Gtin8 => gtin8::check(gtin),
            Self::Gtin12 => gtin12::check(gtin),
            Self::Gtin13 => gtin13::check(gtin),
            Self::Gtin14 => gtin14::check(gtin),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Gtin8 => "GTIN-8",
            Self::Gtin12 => "GTIN-12",
            Self::Gtin13 => "GTIN-13",
            Self::Gtin14 => "GTIN-14",
        }
    }
}

#[cfg(test)]
mod tests {
    use common::field_type::FieldType;
    use super::validate_gtin_values;
    use prost_types::{Value, value::Kind};
    use std::collections::HashMap;

    fn string_value(value: &str) -> Value {
        Value {
            kind: Some(Kind::StringValue(value.to_string())),
        }
    }

    fn logical_types(field_type: FieldType) -> HashMap<String, FieldType> {
        HashMap::from([("product_code".to_string(), field_type)])
    }

    #[test]
    fn accepts_each_supported_gtin_format() {
        for (field_type, gtin) in [
            (FieldType::Gtin8, "14567810"),
            (FieldType::Gtin12, "897854613315"),
            (FieldType::Gtin13, "1498279802125"),
            (FieldType::Gtin14, "14567815983469"),
        ] {
            let mut data = HashMap::from([("product_code".to_string(), string_value(gtin))]);

            validate_gtin_values(&mut data, &logical_types(field_type)).unwrap();

            assert_eq!(
                data["product_code"].kind,
                Some(Kind::StringValue(gtin.to_string()))
            );
        }
    }

    #[test]
    fn rejects_an_invalid_gtin() {
        let mut data = HashMap::from([("product_code".to_string(), string_value("1498279802124"))]);

        assert!(validate_gtin_values(&mut data, &logical_types(FieldType::Gtin13)).is_err());
    }

    #[test]
    fn rejects_a_valid_gtin_of_the_wrong_declared_format() {
        let mut data = HashMap::from([("product_code".to_string(), string_value("14567810"))]);

        assert!(validate_gtin_values(&mut data, &logical_types(FieldType::Gtin13)).is_err());
    }

    #[test]
    fn converts_an_empty_gtin_to_null() {
        let mut data = HashMap::from([("product_code".to_string(), string_value(""))]);

        validate_gtin_values(&mut data, &logical_types(FieldType::Gtin14)).unwrap();

        assert_eq!(data["product_code"].kind, Some(Kind::NullValue(0)));
    }

    #[test]
    fn a_whitespace_only_gtin_is_rejected_rather_than_nulled() {
        let mut data = HashMap::from([("product_code".to_string(), string_value("  "))]);

        assert!(validate_gtin_values(&mut data, &logical_types(FieldType::Gtin14)).is_err());
    }
}
