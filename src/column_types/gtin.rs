use gtin_validate::{gtin8, gtin12, gtin13, gtin14};
use prost_types::{Value, value::Kind};
use std::collections::HashMap;
use tonic::Status;

pub fn validate_gtin_values(
    data: &mut HashMap<String, Value>,
    logical_types: &HashMap<String, String>,
) -> Result<(), Status> {
    for (column_name, field_type) in logical_types {
        let Some(gtin_format) = GtinFormat::from_field_type(field_type) else {
            continue;
        };
        let Some(value) = data.get(column_name) else {
            continue;
        };

        match &value.kind {
            Some(Kind::StringValue(gtin)) if gtin.is_empty() => {
                data.insert(column_name.clone(), null_value());
            }
            Some(Kind::StringValue(gtin)) if gtin_format.check(gtin) => {}
            Some(Kind::StringValue(_)) => {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-extra-f26bec2ed0e5",
                    &[
                        ("v0", format!("{}", gtin_format.name())),
                        ("v1", format!("{}", column_name)),
                    ],
                ));
            }
            Some(Kind::NullValue(_)) | None => {}
            _ => {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-a2e3d548a199",
                    &[("v0", format!("{}", column_name))],
                ));
            }
        }
    }

    Ok(())
}

#[derive(Clone, Copy)]
enum GtinFormat {
    Gtin8,
    Gtin12,
    Gtin13,
    Gtin14,
}

impl GtinFormat {
    fn from_field_type(field_type: &str) -> Option<Self> {
        match field_type.to_ascii_lowercase().as_str() {
            "gtin_8" => Some(Self::Gtin8),
            "gtin_12" => Some(Self::Gtin12),
            "gtin_13" => Some(Self::Gtin13),
            "gtin_14" => Some(Self::Gtin14),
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

fn null_value() -> Value {
    Value {
        kind: Some(Kind::NullValue(0)),
    }
}

#[cfg(test)]
mod tests {
    use super::validate_gtin_values;
    use prost_types::{Value, value::Kind};
    use std::collections::HashMap;

    fn string_value(value: &str) -> Value {
        Value {
            kind: Some(Kind::StringValue(value.to_string())),
        }
    }

    fn logical_types(field_type: &str) -> HashMap<String, String> {
        HashMap::from([("product_code".to_string(), field_type.to_string())])
    }

    #[test]
    fn accepts_each_supported_gtin_format() {
        for (field_type, gtin) in [
            ("gtin_8", "14567810"),
            ("gtin_12", "897854613315"),
            ("gtin_13", "1498279802125"),
            ("gtin_14", "14567815983469"),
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

        assert!(validate_gtin_values(&mut data, &logical_types("gtin_13")).is_err());
    }

    #[test]
    fn rejects_a_valid_gtin_of_the_wrong_declared_format() {
        let mut data = HashMap::from([("product_code".to_string(), string_value("14567810"))]);

        assert!(validate_gtin_values(&mut data, &logical_types("gtin_13")).is_err());
    }

    #[test]
    fn converts_an_empty_gtin_to_null() {
        let mut data = HashMap::from([("product_code".to_string(), string_value(""))]);

        validate_gtin_values(&mut data, &logical_types("gtin_14")).unwrap();

        assert_eq!(data["product_code"].kind, Some(Kind::NullValue(0)));
    }

    #[test]
    fn a_whitespace_only_gtin_is_rejected_rather_than_nulled() {
        let mut data = HashMap::from([("product_code".to_string(), string_value("  "))]);

        assert!(validate_gtin_values(&mut data, &logical_types("gtin_14")).is_err());
    }
}
