use prost_types::{Value, value::Kind};
use std::collections::HashMap;
use tonic::Status;
use validator::ValidateCreditCard;

pub fn validate_credit_card_values(
    data: &mut HashMap<String, Value>,
    logical_types: &HashMap<String, String>,
) -> Result<(), Status> {
    for (column_name, field_type) in logical_types {
        if !field_type.eq_ignore_ascii_case("credit_card") {
            continue;
        }
        let Some(value) = data.get(column_name) else {
            continue;
        };

        match &value.kind {
            Some(Kind::StringValue(card_number)) if card_number.is_empty() => {
                data.insert(column_name.clone(), null_value());
            }
            Some(Kind::StringValue(card_number)) if card_number.validate_credit_card() => {}
            Some(Kind::StringValue(_)) => {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-f53459dfb0a4",
                    &[("v0", format!("{}", column_name))],
                ));
            }
            Some(Kind::NullValue(_)) | None => {}
            _ => {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-a0fc787d1b75",
                    &[("v0", format!("{}", column_name))],
                ));
            }
        }
    }

    Ok(())
}

fn null_value() -> Value {
    Value {
        kind: Some(Kind::NullValue(0)),
    }
}

#[cfg(test)]
mod tests {
    use super::validate_credit_card_values;
    use prost_types::{Value, value::Kind};
    use std::collections::HashMap;

    fn string_value(value: &str) -> Value {
        Value {
            kind: Some(Kind::StringValue(value.to_string())),
        }
    }

    #[test]
    fn accepts_a_valid_credit_card_number() {
        let mut data =
            HashMap::from([("payment_card".to_string(), string_value("4539571147647251"))]);
        let logical_types =
            HashMap::from([("payment_card".to_string(), "credit_card".to_string())]);

        validate_credit_card_values(&mut data, &logical_types).unwrap();

        assert_eq!(
            data["payment_card"].kind,
            Some(Kind::StringValue("4539571147647251".to_string()))
        );
    }

    #[test]
    fn rejects_an_invalid_credit_card_number() {
        let mut data =
            HashMap::from([("payment_card".to_string(), string_value("4539571147647252"))]);
        let logical_types =
            HashMap::from([("payment_card".to_string(), "credit_card".to_string())]);

        assert!(validate_credit_card_values(&mut data, &logical_types).is_err());
    }

    #[test]
    fn converts_an_empty_credit_card_number_to_null() {
        let mut data = HashMap::from([("payment_card".to_string(), string_value(""))]);
        let logical_types =
            HashMap::from([("payment_card".to_string(), "credit_card".to_string())]);

        validate_credit_card_values(&mut data, &logical_types).unwrap();

        assert_eq!(data["payment_card"].kind, Some(Kind::NullValue(0)));
    }

    #[test]
    fn a_whitespace_only_credit_card_number_is_rejected_rather_than_nulled() {
        let mut data = HashMap::from([("payment_card".to_string(), string_value("  "))]);
        let logical_types =
            HashMap::from([("payment_card".to_string(), "credit_card".to_string())]);

        assert!(validate_credit_card_values(&mut data, &logical_types).is_err());
    }
}
