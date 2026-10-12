use email_address::EmailAddress;
use prost_types::{Value, value::Kind};
use std::collections::HashMap;
use tonic::Status;

pub fn validate_email_address_values(
    data: &mut HashMap<String, Value>,
    logical_types: &HashMap<String, String>,
) -> Result<(), Status> {
    for (column_name, field_type) in logical_types {
        if !field_type.eq_ignore_ascii_case("email_address") {
            continue;
        }
        let Some(value) = data.get(column_name) else {
            continue;
        };

        match &value.kind {
            Some(Kind::StringValue(email_address)) if email_address.is_empty() => {
                data.insert(column_name.clone(), null_value());
            }
            Some(Kind::StringValue(email_address)) if EmailAddress::is_valid(email_address) => {}
            Some(Kind::StringValue(_)) => {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-0c44194e3368",
                    &[("v0", format!("{}", column_name))],
                ));
            }
            Some(Kind::NullValue(_)) | None => {}
            _ => {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-d7246f4f14eb",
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
    use super::validate_email_address_values;
    use prost_types::{Value, value::Kind};
    use std::collections::HashMap;

    fn string_value(value: &str) -> Value {
        Value {
            kind: Some(Kind::StringValue(value.to_string())),
        }
    }

    #[test]
    fn accepts_a_valid_email_address() {
        let mut data = HashMap::from([(
            "contact_email".to_string(),
            string_value("user.name+tag@example.com"),
        )]);
        let logical_types =
            HashMap::from([("contact_email".to_string(), "email_address".to_string())]);

        validate_email_address_values(&mut data, &logical_types).unwrap();

        assert_eq!(
            data["contact_email"].kind,
            Some(Kind::StringValue("user.name+tag@example.com".to_string()))
        );
    }

    #[test]
    fn rejects_an_invalid_email_address() {
        let mut data = HashMap::from([(
            "contact_email".to_string(),
            string_value("not-an-email-address"),
        )]);
        let logical_types =
            HashMap::from([("contact_email".to_string(), "email_address".to_string())]);

        assert!(validate_email_address_values(&mut data, &logical_types).is_err());
    }

    #[test]
    fn converts_an_empty_email_address_to_null() {
        let mut data = HashMap::from([("contact_email".to_string(), string_value(""))]);
        let logical_types =
            HashMap::from([("contact_email".to_string(), "email_address".to_string())]);

        validate_email_address_values(&mut data, &logical_types).unwrap();

        assert_eq!(data["contact_email"].kind, Some(Kind::NullValue(0)));
    }

    #[test]
    fn a_whitespace_only_email_address_is_rejected_rather_than_nulled() {
        let mut data = HashMap::from([("contact_email".to_string(), string_value("  "))]);
        let logical_types =
            HashMap::from([("contact_email".to_string(), "email_address".to_string())]);

        assert!(validate_email_address_values(&mut data, &logical_types).is_err());
    }
}
