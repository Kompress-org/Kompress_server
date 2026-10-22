use common::field_type::FieldType;
use email_address::EmailAddress;
use prost_types::Value;
use std::collections::HashMap;
use tonic::Status;

use super::string_values::{column_status, validate_string_values};

pub fn validate_email_address_values(
    data: &mut HashMap<String, Value>,
    logical_types: &HashMap<String, FieldType>,
) -> Result<(), Status> {
    validate_string_values(
        data,
        logical_types,
        |field_type| {
            (*field_type == FieldType::EmailAddress)
                .then_some(())
        },
        |(), column_name, email_address| {
            if EmailAddress::is_valid(email_address) {
                Ok(())
            } else {
                Err(column_status("server-template-0c44194e3368", column_name))
            }
        },
        "server-template-d7246f4f14eb",
    )
}

#[cfg(test)]
mod tests {
    use common::field_type::FieldType;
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
            HashMap::from([("contact_email".to_string(), FieldType::EmailAddress)]);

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
            HashMap::from([("contact_email".to_string(), FieldType::EmailAddress)]);

        assert!(validate_email_address_values(&mut data, &logical_types).is_err());
    }

    #[test]
    fn converts_an_empty_email_address_to_null() {
        let mut data = HashMap::from([("contact_email".to_string(), string_value(""))]);
        let logical_types =
            HashMap::from([("contact_email".to_string(), FieldType::EmailAddress)]);

        validate_email_address_values(&mut data, &logical_types).unwrap();

        assert_eq!(data["contact_email"].kind, Some(Kind::NullValue(0)));
    }

    #[test]
    fn a_whitespace_only_email_address_is_rejected_rather_than_nulled() {
        let mut data = HashMap::from([("contact_email".to_string(), string_value("  "))]);
        let logical_types =
            HashMap::from([("contact_email".to_string(), FieldType::EmailAddress)]);

        assert!(validate_email_address_values(&mut data, &logical_types).is_err());
    }
}
