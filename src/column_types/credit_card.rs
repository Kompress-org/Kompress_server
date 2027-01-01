use common::field_type::FieldType;
use std::collections::HashMap;
use tonic::Status;
use validator::ValidateCreditCard;

use crate::catalog::shared::cell::Cell;
use super::string_values::{column_status, validate_string_values};

pub fn validate_credit_card_values(
    data: &mut HashMap<String, Cell>,
    logical_types: &HashMap<String, FieldType>,
) -> Result<(), Status> {
    validate_string_values(
        data,
        logical_types,
        |field_type| (*field_type == FieldType::CreditCard).then_some(()),
        |(), column_name, card_number| {
            if card_number.validate_credit_card() {
                Ok(())
            } else {
                Err(column_status("server-template-f53459dfb0a4", column_name))
            }
        },
        "server-template-a0fc787d1b75",
    )
}

#[cfg(test)]
mod tests {
    use common::field_type::FieldType;
    use super::validate_credit_card_values;
    use crate::catalog::shared::cell::Cell;
    use std::collections::HashMap;

    fn string_value(value: &str) -> Cell {
        Cell::Text(value.to_string())
    }

    #[test]
    fn accepts_a_valid_credit_card_number() {
        let mut data =
            HashMap::from([("payment_card".to_string(), string_value("4539571147647251"))]);
        let logical_types =
            HashMap::from([("payment_card".to_string(), FieldType::CreditCard)]);

        validate_credit_card_values(&mut data, &logical_types).unwrap();

        assert_eq!(
            data["payment_card"],
            Cell::Text("4539571147647251".to_string())
        );
    }

    #[test]
    fn rejects_an_invalid_credit_card_number() {
        let mut data =
            HashMap::from([("payment_card".to_string(), string_value("4539571147647252"))]);
        let logical_types =
            HashMap::from([("payment_card".to_string(), FieldType::CreditCard)]);

        assert!(validate_credit_card_values(&mut data, &logical_types).is_err());
    }

    #[test]
    fn checks_the_network_length_and_checksum_of_bare_digits() {
        let accepted = |number: &str| {
            let mut data = HashMap::from([("payment_card".to_string(), string_value(number))]);
            let logical_types =
                HashMap::from([("payment_card".to_string(), FieldType::CreditCard)]);
            validate_credit_card_values(&mut data, &logical_types).is_ok()
        };

        for number in ["4539571147647251", "5555555555554444", "378282246310005"] {
            assert!(accepted(number), "{number:?}");
        }
        for number in [
            "4539 5711 4764 7251",
            "4539-5711-4764-7251",
            "\u{200B}4539571147647251",
            "4539571147647251\n",
            "453957114764",
            "9999999999999995",
            "not a card",
        ] {
            assert!(!accepted(number), "{number:?}");
        }
    }

    #[test]
    fn converts_an_empty_credit_card_number_to_null() {
        let mut data = HashMap::from([("payment_card".to_string(), string_value(""))]);
        let logical_types =
            HashMap::from([("payment_card".to_string(), FieldType::CreditCard)]);

        validate_credit_card_values(&mut data, &logical_types).unwrap();

        assert_eq!(data["payment_card"], Cell::Empty);
    }

    #[test]
    fn a_whitespace_only_credit_card_number_is_rejected_rather_than_nulled() {
        let mut data = HashMap::from([("payment_card".to_string(), string_value("  "))]);
        let logical_types =
            HashMap::from([("payment_card".to_string(), FieldType::CreditCard)]);

        assert!(validate_credit_card_values(&mut data, &logical_types).is_err());
    }
}
