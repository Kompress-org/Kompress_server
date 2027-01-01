use common::field_type::FieldType;
use email_address::EmailAddress;
use std::collections::HashMap;
use tonic::Status;

use crate::catalog::shared::cell::Cell;
use super::string_values::{column_status, validate_string_values};

/// Whether `value` is one bare email address in which every character can be
/// seen. `email_address` takes every non-ASCII character, so without this an
/// address could hide one and look exactly like another. The terminal client
/// has the same check in `tui-canvas/src/email_address/mod.rs`.
pub(crate) fn is_valid_email_address(value: &str) -> bool {
    !value.chars().any(is_blank_or_invisible) && EmailAddress::is_valid(value)
}

/// Characters that take part in an address without being seen in it: blanks,
/// control and bidi characters, and everything Unicode lets a font leave out.
fn is_blank_or_invisible(character: char) -> bool {
    character.is_whitespace()
        || character.is_control()
        || matches!(
            character,
            '\u{AD}'
                | '\u{34F}'
                | '\u{61C}'
                | '\u{115F}'..='\u{1160}'
                | '\u{17B4}'..='\u{17B5}'
                | '\u{180B}'..='\u{180F}'
                | '\u{200B}'..='\u{200F}'
                | '\u{202A}'..='\u{202E}'
                | '\u{2060}'..='\u{206F}'
                | '\u{2800}'
                | '\u{3164}'
                | '\u{FE00}'..='\u{FE0F}'
                | '\u{FEFF}'
                | '\u{FFA0}'
                | '\u{FFF0}'..='\u{FFFB}'
                | '\u{1BCA0}'..='\u{1BCA3}'
                | '\u{1D173}'..='\u{1D17A}'
                | '\u{E0000}'..='\u{E0FFF}'
        )
}

pub fn validate_email_address_values(
    data: &mut HashMap<String, Cell>,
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
            if is_valid_email_address(email_address) {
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
    use super::{is_valid_email_address, validate_email_address_values};
    use crate::catalog::shared::cell::Cell;
    use std::collections::HashMap;

    fn string_value(value: &str) -> Cell {
        Cell::Text(value.to_string())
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
            data["contact_email"],
            Cell::Text("user.name+tag@example.com".to_string())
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

        assert_eq!(data["contact_email"], Cell::Empty);
    }

    #[test]
    fn a_whitespace_only_email_address_is_rejected_rather_than_nulled() {
        let mut data = HashMap::from([("contact_email".to_string(), string_value("  "))]);
        let logical_types =
            HashMap::from([("contact_email".to_string(), FieldType::EmailAddress)]);

        assert!(validate_email_address_values(&mut data, &logical_types).is_err());
    }

    #[test]
    fn a_column_rejects_an_invisible_character() {
        let mut data = HashMap::from([(
            "contact_email".to_string(),
            string_value("\u{200B}admin@firma.sk"),
        )]);
        let logical_types =
            HashMap::from([("contact_email".to_string(), FieldType::EmailAddress)]);

        assert!(validate_email_address_values(&mut data, &logical_types).is_err());
    }

    #[test]
    fn rejects_blank_and_invisible_characters_anywhere() {
        for character in [
            ' ', '\t', '\n', '\0', '\u{7F}', '\u{85}', '\u{A0}', '\u{AD}', '\u{34F}', '\u{61C}',
            '\u{200B}', '\u{200C}', '\u{200D}', '\u{200E}', '\u{200F}', '\u{2028}', '\u{202A}',
            '\u{202E}', '\u{2060}', '\u{2066}', '\u{2069}', '\u{2800}', '\u{3000}', '\u{3164}',
            '\u{FE0F}', '\u{FEFF}', '\u{E0041}',
        ] {
            for address in [
                format!("{character}admin@firma.sk"),
                format!("ad{character}min@firma.sk"),
                format!("admin@fir{character}ma.sk"),
                format!("admin@firma.sk{character}"),
            ] {
                assert!(!is_valid_email_address(&address), "{address:?}");
            }
        }
    }

    #[test]
    fn rejects_an_address_that_is_not_bare() {
        assert!(!is_valid_email_address("Admin <admin@firma.sk>"));
        assert!(!is_valid_email_address("\"first last\"@firma.sk"));
    }

    #[test]
    fn accepts_visible_international_characters() {
        for address in [
            "čšěř@example.com",
            "c\u{30C}islo@firma.sk",
            "info@účtovníctvo.sk",
            "用户@例子.公司",
            "😀@firma.sk",
            "\"first.last\"@firma.sk",
        ] {
            assert!(is_valid_email_address(address), "{address:?}");
        }
    }

    #[test]
    fn checks_host_names_and_ip_addresses() {
        for address in ["user@localhost", "user@[127.0.0.1]", "user@[IPv6:::1]"] {
            assert!(is_valid_email_address(address), "{address:?}");
        }
        for address in ["user@my_host.sk", "user@[127.0.0.256]", "user@[firma.sk]"] {
            assert!(!is_valid_email_address(address), "{address:?}");
        }
    }
}
