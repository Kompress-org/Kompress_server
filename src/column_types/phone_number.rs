use phonenumber::{Mode, ParseError, Type, country};
use prost_types::{Value, value::Kind};
use std::collections::HashMap;
use tonic::Status;

use crate::catalog::column_mapping::CompanionColumns;
use crate::table_definition::models::companion_role;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NormalizedPhoneNumber {
    pub e164: String,
    pub number_type: String,
    pub country: String,
    pub calling_code: u16,
}

pub fn validate_phone_country(value: &str) -> Result<country::Id, Status> {
    if value.len() != 2
        || !value
            .chars()
            .all(|character| character.is_ascii_uppercase())
    {
        return Err(Status::invalid_argument(
            "Phone country must be a canonical two-letter uppercase ISO country code such as SK",
        ));
    }
    value
        .parse::<country::Id>()
        .map_err(|_| Status::invalid_argument(format!("Unsupported phone country: {}", value)))
}

pub fn normalize_phone_number(
    value: &str,
    default_country: Option<&str>,
) -> Result<NormalizedPhoneNumber, Status> {
    let default_country = default_country.map(validate_phone_country).transpose()?;
    let number = phonenumber::parse(default_country, value).map_err(phone_parse_error)?;

    if !phonenumber::is_valid(&number) {
        let country = number.country().id().map(|id| id.as_ref().to_string());
        let national_length = number.national().to_string().len() as u16;
        if let Some(metadata) = number.metadata(&phonenumber::metadata::DATABASE) {
            let lengths = metadata
                .descriptors()
                .get(Type::Unknown)
                .map(|descriptor| descriptor.possible_length())
                .unwrap_or_default();
            if let Some(minimum) = lengths
                .first()
                .filter(|minimum| national_length < **minimum)
            {
                return Err(Status::invalid_argument(format!(
                    "Phone number is too short for {} (minimum {} digits)",
                    country.as_deref().unwrap_or("its country"),
                    minimum
                )));
            }
            if let Some(maximum) = lengths.last().filter(|maximum| national_length > **maximum) {
                return Err(Status::invalid_argument(format!(
                    "Phone number is too long for {} (maximum {} digits)",
                    country.as_deref().unwrap_or("its country"),
                    maximum
                )));
            }
            if !lengths.is_empty() && !lengths.contains(&national_length) {
                return Err(Status::invalid_argument(format!(
                    "Phone number has an invalid length for {}",
                    country.as_deref().unwrap_or("its country")
                )));
            }
        }
        return Err(Status::invalid_argument(format!(
            "Phone number is not valid for {}",
            country.as_deref().unwrap_or("its country")
        )));
    }
    if number.extension().is_some() {
        return Err(Status::invalid_argument(
            "Put the extension in the separate phone extension field",
        ));
    }

    Ok(NormalizedPhoneNumber {
        e164: phonenumber::format(&number).mode(Mode::E164).to_string(),
        number_type: phone_number_type(number.number_type(&phonenumber::metadata::DATABASE))
            .to_string(),
        country: number
            .country()
            .id()
            .map(|id| id.as_ref().to_string())
            .unwrap_or_else(|| "001".to_string()),
        calling_code: number.country().code(),
    })
}

/// Accepts an extension exactly as submitted, or rejects it.
///
/// Surrounding whitespace is not stripped: ` 204` is not an extension, and
/// silently storing it as `204` would make what was sent differ from what is
/// kept.
pub fn validate_phone_extension(value: &str) -> Result<(), Status> {
    if value.is_empty() {
        return Ok(());
    }
    if value.len() > 20 {
        return Err(Status::invalid_argument(
            "Phone extension cannot exceed 20 digits",
        ));
    }
    if !value.chars().all(|character| character.is_ascii_digit()) {
        return Err(Status::invalid_argument(
            "Phone extension must contain digits only",
        ));
    }
    Ok(())
}

/// Fills in a phone number's companion columns from the number itself.
///
/// The companions are found through `companions`, which is what the table
/// recorded when the columns were created -- not by rebuilding their names from
/// the parent's. That is what lets a phone column, or any of its companions, be
/// called whatever its table calls it.
pub fn enrich_phone_values(
    data: &mut HashMap<String, Value>,
    logical_types: &HashMap<String, String>,
    companions: &CompanionColumns,
    default_country: Option<&str>,
    require_phone_with_extension: bool,
) -> Result<(), Status> {
    let submitted_keys = data.keys().cloned().collect::<Vec<_>>();
    for key in &submitted_keys {
        let Some(field_type) = logical_types.get(key) else {
            continue;
        };
        match field_type.to_ascii_lowercase().as_str() {
            "phone_type" | "phone_country" | "phone_calling_code" => {
                data.remove(key);
            }
            "phone_extension" => {
                let value = data.get_mut(key).expect("submitted key must exist");
                match &mut value.kind {
                    Some(Kind::StringValue(extension)) => {
                        validate_phone_extension(extension)?;
                    }
                    Some(Kind::NullValue(_)) | None => {}
                    _ => {
                        return Err(Status::invalid_argument(format!(
                            "Expected a string for phone extension column '{}'",
                            key
                        )));
                    }
                }
            }
            _ => {}
        }
    }

    for (phone_name, field_type) in logical_types {
        if !field_type.eq_ignore_ascii_case("phone") {
            continue;
        }
        // Every companion the expansion creates is recorded, so a missing one
        // is a broken table rather than a table without that column.
        let companion = |role: &str| -> Result<String, Status> {
            companions
                .of(phone_name, role)
                .map(str::to_string)
                .ok_or_else(|| {
                    crate::error::internal(format!(
                        "Phone column '{phone_name}' has no recorded '{role}' column"
                    ))
                })
        };
        let extension_name = companion(companion_role::EXTENSION)?;
        let Some(phone_value) = data.get(phone_name).cloned() else {
            if require_phone_with_extension
                && data.get(&extension_name).is_some_and(nonempty_string_value)
            {
                return Err(Status::invalid_argument(format!(
                    "Phone extension '{}' requires phone number '{}'",
                    extension_name, phone_name
                )));
            }
            continue;
        };

        match phone_value.kind {
            Some(Kind::StringValue(value)) if !value.is_empty() => {
                let phone = normalize_phone_number(&value, default_country).map_err(|error| {
                    Status::invalid_argument(format!(
                        "Invalid phone number for {}: {}",
                        phone_name,
                        error.message()
                    ))
                })?;
                data.insert(phone_name.clone(), string_value(phone.e164));
                data.insert(companion(companion_role::TYPE)?, string_value(phone.number_type));
                data.insert(companion(companion_role::COUNTRY)?, string_value(phone.country));
                data.insert(
                    companion(companion_role::CALLING_CODE)?,
                    Value {
                        kind: Some(Kind::NumberValue(f64::from(phone.calling_code))),
                    },
                );
            }
            Some(Kind::StringValue(_)) | Some(Kind::NullValue(_)) | None => {
                if data.get(&extension_name).is_some_and(nonempty_string_value) {
                    return Err(Status::invalid_argument(format!(
                        "Phone extension '{}' requires a non-empty phone number '{}'",
                        extension_name, phone_name
                    )));
                }
                data.insert(phone_name.clone(), null_value());
                data.insert(extension_name, null_value());
                data.insert(companion(companion_role::TYPE)?, null_value());
                data.insert(companion(companion_role::COUNTRY)?, null_value());
                data.insert(companion(companion_role::CALLING_CODE)?, null_value());
            }
            _ => {
                return Err(Status::invalid_argument(format!(
                    "Expected a string for phone column '{}'",
                    phone_name
                )));
            }
        }
    }

    Ok(())
}

fn string_value(value: String) -> Value {
    Value {
        kind: Some(Kind::StringValue(value)),
    }
}

fn null_value() -> Value {
    Value {
        kind: Some(Kind::NullValue(0)),
    }
}

fn nonempty_string_value(value: &Value) -> bool {
    matches!(&value.kind, Some(Kind::StringValue(value)) if !value.is_empty())
}

fn phone_parse_error(error: ParseError) -> Status {
    let message = match error {
        ParseError::NoNumber => "Phone number does not contain enough digits",
        ParseError::InvalidCountryCode => "Phone number has an invalid country calling code",
        ParseError::TooShortAfterIdd | ParseError::TooShortNsn => "Phone number is too short",
        ParseError::TooLong => "Phone number is too long",
        ParseError::MalformedInteger(_) => "Phone number contains malformed digits",
    };
    Status::invalid_argument(message)
}

fn phone_number_type(number_type: Type) -> &'static str {
    match number_type {
        Type::FixedLine => "fixed_line",
        Type::Mobile => "mobile",
        Type::FixedLineOrMobile => "fixed_line_or_mobile",
        Type::TollFree => "toll_free",
        Type::PremiumRate => "premium_rate",
        Type::SharedCost => "shared_cost",
        Type::PersonalNumber => "personal_number",
        Type::Voip => "voip",
        Type::Pager => "pager",
        Type::Uan => "uan",
        Type::Emergency => "emergency",
        Type::Voicemail => "voicemail",
        Type::ShortCode => "short_code",
        Type::StandardRate => "standard_rate",
        Type::Carrier => "carrier",
        Type::NoInternational => "no_international",
        Type::Unknown => "unknown",
    }
}

#[cfg(test)]
mod tests {
    use super::{
        enrich_phone_values, normalize_phone_number, validate_phone_country,
        validate_phone_extension,
    };
    use prost_types::{Value, value::Kind};
    use std::collections::HashMap;
    use crate::catalog::column_mapping::{CompanionColumns, TableColumnMapping};

    /// Builds the recorded companion relationships a table would carry, so the
    /// enrichment can be tested under names of the caller's choosing.
    fn companions(parent: &str, roles: &[(&str, &str)]) -> CompanionColumns {
        let mut mappings = vec![TableColumnMapping {
            id: 1,
            ordinal: 1,
            physical_name: "1".to_string(),
            display_name: parent.to_string(),
            field_type: crate::catalog::column_mapping::FieldType::from_stored("text"),
            rounding: "none".to_string(),
            currency: None,
            generated_from_physical_column: None,
            generated_role: None,
        }];
        for (index, (role, name)) in roles.iter().enumerate() {
            mappings.push(TableColumnMapping {
                id: index as i64 + 2,
                ordinal: index as i32 + 2,
                physical_name: (index + 2).to_string(),
                display_name: (*name).to_string(),
                field_type: crate::catalog::column_mapping::FieldType::from_stored("text"),
                rounding: "none".to_string(),
                currency: None,
                generated_from_physical_column: Some("1".to_string()),
                generated_role: Some((*role).to_string()),
            });
        }
        CompanionColumns::from_mappings(&mappings)
    }


    #[test]
    fn normalizes_international_phone_number_to_e164() {
        assert_eq!(
            normalize_phone_number("+421 900 123 456", None)
                .unwrap()
                .e164,
            "+421900123456"
        );
    }

    #[test]
    fn uses_default_country_for_national_number() {
        let number = normalize_phone_number("0905 123 456", Some("SK")).unwrap();

        assert_eq!(number.e164, "+421905123456");
        assert_eq!(number.country, "SK");
        assert_eq!(number.calling_code, 421);
        assert_eq!(number.number_type, "mobile");
    }

    #[test]
    fn rejects_invalid_phone_number() {
        assert!(normalize_phone_number("+421 1", None).is_err());
    }

    #[test]
    fn country_and_extension_are_accepted_or_rejected_but_never_rewritten() {
        assert_eq!(validate_phone_country("SK").unwrap().as_ref(), "SK");
        for country in ["sk", "Sk", " SK", "SK ", "S", "SVK"] {
            assert!(
                validate_phone_country(country).is_err(),
                "unexpectedly accepted {country:?}"
            );
        }

        assert!(validate_phone_extension("204").is_ok());
        assert!(validate_phone_extension("").is_ok());
        for extension in [" 204", "204 ", " 204 ", "20A", "2 04"] {
            assert!(
                validate_phone_extension(extension).is_err(),
                "unexpectedly accepted {extension:?}"
            );
        }
    }

    #[test]
    fn enriches_phone_companion_values() {
        let mut data = HashMap::from([
            (
                "mobil".to_string(),
                Value {
                    kind: Some(Kind::StringValue("0905 123 456".to_string())),
                },
            ),
            (
                "klapka".to_string(),
                Value {
                    kind: Some(Kind::StringValue("204".to_string())),
                },
            ),
        ]);
        let logical_types = HashMap::from([
            ("mobil".to_string(), "phone".to_string()),
            ("klapka".to_string(), "phone_extension".to_string()),
            ("druh".to_string(), "phone_type".to_string()),
            ("krajina".to_string(), "phone_country".to_string()),
            ("predvolba".to_string(), "phone_calling_code".to_string()),
        ]);

        let companions = companions(
            "mobil",
            &[
                ("extension", "klapka"),
                ("type", "druh"),
                ("country", "krajina"),
                ("calling_code", "predvolba"),
            ],
        );

        enrich_phone_values(&mut data, &logical_types, &companions, Some("SK"), true).unwrap();

        assert_eq!(
            data["mobil"].kind,
            Some(Kind::StringValue("+421905123456".to_string()))
        );
        assert_eq!(
            data["klapka"].kind,
            Some(Kind::StringValue("204".to_string()))
        );
        assert_eq!(
            data["druh"].kind,
            Some(Kind::StringValue("mobile".to_string()))
        );
        assert_eq!(
            data["krajina"].kind,
            Some(Kind::StringValue("SK".to_string()))
        );
        assert_eq!(
            data["predvolba"].kind,
            Some(Kind::NumberValue(421.0))
        );
    }
}
