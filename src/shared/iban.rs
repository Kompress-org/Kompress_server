use iban::{Iban, IbanLike};
use prost_types::{Value, value::Kind};
use std::collections::HashMap;
use tonic::Status;

pub fn normalize_iban(value: &str) -> Result<String, Status> {
    let iban = value
        .parse::<Iban>()
        .map_err(|error| Status::invalid_argument(format!("Invalid IBAN: {}", error)))?;

    Ok(iban.electronic_str().to_string())
}

pub fn normalize_iban_values(
    data: &mut HashMap<String, Value>,
    logical_types: &HashMap<String, String>,
) -> Result<(), Status> {
    for (column_name, field_type) in logical_types {
        if !field_type.eq_ignore_ascii_case("iban") {
            continue;
        }
        let Some(value) = data.get_mut(column_name) else {
            continue;
        };

        match &mut value.kind {
            Some(Kind::StringValue(iban)) if !iban.trim().is_empty() => {
                *iban = normalize_iban(iban).map_err(|error| {
                    Status::invalid_argument(format!(
                        "Invalid IBAN for {}: {}",
                        column_name,
                        error.message()
                    ))
                })?;
            }
            Some(Kind::StringValue(_)) => {
                value.kind = Some(Kind::NullValue(0));
            }
            Some(Kind::NullValue(_)) | None => {}
            _ => {
                return Err(Status::invalid_argument(format!(
                    "Expected a string for IBAN column '{}'",
                    column_name
                )));
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{normalize_iban, normalize_iban_values};
    use prost_types::{Value, value::Kind};
    use std::collections::HashMap;

    #[test]
    fn normalizes_paper_iban_to_electronic_format() {
        assert_eq!(
            normalize_iban("SK31 1200 0000 1987 4263 7541").unwrap(),
            "SK3112000000198742637541"
        );
    }

    #[test]
    fn rejects_invalid_iban_checksum() {
        assert!(normalize_iban("SK0012000000198742637541").is_err());
    }

    #[test]
    fn normalizes_iban_field_values() {
        let mut data = HashMap::from([(
            "bank_account".to_string(),
            Value {
                kind: Some(Kind::StringValue(
                    "SK31 1200 0000 1987 4263 7541".to_string(),
                )),
            },
        )]);
        let logical_types =
            HashMap::from([("bank_account".to_string(), "iban".to_string())]);

        normalize_iban_values(&mut data, &logical_types).unwrap();

        assert_eq!(
            data["bank_account"].kind,
            Some(Kind::StringValue("SK3112000000198742637541".to_string()))
        );
    }
}
