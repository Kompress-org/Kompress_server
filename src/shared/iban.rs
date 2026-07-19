use iban::{Iban, IbanLike};
use prost_types::{Value, value::Kind};
use std::collections::HashMap;
use tonic::Status;

pub struct NormalizedIban {
    pub electronic: String,
    pub country: String,
    pub bban: String,
    pub bank_identifier: Option<String>,
    pub branch_identifier: Option<String>,
}

pub fn normalize_iban(value: &str) -> Result<NormalizedIban, Status> {
    let compact = value
        .chars()
        .filter(|character| !character.is_whitespace())
        .map(|character| character.to_ascii_uppercase())
        .collect::<String>();
    let iban = compact
        .parse::<Iban>()
        .map_err(|error| Status::invalid_argument(format!("Invalid IBAN: {}", error)))?;

    Ok(NormalizedIban {
        electronic: iban.electronic_str().to_string(),
        country: iban.country_code().to_string(),
        bban: iban.bban().to_string(),
        bank_identifier: iban.bank_identifier().map(str::to_string),
        branch_identifier: iban.branch_identifier().map(str::to_string),
    })
}

pub fn enrich_iban_values(
    data: &mut HashMap<String, Value>,
    logical_types: &HashMap<String, String>,
) -> Result<(), Status> {
    for (column_name, field_type) in logical_types {
        if matches!(
            field_type.to_ascii_lowercase().as_str(),
            "iban_country" | "iban_bban" | "iban_bank_identifier" | "iban_branch_identifier"
        ) {
            data.remove(column_name);
        }
    }

    for (column_name, field_type) in logical_types {
        if !field_type.eq_ignore_ascii_case("iban") {
            continue;
        }
        let Some(value) = data.get(column_name).cloned() else {
            continue;
        };

        match value.kind {
            Some(Kind::StringValue(iban)) if !iban.trim().is_empty() => {
                let normalized = normalize_iban(&iban).map_err(|error| {
                    Status::invalid_argument(format!(
                        "Invalid IBAN for {}: {}",
                        column_name,
                        error.message()
                    ))
                })?;
                data.insert(column_name.clone(), string_value(normalized.electronic));
                data.insert(
                    format!("{}_country", column_name),
                    string_value(normalized.country),
                );
                data.insert(
                    format!("{}_bban", column_name),
                    string_value(normalized.bban),
                );
                data.insert(
                    format!("{}_bank_identifier", column_name),
                    optional_string_value(normalized.bank_identifier),
                );
                data.insert(
                    format!("{}_branch_identifier", column_name),
                    optional_string_value(normalized.branch_identifier),
                );
            }
            Some(Kind::StringValue(_)) => {
                data.insert(column_name.clone(), null_value());
                clear_companion_values(data, column_name);
            }
            Some(Kind::NullValue(_)) | None => {
                clear_companion_values(data, column_name);
            }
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

fn clear_companion_values(data: &mut HashMap<String, Value>, column_name: &str) {
    for suffix in ["country", "bban", "bank_identifier", "branch_identifier"] {
        data.insert(format!("{}_{}", column_name, suffix), null_value());
    }
}

fn string_value(value: String) -> Value {
    Value {
        kind: Some(Kind::StringValue(value)),
    }
}

fn optional_string_value(value: Option<String>) -> Value {
    value.map(string_value).unwrap_or_else(null_value)
}

fn null_value() -> Value {
    Value {
        kind: Some(Kind::NullValue(0)),
    }
}

#[cfg(test)]
mod tests {
    use super::{enrich_iban_values, normalize_iban};
    use prost_types::{Value, value::Kind};
    use std::collections::HashMap;

    #[test]
    fn normalizes_paper_iban_to_electronic_format() {
        assert_eq!(
            normalize_iban(" sk31  1200 0000 1987 4263 7541 ")
                .unwrap()
                .electronic,
            "SK3112000000198742637541"
        );
    }

    #[test]
    fn rejects_invalid_iban_checksum() {
        assert!(normalize_iban("SK0012000000198742637541").is_err());
    }

    #[test]
    fn enriches_iban_field_values() {
        let mut data = HashMap::from([
            (
                "bank_account".to_string(),
                Value {
                    kind: Some(Kind::StringValue(
                        "SK31 1200 0000 1987 4263 7541".to_string(),
                    )),
                },
            ),
            (
                "bank_account_country".to_string(),
                Value {
                    kind: Some(Kind::StringValue("forged".to_string())),
                },
            ),
        ]);
        let logical_types = HashMap::from([
            ("bank_account".to_string(), "iban".to_string()),
            (
                "bank_account_country".to_string(),
                "iban_country".to_string(),
            ),
            (
                "bank_account_bban".to_string(),
                "iban_bban".to_string(),
            ),
            (
                "bank_account_bank_identifier".to_string(),
                "iban_bank_identifier".to_string(),
            ),
            (
                "bank_account_branch_identifier".to_string(),
                "iban_branch_identifier".to_string(),
            ),
        ]);

        enrich_iban_values(&mut data, &logical_types).unwrap();

        assert_eq!(
            data["bank_account"].kind,
            Some(Kind::StringValue("SK3112000000198742637541".to_string()))
        );
        assert_eq!(
            data["bank_account_country"].kind,
            Some(Kind::StringValue("SK".to_string()))
        );
        assert_eq!(
            data["bank_account_bban"].kind,
            Some(Kind::StringValue("12000000198742637541".to_string()))
        );
        assert_eq!(
            data["bank_account_bank_identifier"].kind,
            Some(Kind::StringValue("1200".to_string()))
        );
        assert_eq!(
            data["bank_account_branch_identifier"].kind,
            Some(Kind::NullValue(0))
        );
    }
}
