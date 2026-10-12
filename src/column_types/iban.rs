use iban::{Iban, IbanLike};
use prost_types::{Value, value::Kind};
use std::collections::HashMap;
use tonic::Status;

use crate::catalog::shared::column_mapping::CompanionColumns;
use crate::table_definition::models::companion_role;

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
    let iban = compact.parse::<Iban>().map_err(|error| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-a325201f891b",
            &[("detail0", format!("{}", error))],
        )
    })?;

    Ok(NormalizedIban {
        electronic: iban.electronic_str().to_string(),
        country: iban.country_code().to_string(),
        bban: iban.bban().to_string(),
        bank_identifier: iban.bank_identifier().map(str::to_string),
        branch_identifier: iban.branch_identifier().map(str::to_string),
    })
}

/// Fills in an IBAN's companion columns from the IBAN itself.
///
/// The companions are found through `companions` -- what the table recorded
/// when the columns were created -- so neither the IBAN column nor any of its
/// companions has to keep the name it was given by default.
pub fn enrich_iban_values(
    data: &mut HashMap<String, Value>,
    logical_types: &HashMap<String, String>,
    companions: &CompanionColumns,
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
        // Every companion the expansion creates is recorded, so a missing one
        // is a broken table rather than a table without that column.
        let companion = |role: &str| -> Result<String, Status> {
            companions
                .of(column_name, role)
                .map(str::to_string)
                .ok_or_else(|| {
                    crate::error::internal(format!(
                        "IBAN column '{column_name}' has no recorded '{role}' column"
                    ))
                })
        };

        match value.kind {
            Some(Kind::StringValue(iban)) if !iban.is_empty() => {
                let normalized = normalize_iban(&iban).map_err(|error| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-aa055213d17a",
                        &[
                            ("v0", format!("{}", column_name)),
                            ("v1", format!("{}", error.message())),
                        ],
                    )
                })?;
                data.insert(column_name.clone(), string_value(normalized.electronic));
                data.insert(
                    companion(companion_role::COUNTRY)?,
                    string_value(normalized.country),
                );
                data.insert(
                    companion(companion_role::BBAN)?,
                    string_value(normalized.bban),
                );
                data.insert(
                    companion(companion_role::BANK_IDENTIFIER)?,
                    optional_string_value(normalized.bank_identifier),
                );
                data.insert(
                    companion(companion_role::BRANCH_IDENTIFIER)?,
                    optional_string_value(normalized.branch_identifier),
                );
            }
            Some(Kind::StringValue(_)) => {
                data.insert(column_name.clone(), null_value());
                clear_companion_values(data, companions, column_name);
            }
            Some(Kind::NullValue(_)) | None => {
                clear_companion_values(data, companions, column_name);
            }
            _ => {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-8dc6fc21e0c1",
                    &[("v0", format!("{}", column_name))],
                ));
            }
        }
    }

    Ok(())
}

/// Clears every companion of `column_name`, whatever each one is called.
fn clear_companion_values(
    data: &mut HashMap<String, Value>,
    companions: &CompanionColumns,
    column_name: &str,
) {
    for companion in companions
        .all_of(column_name)
        .map(str::to_string)
        .collect::<Vec<_>>()
    {
        data.insert(companion, null_value());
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
    use crate::catalog::shared::column_mapping::{CompanionColumns, TableColumnMapping};
    use prost_types::{Value, value::Kind};
    use std::collections::HashMap;

    /// Builds the recorded companion relationships a table would carry, so the
    /// enrichment can be tested under names of the caller's choosing.
    fn companions(parent: &str, roles: &[(&str, &str)]) -> CompanionColumns {
        let mut mappings = vec![TableColumnMapping {
            id: 1,
            ordinal: 1,
            physical_name: parent.to_string(),
            display_name: parent.to_string(),
            field_type: "text".to_string(),
            rounding: common::money::MoneyRounding::None,
            currency: None,
            generated_from_physical_column: None,
            generated_role: None,
        }];
        for (index, (role, name)) in roles.iter().enumerate() {
            mappings.push(TableColumnMapping {
                id: index as i64 + 2,
                ordinal: index as i32 + 2,
                physical_name: (*name).to_string(),
                display_name: (*name).to_string(),
                field_type: "text".to_string(),
                rounding: common::money::MoneyRounding::None,
                currency: None,
                generated_from_physical_column: Some(parent.to_string()),
                generated_role: Some((*role).to_string()),
            });
        }
        CompanionColumns::from_mappings(&mappings)
    }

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
                "ucet".to_string(),
                Value {
                    kind: Some(Kind::StringValue(
                        "SK31 1200 0000 1987 4263 7541".to_string(),
                    )),
                },
            ),
            (
                "krajina".to_string(),
                Value {
                    kind: Some(Kind::StringValue("forged".to_string())),
                },
            ),
        ]);
        let logical_types = HashMap::from([
            ("ucet".to_string(), "iban".to_string()),
            ("krajina".to_string(), "iban_country".to_string()),
            ("bban".to_string(), "iban_bban".to_string()),
            ("banka".to_string(), "iban_bank_identifier".to_string()),
            ("pobocka".to_string(), "iban_branch_identifier".to_string()),
        ]);

        let companions = companions(
            "ucet",
            &[
                ("country", "krajina"),
                ("bban", "bban"),
                ("bank_identifier", "banka"),
                ("branch_identifier", "pobocka"),
            ],
        );

        enrich_iban_values(&mut data, &logical_types, &companions).unwrap();

        assert_eq!(
            data["ucet"].kind,
            Some(Kind::StringValue("SK3112000000198742637541".to_string()))
        );
        assert_eq!(
            data["krajina"].kind,
            Some(Kind::StringValue("SK".to_string()))
        );
        assert_eq!(
            data["bban"].kind,
            Some(Kind::StringValue("12000000198742637541".to_string()))
        );
        assert_eq!(
            data["banka"].kind,
            Some(Kind::StringValue("1200".to_string()))
        );
        assert_eq!(data["pobocka"].kind, Some(Kind::NullValue(0)));
    }

    #[test]
    fn only_an_empty_iban_clears_the_column_and_whitespace_is_rejected() {
        let logical_types = HashMap::from([("ucet".to_string(), "iban".to_string())]);
        let companions = companions(
            "ucet",
            &[
                ("country", "krajina"),
                ("bban", "bban"),
                ("bank_identifier", "banka"),
                ("branch_identifier", "pobocka"),
            ],
        );

        let mut empty = HashMap::from([(
            "ucet".to_string(),
            Value {
                kind: Some(Kind::StringValue(String::new())),
            },
        )]);
        enrich_iban_values(&mut empty, &logical_types, &companions).unwrap();
        assert_eq!(empty["ucet"].kind, Some(Kind::NullValue(0)));

        let mut blank = HashMap::from([(
            "ucet".to_string(),
            Value {
                kind: Some(Kind::StringValue("  ".to_string())),
            },
        )]);
        assert!(enrich_iban_values(&mut blank, &logical_types, &companions).is_err());
    }
}
