use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::{ColumnNames, PhysicalRow};
use rust_decimal::Decimal;
use tonic::Status;

use super::CurrencyCode;

pub const ACTIVE_RATE_INDEX: &str = "custom_exchange_rates_active_quote";

pub(crate) fn duplicate_custom_rate_status(error: &sqlx::Error) -> Option<Status> {
    let error = error.as_database_error()?;
    (error.code().as_deref() == Some("23505") && error.constraint() == Some(ACTIVE_RATE_INDEX))
        .then(|| crate::i18n::status(tonic::Code::AlreadyExists, "server-e3852181b606"))
}

pub(crate) fn validate_custom_rate_post_input(
    data: &PhysicalRow<Cell>,
    names: &ColumnNames,
) -> Result<(), Status> {
    validate_date(required(data, names, "rate_date")?)?;
    validate_currency(
        required(data, names, "accounting_currency")?,
        names,
        "accounting_currency",
    )?;
    validate_units(
        required(data, names, "accounting_units")?,
        names,
        "accounting_units",
    )?;
    validate_currency(
        required(data, names, "foreign_currency")?,
        names,
        "foreign_currency",
    )?;
    validate_units(
        required(data, names, "foreign_units")?,
        names,
        "foreign_units",
    )
}

pub(crate) fn validate_custom_rate_put_input(
    data: &PhysicalRow<Cell>,
    names: &ColumnNames,
) -> Result<(), Status> {
    for (field, validator) in [
        (
            "accounting_currency",
            validate_currency as fn(&Cell, &ColumnNames, &str) -> Result<(), Status>,
        ),
        ("foreign_currency", validate_currency),
        ("accounting_units", validate_units),
        ("foreign_units", validate_units),
    ] {
        if data.contains_key(field) {
            validator(required(data, names, field)?, names, field)?;
        }
    }
    if data.contains_key("rate_date") {
        validate_date(required(data, names, "rate_date")?)?;
    }
    Ok(())
}

fn required<'a>(
    data: &'a PhysicalRow<Cell>,
    names: &ColumnNames,
    field: &str,
) -> Result<&'a Cell, Status> {
    match data.get(field) {
        Some(value) if !value.is_empty() => Ok(value),
        _ => Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-63eac22b0b25",
            &[("v0", names.alias(field)?.to_string())],
        )),
    }
}
fn wrong_kind(names: &ColumnNames, field: &str) -> Status {
    match names.alias(field) {
        Ok(label) => crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-ab5c49885795",
            &[("v0", label.to_string())],
        ),
        Err(status) => status,
    }
}
fn validate_date(value: &Cell) -> Result<(), Status> {
    let invalid = || crate::i18n::status(tonic::Code::InvalidArgument, "server-9d0407511b22");
    let Cell::Temporal(value) = value else {
        return Err(invalid());
    };
    crate::column_types::temporal::parse_civil_date(value, "Date")
        .map(|_| ())
        .map_err(|_| invalid())
}
fn validate_currency(value: &Cell, names: &ColumnNames, field: &str) -> Result<(), Status> {
    let Cell::Text(value) = value else {
        return Err(wrong_kind(names, field));
    };
    CurrencyCode::from_user_input(value)
        .map(|_| ())
        .map_err(|_| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-c729efccbf2f",
                &[("v0", format!("{}", field))],
            )
        })
}
fn validate_units(value: &Cell, names: &ColumnNames, field: &str) -> Result<(), Status> {
    let Cell::Decimal(units) = value else {
        return Err(wrong_kind(names, field));
    };
    if *units <= Decimal::ZERO {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-d36a558f04da",
            &[("v0", format!("{}", field))],
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn names() -> ColumnNames {
        let mut names = ColumnNames::default();
        for (alias, physical) in [
            ("rate_date", "rate_date"),
            ("accounting_currency", "accounting_currency"),
            ("accounting_units", "accounting_units"),
            ("foreign_currency", "foreign_currency"),
            ("foreign_units", "foreign_units"),
        ] {
            names.insert(alias, physical).unwrap();
        }
        names
    }

    fn row(names: &ColumnNames, values: &[(&str, &str)]) -> PhysicalRow<Cell> {
        PhysicalRow::from_public(
            values
                .iter()
                .map(|(key, value)| {
                    let cell = match names.physical(key).unwrap() {
                        "rate_date" => Cell::Temporal(value.to_string()),
                        "accounting_units" | "foreign_units" => {
                            Cell::Decimal(value.parse().unwrap())
                        }
                        _ => Cell::Text(value.to_string()),
                    };
                    (key.to_string(), cell)
                })
                .collect(),
            names,
            &[],
        )
        .unwrap()
    }

    #[test]
    fn custom_rate_post_validates_physical_keys_and_reports_public_labels() {
        let names = names();
        let mut data = row(
            &names,
            &[
                ("rate_date", "2026-09-04"),
                ("accounting_currency", "EUR"),
                ("accounting_units", "1"),
                ("foreign_currency", "USD"),
                ("foreign_units", "1.1"),
            ],
        );
        validate_custom_rate_post_input(&data, &names).unwrap();
        data.remove(names.physical("rate_date").unwrap());
        let error = validate_custom_rate_post_input(&data, &names).unwrap_err();
        assert_eq!(
            error.message(),
            "Validation failed for column 'rate_date': value is required"
        );
    }

    #[test]
    fn custom_rate_validation_uses_physical_keys_after_alias_resolution() {
        let mut names = ColumnNames::default();
        for (alias, physical) in [
            ("Date", "rate_date"),
            ("Currency", "accounting_currency"),
            ("foreign_units", "accounting_units"),
            ("Foreign currency", "foreign_currency"),
            ("7", "foreign_units"),
        ] {
            names.insert(alias, physical).unwrap();
        }
        let data = row(
            &names,
            &[
                ("Date", "2026-09-20"),
                ("Currency", "EUR"),
                ("foreign_units", "1"),
                ("Foreign currency", "USD"),
                ("7", "1.2"),
            ],
        );
        validate_custom_rate_post_input(&data, &names).unwrap();
        assert!(validate_custom_rate_put_input(&row(&names, &[("7", "0")]), &names).is_err());
        for values in [vec![("unknown", "1")], vec![("7", "1"), (" 7 ", "2")]] {
            let public = values
                .into_iter()
                .map(|(key, value)| (key.into(), Cell::Text(value.into())))
                .collect::<HashMap<String, Cell>>();
            assert!(PhysicalRow::from_public(public, &names, &[]).is_err());
        }
    }

    #[test]
    fn custom_rate_put_checks_supplied_physical_fields() {
        let names = names();
        let empty = PhysicalRow::from_public(HashMap::new(), &names, &[]).unwrap();
        validate_custom_rate_put_input(&empty, &names).unwrap();
        validate_custom_rate_put_input(&row(&names, &[("foreign_units", "1.2")]), &names).unwrap();
        for (field, value) in [
            ("rate_date", "invalid"),
            ("accounting_units", "0"),
            ("foreign_units", "-1"),
            ("accounting_currency", "INVALID"),
            ("foreign_currency", "INVALID"),
        ] {
            let error = validate_custom_rate_put_input(&row(&names, &[(field, value)]), &names)
                .unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            assert!(error.message().contains(field));
        }
    }
}
