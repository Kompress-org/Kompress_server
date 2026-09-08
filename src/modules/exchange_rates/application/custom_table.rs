use jiff::civil::Date;
use prost_types::{Value, value::Kind};
use rust_decimal::Decimal;
use sqlx::{Postgres, Transaction};
use crate::catalog::shared::row_data::{ColumnNames, PhysicalRow};
use tonic::Status;

use super::CurrencyCode;
use crate::modules::exchange_rates::CUSTOM_EXCHANGE_RATES_TABLE_NAME;
use crate::column_types::money::parse_decimal_exact;

use super::super::rates::custom::physical_columns;

pub const ACTIVE_RATE_INDEX: &str = "custom_exchange_rates_active_quote";

pub(crate) async fn constrain_custom_rate_table(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_definition_id: i64,
) -> Result<(), Status> {
    let columns = physical_columns(&mut **tx, table_definition_id).await?;
    let sql = crate::table_definition::managed_table::active_unique_index_sql(
        ACTIVE_RATE_INDEX,
        profile_name,
        CUSTOM_EXCHANGE_RATES_TABLE_NAME,
        &[
            &columns.rate_date,
            &columns.accounting_currency,
            &columns.foreign_currency,
        ],
        None,
    );
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to constrain custom exchange rates: {error}"
            ))
        })?;
    Ok(())
}

pub(crate) fn duplicate_custom_rate_status(error: &sqlx::Error) -> Option<Status> {
    let error = error.as_database_error()?;
    (error.code().as_deref() == Some("23505") && error.constraint() == Some(ACTIVE_RATE_INDEX))
        .then(|| {
            Status::already_exists(
                "An active custom quote already exists for that date and currency pair",
            )
        })
}

pub(crate) fn validate_custom_rate_post_input(data: &PhysicalRow<Value>, names: &ColumnNames) -> Result<(), Status> {
    validate_date(required_string(data, names, "rate_date")?)?;
    validate_currency(
        required_string(data, names, "accounting_currency")?,
        "accounting_currency",
    )?;
    validate_units(
        required_string(data, names, "accounting_units")?,
        "accounting_units",
    )?;
    validate_currency(
        required_string(data, names, "foreign_currency")?,
        "foreign_currency",
    )?;
    validate_units(required_string(data, names, "foreign_units")?, "foreign_units")
}

pub(crate) fn validate_custom_rate_put_input(data: &PhysicalRow<Value>, names: &ColumnNames) -> Result<(), Status> {
    for (field, validator) in [
        (
            "accounting_currency",
            validate_currency as fn(&str, &str) -> Result<(), Status>,
        ),
        ("foreign_currency", validate_currency),
    ] {
        if data.contains_key(names.physical(field)?) {
            validator(required_string(data, names, field)?, field)?;
        }
    }
    for field in ["accounting_units", "foreign_units"] {
        if data.contains_key(names.physical(field)?) {
            validate_units(required_string(data, names, field)?, field)?;
        }
    }
    if data.contains_key(names.physical("rate_date")?) {
        validate_date(required_string(data, names, "rate_date")?)?;
    }
    Ok(())
}

fn required_string<'a>(data: &'a PhysicalRow<Value>, names: &ColumnNames, field: &str) -> Result<&'a str, Status> {
    match data.get(names.physical(field)?).and_then(|value| value.kind.as_ref()) {
        Some(Kind::StringValue(value)) if !value.is_empty() => Ok(value),
        Some(Kind::StringValue(_)) | Some(Kind::NullValue(_)) | None => {
            Err(Status::invalid_argument(format!(
                "Validation failed for column '{field}': value is required"
            )))
        }
        _ => Err(Status::invalid_argument(format!(
            "Expected a string for column '{field}'"
        ))),
    }
}
fn validate_date(value: &str) -> Result<(), Status> {
    Date::strptime("%Y-%m-%d", value).map(|_| ()).map_err(|_| {
        Status::invalid_argument("rate_date must be a valid date in YYYY-MM-DD format")
    })
}
fn validate_currency(value: &str, field: &str) -> Result<(), Status> {
    CurrencyCode::from_user_input(value)
        .map(|_| ())
        .map_err(|_| {
            Status::invalid_argument(format!("{field} must be a recognized uppercase ISO code"))
        })
}
fn validate_units(value: &str, field: &str) -> Result<(), Status> {
    let units = parse_decimal_exact(value).map_err(|_| {
        Status::invalid_argument(format!("{field} must be an exact decimal string"))
    })?;
    if units <= Decimal::ZERO {
        return Err(Status::invalid_argument(format!(
            "{field} must be greater than zero"
        )));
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
            ("rate_date", "7"), ("accounting_currency", "2"),
            ("accounting_units", "9"), ("foreign_currency", "4"),
            ("foreign_units", "12"),
        ] {
            names.insert(alias, physical).unwrap();
        }
        names
    }

    fn row(names: &ColumnNames, values: &[(&str, &str)]) -> PhysicalRow<Value> {
        PhysicalRow::from_public(values.iter().map(|(key, value)| (
            key.to_string(), Value { kind: Some(Kind::StringValue(value.to_string())) },
        )).collect(), names, &[]).unwrap()
    }

    #[test]
    fn custom_rate_post_validates_physical_keys_and_reports_public_labels() {
        let names = names();
        let mut data = row(&names, &[
            ("rate_date", "2026-09-04"), ("accounting_currency", "EUR"),
            ("accounting_units", "1"), ("foreign_currency", "USD"),
            ("foreign_units", "1.1"),
        ]);
        validate_custom_rate_post_input(&data, &names).unwrap();
        data.remove(names.physical("rate_date").unwrap());
        let error = validate_custom_rate_post_input(&data, &names).unwrap_err();
        assert_eq!(error.message(), "Validation failed for column 'rate_date': value is required");
    }

    #[test]
    fn custom_rate_put_checks_supplied_physical_fields() {
        let names = names();
        let empty = PhysicalRow::from_public(HashMap::new(), &names, &[]).unwrap();
        validate_custom_rate_put_input(&empty, &names).unwrap();
        validate_custom_rate_put_input(&row(&names, &[("foreign_units", "1.2")]), &names).unwrap();
        for (field, value) in [
            ("rate_date", "invalid"), ("accounting_units", "0"),
            ("foreign_units", "-1"), ("accounting_currency", "INVALID"),
            ("foreign_currency", "INVALID"),
        ] {
            let error = validate_custom_rate_put_input(&row(&names, &[(field, value)]), &names).unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            assert!(error.message().contains(field));
        }
    }
}
