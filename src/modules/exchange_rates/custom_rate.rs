use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use prost_types::{Value, value::Kind};
use rust_decimal::Decimal;
use sqlx::{PgConnection, Postgres, Row, Transaction};
use crate::catalog::shared::row_data::{ColumnNames, PhysicalRow};
use tonic::Status;

use super::{
    ConversionRate, CurrencyCode, DirectConversion, DirectConversionContext, DirectQuote,
    ExchangeRateError, source,
};
use crate::modules::exchange_rates::CUSTOM_EXCHANGE_RATES_TABLE_NAME;
use crate::column_types::money::{IsoMoney, parse_decimal_exact};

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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CustomRateObservation {
    pub table_definition_id: i64,
    pub record_id: i64,
    pub row_revision: i64,
    pub rate_date: Date,
    pub quote: DirectQuote,
    pub note: String,
}

pub async fn convert_with_custom_rate(
    pool: &sqlx::PgPool,
    profile_name: &str,
    original_money: IsoMoney,
    context: DirectConversionContext,
) -> Result<DirectConversion, ExchangeRateError> {
    let profile = sqlx::query("SELECT accounting_currency FROM schemas WHERE name = $1")
        .bind(profile_name)
        .fetch_optional(pool)
        .await?
        .ok_or_else(|| ExchangeRateError::UnknownProfile {
            profile: profile_name.to_string(),
        })?;
    let selected = crate::capabilities::for_profile(pool, profile_name).await
        .map_err(|error| ExchangeRateError::Database(error.to_string()))?;
    if !selected.contains("exchange_rates") {
        return Err(ExchangeRateError::ModuleDisabled);
    }
    let profile: String = profile.try_get("accounting_currency")?;
    let accounting = CurrencyCode::from_stored_code(&profile)?;
    let foreign = CurrencyCode::from_iso(original_money.currency());
    if accounting == foreign {
        return Ok(DirectConversion {
            original_money,
            accounting_money: original_money.into(),
            rounding: common::proto::komp_ac::table_definition::MoneyRounding::None,
            context,
            rate: ConversionRate::SameCurrency,
            selection_reason: String::new(),
            source_id: String::new(),
        });
    }
    let mut connection = pool.acquire().await?;
    let (source_id, _) = super::settings::resolve_profile_source(
        &mut connection,
        profile_name,
        accounting,
        foreign,
        None,
    )
    .await?;
    convert_with_custom_rate_on_connection(
        &mut connection,
        profile_name,
        &source_id,
        accounting,
        original_money,
        context,
    )
    .await
}

pub(crate) async fn convert_with_custom_rate_on_connection(
    connection: &mut PgConnection,
    profile_name: &str,
    source_id: &str,
    accounting_currency: CurrencyCode,
    original_money: IsoMoney,
    context: DirectConversionContext,
) -> Result<DirectConversion, ExchangeRateError> {
    let foreign_currency = CurrencyCode::from_iso(original_money.currency());
    let provider = source(source_id).ok_or_else(|| {
        ExchangeRateError::InvalidRateSelection(format!(
            "Exchange-rate source '{source_id}' is not registered"
        ))
    })?;
    let rate_date = provider.required_rate_date(context)?;
    let custom = custom_rate_on_connection(
        connection,
        profile_name,
        accounting_currency,
        foreign_currency,
        rate_date,
    )
    .await?
    .ok_or_else(|| ExchangeRateError::CustomRateNotEntered {
        currency: foreign_currency.code().to_string(),
        date: rate_date,
    })?;
    let accounting_money = custom.quote.convert(original_money)?;
    Ok(DirectConversion {
        original_money,
        accounting_money,
        rounding: common::proto::komp_ac::table_definition::MoneyRounding::None,
        context,
        rate: ConversionRate::SavedCustom(custom),
        selection_reason: String::new(),
        source_id: source_id.to_string(),
    })
}

async fn custom_rate_on_connection(
    connection: &mut PgConnection,
    profile_name: &str,
    accounting_currency: CurrencyCode,
    foreign_currency: CurrencyCode,
    rate_date: Date,
) -> Result<Option<CustomRateObservation>, ExchangeRateError> {
    let definition_id = definition_id(connection, profile_name).await?;
    let columns = physical_columns(&mut *connection, definition_id)
        .await
        .map_err(|status| ExchangeRateError::InvalidCustomRate {
            currency: foreign_currency.code().to_string(),
            date: rate_date,
            reason: status.message().to_string(),
        })?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT id, row_revision, {accounting_units} AS accounting_units,
                  {foreign_units} AS foreign_units, COALESCE({note}, '') AS note
           FROM {}.{} WHERE {rate_date} = $1 AND {accounting_currency} = $2
             AND {foreign_currency} = $3 AND deleted = FALSE"#,
        quote_identifier(profile_name),
        quote_identifier(CUSTOM_EXCHANGE_RATES_TABLE_NAME),
        rate_date = quote_identifier(&columns.rate_date),
        accounting_currency = quote_identifier(&columns.accounting_currency),
        accounting_units = quote_identifier(&columns.accounting_units),
        foreign_currency = quote_identifier(&columns.foreign_currency),
        foreign_units = quote_identifier(&columns.foreign_units),
        note = quote_identifier(&columns.note)
    )))
    .bind(rate_date.to_sqlx())
    .bind(accounting_currency.code())
    .bind(foreign_currency.code())
    .fetch_optional(connection)
    .await?;
    let Some(row) = row else { return Ok(None) };
    let quote = DirectQuote::new(
        accounting_currency,
        crate::column_types::stored_decimal::read(&row, "accounting_units")?,
        foreign_currency,
        crate::column_types::stored_decimal::read(&row, "foreign_units")?,
    )?;
    Ok(Some(CustomRateObservation {
        table_definition_id: definition_id,
        record_id: row.try_get("id")?,
        row_revision: row.try_get("row_revision")?,
        rate_date,
        quote,
        note: row.try_get("note")?,
    }))
}

async fn definition_id(
    connection: &mut PgConnection,
    profile_name: &str,
) -> Result<i64, ExchangeRateError> {
    let schema_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(profile_name)
        .fetch_optional(&mut *connection)
        .await?
        .ok_or_else(|| ExchangeRateError::UnknownProfile {
            profile: profile_name.to_string(),
        })?;
    sqlx::query_scalar::<_, i64>(
        r#"SELECT id FROM table_definitions WHERE schema_id = $1
        AND table_name = $2 AND table_kind = 'dynamic' AND deleted = FALSE"#,
    )
    .bind(schema_id)
    .bind(CUSTOM_EXCHANGE_RATES_TABLE_NAME)
    .fetch_optional(connection)
    .await?
    .ok_or_else(|| ExchangeRateError::CustomRateTableMissing {
        profile: profile_name.to_string(),
    })
}

struct PhysicalColumns {
    rate_date: String,
    accounting_currency: String,
    accounting_units: String,
    foreign_currency: String,
    foreign_units: String,
    note: String,
}
async fn physical_columns<'e, E: sqlx::Executor<'e, Database = Postgres>>(
    executor: E,
    definition_id: i64,
) -> Result<PhysicalColumns, Status> {
    let rows = sqlx::query_as::<_, (String, String)>(r#"SELECT display_name, physical_name
        FROM table_definition_columns WHERE table_definition_id = $1 AND display_name IN
        ('rate_date','accounting_currency','accounting_units','foreign_currency','foreign_units','note')"#)
        .bind(definition_id).fetch_all(executor).await
        .map_err(|error| crate::error::internal(format!("Failed to resolve custom-rate columns: {error}")))?;
    let physical = |name: &str| {
        rows.iter()
            .find(|(display, _)| display == name)
            .map(|(_, physical)| physical.clone())
            .ok_or_else(|| {
                crate::error::internal(format!("Custom exchange-rate column '{name}' is missing"))
            })
    };
    Ok(PhysicalColumns {
        rate_date: physical("rate_date")?,
        accounting_currency: physical("accounting_currency")?,
        accounting_units: physical("accounting_units")?,
        foreign_currency: physical("foreign_currency")?,
        foreign_units: physical("foreign_units")?,
        note: physical("note")?,
    })
}
fn quote_identifier(value: &str) -> String {
    format!(r#""{}""#, value.replace('"', "\"\""))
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
