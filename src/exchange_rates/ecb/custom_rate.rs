use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use prost_types::{Value, value::Kind};
use rust_decimal::Decimal;
use sqlx::{PgConnection, PgPool, Postgres, Row, Transaction};
use std::collections::HashMap;
use tonic::Status;

use crate::accounting::CUSTOM_EXCHANGE_RATES_TABLE_NAME;
use crate::column_types::money::parse_decimal_exact;

use super::{
    ConversionRate, CurrencyCode, DirectConversion, DirectConversionContext, ExchangeRateError,
    convert_foreign_money_to_eur, required_publication_date,
};

pub const CUSTOM_DETERMINATION_METHOD: &str = "custom_rate";

/// The partial unique index behind "one active rate per day and currency".
///
/// The rule is enforced in the database rather than in Rust because two
/// concurrent posts would each read no conflicting rate and then each insert
/// one; only the index sees both.
pub const ACTIVE_RATE_INDEX: &str = "custom_exchange_rates_active_rate";

pub(crate) async fn constrain_custom_rate_table(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_definition_id: i64,
) -> Result<(), Status> {
    let columns = custom_rate_physical_columns(&mut **tx, table_definition_id).await?;
    let table = format!(
        "{}.{}",
        quote_identifier(profile_name),
        quote_identifier(CUSTOM_EXCHANGE_RATES_TABLE_NAME),
    );
    let sql = format!(
        "CREATE UNIQUE INDEX {ACTIVE_RATE_INDEX} ON {table} ({}, {}) WHERE deleted = FALSE",
        quote_identifier(&columns.rate_date),
        quote_identifier(&columns.currency),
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

/// Postgres's `unique_violation`.
const UNIQUE_VIOLATION: &str = "23505";

/// Say what a rejected duplicate rate actually was.
///
/// The index is what discovers the clash, and its name is the only thing the
/// database says about it. That name means nothing to a caller, so it is read
/// here and answered in the terms the caller posted in.
pub(crate) fn duplicate_custom_rate_status(error: &sqlx::Error) -> Option<Status> {
    let database_error = error.as_database_error()?;
    if database_error.code().as_deref() != Some(UNIQUE_VIOLATION)
        || database_error.constraint() != Some(ACTIVE_RATE_INDEX)
    {
        return None;
    }

    Some(Status::already_exists(
        "An active custom rate already exists for that date and currency",
    ))
}

pub(crate) fn validate_custom_rate_post_input(data: &HashMap<String, Value>) -> Result<(), Status> {
    validate_rate_date(required_string(data, "rate_date")?)?;
    validate_currency(required_string(data, "currency")?)?;
    validate_units_per_eur(required_string(data, "units_per_eur")?)?;
    Ok(())
}

pub(crate) fn validate_custom_rate_put_input(data: &HashMap<String, Value>) -> Result<(), Status> {
    if data.contains_key("rate_date") {
        validate_rate_date(required_string(data, "rate_date")?)?;
    }
    if data.contains_key("currency") {
        validate_currency(required_string(data, "currency")?)?;
    }
    if data.contains_key("units_per_eur") {
        validate_units_per_eur(required_string(data, "units_per_eur")?)?;
    }
    Ok(())
}

fn required_string<'a>(
    data: &'a HashMap<String, Value>,
    field_name: &str,
) -> Result<&'a str, Status> {
    match data.get(field_name).and_then(|value| value.kind.as_ref()) {
        Some(Kind::StringValue(value)) if !value.is_empty() => Ok(value),
        Some(Kind::StringValue(_)) | Some(Kind::NullValue(_)) | None => {
            Err(Status::invalid_argument(format!(
                "Validation failed for column '{field_name}': value is required"
            )))
        }
        _ => Err(Status::invalid_argument(format!(
            "Expected a string for column '{field_name}'"
        ))),
    }
}

fn validate_rate_date(value: &str) -> Result<(), Status> {
    Date::strptime("%Y-%m-%d", value).map(|_| ()).map_err(|_| {
        Status::invalid_argument("rate_date must be a valid date in YYYY-MM-DD format")
    })
}

fn validate_currency(value: &str) -> Result<(), Status> {
    CurrencyCode::from_user_input(value).map_err(|_| {
        Status::invalid_argument("currency must be a recognized uppercase ISO code")
    })?;
    Ok(())
}

fn validate_units_per_eur(value: &str) -> Result<(), Status> {
    let rate = parse_decimal_exact(value)
        .map_err(|_| Status::invalid_argument("units_per_eur must be an exact decimal string"))?;
    if rate <= Decimal::ZERO {
        return Err(Status::invalid_argument(
            "units_per_eur must be greater than zero",
        ));
    }
    Ok(())
}

/// A rate a user entered by hand for one publication date, standing in for the ECB
/// observation of that same date.
///
/// The row it came from stays editable, so everything a conversion depends on is copied
/// out here and, from here, into immutable evidence. The identifiers are kept only so an
/// auditor can find the row that was consulted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CustomRateObservation {
    pub table_definition_id: i64,
    pub record_id: i64,
    pub row_revision: i64,
    pub rate_date: Date,
    pub currency: CurrencyCode,
    pub units_per_eur: Decimal,
    pub note: String,
}

/// Convert with a custom rate explicitly entered for the profile.
///
/// This path never consults ECB coverage. It also never falls back to ECB: callers that
/// request a custom rate must have entered one for the required publication date.
pub async fn convert_to_eur_with_custom_rate(
    pool: &PgPool,
    profile_name: &str,
    original_money: crate::column_types::money::IsoMoney,
    context: DirectConversionContext,
) -> Result<DirectConversion, ExchangeRateError> {
    if CurrencyCode::from_iso(original_money.currency()).is_eur() {
        return Ok(DirectConversion {
            original_money,
            eur_money: original_money,
            context,
            rate: ConversionRate::AlreadyEur,
            selection_reason: String::new(),
        });
    }
    let mut connection = pool.acquire().await?;
    convert_to_eur_with_custom_rate_on_connection(
        &mut connection,
        profile_name,
        original_money,
        context,
    )
    .await
}

pub(crate) async fn convert_to_eur_with_custom_rate_on_connection(
    connection: &mut PgConnection,
    profile_name: &str,
    original_money: crate::column_types::money::IsoMoney,
    context: DirectConversionContext,
) -> Result<DirectConversion, ExchangeRateError> {
    let currency = CurrencyCode::from_iso(original_money.currency());
    if currency.is_eur() {
        return Ok(DirectConversion {
            original_money,
            eur_money: original_money,
            context,
            rate: ConversionRate::AlreadyEur,
            selection_reason: String::new(),
        });
    }

    let rate_date = required_publication_date(context)?;
    let custom = custom_rate_on_connection(connection, profile_name, currency, rate_date)
        .await?
        .ok_or_else(|| ExchangeRateError::CustomRateNotEntered {
            currency: currency.code().to_string(),
            date: rate_date,
        })?;
    let eur_money = convert_foreign_money_to_eur(original_money, custom.units_per_eur)?;

    Ok(DirectConversion {
        original_money,
        eur_money,
        context,
        rate: ConversionRate::Custom(custom),
        selection_reason: String::new(),
    })
}

/// The profile's hand-entered rate for exactly `rate_date`, if it has one.
///
/// There is deliberately no search backwards: a rate entered for Friday is found by
/// Monday's accounting cases because Friday *is* the publication date they are entitled
/// to, not because it is the nearest one. A profile that wants Tuesday's cases converted
/// by hand enters a Monday row.
///
/// `Ok(None)` means the profile is configured to hold custom rates but has not entered
/// one for this date and currency. An unknown profile or a missing rate table is a
/// configuration fault.
pub async fn custom_rate_on(
    pool: &PgPool,
    profile_name: &str,
    currency: CurrencyCode,
    rate_date: Date,
) -> Result<Option<CustomRateObservation>, ExchangeRateError> {
    let mut connection = pool.acquire().await?;
    custom_rate_on_connection(&mut connection, profile_name, currency, rate_date).await
}

async fn custom_rate_on_connection(
    connection: &mut PgConnection,
    profile_name: &str,
    currency: CurrencyCode,
    rate_date: Date,
) -> Result<Option<CustomRateObservation>, ExchangeRateError> {
    let table_definition_id = custom_rate_definition_id(connection, profile_name).await?;
    let columns = custom_rate_physical_columns(&mut *connection, table_definition_id)
        .await
        .map_err(|status| ExchangeRateError::InvalidCustomRate {
            currency: currency.code().to_string(),
            date: rate_date,
            reason: status.message().to_string(),
        })?;

    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT id, row_revision, {units_per_eur} AS units_per_eur,
                  COALESCE({note}, '') AS note
           FROM {}.{}
           WHERE {rate_date} = $1 AND {currency} = $2 AND deleted = FALSE"#,
        quote_identifier(profile_name),
        quote_identifier(CUSTOM_EXCHANGE_RATES_TABLE_NAME),
        rate_date = quote_identifier(&columns.rate_date),
        currency = quote_identifier(&columns.currency),
        units_per_eur = quote_identifier(&columns.units_per_eur),
        note = quote_identifier(&columns.note),
    )))
    .bind(rate_date.to_sqlx())
    .bind(currency.code())
    .fetch_optional(connection)
    .await?;

    let Some(row) = row else { return Ok(None) };
    let units_per_eur = row.try_get::<Decimal, _>("units_per_eur")?;
    if units_per_eur <= Decimal::ZERO {
        return Err(ExchangeRateError::InvalidCustomRate {
            currency: currency.code().to_string(),
            date: rate_date,
            reason: "rate must be greater than zero".to_string(),
        });
    }

    Ok(Some(CustomRateObservation {
        table_definition_id,
        record_id: row.try_get("id")?,
        row_revision: row.try_get("row_revision")?,
        rate_date,
        currency,
        units_per_eur,
        note: row.try_get("note")?,
    }))
}

/// Resolve the profile's rate table, distinguishing "no such profile" from "profile is
/// not set up to hold rates" so the caller can say which one went wrong.
async fn custom_rate_definition_id(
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
        r#"SELECT id
           FROM table_definitions
           WHERE schema_id = $1
             AND table_name = $2
             AND table_kind = 'dynamic'
             AND deleted = FALSE"#,
    )
    .bind(schema_id)
    .bind(CUSTOM_EXCHANGE_RATES_TABLE_NAME)
    .fetch_optional(connection)
    .await?
    .ok_or_else(|| ExchangeRateError::CustomRateTableMissing {
        profile: profile_name.to_string(),
    })
}

struct CustomRatePhysicalColumns {
    rate_date: String,
    currency: String,
    units_per_eur: String,
    note: String,
}

async fn custom_rate_physical_columns<'e, E>(
    executor: E,
    table_definition_id: i64,
) -> Result<CustomRatePhysicalColumns, Status>
where
    E: sqlx::Executor<'e, Database = Postgres>,
{
    let rows = sqlx::query_as::<_, (String, String)>(
        r#"SELECT display_name, physical_name
           FROM table_definition_columns
           WHERE table_definition_id = $1
             AND display_name IN ('rate_date', 'currency', 'units_per_eur', 'note')"#,
    )
    .bind(table_definition_id)
    .fetch_all(executor)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to resolve custom-rate columns: {error}"))
    })?;
    let physical = |display_name: &str| {
        rows.iter()
            .find(|(display, _)| display == display_name)
            .map(|(_, physical)| physical.clone())
            .ok_or_else(|| {
                crate::error::internal(format!(
                    "Custom exchange-rate column '{display_name}' is missing"
                ))
            })
    };
    Ok(CustomRatePhysicalColumns {
        rate_date: physical("rate_date")?,
        currency: physical("currency")?,
        units_per_eur: physical("units_per_eur")?,
        note: physical("note")?,
    })
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}
