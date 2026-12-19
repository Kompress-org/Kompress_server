//! Money columns converted when a row is saved.
//!
//! A converted money column brings its target amount, proof link and rate
//! choice companions. The server fills the amount and proof in the save's
//! transaction. The value follows the row's
//! amount, currency and date; it does not move when rates later change.

use std::collections::{HashMap, HashSet};

use common::alias::canonical_alias;
use common::field_type::{FieldType, ExchangeRatesField, RateMode};
use common::proto::kompress::table_definition::{ConversionDefinition, MoneyRounding};
use common::proto::kompress::exchange_rates::{ExchangeRateDateRule, ExchangeRateSelection, ExchangeRateSource};
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use rusty_money::iso::Currency;
use sqlx::postgres::PgRow;
use sqlx::{Postgres, Row, Transaction};
use tonic::{Code, Status};
use uuid::Uuid;

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::column_mapping::TableColumnMapping;
use crate::catalog::shared::row_data::{ColumnNames, PhysicalRow};
use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::catalog::shared::table_source::TableSource;
use crate::column_types::money::{money_from_decimal, require_iso_currency_code};
use crate::column_types::stored_decimal;
use common::row_currency::RowCurrency;
use crate::column_types::row_currency::{CurrencySources, currency_alias, currency_sql};
use crate::currency_conversion::{
    ConversionContext, ConversionDetails, ConversionPurpose, ConversionQuote, ConversionRequest, ConversionTarget,
    CurrencyConversionOptions, RecordReference,
};
use crate::table_definition::managed_table::link_version_column_name;
use crate::table_definition::models::{
    ColumnDeclaration, ExpandedColumn, GeneratedAliases, companion_role,
};

/// The module table the proof link points at.
pub(crate) const CONVERSIONS_TABLE: &str = "conversions";

/// What a request asks for, naming columns as the request does.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DeclaredConversion {
    pub(crate) amount_column: String,
    pub(crate) target_currency: &'static Currency,
    pub(crate) date_column: String,
    pub(crate) rate_group: String,
    pub(crate) inherit_owner_rate: bool,
}

fn group_error(group: &str) -> Status {
    status("server-conversion-group", [group.to_owned()])
}

/// Reads the conversions a request declares.
pub(crate) fn declared(
    columns: &[ColumnDeclaration],
    global: bool,
) -> Result<Vec<DeclaredConversion>, Status> {
    let mut groups = HashMap::new();
    columns
        .iter()
        .filter_map(|column| column.conversion.as_ref().map(|conversion| (column, conversion)))
        .map(|(column, conversion)| {
            if !column.field_type.is_money() {
                return Err(status("server-conversion-not-money", [column.name.clone()]));
            }
            if global {
                return Err(status("server-conversion-global", [column.name.clone()]));
            }
            let group = &conversion.rate_group;
            if group.is_empty() {
                if conversion.inherit_owner_rate { return Err(group_error(group)); }
            } else {
                let key = canonical_alias(group);
                if key.is_empty() || group.trim() != group { return Err(group_error(group)); }
                let identity = (group, canonical_alias(&conversion.date_column), &conversion.target_currency, conversion.inherit_owner_rate);
                if groups.entry(key).or_insert_with(|| identity.clone()) != &identity {
                    return Err(group_error(group));
                }
            }
            Ok(DeclaredConversion {
                amount_column: column.name.clone(),
                target_currency: require_iso_currency_code(&conversion.target_currency)
                    .map_err(Status::invalid_argument)?,
                date_column: conversion.date_column.clone(),
                rate_group: group.clone(),
                inherit_owner_rate: conversion.inherit_owner_rate,
            })
        })
        .collect()
}

/// The columns a converted money column generates, right after it.
pub(crate) fn expand(
    amount_column: &str,
    field_type: &FieldType,
    conversion: &ConversionDefinition,
    generate_selector: bool,
    aliases: &GeneratedAliases,
    requested_names: &HashSet<String>,
    generated_names: &mut HashSet<String>,
    claimed: &mut HashSet<String>,
) -> Result<Vec<ExpandedColumn>, Status> {
    if !field_type.is_money() {
        return Err(status("server-conversion-not-money", [amount_column.to_string()]));
    }
    let target = require_iso_currency_code(&conversion.target_currency)
        .map_err(Status::invalid_argument)?
        .iso_alpha_code;
    let default_name = match conversion.column.trim() {
        "" => format!("{amount_column} in {target}"),
        chosen => chosen.to_string(),
    };
    let mut generated_name = |default_name: String| {
        let name = aliases.of(&default_name).to_string();
        claimed.insert(default_name);
        let canonical = canonical_alias(&name);
        if requested_names.contains(&canonical) || !generated_names.insert(canonical) {
            return Err(crate::i18n::status_args(
                Code::InvalidArgument,
                "server-template-34c320955266",
                &[("v0", name)],
            ));
        }
        Ok(name)
    };
    let link_default = format!("{default_name} conversion");
    let mut converted = ColumnDeclaration::new(generated_name(default_name.clone())?, field_type.clone());
    converted.currency = target.to_string();
    converted.rounding = MoneyRounding::HalfUp.into();
    let mut link = ColumnDeclaration::new(
        generated_name(link_default)?,
        FieldType::Link(CONVERSIONS_TABLE.into()),
    );
    link.link_mode = common::proto::kompress::table_definition::LinkMode::Copied;
    let mut columns = vec![
        ExpandedColumn {
            definition: converted,
            generated_from: Some(amount_column.to_string()),
            generated_role: Some(companion_role::CONVERTED),
        },
        ExpandedColumn {
            definition: link,
            generated_from: Some(amount_column.to_string()),
            generated_role: Some(companion_role::CONVERSION),
        },
    ];
    if !generate_selector { return Ok(columns); }
    let selector = if conversion.rate_group.is_empty() { &default_name } else { &conversion.rate_group };
    let mut mode = ColumnDeclaration::new(generated_name(format!("{selector} rate mode"))?, ExchangeRatesField::RateMode);
    mode.required = true;
    let rate_date = ColumnDeclaration::new(generated_name(format!("{selector} rate date"))?, FieldType::Date);
    let mut rate = ColumnDeclaration::new(generated_name(format!("{selector} rate"))?, FieldType::Link(
        crate::modules::exchange_rates::CUSTOM_EXCHANGE_RATES_TABLE_NAME.into()));
    rate.link_mode = common::proto::kompress::table_definition::LinkMode::Copied;
    columns.extend([
        ExpandedColumn { definition: mode, generated_from: Some(amount_column.to_string()), generated_role: Some(companion_role::RATE_MODE) },
        ExpandedColumn { definition: rate_date, generated_from: Some(amount_column.to_string()), generated_role: Some(companion_role::RATE_DATE) },
        ExpandedColumn { definition: rate, generated_from: Some(amount_column.to_string()), generated_role: Some(companion_role::RATE) },
    ]);
    Ok(columns)
}

/// Checks a declaration against the table it ends up in.
pub(crate) fn validate_declared(
    declared: &DeclaredConversion,
    columns: &[ColumnDeclaration],
    accounting_currency: Option<&str>,
) -> Result<(), Status> {
    let date_is_usable = columns.iter().any(|column| {
        canonical_alias(&column.name) == canonical_alias(&declared.date_column)
            && column.field_type == FieldType::Date
            && column.required
    });
    if !date_is_usable {
        return Err(status(
            "server-conversion-date",
            [declared.amount_column.clone(), declared.date_column.clone()],
        ));
    }
    // Rates are quoted against the accounting currency, so one side must be it.
    // A per-row amount has no fixed currency here; its save checks the row's.
    let target = declared.target_currency.iso_alpha_code;
    let fixed_amount_currency = columns
        .iter()
        .find(|column| canonical_alias(&column.name) == canonical_alias(&declared.amount_column))
        .filter(|column| !column.has_row_currency())
        .map(|column| column.currency.as_str())
        .filter(|currency| !currency.is_empty());
    let has_rate = accounting_currency.is_some_and(|accounting| {
        target == accounting
            || fixed_amount_currency
                .is_none_or(|currency| currency == accounting || currency == target)
    });
    if !has_rate {
        return Err(status(
            "server-conversion-target",
            [
                declared.amount_column.clone(),
                accounting_currency.unwrap_or_default().to_string(),
                target.to_string(),
            ],
        ));
    }
    Ok(())
}

/// Validates and records the declared conversions, once their columns exist.
pub(crate) async fn record_declared(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    schema_id: i64,
    declared: &[DeclaredConversion],
    columns: &[ColumnDeclaration],
) -> Result<(), Status> {
    if declared.is_empty() {
        return Ok(());
    }
    let accounting_currency =
        crate::catalog::repo::profiles::accounting_currency_by_id(&mut **tx, schema_id)
            .await
            .and_then(crate::catalog::repo::required)
            .map_err(crate::error::internal)?;
    for conversion in declared {
        validate_declared(conversion, columns, accounting_currency.as_deref())?;
        let recorded = sqlx::query(
            "INSERT INTO table_definition_conversions
                 (amount_column_id, converted_column_id, link_column_id, date_column_id,
                  selector_amount_id, rate_group, inherit_owner_rate)
             SELECT amount.id, converted.id, link.id, date_column.id,
                    COALESCE((
                        SELECT existing.selector_amount_id FROM table_definition_conversions existing
                        JOIN table_definition_columns member ON member.id = existing.amount_column_id
                        WHERE member.table_definition_id = $1 AND $6 <> '' AND existing.rate_group = $6
                        LIMIT 1
                    ), amount.id), $6, $7
             FROM table_definition_columns amount
             JOIN table_definition_columns converted
               ON converted.table_definition_id = amount.table_definition_id
              AND converted.generated_from_physical_column = amount.physical_name
              AND converted.generated_role = $4
             JOIN table_definition_columns link
               ON link.table_definition_id = amount.table_definition_id
              AND link.generated_from_physical_column = amount.physical_name
              AND link.generated_role = $5
             JOIN table_definition_columns date_column
               ON date_column.table_definition_id = amount.table_definition_id
              AND date_column.canonical_display_name = $3
             WHERE amount.table_definition_id = $1 AND amount.canonical_display_name = $2",
        )
        .bind(table_definition_id)
        .bind(canonical_alias(&conversion.amount_column))
        .bind(canonical_alias(&conversion.date_column))
        .bind(companion_role::CONVERTED)
        .bind(companion_role::CONVERSION)
        .bind(&conversion.rate_group)
        .bind(conversion.inherit_owner_rate)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if recorded.rows_affected() != 1 {
            return Err(crate::error::internal(
                "A converted money column is missing its generated columns",
            ));
        }
    }
    let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(&mut **tx, table_definition_id, &[])
        .await.map_err(crate::error::internal)?;
    let conversions = load(&mut **tx, table_definition_id, &mappings).await?;
    validate_groups(&conversions)
}

fn validate_groups(conversions: &[ConversionColumn]) -> Result<(), Status> {
    let mut groups = HashMap::new();
    for column in conversions.iter().filter(|column| !column.rate_group.is_empty()) {
        let first = *groups.entry(canonical_alias(&column.rate_group)).or_insert(column);
        if column.rate_group != first.rate_group || column.date != first.date
            || column.target != first.target || column.fixed_currency != first.fixed_currency
            || column.row_currency.currency_key() != first.row_currency.currency_key()
            || column.inherit_owner_rate != first.inherit_owner_rate || column.rate != first.rate
        {
            return Err(group_error(&column.rate_group));
        }
    }
    Ok(())
}

/// Copies a table's conversions onto its copy, whose physical names are the same.
pub(crate) async fn copy_table(
    tx: &mut Transaction<'_, Postgres>,
    source_table_id: i64,
    target_table_id: i64,
) -> Result<(), Status> {
    sqlx::query(
        "INSERT INTO table_definition_conversions
             (amount_column_id, converted_column_id, link_column_id, date_column_id, selector_amount_id, rate_group, inherit_owner_rate)
         SELECT target_amount.id, target_converted.id, target_link.id, target_date.id,
                target_selector.id, conversion.rate_group, conversion.inherit_owner_rate
         FROM table_definition_conversions conversion
         JOIN table_definition_columns amount ON amount.id = conversion.amount_column_id
         JOIN table_definition_columns converted ON converted.id = conversion.converted_column_id
         JOIN table_definition_columns link ON link.id = conversion.link_column_id
         JOIN table_definition_columns date_column ON date_column.id = conversion.date_column_id
         JOIN table_definition_columns target_amount
           ON target_amount.table_definition_id = $2 AND target_amount.physical_name = amount.physical_name
         JOIN table_definition_columns target_converted
           ON target_converted.table_definition_id = $2 AND target_converted.physical_name = converted.physical_name
         JOIN table_definition_columns target_link
           ON target_link.table_definition_id = $2 AND target_link.physical_name = link.physical_name
         JOIN table_definition_columns target_date
           ON target_date.table_definition_id = $2 AND target_date.physical_name = date_column.physical_name
         JOIN table_definition_columns selector ON selector.id = conversion.selector_amount_id
         JOIN table_definition_columns target_selector ON target_selector.table_definition_id = $2 AND target_selector.physical_name = selector.physical_name
         WHERE amount.table_definition_id = $1",
    )
    .bind(source_table_id)
    .bind(target_table_id)
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}

/// Refuses removing a column a conversion needs. An amount may only go together
/// with the two columns it generated, which may never go without it.
pub(crate) async fn guard_column_removal(
    tx: &mut Transaction<'_, Postgres>,
    remove_ids: &[i64],
) -> Result<(), Status> {
    let companion = sqlx::query!(
        "SELECT child.display_name AS removed, amount.display_name AS amount FROM table_definition_columns child
         JOIN table_definition_columns amount ON amount.table_definition_id = child.table_definition_id
           AND amount.physical_name = child.generated_from_physical_column
         WHERE child.generated_role IN ('converted', 'conversion', 'rate_mode', 'rate_date', 'rate')
           AND (child.id = ANY($1) OR amount.id = ANY($1))
           AND NOT (child.id = ANY($1) AND amount.id = ANY($1)) LIMIT 1",
        remove_ids,
    ).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    if let Some(row) = companion { return Err(status("server-conversion-removal", [row.removed, row.amount])); }
    let shared: Option<String> = sqlx::query_scalar(
        "SELECT rate_group FROM table_definition_conversions
         WHERE selector_amount_id = ANY($1) AND NOT amount_column_id = ANY($1) LIMIT 1",
    ).bind(remove_ids).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    if let Some(group) = shared { return Err(status("server-conversion-group-removal", [group])); }
    super::inherited_rate::guard_removal(tx, remove_ids).await?;
    let dependent = sqlx::query!(
        "SELECT removed.display_name AS removed, amount.display_name AS amount
         FROM table_definition_conversions conversion
         JOIN table_definition_columns amount ON amount.id = conversion.amount_column_id
         JOIN table_definition_columns removed
           ON removed.id IN (conversion.amount_column_id, conversion.converted_column_id,
                             conversion.link_column_id, conversion.date_column_id)
         WHERE removed.id = ANY($1)
           AND NOT (conversion.amount_column_id = ANY($1)
                    AND conversion.converted_column_id = ANY($1)
                    AND conversion.link_column_id = ANY($1))
         LIMIT 1",
        remove_ids,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    match dependent {
        Some(row) => Err(status("server-conversion-removal", [row.removed, row.amount])),
        None => Ok(()),
    }
}

/// Whose currency an amount is in, and the columns a save fills from it.
/// Columns are named physically.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ConversionColumn {
    pub(crate) amount: String,
    pub(crate) row_currency: RowCurrency,
    pub(crate) fixed_currency: Option<String>,
    pub(crate) converted: String,
    pub(crate) link: String,
    pub(crate) date: String,
    pub(crate) rate_mode: String,
    pub(crate) rate_date: String,
    pub(crate) rate: String,
    pub(crate) target: &'static Currency,
    pub(crate) rate_group: String,
    pub(crate) inherit_owner_rate: bool,
}

impl ConversionColumn {
    /// The row's columns a settlement reads.
    fn inputs(&self) -> impl Iterator<Item = &str> {
        let currency = match &self.row_currency {
            RowCurrency::Amount { currency_column } => Some(currency_column.as_str()),
            RowCurrency::SourceAmount { source, .. } => Some(source.link_column.as_str()),
            RowCurrency::None | RowCurrency::Currency { .. } => None,
        };
        [&self.amount, &self.date, &self.rate_mode, &self.rate_date, &self.rate]
            .into_iter()
            .map(String::as_str)
            .chain(currency)
    }

    /// The row's columns a settlement writes.
    fn outputs(&self) -> [&str; 3] {
        [self.converted.as_str(), self.link.as_str(), self.rate_date.as_str()]
    }
}

/// The generated columns a save may settle, known before the row is
/// written: those of every conversion reading a column in `changed`, and,
/// with `include_waiting`, of every conversion still waiting for its rate.
/// `saved` is [`read_saved`] of the same conversions.
pub(crate) fn outputs_reached(
    conversions: &[ConversionColumn],
    saved: &[SavedConversion],
    changed: &std::collections::BTreeSet<String>,
    include_waiting: bool,
) -> std::collections::BTreeSet<String> {
    conversions
        .iter()
        .enumerate()
        .filter(|(index, conversion)| {
            conversion.inputs().any(|input| changed.contains(input))
                || (include_waiting && saved.get(*index).is_some_and(SavedConversion::is_waiting))
        })
        .flat_map(|(_, conversion)| conversion.outputs().map(str::to_owned))
        .collect()
}

/// The conversions of a table. Most tables have none.
pub(crate) async fn load(
    executor: impl sqlx::PgExecutor<'_>,
    table_definition_id: i64,
    mappings: &[TableColumnMapping],
) -> Result<Vec<ConversionColumn>, Status> {
    let rows = sqlx::query_as::<_, (String, String, String, String, String, String, bool)>(
        "SELECT amount.physical_name, converted.physical_name, link.physical_name, date_column.physical_name,
                selector.physical_name, conversion.rate_group, conversion.inherit_owner_rate
         FROM table_definition_conversions conversion
         JOIN table_definition_columns amount ON amount.id = conversion.amount_column_id
         JOIN table_definition_columns converted ON converted.id = conversion.converted_column_id
         JOIN table_definition_columns link ON link.id = conversion.link_column_id
         JOIN table_definition_columns date_column ON date_column.id = conversion.date_column_id
         JOIN table_definition_columns selector ON selector.id = conversion.selector_amount_id
         WHERE amount.table_definition_id = $1
         ORDER BY amount.ordinal",
    )
    .bind(table_definition_id)
    .fetch_all(executor)
    .await
    .map_err(crate::error::internal)?;
    rows.into_iter()
        .map(|(amount, converted, link, date, selector, rate_group, inherit_owner_rate)| {
            let mapping = |physical: &str| {
                mappings
                    .iter()
                    .find(|mapping| mapping.physical_name == physical)
                    .ok_or_else(|| crate::error::internal("A conversion names an unknown column"))
            };
            let amount_mapping = mapping(&amount)?;
            let target = mapping(&converted)?
                .currency
                .as_deref()
                .ok_or_else(|| crate::error::internal("A converted column has no currency"))?;
            Ok(ConversionColumn {
                row_currency: amount_mapping.row_currency.clone(),
                fixed_currency: amount_mapping.currency.clone(),
                target: require_iso_currency_code(target).map_err(crate::error::internal)?,
                rate_group,
                inherit_owner_rate,
                rate_mode: companion(mappings, &selector, companion_role::RATE_MODE)?.physical_name.clone(),
                rate_date: companion(mappings, &selector, companion_role::RATE_DATE)?.physical_name.clone(),
                rate: companion(mappings, &selector, companion_role::RATE)?.physical_name.clone(),
                amount,
                converted,
                link,
                date,
            })
        })
        .collect()
}

pub(crate) fn companion<'a>(mappings: &'a [TableColumnMapping], amount: &str, role: &str) -> Result<&'a TableColumnMapping, Status> {
    mappings.iter().find(|mapping| mapping.generated_from_physical_column.as_deref() == Some(amount)
        && mapping.generated_role.as_deref() == Some(role))
        .ok_or_else(|| crate::error::internal("A conversion companion is missing"))
}

pub(crate) fn prepare_modes(mappings: &[TableColumnMapping], data: &mut PhysicalRow<Cell>, insert: bool, names: &ColumnNames) -> Result<(), Status> {
    for mapping in mappings.iter().filter(|mapping| mapping.field_type == FieldType::ExchangeRates(ExchangeRatesField::RateMode)) {
        if insert && !data.contains_key(&mapping.physical_name) {
            data.insert(mapping.physical_name.clone(), Cell::Text("none".into()));
        }
        if let Some(value) = data.get(&mapping.physical_name) {
            let valid = matches!(value, Cell::Text(value) if RateMode::parse(value).is_ok());
            if !valid { return Err(status("server-conversion-rate-mode", [names.alias(&mapping.physical_name)?.to_string()])); }
        }
    }
    Ok(())
}

/// Only the server fills the generated columns.
pub(crate) fn reject_user_writes(
    mappings: &[TableColumnMapping],
    data: &PhysicalRow<Cell>,
    names: &ColumnNames,
) -> Result<(), Status> {
    for mapping in mappings {
        let server_filled = matches!(
            mapping.generated_role.as_deref(),
            Some(companion_role::CONVERTED | companion_role::CONVERSION)
        );
        if server_filled && data.contains_key(&mapping.physical_name) {
            return Err(status(
                "server-conversion-generated",
                [names.alias(&mapping.physical_name)?.to_string()],
            ));
        }
    }
    Ok(())
}

/// One conversion's columns as stored on a row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SavedConversion {
    pub(crate) amount: Option<Decimal>,
    pub(crate) currency: Option<String>,
    pub(crate) date: Option<Date>,
    pub(crate) converted: Option<Decimal>,
    pub(crate) link: Option<i64>,
    pub(crate) rate_mode: RateMode,
    pub(crate) rate_date: Option<Date>,
    pub(crate) rate: Option<i64>,
    pub(crate) rate_version: Option<i64>,
}

impl SavedConversion {
    pub(crate) fn is_waiting(&self) -> bool {
        self.link.is_none()
    }

    fn inputs_differ(&self, other: &Self) -> bool {
        self.amount != other.amount || self.rate_date != other.rate_date || self.selection_differs(other)
    }

    fn selection_differs(&self, other: &Self) -> bool {
        self.currency != other.currency || self.date != other.date
            || self.rate_mode != other.rate_mode || self.rate != other.rate || self.rate_version != other.rate_version
            || (matches!(self.rate_mode, RateMode::Date | RateMode::DateAndRate) && self.rate_date != other.rate_date)
    }
}

/// What a row's stored values make of a conversion.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    /// No amount, or already in the target currency: nothing to convert.
    Empty,
    Convert {
        amount: Decimal,
        date: Date,
    },
}

fn outcome(
    conversion: &ConversionColumn,
    saved: &SavedConversion,
    names: impl Fn(&str) -> Result<String, Status>,
) -> Result<Outcome, Status> {
    let Some(amount) = saved.amount else {
        return Ok(Outcome::Empty);
    };
    let currency = saved
        .currency
        .as_deref()
        .ok_or_else(|| crate::error::internal("A stored amount has no currency"))?;
    if currency == conversion.target.iso_alpha_code {
        return Ok(Outcome::Empty);
    }
    let date = saved.date.ok_or_else(|| {
        names(&conversion.amount)
            .and_then(|amount| Ok((amount, names(&conversion.date)?)))
            .map_or_else(|error| error, |(amount, date)| status("server-conversion-no-date", [amount, date]))
    })?;
    Ok(Outcome::Convert { amount, date })
}

fn read_saved_row(
    row: &PgRow,
    index: usize,
    conversion: &ConversionColumn,
) -> Result<SavedConversion, sqlx::Error> {
    Ok(SavedConversion {
        amount: stored_decimal::read_optional(row, &format!("amount_{index}"))?,
        currency: match conversion.row_currency.currency_key() {
            Some(key) => row.try_get(currency_alias(key).as_str())?,
            None => conversion.fixed_currency.clone(),
        },
        date: row
            .try_get::<Option<jiff_sqlx::Date>, _>(format!("date_{index}").as_str())?
            .map(|date| date.to_jiff()),
        converted: stored_decimal::read_optional(row, &format!("converted_{index}"))?,
        link: row.try_get(format!("link_{index}").as_str())?,
        rate_mode: RateMode::parse(row.try_get::<String, _>(format!("rate_mode_{index}").as_str())?.as_str())
            .map_err(|error| sqlx::Error::Decode(error.into()))?,
        rate_date: row.try_get::<Option<jiff_sqlx::Date>, _>(format!("rate_date_{index}").as_str())?.map(|date| date.to_jiff()),
        rate: row.try_get(format!("rate_{index}").as_str())?,
        rate_version: row.try_get(format!("rate_version_{index}").as_str())?,
    })
}

async fn read_row(
    tx: &mut Transaction<'_, Postgres>,
    conversions: &[ConversionColumn],
    currency_sources: &CurrencySources,
    source: &TableSource,
    record_id: i64,
) -> Result<(i64, Vec<SavedConversion>), Status> {
    let columns = conversions
        .iter()
        .enumerate()
        .map(|(index, conversion)| {
            let currency = currency_sql(&conversion.row_currency, "current_source.", currency_sources)?
                .unwrap_or_else(|| "NULL::TEXT".to_string());
            let currency_name = conversion.row_currency.currency_key()
                .map_or_else(|| format!("currency_{index}"), currency_alias);
            Ok(format!(
                "{} AS amount_{index}, {currency} AS {}, {} AS date_{index}, {} AS converted_{index}, {} AS link_{index}, {} AS rate_mode_{index}, {} AS rate_date_{index}, {} AS rate_{index}, {} AS rate_version_{index}",
                quote_identifier(&conversion.amount),
                quote_identifier(&currency_name),
                quote_identifier(&conversion.date),
                quote_identifier(&conversion.converted),
                quote_identifier(&conversion.link),
                quote_identifier(&conversion.rate_mode),
                quote_identifier(&conversion.rate_date),
                quote_identifier(&conversion.rate),
                quote_identifier(&link_version_column_name(&conversion.rate)),
            ))
        })
        .collect::<Result<Vec<_>, Status>>()?
        .join(", ");
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT row_revision, {columns} FROM {} current_source WHERE id = $1",
        source.read_sql()
    )))
    .bind(record_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let saved = conversions
        .iter()
        .enumerate()
        .map(|(index, conversion)| read_saved_row(&row, index, conversion))
        .collect::<Result<Vec<_>, _>>()
        .map_err(crate::error::internal)?;
    let revision = row.try_get("row_revision").map_err(crate::error::internal)?;
    Ok((revision, saved))
}

/// The row as it stands before an update, for [`settle`] to compare with.
pub(crate) async fn read_saved(
    tx: &mut Transaction<'_, Postgres>,
    conversions: &[ConversionColumn],
    currency_sources: &CurrencySources,
    source: &TableSource,
    record_id: i64,
) -> Result<Vec<SavedConversion>, Status> {
    if conversions.is_empty() {
        return Ok(Vec::new());
    }
    Ok(read_row(tx, conversions, currency_sources, source, record_id).await?.1)
}

pub(crate) struct SaveContext<'a> {
    pub(crate) profile_name: &'a str,
    pub(crate) table_definition_id: i64,
    pub(crate) source: &'a TableSource,
    pub(crate) names: &'a ColumnNames,
    pub(crate) record_id: i64,
    pub(crate) actor: Option<Uuid>,
}

#[derive(Default)]
pub(crate) struct RateReview<'a> {
    /// Physical amount columns explicitly selected for a fresh quote.
    pub(crate) refresh: HashSet<String>,
    /// A verified row history snapshot, never user-supplied values.
    pub(crate) restore: Option<&'a serde_json::Value>,
    /// Locked source values of a duplicate retaining the original terms.
    pub(crate) duplicate: Option<&'a [SavedConversion]>,
    pub(crate) inherited: bool,
}

enum PlannedWrite {
    Clear {
        rate_date: Option<Date>,
    },
    Convert {
        request: ConversionRequest,
        quote: ConversionQuote,
    },
}

pub(crate) struct SettlementPlan<'a> {
    revision: i64,
    writes: Vec<(&'a ConversionColumn, PlannedWrite)>,
    changed_columns: std::collections::BTreeSet<String>,
}

impl SettlementPlan<'_> {
    pub(crate) fn is_empty(&self) -> bool {
        self.writes.is_empty()
    }

    pub(crate) fn changed_columns(&self) -> &std::collections::BTreeSet<String> {
        &self.changed_columns
    }

    /// Saving a version between planning and settlement advances the live row.
    pub(crate) fn after_snapshot(&mut self, row_revision: i64) {
        self.revision = row_revision + 1;
    }
}

/// Computes which generated conversion columns a save will actually write,
/// without persisting proofs or modifying the row yet.
pub(crate) async fn plan_settlement<'a>(
    tx: &mut Transaction<'_, Postgres>,
    conversions: &'a [ConversionColumn],
    currency_sources: &CurrencySources,
    context: &SaveContext<'_>,
    before: Option<&[SavedConversion]>,
    review: Option<&RateReview<'_>>,
) -> Result<SettlementPlan<'a>, Status> {
    if conversions.is_empty() {
        return Ok(SettlementPlan {
            revision: 0,
            writes: Vec::new(),
            changed_columns: std::collections::BTreeSet::new(),
        });
    }
    let (revision, current) = read_row(tx, conversions, currency_sources, context.source, context.record_id).await?;
    // The update below is the row's next revision, and the one holding the value.
    let revision = revision + 1;
    let accounting_source = crate::capabilities::for_profile_on(&mut **tx, context.profile_name).await?.contains("accounting")
        && sqlx::query_scalar!(
            r#"SELECT EXISTS (SELECT 1 FROM table_accounting_definitions WHERE table_definition_id = $1) AS "exists!""#,
            context.table_definition_id,
        ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    // A selector belongs to one amount or one named group. Index the previous
    // proof before iterating, since the first member can be empty or newly added.
    let inherited = super::inherited_rate::resolve(tx, context, conversions, &current).await?;
    let snapshot = review.and_then(|review| review.restore);
    let mut previous_proofs = HashMap::new();
    let mut restored_proofs = HashMap::new();
    let mut copied_proofs = HashMap::new();
    let mut refresh = HashSet::new();
    let mut active = HashSet::new();
    for (index, conversion) in conversions.iter().enumerate() {
        let key = conversion.rate_mode.as_str();
        let historical = snapshot.and_then(|snapshot| snapshot.get(&conversion.link));
        if review.is_some_and(|review| review.refresh.contains(&conversion.amount)) {
            refresh.insert(key);
        }
        if conversion.inherit_owner_rate {
            let saved = &current[index];
            let applied = before.and_then(|rows| rows.get(index)).and_then(|row| row.rate_date);
            if saved.rate_mode != RateMode::None || saved.rate.is_some() || refresh.contains(key)
                || (historical.is_none() && saved.rate_date != applied)
            {
                return Err(super::inherited_rate::invalid(&conversion.rate_group));
            }
        }
        if let Some(id) = historical.filter(|id| !id.is_null()) {
            let proof = id.as_i64().ok_or_else(|| crate::error::internal("Invalid conversion proof in row history"))?;
            restored_proofs.insert(key, proof);
        }
        // Compare the final stored inputs after scripts, owner remapping and
        // currency resolution. A changed basis requires a new quote.
        if !conversion.inherit_owner_rate
            && let Some(old) = review.and_then(|review| review.duplicate).and_then(|rows| rows.get(index))
            && !old.selection_differs(&current[index])
            && old.amount.is_some() && old.currency.as_deref() != Some(conversion.target.iso_alpha_code)
        {
            let proof = copied_proofs.entry(key).or_insert(None);
            *proof = old.link.or(*proof);
        }
        if current[index].amount.is_some() && current[index].currency.as_deref() != Some(conversion.target.iso_alpha_code) {
            active.insert(key);
        }
        if let Some(previous) = before.and_then(|before| before.get(index)) {
            if let Some(proof) = previous.link {
                previous_proofs.insert(key, proof);
                // Scripts can also write selector columns. An actual date is
                // only replaced by the settlement that supplies its proof.
                if historical.is_none() && matches!(current[index].rate_mode, RateMode::None | RateMode::Rate)
                    && current[index].rate_date != previous.rate_date
                {
                    return Err(status("server-conversion-generated", [context.names.alias(&conversion.rate_date)?.to_owned()]));
                }
                let final_error = || -> Result<Status, Status> {
                    Ok(crate::i18n::status_args(
                        Code::FailedPrecondition,
                        "server-conversion-final",
                        &[("v0", context.names.alias(&conversion.amount)?.to_string())],
                    ))
                };
                if !accounting_source && review.is_none() && previous.inputs_differ(&current[index]) {
                    return Err(final_error()?);
                }
            }
        }
    }
    let mut quotes: HashMap<&str, Option<ConversionDetails>> = HashMap::new();
    let mut writes = Vec::new();
    let mut changed_columns = std::collections::BTreeSet::new();
    for (index, (conversion, saved)) in conversions.iter().zip(&current).enumerate() {
        let previous = before.and_then(|before| before.get(index));
        let key = conversion.rate_mode.as_str();
        let refresh_requested = refresh.contains(key);
        // A missing physical key means this conversion was not part of the
        // restored schema. Only a captured null represents a waiting amount.
        let restoring = snapshot.is_some_and(|snapshot| snapshot.get(&conversion.link).is_some());
        if snapshot.is_some() && !restoring && previous.is_some_and(|old| !old.inputs_differ(saved)) {
            continue;
        }
        let restore = restored_proofs.get(key).copied();
        let old_proof = previous_proofs.get(key).copied();
        let selection_changed = previous.is_some_and(|old| old.selection_differs(saved));
        let owner_changed = conversion.inherit_owner_rate && review.is_some_and(|review| review.inherited);
        if !refresh_requested && !restoring && !owner_changed
            && previous.is_some_and(|old| old.link.is_some() && !old.inputs_differ(saved))
        {
            continue;
        }
        let names = |name: &str| Ok(context.names.alias(name)?.to_string());
        let rate_date = if (old_proof.is_some() || restoring) && matches!(saved.rate_mode, RateMode::None | RateMode::Rate) {
            None
        } else { saved.rate_date };
        let options = if conversion.inherit_owner_rate {
            None
        } else if let (Some(date), Some(currency)) = (saved.date, saved.currency.as_deref()) {
            row_options(tx, context.profile_name, saved.rate_mode, rate_date, saved.rate, saved.rate_version,
                date, currency, conversion.target.iso_alpha_code,
                context.names.alias(&conversion.rate_mode)?, context.names.alias(&conversion.rate_date)?, context.names.alias(&conversion.rate)?).await?
        } else {
            validate_choice_inputs(saved.rate_mode, rate_date, saved.rate,
                context.names.alias(&conversion.rate_mode)?, context.names.alias(&conversion.rate_date)?, context.names.alias(&conversion.rate)?)?;
            None
        };
        match outcome(conversion, saved, names)? {
            Outcome::Empty => {
                let rate_date = if active.contains(key) || matches!(saved.rate_mode, RateMode::Date | RateMode::DateAndRate) {
                    saved.rate_date
                } else { None };
                if (None, None, rate_date) != (saved.converted, saved.link, saved.rate_date) {
                    if saved.converted.is_some() {
                        changed_columns.insert(conversion.converted.clone());
                    }
                    if saved.link.is_some() {
                        changed_columns.insert(conversion.link.clone());
                    }
                    if rate_date != saved.rate_date {
                        changed_columns.insert(conversion.rate_date.clone());
                    }
                    writes.push((conversion, PlannedWrite::Clear { rate_date }));
                }
            }
            Outcome::Convert { amount, date } => {
                let owner_quote = inherited.get(&conversion.rate_group).and_then(Option::as_ref);
                // Replaying a historical waiting row must not resolve today's provider.
                if restoring && restore.is_none() {
                    if conversion.inherit_owner_rate && owner_quote.is_some() {
                        return Err(super::inherited_rate::invalid(&conversion.rate_group));
                    }
                    let date = matches!(saved.rate_mode, RateMode::Date | RateMode::DateAndRate)
                        .then_some(saved.rate_date).flatten();
                    if saved.link.is_some() || saved.converted.is_some() || saved.rate_date != date {
                        changed_columns.extend(conversion.outputs().map(str::to_string));
                        writes.push((conversion, PlannedWrite::Clear { rate_date: date }));
                    }
                    continue;
                }
                let currency = saved
                    .currency
                    .as_deref()
                    .ok_or_else(|| crate::error::internal("A stored amount has no currency"))?;
                let request = ConversionRequest {
                    profile_name: context.profile_name.to_string(),
                    original: money_from_decimal(amount, currency)
                        .map_err(crate::error::internal)?,
                    target_currency: conversion.target,
                    basis_date: owner_quote.map_or(date, |(basis, _)| *basis),
                    rounding: MoneyRounding::HalfUp,
                    purpose: ConversionPurpose::RowValue,
                    options,
                };
                use crate::modules::exchange_rates::application::{apply_rate, pinned_rate, stored_rate};
                if !quotes.contains_key(key) {
                    let details = if conversion.inherit_owner_rate {
                        if let Some(proof) = restore {
                            let restored = pinned_rate(tx, &request, proof).await?;
                            if owner_quote.is_none_or(|(_, details)| *details != restored) {
                                return Err(super::inherited_rate::invalid(&conversion.rate_group));
                            }
                        }
                        owner_quote.map(|(_, details)| details.clone())
                    } else if let Some(&copied) = copied_proofs.get(key) {
                        match copied {
                            Some(proof) => Some(pinned_rate(tx, &request, proof).await?),
                            None => None,
                        }
                    } else if let Some(proof) = restore.or_else(|| old_proof.filter(|_| !selection_changed && !refresh_requested)) {
                        Some(pinned_rate(tx, &request, proof).await?)
                    } else {
                        crate::currency_conversion::quote_row(tx, &request).await?.map(|quote| quote.details)
                    };
                    quotes.insert(key, details);
                }
                let Some(details) = &quotes[key] else {
                    if old_proof.is_some() {
                        return Err(status("server-conversion-replacement-unavailable", [names(&conversion.amount)?]));
                    }
                    continue;
                };
                let quoted = apply_rate(&request, details)?;
                if previous.is_some_and(|old| !old.inputs_differ(saved)) && let Some(proof) = saved.link {
                    let (basis, original) = stored_rate(tx, context.profile_name, proof, currency, conversion.target.iso_alpha_code).await?;
                    if basis == request.basis_date && original == quoted.details { continue; }
                }
                if Some(*quoted.converted.amount()) != saved.converted {
                    changed_columns.insert(conversion.converted.clone());
                }
                changed_columns.insert(conversion.link.clone());
                if quoted.details.rate_date != saved.rate_date {
                    changed_columns.insert(conversion.rate_date.clone());
                }
                writes.push((conversion, PlannedWrite::Convert { request, quote: quoted }));
            }
        }
    }
    Ok(SettlementPlan {
        revision,
        writes,
        changed_columns,
    })
}

/// Applies a [`SettlementPlan`], recording conversion proofs and updating the row.
pub(crate) async fn apply_settlement(
    tx: &mut Transaction<'_, Postgres>,
    plan: SettlementPlan<'_>,
    context: &SaveContext<'_>,
) -> Result<(), Status> {
    if plan.writes.is_empty() {
        return Ok(());
    }
    let mut writes = Vec::with_capacity(plan.writes.len());
    for (conversion, planned) in plan.writes {
        let write = match planned {
            PlannedWrite::Clear { rate_date } => (None, None, rate_date),
            PlannedWrite::Convert { request, quote } => {
                let actor = context.actor.ok_or_else(|| {
                    crate::error::internal("Currency conversion requires an acting user")
                })?;
                let receipt = crate::currency_conversion::record_row_quote(
                    tx,
                    &request,
                    ConversionContext {
                        actor,
                        target: ConversionTarget::Record(RecordReference {
                            table_definition_id: context.table_definition_id,
                            record_id: context.record_id,
                            row_revision: plan.revision,
                            column_physical_name: conversion.converted.clone(),
                        }),
                    },
                    quote,
                )
                .await?;
                (
                    Some(*receipt.conversion.converted.amount()),
                    Some(receipt.evidence_id),
                    receipt.conversion.details.rate_date,
                )
            }
        };
        writes.push((conversion, write));
    }
    let mut assignments = Vec::new();
    let mut dates = std::collections::BTreeMap::new();
    for (index, (conversion, (_, proof, date))) in writes.iter().enumerate() {
        let first = index * 3 + 2;
        assignments.push(format!(
            "{} = ${first}, {} = ${}, {} = ${}",
            quote_identifier(&conversion.converted), quote_identifier(&conversion.link), first + 1,
            quote_identifier(&link_version_column_name(&conversion.link)), first + 2,
        ));
        // Empty members must not clear the selected date of another amount.
        let selected = dates.entry(conversion.rate_date.clone()).or_insert(*date);
        if proof.is_some() { *selected = *date; }
    }
    for (index, column) in dates.keys().enumerate() {
        assignments.push(format!("{} = ${}", quote_identifier(column), writes.len() * 3 + 2 + index));
    }
    let sql = format!(
        "UPDATE {} SET {} WHERE id = $1 AND ({})",
        context.source.physical_relation(),
        assignments.join(", "),
        context.source.scope_predicate(),
    );
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(context.record_id);
    for (_, (converted, link, _)) in writes {
        // Recorded conversions never change, so every link is to their first version.
        query = query.bind(converted).bind(link).bind(link.map(|_| 1_i64));
    }
    for date in dates.into_values() {
        query = query.bind(date.map(|date| date.to_sqlx()));
    }
    query.execute(&mut **tx).await.map_err(|error| {
        crate::tables_data::row_locks::immutability_status(&error)
            .unwrap_or_else(|| crate::error::internal(error))
    })?;
    Ok(())
}

/// Fills the generated columns of a row just written. Runs in the save's
/// transaction, so a row never has a value without its proof.
pub(crate) async fn settle(
    tx: &mut Transaction<'_, Postgres>,
    conversions: &[ConversionColumn],
    currency_sources: &CurrencySources,
    context: SaveContext<'_>,
    review: Option<&RateReview<'_>>,
) -> Result<(), Status> {
    let plan = plan_settlement(tx, conversions, currency_sources, &context, None, review).await?;
    apply_settlement(tx, plan, &context).await
}

fn validate_choice_inputs(mode: RateMode, date: Option<Date>, rate: Option<i64>, mode_alias: &str, date_alias: &str, rate_alias: &str) -> Result<(), Status> {
    let requires_date = matches!(mode, RateMode::Date | RateMode::DateAndRate);
    let requires_rate = matches!(mode, RateMode::Rate | RateMode::DateAndRate);
    for (present, required, alias) in [(date.is_some(), requires_date, date_alias), (rate.is_some(), requires_rate, rate_alias)] {
        if present != required {
            return Err(status(if required { "server-conversion-choice-required" } else { "server-conversion-choice-empty" }, [alias.to_string(), mode_alias.to_string()]));
        }
    }
    Ok(())
}

/// Validates the row's inputs before constructing the provider request.
pub(crate) async fn row_options(
    tx: &mut Transaction<'_, Postgres>, profile: &str,
    mode: RateMode, date: Option<Date>, rate: Option<i64>, rate_version: Option<i64>, basis: Date,
    original_currency: &str, target_currency: &str,
    mode_alias: &str, date_alias: &str, rate_alias: &str,
) -> Result<Option<CurrencyConversionOptions>, Status> {
    validate_choice_inputs(mode, date, rate, mode_alias, date_alias, rate_alias)?;
    if let Some(date) = date {
        if date > basis { return Err(status("server-conversion-choice-future", [date_alias.to_string()])); }
    }
    if let Some(id) = rate {
        let custom = crate::modules::exchange_rates::rates::custom::rate_by_id(&mut **tx, profile, id, rate_version)
            .await.map_err(|_| status("server-conversion-choice-rate", [rate_alias.to_string()]))?
            .ok_or_else(|| status("server-conversion-choice-rate", [rate_alias.to_string()]))?;
        let pair = (custom.quote.accounting_currency().code(), custom.quote.foreign_currency().code());
        if !((pair.0 == original_currency && pair.1 == target_currency)
            || (pair.1 == original_currency && pair.0 == target_currency)) {
            return Err(status("server-conversion-choice-pair", [rate_alias.to_string()]));
        }
        if custom.rate_date > basis { return Err(status("server-conversion-choice-future", [rate_alias.to_string()])); }
        if date.is_some_and(|date| date != custom.rate_date) {
            return Err(status("server-conversion-choice-date-mismatch", [date_alias.to_string(), rate_alias.to_string()]));
        }
    } else if let Some(date) = date {
        crate::modules::exchange_rates::ecb::required_publication_date(
            crate::modules::exchange_rates::DirectConversionContext::SpecificPublicationDate { basis_date: basis, publication_date: date })
            .map_err(|_| status("server-conversion-choice-publication", [date_alias.to_string()]))?;
    }
    row_selection(mode, date, rate, rate_version)
        .map(crate::modules::exchange_rates::conversion_options).transpose()
}

fn row_selection(
    mode: RateMode, date: Option<Date>, rate: Option<i64>, rate_version: Option<i64>,
) -> Option<ExchangeRateSelection> {
    if mode == RateMode::None { return None; }
    let requires_date = matches!(mode, RateMode::Date | RateMode::DateAndRate);
    let requires_rate = matches!(mode, RateMode::Rate | RateMode::DateAndRate);
    Some(ExchangeRateSelection {
        date_rule: i32::from(if requires_date { ExchangeRateDateRule::SpecificPublicationDate } else { ExchangeRateDateRule::PreviousPublication }),
        source: i32::from(if requires_rate { ExchangeRateSource::SavedCustom } else { ExchangeRateSource::Official }),
        specific_rate_date: date.filter(|_| requires_date).map(|date| date.to_string()),
        custom_rate_record_id: rate,
        custom_rate_version: rate_version,
        ..Default::default()
    })
}

pub(crate) enum WaitingSelection {
    Owner,
    Local(Option<ExchangeRateSelection>),
}

pub(crate) struct WaitingRow {
    pub(crate) record_id: i64,
    pub(crate) amount: crate::column_types::money::IsoMoney,
    pub(crate) date: Date,
    pub(crate) amount_column_name: String,
    pub(crate) target_currency: &'static Currency,
    pub(crate) selector: String,
    pub(crate) selection: WaitingSelection,
}

// Listing and the closing check both use this query.
pub(crate) async fn waiting_rows(
    connection: &mut sqlx::PgConnection,
    conversions: &[ConversionColumn],
    currency_sources: &CurrencySources,
    source: &TableSource,
    names: &ColumnNames,
    limit: i64,
) -> Result<Vec<WaitingRow>, Status> {
    let mut waiting = Vec::new();
    for conversion in conversions {
        if waiting.len() as i64 >= limit { break; }
        let currency = currency_sql(&conversion.row_currency, "current_source.", currency_sources)?
            .unwrap_or_else(|| "NULL::TEXT".to_string());
        let currency = format!("COALESCE({currency}, $2::TEXT)");
        let fixed_currency = if !conversion.row_currency.is_row_money() {
            conversion.fixed_currency.as_deref()
        } else {
            None
        };
        let currency_name = conversion.row_currency.currency_key()
            .map_or_else(|| "currency_0".to_string(), currency_alias);
        let sql = format!(
            "SELECT id, {amount} AS amount_0, {currency} AS {currency_name}, {date} AS date_0,
                    {converted} AS converted_0, {link} AS link_0, {rate_mode} AS rate_mode_0, {rate_date} AS rate_date_0, {rate} AS rate_0, {rate_version} AS rate_version_0
             FROM {source} current_source
             WHERE NOT deleted AND {amount} IS NOT NULL AND {currency} <> $1 AND {date} IS NOT NULL
               AND {converted} IS NULL AND {link} IS NULL
             ORDER BY id LIMIT $3",
            amount = quote_identifier(&conversion.amount), date = quote_identifier(&conversion.date),
            currency_name = quote_identifier(&currency_name),
            converted = quote_identifier(&conversion.converted), link = quote_identifier(&conversion.link),
            rate_mode = quote_identifier(&conversion.rate_mode), rate_date = quote_identifier(&conversion.rate_date), rate = quote_identifier(&conversion.rate), rate_version = quote_identifier(&link_version_column_name(&conversion.rate)),
            source = source.read_sql(),
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(conversion.target.iso_alpha_code)
            .bind(fixed_currency)
            .bind(limit - waiting.len() as i64)
            .fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
        for row in rows {
            let saved = read_saved_row(&row, 0, conversion).map_err(crate::error::internal)?;
            let Outcome::Convert { amount, date } = outcome(conversion, &saved, |name| Ok(names.alias(name)?.to_string()))? else { continue; };
            let money = money_from_decimal(amount, saved.currency.as_deref().ok_or_else(|| crate::error::internal("A stored amount has no currency"))?)
                .map_err(crate::error::internal)?;
            waiting.push(WaitingRow {
                record_id: row.try_get("id").map_err(crate::error::internal)?,
                amount: money,
                date, amount_column_name: names.alias(&conversion.amount)?.to_string(),
                target_currency: conversion.target,
                selector: conversion.rate_mode.clone(),
                selection: if conversion.inherit_owner_rate {
                    WaitingSelection::Owner
                } else {
                    WaitingSelection::Local(row_selection(saved.rate_mode, saved.rate_date, saved.rate, saved.rate_version))
                },
            });
        }
    }
    Ok(waiting)
}

/// A row saved without a rate keeps its period from closing until it is converted.
pub(crate) async fn require_converted_until(
    connection: &mut sqlx::PgConnection,
    schema_id: i64,
    until: Date,
) -> Result<(), Status> {
    let tables = sqlx::query!(
        "SELECT definition.id, definition.table_name, definition.columns
         FROM table_definitions definition
         WHERE definition.deleted = FALSE AND definition.schema_id = $1
           AND EXISTS (SELECT 1 FROM table_definition_conversions conversion
                       JOIN table_definition_columns amount ON amount.id = conversion.amount_column_id
                       WHERE amount.table_definition_id = definition.id)
         ORDER BY definition.id",
        schema_id,
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let mut unconverted = Vec::new();
    for row in tables {
        let (id, table, columns) = (row.id, row.table_name, row.columns);
        let columns: Vec<common::proto::kompress::table_definition::ColumnDefinition> =
            serde_json::from_value(columns).map_err(crate::error::internal)?;
        let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(&mut *connection, id, &columns)
            .await
            .map_err(crate::error::internal)?;
        let currency_sources = CurrencySources::load(&mut *connection, id, &mappings).await?;
        let conversions = load(&mut *connection, id, &mappings).await?;
        let source = crate::catalog::shared::table_source::load(&mut *connection, id).await?;
        let names = ColumnNames::from_mappings(&mappings)?;
        for row in waiting_rows(connection, &conversions, &currency_sources, &source, &names, i64::MAX).await? {
            if row.date <= until {
                unconverted.push(format!("{table} #{}", row.record_id));
            }
        }
    }
    if unconverted.is_empty() {
        return Ok(());
    }
    let count = unconverted.len().to_string();
    unconverted.truncate(10);
    Err(crate::i18n::status_args(
        Code::FailedPrecondition,
        "server-conversion-close-without-rate",
        &[("v0", count), ("v1", unconverted.join(", "))],
    ))
}

fn status<const N: usize>(key: &'static str, values: [String; N]) -> Status {
    let args = values
        .into_iter()
        .enumerate()
        .map(|(index, value)| (["v0", "v1", "v2"][index], value))
        .collect::<Vec<_>>();
    crate::i18n::status_args(Code::InvalidArgument, key, &args)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn eur() -> &'static Currency {
        require_iso_currency_code("EUR").unwrap()
    }

    fn date_column(required: bool) -> ColumnDeclaration {
        let mut column = ColumnDeclaration::new("Quote date", FieldType::Date);
        column.required = required;
        column
    }

    fn quote(date_column: &str) -> DeclaredConversion {
        DeclaredConversion {
            amount_column: "Price".into(),
            target_currency: eur(),
            date_column: date_column.into(),
            rate_group: String::new(), inherit_owner_rate: false,
        }
    }

    fn fixed_usd() -> ConversionColumn {
        ConversionColumn {
            amount: "1".into(),
            row_currency: RowCurrency::None,
            fixed_currency: Some("USD".into()),
            converted: "2".into(),
            link: "3".into(),
            date: "4".into(),
            rate_mode: "5".into(), rate_date: "6".into(), rate: "7".into(),
            target: eur(),
            rate_group: String::new(), inherit_owner_rate: false,
        }
    }

    fn saved(amount: Option<&str>, currency: &str, date: Option<Date>) -> SavedConversion {
        SavedConversion {
            amount: amount.map(|amount| Decimal::from_str(amount).unwrap()),
            currency: Some(currency.into()),
            date,
            converted: None,
            link: None,
            rate_mode: RateMode::None,
            rate_date: None,
            rate: None,
            rate_version: None,
        }
    }

    fn names(name: &str) -> Result<String, Status> {
        Ok(name.to_string())
    }

    #[test]
    fn the_date_must_be_a_required_date_column_of_the_table() {
        let required = [date_column(true)];
        assert!(validate_declared(&quote("Quote date"), &required, Some("EUR")).is_ok());
        assert!(validate_declared(&quote("quote DATE"), &required, Some("EUR")).is_ok());
        assert!(validate_declared(&quote("Other"), &required, Some("EUR")).is_err());
        assert!(validate_declared(&quote("Quote date"), &[date_column(false)], Some("EUR")).is_err());
        let text = [ColumnDeclaration::new("Quote date", FieldType::Text)];
        assert!(validate_declared(&quote("Quote date"), &text, Some("EUR")).is_err());
    }

    #[test]
    fn one_side_of_a_conversion_must_be_the_accounting_currency() {
        let priced_in = |currency: &str| {
            let mut price = ColumnDeclaration::new("Price", FieldType::Money);
            price.currency = currency.into();
            [date_column(true), price]
        };
        let target_eur = quote("Quote date");
        assert!(validate_declared(&target_eur, &priced_in("CZK"), Some("CZK")).is_ok());
        assert!(validate_declared(&target_eur, &priced_in("USD"), Some("EUR")).is_ok());
        assert!(validate_declared(&target_eur, &priced_in("USD"), Some("CZK")).is_err());
        assert!(validate_declared(&target_eur, &priced_in("USD"), None).is_err());
    }

    #[test]
    fn no_amount_leaves_the_conversion_empty() {
        let saved = saved(None, "USD", None);
        assert_eq!(outcome(&fixed_usd(), &saved, names).unwrap(), Outcome::Empty);
    }

    #[test]
    fn an_amount_already_in_the_target_has_nothing_to_convert() {
        let saved = saved(Some("950"), "EUR", None);
        assert_eq!(outcome(&fixed_usd(), &saved, names).unwrap(), Outcome::Empty);
    }

    #[test]
    fn a_foreign_amount_needs_its_date() {
        assert!(outcome(&fixed_usd(), &saved(Some("10"), "USD", None), names).is_err());
        let date = Date::constant(2026, 11, 2);
        assert_eq!(
            outcome(&fixed_usd(), &saved(Some("10"), "USD", Some(date)), names).unwrap(),
            Outcome::Convert { amount: Decimal::from(10), date }
        );
    }

    #[test]
    fn every_rate_input_is_part_of_the_written_conversion() {
        let date = Date::constant(2026, 11, 2);
        let before = saved(Some("10.0"), "USD", Some(date));
        let mut after = saved(Some("10.00"), "USD", Some(date));
        after.converted = Some(Decimal::from(9));
        after.link = Some(4);
        assert!(!before.inputs_differ(&after));
        after.rate_mode = RateMode::Date;
        assert!(before.inputs_differ(&after));
        after.rate_mode = RateMode::None;
        after.rate_date = Some(date);
        assert!(before.inputs_differ(&after));
        after.rate_date = None;
        after.rate = Some(9);
        assert!(before.inputs_differ(&after));
        after.rate = None;
        after.rate_version = Some(2);
        assert!(before.inputs_differ(&after));
        assert!(before.inputs_differ(&saved(Some("11"), "USD", Some(date))));
        assert!(before.inputs_differ(&saved(Some("10"), "CZK", Some(date))));
        assert!(before.inputs_differ(&saved(Some("10"), "USD", Some(date.tomorrow().unwrap()))));
    }

    #[test]
    fn generating_names_both_columns_and_ties_them_to_the_amount() {
        let aliases = GeneratedAliases::new(&[]).unwrap();
        let conversion = ConversionDefinition {
            column: String::new(),
            target_currency: "EUR".into(),
            date_column: "Quote date".into(),
            ..Default::default()
        };
        let columns = expand(
            "Price",
            &FieldType::Money,
            &conversion, true,
            &aliases,
            &HashSet::new(),
            &mut HashSet::new(),
            &mut HashSet::new(),
        )
        .unwrap();
        let [converted, link, _, _, _] = columns.as_slice() else { panic!("missing rate controls") };
        assert_eq!(converted.definition.name, "Price in EUR");
        assert_eq!(converted.definition.currency, "EUR");
        assert_eq!(converted.generated_role, Some(companion_role::CONVERTED));
        assert_eq!(link.definition.name, "Price in EUR conversion");
        assert_eq!(link.definition.field_type, FieldType::Link("conversions".into()));
        assert_eq!(link.generated_from.as_deref(), Some("Price"));
    }

    #[test]
    fn one_selector_per_named_group_with_independent_outputs() {
        let amount = |name: &str, group: &str| {
            let mut column = ColumnDeclaration::new(name, FieldType::Money);
            column.conversion = Some(ConversionDefinition {
                target_currency: "EUR".into(), date_column: "Quote date".into(),
                rate_group: group.into(), ..Default::default()
            });
            column
        };
        let expanded = crate::table_definition::models::expand_generated_columns(
            vec![date_column(true), amount("Net", "Invoice"), amount("VAT", "Invoice"),
                 amount("Payment", "Settlement"), amount("Fee", "")],
            &GeneratedAliases::default(),
        ).unwrap();
        let names = |role| expanded.iter().filter(|c| c.generated_role == Some(role))
            .map(|c| c.definition.name.clone()).collect::<Vec<_>>();
        assert_eq!(names(companion_role::RATE), ["Invoice rate", "Settlement rate", "Fee in EUR rate"]);
        assert_eq!(names(companion_role::CONVERSION).len(), 4);
        assert!(declared(&[amount("Net", "Invoice"), amount("VAT", "invoice")], false).is_err());
        let mut other = amount("VAT", "Invoice");
        other.conversion.as_mut().unwrap().date_column = "Tax date".into();
        assert!(declared(&[amount("Net", "Invoice"), other], false).is_err());
    }

    #[test]
    fn incompatible_currency_sources_cannot_share_a_rate() {
        let mut first = fixed_usd();
        first.rate_group = "Invoice".into();
        let mut second = first.clone();
        second.amount = "8".into();
        assert!(validate_groups(&[first.clone(), second.clone()]).is_ok());
        second.fixed_currency = Some("CZK".into());
        assert!(validate_groups(&[first, second]).is_err());
    }

    #[test]
    fn a_generated_name_cannot_take_a_declared_columns_name() {
        let aliases = GeneratedAliases::new(&[]).unwrap();
        let conversion = ConversionDefinition {
            column: "Taken".into(),
            target_currency: "EUR".into(),
            date_column: "Quote date".into(),
            ..Default::default()
        };
        assert!(
            expand(
                "Price",
                &FieldType::Money,
                &conversion, true,
                &aliases,
                &HashSet::from([canonical_alias("Taken")]),
                &mut HashSet::new(),
                &mut HashSet::new(),
            )
            .is_err()
        );
    }

    #[test]
    fn a_global_table_cannot_convert() {
        let mut column = ColumnDeclaration::new("Price", FieldType::Money);
        column.conversion = Some(ConversionDefinition {
            column: String::new(),
            target_currency: "EUR".into(),
            date_column: "Quote date".into(),
            ..Default::default()
        });
        assert!(declared(std::slice::from_ref(&column), true).is_err());
        assert_eq!(declared(&[column], false).unwrap(), vec![quote("Quote date")]);
    }
}
