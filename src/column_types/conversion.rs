//! A rate selection belongs to a record independently of its amounts.
//! Each amount points to that selection and keeps its own conversion proof.

use std::collections::{HashMap, HashSet};

use common::alias::canonical_alias;
use common::field_type::{FieldType, ExchangeRatesField, RateMode};
use common::proto::kompress::table_definition::MoneyRounding;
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
use crate::column_types::money::{IsoMoney, money_from_decimal, require_iso_currency_code};
use crate::column_types::stored_decimal;
use common::row_currency::RowCurrency;
use crate::column_types::row_currency::{CurrencySources, currency_alias, currency_sql};
use crate::currency_conversion::{
    ConversionContext, ConversionDetails, ConversionPurpose, ConversionQuote, ConversionRequest, ConversionTarget,
    CurrencyConversionOptions, RateRequest, RecordReference,
};
use crate::table_definition::managed_table::link_version_column_name;
use crate::table_definition::models::{
    ColumnDeclaration, ExpandedColumn, GeneratedAliases, companion_role,
};

/// The module table the proof link points at.
pub(crate) const CONVERSIONS_TABLE: &str = "conversions";

/// What a request asks for, still using public names.
#[derive(Clone, Debug)]
pub(crate) enum DeclaredConversion {
    Rate {
        name: String,
        source: RateCurrency,
        target: &'static Currency,
        basis: RateBasis,
    },
    Amount { name: String, rate_column: String },
}

#[derive(Clone, Debug)]
pub(crate) enum RateCurrency {
    Fixed(&'static Currency),
    Column(String),
}

#[derive(Clone, Debug)]
pub(crate) enum RateBasis {
    Date(String),
    Owner(String),
}

fn rate_error(name: &str) -> Status {
    status("server-conversion-group", [name.to_owned()])
}

pub(crate) fn declared(
    columns: &[ColumnDeclaration],
    global: bool,
) -> Result<Vec<DeclaredConversion>, Status> {
    use crate::table_definition::operations::post_table_definition::validate_column_alias;
    use common::proto::kompress::table_definition::LinkMode;
    let mut declared = Vec::new();
    for column in columns {
        let evidence = column.field_type.link_target().is_some_and(|target| {
            common::alias::canonical_table_name(target)
                == crate::modules::exchange_rates::application::storage::METADATA
        });
        if evidence != column.exchange_rate.is_some() {
            return Err(rate_error(&column.name));
        }
        if global && (evidence || column.conversion.is_some()) {
            return Err(status("server-conversion-global", [column.name.clone()]));
        }
        if let Some(rate) = &column.exchange_rate {
            if column.link_mode != LinkMode::Copied || column.required || column.unique
                || column.linked_value.is_some() || !column.ledger_postings.is_empty()
                || column.row_currency.is_some() || column.accounting.is_some()
            {
                return Err(rate_error(&column.name));
            }
            let source = match (rate.source_currency.as_str(), rate.source_currency_column.as_str()) {
                ("", "") => return Err(rate_error(&column.name)),
                (currency, "") => RateCurrency::Fixed(require_iso_currency_code(currency).map_err(Status::invalid_argument)?),
                ("", alias) => RateCurrency::Column(validate_column_alias(alias)?),
                _ => return Err(rate_error(&column.name)),
            };
            let basis = match (rate.date_column.as_str(), rate.owner_rate_column.as_str()) {
                ("", "") => return Err(rate_error(&column.name)),
                (alias, "") => RateBasis::Date(validate_column_alias(alias)?),
                ("", alias) => RateBasis::Owner(validate_column_alias(alias)?),
                _ => return Err(rate_error(&column.name)),
            };
            declared.push(DeclaredConversion::Rate {
                name: column.name.clone(),
                source,
                target: require_iso_currency_code(&rate.target_currency).map_err(Status::invalid_argument)?,
                basis,
            });
        }
        if let Some(conversion) = &column.conversion {
            if !column.field_type.is_money() {
                return Err(status("server-conversion-not-money", [column.name.clone()]));
            }
            declared.push(DeclaredConversion::Amount {
                name: column.name.clone(),
                rate_column: validate_column_alias(&conversion.rate_column)?,
            });
        }
    }
    Ok(declared)
}

/// Rates own the three choice fields. Money columns own only their results.
pub(crate) fn expand(
    column: &ColumnDeclaration,
    targets: &HashMap<String, String>,
    aliases: &GeneratedAliases,
    requested_names: &HashSet<String>,
    generated_names: &mut HashSet<String>,
    claimed: &mut HashSet<String>,
) -> Result<Vec<ExpandedColumn>, Status> {
    let name = &column.name;
    let mut columns = Vec::new();
    let mut generate = |default_name: String, field_type: FieldType, role: &'static str| {
        let alias = aliases.of(&default_name).to_string();
        claimed.insert(default_name);
        let canonical = canonical_alias(&alias);
        if requested_names.contains(&canonical) || !generated_names.insert(canonical) {
            return Err(status("server-template-34c320955266", [alias]));
        }
        let mut definition = ColumnDeclaration::new(alias, field_type);
        if matches!(definition.field_type, FieldType::Link(_)) {
            definition.link_mode = common::proto::kompress::table_definition::LinkMode::Copied;
        }
        definition.required = role == companion_role::RATE_MODE;
        columns.push(ExpandedColumn {
            definition,
            generated_from: Some(name.clone()),
            generated_role: Some(role),
        });
        Ok(())
    };
    if column.exchange_rate.is_some() {
        generate(format!("{name} rate mode"), ExchangeRatesField::RateMode.into(), companion_role::RATE_MODE)?;
        generate(format!("{name} rate date"), FieldType::Date, companion_role::RATE_DATE)?;
        generate(format!("{name} rate"), FieldType::Link(
            crate::modules::exchange_rates::CUSTOM_EXCHANGE_RATES_TABLE_NAME.into()), companion_role::RATE)?;
    } else if let Some(conversion) = &column.conversion {
        if !column.field_type.is_money() {
            return Err(status("server-conversion-not-money", [name.clone()]));
        }
        let target = targets.get(&canonical_alias(&conversion.rate_column))
            .ok_or_else(|| rate_error(&conversion.rate_column))?;
        let target = require_iso_currency_code(target).map_err(Status::invalid_argument)?.iso_alpha_code;
        let result = match conversion.column.trim() {
            "" => format!("{name} in {target}"),
            chosen => chosen.to_string(),
        };
        generate(result.clone(), column.field_type.clone(), companion_role::CONVERTED)?;
        generate(format!("{result} conversion"), FieldType::Link(CONVERSIONS_TABLE.into()), companion_role::CONVERSION)?;
        columns[0].definition.currency = target.to_string();
        columns[0].definition.rounding = MoneyRounding::HalfUp.into();
    }
    Ok(columns)
}

/// Validate user-facing dependencies during blueprint planning and again at creation.
pub(crate) fn validate_declared(
    declared: &DeclaredConversion,
    columns: &[ColumnDeclaration],
    accounting_currency: Option<&str>,
) -> Result<(), Status> {
    let DeclaredConversion::Rate { name, source, target, basis } = declared else { return Ok(()) };
    if let RateBasis::Date(date) = basis
        && !columns.iter().any(|column| {
            canonical_alias(&column.name) == canonical_alias(date)
                && column.field_type == FieldType::Date && column.required
        })
    {
        return Err(status("server-conversion-date", [name.clone(), date.clone()]));
    }
    let target = target.iso_alpha_code;
    if !accounting_currency.is_some_and(|accounting| {
        target == accounting || match source {
            RateCurrency::Fixed(iso) => iso.iso_alpha_code == accounting || iso.iso_alpha_code == target,
            RateCurrency::Column(_) => true,
        }
    }) {
        return Err(status("server-conversion-target", [
            name.clone(), accounting_currency.unwrap_or_default().into(), target.into(),
        ]));
    }
    Ok(())
}

pub(crate) async fn record_declared(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    schema_id: i64,
    declared: &[DeclaredConversion],
    columns: &[ColumnDeclaration],
) -> Result<(), Status> {
    if declared.is_empty() { return Ok(()) }
    let accounting_currency =
        crate::catalog::repo::profiles::accounting_currency_by_id(&mut **tx, schema_id)
            .await
            .and_then(crate::catalog::repo::required)
            .map_err(crate::error::internal)?;
    let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(&mut **tx, table_definition_id, &[])
        .await.map_err(crate::error::internal)?;
    let names = ColumnNames::from_mappings(&mappings)?;
    let resolve = |alias: &str| {
        let physical = names.physical(alias)?;
        mappings.iter().find(|column| column.physical_name == physical).ok_or_else(|| rate_error(alias))
    };
    // Definitions may follow their consumers in the request.
    for declaration in declared {
        let DeclaredConversion::Rate { name, source, target, basis } = declaration else { continue };
        validate_declared(declaration, columns, accounting_currency.as_deref())?;
        let (date, owner) = match basis {
            RateBasis::Date(date) => (Some(resolve(date)?.id), None),
            RateBasis::Owner(owner) => (None, Some(owner)),
        };
        let (currency, source_id, field) = match source {
            RateCurrency::Fixed(iso) => (Some(iso.iso_alpha_code), None, None),
            RateCurrency::Column(alias) => {
                let virtual_field = mappings.iter().filter_map(|column| column.row_currency.source_currency_field())
                    .find(|field| canonical_alias(field) == canonical_alias(alias));
                if let Some(field) = virtual_field {
                    (None, None, Some(field))
                } else {
                    let source = resolve(alias)?;
                    if !source.field_type.is_currency() { return Err(rate_error(name)); }
                    (None, Some(source.id), None)
                }
            }
        };
        sqlx::query(
            "INSERT INTO table_definition_rates
                 (rate_column_id, target_currency, source_currency, source_currency_column_id,
                  source_currency_field, date_column_id, owner_rate_name)
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        ).bind(resolve(name)?.id).bind(target.iso_alpha_code).bind(currency).bind(source_id)
            .bind(field).bind(date).bind(owner).execute(&mut **tx).await.map_err(crate::error::internal)?;
    }
    for declaration in declared {
        let DeclaredConversion::Amount { name, rate_column } = declaration else { continue };
        let amount = resolve(name)?;
        let rate_id = resolve(rate_column)?.id;
        let converted = companion(&mappings, &amount.physical_name, companion_role::CONVERTED)?;
        let proof = companion(&mappings, &amount.physical_name, companion_role::CONVERSION)?;
        let (target, fixed, source, field) = sqlx::query_as::<_, (String, Option<String>, Option<String>, Option<String>)>(
            "SELECT rate.target_currency, rate.source_currency, source.physical_name, rate.source_currency_field
             FROM table_definition_rates rate
             LEFT JOIN table_definition_columns source ON source.id = rate.source_currency_column_id
             WHERE rate.rate_column_id = $1",
        ).bind(rate_id).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?
            .ok_or_else(|| rate_error(rate_column))?;
        let source_key = match (&source, &field) {
            (Some(column), _) => Some(common::row_currency::CurrencyKey::Column(column)),
            (_, Some(field)) => mappings.iter()
                .find(|mapping| mapping.row_currency.source_currency_field() == Some(field.as_str()))
                .and_then(|mapping| mapping.row_currency.currency_key()),
            _ => None,
        };
        if converted.currency.as_deref() != Some(target.as_str()) || amount.currency != fixed
            || amount.row_currency.currency_key() != source_key
        {
            return Err(rate_error(rate_column));
        }
        sqlx::query(
            "INSERT INTO table_definition_conversions
                 (amount_column_id, converted_column_id, link_column_id, rate_column_id)
             VALUES ($1, $2, $3, $4)",
        ).bind(amount.id).bind(converted.id).bind(proof.id).bind(rate_id)
            .execute(&mut **tx).await.map_err(crate::error::internal)?;
    }
    Ok(())
}

pub(crate) async fn copy_table(
    tx: &mut Transaction<'_, Postgres>,
    source_table_id: i64,
    target_table_id: i64,
) -> Result<(), Status> {
    // The target owner's rates may not be copied yet. Resolve their aliases
    // through the new lifecycle link once every table is present.
    sqlx::query(
        "INSERT INTO table_definition_rates
             (rate_column_id, target_currency, source_currency, source_currency_column_id,
              source_currency_field, date_column_id, owner_rate_name)
         SELECT copy.id, rate.target_currency, rate.source_currency, copy_source.id,
                rate.source_currency_field, copy_date.id, owner.display_name
         FROM table_definition_rates rate
         JOIN table_definition_columns original ON original.id = rate.rate_column_id
         JOIN table_definition_columns copy ON copy.table_definition_id = $2 AND copy.physical_name = original.physical_name
         LEFT JOIN table_definition_columns source ON source.id = rate.source_currency_column_id
         LEFT JOIN table_definition_columns copy_source ON copy_source.table_definition_id = $2 AND copy_source.physical_name = source.physical_name
         LEFT JOIN table_definition_columns date ON date.id = rate.date_column_id
         LEFT JOIN table_definition_columns copy_date ON copy_date.table_definition_id = $2 AND copy_date.physical_name = date.physical_name
         LEFT JOIN table_definition_columns owner ON owner.id = rate.owner_rate_column_id
         WHERE original.table_definition_id = $1",
    ).bind(source_table_id).bind(target_table_id).execute(&mut **tx).await.map_err(crate::error::internal)?;
    sqlx::query(
        "INSERT INTO table_definition_conversions
             (amount_column_id, converted_column_id, link_column_id, rate_column_id)
         SELECT target_amount.id, target_converted.id, target_link.id, target_rate.id
         FROM table_definition_conversions conversion
         JOIN table_definition_columns amount ON amount.id = conversion.amount_column_id
         JOIN table_definition_columns converted ON converted.id = conversion.converted_column_id
         JOIN table_definition_columns link ON link.id = conversion.link_column_id
         JOIN table_definition_columns rate ON rate.id = conversion.rate_column_id
         JOIN table_definition_columns target_amount ON target_amount.table_definition_id = $2 AND target_amount.physical_name = amount.physical_name
         JOIN table_definition_columns target_converted ON target_converted.table_definition_id = $2 AND target_converted.physical_name = converted.physical_name
         JOIN table_definition_columns target_link ON target_link.table_definition_id = $2 AND target_link.physical_name = link.physical_name
         JOIN table_definition_columns target_rate ON target_rate.table_definition_id = $2 AND target_rate.physical_name = rate.physical_name
         WHERE amount.table_definition_id = $1",
    ).bind(source_table_id).bind(target_table_id).execute(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(())
}

/// Companion columns travel with their parent. A rate can outlive every
/// amount that used it, but a surviving amount must retain its rate.
pub(crate) async fn guard_column_removal(
    tx: &mut Transaction<'_, Postgres>,
    remove_ids: &[i64],
) -> Result<(), Status> {
    let dependent = sqlx::query_as::<_, (String, String)>(
        "SELECT removed.display_name, dependent.display_name
         FROM table_definition_rates rate
         JOIN table_definition_columns dependent ON dependent.id = rate.rate_column_id
         JOIN table_definition_columns removed ON removed.id IN (rate.date_column_id, rate.source_currency_column_id, rate.owner_rate_column_id)
             OR (removed.table_definition_id = dependent.table_definition_id
                 AND removed.currency_fill = 'locked_to_source' AND removed.currency_column = rate.source_currency_field
                 AND NOT EXISTS (SELECT 1 FROM table_definition_columns other
                                 WHERE other.table_definition_id = dependent.table_definition_id
                                   AND other.currency_fill = 'locked_to_source' AND other.currency_column = rate.source_currency_field
                                   AND NOT other.id = ANY($1)))
         WHERE removed.id = ANY($1) AND NOT dependent.id = ANY($1)
         UNION ALL
         SELECT removed.display_name, amount.display_name
         FROM table_definition_conversions conversion
         JOIN table_definition_columns amount ON amount.id = conversion.amount_column_id
         JOIN table_definition_columns removed ON removed.id = conversion.rate_column_id
         WHERE removed.id = ANY($1) AND NOT amount.id = ANY($1)
         LIMIT 1",
    ).bind(remove_ids).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    if let Some((removed, dependent)) = dependent {
        return Err(status("server-conversion-removal", [removed, dependent]));
    }
    Ok(())
}

/// A named rate exists even on a table with no money columns. One entry
/// per attached conversion, or one with no member when used only by children.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ConversionColumn {
    pub(crate) accepted: String,
    pub(crate) rate_column: String,
    pub(crate) row_currency: RowCurrency,
    pub(crate) fixed_currency: Option<String>,
    pub(crate) date: Option<String>,
    pub(crate) rate_mode: String,
    pub(crate) rate_date: String,
    pub(crate) rate: String,
    pub(crate) target: &'static Currency,
    pub(crate) owner_rate: Option<String>,
    pub(crate) inherit_owner_rate: bool,
    pub(crate) member: Option<ConversionMember>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ConversionMember {
    pub(crate) amount: String,
    pub(crate) converted: String,
    pub(crate) link: String,
}

impl ConversionColumn {
    pub(crate) fn inputs(&self) -> impl Iterator<Item = &str> {
        let currency = match &self.row_currency {
            RowCurrency::Amount { currency_column } => Some(currency_column.as_str()),
            RowCurrency::SourceAmount { source, .. } => Some(source.link_column.as_str()),
            RowCurrency::None | RowCurrency::Currency { .. } => None,
        };
        [&self.rate_mode, &self.rate_date, &self.rate].into_iter().map(String::as_str)
            .chain(self.date.as_deref())
            .chain(self.member.as_ref().map(|member| member.amount.as_str()))
            .chain(currency)
    }

    pub(crate) fn outputs(&self) -> impl Iterator<Item = &str> {
        [self.accepted.as_str(), self.rate_date.as_str()].into_iter()
            .chain(self.member.iter().flat_map(|member| [member.converted.as_str(), member.link.as_str()]))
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
                || (include_waiting && saved.get(*index).is_some_and(|row| row.is_waiting(conversion)))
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
    #[derive(sqlx::FromRow)]
    struct Row {
        accepted: String, rate_column: String,
        source_currency: Option<String>, source_column: Option<String>, source_field: Option<String>,
        target_currency: String, date: Option<String>, owner_rate: Option<String>,
        amount: Option<String>, converted: Option<String>, link: Option<String>,
    }
    let rows = sqlx::query_as::<_, Row>(
        "SELECT selector.physical_name AS accepted, selector.display_name AS rate_column,
                rate.source_currency, currency.physical_name AS source_column, rate.source_currency_field AS source_field,
                rate.target_currency, basis.physical_name AS date, owner.physical_name AS owner_rate,
                amount.physical_name AS amount, converted.physical_name AS converted, link.physical_name AS link
         FROM table_definition_rates rate
         JOIN table_definition_columns selector ON selector.id = rate.rate_column_id
         LEFT JOIN table_definition_columns currency ON currency.id = rate.source_currency_column_id
         LEFT JOIN table_definition_columns basis ON basis.id = rate.date_column_id
         LEFT JOIN table_definition_columns owner ON owner.id = rate.owner_rate_column_id
         LEFT JOIN table_definition_conversions conversion ON conversion.rate_column_id = rate.rate_column_id
         LEFT JOIN table_definition_columns amount ON amount.id = conversion.amount_column_id
         LEFT JOIN table_definition_columns converted ON converted.id = conversion.converted_column_id
         LEFT JOIN table_definition_columns link ON link.id = conversion.link_column_id
         WHERE selector.table_definition_id = $1
         ORDER BY selector.ordinal, amount.ordinal",
    )
    .bind(table_definition_id)
    .fetch_all(executor)
    .await
    .map_err(crate::error::internal)?;
    rows.into_iter().map(|row| {
        let row_currency = match (row.source_column, row.source_field) {
            (Some(currency_column), None) => RowCurrency::Amount { currency_column },
            (None, Some(field)) => mappings.iter()
                .find(|mapping| mapping.row_currency.source_currency_field() == Some(field.as_str()))
                .map(|mapping| mapping.row_currency.clone())
                .ok_or_else(|| crate::error::internal("Rate currency source is missing"))?,
            (None, None) if row.source_currency.is_some() => RowCurrency::None,
            _ => return Err(crate::error::internal("Invalid rate currency source")),
        };
        let member = match (row.amount, row.converted, row.link) {
            (Some(amount), Some(converted), Some(link)) => Some(ConversionMember { amount, converted, link }),
            (None, None, None) => None,
            _ => return Err(crate::error::internal("Incomplete money conversion")),
        };
        Ok(ConversionColumn {
            row_currency, member,
            fixed_currency: row.source_currency,
            target: require_iso_currency_code(&row.target_currency).map_err(crate::error::internal)?,
            rate_column: row.rate_column,
            inherit_owner_rate: row.owner_rate.is_some(),
            owner_rate: row.owner_rate,
            rate_mode: companion(mappings, &row.accepted, companion_role::RATE_MODE)?.physical_name.clone(),
            rate_date: companion(mappings, &row.accepted, companion_role::RATE_DATE)?.physical_name.clone(),
            rate: companion(mappings, &row.accepted, companion_role::RATE)?.physical_name.clone(),
            accepted: row.accepted,
            date: row.date,
        })
    }).collect()
}

pub(crate) fn companion<'a>(mappings: &'a [TableColumnMapping], amount: &str, role: &str) -> Result<&'a TableColumnMapping, Status> {
    mappings.iter().find(|mapping| mapping.generated_from_physical_column.as_deref() == Some(amount)
        && mapping.generated_role.as_deref() == Some(role))
        .ok_or_else(|| crate::error::internal("A conversion companion is missing"))
}

pub(crate) fn prepare_modes(
    mappings: &[TableColumnMapping], data: &mut PhysicalRow<Cell>, default_for: impl Fn(&str) -> bool, names: &ColumnNames,
) -> Result<(), Status> {
    for mapping in mappings.iter().filter(|mapping| mapping.field_type == FieldType::ExchangeRates(ExchangeRatesField::RateMode)) {
        if !data.contains_key(&mapping.physical_name) && default_for(&mapping.physical_name) {
            data.insert(mapping.physical_name.clone(), Cell::Text(RateMode::None.as_str().into()));
        }
        if let Some(value) = data.get(&mapping.physical_name) {
            let valid = matches!(value, Cell::Text(value) if RateMode::parse(value).is_ok());
            if !valid { return Err(status("server-conversion-rate-mode", [names.alias(&mapping.physical_name)?.to_string()])); }
        }
    }
    Ok(())
}

pub(crate) fn is_accepted_link(mapping: &TableColumnMapping) -> bool {
    mapping.generated_from_physical_column.is_none() && mapping.field_type.link_target().is_some_and(|target|
        common::alias::canonical_table_name(target) == crate::modules::exchange_rates::application::storage::METADATA)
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
        if (server_filled || is_accepted_link(mapping)) && data.contains_key(&mapping.physical_name) {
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
    pub(crate) accepted: Option<i64>,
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
    pub(crate) fn is_waiting(&self, column: &ConversionColumn) -> bool {
        self.accepted.is_none() && self.currency.as_deref().is_some_and(|currency| currency != column.target.iso_alpha_code)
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

fn read_saved_row(
    row: &PgRow,
    index: usize,
    conversion: &ConversionColumn,
) -> Result<SavedConversion, sqlx::Error> {
    Ok(SavedConversion {
        accepted: row.try_get(format!("accepted_{index}").as_str())?,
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

fn member_select(column: &ConversionColumn) -> (String, String, String) {
    match &column.member {
        Some(member) => (quote_identifier(&member.amount), quote_identifier(&member.converted), quote_identifier(&member.link)),
        None => ("NULL::NUMERIC".into(), "NULL::NUMERIC".into(), "NULL::BIGINT".into()),
    }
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
            let (amount, converted, link) = member_select(conversion);
            let date = conversion.date.as_deref().map(quote_identifier).unwrap_or_else(|| "NULL::DATE".into());
            Ok(format!(
                "{} AS accepted_{index}, {amount} AS amount_{index}, {currency} AS {}, {date} AS date_{index}, {converted} AS converted_{index}, {link} AS link_{index}, {} AS rate_mode_{index}, {} AS rate_date_{index}, {} AS rate_{index}, {} AS rate_version_{index}",
                quote_identifier(&conversion.accepted),
                quote_identifier(&currency_name),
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

/// The row as it stands before an update, for [`plan_settlement`] to compare with.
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
    /// Physical rate columns explicitly selected for a fresh quote.
    pub(crate) refresh: HashSet<String>,
    /// A verified row history snapshot, never user-supplied values.
    pub(crate) restore: Option<&'a serde_json::Value>,
    /// Locked source values of a duplicate retaining the original terms.
    pub(crate) duplicate: Option<&'a [SavedConversion]>,
    pub(crate) inherited: bool,
}

struct PlannedRate<'a> {
    column: &'a ConversionColumn,
    quote: Option<(RateRequest, ConversionDetails)>,
    accepted: Option<i64>,
    date: Option<Date>,
    changed: bool,
}

struct PlannedAmount<'a> {
    selection: usize,
    member: &'a ConversionMember,
    value: PlannedValue,
}

enum PlannedValue {
    Empty,
    SameCurrency(IsoMoney),
    Converted(ConversionRequest, ConversionQuote),
}

pub(crate) struct SettlementPlan<'a> {
    revision: i64,
    rates: Vec<PlannedRate<'a>>,
    amounts: Vec<PlannedAmount<'a>>,
    changed_columns: std::collections::BTreeSet<String>,
}

impl SettlementPlan<'_> {
    pub(crate) fn is_empty(&self) -> bool {
        self.changed_columns.is_empty()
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
            rates: Vec::new(), amounts: Vec::new(),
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
    let mut inherited = super::inherited_rate::resolve(tx, context, conversions, &current).await?;
    let snapshot = review.and_then(|review| review.restore);
    let mut rates = Vec::<PlannedRate<'a>>::new();
    let mut indices = HashMap::new();
    let mut amounts = Vec::new();
    let mut changed_columns = std::collections::BTreeSet::new();
    for (index, (column, saved)) in conversions.iter().zip(&current).enumerate() {
        let previous = before.and_then(|rows| rows.get(index));
        let key = column.accepted.as_str();
        let historical = snapshot.and_then(|snapshot| snapshot.get(key));
        let restored = historical.filter(|value| !value.is_null())
            .map(|value| value.as_i64().ok_or_else(|| crate::error::internal("Invalid accepted quote in history")))
            .transpose()?;
        let refresh = review.is_some_and(|review| review.refresh.contains(key));
        let previous_id = previous.and_then(|old| old.accepted);
        if saved.accepted != previous_id {
            return Err(status("server-conversion-generated", [column.rate_column.clone()]));
        }
        if let Some(old) = previous && old.accepted.is_some() {
            if historical.is_none() && matches!(saved.rate_mode, RateMode::None | RateMode::Rate)
                && saved.rate_date != old.rate_date
            {
                return Err(status("server-conversion-generated", [context.names.alias(&column.rate_date)?.to_owned()]));
            }
            // Filling a previously empty amount can use the existing acceptance
            // directly. Replacing a proof or changing the rate needs review.
            if !accounting_source && review.is_none()
                && (old.selection_differs(saved) || (old.link.is_some() && old.inputs_differ(saved)))
            {
                let name = column.member.as_ref().map_or(key, |member| member.amount.as_str());
                return Err(crate::i18n::status_args(Code::FailedPrecondition, "server-conversion-final",
                    &[("v0", context.names.alias(name)?.to_owned())]));
            }
        }
        if snapshot.is_some() && historical.is_none() && previous.is_some_and(|old| !old.inputs_differ(saved)) {
            continue;
        }
        let selection = if let Some(&selection) = indices.get(key) {
            selection
        } else {
            let explicit_date = matches!(saved.rate_mode, RateMode::Date | RateMode::DateAndRate);
            let chosen_date = if explicit_date || (previous_id.is_none() && historical.is_none()) {
                saved.rate_date
            } else { None };
            let options = if column.inherit_owner_rate {
                if saved.rate_mode != RateMode::None || saved.rate.is_some() || refresh
                    || saved.rate_date != previous.and_then(|old| old.rate_date)
                {
                    return Err(super::inherited_rate::invalid(&column.rate_column));
                }
                None
            } else if let (Some(date), Some(currency)) = (saved.date, saved.currency.as_deref()) {
                row_options(tx, context.profile_name, saved.rate_mode, chosen_date, saved.rate, saved.rate_version,
                    date, currency, column.target.iso_alpha_code,
                    context.names.alias(&column.rate_mode)?, context.names.alias(&column.rate_date)?, context.names.alias(&column.rate)?).await?
            } else {
                validate_choice_inputs(saved.rate_mode, chosen_date, saved.rate,
                    context.names.alias(&column.rate_mode)?, context.names.alias(&column.rate_date)?, context.names.alias(&column.rate)?)?;
                None
            };
            let mut accepted = None;
            let mut quote = None;
            if let Some(currency) = saved.currency.as_deref().filter(|currency| *currency != column.target.iso_alpha_code) {
                let original_currency = require_iso_currency_code(currency).map_err(crate::error::internal)?;
                let target = column.target.iso_alpha_code;
                let request = |basis_date| RateRequest {
                    profile_name: context.profile_name.to_owned(), basis_date, original_currency,
                    target_currency: column.target, options: options.clone(),
                };
                if column.inherit_owner_rate {
                    let owner = inherited.remove(key).flatten();
                    if historical.is_some() && owner.as_ref().map(|quote| quote.id) != restored {
                        return Err(super::inherited_rate::invalid(&column.rate_column));
                    }
                    if let Some(owner) = owner {
                        accepted = Some(owner.id);
                        quote = Some((request(owner.basis), owner.details));
                    }
                } else {
                    let basis = saved.date.ok_or_else(|| status("server-conversion-no-date",
                        [column.rate_column.clone(), column.date.as_deref().and_then(|date| context.names.alias(date).ok())
                            .unwrap_or_default().to_owned()]))?;
                    let request = request(basis);
                    // A stored NULL is a historical waiting state. Only a deliberate
                    // refresh or changed selection should consult today's provider.
                    let copy = review.and_then(|review| review.duplicate)
                        .and_then(|rows| rows.get(index)).filter(|old| !old.selection_differs(saved));
                    let pinned = if historical.is_some() {
                        Some(restored)
                    } else if let Some(old) = copy {
                        Some(old.accepted)
                    } else {
                        previous.filter(|old| !refresh && old.accepted.is_some() && !old.selection_differs(saved))
                            .map(|old| old.accepted)
                    };
                    if let Some(pin) = pinned {
                        if let Some(id) = pin {
                            let old = crate::modules::exchange_rates::application::accepted_quote(tx, context.profile_name, id).await?;
                            old.require_pair(currency, target)?;
                            if old.basis != basis {
                                return Err(crate::i18n::status(Code::FailedPrecondition, "server-link-review-required"));
                            }
                            accepted = Some(id);
                            quote = Some((request, old.details));
                        }
                    } else if let Some(details) = crate::currency_conversion::quote_row(tx, &request).await? {
                        if let Some(id) = previous_id && previous.is_some_and(|old| !old.selection_differs(saved)) {
                            let old = crate::modules::exchange_rates::application::accepted_quote(tx, context.profile_name, id).await?;
                            if old.basis == basis && old.details == details { accepted = Some(id); }
                        }
                        quote = Some((request, details));
                    }
                }
                if previous_id.is_some() && quote.is_none() && historical.is_none() {
                    return Err(status("server-conversion-replacement-unavailable", [column.rate_column.clone()]));
                }
            } else if restored.is_some() {
                return Err(crate::i18n::status(Code::FailedPrecondition, "server-link-review-required"));
            }
            let date = quote.as_ref().and_then(|(_, details)| details.rate_date)
                .or_else(|| if explicit_date { saved.rate_date } else { None });
            let changed = accepted != saved.accepted || (accepted.is_none() && quote.is_some());
            if changed { changed_columns.insert(column.accepted.clone()); }
            if date != saved.rate_date { changed_columns.insert(column.rate_date.clone()); }
            let selection = rates.len();
            indices.insert(key, selection);
            rates.push(PlannedRate { column, quote, accepted, date, changed: changed || date != saved.rate_date });
            selection
        };
        let Some(member) = &column.member else { continue };
        let rate = &rates[selection];
        if !rate.changed && previous.is_some_and(|old| !old.inputs_differ(saved) && old.link.is_some()) {
            continue;
        }
        let value = match (saved.amount, &rate.quote) {
            (Some(amount), Some((selection, details))) => {
                let request = ConversionRequest {
                    profile_name: context.profile_name.to_owned(),
                    original: money_from_decimal(amount, selection.original_currency.iso_alpha_code)
                        .map_err(crate::error::internal)?,
                    target_currency: selection.target_currency,
                    basis_date: selection.basis_date,
                    rounding: MoneyRounding::HalfUp,
                    purpose: ConversionPurpose::RowValue,
                    options: selection.options.clone(),
                };
                let quote = crate::modules::exchange_rates::application::apply_rate(&request, details)?;
                PlannedValue::Converted(request, quote)
            }
            // The target column includes domestic amounts in totals. No rate,
            // rounding or conversion evidence is needed for these amounts.
            (Some(amount), None) if saved.currency.as_deref() == Some(column.target.iso_alpha_code) => {
                PlannedValue::SameCurrency(IsoMoney::from_decimal(amount, column.target))
            }
            (Some(_), None) if saved.currency.is_none() => {
                return Err(crate::error::internal("A stored amount has no currency"));
            }
            _ => PlannedValue::Empty,
        };
        let converted = match &value {
            PlannedValue::Empty => None,
            PlannedValue::SameCurrency(original) => Some(*original.amount()),
            PlannedValue::Converted(_, quote) => Some(*quote.converted.amount()),
        };
        let proof_changed = saved.link.is_some() || matches!(value, PlannedValue::Converted(..));
        if converted == saved.converted && !proof_changed { continue; }
        if converted != saved.converted { changed_columns.insert(member.converted.clone()); }
        if proof_changed { changed_columns.insert(member.link.clone()); }
        amounts.push(PlannedAmount { selection, member, value });
    }
    Ok(SettlementPlan { revision, rates, amounts, changed_columns })
}

/// The accepted link and each converted amount move together in one row revision.
pub(crate) async fn apply_settlement(
    tx: &mut Transaction<'_, Postgres>,
    mut plan: SettlementPlan<'_>,
    context: &SaveContext<'_>,
) -> Result<(), Status> {
    if plan.is_empty() { return Ok(()) }
    let actor = context.actor.ok_or_else(|| crate::error::internal("Currency conversion requires an acting user"))?;
    let revision = plan.revision;
    let record = |name: &str| RecordReference {
        table_definition_id: context.table_definition_id,
        record_id: context.record_id,
        row_revision: revision,
        column_physical_name: name.to_owned(),
    };
    let mut assignments = Vec::new();
    let mut writes = Vec::new();
    let mut rate_writes = Vec::new();
    for rate in &mut plan.rates {
        if !rate.changed { continue; }
        if let Some((request, details)) = &rate.quote && rate.accepted.is_none() {
            rate.accepted = Some(crate::modules::exchange_rates::application::storage::accept(
                tx, context.source.schema_id, request, details, actor, record(&rate.column.accepted),
            ).await?);
        }
        let first = rate_writes.len() * 3 + 2;
        assignments.push(format!(
            "{} = ${first}, {} = ${}, {} = ${}",
            quote_identifier(&rate.column.accepted),
            quote_identifier(&link_version_column_name(&rate.column.accepted)), first + 1,
            quote_identifier(&rate.column.rate_date), first + 2,
        ));
        rate_writes.push((rate.accepted, rate.date));
    }
    for write in plan.amounts {
        let (converted, proof) = match write.value {
            PlannedValue::Empty => (None, None),
            PlannedValue::SameCurrency(original) => (Some(*original.amount()), None),
            PlannedValue::Converted(request, quote) => {
                let accepted = plan.rates[write.selection].accepted
                    .ok_or_else(|| crate::error::internal("A conversion has no accepted quote"))?;
                let receipt = crate::currency_conversion::record_row_quote(
                    tx, &request, ConversionContext {
                        actor, target: ConversionTarget::Record(record(&write.member.converted)),
                    }, quote, accepted,
                ).await?;
                (Some(*receipt.conversion.converted.amount()), Some(receipt.evidence_id))
            }
        };
        let first = (rate_writes.len() + writes.len()) * 3 + 2;
        assignments.push(format!(
            "{} = ${first}, {} = ${}, {} = ${}",
            quote_identifier(&write.member.converted), quote_identifier(&write.member.link), first + 1,
            quote_identifier(&link_version_column_name(&write.member.link)), first + 2,
        ));
        writes.push((converted, proof));
    }
    let sql = format!(
        "UPDATE {} SET {} WHERE id = $1 AND ({})",
        context.source.physical_relation(),
        assignments.join(", "),
        context.source.scope_predicate(),
    );
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(context.record_id);
    for (link, date) in rate_writes {
        query = query.bind(link).bind(link.map(|_| 1_i64)).bind(date.map(|date| date.to_sqlx()));
    }
    for (converted, link) in writes {
        query = query.bind(converted).bind(link).bind(link.map(|_| 1_i64));
    }
    query.execute(&mut **tx).await.map_err(|error| {
        crate::tables_data::row_locks::immutability_status(&error)
            .unwrap_or_else(|| crate::error::internal(error))
    })?;
    Ok(())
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
    pub(crate) amount: Option<crate::column_types::money::IsoMoney>,
    pub(crate) source_currency: &'static Currency,
    pub(crate) rate_column: String,
    pub(crate) date: Date,
    pub(crate) amount_column_name: String,
    pub(crate) target_currency: &'static Currency,
    pub(crate) selector: String,
    pub(crate) selection: WaitingSelection,
}

/// Follow declaration IDs and lifecycle ownership to the effective basis.
/// The accounting close guard has no viewer, the waiting list does.
async fn waiting_basis(
    connection: &mut sqlx::PgConnection, mut table: i64, column: &ConversionColumn, role: Option<&str>,
) -> Result<Option<String>, Status> {
    let mut date = column.date.clone();
    let mut owner = column.owner_rate.clone();
    let mut joins = Vec::new();
    let mut visited = HashSet::new();
    let mut alias = "current_source".to_owned();
    while let Some(rate) = owner {
        if !visited.insert(table) { return Err(super::inherited_rate::invalid(&column.rate_column)); }
        let (parent, link) = crate::tables_data::row_locks::owner_link(connection, table).await?
            .ok_or_else(|| super::inherited_rate::invalid(&column.rate_column))?;
        if let Some(role) = role {
            match crate::auth::rbac::authorize_catalogue_read_on(connection, role, parent).await {
                Ok(()) => (),
                Err(status) if status.code() == Code::PermissionDenied => return Ok(None),
                Err(status) => return Err(status),
            }
        }
        let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(&mut *connection, parent, &[])
            .await.map_err(crate::error::internal)?;
        let parent_column = load(&mut *connection, parent, &mappings).await?.into_iter()
            .find(|candidate| candidate.accepted == rate)
            .ok_or_else(|| super::inherited_rate::invalid(&column.rate_column))?;
        let source = crate::catalog::shared::table_source::load(&mut *connection, parent).await?;
        let next = format!("owner_{}", joins.len());
        joins.push((source.read_sql(), next.clone(), format!("{alias}.{}", quote_identifier(&link))));
        date = parent_column.date;
        owner = parent_column.owner_rate;
        alias = next;
        table = parent;
    }
    let date = date.ok_or_else(|| super::inherited_rate::invalid(&column.rate_column))?;
    let mut expression = format!("{alias}.{}", quote_identifier(&date));
    for (source, alias, link) in joins.into_iter().rev() {
        expression = format!("(SELECT {expression} FROM {source} {alias} WHERE {alias}.id = {link} AND NOT {alias}.deleted)");
    }
    Ok(Some(expression))
}

// Listing and the closing check both use this query.
pub(crate) async fn waiting_rows(
    connection: &mut sqlx::PgConnection,
    table_id: i64,
    role: Option<&str>,
    conversions: &[ConversionColumn],
    currency_sources: &CurrencySources,
    source: &TableSource,
    names: &ColumnNames,
    limit: i64,
) -> Result<Vec<WaitingRow>, Status> {
    let mut waiting = Vec::new();
    let mut seen = HashSet::new();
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
        let Some(date) = waiting_basis(connection, table_id, conversion, role).await? else { continue };
        let (amount, converted, link) = member_select(conversion);
        let mut active = format!("{amount} IS NOT NULL");
        if role.is_some() && seen.insert(&conversion.accepted) {
            // Include the rate itself when it has no local amounts.
            let empty = conversions.iter().filter(|other| other.accepted == conversion.accepted)
                .filter_map(|other| other.member.as_ref()).map(|member| format!("{} IS NULL", quote_identifier(&member.amount)))
                .collect::<Vec<_>>();
            active = if empty.is_empty() { "TRUE".to_owned() } else { format!("({active} OR ({}))", empty.join(" AND ")) };
        }
        let sql = format!(
            "SELECT id, {accepted} AS accepted_0, {amount} AS amount_0, {currency} AS {currency_name}, {date} AS date_0,
                    {converted} AS converted_0, {link} AS link_0, {rate_mode} AS rate_mode_0, {rate_date} AS rate_date_0, {rate} AS rate_0, {rate_version} AS rate_version_0
             FROM {source} current_source
             WHERE NOT deleted AND {active} AND {currency} <> $1 AND {accepted} IS NULL
               AND {converted} IS NULL AND {link} IS NULL
             ORDER BY id LIMIT $3",
            accepted = quote_identifier(&conversion.accepted), currency_name = quote_identifier(&currency_name),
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
            let date = saved.date.ok_or_else(|| super::inherited_rate::invalid(&conversion.rate_column))?;
            let currency = saved.currency.as_deref().ok_or_else(|| crate::error::internal("A rate has no source currency"))?;
            let amount = saved.amount.map(|amount| money_from_decimal(amount, currency)).transpose()
                .map_err(crate::error::internal)?;
            let amount_column_name = match (&conversion.member, &amount) {
                (Some(member), Some(_)) => names.alias(&member.amount)?.to_owned(),
                _ => String::new(),
            };
            waiting.push(WaitingRow {
                record_id: row.try_get("id").map_err(crate::error::internal)?,
                amount, date, amount_column_name,
                source_currency: require_iso_currency_code(currency).map_err(crate::error::internal)?,
                rate_column: conversion.rate_column.clone(),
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
        for row in waiting_rows(connection, id, None, &conversions, &currency_sources, &source, &names, i64::MAX).await? {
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
        DeclaredConversion::Rate {
            name: "Invoice".into(),
            source: RateCurrency::Fixed(require_iso_currency_code("USD").unwrap()),
            target: eur(),
            basis: RateBasis::Date(date_column.into()),
        }
    }

    fn rate(name: &str) -> ColumnDeclaration {
        use common::proto::kompress::table_definition::{ExchangeRateDefinition, LinkMode};
        let mut rate = ColumnDeclaration::new(name, FieldType::Link("rate_evidence".into()));
        rate.link_mode = LinkMode::Copied;
        rate.exchange_rate = Some(ExchangeRateDefinition {
            source_currency: "USD".into(), target_currency: "EUR".into(),
            date_column: "Quote date".into(), ..Default::default()
        });
        rate
    }

    fn amount(name: &str, rate_column: &str) -> ColumnDeclaration {
        let mut amount = ColumnDeclaration::new(name, FieldType::Money);
        amount.currency = "USD".into();
        amount.conversion = Some(common::proto::kompress::table_definition::ConversionDefinition {
            rate_column: rate_column.into(), column: String::new(),
        });
        amount
    }

    fn fixed_usd() -> ConversionColumn {
        ConversionColumn {
            member: Some(ConversionMember { amount: "1".into(), converted: "2".into(), link: "3".into() }),
            accepted: "8".into(),
            row_currency: RowCurrency::None,
            fixed_currency: Some("USD".into()),
            date: Some("4".into()),
            rate_mode: "5".into(), rate_date: "6".into(), rate: "7".into(),
            target: eur(),
            rate_column: "Invoice".into(), owner_rate: None, inherit_owner_rate: false,
        }
    }

    fn saved(amount: Option<&str>, currency: &str, date: Option<Date>) -> SavedConversion {
        SavedConversion {
            accepted: None,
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
        let columns = [date_column(true)];
        let target_eur = quote("Quote date");
        assert!(validate_declared(&target_eur, &columns, Some("USD")).is_ok());
        assert!(validate_declared(&target_eur, &columns, Some("EUR")).is_ok());
        assert!(validate_declared(&target_eur, &columns, Some("CZK")).is_err());
        assert!(validate_declared(&target_eur, &columns, None).is_err());
    }

    #[test]
    fn a_header_rate_has_its_own_outputs_and_waiting_state() {
        let mut rate = fixed_usd();
        rate.member = None;
        let mut row = saved(None, "USD", Some(Date::constant(2026, 11, 2)));
        assert!(row.is_waiting(&rate));
        assert!(!saved(None, "EUR", row.date).is_waiting(&rate));
        assert_eq!(rate.outputs().collect::<Vec<_>>(), ["8", "6"]);
        row.accepted = Some(42);
        assert!(!row.is_waiting(&rate));
        assert!(row.link.is_none());
    }

    #[test]
    fn inherited_selection_needs_no_local_basis_column() {
        let mut rate = fixed_usd();
        rate.date = None;
        rate.owner_rate = Some("12".into());
        rate.inherit_owner_rate = true;
        assert!(!rate.inputs().any(|key| key == "4"));
        assert!(rate.inputs().any(|key| key == "1"));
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
        let columns = expand(
            &amount("Price", "Invoice"),
            &HashMap::from([(canonical_alias("Invoice"), "EUR".to_string())]),
            &GeneratedAliases::default(), &HashSet::new(), &mut HashSet::new(), &mut HashSet::new(),
        ).unwrap();
        let [converted, link] = columns.as_slice() else { panic!("expected result and proof") };
        assert_eq!(converted.definition.name, "Price in EUR");
        assert_eq!(converted.definition.currency, "EUR");
        assert_eq!(converted.generated_role, Some(companion_role::CONVERTED));
        assert_eq!(link.definition.name, "Price in EUR conversion");
        assert_eq!(link.definition.field_type, FieldType::Link("conversions".into()));
        assert_eq!(link.generated_from.as_deref(), Some("Price"));
    }

    #[test]
    fn independent_rates_generate_selectors_before_any_consumer_exists() {
        let expand = |columns| crate::table_definition::models::expand_generated_columns(
            columns, &GeneratedAliases::default(),
        );
        let standalone = expand(vec![date_column(true), rate("Invoice")]).unwrap();
        assert_eq!(standalone.len(), 5);
        let expanded = expand(vec![
            date_column(true), amount("Net", "Invoice"), amount("VAT", "Invoice"),
            rate("Invoice"), amount("Payment", "Settlement"), rate("Settlement"),
        ]).unwrap();
        let owners = |role| expanded.iter().filter(|c| c.generated_role == Some(role))
            .map(|c| c.generated_from.as_deref().unwrap()).collect::<Vec<_>>();
        assert_eq!(owners(companion_role::RATE), ["Invoice", "Settlement"]);
        assert_eq!(owners(companion_role::CONVERSION), ["Net", "VAT", "Payment"]);
        assert!(expand(vec![amount("Net", "Unknown")]).is_err());
        assert!(expand(vec![rate("Invoice"), amount("Net", "1")]).is_err());
    }

    #[test]
    fn rates_require_an_explicit_source_and_exactly_one_basis() {
        let mut selection = rate("Invoice");
        selection.exchange_rate.as_mut().unwrap().owner_rate_column = "Header".into();
        assert!(declared(&[selection.clone()], false).is_err());
        selection.exchange_rate.as_mut().unwrap().date_column.clear();
        assert!(declared(&[selection.clone()], false).is_ok());
        selection.exchange_rate.as_mut().unwrap().source_currency_column = "Currency".into();
        assert!(declared(&[selection.clone()], false).is_err());
        selection.exchange_rate.as_mut().unwrap().source_currency.clear();
        assert!(declared(&[selection.clone()], false).is_ok());
        selection.exchange_rate.as_mut().unwrap().source_currency_column.clear();
        assert!(declared(&[selection], false).is_err());
        assert!(declared(&[amount("Price", "")], false).is_err());
    }

    #[test]
    fn a_generated_name_cannot_take_a_declared_columns_name() {
        let mut price = amount("Price", "Invoice");
        price.conversion.as_mut().unwrap().column = "Taken".into();
        assert!(crate::table_definition::models::expand_generated_columns(
            vec![price, rate("Invoice"), ColumnDeclaration::new("Taken", FieldType::Text)],
            &GeneratedAliases::default(),
        ).is_err());
    }

    #[test]
    fn a_global_table_cannot_convert() {
        assert!(declared(&[rate("Invoice")], true).is_err());
        assert!(declared(&[amount("Price", "Invoice")], true).is_err());
        assert!(declared(&[rate("Invoice"), amount("Price", "Invoice")], false).is_ok());
    }
}
