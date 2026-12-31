//! Money columns whose currency is a column of the row.
//!
//! A money column fixes its currency in its definition, names a currency
//! column of the row, or takes the currency of a row it links to. A currency
//! column says who decides its value. Every write goes through
//! [`settle_row_currencies`], so a stored amount is always paired with the
//! currency it was written in.

use common::proto::kompress::common::CurrencyFill;
use common::row_currency::{CurrencyKey, CurrencySource, FillRule, RowCurrency};
use rusty_money::iso::Currency;
use sqlx::Row;
use sqlx::postgres::PgRow;
use tonic::{Code, Status};

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::column_mapping::TableColumnMapping;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::column_types::money::require_iso_currency_code;

const FILL_MANUAL: &str = "manual";
const FILL_DEFAULT: &str = "default_from_source";
const FILL_LOCKED: &str = "locked_to_source";

/// The columns of `table_definition_columns` holding a [`RowCurrency`].
pub(crate) const ROW_CURRENCY_COLUMNS: &str =
    "currency_column, currency_fill, currency_source_link, currency_source_column";

/// The stored form of a [`RowCurrency`], in [`ROW_CURRENCY_COLUMNS`] order.
pub(crate) struct StoredRowCurrency<'a> {
    pub(crate) currency_column: Option<&'a str>,
    pub(crate) fill: Option<&'static str>,
    pub(crate) source_link: Option<&'a str>,
    pub(crate) source_column: Option<&'a str>,
}

pub(crate) fn decode(
    currency_column: Option<String>,
    fill: Option<String>,
    source_link: Option<String>,
    source_column: Option<String>,
) -> Result<RowCurrency, sqlx::Error> {
    from_stored(currency_column, fill, source_link, source_column)
        .map_err(|error| sqlx::Error::Decode(error.into()))
}

pub(crate) fn read(row: &PgRow) -> Result<RowCurrency, sqlx::Error> {
    let currency_column: Option<String> = row.try_get("currency_column")?;
    let fill: Option<String> = row.try_get("currency_fill")?;
    let source_link: Option<String> = row.try_get("currency_source_link")?;
    let source_column: Option<String> = row.try_get("currency_source_column")?;
    decode(currency_column, fill, source_link, source_column)
}

fn from_stored(
    currency_column: Option<String>,
    fill: Option<String>,
    source_link: Option<String>,
    source_column: Option<String>,
) -> Result<RowCurrency, String> {
    let source = || match (source_link.clone(), source_column.clone()) {
        (Some(link_column), Some(source_column)) => Ok(CurrencySource {
            link_column,
            source_column,
        }),
        _ => Err("A currency filled from a source must name that source".to_string()),
    };
    match (currency_column.clone(), fill.as_deref()) {
        (None, None) => Ok(RowCurrency::None),
        (Some(currency_column), None) => Ok(RowCurrency::Amount { currency_column }),
        (None, Some(FILL_MANUAL)) => Ok(RowCurrency::Currency {
            fill: FillRule::Manual,
        }),
        (None, Some(FILL_DEFAULT)) => Ok(RowCurrency::Currency {
            fill: FillRule::DefaultFromSource { source: source()? },
        }),
        (Some(field), Some(FILL_LOCKED)) => Ok(RowCurrency::SourceAmount {
            field,
            source: source()?,
        }),
        (None, Some(FILL_LOCKED)) => {
            Err("A currency taken from a source is not stored in a column".to_string())
        }
        (None, Some(other)) => Err(format!("Unknown currency fill '{other}'")),
        (Some(_), Some(_)) => Err("A column is either an amount or a currency".to_string()),
    }
}

pub(crate) fn stored(row_currency: &RowCurrency) -> StoredRowCurrency<'_> {
    let mut stored = StoredRowCurrency {
        currency_column: None,
        fill: None,
        source_link: None,
        source_column: None,
    };
    match row_currency {
        RowCurrency::None => {}
        RowCurrency::Amount { currency_column } => stored.currency_column = Some(currency_column),
        RowCurrency::SourceAmount { field, source } => {
            stored.currency_column = Some(field);
            stored.fill = Some(FILL_LOCKED);
            stored.source_link = Some(&source.link_column);
            stored.source_column = Some(&source.source_column);
        }
        RowCurrency::Currency { fill } => {
            stored.fill = Some(match fill {
                FillRule::Manual => FILL_MANUAL,
                FillRule::DefaultFromSource { .. } => FILL_DEFAULT,
            });
            if let Some(source) = fill.source() {
                stored.source_link = Some(&source.link_column);
                stored.source_column = Some(&source.source_column);
            }
        }
    }
    stored
}

/// What a declaration asks for, still naming columns as the request does.
pub(crate) fn from_declaration(
    field_type: &common::field_type::FieldType,
    definition: Option<&common::proto::kompress::table_definition::RowCurrencyDefinition>,
) -> Result<RowCurrency, Status> {
    let Some(definition) = definition else {
        // Every currency column has a fill, so every write settles it.
        return Ok(if *field_type == common::field_type::FieldType::Currency {
            RowCurrency::Currency {
                fill: FillRule::Manual,
            }
        } else {
            RowCurrency::None
        });
    };
    if field_type.is_money() {
        let fill = CurrencyFill::try_from(definition.fill).map_err(|_| {
            crate::i18n::status(Code::InvalidArgument, "server-row-currency-fill")
        })?;
        if fill != CurrencyFill::LockedToSource {
            return Ok(RowCurrency::Amount {
                currency_column: definition.column.clone(),
            });
        }
        if definition.source_link_column.is_empty() || definition.source_column.is_empty() {
            return Err(crate::i18n::status(
                Code::InvalidArgument,
                "server-row-currency-fill",
            ));
        }
        return Ok(RowCurrency::SourceAmount {
            field: definition.column.clone(),
            source: CurrencySource {
                link_column: definition.source_link_column.clone(),
                source_column: definition.source_column.clone(),
            },
        });
    }
    if *field_type != common::field_type::FieldType::Currency {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-row-currency-not-money",
        ));
    }
    Ok(RowCurrency::Currency {
        fill: fill_rule_from_definition(definition)?,
    })
}

fn fill_rule_from_definition(
    definition: &common::proto::kompress::table_definition::RowCurrencyDefinition,
) -> Result<FillRule, Status> {
    let fill = CurrencyFill::try_from(definition.fill).map_err(|_| {
        crate::i18n::status(Code::InvalidArgument, "server-row-currency-fill")
    })?;
    let has_source =
        !definition.source_link_column.is_empty() && !definition.source_column.is_empty();
    let source = || CurrencySource {
        link_column: definition.source_link_column.clone(),
        source_column: definition.source_column.clone(),
    };
    match fill {
        CurrencyFill::Manual if definition.source_link_column.is_empty() => Ok(FillRule::Manual),
        CurrencyFill::DefaultFromSource if has_source => {
            Ok(FillRule::DefaultFromSource { source: source() })
        }
        // A currency always taken from a source is read through the link,
        // so no column is declared for it.
        _ => Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-row-currency-fill",
        )),
    }
}

/// What the per-row money of these tables was declared with, by table and
/// column: the reverse of [`from_declaration`]. Columns are named as they are
/// today, a source column by the linked table, whichever profile that is in.
pub(crate) async fn definitions(
    executor: impl sqlx::PgExecutor<'_>,
    table_ids: &[i64],
) -> Result<
    std::collections::HashMap<(i64, String), common::proto::kompress::table_definition::RowCurrencyDefinition>,
    Status,
> {
    let rows = sqlx::query!(
        r#"SELECT own.table_definition_id, own.physical_name, own.display_name,
                  own.currency_column, own.currency_fill, own.currency_source_link, own.currency_source_column,
                  link_column.display_name AS "link_name?", source.display_name AS "source_name?"
           FROM table_definition_columns own
           LEFT JOIN table_definition_columns link_column
             ON link_column.table_definition_id = own.table_definition_id
            AND link_column.physical_name = own.currency_source_link
           LEFT JOIN table_definition_links link ON link.column_id = link_column.id
           LEFT JOIN table_definition_columns source
             ON source.table_definition_id = link.linked_table_id
            AND source.physical_name = own.currency_source_column
           WHERE own.table_definition_id = ANY($1)
             AND (own.currency_column IS NOT NULL OR own.currency_fill IS NOT NULL)"#,
        table_ids,
    )
    .fetch_all(executor)
    .await
    .map_err(crate::error::internal)?;
    let mut definitions = std::collections::HashMap::new();
    let mut currencies = std::collections::HashMap::new();
    let mut amounts = Vec::new();
    for row in rows {
        let table = row.table_definition_id;
        let row_currency = decode(
            row.currency_column,
            row.currency_fill,
            row.currency_source_link,
            row.currency_source_column,
        )
        .map_err(crate::error::internal)?;
        let (source_link_column, source_column) = match (row_currency.source(), row.link_name, row.source_name) {
            (None, ..) => Default::default(),
            (Some(_), Some(link), Some(column)) => (link, column),
            (Some(source), ..) => {
                return Err(crate::error::internal(format!(
                    "The currency source of '{}' does not exist: {source:?}",
                    row.display_name
                )));
            }
        };
        let definition = |column: String, fill: CurrencyFill| {
            common::proto::kompress::table_definition::RowCurrencyDefinition {
                column,
                fill: fill as i32,
                source_link_column,
                source_column,
            }
        };
        match row_currency {
            RowCurrency::None => {}
            RowCurrency::Amount { currency_column } => {
                amounts.push((table, row.display_name, currency_column));
            }
            RowCurrency::SourceAmount { field, .. } => {
                definitions.insert((table, row.display_name), definition(field, CurrencyFill::LockedToSource));
            }
            RowCurrency::Currency { fill } => {
                currencies.insert((table, row.physical_name), definition(row.display_name, fill.to_proto()));
            }
        }
    }
    // The currency column says who fills it, for every amount sharing it.
    for (table, amount, currency_column) in amounts {
        let definition = currencies.get(&(table, currency_column)).cloned().ok_or_else(|| {
            crate::error::internal(format!("The currency column of '{amount}' does not exist"))
        })?;
        definitions.insert((table, amount), definition);
    }
    Ok(definitions)
}

/// Only a currency column can give a row its currency, because its writes are
/// checked to be ISO codes, so a row can never take anything else from it.
fn can_be_currency_source(field_type: &common::field_type::FieldType) -> bool {
    field_type.is_currency()
}

fn validate_source_fields<'a>(
    columns: impl IntoIterator<Item = (&'a str, &'a RowCurrency)>,
) -> Result<(), Status> {
    let columns = columns.into_iter().collect::<Vec<_>>();
    let names = columns.iter().map(|(name, _)| common::alias::canonical_alias(name))
        .collect::<std::collections::HashSet<_>>();
    let mut sources = std::collections::HashMap::new();
    for (_, currency) in &columns {
        let RowCurrency::SourceAmount { field, source } = currency else { continue; };
        crate::table_definition::operations::post_table_definition::validate_column_alias(field)?;
        let canonical = common::alias::canonical_alias(field);
        if names.contains(&canonical)
            || sources.insert(canonical, source).is_some_and(|existing| existing != source)
        {
            return Err(crate::i18n::status_args(
                Code::InvalidArgument,
                "server-row-currency-shared",
                &[("v0", field.clone())],
            ));
        }
    }
    Ok(())
}

pub(crate) async fn validate_source_field_aliases(
    connection: &mut sqlx::PgConnection,
    table_definition_id: i64,
) -> Result<(), Status> {
    let rows = sqlx::query!(
        "SELECT display_name, currency_column, currency_fill, currency_source_link, currency_source_column
         FROM table_definition_columns
         WHERE table_definition_id = $1",
        table_definition_id,
    )
    .fetch_all(connection)
    .await
    .map_err(crate::error::internal)?;
    let aliases = rows
        .into_iter()
        .map(|row| {
            Ok((
                row.display_name,
                decode(
                    row.currency_column,
                    row.currency_fill,
                    row.currency_source_link,
                    row.currency_source_column,
                )?,
            ))
        })
        .collect::<Result<Vec<_>, sqlx::Error>>()
        .map_err(crate::error::internal)?;
    validate_source_fields(
        aliases
            .iter()
            .map(|(alias, currency)| (alias.as_str(), currency)),
    )
}

/// The rules a table's currency setup must meet however it got that setup:
/// created, extended or imported from a blueprint.
pub(crate) async fn validate_table(
    connection: &mut sqlx::PgConnection,
    table_definition_id: i64,
) -> Result<(), Status> {
    struct Column {
        physical_name: String,
        display_name: String,
        field_type: common::field_type::FieldType,
        currency: Option<String>,
        row_currency: RowCurrency,
        linked_table: Option<i64>,
    }
    let sql = format!(
        "SELECT physical_name, display_name, field_type, currency, {ROW_CURRENCY_COLUMNS}, linked_table_id
         FROM table_definition_columns
         LEFT JOIN table_definition_links ON column_id = table_definition_columns.id
         WHERE table_definition_id = $1 AND child_link_column_id IS NULL"
    );
    let columns = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(table_definition_id)
        .fetch_all(&mut *connection)
        .await
        .map_err(crate::error::internal)?
        .iter()
        .map(|row| {
            Ok(Column {
                physical_name: row.try_get("physical_name")?,
                display_name: row.try_get("display_name")?,
                field_type: crate::table_definition::models::read_field_type(row, "field_type")?,
                currency: row.try_get("currency")?,
                row_currency: read(row)?,
                linked_table: row.try_get("linked_table_id")?,
            })
        })
        .collect::<Result<Vec<_>, sqlx::Error>>()
        .map_err(crate::error::internal)?;

    validate_source_fields(columns.iter().map(|column| (column.display_name.as_str(), &column.row_currency)))?;
    for column in &columns {
        let is_currency = column.field_type == common::field_type::FieldType::Currency;
        let valid = match &column.row_currency {
            RowCurrency::None => !is_currency,
            RowCurrency::Amount { currency_column } => {
                column.field_type.is_money()
                    && column.currency.as_deref().unwrap_or_default().is_empty()
                    && columns.iter().any(|currency| {
                        currency.physical_name == *currency_column
                            && matches!(currency.row_currency, RowCurrency::Currency { .. })
                    })
            }
            RowCurrency::SourceAmount { .. } => {
                column.field_type.is_money()
                    && column.currency.as_deref().unwrap_or_default().is_empty()
            }
            RowCurrency::Currency { .. } => is_currency,
        };
        if !valid {
            return Err(crate::i18n::status_args(
                Code::InvalidArgument,
                "server-row-currency-invalid",
                &[("v0", column.display_name.clone())],
            ));
        }
        let Some(source) = column.row_currency.source() else {
            continue;
        };
        let unusable = || {
            crate::i18n::status_args(
                Code::InvalidArgument,
                "server-row-currency-source",
                &[("v0", source.source_column.clone())],
            )
        };
        let linked_table = columns
            .iter()
            .find(|link| link.physical_name == source.link_column)
            .and_then(|link| link.linked_table)
            .ok_or_else(unusable)?;
        let stored_type = sqlx::query_scalar!(
            "SELECT field_type FROM table_definition_columns
             WHERE table_definition_id = $1 AND physical_name = $2",
            linked_table,
            &source.source_column,
        )
        .fetch_optional(&mut *connection)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(unusable)?;
        let field_type = crate::table_definition::models::decode_field_type(&stored_type, "field_type")
            .map_err(crate::error::internal)?;
        if !can_be_currency_source(&field_type) {
            return Err(unusable());
        }
    }
    Ok(())
}

/// The physical column of `linked_table` a currency source named `source_column`
/// reads.
pub(crate) async fn resolve_source_column(
    connection: &mut sqlx::PgConnection,
    linked_table: i64,
    source_column: &str,
) -> Result<String, Status> {
    let row = sqlx::query!(
        "SELECT physical_name, field_type FROM table_definition_columns
         WHERE table_definition_id = $1 AND child_link_column_id IS NULL AND display_name = $2",
        linked_table,
        source_column,
    )
    .fetch_optional(connection)
    .await
    .map_err(crate::error::internal)?;
    let unusable = || {
        crate::i18n::status_args(
            Code::InvalidArgument,
            "server-row-currency-source",
            &[("v0", source_column.to_string())],
        )
    };
    let row = row.ok_or_else(unusable)?;
    let field_type = crate::table_definition::models::decode_field_type(&row.field_type, "field_type")
        .map_err(crate::error::internal)?;
    if !can_be_currency_source(&field_type) {
        return Err(unusable());
    }
    Ok(row.physical_name)
}

/// The alias a reader selects a money column's currency under, so the amount
/// can be spelled in it. `currency_key` is [`RowCurrency::currency_key`].
pub(crate) fn currency_alias(currency_key: CurrencyKey<'_>) -> String {
    match currency_key {
        CurrencyKey::Column(column) => format!("__currency_{column}"),
        CurrencyKey::Source(source) => format!(
            "__currency_source_{}_{}_{}",
            source.link_column.len(), source.link_column, source.source_column,
        ),
    }
}

/// The relations the amounts of a table read their source currencies from, by
/// the link column leading there.
#[derive(Debug, Default, Clone)]
pub(crate) struct CurrencySources {
    relations: std::collections::HashMap<String, String>,
}

impl CurrencySources {
    pub(crate) fn from_relation(link: String, relation: String) -> Self {
        Self { relations: std::collections::HashMap::from([(link, relation)]) }
    }

    /// Reads nothing for a table none of whose amounts follow a source.
    pub(crate) async fn load(
        connection: &mut sqlx::PgConnection,
        table_definition_id: i64,
        columns: &[TableColumnMapping],
    ) -> Result<Self, Status> {
        let mut relations = std::collections::HashMap::new();
        for source in columns
            .iter()
            .filter_map(|column| column.row_currency.amount_source())
        {
            if relations.contains_key(&source.link_column) {
                continue;
            }
            let linked_table =
                linked_table_of(&mut *connection, table_definition_id, &source.link_column).await?;
            let relation = crate::catalog::shared::table_source::load(&mut *connection, linked_table)
                .await?
                .read_sql();
            relations.insert(source.link_column.clone(), relation);
        }
        Ok(Self { relations })
    }
}

/// SQL giving the currency of a per-row money column on the row `qualifier`
/// names (such as `t.`, or nothing): its currency column, or the currency of
/// the source its link points at. A source keeps giving its currency after it
/// is deleted, because rows that took it stay in it.
pub(crate) fn currency_sql(
    row_currency: &RowCurrency,
    qualifier: &str,
    sources: &CurrencySources,
) -> Result<Option<String>, Status> {
    match row_currency {
        RowCurrency::Amount { currency_column } => Ok(Some(format!(
            "{qualifier}{}::TEXT",
            quote_identifier(currency_column)
        ))),
        RowCurrency::SourceAmount { source, .. } => {
            let relation = sources.relations.get(&source.link_column).ok_or_else(|| {
                crate::error::internal(format!(
                    "The currency source behind '{}' was not loaded",
                    source.link_column
                ))
            })?;
            Ok(Some(format!(
                "(SELECT currency_source.{}::TEXT FROM {relation} currency_source WHERE currency_source.id = {qualifier}{})",
                quote_identifier(&source.source_column),
                quote_identifier(&source.link_column),
            )))
        }
        RowCurrency::None | RowCurrency::Currency { .. } => Ok(None),
    }
}

/// Select items for the currencies of the per-row money in `columns`, each
/// once, reading from `qualifier` (such as `t.`, or nothing).
pub(crate) fn currency_select_items<'a>(
    columns: impl IntoIterator<Item = &'a TableColumnMapping>,
    qualifier: &str,
    sources: &CurrencySources,
) -> Result<Vec<String>, Status> {
    let mut seen = std::collections::HashSet::new();
    let mut items = Vec::new();
    for column in columns {
        let Some(key) = column.row_currency.currency_key() else {
            continue;
        };
        if !seen.insert(key) {
            continue;
        }
        if let Some(sql) = currency_sql(&column.row_currency, qualifier, sources)? {
            items.push(format!("{sql} AS {}", quote_identifier(&currency_alias(key))));
        }
    }
    Ok(items)
}

/// The currency a money column is spelled in on this row: its fixed one, or
/// the one selected through [`currency_select_items`].
pub(crate) fn currency_on_row(
    row: &PgRow,
    field_type: &common::field_type::FieldType,
    fixed: Option<&str>,
    row_currency: &RowCurrency,
) -> Result<Option<String>, Status> {
    let Some(key) = row_currency
        .currency_key()
        .filter(|_| field_type.is_money())
    else {
        return Ok(fixed.map(str::to_owned));
    };
    row.try_get::<Option<String>, _>(currency_alias(key).as_str())
        .map_err(|error| {
            crate::error::internal(format!("Failed to read the currency by '{key:?}': {error}"))
        })
}

pub(crate) async fn currency_for_write(
    connection: &mut sqlx::PgConnection,
    table_id: i64,
    row: &PhysicalRow<Cell>,
    currency: &RowCurrency,
) -> Result<Option<String>, Status> {
    match currency {
        RowCurrency::Amount { currency_column } => Ok(match row.get(currency_column) {
            Some(Cell::Text(code)) => Some(code.clone()),
            _ => None,
        }),
        RowCurrency::SourceAmount { source, .. } => {
            let Some(id) = row.get(&source.link_column).and_then(Cell::link_id) else {
                return Ok(None);
            };
            Ok(source_currency(&mut *connection, table_id, source, id).await?
                .map(|currency| currency.iso_alpha_code.to_string()))
        }
        _ => Ok(None),
    }
}

pub(crate) async fn input_currency_sql(
    connection: &mut sqlx::PgConnection,
    table_id: i64,
    column: &str,
    qualifier: &str,
) -> Result<(String, String), Status> {
    let columns = crate::catalog::shared::column_mapping::load_table_column_mappings(
        &mut *connection, table_id, &[],
    ).await.map_err(crate::error::internal)?;
    let mapping = columns.iter().find(|item| item.physical_name == column)
        .ok_or_else(|| crate::error::internal("Missing money input"))?;
    let sources = CurrencySources::load(&mut *connection, table_id, std::slice::from_ref(mapping)).await?;
    let sql = currency_sql(&mapping.row_currency, qualifier, &sources)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-d733797fcba2"))?;
    Ok((sql, mapping.display_name.clone()))
}

/// The read-only fields clients see source currencies under, with the key
/// each is selected by, once per field.
pub(crate) fn source_currency_fields(columns: &[TableColumnMapping]) -> Vec<(&str, CurrencyKey<'_>)> {
    let mut seen = std::collections::HashSet::new();
    columns
        .iter()
        .filter_map(|column| match &column.row_currency {
            RowCurrency::SourceAmount { field, source } => {
                Some((field.as_str(), CurrencyKey::Source(source)))
            }
            _ => None,
        })
        .filter(|(field, _)| seen.insert(*field))
        .collect()
}

/// The table a link column of this table points at.
pub(crate) async fn linked_table_of(
    executor: impl sqlx::PgExecutor<'_>,
    table_definition_id: i64,
    link_column: &str,
) -> Result<i64, Status> {
    sqlx::query_scalar!(
        "SELECT link.linked_table_id
         FROM table_definition_links link
         JOIN table_definition_columns link_column ON link_column.id = link.column_id
         WHERE link_column.table_definition_id = $1 AND link_column.physical_name = $2",
        table_definition_id,
        link_column,
    )
    .fetch_optional(executor)
    .await
    .map_err(|error| crate::error::internal(format!("Currency source lookup failed: {error}")))?
    .ok_or_else(|| {
        crate::i18n::status_args(
            Code::InvalidArgument,
            "server-row-currency-source",
            &[("v0", link_column.to_string())],
        )
    })
}

/// The currency `source` gives a row linking to `link_id`.
pub(crate) async fn source_currency(
    connection: &mut sqlx::PgConnection,
    table_definition_id: i64,
    source: &CurrencySource,
    link_id: i64,
) -> Result<Option<&'static Currency>, Status> {
    let linked_table = linked_table_of(&mut *connection, table_definition_id, &source.link_column).await?;
    let relation = crate::catalog::shared::table_source::load(&mut *connection, linked_table)
        .await?
        .read_sql();
    let sql = format!(
        "SELECT {}::TEXT FROM {relation} source WHERE source.id = $1 AND source.deleted = FALSE",
        quote_identifier(&source.source_column),
    );
    let stored = sqlx::query_scalar::<_, Option<String>>(sqlx::AssertSqlSafe(sql))
        .bind(link_id)
        .fetch_optional(&mut *connection)
        .await
        .map(Option::flatten)
        .map_err(|error| {
            crate::error::internal(format!("Currency source read failed: {error}"))
        })?;
    stored
        .filter(|code| !code.is_empty())
        .map(|code| require_iso_currency_code(&code))
        .transpose()
        .map_err(crate::error::internal)
}

/// What a currency column named as a client names it would hold on a row
/// linking to `link_id`, or nothing when it has no source.
pub(crate) async fn resolve_for_link(
    pool: &sqlx::PgPool,
    table_definition_id: i64,
    currency_column: &str,
    link_id: i64,
) -> Result<Option<&'static Currency>, Status> {
    match source_for_column(pool, table_definition_id, currency_column).await? {
        Some(source) => {
            let mut connection = pool.acquire().await.map_err(crate::error::internal)?;
            source_currency(&mut connection, table_definition_id, &source, link_id).await
        }
        None => Ok(None),
    }
}

pub(crate) async fn source_for_column(
    pool: &sqlx::PgPool,
    table_definition_id: i64,
    currency_column: &str,
) -> Result<Option<CurrencySource>, Status> {
    let columns = crate::catalog::shared::column_mapping::load_table_column_mappings(
        pool,
        table_definition_id,
        &[],
    )
    .await
    .map_err(crate::error::internal)?;
    let canonical = common::alias::canonical_alias(currency_column);
    let column = columns
        .iter()
        .find(|column| {
            let field = column.row_currency.source_currency_field();
            common::alias::canonical_alias(field.unwrap_or(&column.display_name)) == canonical
        })
        .ok_or_else(|| {
            crate::i18n::status_args(
                Code::InvalidArgument,
                "server-template-9d4241e07afd",
                &[("v0", currency_column.to_string())],
            )
        })?;
    Ok(column.row_currency.source().cloned())
}

/// Which currency a row ends up with.
#[derive(Debug, PartialEq, Eq)]
enum Settled {
    Keep,
    Set(Option<&'static Currency>),
}

/// What decides a currency column's value on one write.
struct Decision<'a> {
    fill: &'a FillRule,
    /// The value sent, when one was. `Some(None)` is a value cleared on a
    /// saved row and a field left blank on a new one.
    given: Option<Option<&'static Currency>>,
    inserting: bool,
    link_changed: bool,
    /// What the source gives for the link the row will have.
    from_source: Option<&'static Currency>,
}

fn settle(decision: Decision<'_>) -> Settled {
    let Decision {
        fill,
        given,
        inserting,
        link_changed,
        from_source,
    } = decision;
    let follows_source = inserting || link_changed;
    match fill {
        FillRule::Manual => given.map_or(Settled::Keep, Settled::Set),
        FillRule::DefaultFromSource { .. } => match given {
            // Nobody chose the blank of a new row. A cleared currency stays blank.
            Some(given) if given.is_some() || !inserting => Settled::Set(given),
            _ if follows_source => Settled::Set(from_source),
            _ => Settled::Keep,
        },
    }
}

/// Only an automatic result free of column locks will be replaced by its formula.
async fn recalculated(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table: i64,
    row: Option<i64>,
    column: &str,
) -> Result<bool, Status> {
    let Some(row) = row else { return Ok(false) };
    let schema = sqlx::query_scalar(
        "SELECT schema_id FROM table_definitions WHERE id = $1
           AND EXISTS (SELECT 1 FROM table_scripts WHERE table_definitions_id = $1 AND target_column = $3)
           AND NOT EXISTS (SELECT 1 FROM table_row_value_overrides
                           WHERE table_definition_id = $1 AND row_id = $2 AND target_column = $3)",
    )
    .bind(table).bind(row).bind(column)
    .fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    let Some(schema) = schema else { return Ok(false) };
    let held = crate::tables_data::row_locks::held_columns(tx, schema, table, row).await?;
    Ok(!held.contains(column))
}

/// Decides each currency column of a row being written and checks the row's
/// amounts against it. `current_row` is the row's id when updating.
pub(crate) async fn settle_row_currencies(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table_definition_id: i64,
    qualified_table: &str,
    columns: &[TableColumnMapping],
    data: &mut PhysicalRow<Cell>,
    current_row: Option<i64>,
) -> Result<(), Status> {
    let virtual_columns = crate::catalog::shared::link_paths::virtual_columns(tx, table_definition_id).await?;
    for currency_mapping in columns {
        if virtual_columns.contains(&currency_mapping.physical_name) {
            continue;
        }
        let RowCurrency::Currency { fill } = &currency_mapping.row_currency else {
            continue;
        };
        let amounts = columns
            .iter()
            .filter(|column| {
                column.row_currency.stored_currency_column()
                    == Some(&currency_mapping.physical_name)
            })
            .collect::<Vec<_>>();
        let current = match current_row {
            Some(id) => Some(
                current_values(
                    tx,
                    qualified_table,
                    Some(&currency_mapping.physical_name),
                    fill.source(),
                    &amounts,
                    id,
                )
                .await?,
            ),
            None => None,
        };

        let given = match data.get(&currency_mapping.physical_name) {
            None => None,
            Some(cell) if cell.is_empty() => Some(None),
            Some(Cell::Text(code)) => {
                Some(Some(require_iso_currency_code(code).map_err(Status::invalid_argument)?))
            }
            Some(_) => {
                return Err(crate::i18n::status_args(
                    Code::InvalidArgument,
                    "server-row-currency-not-text",
                    &[("v0", currency_mapping.display_name.clone())],
                ));
            }
        };
        let current_link = current.as_ref().and_then(|current| current.link);
        let (link_id, link_changed) = match fill.source() {
            Some(source) => match data.get(&source.link_column) {
                Some(Cell::Link { id, .. } | Cell::Integer(id)) => {
                    (Some(*id), current_link != Some(*id))
                }
                Some(cell) if cell.is_empty() => (None, current_link.is_some()),
                _ => (current_link, false),
            },
            None => (None, false),
        };
        let from_source = match (fill.source(), link_id) {
            (Some(source), Some(link_id)) => {
                source_currency(&mut **tx, table_definition_id, source, link_id).await?
            }
            _ => None,
        };
        let stored = current.as_ref().and_then(|current| current.currency);
        // Sending back what the row already holds changes nothing, even when
        // the source has moved on since: a saved row keeps its currency. A
        // blank sent back beside a new link was not cleared either.
        let given = given
            .filter(|given| current.is_none() || (link_changed && given.is_some()) || *given != stored);
        let settled = settle(Decision {
            fill,
            given,
            inserting: current.is_none(),
            link_changed,
            from_source,
        });
        let currency = match settled {
            Settled::Keep => {
                data.remove(&currency_mapping.physical_name);
                stored
            },
            Settled::Set(currency) => {
                data.insert(
                    currency_mapping.physical_name.clone(),
                    currency.map_or(Cell::Empty, |currency| {
                        Cell::Text(currency.iso_alpha_code.to_string())
                    }),
                );
                currency
            }
        };

        for amount in &amounts {
            match data.get(&amount.physical_name) {
                Some(Cell::Money(money)) => {
                    let money_currency = money.currency();
                    match currency {
                        None => {
                            return Err(crate::i18n::status_args(
                                Code::InvalidArgument,
                                "server-row-currency-missing",
                                &[
                                    ("v0", amount.display_name.clone()),
                                    ("v1", currency_mapping.display_name.clone()),
                                ],
                            ));
                        }
                        Some(currency) if currency != money_currency => {
                            return Err(crate::i18n::status_args(
                                Code::InvalidArgument,
                                "server-cell-money-currency",
                                &[
                                    ("v0", amount.display_name.clone()),
                                    ("v1", currency.iso_alpha_code.to_string()),
                                    ("v2", money_currency.iso_alpha_code.to_string()),
                                ],
                            ));
                        }
                        Some(_) => {}
                    }
                }
                Some(_) => {}
                None => {
                    // An amount left as stored would turn into another
                    // currency's amount without anyone typing it.
                    let holds_amount = current
                        .as_ref()
                        .is_some_and(|current| current.amounts.contains(&amount.physical_name));
                    if holds_amount && currency != stored
                        && !recalculated(tx, table_definition_id, current_row, &amount.physical_name).await?
                    {
                        return Err(crate::i18n::status_args(
                            Code::FailedPrecondition,
                            "server-row-currency-amount-stale",
                            &[
                                ("v0", amount.display_name.clone()),
                                ("v1", currency_mapping.display_name.clone()),
                            ],
                        ));
                    }
                }
            }
        }
    }
    settle_source_amounts(tx, table_definition_id, qualified_table, columns, data, current_row).await
}

/// The amounts of `columns` following each source, by the link leading to it.
fn source_amount_groups(
    columns: &[TableColumnMapping],
) -> Vec<(&str, &CurrencySource, Vec<&TableColumnMapping>)> {
    let mut groups: Vec<(&str, &CurrencySource, Vec<&TableColumnMapping>)> = Vec::new();
    for column in columns {
        let RowCurrency::SourceAmount { field, source } = &column.row_currency else {
            continue;
        };
        match groups
            .iter_mut()
            .find(|(_, grouped, _)| *grouped == source)
        {
            Some((_, _, amounts)) => amounts.push(column),
            None => groups.push((field, source, vec![column])),
        }
    }
    groups
}

/// Checks the amounts that take their currency from a linked row: each must be
/// written in that row's currency, and one left as stored must not end up
/// under a link whose currency is another.
async fn settle_source_amounts(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table_definition_id: i64,
    qualified_table: &str,
    columns: &[TableColumnMapping],
    data: &PhysicalRow<Cell>,
    current_row: Option<i64>,
) -> Result<(), Status> {
    for (field, source, amounts) in source_amount_groups(columns) {
        let current = match current_row {
            Some(id) => {
                Some(current_values(tx, qualified_table, None, Some(source), &amounts, id).await?)
            }
            None => None,
        };
        let current_link = current.as_ref().and_then(|current| current.link);
        let link_id = match data.get(&source.link_column) {
            Some(Cell::Link { id, .. } | Cell::Integer(id)) => Some(*id),
            Some(cell) if cell.is_empty() => None,
            _ => current_link,
        };
        let currency = match link_id {
            Some(link_id) => {
                source_currency(&mut **tx, table_definition_id, source, link_id).await?
            }
            None => None,
        };
        // What the stored amounts are in: the currency of the link they were
        // saved under.
        let stored = match current_link {
            Some(stored_link) if Some(stored_link) != link_id => {
                source_currency(&mut **tx, table_definition_id, source, stored_link).await?
            }
            Some(_) => currency,
            None => None,
        };
        for amount in &amounts {
            match data.get(&amount.physical_name) {
                Some(Cell::Money(money)) => match currency {
                    None => {
                        return Err(crate::i18n::status_args(
                            Code::InvalidArgument,
                            "server-row-currency-missing",
                            &[("v0", amount.display_name.clone()), ("v1", field.to_string())],
                        ));
                    }
                    Some(currency) if currency != money.currency() => {
                        return Err(crate::i18n::status_args(
                            Code::InvalidArgument,
                            "server-cell-money-currency",
                            &[
                                ("v0", amount.display_name.clone()),
                                ("v1", currency.iso_alpha_code.to_string()),
                                ("v2", money.currency().iso_alpha_code.to_string()),
                            ],
                        ));
                    }
                    Some(_) => {}
                },
                Some(_) => {}
                None => {
                    // An amount left as stored would turn into another
                    // currency's amount without anyone typing it.
                    let holds_amount = current
                        .as_ref()
                        .is_some_and(|current| current.amounts.contains(&amount.physical_name));
                    if holds_amount && currency != stored
                        && !recalculated(tx, table_definition_id, current_row, &amount.physical_name).await?
                    {
                        return Err(crate::i18n::status_args(
                            Code::FailedPrecondition,
                            "server-row-currency-amount-stale",
                            &[("v0", amount.display_name.clone()), ("v1", field.to_string())],
                        ));
                    }
                }
            }
        }
    }
    Ok(())
}

/// Holds the source row of each source currency this write takes, and checks
/// it still gives the currency read earlier in the transaction. The
/// key-share lock waits for a source row being edited, yet lets a posting update
/// the balances of the same account.
pub(crate) async fn hold_locked_sources(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table_definition_id: i64,
    columns: &[TableColumnMapping],
    data: &PhysicalRow<Cell>,
    previous: Option<&PhysicalRow<Cell>>,
) -> Result<(), Status> {
    let linked_id = |cell: &Cell| match cell {
        Cell::Link { id, .. } | Cell::Integer(id) => Some(*id),
        _ => None,
    };
    for (field, source, amounts) in source_amount_groups(columns) {
        let Some(link_id) = data.get(&source.link_column).and_then(linked_id) else {
            continue;
        };
        let held_link = previous
            .and_then(|previous| previous.get(&source.link_column))
            .and_then(linked_id);
        if held_link == Some(link_id) {
            continue;
        }
        let linked_table =
            linked_table_of(&mut **tx, table_definition_id, &source.link_column).await?;
        let relation = crate::catalog::shared::table_source::load(&mut **tx, linked_table).await?;
        let lock = format!(
            "SELECT 1 FROM {} WHERE id = $1 AND ({}) FOR KEY SHARE",
            relation.physical_relation(),
            relation.scope_predicate(),
        );
        sqlx::query(sqlx::AssertSqlSafe(lock))
            .bind(link_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
        let read = format!(
            "SELECT {}::TEXT FROM {} source WHERE source.id = $1 AND source.deleted = FALSE",
            quote_identifier(&source.source_column),
            relation.read_sql(),
        );
        let Some(current) = sqlx::query_scalar::<_, Option<String>>(sqlx::AssertSqlSafe(read))
            .bind(link_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(crate::error::internal)?
        else {
            continue;
        };
        let current = current
            .filter(|code| !code.is_empty())
            .map(|code| require_iso_currency_code(&code))
            .transpose()
            .map_err(crate::error::internal)?;
        let written_in_another = amounts.iter().any(|amount| {
            matches!(
                data.get(&amount.physical_name),
                Some(Cell::Money(money)) if Some(money.currency()) != current
            )
        });
        if written_in_another {
            // Aborted makes the save start over and take the new currency.
            return Err(crate::i18n::status_args(
                Code::Aborted,
                "server-row-currency-source-changed",
                &[("v0", field.to_string())],
            ));
        }
    }
    Ok(())
}

/// A source's currency is final once a row has an amount in it, even if
/// that row is deleted later. The caller holds this source row for update, so
/// every row linking to it has committed or must wait. `pool` sees those rows,
/// which the caller's serializable snapshot could predate; `tx` sees the ones
/// written earlier in the same transaction.
pub(crate) async fn guard_source_currency_change(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table_definition_id: i64,
    record_id: i64,
    columns: &[TableColumnMapping],
    previous: &PhysicalRow<Cell>,
    changes: &PhysicalRow<Cell>,
) -> Result<(), Status> {
    // The amounts taking this table's currencies through a link.
    let dependents = sqlx::query!(
        r#"SELECT amount.currency_source_column AS "currency_source_column!", owner.id, owner.table_name,
                amount.currency_source_link AS "currency_source_link!", amount.physical_name
         FROM table_definition_columns amount
         JOIN table_definitions owner ON owner.id = amount.table_definition_id
         JOIN table_definition_columns link_column
           ON link_column.table_definition_id = owner.id
          AND link_column.physical_name = amount.currency_source_link
         JOIN table_definition_links link ON link.column_id = link_column.id
         WHERE owner.deleted = FALSE AND amount.currency_fill = $1 AND link.linked_table_id = $2"#,
        FILL_LOCKED,
        table_definition_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Currency source lookup failed: {error}")))?;
    for dependent in dependents {
        let (source_column, owner_id, owner_name, link_column, amount_column) = (
            dependent.currency_source_column,
            dependent.id,
            dependent.table_name,
            dependent.currency_source_link,
            dependent.physical_name,
        );
        let changed = changes.get(&source_column).is_some_and(|value| {
            !value.same_value(previous.get(&source_column).unwrap_or(&Cell::Empty))
        });
        if !changed {
            continue;
        }
        let relation = crate::catalog::shared::table_source::load(&mut **tx, owner_id)
            .await?
            .read_sql();
        let sql = format!(
            "SELECT EXISTS (SELECT 1 FROM {relation} linking WHERE linking.{} = $1 AND linking.{} IS NOT NULL)",
            quote_identifier(&link_column),
            quote_identifier(&amount_column),
        );
        let used = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(sql))
            .bind(record_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::database)?;
        if used {
            let label = columns
                .iter()
                .find(|column| column.physical_name == source_column)
                .map_or(source_column.clone(), |column| column.display_name.clone());
            return Err(crate::i18n::status_args(
                Code::FailedPrecondition,
                "server-row-currency-source-final",
                &[("v0", label), ("v1", owner_name)],
            ));
        }
    }
    Ok(())
}

/// Refuses removing a column a currency depends on: the link it follows, the
/// source column it reads, or the currency column of an amount. Columns removed
/// together do not count as depending on each other.
pub(crate) async fn guard_column_removal(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    remove_ids: &[i64],
) -> Result<(), Status> {
    let dependent = sqlx::query!(
        "SELECT removed.display_name AS removed, owner.table_name, dependent.display_name AS column_name
         FROM table_definition_columns removed
         JOIN table_definition_columns dependent
           ON (dependent.table_definition_id = removed.table_definition_id
               AND (removed.physical_name = dependent.currency_source_link
                    OR (removed.physical_name = dependent.currency_column
                        AND dependent.currency_fill IS NULL)))
           OR (dependent.currency_source_column = removed.physical_name
               AND EXISTS (SELECT 1 FROM table_definition_columns link_column
                           JOIN table_definition_links link ON link.column_id = link_column.id
                           WHERE link_column.table_definition_id = dependent.table_definition_id
                             AND link_column.physical_name = dependent.currency_source_link
                             AND link.linked_table_id = removed.table_definition_id))
         JOIN table_definitions owner ON owner.id = dependent.table_definition_id
         WHERE owner.deleted = FALSE AND removed.id = ANY($1) AND dependent.id <> ALL($1)
         LIMIT 1",
        remove_ids,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Currency dependency lookup failed: {error}")))?;
    match dependent {
        Some(row) => Err(removal_refused(row.removed, row.table_name, row.column_name)),
        None => Ok(()),
    }
}

/// Refuses deleting a table another table's currency follows a link into.
pub(crate) async fn guard_table_removal(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table_definition_id: i64,
    table_name: &str,
) -> Result<(), Status> {
    let dependent = sqlx::query!(
        "SELECT owner.table_name, currency.display_name
         FROM table_definition_columns currency
         JOIN table_definitions owner ON owner.id = currency.table_definition_id
         JOIN table_definition_columns link_column
           ON link_column.table_definition_id = owner.id
          AND link_column.physical_name = currency.currency_source_link
         JOIN table_definition_links link ON link.column_id = link_column.id
         WHERE owner.deleted = FALSE AND link.linked_table_id = $1 AND owner.id <> $1
         LIMIT 1",
        table_definition_id,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Currency dependency lookup failed: {error}")))?;
    match dependent {
        Some(row) => Err(removal_refused(table_name.to_string(), row.table_name, row.display_name)),
        None => Ok(()),
    }
}

fn removal_refused(removed: String, table: String, column: String) -> Status {
    crate::i18n::status_args(
        Code::FailedPrecondition,
        "server-row-currency-removal",
        &[("v0", removed), ("v1", table), ("v2", column)],
    )
}

struct CurrentValues {
    currency: Option<&'static Currency>,
    link: Option<i64>,
    /// The amount columns holding a value.
    amounts: Vec<String>,
}

async fn current_values(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    qualified_table: &str,
    currency_column: Option<&str>,
    source: Option<&CurrencySource>,
    amounts: &[&TableColumnMapping],
    id: i64,
) -> Result<CurrentValues, Status> {
    // Selecting the id keeps the list from being empty.
    let mut items = vec!["id".to_string()];
    if let Some(currency_column) = currency_column {
        items.push(format!(
            "{}::TEXT AS __currency",
            quote_identifier(currency_column)
        ));
    }
    if let Some(source) = source {
        items.push(format!("{} AS __link", quote_identifier(&source.link_column)));
    }
    for (index, amount) in amounts.iter().enumerate() {
        items.push(format!(
            "{} IS NOT NULL AS __amount_{index}",
            quote_identifier(&amount.physical_name)
        ));
    }
    let sql = format!(
        "SELECT {} FROM {qualified_table} WHERE id = $1",
        items.join(", ")
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    let Some(row) = row else {
        return Ok(CurrentValues {
            currency: None,
            link: None,
            amounts: Vec::new(),
        });
    };
    let mut held = Vec::new();
    for (index, amount) in amounts.iter().enumerate() {
        if row
            .try_get::<bool, _>(format!("__amount_{index}").as_str())
            .map_err(crate::error::internal)?
        {
            held.push(amount.physical_name.clone());
        }
    }
    Ok(CurrentValues {
        currency: match currency_column {
            Some(_) => row
                .try_get::<Option<String>, _>("__currency")
                .map_err(crate::error::internal)?
                .map(|code| require_iso_currency_code(&code))
                .transpose()
                .map_err(crate::error::internal)?,
            None => None,
        },
        link: match source {
            Some(_) => row.try_get("__link").map_err(crate::error::internal)?,
            None => None,
        },
        amounts: held,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn source() -> CurrencySource {
        CurrencySource {
            link_column: "account_id".into(),
            source_column: "denomination_currency".into(),
        }
    }

    fn default_fill() -> FillRule {
        FillRule::DefaultFromSource { source: source() }
    }

    fn decide(
        fill: &FillRule,
        given: Option<Option<&str>>,
        inserting: bool,
        link_changed: bool,
        from_source: Option<&str>,
    ) -> Settled {
        settle(Decision {
            fill,
            given: given.map(|given| given.map(iso)),
            inserting,
            link_changed,
            from_source: from_source.map(iso),
        })
    }

    fn iso(code: &str) -> &'static Currency {
        require_iso_currency_code(code).unwrap()
    }

    fn set(code: &str) -> Settled {
        Settled::Set(Some(iso(code)))
    }

    #[test]
    fn a_default_currency_starts_from_the_source_and_can_be_changed() {
        let fill = default_fill();
        assert_eq!(decide(&fill, None, true, false, Some("CZK")), set("CZK"));
        assert_eq!(
            decide(&fill, Some(Some("USD")), true, false, Some("CZK")),
            set("USD")
        );
        assert_eq!(decide(&fill, Some(None), true, false, Some("CZK")), set("CZK"));
    }

    #[test]
    fn a_cleared_default_currency_stays_blank() {
        let fill = default_fill();
        for link_changed in [false, true] {
            assert_eq!(decide(&fill, Some(None), false, link_changed, Some("CZK")), Settled::Set(None));
        }
    }

    #[test]
    fn a_new_source_resets_a_default_currency_unless_one_is_given() {
        let fill = default_fill();
        assert_eq!(decide(&fill, None, false, true, Some("USD")), set("USD"));
        assert_eq!(decide(&fill, None, false, false, Some("USD")), Settled::Keep);
    }

    #[test]
    fn a_manual_currency_is_what_was_sent() {
        let fill = FillRule::Manual;
        assert_eq!(decide(&fill, Some(Some("CZK")), true, false, None), set("CZK"));
        assert_eq!(decide(&fill, None, false, false, None), Settled::Keep);
    }

    #[test]
    fn stored_forms_read_back_and_broken_ones_fail() {
        for value in [
            RowCurrency::None,
            RowCurrency::Amount { currency_column: "9".into() },
            RowCurrency::SourceAmount { field: "Mena".into(), source: source() },
            RowCurrency::Currency { fill: FillRule::Manual },
            RowCurrency::Currency { fill: default_fill() },
        ] {
            let stored = stored(&value);
            let read = from_stored(
                stored.currency_column.map(str::to_owned),
                stored.fill.map(str::to_owned),
                stored.source_link.map(str::to_owned),
                stored.source_column.map(str::to_owned),
            );
            assert_eq!(read.unwrap(), value);
        }
        assert!(from_stored(None, Some("locked_to_source".into()), None, None).is_err());
        assert!(from_stored(None, Some("guess".into()), None, None).is_err());
        assert!(
            from_stored(Some("9".into()), Some("manual".into()), None, None).is_err()
        );
        assert!(
            from_stored(Some("Mena".into()), Some("locked_to_source".into()), None, None)
                .is_err()
        );
    }

    #[test]
    fn a_source_amount_reads_its_currency_through_the_link() {
        let amount = RowCurrency::SourceAmount { field: "Mena".into(), source: source() };
        let mut sources = CurrencySources::default();
        sources
            .relations
            .insert("account_id".into(), "\"p\".\"ledger_accounts\"".into());
        assert_eq!(
            currency_sql(&amount, "t.", &sources).unwrap().unwrap(),
            "(SELECT currency_source.\"denomination_currency\"::TEXT FROM \"p\".\"ledger_accounts\" currency_source WHERE currency_source.id = t.\"account_id\")"
        );
        assert!(currency_sql(&amount, "t.", &CurrencySources::default()).is_err());
        assert_eq!(amount.currency_key(), Some(CurrencyKey::Source(&source())));
        assert_eq!(amount.stored_currency_column(), None);
        let stored = RowCurrency::Amount { currency_column: "9".into() };
        assert_eq!(
            currency_sql(&stored, "", &CurrencySources::default()).unwrap().unwrap(),
            "\"9\"::TEXT"
        );
    }

    #[test]
    fn currencies_read_through_one_link_keep_their_own_source_columns() {
        let first = RowCurrency::SourceAmount { field: "Billing".into(), source: source() };
        let second = RowCurrency::SourceAmount {
            field: "Settlement".into(),
            source: CurrencySource { source_column: "settlement_currency".into(), ..source() },
        };
        assert_ne!(first.currency_key(), second.currency_key());
        assert_ne!(currency_alias(first.currency_key().unwrap()), currency_alias(second.currency_key().unwrap()));
        let column = RowCurrency::Amount { currency_column: "account_id".into() };
        assert_ne!(first.currency_key(), column.currency_key());
        assert!(validate_source_fields([("price", &first), ("paid", &second)]).is_ok());
    }

    #[test]
    fn source_currency_fields_cannot_shadow_columns_or_disagree_on_the_source() {
        let first = RowCurrency::SourceAmount { field: "Mena".into(), source: source() };
        let shared = RowCurrency::SourceAmount { field: "Mena".into(), source: source() };
        assert!(validate_source_fields([("debit", &first), ("credit", &shared)]).is_ok());
        assert!(validate_source_fields([("mena", &RowCurrency::None), ("debit", &first)]).is_err());
        let other = RowCurrency::SourceAmount {
            field: "Mena".into(),
            source: CurrencySource { source_column: "other_currency".into(), ..source() },
        };
        assert!(validate_source_fields([("debit", &first), ("credit", &other)]).is_err());
        let reserved = RowCurrency::SourceAmount { field: "id".into(), source: source() };
        assert!(validate_source_fields([("debit", &reserved)]).is_err());
    }
}
