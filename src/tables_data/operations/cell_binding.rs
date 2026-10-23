//! A row value as the SQL parameter of its column, shared by insert and update.

use common::field_type::FieldType;
use rust_decimal::Decimal;
use sqlx::Arguments;
use sqlx::postgres::PgArguments;
use tonic::Status;

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::column_mapping::TableColumnMapping;
use crate::column_types::temporal::{
    TemporalType, add_null_for_sqlx, is_temporal_sql_type, parse_for_sqlx,
};

pub(super) struct BoundColumn<'a> {
    /// The public name, used in errors.
    pub label: &'a str,
    pub sql_type: &'a str,
    pub field_type: Option<&'a FieldType>,
    pub mapping: Option<&'a TableColumnMapping>,
}

/// The text a temporal value was written as, and the time zone it was read in.
pub(super) type RawTemporal = (String, Option<String>);

/// Adds `cell` as the parameter for `column`. A value of the wrong kind for the
/// column is rejected; a temporal value returns the text it was given as.
pub(super) fn bind_cell(
    params: &mut PgArguments,
    cell: Cell,
    column: &BoundColumn<'_>,
    user_timezone: &str,
) -> Result<Option<RawTemporal>, Status> {
    let label = column.label;
    let status = |key| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            key,
            &[("v0", label.to_string())],
        )
    };
    let added = |key| {
        move |error: sqlx::error::BoxDynError| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                key,
                &[("v0", label.to_string()), ("detail1", error.to_string())],
            )
        }
    };
    let temporal_type = || {
        let field_type = column
            .field_type
            .ok_or_else(|| status("server-template-100b68a9a64d"))?;
        TemporalType::try_from(field_type)
    };
    let sql_type = column.sql_type;

    // Empty text is a value only in a text column.
    if matches!(cell, Cell::Empty) || (sql_type != "TEXT" && cell.is_empty()) {
        match sql_type {
            "BOOLEAN" => params.add(None::<bool>),
            "TEXT" => params.add(None::<String>),
            sql_type if is_temporal_sql_type(sql_type) => {
                add_null_for_sqlx(params, temporal_type()?)
            }
            "BIGINT" => params.add(None::<i64>),
            "INTEGER" => params.add(None::<i32>),
            s if s.starts_with("NUMERIC") => params.add(None::<Decimal>),
            _ => {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-078d0afee401",
                    &[("v0", sql_type.to_string())],
                ));
            }
        }
        .map_err(|e| {
            crate::error::internal(format!("Failed to add null parameter for {label}: {e}"))
        })?;
        return Ok(None);
    }

    match (sql_type, cell) {
        ("TEXT", Cell::Text(text)) => params
            .add(text)
            .map_err(added("server-template-e7dc347333a7"))?,
        ("TEXT", _) => return Err(status("server-template-15b62340c99d")),
        ("BOOLEAN", Cell::Boolean(value)) => params
            .add(value)
            .map_err(added("server-template-f59ff4f7d77e"))?,
        ("BOOLEAN", _) => return Err(status("server-template-82f2aa72fb14")),
        (sql_type, Cell::Temporal(text)) if is_temporal_sql_type(sql_type) => {
            let temporal_type = temporal_type()?;
            let normalized =
                parse_for_sqlx(&text, temporal_type, user_timezone).map_err(|error| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-7e0b1cb26022",
                        &[
                            ("v0", label.to_string()),
                            ("v1", error.message().to_string()),
                        ],
                    )
                })?;
            normalized
                .add_to(params)
                .map_err(added("server-template-e42e7f0c40a4"))?;
            let timezone = temporal_type.kind().source_timezone(user_timezone);
            return Ok(Some((text, timezone)));
        }
        (sql_type, _) if is_temporal_sql_type(sql_type) => {
            return Err(status("server-template-54dcb9b2c32c"));
        }
        ("BIGINT", Cell::Integer(value) | Cell::Link { id: value, .. }) => params
            .add(value)
            .map_err(added("server-template-9b840886c332"))?,
        ("INTEGER", Cell::Integer(value)) => params
            .add(i32::try_from(value).map_err(|_| status("server-template-304fe1852d2d"))?)
            .map_err(added("server-template-3a9967ba1d0b"))?,
        ("BIGINT" | "INTEGER", _) => return Err(status("server-template-c8f2fc259147")),
        (s, cell) if s.starts_with("NUMERIC") => {
            let amount = match column.mapping.filter(|mapping| mapping.field_type.is_money()) {
                Some(mapping) => *crate::column_types::money::column_money(&cell, mapping)?
                    .ok_or_else(|| status("server-cell-expected-money"))?
                    .amount(),
                None => match cell {
                    Cell::Decimal(value) => value,
                    _ => return Err(status("server-template-696d4792dd1f")),
                },
            };
            params
                .add(Some(amount))
                .map_err(added("server-template-6aab73b12ffc"))?
        }
        (sql_type, _) => {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-9bd0576e2baf",
                &[("v0", sql_type.to_string())],
            ));
        }
    }
    Ok(None)
}

/// Adds a value read from storage, such as a linked row's projected column,
/// as the parameter for a column of `sql_type`. Temporal values are bound by
/// their caller, which holds them natively.
pub(super) fn add_stored(
    params: &mut PgArguments,
    cell: &Cell,
    sql_type: &str,
) -> Result<(), Status> {
    match (sql_type, cell) {
        ("TEXT", Cell::Empty) => params.add(None::<String>),
        ("TEXT", Cell::Text(text)) => params.add(text.clone()),
        ("BOOLEAN", Cell::Empty) => params.add(None::<bool>),
        ("BOOLEAN", Cell::Boolean(value)) => params.add(*value),
        ("BIGINT", Cell::Empty) => params.add(None::<i64>),
        ("BIGINT", Cell::Integer(value) | Cell::Link { id: value, .. }) => params.add(*value),
        ("INTEGER", Cell::Empty) => params.add(None::<i32>),
        ("INTEGER", Cell::Integer(value)) => params.add(
            i32::try_from(*value).map_err(|_| {
                crate::error::internal(format!("Stored value {value} does not fit INTEGER"))
            })?,
        ),
        (s, Cell::Empty) if s.starts_with("NUMERIC") => params.add(None::<Decimal>),
        (s, Cell::Decimal(value)) if s.starts_with("NUMERIC") => params.add(*value),
        (s, Cell::Money(money)) if s.starts_with("NUMERIC") => params.add(*money.amount()),
        (sql_type, cell) => {
            return Err(crate::error::internal(format!(
                "Stored value {cell:?} cannot be written to a {sql_type} column"
            )));
        }
    }
    .map_err(crate::error::internal)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(sql_type: &'static str) -> BoundColumn<'static> {
        BoundColumn {
            label: "c",
            sql_type,
            field_type: None,
            mapping: None,
        }
    }

    fn bind(cell: Cell, sql_type: &'static str) -> Result<Option<RawTemporal>, Status> {
        bind_cell(&mut PgArguments::default(), cell, &column(sql_type), "UTC")
    }

    #[test]
    fn integers_bind_exactly_at_every_boundary() {
        for value in [i64::MIN, -9_007_199_254_740_993, 9_007_199_254_740_993, i64::MAX] {
            assert!(bind(Cell::Integer(value), "BIGINT").is_ok());
        }
        for value in [i32::MIN, i32::MAX] {
            assert!(bind(Cell::Integer(i64::from(value)), "INTEGER").is_ok());
        }
        for value in [i64::from(i32::MAX) + 1, i64::from(i32::MIN) - 1] {
            assert!(bind(Cell::Integer(value), "INTEGER").is_err());
        }
        assert!(bind(Cell::Link { id: 7, version: None }, "BIGINT").is_ok());
    }

    #[test]
    fn values_of_the_wrong_kind_are_rejected() {
        assert!(bind(Cell::Text("1".into()), "BIGINT").is_err());
        assert!(bind(Cell::Integer(1), "TEXT").is_err());
        assert!(bind(Cell::Text("true".into()), "BOOLEAN").is_err());
        assert!(bind(Cell::Integer(1), "NUMERIC").is_err());
        assert!(bind(Cell::Decimal(Decimal::ONE), "NUMERIC(10, 2)").is_ok());
    }

    #[test]
    fn empty_text_is_null_outside_text_columns() {
        assert!(bind(Cell::Text(String::new()), "BIGINT").unwrap().is_none());
        assert!(bind(Cell::Text(String::new()), "TEXT").unwrap().is_none());
        assert!(bind(Cell::Empty, "NUMERIC").unwrap().is_none());
    }
}
