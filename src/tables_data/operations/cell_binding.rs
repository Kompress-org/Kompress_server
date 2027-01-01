//! A row value as the SQL parameter of its column, shared by insert and update.

use rust_decimal::Decimal;
use sqlx::Arguments;
use sqlx::postgres::PgArguments;
use tonic::Status;

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::column_mapping::TableColumnMapping;
use crate::column_types::storage::Storage;
use crate::column_types::temporal::{add_null_for_sqlx, parse_for_sqlx};

pub(crate) struct BoundColumn<'a> {
    /// The public name, used in errors.
    pub label: &'a str,
    pub storage: Storage,
    pub mapping: Option<&'a TableColumnMapping>,
}

/// The text a temporal value was written as, and the time zone it was read in.
pub(crate) type RawTemporal = (String, Option<String>);

/// Adds `cell` as the parameter for `column`. A value of the wrong kind for the
/// column is rejected; a temporal value returns the text it was given as.
pub(crate) fn bind_cell(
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

    // Empty text is a value only in a text column.
    if matches!(cell, Cell::Empty) || (column.storage != Storage::Text && cell.is_empty()) {
        add_null(params, column.storage).map_err(|e| {
            crate::error::internal(format!("Failed to add null parameter for {label}: {e}"))
        })?;
        return Ok(None);
    }

    match (column.storage, cell) {
        (Storage::Text, Cell::Text(text)) => params
            .add(text)
            .map_err(added("server-template-e7dc347333a7"))?,
        (Storage::Text, _) => return Err(status("server-template-15b62340c99d")),
        (Storage::Boolean, Cell::Boolean(value)) => params
            .add(value)
            .map_err(added("server-template-f59ff4f7d77e"))?,
        (Storage::Boolean, _) => return Err(status("server-template-82f2aa72fb14")),
        (Storage::Temporal(temporal_type), Cell::Temporal(text)) => {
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
        (Storage::Temporal(_), _) => {
            return Err(status("server-template-54dcb9b2c32c"));
        }
        (Storage::BigInt, Cell::Integer(value)) | (Storage::Link, Cell::Link { id: value, .. }) => {
            params
                .add(value)
                .map_err(added("server-template-9b840886c332"))?
        }
        (Storage::Integer, Cell::Integer(value)) => params
            .add(i32::try_from(value).map_err(|_| status("server-template-304fe1852d2d"))?)
            .map_err(added("server-template-3a9967ba1d0b"))?,
        (Storage::BigInt | Storage::Integer, _) => {
            return Err(status("server-template-c8f2fc259147"));
        }
        (Storage::Link, _) => return Err(status("server-cell-expected-link")),
        (Storage::Money, cell) => {
            let mapping = column.mapping.ok_or_else(|| {
                crate::error::internal(format!("MONEY column '{label}' has no column mapping"))
            })?;
            let amount = *crate::column_types::money::column_money(&cell, mapping)?
                .ok_or_else(|| status("server-cell-expected-money"))?
                .amount();
            params
                .add(Some(amount))
                .map_err(added("server-template-6aab73b12ffc"))?
        }
        (Storage::Decimal, Cell::Decimal(value)) => params
            .add(Some(value))
            .map_err(added("server-template-6aab73b12ffc"))?,
        (Storage::Decimal, _) => return Err(status("server-template-696d4792dd1f")),
    }
    Ok(None)
}

/// Adds no value as the parameter for a column of `storage`.
fn add_null(params: &mut PgArguments, storage: Storage) -> Result<(), sqlx::error::BoxDynError> {
    match storage {
        Storage::Text => params.add(None::<String>),
        Storage::Boolean => params.add(None::<bool>),
        Storage::Integer => params.add(None::<i32>),
        Storage::BigInt | Storage::Link => params.add(None::<i64>),
        Storage::Decimal | Storage::Money => params.add(None::<Decimal>),
        Storage::Temporal(temporal_type) => add_null_for_sqlx(params, temporal_type),
    }
}

/// Adds a value read from storage, such as a linked row's projected column,
/// as the parameter for a column of `storage`. Temporal values are bound by
/// their caller, which holds them natively.
pub(super) fn add_stored(
    params: &mut PgArguments,
    cell: &Cell,
    storage: Storage,
) -> Result<(), Status> {
    match (storage, cell) {
        (storage, Cell::Empty) if !matches!(storage, Storage::Temporal(_)) => {
            add_null(params, storage)
        }
        (Storage::Text, Cell::Text(text)) => params.add(text.clone()),
        (Storage::Boolean, Cell::Boolean(value)) => params.add(*value),
        (Storage::BigInt, Cell::Integer(value)) | (Storage::Link, Cell::Link { id: value, .. }) => {
            params.add(*value)
        }
        (Storage::Integer, Cell::Integer(value)) => params.add(
            i32::try_from(*value).map_err(|_| {
                crate::error::internal(format!("Stored value {value} does not fit INTEGER"))
            })?,
        ),
        (Storage::Decimal, Cell::Decimal(value)) => params.add(*value),
        (Storage::Money, Cell::Money(money)) => params.add(*money.amount()),
        (storage, cell) => {
            return Err(crate::error::internal(format!(
                "Stored value {cell:?} cannot be written to a {storage:?} column"
            )));
        }
    }
    .map_err(crate::error::internal)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(storage: Storage) -> BoundColumn<'static> {
        BoundColumn {
            label: "c",
            storage,
            mapping: None,
        }
    }

    fn bind(cell: Cell, storage: Storage) -> Result<Option<RawTemporal>, Status> {
        bind_cell(&mut PgArguments::default(), cell, &column(storage), "UTC")
    }

    #[test]
    fn integers_bind_exactly_at_every_boundary() {
        for value in [i64::MIN, -9_007_199_254_740_993, 9_007_199_254_740_993, i64::MAX] {
            assert!(bind(Cell::Integer(value), Storage::BigInt).is_ok());
        }
        for value in [i32::MIN, i32::MAX] {
            assert!(bind(Cell::Integer(i64::from(value)), Storage::Integer).is_ok());
        }
        for value in [i64::from(i32::MAX) + 1, i64::from(i32::MIN) - 1] {
            assert!(bind(Cell::Integer(value), Storage::Integer).is_err());
        }
    }

    #[test]
    fn links_and_integers_do_not_stand_in_for_each_other() {
        assert!(bind(Cell::Link { id: 7, revision: None }, Storage::Link).is_ok());
        assert!(bind(Cell::Integer(7), Storage::Link).is_err());
        assert!(bind(Cell::Link { id: 7, revision: None }, Storage::BigInt).is_err());
        assert!(add_stored(&mut PgArguments::default(), &Cell::Integer(7), Storage::Link).is_err());
        assert!(add_stored(&mut PgArguments::default(), &Cell::Link { id: 7, revision: None }, Storage::BigInt).is_err());
    }

    #[test]
    fn values_of_the_wrong_kind_are_rejected() {
        assert!(bind(Cell::Text("1".into()), Storage::BigInt).is_err());
        assert!(bind(Cell::Integer(1), Storage::Text).is_err());
        assert!(bind(Cell::Text("true".into()), Storage::Boolean).is_err());
        assert!(bind(Cell::Integer(1), Storage::Decimal).is_err());
        assert!(bind(Cell::Decimal(Decimal::ONE), Storage::Decimal).is_ok());
    }

    #[test]
    fn empty_text_is_null_outside_text_columns() {
        assert!(bind(Cell::Text(String::new()), Storage::BigInt).unwrap().is_none());
        assert!(bind(Cell::Text(String::new()), Storage::Text).unwrap().is_none());
        assert!(bind(Cell::Empty, Storage::Decimal).unwrap().is_none());
    }
}
