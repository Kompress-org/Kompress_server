//! One row value as the server handles it: typed from the request, through
//! modules, validations and scripts, to the database parameter.

use std::collections::HashMap;
use std::fmt;

use common::cell_input::ImportedLinks;
use common::field_type::FieldType;
use common::iso_money::IsoMoney;
use common::proto::kompress::common::{CellKind, CellValue, Empty, LinkValue, cell_value::Kind};
use common::steel::ScriptValue;
use rust_decimal::Decimal;
use sqlx::postgres::PgRow;
use sqlx::{Column, Row, TypeInfo};
use tonic::Status;

use super::stored_cell::StoredCell;
use crate::column_types::storage::Storage;
use crate::column_types::temporal::{InstantText, read_temporal_text};

#[derive(Clone, Debug, PartialEq)]
pub enum Cell {
    Empty,
    Text(String),
    Boolean(bool),
    Integer(i64),
    Decimal(Decimal),
    /// Always in its column's currency once the request is checked.
    Money(IsoMoney),
    /// Jiff's standard text. It is parsed for its column only when bound,
    /// because an instant is read in the writer's time zone.
    Temporal(String),
    /// `revision` is the reviewed revision a write accepts. A link that was
    /// only read or kept has none.
    Link { id: i64, revision: Option<i64> },
}

impl Cell {
    /// Reads one request value. `column` names it in errors. Only the value
    /// itself is checked here; whether it fits its column is checked when it
    /// is bound.
    pub fn from_request(value: CellValue, column: &str) -> Result<Self, Status> {
        let error = |key, detail: Option<String>| {
            let mut args = vec![("v0", column.to_string())];
            args.extend(detail.map(|detail| ("v1", detail)));
            crate::i18n::status_args(tonic::Code::InvalidArgument, key, &args)
        };
        Ok(match value.kind {
            None => return Err(error("server-cell-kind-missing", None)),
            Some(Kind::Empty(_)) => Self::Empty,
            Some(Kind::Text(text)) => Self::Text(text),
            Some(Kind::Boolean(value)) => Self::Boolean(value),
            Some(Kind::Integer(value)) => Self::Integer(value),
            Some(Kind::Decimal(text)) => Self::Decimal(
                common::decimal::parse_decimal_exact(&text)
                    .map_err(|_| error("server-template-3e28119d088b", Some(text)))?,
            ),
            Some(Kind::Money(money)) => Self::Money(
                common::iso_money::money_from_proto(&money)
                    .map_err(|detail| error("server-cell-invalid-money", Some(detail)))?,
            ),
            Some(Kind::Temporal(text)) => Self::Temporal(text),
            Some(Kind::Link(link)) => Self::link(link.id, None, column)?,
        })
    }

    /// A link to a record, together with the revision of it that the writer
    /// reviewed when they accept its values. `column` names it in errors.
    pub fn link(id: i64, revision: Option<i64>, column: &str) -> Result<Self, Status> {
        if id <= 0 || revision.is_some_and(|revision| revision <= 0) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-cell-invalid-link",
                &[("v0", column.to_string())],
            ));
        }
        Ok(Self::Link { id, revision })
    }

    /// Reads text written for a column, such as a template's fixed value, as
    /// the value its column holds. `column` names it in errors.
    pub fn parse(
        raw: &str,
        field_type: &FieldType,
        currency: Option<&str>,
        column: &str,
    ) -> Result<Self, Status> {
        let kind = cell_kind(field_type).ok_or_else(|| {
            crate::error::internal(format!("Column '{column}' has no storage"))
        })?;
        Self::from_text_result(
            common::cell_input::convert_input_value(
                raw,
                kind,
                field_type,
                currency.unwrap_or_default(),
            ),
            column,
        )
    }

    /// A captured value must agree with the schema saved alongside it.
    /// No implicit conversions between text, numbers and links are allowed.
    pub(crate) fn from_stored(
        cell: &StoredCell, field_type: &FieldType, currency: Option<&str>, column: &str,
    ) -> Result<Self, Status> {
        let invalid = || crate::error::data_loss(format!("Invalid captured value for '{column}'"));
        let storage = Storage::of(field_type).ok_or_else(invalid)?;
        let value = cell.to_proto();
        match (storage, value.kind.as_ref().ok_or_else(invalid)?) {
            (_, Kind::Empty(_)) => Ok(Self::Empty),
            (Storage::Money, Kind::Money(amount)) => {
                let money = common::iso_money::money_from_proto_in(amount, currency.ok_or_else(invalid)?)
                    .map_err(crate::error::data_loss)?;
                Ok(Self::Money(money))
            }
            (Storage::Temporal(temporal), Kind::Temporal(text)) => Self::stored_temporal(text, temporal),
            (Storage::Integer, Kind::Integer(value)) if i32::try_from(*value).is_err() => Err(invalid()),
            (Storage::Text, Kind::Text(_)) | (Storage::Boolean, Kind::Boolean(_))
            | (Storage::BigInt | Storage::Integer, Kind::Integer(_))
            | (Storage::Decimal, Kind::Decimal(_)) | (Storage::Link, Kind::Link(_)) => {
                cell.read(column).map_err(|_| invalid())
            }
            _ => Err(invalid()),
        }
    }

    /// Decode the SQL snapshot at the storage boundary. A string that happens
    /// to look like an id is not a link, and empty text is distinct from NULL.
    pub(crate) fn from_snapshot(
        value: &serde_json::Value, field_type: &FieldType, currency: Option<&str>, column: &str,
    ) -> Result<Self, Status> {
        use serde_json::Value;
        let invalid = || crate::error::data_loss(format!("Invalid snapshot field '{column}'"));
        match (Storage::of(field_type), value) {
            (Some(_), Value::Null) => Ok(Self::Empty),
            (Some(Storage::Text), Value::String(text)) => Ok(Self::Text(text.clone())),
            (Some(Storage::Boolean), Value::Bool(value)) => Ok(Self::Boolean(*value)),
            (Some(storage @ (Storage::Integer | Storage::BigInt)), Value::Number(number)) => {
                let value = number.as_i64().ok_or_else(invalid)?;
                if storage == Storage::Integer && i32::try_from(value).is_err() {
                    return Err(invalid());
                }
                Ok(Self::Integer(value))
            }
            (Some(Storage::Link), Value::Number(number)) => Ok(Self::Link {
                id: number.as_i64().filter(|id| *id > 0).ok_or_else(invalid)?, revision: None,
            }),
            (Some(Storage::Temporal(temporal)), Value::String(text)) => {
                Self::stored_temporal(text, temporal)
            }
            (Some(Storage::Money), Value::String(amount)) => {
                common::iso_money::money_from_strings(currency.ok_or_else(invalid)?, amount)
                    .map(Self::Money).map_err(crate::error::data_loss)
            }
            (Some(Storage::Decimal), Value::String(amount)) => {
                common::decimal::parse_decimal_exact(amount).map(Self::Decimal).map_err(crate::error::data_loss)
            }
            _ => Err(invalid()),
        }
    }

    fn stored_temporal(
        text: &str, temporal: crate::column_types::temporal::TemporalType,
    ) -> Result<Self, Status> {
        use crate::column_types::temporal::{TemporalKind, parse_for_sqlx, stored_instant_input};
        let utc;
        let input = if temporal.kind() == TemporalKind::Instant {
            utc = stored_instant_input(text)?;
            &utc
        } else {
            text
        };
        parse_for_sqlx(input, temporal, "UTC").map_err(crate::error::data_loss)?;
        Ok(Self::Temporal(text.to_owned()))
    }

    /// Reads a value of an imported file for its column. The text of a
    /// module reference, a column a module binding reads as `text_input`,
    /// and of a link label is kept for the resolvers of the write: see
    /// [`common::cell_input::convert_import_value`].
    pub fn parse_import(
        raw: &str,
        field_type: &FieldType,
        currency: Option<&str>,
        column: &str,
        text_input: bool,
    ) -> Result<Self, Status> {
        let kind = match text_input {
            true => CellKind::Text,
            false => cell_kind(field_type).ok_or_else(|| {
                crate::error::internal(format!("Column '{column}' has no storage"))
            })?,
        };
        Self::from_text_result(
            common::cell_input::convert_import_value(
                raw,
                kind,
                field_type,
                currency.unwrap_or_default(),
                ImportedLinks::IdsOrLabels,
            ),
            column,
        )
    }

    fn from_text_result(
        value: Result<CellValue, String>,
        column: &str,
    ) -> Result<Self, Status> {
        let value = value.map_err(|detail| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-cell-invalid-text",
                &[("v0", column.to_string()), ("detail", detail)],
            )
        })?;
        Self::from_request(value, column)
    }

    /// The value a client reads. An accepted revision is an instruction of a
    /// write, never part of the value: see [`StoredCell`] for what is saved.
    pub fn to_proto(&self) -> CellValue {
        let kind = match self {
            Self::Empty => Kind::Empty(Empty {}),
            Self::Text(text) => Kind::Text(text.clone()),
            Self::Boolean(value) => Kind::Boolean(*value),
            Self::Integer(value) => Kind::Integer(*value),
            Self::Decimal(value) => Kind::Decimal(common::decimal::format_decimal(value)),
            Self::Money(money) => Kind::Money(common::iso_money::money_to_proto(money)),
            Self::Temporal(text) => Kind::Temporal(text.clone()),
            Self::Link { id, .. } => Kind::Link(LinkValue { id: *id }),
        };
        CellValue { kind: Some(kind) }
    }

    /// No value: empty, or empty text.
    pub fn is_empty(&self) -> bool {
        match self {
            Self::Empty => true,
            Self::Text(text) => text.is_empty(),
            _ => false,
        }
    }

    /// Whether two values of one column are the same value: empty text is no
    /// value, a link is its row id, and numbers compare as numbers, so `12.50`
    /// is `12.5`.
    pub fn same_value(&self, other: &Self) -> bool {
        match (self, other) {
            _ if self.is_empty() || other.is_empty() => self.is_empty() && other.is_empty(),
            (Self::Link { id, .. }, Self::Link { id: other, .. }) => id == other,
            _ => self == other,
        }
    }

    /// The row id a link holds.
    pub fn link_id(&self) -> Option<i64> {
        match self {
            Self::Link { id, .. } => Some(*id),
            _ => None,
        }
    }

    /// What a script reads for this value of a column of `field_type`, by
    /// the rule clients read it with: see [`ScriptValue::from_cell`].
    pub fn script_value(&self, field_type: Option<&FieldType>) -> Result<ScriptValue, Status> {
        ScriptValue::from_cell(&self.to_proto(), field_type).map_err(crate::error::internal)
    }

    /// Reads a stored column as the value its storage holds. Null is `Empty`.
    /// A text column must be selected with [`read_cast`].
    pub fn read(
        row: &PgRow,
        column: &str,
        field_type: &FieldType,
        currency: Option<&str>,
    ) -> Result<Self, Status> {
        let read_error = |error| {
            crate::error::internal(format!("Failed to read column '{column}': {error}"))
        };
        let storage = Storage::of(field_type)
            .ok_or_else(|| crate::error::internal(format!("Column '{column}' has no storage")))?;
        let value = match storage {
            Storage::Temporal(temporal_type) => {
                let text =
                    read_temporal_text(row, column, temporal_type, InstantText::Canonical)?;
                return Ok(if text.is_empty() {
                    Self::Empty
                } else {
                    Self::Temporal(text)
                });
            }
            Storage::Money => {
                // A row with no currency yet has no amount either.
                if currency.is_none() && sqlx::ValueRef::is_null(&row.try_get_raw(column).map_err(crate::error::internal)?) {
                    return Ok(Self::Empty);
                }
                let currency = currency.ok_or_else(|| {
                    crate::error::internal(format!(
                        "MONEY column '{column}' is missing its currency"
                    ))
                })?;
                return Ok(
                    crate::column_types::stored_money::read_optional_money(row, column, currency)?
                        .map_or(Self::Empty, Self::Money),
                );
            }
            Storage::Boolean => row
                .try_get::<Option<bool>, _>(column)
                .map(|value| value.map(Self::Boolean)),
            // A module may store a small integer.
            Storage::Integer
                if row.try_column(column).is_ok_and(|c| c.type_info().name() == "INT2") =>
            {
                row.try_get::<Option<i16>, _>(column)
                    .map(|value| value.map(|value| Self::Integer(i64::from(value))))
            }
            Storage::Integer => row
                .try_get::<Option<i32>, _>(column)
                .map(|value| value.map(|value| Self::Integer(i64::from(value)))),
            Storage::Link => row
                .try_get::<Option<i64>, _>(column)
                .map(|value| value.map(|id| Self::Link { id, revision: None })),
            Storage::BigInt => row
                .try_get::<Option<i64>, _>(column)
                .map(|value| value.map(Self::Integer)),
            Storage::Decimal => crate::column_types::stored_decimal::read_optional(row, column)
                .map(|value| value.map(Self::Decimal)),
            Storage::Text => row
                .try_get::<Option<String>, _>(column)
                .map(|value| value.map(Self::Text)),
        };
        Ok(value.map_err(read_error)?.unwrap_or(Self::Empty))
    }
}

/// The kind of value a column takes in a row write. `None` for a compound
/// type, which has no column of its own.
pub fn cell_kind(field_type: &FieldType) -> Option<CellKind> {
    Storage::of(field_type).map(Storage::cell_kind)
}

/// What a select appends to a column it reads with [`Cell::read`]. Text
/// columns are cast, because a module may store one as a uuid, json or array.
pub fn read_cast(field_type: &FieldType) -> &'static str {
    match Storage::of(field_type) {
        Some(Storage::Text) => "::TEXT",
        _ => "",
    }
}

/// Text as the row readers always wrote it: money padded to its currency's
/// decimals, a link as its row id, and nothing for no value.
impl fmt::Display for Cell {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => Ok(()),
            Self::Text(text) | Self::Temporal(text) => formatter.write_str(text),
            Self::Boolean(value) => value.fmt(formatter),
            Self::Integer(value) | Self::Link { id: value, .. } => value.fmt(formatter),
            Self::Decimal(value) => formatter.write_str(&common::decimal::format_decimal(value)),
            Self::Money(money) => formatter.write_str(&common::iso_money::money_text(money)),
        }
    }
}

/// Reads a request row keyed by public column names, which also name the
/// columns in errors.
pub fn request_cells(data: HashMap<String, CellValue>) -> Result<HashMap<String, Cell>, Status> {
    data.into_iter()
        .map(|(name, value)| {
            let cell = Cell::from_request(value, &name)?;
            Ok((name, cell))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(kind: Kind) -> Result<Cell, Status> {
        Cell::from_request(CellValue { kind: Some(kind) }, "amount")
    }

    #[test]
    fn captured_values_validate_the_saved_type_and_currency() {
        let saved = |cell: Cell, ty: &FieldType, currency| Cell::from_stored(&StoredCell::from(&cell), ty, currency, "field");
        let text = Cell::Text("42".into());
        let int = FieldType::parse("int").unwrap();
        assert!(saved(text, &int, None).is_err());
        assert!(saved(Cell::Integer(i64::MAX), &int, None).is_err());
        assert!(saved(Cell::Integer(42), &FieldType::Link("items".into()), None).is_err());
        let amount = Cell::Money(common::iso_money::money_from_strings("EUR", "150.00").unwrap());
        assert!(saved(amount.clone(), &FieldType::Money, Some("USD")).is_err());
        assert_eq!(saved(amount.clone(), &FieldType::Money, Some("EUR")).unwrap(), amount);
        let instant = FieldType::parse("instant(3)").unwrap();
        assert!(saved(Cell::Temporal("2026-10-25T02:30:00".into()), &instant, None).is_err());
        let utc = Cell::Temporal("2026-10-25T01:30:00Z".into());
        assert_eq!(saved(utc.clone(), &instant, None).unwrap(), utc);
    }

    #[test]
    fn same_value_compares_values_not_their_spelling() {
        assert!(Cell::Decimal(Decimal::new(1250, 2)).same_value(&Cell::Decimal(Decimal::new(125, 1))));
        assert!(Cell::Text(String::new()).same_value(&Cell::Empty));
        assert!(Cell::Link { id: 7, revision: None }.same_value(&Cell::Link { id: 7, revision: Some(2) }));
        assert!(!Cell::Integer(7).same_value(&Cell::Link { id: 7, revision: None }));
        assert!(!Cell::Integer(7).same_value(&Cell::Integer(8)));
        assert!(!Cell::Text("7".into()).same_value(&Cell::Integer(7)));
        assert!(!Cell::Empty.same_value(&Cell::Integer(0)));
    }

    #[test]
    fn request_values_keep_their_type() {
        assert_eq!(
            request(Kind::Decimal("12.50".into())).unwrap(),
            Cell::Decimal(Decimal::new(1250, 2))
        );
        let Cell::Money(money) = request(Kind::Money(common::proto::kompress::common::Money {
            amount: "10.5".into(),
            currency: "EUR".into(),
        }))
        .unwrap() else {
            panic!("money expected");
        };
        assert_eq!(common::iso_money::money_text(&money), "10.50");
        assert_eq!(request(Kind::Link(LinkValue { id: 7 })).unwrap(), Cell::Link { id: 7, revision: None });
    }

    #[test]
    fn malformed_request_values_are_rejected() {
        assert!(Cell::from_request(CellValue { kind: None }, "amount").is_err());
        assert!(request(Kind::Decimal("1e2".into())).is_err());
        assert!(
            request(Kind::Money(common::proto::kompress::common::Money {
                amount: "1".into(),
                currency: "eur".into(),
            }))
            .is_err()
        );
        assert!(request(Kind::Link(LinkValue { id: 0 })).is_err());
        for (id, revision) in [(0, None), (0, Some(1)), (1, Some(0))] {
            assert!(Cell::link(id, revision, "amount").is_err());
        }
    }

    #[test]
    fn imported_text_keeps_what_its_resolvers_read() {
        let link = FieldType::Link("customers".into());
        let import = |raw, field_type: &FieldType, text_input| {
            Cell::parse_import(raw, field_type, None, "Column", text_input).unwrap()
        };
        assert_eq!(import("KUPE SRO", &link, false), Cell::Text("KUPE SRO".into()));
        assert_eq!(import("12", &link, false), Cell::Link { id: 12, revision: None });
        assert_eq!(import("221/20/1", &link, true), Cell::Text("221/20/1".into()));
        assert!(Cell::parse("KUPE SRO", &link, None, "Column").is_err());
    }

    #[test]
    fn scripts_read_numbers_only_from_number_columns() {
        assert!(matches!(
            Cell::Integer(3).script_value(Some(&FieldType::Int)).unwrap(),
            ScriptValue::Decimal(value) if value == Decimal::from(3)
        ));
        assert!(matches!(
            Cell::Integer(421).script_value(Some(&FieldType::PhoneCallingCode)).unwrap(),
            ScriptValue::Text(text) if text == "421"
        ));
        assert!(matches!(
            Cell::Link { id: 3, revision: None }.script_value(Some(&FieldType::Link("customers".into()))).unwrap(),
            ScriptValue::Text(text) if text == "3"
        ));
        assert!(matches!(
            Cell::Text(String::new()).script_value(Some(&FieldType::Text)).unwrap(),
            ScriptValue::Empty
        ));
    }
}
