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
    Link { id: i64, version: Option<i64> },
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
            Some(Kind::Link(link)) => {
                if link.id <= 0 || link.version.is_some_and(|version| version <= 0) {
                    return Err(error("server-cell-invalid-link", None));
                }
                Self::Link {
                    id: link.id,
                    version: link.version,
                }
            }
        })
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

    /// Decode canonical snapshot storage using the schema captured with the value.
    /// Empty text is distinct from SQL NULL. Stored instants already have an offset.
    pub(crate) fn from_snapshot(
        value: Option<&str>, field_type: &FieldType, currency: Option<&str>, column: &str,
    ) -> Result<Self, Status> {
        let Some(value) = value else { return Ok(Self::Empty) };
        match Storage::of(field_type) {
            Some(Storage::Text) => Ok(Self::Text(value.to_owned())),
            Some(Storage::Temporal(_)) => Ok(Self::Temporal(value.to_owned())),
            _ => Self::parse(value, field_type, currency, column),
        }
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
                &[("v0", column.to_string()), ("v1", detail)],
            )
        })?;
        Self::from_request(value, column)
    }

    pub fn to_proto(&self) -> CellValue {
        let kind = match self {
            Self::Empty => Kind::Empty(Empty {}),
            Self::Text(text) => Kind::Text(text.clone()),
            Self::Boolean(value) => Kind::Boolean(*value),
            Self::Integer(value) => Kind::Integer(*value),
            Self::Decimal(value) => Kind::Decimal(common::decimal::format_decimal(value)),
            Self::Money(money) => Kind::Money(common::iso_money::money_to_proto(money)),
            Self::Temporal(text) => Kind::Temporal(text.clone()),
            Self::Link { id, version } => Kind::Link(LinkValue {
                id: *id,
                version: *version,
            }),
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
                .map(|value| value.map(|id| Self::Link { id, version: None })),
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
    fn same_value_compares_values_not_their_spelling() {
        assert!(Cell::Decimal(Decimal::new(1250, 2)).same_value(&Cell::Decimal(Decimal::new(125, 1))));
        assert!(Cell::Text(String::new()).same_value(&Cell::Empty));
        assert!(Cell::Link { id: 7, version: None }.same_value(&Cell::Link { id: 7, version: Some(2) }));
        assert!(!Cell::Integer(7).same_value(&Cell::Link { id: 7, version: None }));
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
        assert_eq!(
            request(Kind::Link(LinkValue {
                id: 7,
                version: Some(2)
            }))
            .unwrap(),
            Cell::Link {
                id: 7,
                version: Some(2)
            }
        );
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
        for (id, version) in [(0, None), (1, Some(0))] {
            assert!(request(Kind::Link(LinkValue { id, version })).is_err());
        }
    }

    #[test]
    fn imported_text_keeps_what_its_resolvers_read() {
        let link = FieldType::Link("customers".into());
        let import = |raw, field_type: &FieldType, text_input| {
            Cell::parse_import(raw, field_type, None, "Column", text_input).unwrap()
        };
        assert_eq!(import("KUPE SRO", &link, false), Cell::Text("KUPE SRO".into()));
        assert_eq!(import("12", &link, false), Cell::Link { id: 12, version: None });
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
            Cell::Link { id: 3, version: None }.script_value(Some(&FieldType::Link("customers".into()))).unwrap(),
            ScriptValue::Text(text) if text == "3"
        ));
        assert!(matches!(
            Cell::Text(String::new()).script_value(Some(&FieldType::Text)).unwrap(),
            ScriptValue::Empty
        ));
    }
}
