use std::mem::discriminant;

use rust_decimal::Decimal;
use tonic::Status;

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::column_mapping::TableColumnMapping;
use crate::column_types::money::column_money;
use crate::column_types::temporal::is_temporal_sql_type;
use crate::steel::builtins::functions::ScriptValue;

/// Who supplies the values of script-computed columns on a write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ComputedValues {
    /// The writer computed them, as the desktop app does; the server checks each one.
    Supplied,
    /// A server-side writer (the eshop exchange) has no script runtime of its
    /// own. The server stores what the scripts compute for any value left out;
    /// a value that is sent is still checked.
    Server,
}

/// A script result as the value of a column of `sql_type`.
pub(super) fn request_value(sql_type: &str, value: ScriptValue) -> Result<Cell, Status> {
    let invalid = |value: &ScriptValue| {
        crate::error::internal(format!(
            "Script result {value:?} does not fit a {sql_type} column"
        ))
    };
    let integer = |value: &Decimal| {
        value
            .is_integer()
            .then(|| i64::try_from(*value).ok())
            .flatten()
    };
    Ok(match (sql_type, value) {
        (_, ScriptValue::Empty) => Cell::Empty,
        ("BOOLEAN", ScriptValue::Boolean(value)) => Cell::Boolean(value),
        ("INTEGER", ScriptValue::Decimal(value)) => integer(&value)
            .filter(|value| i32::try_from(*value).is_ok())
            .map(Cell::Integer)
            .ok_or_else(|| invalid(&ScriptValue::Decimal(value)))?,
        ("BIGINT", ScriptValue::Decimal(value)) => integer(&value)
            .map(Cell::Integer)
            .ok_or_else(|| invalid(&ScriptValue::Decimal(value)))?,
        (sql_type, ScriptValue::Decimal(value)) if sql_type.starts_with("NUMERIC") => {
            Cell::Decimal(value)
        }
        (sql_type, ScriptValue::Money(money)) if sql_type.starts_with("NUMERIC") => {
            Cell::Money(money)
        }
        (sql_type, ScriptValue::Text(text)) if is_temporal_sql_type(sql_type) => {
            Cell::Temporal(text)
        }
        // A text column keeps a number or a boolean as the text it reads as.
        ("TEXT", ScriptValue::Text(text)) => Cell::Text(text),
        ("TEXT", ScriptValue::Decimal(value)) => {
            Cell::Text(common::decimal::format_decimal(&value))
        }
        ("TEXT", ScriptValue::Boolean(value)) => Cell::Text(value.to_string()),
        (_, value) => return Err(invalid(&value)),
    })
}

#[derive(Clone, Copy)]
pub(super) enum ComparedValueSource {
    Request,
    StoredRow,
}

/// Whether a column's value equals what its script computed. `computed` comes
/// from [`request_value`], so it fits the column; `value` may not.
pub(super) fn values_match(
    value: &Cell,
    computed: &Cell,
    mapping: &TableColumnMapping,
    source: ComparedValueSource,
) -> Result<bool, Status> {
    if value.is_empty() || computed.is_empty() {
        return Ok(value.is_empty() && computed.is_empty());
    }
    if mapping.field_type.is_money() {
        let value = column_money(value, mapping).map_err(|status| match source {
            ComparedValueSource::Request => status,
            ComparedValueSource::StoredRow => crate::error::internal(status.message()),
        })?;
        return Ok(value == column_money(computed, mapping)?);
    }
    match (value, computed) {
        // A link and the integer a script computed for it are the same row id.
        (Cell::Integer(_) | Cell::Link { .. }, Cell::Integer(_) | Cell::Link { .. }) => {
            Ok(value.link_id() == computed.link_id())
        }
        (value, computed) if discriminant(value) == discriminant(computed) => Ok(value == computed),
        _ => Err(invalid_value(source, mapping, value)),
    }
}

fn invalid_value(source: ComparedValueSource, mapping: &TableColumnMapping, value: &Cell) -> Status {
    let message = crate::i18n::text_args(
        "server-detail-b437750f0f4e",
        &[
            ("v0", format!("{}", mapping.field_type)),
            ("v1", format!("{}", mapping.display_name)),
            ("v2", format!("{}", value)),
        ],
    );
    match source {
        ComparedValueSource::Request => Status::invalid_argument(message),
        ComparedValueSource::StoredRow => crate::error::internal(message),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::field_type::FieldType;

    fn mapping(field_type: FieldType) -> TableColumnMapping {
        TableColumnMapping {
            id: 1,
            ordinal: 1,
            physical_name: "1".to_string(),
            display_name: "computed".to_string(),
            field_type,
            rounding: common::money::MoneyRounding::None,
            currency: None,
            generated_from_physical_column: None,
            generated_role: None,
        }
    }

    fn decimal(value: &str) -> Decimal {
        common::decimal::parse_decimal_exact(value).unwrap()
    }

    fn eur(value: &str) -> Cell {
        Cell::Money(common::iso_money::money_from_strings("EUR", value).unwrap())
    }

    fn matches(value: Cell, computed: Cell, mapping: &TableColumnMapping) -> Result<bool, Status> {
        values_match(&value, &computed, mapping, ComparedValueSource::Request)
    }

    /// A computed integer reaches the SQL binder unchanged at every boundary
    /// of its column type.
    #[test]
    fn computed_integers_fit_their_column_width() {
        for expected in [i32::MIN, -1, 0, 1, i32::MAX] {
            assert_eq!(
                request_value("INTEGER", ScriptValue::Decimal(expected.into())).unwrap(),
                Cell::Integer(expected.into())
            );
        }
        for expected in [i64::MIN, -9_007_199_254_740_993, 9_007_199_254_740_993, i64::MAX] {
            assert_eq!(
                request_value("BIGINT", ScriptValue::Decimal(expected.into())).unwrap(),
                Cell::Integer(expected)
            );
        }
        assert!(request_value("INTEGER", ScriptValue::Decimal(decimal("2147483648"))).is_err());
        assert!(request_value("BIGINT", ScriptValue::Decimal(decimal("9223372036854775808"))).is_err());
        assert!(request_value("INTEGER", ScriptValue::Decimal(decimal("1.5"))).is_err());
        assert!(request_value("BOOLEAN", ScriptValue::Text("true".into())).is_err());
    }

    #[test]
    fn decimals_compare_by_exact_numeric_value() {
        let mapping = mapping(FieldType::Numeric);
        assert!(matches(Cell::Decimal(decimal("76.50")), Cell::Decimal(decimal("76.5")), &mapping).unwrap());
        assert!(!matches(Cell::Decimal(decimal("76.51")), Cell::Decimal(decimal("76.5")), &mapping).unwrap());
    }

    #[test]
    fn values_of_the_wrong_kind_never_match() {
        let mapping = mapping(FieldType::Numeric);
        assert_eq!(
            matches(Cell::Text("1".into()), Cell::Decimal(Decimal::ONE), &mapping)
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
        assert_eq!(
            values_match(
                &Cell::Text("not stored numeric data".into()),
                &Cell::Decimal(Decimal::ONE),
                &mapping,
                ComparedValueSource::StoredRow,
            )
            .unwrap_err()
            .code(),
            tonic::Code::Internal
        );
    }

    #[test]
    fn money_compares_after_the_configured_currency_rounding() {
        let mut mapping = mapping(FieldType::Money);
        mapping.currency = Some("EUR".to_string());
        mapping.rounding = common::money::MoneyRounding::HalfUp;

        assert!(matches(eur("12.345"), eur("12.349"), &mapping).unwrap());
        assert!(!matches(eur("12.344"), eur("12.345"), &mapping).unwrap());

        mapping.rounding = common::money::MoneyRounding::None;
        assert!(!matches(eur("12.345"), eur("12.349"), &mapping).unwrap());

        let usd = Cell::Money(common::iso_money::money_from_strings("USD", "1").unwrap());
        assert_eq!(
            matches(usd, eur("1"), &mapping).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }

    #[test]
    fn boolean_text_link_and_empty_values_have_unambiguous_equality() {
        let boolean = mapping(FieldType::Boolean);
        assert!(matches(Cell::Boolean(true), Cell::Boolean(true), &boolean).unwrap());
        assert!(!matches(Cell::Boolean(true), Cell::Boolean(false), &boolean).unwrap());

        let text = mapping(FieldType::Text);
        assert!(matches(Cell::Text("invoice".into()), Cell::Text("invoice".into()), &text).unwrap());
        assert!(!matches(Cell::Text("Invoice".into()), Cell::Text("invoice".into()), &text).unwrap());
        assert!(matches(Cell::Empty, Cell::Text(String::new()), &text).unwrap());
        assert!(!matches(Cell::Empty, Cell::Decimal(Decimal::ZERO), &text).unwrap());

        let link = mapping(FieldType::Link("rows".into()));
        let stored = Cell::Link {
            id: 7,
            version: Some(2),
        };
        assert!(matches(stored.clone(), Cell::Integer(7), &link).unwrap());
        assert!(!matches(stored, Cell::Integer(8), &link).unwrap());
    }
}

#[cfg(test)]
mod server_computed_tests {
    use std::collections::HashMap;

    use common::proto::komp_ac::{
        table_definition::{ColumnDefinition, PostTableDefinitionRequest},
        table_script::PostTableScriptRequest,
        tables_data::{GetTableDataRequest, PostTableDataRequest, PutTableDataRequest},
    };
    use common::proto::komp_ac::common::{CellValue as Value, cell_value::Kind};

    fn integer(value: i64) -> Value {
        Value {
            kind: Some(Kind::Integer(value)),
        }
    }

    /// The app supplies script-computed values and the server checks them; a
    /// server-side writer may leave them out and the server stores the result.
    #[sqlx::test(migrations = false)]
    async fn server_side_writers_get_computed_values_filled(pool: sqlx::PgPool) {
        crate::db::migrate(&pool).await.unwrap();
        sqlx::query("INSERT INTO schemas (name) VALUES ('computed')")
            .execute(&pool)
            .await
            .unwrap();
        let db = crate::db::DatabaseContext::uncached(pool.clone());
        crate::table_definition::post_table_definition(
            &db,
            PostTableDefinitionRequest {
                profile_name: "computed".into(),
                table_name: "items".into(),
                columns: vec![
                    ColumnDefinition {
                        name: "quantity".into(),
                        field_type: "int".into(),
                        ..Default::default()
                    },
                    ColumnDefinition {
                        name: "double".into(),
                        field_type: "int".into(),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let table: i64 =
            sqlx::query_scalar("SELECT id FROM table_definitions WHERE table_name = 'items'")
                .fetch_one(&pool)
                .await
                .unwrap();
        crate::table_script::post_table_script(
            &pool,
            PostTableScriptRequest {
                table_definition_id: table,
                target_column: "double".into(),
                description: String::new(),
                script: r#"(* (steel_get_column "items" "quantity") 2)"#.into(),
            },
        )
        .await
        .unwrap();
        let (indexer, _indexed) = tokio::sync::mpsc::channel(64);
        let request = |data: HashMap<String, Value>| PostTableDataRequest {
            profile_name: "computed".into(),
            table_name: "items".into(),
            data,
        };
        let read = |id: i64| {
            crate::tables_data::operations::get_table_data(
                &db,
                GetTableDataRequest {
                    profile_name: "computed".into(),
                    table_name: "items".into(),
                    id,
                },
            )
        };

        // The app's path still requires the value.
        let missing = super::super::post_table_data(
            &pool,
            request(HashMap::from([("quantity".into(), integer(3))])),
            &indexer,
        )
        .await;
        assert_eq!(missing.unwrap_err().code(), tonic::Code::InvalidArgument);

        // A server-side writer gets it computed, and a value it does send is checked.
        let actor = uuid::Uuid::new_v4();
        let id = super::super::post_table_data_server_computed(
            &pool,
            request(HashMap::from([("quantity".into(), integer(3))])),
            actor,
            uuid::Uuid::new_v4(),
            &indexer,
        )
        .await
        .unwrap()
        .inserted_id;
        let row = read(id).await.unwrap();
        assert_eq!(row.data["double"], "6");
        let wrong = super::super::post_table_data_server_computed(
            &pool,
            request(HashMap::from([
                ("quantity".into(), integer(3)),
                ("double".into(), integer(7)),
            ])),
            actor,
            uuid::Uuid::new_v4(),
            &indexer,
        )
        .await;
        // A sent value that differs from the script's result is a mismatch.
        assert_eq!(wrong.unwrap_err().code(), tonic::Code::FailedPrecondition);

        // Changing an input: the app must resend the result, the server refreshes it.
        let revision: i64 = row.data["row_revision"].parse().unwrap();
        let update = |revision: i64| PutTableDataRequest {
            profile_name: "computed".into(),
            table_name: "items".into(),
            id,
            expected_revision: revision,
            data: HashMap::from([("quantity".into(), integer(5))]),
        };
        assert!(
            super::super::put_table_data_for_actor_timezone(
                &pool,
                update(revision),
                actor,
                &indexer,
                "UTC",
                None
            )
            .await
            .is_err()
        );
        super::super::put_table_data_server_computed(
            &pool,
            update(revision),
            actor,
            &indexer,
            false,
            Vec::new(),
        )
        .await
        .unwrap();
        assert_eq!(read(id).await.unwrap().data["double"], "10");
    }
}
