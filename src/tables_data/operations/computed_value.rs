use tonic::Status;

use common::field_type::FieldType;
use crate::catalog::shared::column_mapping::TableColumnMapping;
use crate::column_types::money::{money_from_decimal, parse_decimal_exact, round_money};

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

/// A script result as the request value the insert/update code expects for
/// the column's SQL type.
pub(super) fn request_value(sql_type: &str, value: &str) -> Result<prost_types::Value, Status> {
    use prost_types::value::Kind;
    let invalid = || {
        crate::error::internal(format!(
            "Script result '{value}' does not fit a {sql_type} column"
        ))
    };
    let kind = if value.is_empty() {
        Kind::NullValue(0)
    } else {
        match sql_type {
            "BOOLEAN" => Kind::BoolValue(match value {
                "true" | "#true" => true,
                "false" | "#false" => false,
                _ => return Err(invalid()),
            }),
            "INTEGER" => Kind::NumberValue(f64::from(value.parse::<i32>().map_err(|_| invalid())?)),
            // A string keeps every i64 exact; a NumberValue is an f64 and would not.
            "BIGINT" => Kind::StringValue(value.parse::<i64>().map_err(|_| invalid())?.to_string()),
            _ => Kind::StringValue(value.to_string()),
        }
    };
    Ok(prost_types::Value { kind: Some(kind) })
}

#[derive(Clone, Copy)]
pub(super) enum ComparedValueSource {
    Request,
    StoredRow,
}

pub(super) fn values_match(
    value: &str,
    computed: &str,
    sql_type: &str,
    mapping: &TableColumnMapping,
    source: ComparedValueSource,
) -> Result<bool, Status> {
    if value.is_empty() || computed.is_empty() {
        return Ok(value == computed);
    }

    let sql_type = sql_type
        .split_once('(')
        .map(|(name, _)| name)
        .unwrap_or(sql_type)
        .trim()
        .to_ascii_uppercase();

    match sql_type.as_str() {
        "NUMERIC" => {
            let value = parse_decimal_exact(value)
                .map_err(|_| invalid_value(source, mapping, "numeric", value))?;
            let computed = parse_decimal_exact(computed)
                .map_err(|_| invalid_computed(mapping, "numeric", computed))?;

            if mapping.field_type.is_money() {
                let currency = mapping.currency.as_deref().ok_or_else(|| {
                    crate::error::internal(format!(
                        "MONEY column '{}' is missing its currency",
                        mapping.display_name
                    ))
                })?;
                let rounding = mapping.rounding;
                let value = money_from_decimal(value, currency).map_err(crate::error::internal)?;
                let computed =
                    money_from_decimal(computed, currency).map_err(crate::error::internal)?;
                Ok(round_money(value, rounding) == round_money(computed, rounding))
            } else {
                Ok(value == computed)
            }
        }
        "INTEGER" => {
            let value = value
                .parse::<i32>()
                .map_err(|_| invalid_value(source, mapping, "integer", value))?;
            let computed = computed
                .parse::<i32>()
                .map_err(|_| invalid_computed(mapping, "integer", computed))?;
            Ok(value == computed)
        }
        "BIGINT" => {
            let value = value
                .parse::<i64>()
                .map_err(|_| invalid_value(source, mapping, "big integer", value))?;
            let computed = computed
                .parse::<i64>()
                .map_err(|_| invalid_computed(mapping, "big integer", computed))?;
            Ok(value == computed)
        }
        "BOOLEAN" => {
            let value = value
                .parse::<bool>()
                .map_err(|_| invalid_value(source, mapping, "boolean", value))?;
            let computed = computed
                .parse::<bool>()
                .map_err(|_| invalid_computed(mapping, "boolean", computed))?;
            Ok(value == computed)
        }
        _ => Ok(value == computed),
    }
}

fn invalid_value(
    source: ComparedValueSource,
    mapping: &TableColumnMapping,
    value_type: &str,
    value: &str,
) -> Status {
    let message = crate::i18n::text_args(
        "server-detail-b437750f0f4e",
        &[
            ("v0", format!("{}", value_type)),
            ("v1", format!("{}", mapping.display_name)),
            ("v2", format!("{}", value)),
        ],
    );
    match source {
        ComparedValueSource::Request => Status::invalid_argument(message),
        ComparedValueSource::StoredRow => crate::error::internal(message),
    }
}

fn invalid_computed(mapping: &TableColumnMapping, value_type: &str, value: &str) -> Status {
    crate::error::internal(format!(
        "Script for column '{}' produced an invalid {value_type} format: {value}",
        mapping.display_name
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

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

    /// A computed integer must reach the SQL binder unchanged at every boundary
    /// of its column type, including past the 2^53 limit of a NumberValue.
    #[test]
    fn computed_integers_reach_the_binder_unchanged() {
        use super::super::integer_value::{bigint_column, integer_column};

        for expected in [i32::MIN, -1, 0, 1, i32::MAX] {
            let value = request_value("INTEGER", &expected.to_string()).unwrap();
            assert_eq!(
                integer_column(value.kind.as_ref().unwrap(), "c").unwrap(),
                expected
            );
        }
        for expected in [
            i64::MIN,
            -9_007_199_254_740_993,
            0,
            9_007_199_254_740_993,
            i64::MAX,
        ] {
            let value = request_value("BIGINT", &expected.to_string()).unwrap();
            assert_eq!(
                bigint_column(value.kind.as_ref().unwrap(), "c").unwrap(),
                expected
            );
        }
        assert!(request_value("INTEGER", "2147483648").is_err());
        assert!(request_value("BIGINT", "9223372036854775808").is_err());
    }

    #[test]
    fn decimals_compare_by_exact_numeric_value() {
        let mapping = mapping(FieldType::Numeric);
        assert!(
            values_match(
                "76.50",
                "76.5",
                "NUMERIC(10, 2)",
                &mapping,
                ComparedValueSource::Request,
            )
            .unwrap()
        );
        assert!(
            !values_match(
                "76.51",
                "76.5",
                "NUMERIC",
                &mapping,
                ComparedValueSource::Request,
            )
            .unwrap()
        );
    }

    #[test]
    fn decimals_reject_ambiguous_and_non_finite_spellings() {
        let mapping = mapping(FieldType::Numeric);
        for value in ["1e2", "+1", "NaN", " 1"] {
            assert_eq!(
                values_match(
                    value,
                    "1",
                    "NUMERIC",
                    &mapping,
                    ComparedValueSource::Request
                )
                .unwrap_err()
                .code(),
                tonic::Code::InvalidArgument
            );
            assert_eq!(
                values_match(
                    "1",
                    value,
                    "NUMERIC",
                    &mapping,
                    ComparedValueSource::Request
                )
                .unwrap_err()
                .code(),
                tonic::Code::Internal
            );
        }
    }

    #[test]
    fn integer_comparison_obeys_the_sql_width() {
        let mapping = mapping(FieldType::Int);
        assert!(
            values_match("01", "1", "INTEGER", &mapping, ComparedValueSource::Request,).unwrap()
        );
        assert_eq!(
            values_match(
                "2147483648",
                "1",
                "INTEGER",
                &mapping,
                ComparedValueSource::Request
            )
            .unwrap_err()
            .code(),
            tonic::Code::InvalidArgument
        );
        assert!(
            values_match(
                "9223372036854775807",
                "9223372036854775807",
                "BIGINT",
                &mapping,
                ComparedValueSource::Request,
            )
            .unwrap()
        );
        assert_eq!(
            values_match(
                "1",
                "2147483648",
                "INTEGER",
                &mapping,
                ComparedValueSource::Request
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

        assert!(
            values_match(
                "12.345",
                "12.349",
                "NUMERIC",
                &mapping,
                ComparedValueSource::Request,
            )
            .unwrap()
        );
        assert!(
            !values_match(
                "12.344",
                "12.345",
                "NUMERIC",
                &mapping,
                ComparedValueSource::Request,
            )
            .unwrap()
        );

        mapping.rounding = common::money::MoneyRounding::None;
        assert!(
            !values_match(
                "12.345",
                "12.349",
                "NUMERIC",
                &mapping,
                ComparedValueSource::Request,
            )
            .unwrap()
        );
    }

    #[test]
    fn boolean_text_and_empty_values_have_unambiguous_equality() {
        let boolean = mapping(FieldType::Boolean);
        assert!(
            values_match(
                "true",
                "true",
                "BOOLEAN",
                &boolean,
                ComparedValueSource::Request,
            )
            .unwrap()
        );
        assert!(
            !values_match(
                "true",
                "false",
                "BOOLEAN",
                &boolean,
                ComparedValueSource::Request,
            )
            .unwrap()
        );
        assert_eq!(
            values_match(
                "yes",
                "true",
                "BOOLEAN",
                &boolean,
                ComparedValueSource::Request
            )
            .unwrap_err()
            .code(),
            tonic::Code::InvalidArgument
        );

        let text = mapping(FieldType::Text);
        assert!(
            values_match(
                "invoice",
                "invoice",
                "TEXT",
                &text,
                ComparedValueSource::Request,
            )
            .unwrap()
        );
        assert!(
            !values_match(
                "Invoice",
                "invoice",
                "TEXT",
                &text,
                ComparedValueSource::Request,
            )
            .unwrap()
        );
        assert!(values_match("", "", "NUMERIC", &text, ComparedValueSource::Request).unwrap());
        assert!(!values_match("", "0", "NUMERIC", &text, ComparedValueSource::Request).unwrap());
    }

    #[test]
    fn invalid_stored_values_are_server_errors() {
        let mapping = mapping(FieldType::Numeric);
        assert_eq!(
            values_match(
                "not stored numeric data",
                "1",
                "NUMERIC",
                &mapping,
                ComparedValueSource::StoredRow,
            )
            .unwrap_err()
            .code(),
            tonic::Code::Internal
        );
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
    use prost_types::{Value, value::Kind};

    fn number(value: f64) -> Value {
        Value {
            kind: Some(Kind::NumberValue(value)),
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
            request(HashMap::from([("quantity".into(), number(3.0))])),
            &indexer,
        )
        .await;
        assert_eq!(missing.unwrap_err().code(), tonic::Code::InvalidArgument);

        // A server-side writer gets it computed, and a value it does send is checked.
        let actor = uuid::Uuid::new_v4();
        let id = super::super::post_table_data_server_computed(
            &pool,
            request(HashMap::from([("quantity".into(), number(3.0))])),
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
                ("quantity".into(), number(3.0)),
                ("double".into(), number(7.0)),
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
            data: HashMap::from([("quantity".into(), number(5.0))]),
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
