use std::mem::discriminant;

use tonic::Status;

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::column_mapping::TableColumnMapping;
use crate::column_types::money::column_money;
use crate::column_types::storage::Storage;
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
    /// A value the row's scripts read has changed elsewhere. Only results that
    /// come out different are stored.
    Refreshed,
}

/// A script result as the value of a column of `storage`, by the rule
/// clients preview it with: see [`ScriptValue::column_value`].
pub(crate) fn request_value(
    storage: Storage,
    mapping: &TableColumnMapping,
    currency: Option<&str>,
    value: ScriptValue,
) -> Result<Cell, Status> {
    if mapping.row_currency.is_row_money() && currency.is_none()
        && let ScriptValue::Money(money) = &value
    {
        if money.amount().is_zero() {
            return Ok(Cell::Empty);
        }
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-d733797fcba2"));
    }
    let value = value
        .column_value(storage.cell_kind(), &mapping.field_type, currency)
        .map_err(crate::error::internal)?;
    Cell::from_request(value, &mapping.display_name)
}

#[derive(Clone, Copy)]
pub(crate) enum ComparedValueSource {
    Request,
    StoredRow,
}

/// Whether a column's value equals what its script computed. `computed` comes
/// from [`request_value`], so it fits the column; `value` may not.
pub(crate) fn values_match(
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
        // A script computes a link's row, never the version the writer accepts.
        (Cell::Link { id, .. }, Cell::Link { id: computed, .. }) => Ok(id == computed),
        (value, computed) if discriminant(value) == discriminant(computed) => Ok(value == computed),
        _ => Err(invalid_value(source, mapping, value)),
    }
}

fn invalid_value(source: ComparedValueSource, mapping: &TableColumnMapping, value: &Cell) -> Status {
    let key = "server-detail-b437750f0f4e";
    let args = [
        ("v0", format!("{}", mapping.field_type)),
        ("v1", format!("{}", mapping.display_name)),
        ("v2", format!("{}", value)),
    ];
    match source {
        ComparedValueSource::Request => crate::i18n::status_args(tonic::Code::InvalidArgument, key, &args),
        ComparedValueSource::StoredRow => crate::error::internal(crate::i18n::text_args(key, &args)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::field_type::FieldType;
    use rust_decimal::Decimal;

    fn mapping(field_type: FieldType) -> TableColumnMapping {
        TableColumnMapping {
            id: 1,
            ordinal: 1,
            physical_name: "1".to_string(),
            display_name: "computed".to_string(),
            field_type,
            rounding: common::money::MoneyRounding::None,
            currency: None,
            row_currency: Default::default(),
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

    fn computed(field_type: FieldType, value: ScriptValue) -> Result<Cell, Status> {
        let storage = Storage::of(&field_type).unwrap();
        request_value(storage, &mapping(field_type), None, value)
    }

    #[test]
    fn import_calculated_values_still_check_supplied_empty_and_wrong_values() {
        let mut mapping = mapping(FieldType::Money);
        mapping.currency = Some("EUR".to_string());
        assert!(!matches(Cell::Empty, eur("20.00"), &mapping).unwrap());
        assert!(!matches(eur("19.00"), eur("20.00"), &mapping).unwrap());
        assert!(matches(eur("20.0"), eur("20.00"), &mapping).unwrap());
    }

    /// A computed integer reaches the SQL binder unchanged at every boundary
    /// of its column type.
    #[test]
    fn computed_integers_fit_their_column_width() {
        for expected in [i32::MIN, -1, 0, 1, i32::MAX] {
            assert_eq!(
                computed(FieldType::Int, ScriptValue::Decimal(expected.into())).unwrap(),
                Cell::Integer(expected.into())
            );
        }
        let link = || FieldType::Link("customers".into());
        for id in [9_007_199_254_740_993, i64::MAX] {
            assert_eq!(
                computed(link(), ScriptValue::Decimal(id.into())).unwrap(),
                Cell::Link { id, version: None }
            );
        }
        assert!(computed(FieldType::Int, ScriptValue::Decimal(decimal("2147483648"))).is_err());
        assert!(computed(link(), ScriptValue::Decimal(decimal("9223372036854775808"))).is_err());
        assert!(computed(FieldType::Int, ScriptValue::Decimal(decimal("1.5"))).is_err());
        assert!(computed(FieldType::Boolean, ScriptValue::Text("true".into())).is_err());
    }

    /// A script reads a link as its row id's text, and can write it to
    /// another link column.
    #[test]
    fn a_link_read_by_a_script_is_a_link_again() {
        let link = || FieldType::Link("customers".into());
        let read = Cell::Link { id: 7, version: Some(2) }.script_value(Some(&link())).unwrap();
        assert_eq!(computed(link(), read).unwrap(), Cell::Link { id: 7, version: None });
        assert!(computed(link(), ScriptValue::Text("KUPE SRO".into())).is_err());
        assert!(computed(link(), ScriptValue::Boolean(true)).is_err());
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
        let computed = |id| Cell::Link { id, version: None };
        assert!(matches(stored.clone(), computed(7), &link).unwrap());
        assert!(!matches(stored.clone(), computed(8), &link).unwrap());
        assert!(matches(stored, Cell::Integer(7), &link).is_err());
    }
}

#[cfg(test)]
mod server_computed_tests {
    use std::collections::HashMap;

    use common::proto::kompress::{
        table_definition::{ColumnDefinition, PostTableDefinitionRequest},
        table_script::PostTableScriptRequest,
        tables_data::{GetTableDataRequest, PostTableDataRequest, PutTableDataRequest},
    };
    use common::proto::kompress::common::{CellValue, CellWrite, cell_value::Kind};

    fn integer(value: i64) -> CellWrite {
        CellValue { kind: Some(Kind::Integer(value)) }.into()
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
                        required: true,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let table: i64 =
            sqlx::query_scalar("SELECT id FROM active_table_definitions WHERE table_name = 'items'")
                .fetch_one(&pool)
                .await
                .unwrap();
        crate::table_script::post_table_script(
            &pool,
            PostTableScriptRequest {
                table_definition_id: table,
                target_column: "double".into(),
                description: String::new(),
                script: r#"(decimal-mul (steel_get_column "quantity") 2)"#.into(),
                enforcement: Default::default(),
                display_equation: String::new(),
            },
        )
        .await
        .unwrap();
        let (indexer, _indexed) = tokio::sync::mpsc::channel(64);
        let request = |data: HashMap<String, CellWrite>| PostTableDataRequest {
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

        // Required derived outputs report their missing inputs before
        // evaluating or comparing the assertion, on insert as on update.
        let missing_input = super::super::post_table_data(
            &pool, request(HashMap::from([("double".into(), integer(6))])), &indexer,
        ).await.unwrap_err();
        assert_eq!(missing_input.code(), tonic::Code::InvalidArgument);
        assert_eq!(common::grpc_error::import_row_problem(&missing_input).unwrap().column, "quantity");

        // The app's path still requires the value.
        let missing = super::super::post_table_data(
            &pool,
            request(HashMap::from([("quantity".into(), integer(3))])),
            &indexer,
        )
        .await;
        assert_eq!(missing.unwrap_err().code(), tonic::Code::InvalidArgument);

        for (assertion, code) in [
            (integer(7), tonic::Code::FailedPrecondition),
            (CellWrite::automatic(), tonic::Code::InvalidArgument),
            (CellWrite::manual(CellValue { kind: Some(Kind::Integer(6)) }), tonic::Code::InvalidArgument),
        ] {
            let result = super::super::post_table_data(
                &pool,
                request(HashMap::from([("quantity".into(), integer(3)), ("double".into(), assertion)])),
                &indexer,
            ).await;
            assert_eq!(result.unwrap_err().code(), code);
        }

        // A server-side writer gets it computed, and a value it does send is checked.
        let actor = uuid::Uuid::new_v4();
        let id = super::super::post_table_data_server_computed(
            &pool,
            request(HashMap::from([("quantity".into(), integer(3))])),
            actor,
            uuid::Uuid::new_v4(),
            &indexer,
            None,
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
            None,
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
        let mut stale = update(revision);
        stale.data.insert("double".into(), integer(6));
        let mismatch = super::super::put_table_data_for_actor_timezone(
            &pool, stale, actor, &indexer, "UTC", None,
        ).await.unwrap_err();
        assert_eq!(mismatch.code(), tonic::Code::FailedPrecondition);
        assert_eq!(read(id).await.unwrap().data["quantity"], "3");
        super::super::put_table_data_server_computed(
            &pool,
            update(revision),
            actor,
            &indexer,
            false,
            Vec::new(),
            None,
        )
        .await
        .unwrap();
        assert_eq!(read(id).await.unwrap().data["double"], "10");
    }
}
