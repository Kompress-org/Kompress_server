// src/table_definition/operations/list_column_types.rs
use common::proto::komp_ac::{
    common::Empty,
    table_definition::{
        ColumnDefinition, ColumnTypeSpelling, ListColumnTypesResponse, MoneyRounding,
        list_column_types_response::{ColumnType, column_type::GeneratedColumn},
    },
};
use sqlx::PgPool;
use tonic::{Request, Response, Status};

use crate::{
    column_types::registry::{column_type_catalog, ColumnTypeSpec, TypeSpelling},
    table_definition::models::{GeneratedAliases, expand_generated_columns},
};

/// Renders the column-type catalog. The vocabulary itself lives in
/// `column_types::column_type_catalog()`; this handler only translates it onto
/// the wire.
pub async fn list_column_types(
    _db_pool: &PgPool,
    _request: Request<Empty>,
) -> Result<Response<ListColumnTypesResponse>, Status> {
    crate::capabilities::registry().validate()?;
    let mut column_types = column_type_catalog()
        .into_iter()
        .map(column_type)
        .collect::<Result<Vec<_>, _>>()?;

    // Ordered by name so the response is stable and diffable; clients that want
    // the vocabulary grouped have `group` to do it with.
    column_types.sort_by(|left, right| left.name.cmp(&right.name));

    let currency_codes = common::money::iso_currency_codes()
        .into_iter()
        .map(str::to_string)
        .collect();

    Ok(Response::new(ListColumnTypesResponse {
        column_types,
        currency_codes,
    }))
}

fn column_type(spec: &ColumnTypeSpec) -> Result<ColumnType, Status> {
    let sql_type = spec.sql_type().map_err(|error| {
        // The catalog names a type map_field_type does not know: the two have
        // drifted, which is a bug here rather than anything the caller did.
        crate::error::internal(format!(
            "Column type '{}' has no SQL mapping: {error}",
            spec.name
        ))
    })?;

    Ok(ColumnType {
        name: spec.name.to_string(),
        sql_type,
        declarable: spec.declarable,
        compound: spec.compound,
        spelling: match spec.spelling {
            TypeSpelling::Bare => ColumnTypeSpelling::Bare,
            TypeSpelling::Link => ColumnTypeSpelling::Link,
        }
        .into(),
        requires_currency: spec.requires_currency,
        creation_only: spec.creation_only,
        allows_quantity_ledger: spec.allows_quantity_ledger,
        allows_boolean_ledger: spec.allows_boolean_ledger,
        group: spec.group.to_string(),
        generated_columns: generated_columns(spec)?,
    })
}

/// What a compound type expands into, asked of the expansion itself rather than
/// written down again here: a companion added there appears in the catalog with
/// no change to this handler, and the two cannot describe different schemas.
///
/// A compound definition row is required to be named after its own type, so the
/// names this reports are the names a table will really get.
fn generated_columns(spec: &ColumnTypeSpec) -> Result<Vec<GeneratedColumn>, Status> {
    if !spec.declarable {
        return Ok(Vec::new());
    }

    // The currency is what the declaring client chooses, so this asks with none
    // and reports which companions would have carried it.
    let definition_row = ColumnDefinition {
        name: spec.name.to_string(),
        field_type: spec.name.to_string(),
        rounding: MoneyRounding::None.into(),
        quantity_ledger: false,
        boolean_ledger: 0,
        currency: String::new(),
        required: false,
        linked_value: None,
    };
    // The default names, which is what this catalog reports: an alias is the
    // declaring client's choice, made per table rather than per type.
    let expanded = expand_generated_columns(vec![definition_row], &GeneratedAliases::default())
        .map_err(|error| {
            crate::error::internal(format!(
                "Compound type '{}' does not expand: {error}",
                spec.name
            ))
        })?;

    Ok(expanded
        .into_iter()
        .map(|expanded| expanded.definition)
        .filter(|column| spec.compound || column.field_type != spec.name)
        .map(|column| GeneratedColumn {
            inherits_currency: column_type_catalog()
                .iter()
                .find(|candidate| candidate.describes(&column.field_type))
                .is_some_and(|candidate| candidate.requires_currency),
            name: column.name,
            field_type: column.field_type,
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::list_column_types;
    use crate::column_types::registry::column_type_catalog;
    use crate::modules::accounting::schema::ACCOUNTING_TRANSFER_COLUMNS;
    use common::proto::komp_ac::{
        common::Empty,
        table_definition::{ColumnTypeSpelling, list_column_types_response::ColumnType},
    };
    use tonic::Request;

    async fn column_types() -> Vec<ColumnType> {
        // The handler never touches the pool, so a lazy, never-connected one is
        // enough to satisfy the signature it shares with its siblings.
        let db_pool = sqlx::PgPool::connect_lazy("postgres://localhost/irrelevant").unwrap();
        list_column_types(&db_pool, Request::new(Empty::default()))
            .await
            .unwrap()
            .into_inner()
            .column_types
    }

    fn find<'a>(types: &'a [ColumnType], name: &str) -> &'a ColumnType {
        let found = types.iter().find(|entry| entry.name == name);
        assert!(found.is_some(), "`{name}` is missing from the catalog");
        found.unwrap()
    }

    #[tokio::test]
    async fn reports_the_sql_mapping_of_every_simple_type() {
        let types = column_types().await;
        assert_eq!(find(&types, "text").sql_type, "TEXT");
        assert_eq!(find(&types, "account").sql_type, "BIGINT");
        assert_eq!(find(&types, "account_group").sql_type, "TEXT");
        assert_eq!(find(&types, "account_balance_side").sql_type, "TEXT");
        assert_eq!(find(&types, "account_statement_class").sql_type, "TEXT");
        assert_eq!(find(&types, "money").sql_type, "NUMERIC");
        assert_eq!(find(&types, "instant").sql_type, "TIMESTAMPTZ(0)");
        assert_eq!(find(&types, "phone_calling_code").sql_type, "INTEGER");
    }

    #[tokio::test]
    async fn account_is_a_creation_only_public_column() {
        let types = column_types().await;
        let account = find(&types, "account");

        assert!(account.declarable);
        assert!(account.creation_only);
        assert!(!account.compound);
        assert!(!account.requires_currency);
        assert_eq!(account.generated_columns.len(), 1);
        assert_eq!(account.generated_columns[0].name, "Account currency");
        assert_eq!(account.generated_columns[0].field_type, "account_currency");
    }

    /// Only link takes an argument; every other type is spelled by its own name.
    #[tokio::test]
    async fn only_link_takes_an_argument() {
        for entry in column_types().await {
            let expected = match entry.name.as_str() {
                "link" => ColumnTypeSpelling::Link,
                _ => ColumnTypeSpelling::Bare,
            };
            assert_eq!(entry.spelling(), expected, "`{}`", entry.name);
        }
    }

    #[tokio::test]
    async fn compound_types_are_creation_only_and_have_no_sql_type() {
        let types = column_types().await;
        for name in ["accounting", "accounting_transfer"] {
            let entry = find(&types, name);
            assert!(entry.compound, "`{name}` should be compound");
            assert!(entry.creation_only, "`{name}` should be creation-only");
            assert!(
                entry.sql_type.is_empty(),
                "`{name}` should have no SQL type of its own"
            );
            assert!(entry.declarable, "`{name}` is chosen by a client");
        }

        // ACCOUNTING keeps its DEBIT and CREDIT companions in one currency;
        // ACCOUNTING_TRANSFER carries none of its own.
        assert!(find(&types, "accounting").requires_currency);
        assert!(!find(&types, "accounting_transfer").requires_currency);
    }

    #[tokio::test]
    async fn generated_companions_are_listed_but_not_declarable() {
        let types = column_types().await;
        for name in [
            "phone_extension",
            "phone_country",
            "iban_bban",
            "accounting_transfer_source_period",
            "accounting_transfer_target_currency",
        ] {
            let entry = find(&types, name);
            assert!(!entry.declarable, "`{name}` must not be offered to a client");
            assert!(
                !entry.sql_type.is_empty(),
                "`{name}` still needs its SQL mapping, for describing existing columns"
            );
        }
    }

    /// A compound type says what it expands into, so a client can show the
    /// columns a table will really get before the table exists.
    #[tokio::test]
    async fn a_compound_type_names_the_columns_it_generates() {
        let types = column_types().await;

        let accounting = find(&types, "accounting")
            .generated_columns
            .iter()
            .map(|column| {
                (
                    column.name.as_str(),
                    column.field_type.as_str(),
                    column.inherits_currency,
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            accounting,
            vec![
                ("name", "text", false),
                ("tax_point_date", "date", false),
                // DEBIT and CREDIT are kept in the currency of the definition
                // row, which is the only reason ACCOUNTING declares one.
                ("debit", "money", true),
                ("credit", "money", true),
                ("account", "link(ledger_accounts)", false),
            ]
        );

        assert_eq!(
            find(&types, "accounting_transfer")
                .generated_columns
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
            ACCOUNTING_TRANSFER_COLUMNS
        );
    }

    /// Companion names use the type as their default prefix; clients substitute
    /// the declared column name when presenting PHONE and IBAN companions.
    #[tokio::test]
    async fn generated_types_report_their_companion_columns() {
        for entry in column_types().await {
            assert_eq!(
                !entry.generated_columns.is_empty(),
                entry.compound || matches!(entry.name.as_str(), "account" | "phone" | "iban"),
                "`{}` reports the companions its declaration generates",
                entry.name
            );
        }
    }

    /// Every generated column's own type is one this same response explains, so
    /// a client can render it without a table of its own.
    #[tokio::test]
    async fn every_generated_column_has_a_catalogued_type() {
        let types = column_types().await;
        for entry in &types {
            for generated in &entry.generated_columns {
                assert!(
                    column_type_catalog()
                        .iter()
                        .any(|known| known.describes(&generated.field_type)),
                    "`{}` generates `{}`, whose type `{}` is not catalogued",
                    entry.name,
                    generated.name,
                    generated.field_type
                );
            }
        }
    }

    #[tokio::test]
    async fn currency_is_required_by_exactly_the_money_carrying_types() {
        let carrying = column_types()
            .await
            .into_iter()
            .filter(|entry| entry.requires_currency)
            .map(|entry| entry.name)
            .collect::<Vec<_>>();

        assert_eq!(carrying, ["accounting", "money"]);
    }

    #[tokio::test]
    async fn the_temporal_and_gtin_families_are_grouped() {
        let types = column_types().await;
        let grouped = |group: &str| {
            types
                .iter()
                .filter(|entry| entry.group == group)
                .map(|entry| entry.name.clone())
                .collect::<Vec<_>>()
        };

        assert_eq!(
            grouped("temporal"),
            ["date", "instant", "raw_datetime", "time"]
        );
        assert_eq!(grouped("gtin"), ["gtin_12", "gtin_13", "gtin_14", "gtin_8"]);
    }

    #[tokio::test]
    async fn the_response_is_ordered_by_name() {
        let names = column_types()
            .await
            .into_iter()
            .map(|entry| entry.name)
            .collect::<Vec<_>>();

        let mut sorted = names.clone();
        sorted.sort();
        assert_eq!(names, sorted);
    }
}
