// src/table_definition/handlers/list_column_types.rs
use common::proto::komp_ac::{
    common::Empty,
    table_definition::{
        ColumnTypeSpelling, ListColumnTypesResponse, list_column_types_response::ColumnType,
    },
};
use sqlx::PgPool;
use tonic::{Request, Response, Status};

use crate::table_definition::column_types::{COLUMN_TYPE_CATALOG, ColumnTypeSpec, TypeSpelling};

/// Renders the column-type catalog. The vocabulary itself lives in
/// `column_types::COLUMN_TYPE_CATALOG`; this handler only translates it onto
/// the wire.
pub async fn list_column_types(
    _db_pool: &PgPool,
    _request: Request<Empty>,
) -> Result<Response<ListColumnTypesResponse>, Status> {
    let mut column_types = COLUMN_TYPE_CATALOG
        .iter()
        .map(column_type)
        .collect::<Result<Vec<_>, _>>()?;

    // Ordered by name so the response is stable and diffable; clients that want
    // the vocabulary grouped have `group` to do it with.
    column_types.sort_by(|left, right| left.name.cmp(&right.name));

    Ok(Response::new(ListColumnTypesResponse { column_types }))
}

fn column_type(spec: &ColumnTypeSpec) -> Result<ColumnType, Status> {
    let sql_type = spec.sql_type().map_err(|error| {
        // The catalog names a type map_field_type does not know: the two have
        // drifted, which is a bug here rather than anything the caller did.
        crate::shared::error::internal(format!(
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
            TypeSpelling::Decimal => ColumnTypeSpelling::Decimal,
            TypeSpelling::Link => ColumnTypeSpelling::Link,
        }
        .into(),
        requires_currency: spec.requires_currency,
        creation_only: spec.creation_only,
        allows_quantity_ledger: spec.allows_quantity_ledger,
        group: spec.group.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::list_column_types;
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
        assert_eq!(find(&types, "money").sql_type, "NUMERIC");
        assert_eq!(find(&types, "instant").sql_type, "TIMESTAMPTZ(0)");
        assert_eq!(find(&types, "phone_calling_code").sql_type, "INTEGER");
    }

    /// `decimal(p,s)` is parameterised, so the catalog carries the head and says
    /// so rather than omitting the type — which is what would leave a client
    /// unable to offer it at all.
    #[tokio::test]
    async fn decimal_is_offered_and_marked_parameterised() {
        let types = column_types().await;
        let decimal = find(&types, "decimal");

        assert_eq!(decimal.spelling(), ColumnTypeSpelling::Decimal);
        assert_eq!(decimal.sql_type, "NUMERIC");
        assert!(decimal.declarable);
        assert!(decimal.allows_quantity_ledger);
    }

    /// Only the two argument-taking types are spelled with arguments; every
    /// other type is spelled by its own name.
    #[tokio::test]
    async fn only_decimal_and_link_take_arguments() {
        for entry in column_types().await {
            let expected = match entry.name.as_str() {
                "decimal" => ColumnTypeSpelling::Decimal,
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
