use std::collections::{HashMap, HashSet};
use std::ops::{Deref, DerefMut};

use common::alias::canonical_alias;
use common::field_type::FieldType;
use common::proto::kompress::common::AcceptLink;
use common::proto::kompress::table_definition::ColumnDefinition;
use sqlx::{PgConnection, Row, postgres::PgRow};
use tonic::Status;

use super::cell::{Cell, read_cast};
use super::column_mapping::TableColumnMapping;
use super::schema_qualifier::quote_identifier;
use crate::column_types::row_currency::{CurrencySources, currency_on_row, currency_select_items};

#[derive(Clone, Debug, Default)]
pub struct ColumnNames {
    physical_by_alias: HashMap<String, String>,
    alias_by_physical: HashMap<String, String>,
}

impl ColumnNames {
    pub fn from_mappings(mappings: &[TableColumnMapping]) -> Result<Self, Status> {
        let mut names = Self::default();
        for mapping in mappings {
            names.insert(&mapping.display_name, &mapping.physical_name)?;
        }
        Ok(names)
    }

    pub fn insert(&mut self, alias: &str, physical: &str) -> Result<(), Status> {
        let key = canonical_alias(alias);
        if self
            .physical_by_alias
            .get(&key)
            .is_some_and(|existing| existing != physical)
        {
            return Err(crate::error::internal(
                "Stored column aliases are ambiguous",
            ));
        }
        self.physical_by_alias.insert(key, physical.to_string());
        self.alias_by_physical
            .insert(physical.to_string(), alias.to_string());
        Ok(())
    }

    pub fn physical(&self, alias: &str) -> Result<&str, Status> {
        self.physical_by_alias
            .get(&canonical_alias(alias))
            .map(String::as_str)
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-9d4241e07afd",
                    &[("v0", format!("{}", alias))],
                )
            })
    }

    pub fn alias(&self, physical: &str) -> Result<&str, Status> {
        self.alias_by_physical
            .get(physical)
            .map(String::as_str)
            .ok_or_else(|| crate::error::internal("Column has no public alias mapping"))
    }
}

#[derive(Clone, Debug)]
pub struct PhysicalRow<T>(HashMap<String, T>);

impl<T> PhysicalRow<T> {
    pub fn from_public(
        data: HashMap<String, T>,
        names: &ColumnNames,
        system_columns: &[&str],
    ) -> Result<Self, Status> {
        let mut names = names.clone();
        for name in system_columns {
            names.insert(name, name)?;
        }
        let mut physical = HashMap::with_capacity(data.len());
        for (name, value) in data {
            let resolved = names.physical(&name)?;
            if physical.insert(resolved.to_string(), value).is_some() {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-400afd157ef5",
                    &[("v0", format!("{}", name))],
                ));
            }
        }
        Ok(Self(physical))
    }

    /// Unchecked construction: callers must supply only physical column keys.
    /// Public request maps must go through `from_public` instead.
    pub(crate) fn from_storage(data: HashMap<String, T>) -> Self {
        Self(data)
    }

    pub fn into_inner(self) -> HashMap<String, T> {
        self.0
    }
}

impl PhysicalRow<Cell> {
    /// Marks the links of a row under preview whose reviewed values its save
    /// would accept. Each has to name the record the row already points to, so
    /// a preview never mixes one record's id with the revision of another.
    pub(crate) fn accept_links(
        &mut self,
        links: HashMap<String, AcceptLink>,
        names: &ColumnNames,
    ) -> Result<(), Status> {
        for (physical, link) in PhysicalRow::from_public(links, names, &[])?.into_inner() {
            let column = names.alias(&physical)?;
            let accepted = Cell::link(link.id, Some(link.reviewed_revision), column)?;
            let Some(cell) = self.get_mut(&physical).filter(|cell| cell.link_id() == Some(link.id)) else {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-cell-invalid-link",
                    &[("v0", column.to_string())],
                ));
            };
            *cell = accepted;
        }
        Ok(())
    }
}

impl<T> Deref for PhysicalRow<T> {
    type Target = HashMap<String, T>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// Unchecked mutable access: callers must preserve physical column keys.
/// This is also invoked implicitly by map mutations such as `insert` and `extend`,
/// and by coercion to `&mut HashMap`; auditing only explicit `deref_mut` calls
/// does not cover its uses. The wrapper does not validate inserted keys.
impl<T> DerefMut for PhysicalRow<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

pub(crate) async fn stored_row_select(
    connection: &mut PgConnection,
    table_definition_id: i64,
    required_columns: &HashSet<String>,
    logical_types: &HashMap<String, FieldType>,
    column_mappings: &[TableColumnMapping],
    qualifier: &str,
) -> Result<String, Status> {
    let columns_clause = required_columns
        .iter()
        .map(|name| {
            let quoted = quote_identifier(name);
            let cast = logical_types.get(name).map_or("", read_cast);
            format!("{quoted}{cast} AS {quoted}")
        })
        .collect::<Vec<_>>()
        .join(", ");

    let sources = CurrencySources::load(connection, table_definition_id, column_mappings).await?;
    let required_currencies = currency_select_items(
        column_mappings
            .iter()
            .filter(|mapping| required_columns.contains(&mapping.physical_name)),
        qualifier,
        &sources,
    )?
    .into_iter()
    .map(|item| format!(", {item}"))
    .collect::<String>();
    Ok(format!("{columns_clause}{required_currencies}"))
}

pub(crate) fn read_stored_row(
    current_row: &PgRow,
    required_columns: &HashSet<String>,
    logical_types: &HashMap<String, FieldType>,
    column_mappings: &[TableColumnMapping],
) -> Result<PhysicalRow<Cell>, Status> {
    let mut current_row_data = PhysicalRow::from_storage(HashMap::new());
    for col_name in required_columns {
        let read_error = |error| {
            crate::error::internal(format!("Failed to read current '{col_name}': {error}"))
        };
        let value = match (col_name.as_str(), logical_types.get(col_name)) {
            (_, Some(field_type)) => {
                let currency = match column_mappings
                    .iter()
                    .find(|mapping| mapping.physical_name == *col_name)
                {
                    Some(mapping) => currency_on_row(
                        current_row,
                        field_type,
                        mapping.currency.as_deref(),
                        &mapping.row_currency,
                    )?,
                    None => None,
                };
                Cell::read(current_row, col_name, field_type, currency.as_deref())?
            }
            ("deleted", None) => Cell::Boolean(
                current_row.try_get(col_name.as_str()).map_err(read_error)?,
            ),
            ("id" | "row_revision", None) => Cell::Integer(
                current_row.try_get(col_name.as_str()).map_err(read_error)?,
            ),
            (_, None) => {
                return Err(crate::error::internal(format!(
                    "Current row column '{col_name}' has no column type"
                )));
            }
        };
        current_row_data.insert(col_name.clone(), value);
    }
    Ok(current_row_data)
}

pub(crate) fn physical_column_definitions(
    columns: &[ColumnDefinition],
    mappings: &[TableColumnMapping],
) -> Result<Vec<ColumnDefinition>, Status> {
    columns
        .iter()
        .map(|column| {
            let mapping = mappings
                .iter()
                .find(|mapping| mapping.display_name == column.name)
                .ok_or_else(|| {
                    crate::error::internal("Column definition has no physical mapping")
                })?;
            let mut physical = column.clone();
            physical.name = mapping.physical_name.clone();
            Ok(physical)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_rows_resolve_aliases_once_and_reject_unresolved_names() {
        let mut names = ColumnNames::default();
        names.insert("AMOUNT🙂", "1").unwrap();
        names.insert("customer.link", "2").unwrap();
        let row = PhysicalRow::from_public(
            HashMap::from([("amount".to_string(), 12), ("customer.link".to_string(), 7)]),
            &names,
            &[],
        )
        .unwrap();
        assert_eq!(
            *row,
            HashMap::from([("1".to_string(), 12), ("2".to_string(), 7)])
        );
        for name in ["1", "missing", "version"] {
            assert!(
                PhysicalRow::from_public(HashMap::from([(name.to_string(), 1)]), &names, &[])
                    .is_err()
            );
        }
        assert!(PhysicalRow::from_public(row.into_inner(), &names, &[]).is_err());
    }

    #[test]
    fn a_preview_accepts_only_links_its_row_points_to() {
        let mut names = ColumnNames::default();
        names.insert("Buyer", "1").unwrap();
        names.insert("Note", "2").unwrap();
        let row = || PhysicalRow::from_storage(HashMap::from([
            ("1".to_string(), Cell::Link { id: 7, revision: None }),
            ("2".to_string(), Cell::Text("7".into())),
        ]));
        let accept = |column: &str, id, reviewed_revision| {
            let mut row = row();
            row.accept_links(HashMap::from([(column.to_string(), AcceptLink { id, reviewed_revision })]), &names)
                .map(|()| row)
        };
        assert_eq!(accept("buyer", 7, 3).unwrap()["1"], Cell::Link { id: 7, revision: Some(3) });
        for (column, id, revision) in [("Buyer", 8, 3), ("Buyer", 7, 0), ("Note", 7, 3), ("Missing", 7, 3)] {
            assert_eq!(accept(column, id, revision).unwrap_err().code(), tonic::Code::InvalidArgument, "{column}");
        }
    }

    #[test]
    fn duplicate_aliases_cannot_silently_overwrite_values() {
        let mut names = ColumnNames::default();
        names.insert("AMOUNT🙂", "1").unwrap();
        assert!(
            PhysicalRow::from_public(
                HashMap::from([("amount".to_string(), 1), ("AMOUNT🙂".to_string(), 2)]),
                &names,
                &[],
            )
            .is_err()
        );
        assert!(names.insert("amount", "2").is_err());
    }

    #[test]
    fn an_alias_that_looks_physical_is_resolved_exactly_once() {
        let mut names = ColumnNames::default();
        names.insert("amount", "1").unwrap();
        names.insert("1", "2").unwrap();
        let row = PhysicalRow::from_public(
            HashMap::from([("amount".to_string(), 12), ("1".to_string(), 7)]),
            &names,
            &[],
        )
        .unwrap();
        assert_eq!(row.get("1"), Some(&12));
        assert_eq!(row.get("2"), Some(&7));
        assert_eq!(names.alias("1").unwrap(), "amount");
    }

    #[test]
    fn renamed_aliases_keep_the_same_internal_identity() {
        let mut old = ColumnNames::default();
        old.insert("amount", "1").unwrap();
        let mut renamed = ColumnNames::default();
        renamed.insert("invoice_total", "1").unwrap();
        let before =
            PhysicalRow::from_public(HashMap::from([("amount".to_string(), 12)]), &old, &[])
                .unwrap();
        let after = PhysicalRow::from_public(
            HashMap::from([("invoice_total".to_string(), 12)]),
            &renamed,
            &[],
        )
        .unwrap();
        assert_eq!(*before, *after);
        assert_eq!(renamed.alias("1").unwrap(), "invoice_total");
        assert!(
            PhysicalRow::from_public(HashMap::from([("amount".to_string(), 12)]), &renamed, &[])
                .is_err()
        );
    }

    #[test]
    fn public_system_columns_are_explicit_and_alias_collisions_are_rejected() {
        let names = ColumnNames::default();
        let row = PhysicalRow::from_public(
            HashMap::from([("deleted".to_string(), false)]),
            &names,
            &["deleted"],
        )
        .unwrap();
        assert_eq!(row.get("deleted"), Some(&false));
        assert!(
            PhysicalRow::from_public(HashMap::from([("id".to_string(), 1)]), &names, &["deleted"])
                .is_err()
        );
        let mut conflicting = ColumnNames::default();
        conflicting.insert("deleted", "1").unwrap();
        assert!(
            PhysicalRow::<bool>::from_public(HashMap::new(), &conflicting, &["deleted"]).is_err()
        );
    }
}
