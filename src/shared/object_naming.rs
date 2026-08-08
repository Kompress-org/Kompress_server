// src/shared/object_naming.rs
//! The names of every database object the server derives from a column.
//!
//! Two rules hold for each name built here, and both are why the names live in
//! one place instead of at the sites that need them.
//!
//! A derived name is built from the physical column name, never from the
//! alias. A database object outlives the alias a column happened to carry when
//! it was created, so a name built from the alias goes stale the moment the
//! user renames the column -- and worse, it carries the alias into constraint
//! violations, where it meets error text that has no way to know what it is
//! looking at.
//!
//! A derived name fits Postgres's identifier limit by construction. Postgres
//! truncates a longer identifier to [`MAX_IDENTIFIER_LENGTH`] bytes and only
//! emits a notice, so two names that first differ past the limit silently
//! become the same name and the second `CREATE` fails. The budget for that
//! limit is spent here, and [`MAX_TABLE_NAME_LENGTH`] is what remains for the
//! caller-supplied part.

use common::system_column::ACCOUNT_REFERENCE_COLUMN;

/// Postgres's `NAMEDATALEN - 1`. An identifier longer than this is truncated,
/// not rejected.
pub const MAX_IDENTIFIER_LENGTH: usize = 63;

/// The longest physical column name a derived name is ever built from.
///
/// A user column's physical name is its ordinal and a system column's physical
/// name is itself, so the longest system column that anything is named after
/// sets the bound. `ordinals_fit_the_physical_name_budget` keeps ordinals
/// inside it.
const MAX_PHYSICAL_NAME_LENGTH: usize = ACCOUNT_REFERENCE_COLUMN.len();

/// The widest fixed text any constructor below wraps around a table name and a
/// physical name, which is [`foreign_key_index_name`]'s `idx_` + `_` + `_fk`.
const WIDEST_DECORATION: usize = "idx_".len() + "_".len() + "_fk".len();

/// How long a table name may be before some derived name would overflow.
///
/// This is deliberately shorter than [`MAX_IDENTIFIER_LENGTH`]: a table name
/// is not just an identifier, it is a prefix that several longer identifiers
/// are built from, and it has to leave room for them.
pub const MAX_TABLE_NAME_LENGTH: usize =
    MAX_IDENTIFIER_LENGTH - WIDEST_DECORATION - MAX_PHYSICAL_NAME_LENGTH;

/// Marks a foreign key so the column behind a violation can be recovered.
const FOREIGN_KEY_PREFIX: &str = "fk_";

/// The foreign key backing a link column.
///
/// Postgres scopes a constraint name to its table, so the table name would be
/// redundant here. Leaving it out is what makes the name short enough to
/// survive on any table and simple enough to read back in
/// [`foreign_key_physical_column`].
pub fn foreign_key_name(physical_name: &str) -> String {
    format!("{FOREIGN_KEY_PREFIX}{physical_name}")
}

/// The physical column a foreign key was built for, given its constraint name.
///
/// This is the inverse of [`foreign_key_name`], and it is the reason foreign
/// keys are named explicitly rather than left to Postgres: a violation
/// reports a constraint name, and a constraint name is only useful if it leads
/// back to a column the caller can be told about.
pub fn foreign_key_physical_column(constraint_name: &str) -> Option<&str> {
    constraint_name.strip_prefix(FOREIGN_KEY_PREFIX)
}

/// The index that keeps a link column's joins cheap.
pub fn foreign_key_index_name(table_name: &str, physical_name: &str) -> String {
    format!("idx_{table_name}_{physical_name}_fk")
}

/// The index behind a column the table definition asks to have indexed.
pub fn column_index_name(table_name: &str, physical_name: &str) -> String {
    format!("idx_{table_name}_{physical_name}")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The budget is only honest if the longest possible inputs still fit.
    #[test]
    fn every_derived_name_fits_a_postgres_identifier() {
        let table_name = "t".repeat(MAX_TABLE_NAME_LENGTH);
        let physical_name = "p".repeat(MAX_PHYSICAL_NAME_LENGTH);

        for name in [
            foreign_key_name(&physical_name),
            foreign_key_index_name(&table_name, &physical_name),
            column_index_name(&table_name, &physical_name),
        ] {
            assert!(
                name.len() <= MAX_IDENTIFIER_LENGTH,
                "'{name}' is {} bytes and would be truncated",
                name.len()
            );
        }
    }

    /// Ordinals are the physical names the budget mostly has to hold, and a
    /// table would need ten billion columns to outgrow it.
    #[test]
    fn ordinals_fit_the_physical_name_budget() {
        assert!(MAX_PHYSICAL_NAME_LENGTH >= u32::MAX.to_string().len());
    }

    #[test]
    fn a_foreign_key_leads_back_to_its_column() {
        assert_eq!(
            foreign_key_physical_column(&foreign_key_name("2")),
            Some("2")
        );
        assert_eq!(
            foreign_key_physical_column(&foreign_key_name(ACCOUNT_REFERENCE_COLUMN)),
            Some(ACCOUNT_REFERENCE_COLUMN)
        );
    }

    /// A constraint the server did not name is not a link, and reading a
    /// column out of it would invent one.
    #[test]
    fn an_unrelated_constraint_names_no_column() {
        assert_eq!(foreign_key_physical_column("orders_2_fkey"), None);
        assert_eq!(foreign_key_physical_column("accounts_pkey"), None);
    }

    /// Two columns on one table must not collide once Postgres truncates.
    #[test]
    fn long_table_names_keep_their_columns_distinct() {
        let table_name = "t".repeat(MAX_TABLE_NAME_LENGTH);
        let first = column_index_name(&table_name, "1");
        let second = column_index_name(&table_name, "2");

        assert_ne!(first, second);
        assert!(first.len() <= MAX_IDENTIFIER_LENGTH);
    }
}
