// src/catalog/object_naming.rs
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

use common::system_column::LONGEST_SYSTEM_COLUMN_NAME;

/// Postgres's `NAMEDATALEN - 1`. An identifier longer than this is truncated,
/// not rejected.
pub const MAX_IDENTIFIER_LENGTH: usize = 63;

/// A name the server can use as a physical identifier without quoting
/// surprises: non-empty, at most [`MAX_IDENTIFIER_LENGTH`] bytes, and only
/// lowercase ASCII letters, digits and `_`.
pub fn is_physical_identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_IDENTIFIER_LENGTH
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

/// How long a table name may be before some derived name would overflow.
///
/// This is deliberately shorter than [`MAX_IDENTIFIER_LENGTH`]: a table name
/// is not just an identifier, it is a prefix that longer identifiers are built
/// from, and it has to leave room for them. What it subtracts is the widest
/// name any constructor below produces -- [`foreign_key_index_name`]'s `idx_`,
/// separator and `_fk` wrapped around a table name and the longest physical
/// column name there can be.
pub const MAX_TABLE_NAME_LENGTH: usize =
    MAX_IDENTIFIER_LENGTH - "idx_".len() - "_".len() - "_fk".len() - LONGEST_SYSTEM_COLUMN_NAME;

/// The foreign key backing a link column.
///
/// Postgres scopes a constraint name to its table, so the table name would be
/// redundant here. Leaving it out is what makes the name short enough to
/// survive on any table and simple enough to read back in
/// [`foreign_key_physical_column`].
pub fn foreign_key_name(physical_name: &str) -> String {
    format!("fk_{physical_name}")
}

/// The physical column a foreign key was built for, given its constraint name.
///
/// This is the inverse of [`foreign_key_name`], and it is the reason foreign
/// keys are named explicitly rather than left to Postgres: a violation
/// reports a constraint name, and a constraint name is only useful if it leads
/// back to a column the caller can be told about.
pub fn foreign_key_physical_column(constraint_name: &str) -> Option<&str> {
    constraint_name.strip_prefix("fk_")
}

/// The index that keeps a link column's joins cheap.
pub fn foreign_key_index_name(table_name: &str, physical_name: &str) -> String {
    format!("idx_{table_name}_{physical_name}_fk")
}

/// The index behind a column the table definition asks to have indexed.
pub fn column_index_name(table_name: &str, physical_name: &str) -> String {
    format!("idx_{table_name}_{physical_name}")
}

/// The unique index behind a column declared unique. A duplicate value
/// reports this name, which is how the error finds its way back to the column.
pub fn column_unique_index_name(table_name: &str, physical_name: &str) -> String {
    format!("idx_{table_name}_{physical_name}_uq")
}

/// The position in the stored list identifies a group even after alias changes.
pub fn group_unique_index_name(table_name: &str, position: u32) -> String {
    format!("idx_{table_name}_ug{position}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::system_column::{ACCOUNT_REFERENCE_COLUMN, system_column_names};

    #[test]
    fn physical_identifiers_are_short_lowercase_ascii() {
        for valid in [
            "a",
            "1",
            "_",
            "customer_2",
            &"a".repeat(MAX_IDENTIFIER_LENGTH),
        ] {
            assert!(is_physical_identifier(valid), "rejected {valid:?}");
        }
        for invalid in [
            "",
            "Customer",
            "customer-name",
            "customer name",
            "zákazník",
            "a\0",
            &"a".repeat(MAX_IDENTIFIER_LENGTH + 1),
        ] {
            assert!(!is_physical_identifier(invalid), "accepted {invalid:?}");
        }
    }

    /// The budget is only honest if the longest real inputs still fit, so the
    /// physical names here are the actual system columns rather than a string
    /// built from the same constant the budget was built from.
    #[test]
    fn every_derived_name_fits_a_postgres_identifier() {
        let table_name = "t".repeat(MAX_TABLE_NAME_LENGTH);
        let highest_ordinal = u32::MAX.to_string();
        let mut physical_names = system_column_names().collect::<Vec<&str>>();
        physical_names.extend(["1", highest_ordinal.as_str()]);

        for physical_name in physical_names {
            for name in [
                foreign_key_name(physical_name),
                foreign_key_index_name(&table_name, physical_name),
                column_index_name(&table_name, physical_name),
                column_unique_index_name(&table_name, physical_name),
                group_unique_index_name(&table_name, u32::MAX),
            ] {
                assert!(
                    name.len() <= MAX_IDENTIFIER_LENGTH,
                    "'{name}' is {} bytes and would be truncated",
                    name.len()
                );
            }
        }
    }

    /// Ordinals are the physical names the budget mostly has to hold, and a
    /// table would need billions of columns to outgrow the system columns.
    #[test]
    fn an_ordinal_never_sets_the_budget() {
        assert!(LONGEST_SYSTEM_COLUMN_NAME >= u32::MAX.to_string().len());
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
