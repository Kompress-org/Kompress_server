//! The vocabulary the table-definition layer uses to hand an ACCOUNTING column over to
//! whichever accounting engine is compiled in.
//!
//! It carries only what the DDL layer legitimately knows — the physical columns it just
//! created — and says nothing about how they are stored or validated. That is the engine's
//! business.

/// An ACCOUNTING column on a freshly created source table.
pub struct AccountingTableSpec<'a> {
    pub table_definition_id: i64,
    pub name_physical_column: &'a str,
    pub account_physical_column: &'a str,
    pub debit_physical_column: &'a str,
    pub credit_physical_column: &'a str,
    /// `Some(id)` when `account` is a link to an account table, `None` when it is a plain
    /// column on the source table itself.
    pub account_reference: Option<i64>,
}
