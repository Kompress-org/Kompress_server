//! What counts as a database call, and what each of its arguments means.
//!
//! Two things need this answer and must never disagree about it: reading a
//! script's dependencies, and rewriting a script between the aliases people
//! write and the names the server stores. They walk the syntax tree separately
//! -- one collects dependencies, the other collects source positions -- but
//! both ask here what they are looking at.
//!
//! Recognition only. Nothing in this module touches the database, the tree, or
//! the source text.

/// What one argument of a database call names.
///
/// Only the arguments that name a *column* appear here. A table has one name
/// and no alias, so an argument naming a table is the same word in every
/// vocabulary and needs no translation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArgumentRole {
    /// A declared column on the script's own table; its row value may be absent.
    OwnColumn,
    /// A declared link on the table the script belongs to, never the table itself.
    Link,
    /// A column of whatever the link at `anchor` reaches.
    ColumnOfLink { anchor: usize },
    /// A column of the table named literally at `table`.
    ColumnOfTable { table: usize },
}

/// One recognised call: the arguments that name columns, by position.
///
/// Positions are 1-based argument numbers (matching indices into `List::args`,
/// where index 0 is the function itself).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatabaseCall {
    pub named_columns: Vec<(usize, ArgumentRole)>,
}

/// Outcome of matching a call `(function arg1 ... argN)` against known
/// database functions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DatabaseCallMatch {
    NotDatabaseCall,
    InvalidArity(String),
    Valid(DatabaseCall),
}

pub fn is_database_function(identifier: &str) -> bool {
    !matches!(
        match_database_call(identifier, 0),
        DatabaseCallMatch::NotDatabaseCall
    )
}

/// Match a call `(function ...)` with `arg_count` arguments (excluding the
/// function name itself) against the recognised database functions.
pub fn match_database_call(function: &str, arg_count: usize) -> DatabaseCallMatch {
    let named_columns = match function {
        // (has-var? <own column>)
        "has-var?" => match arg_count {
            1 => vec![(1, ArgumentRole::OwnColumn)],
            _ => {
                return DatabaseCallMatch::InvalidArity(
                    "has-var? requires exactly 1 argument".to_string(),
                );
            }
        },
        "steel_get_column" => match arg_count {
            // (steel_get_column <own column>)
            1 => vec![(1, ArgumentRole::OwnColumn)],
            // (steel_get_column <link> <column of what the link reaches>)
            2 => vec![
                (1, ArgumentRole::Link),
                (2, ArgumentRole::ColumnOfLink { anchor: 1 }),
            ],
            _ => {
                return DatabaseCallMatch::InvalidArity(
                    "steel_get_column requires 1 or 2 arguments".to_string(),
                );
            }
        },
        // (quantity-add <link> <column of what the link reaches> <amount>)
        // The amount is an expression and may hold further calls.
        "quantity-add" | "quantity-subtract" | "boolean-contribute" => match arg_count {
            3 => vec![
                (1, ArgumentRole::Link),
                (2, ArgumentRole::ColumnOfLink { anchor: 1 }),
            ],
            _ => {
                return DatabaseCallMatch::InvalidArity(format!(
                    "{function} requires exactly 3 arguments"
                ));
            }
        },
        // (enum-push <link> <column of what the link reaches> <option> <date>)
        // The option and the date are expressions.
        "enum-push" => match arg_count {
            4 => vec![
                (1, ArgumentRole::Link),
                (2, ArgumentRole::ColumnOfLink { anchor: 1 }),
            ],
            _ => {
                return DatabaseCallMatch::InvalidArity(
                    "enum-push requires exactly 4 arguments".to_string(),
                );
            }
        },
        // (steel_related_aggregate <operation> <table> <column of it> <anchor>)
        // Only argument 3 names a column; the rest are an operation and two
        // table names.
        "steel_related_aggregate" => match arg_count {
            4 => vec![(3, ArgumentRole::ColumnOfTable { table: 2 })],
            _ => {
                return DatabaseCallMatch::InvalidArity(
                    "steel_related_aggregate requires exactly 4 arguments".to_string(),
                );
            }
        },
        // (steel_related_count_rows <table> <anchor>) -- tables only, so there
        // is nothing here that an alias could rename.
        "steel_related_count_rows" | "steel_related_exists" => match arg_count {
            2 => Vec::new(),
            _ => {
                return DatabaseCallMatch::InvalidArity(format!(
                    "{function} requires exactly 2 arguments"
                ));
            }
        },
        _ => return DatabaseCallMatch::NotDatabaseCall,
    };
    DatabaseCallMatch::Valid(DatabaseCall { named_columns })
}

/// Where a call's own arguments stop being names and start being expressions
/// that may hold further calls.
pub fn nested_expressions_start_at(function: &str) -> Option<usize> {
    matches!(
        function,
        "quantity-add" | "quantity-subtract" | "boolean-contribute" | "enum-push"
    )
    .then_some(3)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_read_names_its_link_and_the_column_beyond_it() {
        assert_eq!(
            match_database_call("steel_get_column", 2),
            DatabaseCallMatch::Valid(DatabaseCall {
                named_columns: vec![
                    (1, ArgumentRole::Link),
                    (2, ArgumentRole::ColumnOfLink { anchor: 1 }),
                ],
            })
        );
    }

    #[test]
    fn a_one_arg_read_targets_the_scripts_own_column() {
        assert_eq!(
            match_database_call("steel_get_column", 1),
            DatabaseCallMatch::Valid(DatabaseCall {
                named_columns: vec![(1, ArgumentRole::OwnColumn)],
            })
        );
        assert!(matches!(
            match_database_call("steel_get_column", 0),
            DatabaseCallMatch::InvalidArity(_)
        ));
        assert!(matches!(
            match_database_call("steel_get_column", 3),
            DatabaseCallMatch::InvalidArity(_)
        ));
    }

    #[test]
    fn an_aggregate_names_only_its_third_argument() {
        assert_eq!(
            match_database_call("steel_related_aggregate", 4),
            DatabaseCallMatch::Valid(DatabaseCall {
                named_columns: vec![(3, ArgumentRole::ColumnOfTable { table: 2 })],
            }),
            "its operation and its two tables are not columns and have no alias"
        );
    }

    #[test]
    fn a_row_count_names_no_column_at_all() {
        assert_eq!(
            match_database_call("steel_related_count_rows", 2),
            DatabaseCallMatch::Valid(DatabaseCall {
                named_columns: Vec::new(),
            })
        );
    }

    #[test]
    fn ordinary_functions_are_not_database_calls() {
        assert_eq!(
            match_database_call("+", 2),
            DatabaseCallMatch::NotDatabaseCall
        );
        assert!(!is_database_function("steel_get_columns"));
        assert!(is_database_function("quantity-subtract"));
    }
}
