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
    /// A link on the table the script belongs to, or that table itself where
    /// the script reads its own row (legacy `steel_get_column`).
    LinkAnchor,
    /// A column of whatever the anchor at `anchor` reaches.
    ColumnOfAnchor { anchor: usize },
    /// A column of the table named literally at `table`.
    ColumnOfTable { table: usize },
}

/// One recognised call: the arguments that name columns, by position.
///
/// Positions are indices into `List::args`, where index 0 is the function
/// itself, so the first real argument is 1.
#[derive(Debug, Clone)]
pub struct DatabaseCall {
    pub argument_count: usize,
    pub named_columns: Vec<(usize, ArgumentRole)>,
}

pub fn is_database_function(identifier: &str) -> bool {
    roles_of(identifier).is_some()
}

/// The argument shape of a database call, or `None` for anything else.
///
/// `argument_count` counts the function itself, matching `List::args`.
pub fn roles_of(function: &str) -> Option<DatabaseCall> {
    let call = match function {
        "has-var?" | "steel_get_own_column" => DatabaseCall {
            argument_count: 2,
            named_columns: vec![(1, ArgumentRole::OwnColumn)],
        },
        // (steel_get_linked_column <link> <column of what the link reaches>)
        "steel_get_linked_column" => DatabaseCall {
            argument_count: 3,
            named_columns: vec![
                (1, ArgumentRole::Link),
                (2, ArgumentRole::ColumnOfLink { anchor: 1 }),
            ],
        },
        // (steel_get_column <link or own table> <column>)
        "steel_get_column" => DatabaseCall {
            argument_count: 3,
            named_columns: vec![
                (1, ArgumentRole::LinkAnchor),
                (2, ArgumentRole::ColumnOfAnchor { anchor: 1 }),
            ],
        },
        // (quantity-add <link> <column of what the link reaches> <amount>)
        // The amount is an expression and may hold further calls.
        "quantity-add" | "quantity-subtract" | "boolean-contribute" => DatabaseCall {
            argument_count: 4,
            named_columns: vec![
                (1, ArgumentRole::Link),
                (2, ArgumentRole::ColumnOfLink { anchor: 1 }),
            ],
        },
        // (enum-push <link> <column of what the link reaches> <option> <date>)
        // The option and the date are expressions.
        "enum-push" => DatabaseCall {
            argument_count: 5,
            named_columns: vec![
                (1, ArgumentRole::Link),
                (2, ArgumentRole::ColumnOfLink { anchor: 1 }),
            ],
        },
        // (steel_related_aggregate <operation> <table> <column of it> <anchor>)
        // Only argument 3 names a column; the rest are an operation and two
        // table names.
        "steel_related_aggregate" => DatabaseCall {
            argument_count: 5,
            named_columns: vec![(3, ArgumentRole::ColumnOfTable { table: 2 })],
        },
        // (steel_related_count_rows <table> <anchor>) -- tables only, so there
        // is nothing here that an alias could rename.
        "steel_related_count_rows" | "steel_related_exists" => DatabaseCall {
            argument_count: 3,
            named_columns: Vec::new(),
        },
        _ => return None,
    };
    Some(call)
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
        let call = roles_of("steel_get_column").expect("a read is a database call");

        assert_eq!(
            call.named_columns,
            vec![
                (1, ArgumentRole::LinkAnchor),
                (2, ArgumentRole::ColumnOfAnchor { anchor: 1 }),
            ]
        );
    }

    #[test]
    fn an_aggregate_names_only_its_third_argument() {
        let call = roles_of("steel_related_aggregate").expect("an aggregate is a database call");

        assert_eq!(
            call.named_columns,
            vec![(3, ArgumentRole::ColumnOfTable { table: 2 })],
            "its operation and its two tables are not columns and have no alias"
        );
    }

    #[test]
    fn a_row_count_names_no_column_at_all() {
        let call = roles_of("steel_related_count_rows").expect("a row count is a database call");

        assert!(call.named_columns.is_empty());
    }

    #[test]
    fn own_and_linked_reads_use_distinct_argument_roles() {
        let own = roles_of("steel_get_own_column").expect("own read is a database call");
        assert_eq!(own.argument_count, 2);
        assert_eq!(own.named_columns, vec![(1, ArgumentRole::OwnColumn)]);

        let linked = roles_of("steel_get_linked_column").expect("linked read is a database call");
        assert_eq!(linked.argument_count, 3);
        assert_eq!(
            linked.named_columns,
            vec![
                (1, ArgumentRole::Link),
                (2, ArgumentRole::ColumnOfLink { anchor: 1 }),
            ]
        );
    }

    #[test]
    fn ordinary_functions_are_not_database_calls() {
        assert!(roles_of("+").is_none());
        assert!(!is_database_function("steel_get_columns"));
        assert!(is_database_function("quantity-subtract"));
    }
}
