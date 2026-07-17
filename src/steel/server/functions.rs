use std::collections::{HashMap, HashSet};
use steel::rvals::SteelVal;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum FunctionError {
    #[error("Script requested undeclared column '{table}.{column}'")]
    UndeclaredColumn { table: String, column: String },
    #[error("Script requested undeclared aggregate '{operation}' on '{table}' via '{anchor}'")]
    UndeclaredAggregate {
        operation: String,
        table: String,
        anchor: String,
    },
}

#[derive(Clone, Debug, Default)]
pub struct SteelContext {
    column_values: HashMap<(String, String), String>,
    aggregate_values: HashMap<(String, String, String, String), String>,
    present_variables: HashSet<String>,
}

impl SteelContext {
    pub fn new(
        column_values: HashMap<(String, String), String>,
        aggregate_values: HashMap<(String, String, String, String), String>,
        present_variables: HashSet<String>,
    ) -> Self {
        Self {
            column_values,
            aggregate_values,
            present_variables,
        }
    }

    pub fn steel_get_column(&self, table: &str, column: &str) -> Result<SteelVal, SteelVal> {
        self.column_values
            .get(&(table.to_string(), column.to_string()))
            .map(|value| SteelVal::StringV(value.clone().into()))
            .ok_or_else(|| {
                SteelVal::StringV(
                    FunctionError::UndeclaredColumn {
                        table: table.to_string(),
                        column: column.to_string(),
                    }
                    .to_string()
                    .into(),
                )
            })
    }

    pub fn steel_related_aggregate(
        &self,
        operation: &str,
        table: &str,
        column: &str,
        anchor: &str,
    ) -> Result<SteelVal, SteelVal> {
        self.aggregate_value(operation, table, column, anchor)
            .map(|value| {
                if value.is_empty() {
                    SteelVal::StringV(String::new().into())
                } else if matches!(operation, "any" | "all") {
                    SteelVal::BoolV(matches!(value.as_str(), "true" | "t" | "1"))
                } else {
                    SteelVal::StringV(value.into())
                }
            })
            .map_err(|error| SteelVal::StringV(error.to_string().into()))
    }

    pub fn steel_related_count_rows(
        &self,
        table: &str,
        anchor: &str,
    ) -> Result<SteelVal, SteelVal> {
        self.aggregate_value("count_rows", table, "", anchor)
            .map(|value| SteelVal::StringV(value.into()))
            .map_err(|error| SteelVal::StringV(error.to_string().into()))
    }

    pub fn steel_related_exists(&self, table: &str, anchor: &str) -> Result<SteelVal, SteelVal> {
        self.aggregate_value("exists", table, "", anchor)
            .map(|value| SteelVal::BoolV(matches!(value.as_str(), "true" | "t" | "1")))
            .map_err(|error| SteelVal::StringV(error.to_string().into()))
    }

    pub fn has_variable(&self, name: &str) -> bool {
        self.present_variables.contains(name)
    }

    pub fn available_columns(&self) -> impl Iterator<Item = &(String, String)> {
        self.column_values.keys()
    }

    fn aggregate_value(
        &self,
        operation: &str,
        table: &str,
        column: &str,
        anchor: &str,
    ) -> Result<String, FunctionError> {
        self.aggregate_values
            .get(&(
                operation.to_string(),
                table.to_string(),
                column.to_string(),
                anchor.to_string(),
            ))
            .cloned()
            .ok_or_else(|| FunctionError::UndeclaredAggregate {
                operation: operation.to_string(),
                table: table.to_string(),
                anchor: anchor.to_string(),
            })
    }
}
