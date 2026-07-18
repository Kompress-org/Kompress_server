use std::collections::{HashMap, HashSet};
use steel::rvals::{IntoSteelVal, SteelVal};
use thiserror::Error;

use crate::fx::{ResolvedFxRate, convert_decimal_money};
use super::money::SteelMoney;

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
    column_values: HashMap<(String, String), ScriptValue>,
    aggregate_values: HashMap<(String, String, String, String), ScriptValue>,
    present_variables: HashSet<String>,
    target_money_currency: Option<String>,
    fx_rates: HashMap<(String, String, String, String), ResolvedFxRate>,
}

#[derive(Clone, Debug)]
pub enum ScriptValue {
    Plain(String),
    Money(SteelMoney),
}

impl ScriptValue {
    fn into_steel_value(self) -> Result<SteelVal, SteelVal> {
        match self {
            Self::Plain(value) => Ok(SteelVal::StringV(value.into())),
            Self::Money(value) => value
                .into_steelval()
                .map_err(|error| SteelVal::StringV(error.to_string().into())),
        }
    }
}

impl SteelContext {
    pub fn new(
        column_values: HashMap<(String, String), ScriptValue>,
        aggregate_values: HashMap<(String, String, String, String), ScriptValue>,
        present_variables: HashSet<String>,
        target_money_currency: Option<String>,
        fx_rates: HashMap<(String, String, String, String), ResolvedFxRate>,
    ) -> Self {
        Self {
            column_values,
            aggregate_values,
            present_variables,
            target_money_currency,
            fx_rates,
        }
    }

    pub fn steel_get_column(&self, table: &str, column: &str) -> Result<SteelVal, SteelVal> {
        let value = self
            .column_values
            .get(&(table.to_string(), column.to_string()))
            .cloned()
            .ok_or_else(|| {
                SteelVal::StringV(
                    FunctionError::UndeclaredColumn {
                        table: table.to_string(),
                        column: column.to_string(),
                    }
                    .to_string()
                    .into(),
                )
            })?;
        value.into_steel_value()
    }

    pub fn steel_related_aggregate(
        &self,
        operation: &str,
        table: &str,
        column: &str,
        anchor: &str,
    ) -> Result<SteelVal, SteelVal> {
        let value = self
            .aggregate_value(operation, table, column, anchor)
            .map_err(|error| SteelVal::StringV(error.to_string().into()))?;
        if matches!(operation, "any" | "all") {
            let ScriptValue::Plain(value) = value else {
                return Err(SteelVal::StringV(
                    "Boolean aggregate unexpectedly returned money".into(),
                ));
            };
            Ok(SteelVal::BoolV(matches!(value.as_str(), "true" | "t" | "1")))
        } else {
            value.into_steel_value()
        }
    }

    pub fn steel_related_count_rows(
        &self,
        table: &str,
        anchor: &str,
    ) -> Result<SteelVal, SteelVal> {
        self.aggregate_value("count_rows", table, "", anchor)
            .map_err(|error| SteelVal::StringV(error.to_string().into()))?
            .into_steel_value()
    }

    pub fn steel_related_exists(&self, table: &str, anchor: &str) -> Result<SteelVal, SteelVal> {
        let value = self
            .aggregate_value("exists", table, "", anchor)
            .map_err(|error| SteelVal::StringV(error.to_string().into()))?;
        let ScriptValue::Plain(value) = value else {
            return Err(SteelVal::StringV(
                "Exists aggregate unexpectedly returned money".into(),
            ));
        };
        Ok(SteelVal::BoolV(matches!(value.as_str(), "true" | "t" | "1")))
    }

    pub fn has_variable(&self, name: &str) -> bool {
        self.present_variables.contains(name)
    }

    pub fn available_columns(&self) -> impl Iterator<Item = &(String, String)> {
        self.column_values.keys()
    }

    pub fn target_money_currency(&self) -> Option<&str> {
        self.target_money_currency.as_deref()
    }

    pub fn steel_money_convert(
        &self,
        money: SteelMoney,
        to_currency: &str,
        source: &str,
        as_of_date: &str,
    ) -> Result<SteelMoney, String> {
        let key = (
            money.currency_code().to_string(),
            to_currency.to_ascii_uppercase(),
            source.trim().to_string(),
            as_of_date.trim().to_string(),
        );
        let rate = self.fx_rates.get(&key).cloned().ok_or_else(|| {
            format!(
                "Script requested undeclared FX conversion {} to {} from '{}' as of '{}'",
                key.0, key.1, key.2, key.3
            )
        })?;
        let converted = convert_decimal_money(money.amount(), money.currency(), rate)
            .map_err(|error| error.to_string())?;
        SteelMoney::new(converted.amount, converted.currency.iso_alpha_code)
    }

    fn aggregate_value(
        &self,
        operation: &str,
        table: &str,
        column: &str,
        anchor: &str,
    ) -> Result<ScriptValue, FunctionError> {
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
